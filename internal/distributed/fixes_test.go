package distributed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duckdb/duckdb-go/v2"
)

// TestReceivedAndTaskAgainAtomicOnInvalidReplacement verifies that
// receivedLocked never partially mutates an exchange on error and that
// taskAgain validates all replacement tasks before forgetting the old task.
func TestReceivedAndTaskAgainAtomicOnInvalidReplacement(t *testing.T) {
	e := &execution{parts: 4}
	x := &exchangeRun{
		files:     make([][]string, 4),
		partRows:  make([]int64, 4),
		partBytes: make([]int64, 4),
		columns:   []Column{{Name: "a", Type: "INTEGER"}},
	}
	origTask := &taskRequest{Task: 1, Shuffle: "s3://b/shuf/t1"}
	origHead := &taskResult{
		shuffleAttempt: "a0",
		Rows:           10,
		Columns:        []Column{{Name: "a", Type: "INTEGER"}},
		Files:          []shuffleFile{{Partition: 0, Path: "s3://b/shuf/t1/a0/__b=0/data_0.parquet", Rows: 10, Size: 100}},
	}
	if err := e.receivedLocked(x, origTask, origHead, &worker{addr: "w1"}); err != nil {
		t.Fatalf("seed receivedLocked: %v", err)
	}

	other := origTask.Shuffle + "/a0/__b=0/data_1.parquet"
	for _, bad := range []shuffleFile{
		{Partition: 1, Path: other},
		{Path: origTask.Shuffle + "/a1/__b=0/data_0.parquet"},
		{Path: origTask.Shuffle + "/a0/__b=0/../data_0.parquet"},
		{Path: other, Size: -1},
		{Path: other, Rows: -1},
		{Path: origHead.Files[0].Path}, // duplicate
	} {
		head := *origHead
		head.Files = []shuffleFile{bad, origHead.Files[0]}
		head.Rows += bad.Rows
		if err := e.receivedLocked(x, origTask, &head, &worker{addr: "w1"}); err == nil {
			t.Errorf("accepted invalid shuffle file %+v", bad)
		}
	}

	// Bad replacement: row sum mismatch must NOT mutate x at all.
	badHead := &taskResult{
		shuffleAttempt: "a0",
		Rows:           5,
		Columns:        []Column{{Name: "a", Type: "INTEGER"}},
		Files:          []shuffleFile{{Partition: 1, Path: "s3://b/shuf/t2/a0/__b=1/data_0.parquet", Rows: 3, Size: 50}},
	}
	if err := e.receivedLocked(x, &taskRequest{Task: 2, Shuffle: "s3://b/shuf/t2"}, badHead, &worker{addr: "w2"}); err == nil {
		t.Fatal("expected error for mismatched row count")
	}
	if x.rows != 10 || x.tasks != 1 || x.bytes != 100 || len(x.files[1]) != 0 {
		t.Fatalf("receivedLocked partially mutated x on error: rows=%d tasks=%d bytes=%d files[1]=%v",
			x.rows, x.tasks, x.bytes, x.files[1])
	}

	// End-to-end taskAgain with two split pieces where piece 1 returns an invalid
	// partition index: original task t must stay completely intact in x.
	tr, err := newTransport(testSecret)
	if err != nil {
		t.Fatal(err)
	}
	var call atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var req taskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		n := call.Add(1)
		res := taskResult{
			Rows:    5,
			Columns: []Column{{Name: "a", Type: "INTEGER"}},
			Files:   []shuffleFile{{Partition: 0, Path: req.Shuffle + "/__b=0/data_0.parquet", Rows: 5, Size: 50}},
		}
		if n == 2 {
			// Invalid partition index (>= e.parts) triggers validation error on the 2nd piece.
			res.Files[0].Partition = 99
		}
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(res)
	}))
	srv.TLS = tr.server
	srv.StartTLS()
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "https://")

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	co := &Coordinator{
		pool: newPool(PoolOptions{Addresses: []string{addr, addr}}, tr, "test", nil, log),
		log:  log,
	}
	st := &Stage{ID: 1, Out: &Exchange{ID: 7}}
	exec := &execution{
		co:        co,
		qid:       "q1",
		parts:     4,
		ws:        []*worker{{addr: addr}, {addr: addr}},
		exchanges: map[int]*exchangeRun{7: x},
	}
	rt := &ranTask{
		run:    exec,
		stage:  st,
		piece:  wholeTask(0),
		units:  2,
		first:  0,
		task:   origTask,
		head:   origHead,
		worker: "dead-w",
		request: func(p piece, round int) (*taskRequest, int64) {
			return &taskRequest{Query: "q1", Task: p.index(), Shuffle: "s3://b/shuf/retry", Version: "test"}, 100
		},
	}
	x.ran = []*ranTask{rt}

	if _, _, err := exec.taskAgain(context.Background(), rt); err == nil {
		t.Fatal("expected taskAgain to fail on invalid partition in piece 2")
	}
	// Original task's rows, files, tasks count, and x.ran entry must still be intact.
	if x.rows != 10 || x.tasks != 1 || x.bytes != 100 || !slices.Equal(x.files[0], []string{origHead.Files[0].Path}) || len(x.ran) != 1 || x.ran[0] != rt {
		t.Fatalf("taskAgain corrupted x after failed replacement: rows=%d tasks=%d bytes=%d files=%v ran=%d",
			x.rows, x.tasks, x.bytes, x.files, len(x.ran))
	}
}

// TestMergeOrderResolvesAliasBeforeFromColumn verifies that mergeOrder resolves
// bare ORDER BY names against SELECT aliases before FROM columns of the same name.
func TestMergeOrderResolvesAliasBeforeFromColumn(t *testing.T) {
	h := newHarness(t, 0.01, 3, 3)
	h.co.aggregation = aggByGroup
	defer func() { h.co.aggregation = "" }()

	// l_returnflag is BOTH a FROM column and the SELECT alias for sum(l_quantity);
	// ORDER BY l_returnflag must sort by the alias (sum(l_quantity)), not the FROM column.
	q := `SELECT l_returnflag AS k, sum(l_quantity) AS l_returnflag FROM lineitem GROUP BY 1 ORDER BY l_returnflag`
	if !h.check(q) {
		t.Fatal("did not run distributed")
	}
	plan, err := h.co.Plan(context.Background(), q, harnessEnv{h}, ModeOn)
	if err != nil {
		t.Fatal(err)
	}
	last := plan.Stages[len(plan.Stages)-1]
	if len(last.merge) == 0 {
		t.Fatalf("expected mergeOrder to produce merge keys for aliased ORDER BY:\n%s", plan.describe())
	}
	if !strings.HasPrefix(last.merge[0].column, "__f") {
		t.Errorf("mergeOrder bound ORDER BY l_returnflag to %q instead of aggregate alias (__f*)", last.merge[0].column)
	}
}

// TestDistinctWithMomentsAvoidsValueStage verifies that queries combining
// COUNT(DISTINCT ...) with variance/stddev aggregates never choose aggByValue
// (whose valueStage cannot combine moments partials) and match DuckDB results.
func TestDistinctWithMomentsAvoidsValueStage(t *testing.T) {
	h := newHarness(t, 0.01, 3, 3)
	for _, tc := range []struct {
		name, query string
	}{
		{
			name:  "grouped count distinct with stddev and var_pop",
			query: `SELECT l_returnflag, count(DISTINCT l_orderkey) AS d, round(stddev_samp(l_extendedprice), 4) AS s, round(var_pop(l_quantity), 4) AS v FROM lineitem GROUP BY 1 ORDER BY 1`,
		},
		{
			name:  "ungrouped count distinct with variance and stddev",
			query: `SELECT count(DISTINCT l_orderkey) AS d, round(variance(l_extendedprice), 2) AS v, round(stddev(l_quantity), 4) AS s FROM lineitem`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.t = t
			if !h.check(tc.query) {
				t.Fatal("did not run distributed")
			}
			plan, err := h.co.Plan(context.Background(), tc.query, harnessEnv{h}, ModeOn)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(plan.describe(), aggByValue) {
				t.Errorf("plan chose %s with moments aggregate:\n%s", aggByValue, plan.describe())
			}
		})
	}
}

// TestRankWindowRejectsNestedCase ensures rankWindow does not silently discard
// inner CASE WHEN conditions and that distributed execution preserves rows
// matching the inner WHEN branch.
func TestRankWindowRejectsNestedCase(t *testing.T) {
	h := newHarness(t, 0.01, 3, 3)
	h.co.aggregation = aggByGroup
	defer func() { h.co.aggregation = "" }()

	q := `WITH agg AS (
			SELECT l_returnflag AS f, l_shipmode AS m, l_partkey % 50 AS v, count(*) AS c
			FROM lineitem GROUP BY 1, 2, 3
		),
		ranked AS (
			SELECT f, m, v, c,
				CASE WHEN f = 'A' THEN 1
				ELSE CASE WHEN m = 'AIR' THEN 1
				ELSE ROW_NUMBER() OVER (PARTITION BY f, m ORDER BY c DESC, v) END END AS r
			FROM agg
		)
		SELECT f, m, v, c, r FROM ranked WHERE r <= 1 ORDER BY f, m, v`

	if !h.check(q) {
		t.Fatal("did not run distributed")
	}
	plan, err := h.co.Plan(context.Background(), q, harnessEnv{h}, ModeOn)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan.describe(), "QUALIFY") {
		t.Errorf("nested CASE was pushed into QUALIFY (risking dropped inner WHEN rows):\n%s", plan.describe())
	}
}

// TestShedMemoryKeepsTaskInRunningForPurge verifies that ShedMemory marks a
// task as shed without deleting it from w.running, so a second ShedMemory skips
// it while a concurrent erasure purge still waits on <-t.done until done() runs.
func TestShedMemoryKeepsTaskInRunningForPurge(t *testing.T) {
	local, err := newLocalExchanges(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w := &Worker{
		log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		local:     local,
		fetchRoot: t.TempDir(),
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	rt := &runningTask{
		query:   "q-shed",
		task:    1,
		started: time.Now().Add(-time.Second),
		cancel:  cancel,
		erased:  10,
	}
	done := w.begin(rt)

	if !w.ShedMemory(1 << 20) {
		t.Fatal("first ShedMemory should cancel the running task")
	}
	if !errors.Is(context.Cause(ctx), errTaskMemory) {
		t.Fatalf("expected errTaskMemory cause, got %v", context.Cause(ctx))
	}
	// Second ShedMemory must skip the already-shed task.
	if w.ShedMemory(1 << 20) {
		t.Fatal("second ShedMemory should skip already-shed task")
	}

	// Start a concurrent purge for epoch 20 (> rt.erased=10): it must wait on <-rt.done.
	purged := make(chan error, 1)
	go func() {
		w.erasureMu.Lock()
		defer w.erasureMu.Unlock()
		purged <- w.purgeLocked(context.Background(), 20)
	}()

	select {
	case err := <-purged:
		t.Fatalf("purgeLocked returned before shed task called done(): %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	// Releasing done() closes rt.done and removes rt from w.running; purgeLocked now finishes.
	done()
	select {
	case err := <-purged:
		if err != nil {
			t.Fatalf("purgeLocked: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("purgeLocked did not finish after done()")
	}
}

// TestHasExtensionDoesNotLatchOnCanceledContext verifies that probing DuckDB
// extensions with a canceled task context returns an error without latching
// w.httpfs or w.rb to absent.
func TestHasExtensionDoesNotLatchOnCanceledContext(t *testing.T) {
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close() //nolint:errcheck
	raw, err := connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	conn := raw.(*duckdb.Conn)
	defer conn.Close() //nolint:errcheck

	w := &Worker{}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := w.hasExtension(canceled, conn, &w.httpfs, "httpfs"); err == nil {
		t.Fatal("expected error from canceled httpfs probe")
	}
	if w.httpfs.Load() != 0 {
		t.Fatalf("w.httpfs latched to %d after canceled probe, want 0 (unknown)", w.httpfs.Load())
	}
	if _, err := w.hasExtension(canceled, conn, &w.rb, "rb"); err == nil {
		t.Fatal("expected error from canceled rb probe")
	}
	if w.rb.Load() != 0 {
		t.Fatalf("w.rb latched to %d after canceled probe, want 0 (unknown)", w.rb.Load())
	}

	// Subsequent live probe succeeds (even under enable_external_access = false) and caches the real state.
	if _, err := conn.ExecContext(context.Background(), "SET enable_external_access = false", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := w.hasExtension(context.Background(), conn, &w.httpfs, "httpfs"); err != nil {
		t.Fatalf("live httpfs probe: %v", err)
	}
	if w.httpfs.Load() == 0 {
		t.Fatal("w.httpfs did not cache after successful live probe")
	}
	rbLoaded, err := w.hasExtension(context.Background(), conn, &w.rb, "rb")
	if err != nil {
		t.Fatalf("live rb probe: %v", err)
	}
	if rbLoaded || w.rb.Load() != 1 {
		t.Fatalf("live rb probe = (%v, cache=%d), want (false, 1)", rbLoaded, w.rb.Load())
	}
}

// TestSplitFinalStageStripsEmptySlotsAndCancelsSiblings verifies both fixes in
// stage.go: (1) a split task in a non-stopped final stage leaves no "" slot in
// res.files; (2) when one split piece fails, pgctx cancels its sibling piece.
func TestSplitFinalStageStripsEmptySlotsAndCancelsSiblings(t *testing.T) {
	defer func(every, timeout time.Duration) { taskCheckEvery, taskCheckTimeout = every, timeout }(taskCheckEvery, taskCheckTimeout)
	taskCheckEvery, taskCheckTimeout = 40*time.Millisecond, 150*time.Millisecond

	t.Run("strips empty slot from split final stage", func(t *testing.T) {
		h := newHarness(t, 0.01, 6, 3)
		// aggGather runs a single final stage (s.Out == nil, res != nil) with 3
		// tasks of 2 files each, so splitting task 0 leaves res.files[0] == ""
		// while appending the 2 piece files without setting stopped.
		h.co.aggregation = aggGather
		var (
			dropped atomic.Bool
			split   atomic.Bool
		)
		hook := func(r slog.Record) {
			if strings.Contains(r.Message, "running the task as smaller ones") {
				split.Store(true)
			}
		}
		h.hook.Store(&hook)
		// Drop the first task reaching worker 0 so the coordinator splits it
		// across workers 1 and 2 on a simple final-stage scan (no LIMIT / stop).
		h.workers[0].beforeTask = func(rw http.ResponseWriter, r *http.Request) bool {
			if !dropped.Swap(true) {
				if conn, _, err := rw.(http.Hijacker).Hijack(); err == nil {
					_ = conn.Close()
				}
				return false
			}
			return true
		}
		q := `SELECT l_returnflag, count(*) AS c FROM lineitem GROUP BY 1 ORDER BY 1`
		if !h.check(q) {
			t.Fatal("did not run distributed")
		}
		if !dropped.Load() || !split.Load() {
			t.Fatalf("expected split path to run (dropped=%v split=%v)", dropped.Load(), split.Load())
		}
	})

	t.Run("cancels sibling split pieces via pgctx on failure", func(t *testing.T) {
		h := newHarness(t, 0.01, 6, 3)
		h.co.aggregation = aggGather
		// Force task 0 on worker 0 to be lost so it splits into 2 pieces on workers 1 and 2.
		// One split piece fails immediately with a data error; the sibling hangs waiting
		// for r.Context().Done(). Without pgctx, the sibling would block until test timeout.
		var (
			lostOnce    atomic.Bool
			splitLogged atomic.Bool
			siblingSeen = make(chan struct{}, 1)
			siblingDone = make(chan bool, 1)
			mu          sync.Mutex
			splitCount  int
		)
		hook := func(r slog.Record) {
			if strings.Contains(r.Message, "running the task as smaller ones") {
				splitLogged.Store(true)
			}
		}
		h.hook.Store(&hook)
		h.workers[0].beforeTask = func(rw http.ResponseWriter, r *http.Request) bool {
			if !lostOnce.Swap(true) {
				if conn, _, err := rw.(http.Hijacker).Hijack(); err == nil {
					_ = conn.Close()
				}
				return false
			}
			return true
		}
		hookSplit := func(rw http.ResponseWriter, r *http.Request) bool {
			// Drain r.Body so net/http starts background reading and cancels
			// r.Context() as soon as the coordinator cancels its request.
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return true
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			var req taskRequest
			if err := json.Unmarshal(body, &req); err != nil || req.Task != 0 {
				return true
			}
			mu.Lock()
			splitCount++
			n := splitCount
			mu.Unlock()
			if n == 1 {
				// Wait briefly so sibling starts, then fail with a non-retryable data error.
				select {
				case <-siblingSeen:
				case <-time.After(300 * time.Millisecond):
				}
				h.workers[1].fail(rw, http.StatusUnprocessableEntity, &taskErr{Message: "injected split failure", Data: true})
				return false
			}
			if n == 2 {
				select {
				case siblingSeen <- struct{}{}:
				default:
				}
				select {
				case <-r.Context().Done():
					siblingDone <- true
				case <-time.After(5 * time.Second):
					siblingDone <- false
				}
				return false
			}
			return true
		}
		h.workers[1].beforeTask = hookSplit
		h.workers[2].beforeTask = hookSplit

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _, _, _, err := h.run(ctx, `SELECT l_returnflag, count(*) AS c FROM lineitem GROUP BY 1`, ModeOn)
		if err == nil {
			t.Fatal("expected error from injected split piece failure")
		}
		if !splitLogged.Load() {
			t.Fatal("split path did not execute")
		}
		select {
		case canceled := <-siblingDone:
			if !canceled {
				t.Error("sibling split piece was NOT canceled when another split piece failed")
			}
		case <-time.After(2 * time.Second):
			t.Error("timed out waiting for sibling split piece cancellation")
		}
	})
}

func TestPlannerColumnIdentity(t *testing.T) {
	h := newHarness(t, 0, 0, 2)
	h.addTable("pairs", "(VALUES (1, 9), (9, 1), (2, 7)) t(x, y)", 2)
	for _, q := range []string{
		"SELECT x AS __c1, y FROM pairs ORDER BY y LIMIT 1",
		"SELECT x AS __O0 FROM pairs ORDER BY y LIMIT 1",
		"SELECT x AS __C1, y FROM pairs ORDER BY y",
		"SELECT x AS __f0, sum(y) FROM pairs GROUP BY 1 ORDER BY sum(y) LIMIT 1",
		"SELECT sum(y) AS __g0, x FROM pairs GROUP BY x ORDER BY x LIMIT 1",
	} {
		if !h.check(q) {
			t.Errorf("did not distribute %s", q)
		}
	}
	// The parser can produce an identical name and alias, but only the
	// planner marks the stage. Both references survive cloning the plan.
	h.exec("CREATE TEMP TABLE __igloo_partials_0 AS SELECT 1 AS x")
	q := "SELECT count(*) FROM pairs UNION ALL SELECT count(*) FROM __igloo_partials_0 AS __igloo_p"
	if !h.check(q) {
		t.Fatal("did not distribute the first branch")
	}
	plan := h.planOf(q)
	var marked, user int
	walk(clone(plan.final), func(n node) bool {
		if str(n["table_name"]) == "__igloo_partials_0" {
			if isStageRef(n) {
				marked++
			} else {
				user++
			}
		}
		return true
	})
	if marked != 1 || user != 1 {
		t.Errorf("stage refs %d, user refs %d", marked, user)
	}
}
