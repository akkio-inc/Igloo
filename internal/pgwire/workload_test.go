package pgwire

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/audit"
	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/catalog"
	"github.com/akkio-inc/igloo/internal/distributed"
	"github.com/akkio-inc/igloo/internal/workload"
)

// lastQuery is the newest history record of user whose text has prefix.
func lastQuery(t *testing.T, cs *catalogServer, user, prefix string) audit.Query {
	t.Helper()
	qs, err := cs.history.Queries(context.Background(), audit.Viewer{All: true}, audit.Page{})
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range qs {
		if q.User == user && strings.HasPrefix(q.Text, prefix) {
			return q
		}
	}
	t.Fatalf("no statement of %s starting %q in the history", user, prefix)
	return audit.Query{}
}

func TestQueryTags(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t, func(o *Options) { o.Pool = "acme" })
	ctx := context.Background()
	for name, mode := range modes {
		t.Run(name, func(t *testing.T) {
			conn := cs.testServer.admin(t, mode)
			var tag string
			if err := conn.QueryRow(ctx, "SHOW query_tag").Scan(&tag); err != nil || tag != "" {
				t.Fatalf("no tag yet: %q %v", tag, err)
			}
			mustExec(t, conn, "SET query_tag = 'client:acme;campaign:q4'")
			if err := conn.QueryRow(ctx, "SHOW query_tag").Scan(&tag); err != nil || tag != "client:acme;campaign:q4" {
				t.Fatalf("after SET: %q %v", tag, err)
			}
			mustExec(t, conn, "SELECT 42 AS tagged_"+name)
			mustExec(t, conn, "ALTER SESSION SET QUERY_TAG = 'client:it''s'")
			if err := conn.QueryRow(ctx, "SHOW query_tag").Scan(&tag); err != nil || tag != "client:it's" {
				t.Fatalf("ALTER SESSION SET: %q %v", tag, err)
			}
			mustExec(t, conn, "RESET query_tag")
			mustExec(t, conn, "SELECT 43 AS untagged_"+name)
			// The statements of a query run one at a time, so a tag set
			// there applies to those after it.
			if _, err := conn.Exec(ctx, "SET query_tag = 'a'; SELECT 1"); err != nil {
				t.Errorf("a tag followed by more SQL: %v", err)
			}
			if err := conn.QueryRow(ctx, "SHOW query_tag").Scan(&tag); err != nil || tag != "a" {
				t.Errorf("after SET with more SQL: %q %v", tag, err)
			}
			mustExec(t, conn, "RESET query_tag")
		})
	}
	q := lastQuery(t, cs, "igloo", "SELECT 42 AS tagged_simple")
	if q.QueryTag != "client:acme;campaign:q4" || q.Pool != "acme" || q.Resources == nil || q.Resources.CPUTime <= 0 {
		t.Errorf("tagged statement: tag %q, pool %q, resources %+v", q.QueryTag, q.Pool, q.Resources)
	}
	if q := lastQuery(t, cs, "igloo", "SELECT 43"); q.QueryTag != "" {
		t.Errorf("after RESET: tag %q", q.QueryTag)
	}
}

func TestRoleSettings(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	ctx := context.Background()
	mustExec(t, cs.admin, "CREATE ROLE acme")
	ana := cs.user(t, "ana", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, cs.admin, "GRANT acme TO ana")

	for _, sql := range []string{
		"ALTER ROLE acme SET query_tag = 'client:acme'",
		"ALTER ROLE reader SET statement_timeout TO '1h'",
		"ALTER ROLE acme SET max_concurrent_statements = 4",
		"ALTER USER ana SET memory_limit = '2GB'",
	} {
		mustExec(t, cs.admin, sql)
	}
	expectDenied(t, ana, "ALTER ROLE acme SET query_tag = 'client:other'", "admin")
	for sql, code := range map[string]string{
		"ALTER ROLE acme SET work_mem = '4MB'":                "42704",
		"ALTER ROLE acme SET max_concurrent_statements = 0":   "22023",
		"ALTER ROLE acme SET memory_limit = 'plenty'":         "22023",
		"ALTER ROLE acme SET statement_timeout = 'soon'":      "22023",
		"ALTER ROLE nobody SET query_tag = 'x'":               "42704",
		"ALTER USER acme SET query_tag = 'x'":                 "42704",
		"ALTER ROLE acme SET query_tag 'x'":                   "42601",
		"ALTER ROLE acme SET max_concurrent_statements = 1.5": "22023",
		"ALTER ROLE acme SET max_concurrent_statements = 1.":  "42601",
		"ALTER ROLE acme RESET query_tag, statement_timeout":  "42601",
	} {
		if _, err := cs.admin.Exec(ctx, sql); pgCode(err) != code {
			t.Errorf("%s: want %s, got %v", sql, code, err)
		}
	}

	// ana's sessions take their default tag from their role.
	conn := connect(t, cs.url("ana", "ana-password"), pgx.QueryExecModeSimpleProtocol)
	var tag, timeout string
	if err := conn.QueryRow(ctx, "SHOW query_tag").Scan(&tag); err != nil || tag != "client:acme" {
		t.Errorf("default tag: %q %v", tag, err)
	}
	if err := conn.QueryRow(ctx, "SHOW statement_timeout").Scan(&timeout); err != nil || timeout != "1h" {
		t.Errorf("timeout: %q %v", timeout, err)
	}
	// A session can lower the limit but not lift it.
	mustExec(t, conn, "SET statement_timeout = '5min'")
	_ = conn.QueryRow(ctx, "SHOW statement_timeout").Scan(&timeout)
	mustExec(t, conn, "SET statement_timeout = 0")
	var lifted string
	_ = conn.QueryRow(ctx, "SHOW statement_timeout").Scan(&lifted)
	if timeout != "5min" || lifted != "1h" {
		t.Errorf("session timeouts: %q, then %q", timeout, lifted)
	}

	rows, err := conn.Query(ctx, "SHOW ROLE SETTINGS")
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	for rows.Next() {
		var kind, target, setting, value, by string
		var at time.Time
		if err := rows.Scan(&kind, &target, &setting, &value, &by, &at); err != nil {
			t.Fatal(err)
		}
		seen = append(seen, kind+" "+target+" "+setting+"="+value)
	}
	rows.Close()
	want := "built-in role reader statement_timeout=1h,role acme max_concurrent_statements=4,role acme query_tag=client:acme,user ana memory_limit=2GB"
	if strings.Join(seen, ",") != want {
		t.Errorf("SHOW ROLE SETTINGS:\n%s\nwant\n%s", strings.Join(seen, ","), want)
	}

	// Changes reach open sessions; RESET ALL clears a target.
	mustExec(t, cs.admin, "ALTER ROLE acme RESET query_tag")
	if err := conn.QueryRow(ctx, "SHOW query_tag").Scan(&tag); err != nil || tag != "" {
		t.Errorf("after RESET: %q %v", tag, err)
	}
	mustExec(t, cs.admin, "ALTER ROLE acme SET query_tag = DEFAULT")
	mustExec(t, cs.admin, "ALTER ROLE acme RESET ALL")
	mustExec(t, cs.admin, "DROP USER ana")
	settings, _ := cs.grants.Settings(ctx)
	if len(settings) != 1 || settings[0].Target != "reader" {
		t.Errorf("settings left: %+v", settings)
	}
}

// TestProfilingStaysOutOfTheWay checks that the profiler sessions run with
// changes nothing clients see, and measures only the statement it should.
func TestProfilingStaysOutOfTheWay(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	ctx := context.Background()
	var kind, plan string
	if err := cs.admin.QueryRow(ctx, "EXPLAIN ANALYZE SELECT count(*) FROM range(1000)").Scan(&kind, &plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "RANGE") {
		t.Errorf("EXPLAIN ANALYZE: %s %s", kind, plan)
	}
	if _, err := cs.admin.Exec(ctx, "SELECT 1/0 AS failed, error('boom')"); err == nil {
		t.Fatal("expected an error")
	}
	mustExec(t, cs.admin, "SELECT 42 AS measured")
	if q := lastQuery(t, cs, "igloo", "SELECT 1/0"); q.Resources != nil {
		t.Errorf("a failed statement has resources: %+v", q.Resources)
	}
	if q := lastQuery(t, cs, "igloo", "SELECT 42"); q.Resources == nil {
		t.Error("a statement after a failed one was not measured")
	}
	// Igloo's own commands are not measured.
	mustExec(t, cs.admin, "SET query_tag = 'x'")
	if q := lastQuery(t, cs, "igloo", "SET query_tag"); q.Resources != nil {
		t.Errorf("SET query_tag has resources: %+v", q.Resources)
	}
}

func TestRoleStatementTimeout(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	ctx := context.Background()
	rita := cs.user(t, "rita", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, cs.admin, "ALTER ROLE reader SET statement_timeout = '200ms'")
	start := time.Now()
	_, err := rita.Exec(ctx, slowQuery)
	if pgCode(err) != "57014" || time.Since(start) > 10*time.Second {
		t.Errorf("a reader's slow query: %v after %s", err, time.Since(start))
	}
	// Admins are not readers.
	mustExec(t, cs.admin, "SELECT count(*) FROM range(1000)")
}

func TestRoleConcurrencyLimit(t *testing.T) {
	t.Parallel()
	ctl := workload.NewController(0)
	cs := startCatalogServer(t, func(o *Options) { o.Workload = ctl })
	ctx := context.Background()
	mustExec(t, cs.admin, "CREATE ROLE batch")
	var conns []*pgx.Conn
	for _, name := range []string{"bea", "bo"} {
		conns = append(conns, cs.user(t, name, auth.RoleReader, pgx.QueryExecModeSimpleProtocol))
		mustExec(t, cs.admin, "GRANT batch TO "+name)
	}
	mustExec(t, cs.admin, "ALTER ROLE batch SET max_concurrent_statements = 1")

	// bea's slow query holds the role's one slot; bo's waits behind it
	// until its queued timeout, with a message that says so.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mustExec(t, conns[0], "SET statement_timeout = '3s'")
		_, _ = conns[0].Exec(ctx, slowQuery)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for ctl.Running("role batch") == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	mustExec(t, conns[1], "SET statement_queued_timeout = '300ms'")
	_, err := conns[1].Exec(ctx, "SELECT 1")
	if pgCode(err) != "57014" || !strings.Contains(err.Error(), "statement queued timeout") ||
		!strings.Contains(err.Error(), "the limit of 1 statement at once for role batch") {
		t.Errorf("queued past its queued timeout: %v", err)
	}
	// Its statement timeout counts only once it runs: a short one does not
	// end its wait. Once the slot is free, it runs, and the history says
	// how long it waited.
	mustExec(t, conns[1], "RESET statement_queued_timeout")
	mustExec(t, conns[1], "SET statement_timeout = '300ms'")
	if _, err := conns[1].Exec(ctx, "SELECT 2 AS after_wait"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	q := lastQuery(t, cs, "bo", "SELECT 2 AS after_wait")
	if q.Outcome != audit.OutcomeOK || q.Queued <= 0 {
		t.Errorf("waited statement: %+v", q)
	}
	// Other users are not held up.
	mustExec(t, cs.admin, "SELECT 3")
}

// TestReplicaConcurrencyLimit checks the replica's own limit of statements at
// once (IGLOO_MAX_CONCURRENT_STATEMENTS): queries of every user wait behind
// it, in order, and settings and catalog listings do not.
func TestReplicaConcurrencyLimit(t *testing.T) {
	t.Parallel()
	ctl := workload.NewController(0)
	ctl.LimitReplica(1)
	cs := startCatalogServer(t, func(o *Options) { o.Workload = ctl })
	ctx := context.Background()
	rita := cs.user(t, "rita", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	hal := cs.user(t, "hal", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	probe := cs.user(t, "probe", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)

	// hal's slow query holds the replica's one slot.
	mustExec(t, hal, "SET statement_timeout = '3s'")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = hal.Exec(ctx, slowQuery)
	}()
	// Once a probe's query waits, the slot is held.
	deadline := time.Now().Add(10 * time.Second)
	mustExec(t, probe, "SET statement_queued_timeout = '50ms'")
	for time.Now().Before(deadline) {
		if _, err := probe.Exec(ctx, "SELECT 0"); err != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mustExec(t, rita, "SET statement_queued_timeout = '300ms'")
	if got := texts(t, rita, "SHOW statement_queued_timeout"); len(got) != 1 || got[0] != "300ms" {
		t.Errorf("SHOW statement_queued_timeout: %v", got)
	}
	_, err := rita.Exec(ctx, "SELECT 1")
	if pgCode(err) != "57014" || !strings.Contains(err.Error(), "the replica's limit of 1 statement at once") {
		t.Errorf("a query behind the replica's limit: %v", err)
	}
	// Settings and listings go ahead of it.
	start := time.Now()
	mustExec(t, rita, "SET query_tag = 'x'")
	if n := count(t, rita, "SELECT count(*) FROM information_schema.schemata WHERE schema_name = 'main'"); n < 1 || time.Since(start) > 2*time.Second {
		t.Errorf("a listing behind the replica's limit: %d after %s", n, time.Since(start))
	}
	// Once the slot is free, the query runs.
	mustExec(t, rita, "RESET statement_queued_timeout")
	if n := count(t, rita, "SELECT 2"); n != 2 {
		t.Errorf("after the wait: %d", n)
	}
	wg.Wait()
}

func TestMemoryReservations(t *testing.T) {
	t.Parallel()
	ctl := workload.NewController(1 << 30)
	cs := startCatalogServer(t, func(o *Options) { o.Workload = ctl })
	ctx := context.Background()
	ana := cs.user(t, "ana", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, cs.admin, "ALTER USER ana SET memory_limit = '600MiB'")

	// Another statement holds most of the replica's query memory.
	release, _, err := ctl.Admit(ctx, workload.Limits{Memory: 600 << 20})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, ana, "SET statement_queued_timeout = '200ms'")
	if _, err := ana.Exec(ctx, "SELECT 1"); pgCode(err) != "57014" || !strings.Contains(err.Error(), "memory") {
		t.Errorf("a reservation that does not fit: %v", err)
	}
	// It starts once the memory is free.
	mustExec(t, ana, "RESET statement_queued_timeout")
	go func() {
		time.Sleep(100 * time.Millisecond)
		release()
	}()
	mustExec(t, ana, "SELECT 1 AS reserved")
	if q := lastQuery(t, cs, "ana", "SELECT 1 AS reserved"); q.Queued < 50*time.Millisecond {
		t.Errorf("queued %s", q.Queued)
	}
	// A user without a role reservation can repeat a known small query even
	// when all memory is reserved. A first-seen query would wait its patience.
	mustExec(t, cs.admin, "SELECT 2")
	mustExec(t, cs.admin, "SET statement_queued_timeout = '300ms'")
	release, _, _ = ctl.Admit(ctx, workload.Limits{Memory: 1 << 40})
	defer release()
	mustExec(t, cs.admin, "SELECT 2")
}

// TestUnseenSlightStartsAtOnce checks that a statement nothing like has run of
// starts at once beside another such when its plan says it holds little, as a
// dashboard's tile does, and that one whose plan says it may hold much waits.
func TestUnseenSlightStartsAtOnce(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	ctx := context.Background()
	cat, err := catalog.Open(ctx, vc.cfg)
	if err != nil {
		t.Fatal(err)
	}
	scanner, err := distributed.NewScanner(distributed.NewIceberg(cat))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = scanner.Close() })
	// Sixteen times what its plan says it holds must be under a sixteenth of 64
	// MiB: a distinct count of 300,000 strings is over, a sum of a few rows holds
	// next to nothing.
	ctl := workload.NewController(64 << 20)
	ctl.LimitReplica(8)
	r := vc.replica(t, func(o *Options) { o.Scanner, o.Workload = scanner, ctl })
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	for _, q := range []string{
		"CREATE SCHEMA IF NOT EXISTS lake.public",
		"CREATE TABLE lake.public.tiles AS SELECT i AS day, i * 2 AS clicks FROM range(30) r(i)",
		"CREATE TABLE lake.public.labels AS SELECT md5(i::VARCHAR) AS label FROM range(5000) r(i)",
		"CREATE TABLE lake.public.people AS SELECT md5(CAST(i AS VARCHAR)) AS person FROM range(300000) r(i)",
	} {
		mustExec(t, admin, q)
	}
	const moderate = "SELECT count(DISTINCT label) FROM lake.public.labels"
	full, _, err := ctl.Admit(ctx, workload.Limits{Memory: ctl.Budget()})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, admin, "SET statement_queued_timeout = '300ms'")
	if _, err := admin.Exec(ctx, moderate); pgCode(err) != "57014" {
		t.Fatalf("moderate plan with all memory reserved: %v", err)
	}
	// EXPLAIN with a NULL parameter can fold the scan away. That gives no
	// estimate for the actual parameter, even though a catalog table is known.
	bound := r.admin(t, pgx.QueryExecModeExec)
	mustExec(t, bound, "SET statement_queued_timeout = '300ms'")
	const parameterized = "SELECT count(DISTINCT label) FROM lake.public.labels WHERE label <> $1"
	if _, err := bound.Exec(ctx, parameterized, "x"); pgCode(err) != "57014" {
		t.Fatalf("plan with a placeholder under pressure: %v", err)
	}
	const noCatalog = "SELECT count(DISTINCT i) FROM range(5000) r(i)"
	if _, err := admin.Exec(ctx, noCatalog); pgCode(err) != "57014" {
		t.Fatalf("first-seen plan without catalog statistics under pressure: %v", err)
	}
	full()
	// The same first-seen plan can now run beside one unknown statement.
	release, _, err := ctl.Admit(ctx, workload.Limits{Counted: true, Unseen: true})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	mustExec(t, admin, "SET statement_queued_timeout = '2s'")
	expectRows(t, admin, moderate, "5000")
	start := time.Now()
	expectRows(t, admin, "SELECT CAST(sum(clicks) AS BIGINT) FROM lake.public.tiles WHERE day < 7", "42")
	if took := time.Since(start); took > time.Second {
		t.Errorf("a slight statement took %s beside an unseen one", took)
	}
	if _, err := admin.Exec(ctx, "SELECT count(DISTINCT person) FROM lake.public.people"); pgCode(err) != "57014" || !strings.Contains(err.Error(), "waited") {
		t.Errorf("a statement that may hold much, beside an unseen one: %v", err)
	}
	// Once the other has ended, it starts.
	release()
	expectRows(t, admin, "SELECT count(DISTINCT person) FROM lake.public.people", "300000")
	expectRows(t, admin, noCatalog, "5000")
	if got := count(t, bound, parameterized, "x"); got != 5000 {
		t.Errorf("parameterized query once admitted: %d rows", got)
	}
}

func TestUnseenWithBesidePlannedQuery(t *testing.T) {
	vc := newViewCatalog(t)
	cat, err := catalog.Open(t.Context(), vc.cfg)
	if err != nil {
		t.Fatal(err)
	}
	scanner, err := distributed.NewScanner(distributed.NewIceberg(cat))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = scanner.Close() })
	ctl := workload.NewController(64 << 20)
	ctl.LimitReplica(4)
	r := vc.replica(t, func(o *Options) { o.Scanner, o.Workload = scanner, ctl })
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE SCHEMA IF NOT EXISTS lake.public")
	mustExec(t, admin, "CREATE TABLE lake.public.labels AS SELECT md5(i::VARCHAR) AS label FROM range(5000) r(i)")
	mustExec(t, admin, "SET statement_queued_timeout = '1s'")
	unseen := workload.Limits{Unseen: true, Counted: true}
	heavy, _, err := ctl.Admit(t.Context(), unseen)
	if err != nil {
		t.Fatal(err)
	}
	defer heavy()
	tile, _, err := ctl.AdmitPlanned(t.Context(), unseen, func(context.Context) (int64, bool) { return 256 << 10, true })
	if err != nil {
		t.Fatal(err)
	}
	defer tile()
	expectRows(t, admin, "WITH tile AS (SELECT label FROM lake.public.labels) SELECT count(DISTINCT label) FROM tile", "5000")
}

func TestAdmissionLightRunAfterMemoryFailure(t *testing.T) {
	const gib = 1 << 30
	ctl := workload.NewController(16 * gib)
	ctl.EstimateFromHistory(1)
	ctl.WeighCosts(4, workload.LightCPU)
	ctl.ObserveUnfinished("report", 12*gib)
	ctl.Observe("report", 1<<20)
	ctl.ObserveCost("report", time.Millisecond)
	sess := &session{wl: workloadState{controller: ctl, counted: true, shape: "report"}}
	done, _, err := sess.admit(t.Context(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if got := ctl.Memory().Reserved; got != 9*gib {
		t.Errorf("a fast completion left %d bytes reserved, want 9 GiB", got)
	}
}

func TestAdmissionPlannedReservationForRetry(t *testing.T) {
	const gib = 1 << 30
	ctl := workload.NewController(16 * gib)
	first, _, _ := ctl.Admit(t.Context(), workload.Limits{Unseen: true})
	defer first()
	sess := &session{wl: workloadState{controller: ctl, counted: true, shape: "tile",
		planned: func(context.Context) (int64, bool) { return 64 << 20, true }}}
	done, _, err := sess.admit(t.Context(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if got := sess.wl.reserved; got != gib || got != ctl.Memory().Reserved {
		t.Errorf("session reserved %d bytes, controller reserved %d", got, ctl.Memory().Reserved)
	}
}

// TestWorkloadKeysAcrossFlattenForms runs a statement in Snowflake's dialect whose
// FLATTEN takes one form, then the other (see flattenForm), and checks that its runs
// share one shape and one exact key, as the same statement from the client does: by
// DuckDB's text they were new again, and waited as statements nothing is known of do.
func TestWorkloadKeysAcrossFlattenForms(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	store := audit.NewMemoryStore(1000, 1000)
	r := vc.replica(t, func(o *Options) {
		o.Audit = audit.New(store, audit.Options{}, slog.New(slog.DiscardHandler))
	})
	sf := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, sf, "SET sql_dialect = 'snowflake'")
	mustExec(t, sf, "create table lake.public.fl (a array)")
	mustExec(t, sf, "insert into lake.public.fl select array_construct('x', 'y', 'z')")
	for range 3 {
		if got := rawTexts(t, sf, "select f.value::string from lake.public.fl as t, lateral flatten(input => t.a) as f order by 1"); !slices.Equal(got, []string{"x", "y", "z"}) {
			t.Fatalf("got %q", got)
		}
	}
	shapes, exacts, forms := map[string]bool{}, map[string]bool{}, map[bool]bool{}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		qs, err := store.Queries(context.Background(), audit.Viewer{All: true}, audit.Page{})
		if err != nil {
			t.Fatal(err)
		}
		clear(shapes)
		clear(exacts)
		clear(forms)
		runs := 0
		for _, q := range qs {
			if q.FlattenKey != "" {
				runs++
				shapes[q.Shape], exacts[q.Exact], forms[q.FlattenLists] = true, true, true
			}
		}
		if runs >= 3 {
			break
		}
	}
	if len(forms) != 2 {
		t.Fatalf("the FLATTEN took forms %v in 3 runs, not both", forms)
	}
	if len(shapes) != 1 || len(exacts) != 1 {
		t.Errorf("in both forms: %d shapes, %d exact keys", len(shapes), len(exacts))
	}
}

// TestStatementShape checks the shapes that reservations learn by: the same
// for a statement sent again with other literals or comments, other for
// another statement or a name with other digits.
func TestStatementShape(t *testing.T) {
	base := statementShape("SELECT a, count(*) FROM t WHERE id = 'x1' AND day >= DATE '2025-01-01' LIMIT 10")
	for _, same := range []string{
		"SELECT a, count(*) FROM t WHERE id = 'other' AND day >= DATE '2026-12-31' LIMIT 75",
		"SELECT a, count(*) /* a dashboard's chart */ FROM t WHERE id = 'x1' AND day >= DATE '2025-01-01' LIMIT 1.5e3",
	} {
		if statementShape(same) != base {
			t.Errorf("%q has another shape", same)
		}
	}
	for _, other := range []string{
		"SELECT a, count(*) FROM u WHERE id = 'x1' AND day >= DATE '2025-01-01' LIMIT 10",
		"SELECT b, count(*) FROM t WHERE id = 'x1' AND day >= DATE '2025-01-01' LIMIT 10",
	} {
		if statementShape(other) == base {
			t.Errorf("%q has the same shape", other)
		}
	}
	// A limit's number masks but for none, which runs nothing.
	if statementShape("SELECT * FROM t LIMIT 10") != statementShape("SELECT * FROM t LIMIT 10000") ||
		statementShape("SELECT * FROM t LIMIT 0") == statementShape("SELECT * FROM t LIMIT 10") ||
		statementShape("SELECT * FROM t LIMIT 0") != statementShape("SELECT * FROM t  limit  0") {
		t.Error("limits' shapes")
	}
	if statementShape(`SELECT * FROM demo_x10.t`) == statementShape(`SELECT * FROM demo_x11.t`) ||
		statementShape(`SELECT "c1" FROM t`) == statementShape(`SELECT "c2" FROM t`) {
		t.Error("names with other digits have the same shape")
	}
}

func TestWorkloadCreateTableAsShape(t *testing.T) {
	for _, prefix := range []string{"CREATE TABLE ", "create temporary table if not exists ",
		"/* header */ CREATE OR REPLACE TEMP TABLE ", "CREATE TABLE data.", `CREATE TABLE "catalog"."s.ch".`} {
		const source = " AS SELECT value FROM source_1 LIMIT 8"
		base := statementShape(prefix + "scratch_123" + source)
		for _, target := range []string{"scratch_456", `"scratch.45""6"`, "result"} {
			if statementShape(prefix+target+source) != base {
				t.Errorf("different shape for %s%s", prefix, target)
			}
		}
	}
	for _, pair := range [][2]string{
		{"CREATE TABLE a.t AS SELECT 1", "CREATE TABLE b.t AS SELECT 1"},
		{"CREATE TABLE c.s.t AS SELECT 1", "CREATE TABLE d.s.t AS SELECT 1"},
		{"CREATE TABLE t AS SELECT * FROM source_1", "CREATE TABLE u AS SELECT * FROM source_2"},
		{"CREATE TABLE t AS SELECT * FROM t LIMIT 0", "CREATE TABLE u AS SELECT * FROM t LIMIT 5"},
		{"CREATE TABLE t (i INTEGER)", "CREATE TABLE u (i INTEGER)"},
		{"CREATE VIEW t AS SELECT 1", "CREATE VIEW u AS SELECT 1"},
	} {
		if statementShape(pair[0]) == statementShape(pair[1]) {
			t.Errorf("same shape for %q and %q", pair[0], pair[1])
		}
	}
}

func TestWorkloadCreateTableAsLearnsReservation(t *testing.T) {
	t.Parallel()
	ctl := workload.NewController(8 << 20)
	ctl.EstimateFromHistory(1)
	store := audit.NewMemoryStore(100, 100)
	r := newViewCatalog(t).replica(t, func(o *Options) {
		o.Workload = ctl
		o.Audit = audit.New(store, audit.Options{}, slog.New(slog.DiscardHandler))
	})
	conn := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, conn, "CREATE TABLE lake.public.source_data AS SELECT i, md5(i::VARCHAR) AS label FROM range(30000) r(i)")
	reserved := make(chan int64, 2)
	r.srv.beforeFill = func(context.Context) { reserved <- ctl.Memory().Reserved }
	for _, tc := range []struct{ prefix, source string }{
		{"CREATE TABLE lake.public.", " AS SELECT label FROM lake.public.source_data ORDER BY label"},
		{"CREATE OR REPLACE TEMP TABLE ", " AS SELECT md5(i::VARCHAR) AS label FROM range(30000) r(i) ORDER BY label"},
	} {
		first := tc.prefix + "scratch_101" + tc.source
		second := tc.prefix + "scratch_202" + tc.source
		mustExec(t, conn, first)
		mustExec(t, conn, second)
		qs, err := store.Queries(t.Context(), audit.Viewer{All: true}, audit.Page{})
		if err != nil {
			t.Fatal(err)
		}
		var fills []audit.Query
		for _, q := range qs {
			if q.Text == first || q.Text == second {
				fills = append(fills, q)
			}
		}
		if len(fills) != 2 || fills[0].Shape == "" || fills[0].Shape != fills[1].Shape || fills[0].Exact == fills[1].Exact {
			t.Fatalf("expected one shape and two exact keys for the fills: %+v", fills)
		}
		for _, q := range fills {
			if q.Resources == nil || q.Resources.MemoryAllocated <= 0 {
				t.Errorf("missing fill profile for %q: %+v", q.Text, q.Resources)
			}
		}
		if bytes, seen := ctl.Reserve("", fills[0].Shape); !seen || bytes <= 0 {
			t.Errorf("reservation for another %s target: %d bytes, seen %t", tc.prefix, bytes, seen)
		}
	}
	// The catalog fill hook observes the reservations actually in use.
	if len(reserved) != 2 {
		t.Fatalf("observed %d catalog fills, want 2", len(reserved))
	}
	if a, b := <-reserved, <-reserved; a != 0 || b <= 0 {
		t.Errorf("bytes reserved during the two catalog fills: %d, %d", a, b)
	}
}

// TestWorkloadShapeFollowsSearchPath checks that a statement naming its
// tables bare has a shape of its own on each search path, as it reads
// other tables there, and the same shape again on the same path; the
// history keeps it.
func TestWorkloadShapeFollowsSearchPath(t *testing.T) {
	t.Parallel()
	store := audit.NewMemoryStore(1000, 1000)
	history := audit.New(store, audit.Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := startServer(t, func(o *Options) { o.Audit = history })
	conn := ts.admin(t, pgx.QueryExecModeSimpleProtocol)
	for _, q := range []string{"CREATE SCHEMA small", "CREATE TABLE small.visits AS SELECT 1 AS id",
		"CREATE SCHEMA large", "CREATE TABLE large.visits AS SELECT i AS id FROM range(1000) r(i)"} {
		mustExec(t, conn, q)
	}
	const q = "SELECT count(*) FROM visits WHERE id >= 0"
	for _, path := range []string{"small", "small", "large"} {
		mustExec(t, conn, "SET search_path = '"+path+"'")
		rawTexts(t, conn, q)
	}
	ctx := context.Background()
	qs, err := store.Queries(ctx, audit.Viewer{All: true}, audit.Page{Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	var shapes []string
	for _, r := range qs {
		if r.Text == q {
			shapes = append(shapes, r.Shape)
		}
	}
	// Newest first: large, then small twice.
	if len(shapes) != 3 || shapes[0] == "" || shapes[0] == shapes[1] || shapes[1] != shapes[2] {
		t.Errorf("shapes on the paths small, small, large: %q, want one for each path", shapes)
	}
}

// TestReplicaLimitCountsCreateTableAs checks that CREATE TABLE ... AS of an
// Iceberg table waits behind the replica's limit, as its documentation says,
// holding nothing while it does: other DDL goes ahead of it.
func TestReplicaLimitCountsCreateTableAs(t *testing.T) {
	t.Parallel()
	ctl := workload.NewController(0)
	ctl.LimitReplica(1)
	env := startRefreshServer(t, func(o *Options) { o.Workload = ctl })
	admin := env.admin
	ctx := context.Background()
	holder := env.testServer.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, holder, "SET statement_timeout = '4s'")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = holder.Exec(ctx, slowQuery)
	}()
	probe := env.testServer.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, probe, "SET statement_queued_timeout = '50ms'")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := probe.Exec(ctx, "SELECT 0"); err != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mustExec(t, admin, "SET statement_queued_timeout = '200ms'")
	_, err := admin.Exec(ctx, "CREATE TABLE behind AS SELECT 1 AS a")
	if pgCode(err) != "57014" || !strings.Contains(err.Error(), "the replica's limit of 1 statement at once") {
		t.Errorf("CREATE TABLE ... AS behind the replica's limit: %v", err)
	}
	start := time.Now()
	mustExec(t, probe, "RESET statement_queued_timeout")
	mustExec(t, probe, "CREATE TABLE other_ddl (a INTEGER)")
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("other DDL took %s behind it", d)
	}
	wg.Wait()
	mustExec(t, admin, "RESET statement_queued_timeout")
	mustExec(t, admin, "CREATE TABLE behind AS SELECT 1 AS a")
	if n := count(t, admin, "SELECT count(*) FROM behind"); n != 1 {
		t.Errorf("after the wait: %d rows", n)
	}
}

// TestStatementExact checks what makes statements the same text: their literals do,
// and their comments and white space do not.
func TestStatementExact(t *testing.T) {
	a := statementExact("SELECT  x FROM t /* run 1 */ WHERE a = 'one' AND b = 2")
	for _, same := range []string{"SELECT x FROM t WHERE a = 'one' AND b = 2", "SELECT x\nFROM t -- run 2\nWHERE a = 'one' AND b = 2"} {
		if got := statementExact(same); got != a {
			t.Errorf("%q: %q, want %q", same, got, a)
		}
	}
	for _, other := range []string{"SELECT x FROM t WHERE a = 'two' AND b = 2", "SELECT x FROM t WHERE a = 'one' AND b = 3"} {
		if statementExact(other) == a {
			t.Errorf("%q is the same as %q", other, a)
		}
	}
}

func TestTransactionEndBypassesOccupiedSlot(t *testing.T) {
	ctl := workload.NewController(0)
	cs := startCatalogServer(t, func(o *Options) { o.Workload = ctl })
	conn := cs.user(t, "writer1", auth.RoleWriter, pgx.QueryExecModeExec)
	mustExec(t, cs.admin, "ALTER ROLE writer SET max_concurrent_statements=1")
	mustExec(t, conn, "SET statement_queued_timeout='200ms'")
	for _, end := range []string{"COMMIT", "ROLLBACK"} {
		mustExec(t, conn, "BEGIN")
		mustExec(t, conn, "INSERT INTO lake.public.orders VALUES (3,30)")
		release, _, err := ctl.Admit(t.Context(), workload.Limits{Slots: workload.Slots{Key: "role writer", Max: 1}})
		if err != nil {
			t.Fatal(err)
		}
		tag, err := conn.Exec(t.Context(), end)
		release()
		if err != nil || tag.String() != end || conn.PgConn().TxStatus() != 'I' {
			t.Fatalf("%s: %v %v status %c", end, tag, err, conn.PgConn().TxStatus())
		}
		if n := count(t, cs.admin, "SELECT count(*) FROM lake.public.orders"); n != 3 {
			t.Fatalf("%s: %d rows", end, n)
		}
	}
}

func TestAdmissionBeforeCatalogExecutionLock(t *testing.T) {
	ctl := workload.NewController(0)
	cs := startCatalogServer(t, func(o *Options) { o.Workload = ctl })
	a := cs.user(t, "worker_a", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)
	b := cs.user(t, "worker_b", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, cs.admin, "ALTER ROLE writer SET max_concurrent_statements=1")
	mustExec(t, b, "SET statement_queued_timeout='5s'")
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	const read = "SELECT 1 AS bind_barrier"
	cs.srv.failLocal = func(ctx context.Context, st *statement) error {
		if st.query == read {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 3)
	run := func(conn *pgx.Conn, q string) { _, err := conn.Exec(ctx, q); done <- err }
	go run(a, read)
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("reader did not reach barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go run(b, "CREATE TEMP TABLE scratch(i INTEGER)")
	for ctl.Memory().Waiting == 0 {
		select {
		case err := <-done:
			t.Fatalf("DDL did not queue: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	go run(cs.admin, "SELECT count(*) FROM duckdb_tables()")
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued DDL prevented an unrelated catalog read")
	}
	resume()
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
