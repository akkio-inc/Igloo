package pgwire

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/jeroenrinzema/psql-wire/pkg/buffer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/akkio-inc/igloo/internal/audit"
)

func TestPortalEndsWithTransaction(t *testing.T) {
	ts := startServer(t)
	for _, end := range []string{"ROLLBACK", "COMMIT"} {
		t.Run(end, func(t *testing.T) {
			c := rawProtocol(t, ts.admin(t, pgx.QueryExecModeExec))
			bind := &pgproto3.Bind{PreparedStatement: "s", DestinationPortal: "p"}
			next := &pgproto3.Execute{Portal: "p", MaxRows: 1}
			c.expect('T', "", &pgproto3.Query{String: "BEGIN"})
			r := c.expect('T', "", &pgproto3.Parse{Name: "s", Query: "SELECT * FROM range(3)"}, bind, next, &pgproto3.Sync{})
			if !slices.Equal(r.rows, []string{"0"}) || r.suspended != 1 {
				t.Fatalf("first fetch: %+v", r)
			}
			c.expect('T', "", &pgproto3.Query{String: "DECLARE saved CURSOR WITH HOLD FOR SELECT 42; COMMIT; BEGIN"})
			r = c.expect('T', "", &pgproto3.Describe{ObjectType: 'P', Name: "saved"}, bind, next, &pgproto3.Sync{})
			if !slices.Equal(r.rows, []string{"0"}) || r.suspended != 1 {
				t.Fatalf("rebound portal: %+v", r)
			}
			c.expect('T', "", &pgproto3.Query{String: end + "; BEGIN"})
			r = c.expect('E', "34000", next, &pgproto3.Sync{})
			if len(r.rows) != 0 {
				t.Fatalf("previous transaction returned rows: %+v", r)
			}
			c.expect('I', "", &pgproto3.Query{String: "ROLLBACK"})
			r = c.expect('I', "", &pgproto3.Query{String: "FETCH ALL FROM saved"})
			if !slices.Equal(r.rows, []string{"42"}) {
				t.Fatalf("lost committed WITH HOLD cursor: %+v", r)
			}
		})
	}
}

func TestPortalResumeInFailedTransaction(t *testing.T) {
	ts := startServer(t)
	for _, end := range []string{"ROLLBACK", "COMMIT"} {
		t.Run(end, func(t *testing.T) {
			c := rawProtocol(t, ts.admin(t, pgx.QueryExecModeExec))
			c.expect('T', "", &pgproto3.Query{String: "BEGIN"})
			next := &pgproto3.Execute{Portal: "p", MaxRows: 1}
			r := c.expect('T', "", &pgproto3.Parse{Name: "s", Query: "SELECT * FROM range(3)"},
				&pgproto3.Bind{PreparedStatement: "s", DestinationPortal: "p"}, next,
				&pgproto3.Parse{Name: "end", Query: end}, &pgproto3.Bind{PreparedStatement: "end", DestinationPortal: "finish"},
				&pgproto3.Sync{})
			if !slices.Equal(r.rows, []string{"0"}) || r.suspended != 1 {
				t.Fatalf("first fetch: %+v", r)
			}
			c.expect('T', "", &pgproto3.Query{String: "SAVEPOINT recover"})
			c.expect('E', "26000", &pgproto3.Bind{PreparedStatement: "missing"}, &pgproto3.Sync{})
			for _, limit := range []uint32{1, 0} {
				r = c.expect('E', "25P02", &pgproto3.Execute{Portal: "p", MaxRows: limit}, &pgproto3.Sync{})
				if len(r.rows)+len(r.tags)+r.suspended != 0 {
					t.Fatalf("failed transaction advanced the portal: %+v", r)
				}
			}
			c.expect('T', "", &pgproto3.Query{String: "ROLLBACK TO SAVEPOINT recover"})
			r = c.expect('T', "", next, &pgproto3.Sync{})
			if !slices.Equal(r.rows, []string{"1"}) || r.suspended != 1 {
				t.Fatalf("resume after recovery: %+v", r)
			}
			c.expect('E', "26000", &pgproto3.Bind{PreparedStatement: "missing"}, &pgproto3.Sync{})
			r = c.expect('I', "", &pgproto3.Execute{Portal: "finish"}, &pgproto3.Sync{})
			if !slices.Equal(r.tags, []string{"ROLLBACK"}) {
				t.Fatalf("ending a failed block: %+v", r)
			}
		})
	}
}

func portalHistory(t *testing.T, store *audit.MemoryStore, query string) []audit.Query {
	t.Helper()
	qs, err := store.Queries(context.Background(), audit.Viewer{User: "igloo"}, audit.Page{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	return slices.DeleteFunc(qs, func(q audit.Query) bool { return q.Text != query })
}

func TestLimitedPortalCompletion(t *testing.T) {
	store := audit.NewMemoryStore(100, 10)
	metrics := NewMetrics(prometheus.NewRegistry())
	ts := startServer(t, func(o *Options) {
		o.Audit = audit.New(store, audit.Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		o.Metrics = metrics
	})
	ok := metrics.queries.WithLabelValues(audit.OutcomeOK)
	for _, tc := range []struct {
		name  string
		limit uint32
		close bool
	}{
		{"one_execute", 10, false},
		{"resume", 1, false},
		{"early_close", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := "SELECT i AS " + tc.name + " FROM range(3) t(i)"
			c := rawProtocol(t, ts.admin(t, pgx.QueryExecModeExec))
			c.expect('T', "", &pgproto3.Query{String: "BEGIN; SET query_tag='first'"})
			before := testutil.ToFloat64(ok)
			r := c.expect('T', "", &pgproto3.Parse{Name: "s", Query: query}, &pgproto3.Bind{PreparedStatement: "s", DestinationPortal: "p"},
				&pgproto3.Execute{Portal: "p", MaxRows: tc.limit}, &pgproto3.Sync{})
			want := int64(3)
			if tc.limit == 1 {
				if r.suspended != 1 || !slices.Equal(r.rows, []string{"0"}) {
					t.Fatalf("first fetch: %+v", r)
				}
				if qs := portalHistory(t, store, query); len(qs) != 0 || testutil.ToFloat64(ok) != before {
					t.Fatalf("suspension recorded success: %+v", qs)
				}
				if held := ts.srv.workload.Memory(); held.Running != 0 || held.Reserved != 0 {
					t.Fatalf("suspended portal retained %+v", held)
				}
				c.expect('T', "", &pgproto3.Query{String: "SET query_tag='later'"})
				before = testutil.ToFloat64(ok)
				if tc.close {
					want = 1
					c.expect('T', "", &pgproto3.Close{ObjectType: 'P', Name: "p"}, &pgproto3.Sync{})
				} else {
					r = c.expect('T', "", &pgproto3.Execute{Portal: "p"}, &pgproto3.Sync{})
				}
			}
			if !tc.close && !slices.Equal(r.tags, []string{"SELECT 3"}) {
				t.Fatalf("completion: %+v", r)
			}
			c.expect('T', "", &pgproto3.Close{ObjectType: 'S', Name: "s"}, &pgproto3.Sync{})
			qs := portalHistory(t, store, query)
			if len(qs) != 1 || qs[0].Rows != want || qs[0].Outcome != audit.OutcomeOK || qs[0].QueryTag != "first" {
				t.Fatalf("want one record for %d rows with the original tag, got %+v", want, qs)
			}
			if delta := testutil.ToFloat64(ok) - before; delta != 1 {
				t.Fatalf("counted %g successful executions", delta)
			}
		})
	}
}

func TestCachedPortalCompletion(t *testing.T) {
	store := audit.NewMemoryStore(100, 10)
	metrics := NewMetrics(prometheus.NewRegistry())
	env := startRefreshServer(t, func(o *Options) {
		o.ResultCacheSize = 64 << 20
		o.Audit = audit.New(store, audit.Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		o.Metrics = metrics
	})
	mustExec(t, env.admin, "CREATE TABLE lake.public.src AS SELECT i FROM range(3) t(i)")
	const query = "SELECT i, count(*) FROM lake.public.src GROUP BY i ORDER BY i"
	c := rawProtocol(t, env.testServer.admin(t, pgx.QueryExecModeExec))
	// The first statement looks up the result when it runs. The second
	// finds it at Parse, after the simple query warmed the cache.
	c.expect('I', "", &pgproto3.Parse{Name: "prepared", Query: query}, &pgproto3.Sync{})
	c.expect('I', "", &pgproto3.Query{String: query})
	c.expect('I', "", &pgproto3.Parse{Name: "memo", Query: query}, &pgproto3.Sync{})
	ok := metrics.queries.WithLabelValues(audit.OutcomeOK)
	for i, name := range []string{"prepared", "memo"} {
		before := testutil.ToFloat64(ok)
		r := c.exchange(&pgproto3.Bind{PreparedStatement: name, DestinationPortal: "p"},
			&pgproto3.Execute{Portal: "p", MaxRows: 1}, &pgproto3.Flush{})
		if !slices.Equal(r.rows, []string{"0"}) || testutil.ToFloat64(ok) != before || len(portalHistory(t, store, query)) != i+1 {
			t.Fatalf("%s: first fetch %+v, expected a pending result", name, r)
		}
		r = c.expect('I', "", &pgproto3.Execute{Portal: "p"}, &pgproto3.Sync{})
		qs := portalHistory(t, store, query)
		if !slices.Equal(r.rows, []string{"1", "2"}) || len(qs) != i+2 || qs[0].Rows != 3 ||
			qs[0].Outcome != audit.OutcomeOK || testutil.ToFloat64(ok) != before+1 {
			t.Fatalf("%s: final fetch %+v, history %+v", name, r, qs)
		}
	}
	if hits, memo := testutil.ToFloat64(metrics.resultCache.WithLabelValues("hit")),
		testutil.ToFloat64(metrics.resultCache.WithLabelValues("unprepared")); hits != 2 || memo != 1 {
		t.Fatalf("got %g cache hits, %g before preparation", hits, memo)
	}
}

func TestPortalDeliveryFailure(t *testing.T) {
	// Use the wire cache directly to break the connection deterministically
	// between two fetches. Zero-column rows need no connection type map.
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := audit.NewMemoryStore(100, 10)
	s := &Server{audit: audit.New(store, audit.Options{}, log), metrics: NewMetrics(prometheus.NewRegistry()), gov: &governance{}}
	sess := &session{}
	sess.user.Name = "igloo"
	const query = "SELECT FROM range(2)"
	stmts := wire.DefaultStatementCacheFn()
	if err := stmts.Set(ctx, "s", wire.NewStatement(func(_ context.Context, w wire.DataWriter, _ []wire.Parameter) error {
		tw := &tagWriter{DataWriter: w}
		res := &cachedResult{rows: [][]any{nil, nil}, tag: "SELECT 2"}
		err := res.replay(tw)
		s.recordResult(sess, tw, queryRecord{text: query, start: time.Now(), err: err})
		return err
	})); err != nil {
		t.Fatal(err)
	}
	stmt, err := stmts.Get(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	portals := wire.DefaultPortalCacheFn()
	if err := portals.Bind(ctx, "p", stmt, nil, nil); err != nil {
		t.Fatal(err)
	}
	w := buffer.NewWriter(log, io.Discard)
	if err := portals.Execute(ctx, "p", 1, nil, w); err != nil {
		t.Fatal(err)
	}
	reader, broken := io.Pipe()
	_ = reader.Close()
	defer broken.Close()
	w.Writer = broken
	if err := portals.Execute(ctx, "p", 0, nil, w); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("second fetch: %v", err)
	}
	portals.Close()
	qs := portalHistory(t, store, query)
	if len(qs) != 1 || qs[0].Rows != 1 || qs[0].Outcome != audit.OutcomeError || qs[0].SQLState == "" {
		t.Fatalf("delivery failure: %+v", qs)
	}
	if ok, failed := testutil.ToFloat64(s.metrics.queries.WithLabelValues(audit.OutcomeOK)),
		testutil.ToFloat64(s.metrics.queries.WithLabelValues(audit.OutcomeError)); ok != 0 || failed != 1 {
		t.Fatalf("counted %g successes, %g failures", ok, failed)
	}
}
