package pgwire

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestResultCacheOwnTables checks that a result is kept as one of the tables
// its statement reads, and not of those that others load while it is prepared:
// a replica that has just started, which loads every table's schema, and
// another session. An answer from the cache asks the catalog about each table
// it is kept as one of. With 40 tables a query of one took 40 loads to answer.
func TestResultCacheOwnTables(t *testing.T) {
	t.Parallel()
	const others = 40
	vc := newViewCatalog(t)
	setup := vc.replica(t).admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, setup, "CREATE SCHEMA IF NOT EXISTS lake.public")
	mustExec(t, setup, "CREATE TABLE lake.public.own AS SELECT i AS v FROM range(10) r(i)")
	mustExec(t, setup, "CREATE TABLE lake.public.viewed AS SELECT i AS w FROM range(5) r(i)")
	mustExec(t, setup, "CREATE VIEW lake.public.seen AS SELECT w FROM lake.public.viewed")
	var all []string
	for i := range others {
		mustExec(t, setup, fmt.Sprintf("CREATE TABLE lake.public.other%d AS SELECT %d AS id", i, i))
		all = append(all, fmt.Sprintf("SELECT id FROM lake.public.other%d", i))
	}
	metrics := NewMetrics(prometheus.NewRegistry())
	r := vc.replica(t, func(o *Options) {
		o.ResultCacheSize = 64 << 20
		o.Metrics = metrics
	})
	admin, busy := r.admin(t, pgx.QueryExecModeSimpleProtocol), r.admin(t, pgx.QueryExecModeSimpleProtocol)
	unprepared := func() float64 { return testutil.ToFloat64(metrics.resultCache.WithLabelValues("unprepared")) }
	// So the background pass has only the other tables left to load.
	texts(t, admin, "SELECT count(*) FROM lake.public.own, lake.public.seen")

	// loads counts the loads of tables that reach the catalog while do runs.
	loads := func(do func()) map[string]int {
		var mu sync.Mutex
		n := map[string]int{}
		vc.fake.BeforeLoad(func(table string, h http.Header) {
			mu.Lock()
			defer mu.Unlock()
			n[table]++
			if h.Get("X-Igloo-Connection") != "" {
				t.Errorf("the load of %s reached the catalog with Igloo's own header", table)
			}
		})
		do()
		vc.fake.BeforeLoad(nil)
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(n)
	}
	// In this order: once a session has loaded the tables, a replica that
	// starts has none left to.
	for _, c := range []struct {
		name string
		load func() error
	}{
		{"a replica starting", func() error { return r.eng.WarmSchemas(context.Background()) }},
		{"another session", func() error {
			_, err := busy.Exec(context.Background(), strings.Join(all, " UNION ALL "))
			return err
		}},
	} {
		name := c.name
		t.Run(name, func(t *testing.T) {
			// The query starts once the others have begun to load their
			// tables, and loads its own while they load most of them.
			begun, started, enough := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var first, once sync.Once
			var mu sync.Mutex
			seen := 0
			wait := func(c chan struct{}, what string) {
				select {
				case <-c:
				case <-time.After(5 * time.Second):
					t.Errorf("%s did not happen", what)
				}
			}
			vc.fake.BeforeLoad(func(table string, _ http.Header) {
				if table == "public.own" {
					once.Do(func() { close(started) })
					wait(enough, "the others' loads")
					return
				}
				if !strings.HasPrefix(table, "public.other") {
					return
				}
				first.Do(func() { close(begun) })
				wait(started, "the query's load")
				mu.Lock()
				defer mu.Unlock()
				// As many may still wait for their answers as load at once.
				if seen++; seen == others-5 {
					close(enough)
				}
			})
			defer vc.fake.BeforeLoad(nil)
			done := make(chan error, 1)
			go func() { done <- c.load() }()
			wait(begun, "the others' first load")
			q := "SELECT count(*), sum(v)::BIGINT, (SELECT count(*) FROM lake.public.seen), '" + name + "' FROM lake.public.own"
			want := []string{"10|45|5|" + name}
			if got := texts(t, admin, q); !slices.Equal(got, want) {
				t.Fatalf("the query: %v, want %v", got, want)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if seen < others-5 {
				t.Fatalf("%d of the other tables were loaded while the query was prepared; nothing was tested", seen)
			}

			before := unprepared()
			n := loads(func() {
				if got := texts(t, admin, q); !slices.Equal(got, want) {
					t.Errorf("the kept result: %v, want %v", got, want)
				}
			})
			if unprepared() != before+1 {
				t.Error("the query was not answered from the cache")
			}
			if got := slices.Sorted(maps.Keys(n)); !slices.Equal(got, []string{"public.own", "public.viewed"}) {
				t.Errorf("an answer from the cache asked the catalog about %d tables: %v", len(got), got)
			}
		})
	}

	// Each table it reads still counts, one read through a view included.
	q := "SELECT count(*), (SELECT count(*) FROM lake.public.seen) FROM lake.public.own"
	for _, step := range []struct{ sql, want string }{
		{"", "10|5"},
		{"INSERT INTO lake.public.own VALUES (100)", "11|5"},
		{"INSERT INTO lake.public.viewed VALUES (100)", "11|6"},
	} {
		if step.sql != "" {
			mustExec(t, setup, step.sql)
		}
		for range 2 {
			if got := texts(t, admin, q); !slices.Equal(got, []string{step.want}) {
				t.Errorf("after %q through another replica: %v, want %v", step.sql, got, step.want)
			}
		}
	}
}
