package pgwire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/tasks"
)

func TestErasureRejectsHistoricalViewInputs(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := vc.replica(t, func(o *Options) { o.Tasks = tasks.NewScheduler(tasks.NewMemoryStore(), tasks.Options{}) })
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	ctx := t.Context()
	v := &ViewRebuilder{}
	v.Bind(r.srv)
	mustExec(t, admin, "CREATE TABLE lake.public.events AS SELECT 1 AS n")
	_, old, err := r.srv.viewVersion(ctx, "public.events")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, admin, "DELETE FROM lake.public.events WHERE n = 1")
	mustExec(t, admin, fmt.Sprintf("CREATE VIEW lake.public.history AS SELECT * FROM lake.public.events AT (VERSION => %d)", old))
	mustExec(t, admin, "CREATE VIEW lake.public.indirect AS SELECT * FROM lake.public.history")
	mustExec(t, admin, "CREATE MATERIALIZED VIEW lake.public.nested AS SELECT * FROM lake.public.indirect")
	mustExec(t, admin, "CREATE MATERIALIZED VIEW lake.public.mixed AS SELECT * FROM lake.public.indirect UNION ALL SELECT * FROM lake.public.events")
	deps, err := v.ViewDependencies(ctx, []string{"public.events"})
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"nested", "mixed"} {
		if !slices.Equal(deps["public."+table], []string{"public.events"}) {
			t.Errorf("missing dependency of %s: %v", table, deps)
		}
		expectRows(t, admin, "SELECT n FROM lake.public."+table, "1")
		before, err := v.ViewVersion(ctx, "public."+table)
		if err != nil {
			t.Fatal(err)
		}
		b, err := v.RebuildView(ctx, "public."+table, time.Now())
		if err == nil || !strings.Contains(err.Error(), "cannot pin") || b.Version != "" {
			t.Errorf("%s: historical read certified as current: %+v, %v", table, b, err)
		}
		if after, err := v.ViewVersion(ctx, "public."+table); err != nil || after != before {
			t.Errorf("%s was replaced despite the historical read: %s -> %s, %v", table, before, after, err)
		}
	}
	mustExec(t, admin, "CREATE OR REPLACE VIEW lake.public.history AS SELECT * FROM lake.public.events AT (TIMESTAMP => now())")
	if b, err := v.RebuildView(ctx, "public.mixed", time.Now()); err == nil || !strings.Contains(err.Error(), "cannot pin") || b.Version != "" {
		t.Fatalf("indirect timestamp read certified as current: %+v, %v", b, err)
	}
	mustExec(t, admin, "CREATE OR REPLACE VIEW lake.public.history AS SELECT * FROM lake.public.events")
	if b, err := v.RebuildView(ctx, "public.mixed", time.Now()); err != nil || b.Inputs["public.events"] == "" {
		t.Fatalf("current ordinary view: %+v, %v", b, err)
	}
	expectRows(t, admin, "SELECT n FROM lake.public.mixed")
}

// Pause a replacement after its table is in place but before the new job
// is visible. A rebuild can still find the old definition at this point.
type replacingViewStore struct {
	tasks.Store
	replacing, resume, waiting chan struct{}
}

func (s *replacingViewStore) CreateJob(ctx context.Context, j tasks.Job, replace bool) error {
	if s.replacing != nil && j.Statement == "SELECT 2 AS n" {
		close(s.replacing)
		select {
		case <-s.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.Store.CreateJob(ctx, j, replace)
}

func (s *replacingViewStore) TryLease(ctx context.Context, key string) (tasks.Lease, bool, error) {
	l, ok, err := s.Store.TryLease(ctx, key)
	if !ok && err == nil {
		select {
		case s.waiting <- struct{}{}:
		default:
		}
	}
	return l, ok, err
}

func TestViewReplacementRechecksOwner(t *testing.T) {
	t.Parallel()
	store := &replacingViewStore{Store: tasks.NewMemoryStore(), waiting: make(chan struct{}, 1)}
	r := newViewCatalog(t).replica(t, func(o *Options) { o.Tasks = tasks.NewScheduler(store, tasks.Options{}) })
	walt := r.dbt(t)
	mustExec(t, walt, "CREATE DYNAMIC TABLE lake.public.projected TARGET_LAG = '1 hour' AS SELECT 1 AS n")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lease, ok, err := store.TryLease(ctx, tasks.JobKey(tasks.KindDynamicTable, "public.projected"))
	if err != nil || !ok {
		t.Fatalf("hold the original definition: %v", err)
	}
	replaced := make(chan error, 1)
	go func() {
		_, err := walt.Exec(ctx, "CREATE OR REPLACE MATERIALIZED VIEW lake.public.projected AS SELECT 2 AS n")
		replaced <- err
	}()
	select {
	case <-store.waiting:
		// The original owner no longer owns the definition when the
		// replacement takes its lease.
		err = store.DisownJobs(ctx, "walt", "walt (dropped)")
		lease.Release()
		if err != nil {
			t.Fatal(err)
		}
	case err := <-replaced:
		lease.Release()
		t.Fatalf("replacement bypassed the dynamic table's lease: %v", err)
	case <-ctx.Done():
		lease.Release()
		t.Fatal(ctx.Err())
	}
	if err := <-replaced; pgCode(err) != "42501" {
		t.Fatalf("replacement did not recheck ownership: %v", err)
	}
	expectRows(t, walt, "SELECT n FROM lake.public.projected", "1")
}

func TestErasureViewReplacementLease(t *testing.T) {
	t.Parallel()
	for _, ddl := range []string{"MATERIALIZED VIEW lake.public.projected", "DYNAMIC TABLE lake.public.projected TARGET_LAG = '1 hour'"} {
		t.Run(ddl, func(t *testing.T) {
			store := &replacingViewStore{tasks.NewMemoryStore(), make(chan struct{}), make(chan struct{}), make(chan struct{}, 1)}
			vc := newViewCatalog(t)
			r := vc.replica(t, func(o *Options) { o.Tasks = tasks.NewScheduler(store, tasks.Options{}) })
			admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
			mustExec(t, admin, "CREATE MATERIALIZED VIEW lake.public.projected AS SELECT 1 AS n")
			v := &ViewRebuilder{}
			v.Bind(r.srv)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			replaced := make(chan error, 1)
			go func() {
				_, err := admin.Exec(ctx, "CREATE OR REPLACE "+ddl+" AS SELECT 2 AS n")
				replaced <- err
			}()
			select {
			case <-store.replacing:
			case err := <-replaced:
				t.Fatalf("replacement never paused: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			rebuilt := make(chan error, 1)
			go func() {
				_, err := v.RebuildView(ctx, "public.projected", time.Now())
				rebuilt <- err
			}()
			select {
			case <-store.waiting:
			case err := <-rebuilt:
				close(store.resume)
				<-replaced
				t.Fatalf("rebuild passed the replacement's lease: %v", err)
			case <-ctx.Done():
				close(store.resume)
				t.Fatal(ctx.Err())
			}
			close(store.resume)
			if err := <-replaced; err != nil {
				t.Fatal(err)
			}
			if err := <-rebuilt; !errors.Is(err, tasks.ErrNotFound) {
				t.Fatalf("stale definition was not rejected: %v", err)
			}
			expectRows(t, admin, "SELECT n FROM lake.public.projected", "2")
		})
	}
}
