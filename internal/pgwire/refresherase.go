package pgwire

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/ddl"
	"github.com/akkio-inc/igloo/internal/erasure"
	"github.com/akkio-inc/igloo/internal/tasks"
)

// Erasure and refreshed tables. A materialized view or dynamic table holds
// what its query made of its tables' rows, in its table's current rows and
// older snapshots, and an aggregating one, its groups' partial aggregates
// in its state table, a bitmap of a group's ids among them. An erasure
// request on any table a view reads has the view replaced once the
// person's rows are gone (erasure.Views): its table made again from its
// query, as its owner, as CREATE OR REPLACE TABLE ... AS does, which
// deletes the old table's files; its state dropped; and what its last
// refresh read forgotten, so that the next refresh is full.

// ViewRebuilder replaces materialized views and dynamic tables for erasure
// requests (erasure.Views). Its server is set once made, after the erasure
// service; until then requests try again later.
type ViewRebuilder struct {
	srv atomic.Pointer[Server]
}

// Bind sets the server whose views v replaces.
func (v *ViewRebuilder) Bind(s *Server) { v.srv.Store(s) }

func (v *ViewRebuilder) server() (*Server, error) {
	s := v.srv.Load()
	if s == nil || s.tasks == nil {
		return nil, errors.New("the SQL server is not ready to replace materialized views and dynamic tables")
	}
	return s, nil
}

// leaseWait bounds how long a replacement waits for a running refresh.
const leaseWait = 30 * time.Second

var _ erasure.VersionedViews = (*ViewRebuilder)(nil)

// viewInputs resolves the tables the query reads, including through
// ordinary views. Resolve catalog views to the same local copies as the
// binder. Locations of direct reads refer to the returned query.
func (r *resolver) viewInputs(query string) (string, map[string][]map[string]any, error) {
	if r.s.ddl != nil {
		query = r.s.ddl.RewriteViewRefs(query)
	}
	tree, err := r.serialize(query)
	if err != nil {
		return "", nil, err
	}
	r.lenient = true
	inputs := map[string][]map[string]any{}
	for _, ref := range liveTableRefs(tree) {
		res, err := r.resolve(tableRef{parts: refParts(ref)}, nil)
		if err != nil {
			return "", nil, err
		}
		for _, o := range res.first {
			if o.external || o.internal {
				continue
			}
			if o.view {
				reads, err := r.reads(o, 0)
				if err != nil {
					return "", nil, err
				}
				for _, t := range reads.tables {
					name := strings.ToLower(t.String())
					if _, ok := inputs[name]; !ok {
						inputs[name] = nil
					}
				}
			} else if strings.EqualFold(o.db, r.catalog) {
				name := strings.ToLower(o.schema + "." + o.name)
				inputs[name] = append(inputs[name], ref)
			}
		}
	}
	return query, inputs, nil
}

// erasureViews finds the affected jobs and their direct inputs. A job in
// the initial lineage still needs edges to its parents, even when it is
// listed first or its last refresh did not keep incremental state.
func (s *Server) erasureViews(ctx context.Context, tables []string) ([]tasks.Job, map[string][]string, error) {
	var all []tasks.Job
	for _, kind := range []string{tasks.KindMaterializedView, tasks.KindDynamicTable} {
		jobs, err := s.tasks.Store().Jobs(ctx, kind)
		if err != nil {
			return nil, nil, err
		}
		all = append(all, jobs...)
	}
	if len(all) == 0 || len(tables) == 0 {
		return nil, nil, nil
	}
	conn, err := s.engine.Connect(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer conn.Close() //nolint:errcheck
	r, err := s.newResolver(ctx, &session{conn: conn, temps: true})
	if err != nil {
		return nil, nil, err
	}
	deps := map[string][]string{}
	for _, j := range all {
		_, refs, err := r.viewInputs(j.Statement)
		if err != nil {
			return nil, nil, fmt.Errorf("resolve inputs of %s: %w", j.Name, err)
		}
		deps[strings.ToLower(j.Name)] = slices.Sorted(maps.Keys(refs))
	}
	from := map[string]bool{}
	for _, t := range tables {
		from[strings.ToLower(t)] = true
	}
	var out []tasks.Job
	inputs := map[string][]string{}
	for changed := true; changed; {
		changed = false
		for _, j := range all {
			name := strings.ToLower(j.Name)
			if _, ok := inputs[name]; ok {
				continue
			}
			if from[name] || slices.ContainsFunc(deps[name], func(dep string) bool { return from[dep] }) {
				inputs[name], from[name], changed = deps[name], true, true
				out = append(out, j)
			}
		}
	}
	return out, inputs, nil
}

func (v *ViewRebuilder) ViewDependencies(ctx context.Context, tables []string) (map[string][]string, error) {
	s, err := v.server()
	if err != nil {
		return nil, err
	}
	_, inputs, err := s.erasureViews(ctx, tables)
	return inputs, err
}

// A UUID distinguishes a replacement, even when both tables are empty.
func (s *Server) viewVersion(ctx context.Context, name string) (string, int64, error) {
	schema, table, _ := strings.Cut(name, ".")
	tbl, err := s.ddl.LoadTable(ctx, schema, table)
	if err != nil {
		return "", 0, err
	}
	id := int64(-1)
	if snap := tbl.CurrentSnapshot(); snap != nil {
		id = snap.SnapshotID
	}
	return fmt.Sprintf("%s/%d", tbl.Metadata().TableUUID(), id), id, nil
}

func (v *ViewRebuilder) ViewVersion(ctx context.Context, name string) (string, error) {
	s, err := v.server()
	if err != nil {
		return "", err
	}
	version, _, err := s.viewVersion(ctx, name)
	return version, err
}

func (v *ViewRebuilder) RebuildView(ctx context.Context, name string, _ time.Time) (erasure.ViewBuild, error) {
	var build erasure.ViewBuild
	s, err := v.server()
	if err != nil {
		return build, err
	}
	for _, kind := range []string{tasks.KindMaterializedView, tasks.KindDynamicTable} {
		j, err := s.tasks.Store().Job(ctx, kind, name)
		if errors.Is(err, tasks.ErrNotFound) {
			continue
		}
		if err != nil {
			return build, err
		}
		err = s.rebuildView(ctx, j, &build)
		var busy *viewBusy
		if errors.As(err, &busy) || errors.Is(err, tasks.ErrNotFound) {
			err = erasure.Busy(err)
		}
		return build, err
	}
	return build, erasure.Busy(fmt.Errorf("%s was dropped during erasure", name))
}

// Pin direct reads before running the query. For inputs behind ordinary
// views and empty tables, verify the versions on both sides of the read.
func (s *Server) pinViewInputs(ctx context.Context, sess *session, query string, build *erasure.ViewBuild) (string, error) {
	r, err := s.newResolver(ctx, sess)
	if err != nil {
		return "", err
	}
	// reads recursively parses ordinary views. Check each parse before it
	// reduces reads to table names, including when a direct read of the
	// same table can be pinned. Discovery alone must still find these jobs.
	r.liveDefinitions = true
	r.parse = func(text string) (any, error) {
		tree, err := parseStatement(ctx, sess.conn, text)
		if err != nil {
			return nil, err
		}
		for _, ref := range liveTableRefs(tree) {
			if ref["at_clause"] != nil {
				return nil, fmt.Errorf("cannot pin %s to its current snapshot for erasure", strings.Join(refParts(ref), "."))
			}
		}
		return tree, nil
	}
	query, inputs, err := r.viewInputs(query)
	if err != nil {
		return "", err
	}
	build.Inputs = make(map[string]string, len(inputs))
	var edits []edit
	for name, refs := range inputs {
		version, snapshot, err := s.viewVersion(ctx, name)
		if err != nil {
			return "", err
		}
		build.Inputs[name] = version
		for _, ref := range refs {
			at, ok := afterTableRef(query, ref)
			if !ok {
				return "", fmt.Errorf("cannot pin %s to its current snapshot for erasure", name)
			}
			if snapshot >= 0 {
				edits = append(edits, edit{at, at, fmt.Sprintf(" AT (VERSION => %d)", snapshot)})
			}
		}
	}
	return applyEdits(query, edits)
}

// staleView reports whether j's table, or its state, has a snapshot from
// before since, or a full refresh of it from before then may have left
// files (see clearRefreshFiles): they may hold what rows erased since
// gave.
func (s *Server) staleView(ctx context.Context, j tasks.Job, since time.Time) (bool, error) {
	if s.ddl == nil {
		return false, nil
	}
	schema, table, _ := strings.Cut(j.Name, ".")
	if left, err := s.refreshFilesBefore(ctx, schema, table, since); err != nil || left {
		return left, err
	}
	names := [][2]string{{schema, table}}
	if st := decodeRefresh(j.Refresh); st.State != "" {
		names = append(names, [2]string{refreshSchema, st.State})
	}
	for _, n := range names {
		tbl, err := s.ddl.LoadTable(ctx, n[0], n[1])
		if errors.Is(err, ddl.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		for _, snap := range tbl.Metadata().Snapshots() {
			if time.UnixMilli(snap.TimestampMs).Before(since) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (v *ViewRebuilder) Stale(ctx context.Context, tables []string, since time.Time) ([]string, error) {
	s, err := v.server()
	if err != nil {
		return nil, err
	}
	views, _, err := s.erasureViews(ctx, tables)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, j := range views {
		stale, err := s.staleView(ctx, j, since)
		if err != nil {
			return nil, err
		}
		if stale {
			out = append(out, j.Name)
		}
	}
	return out, nil
}

func (v *ViewRebuilder) Rebuild(ctx context.Context, tables []string, since time.Time) (erasure.Rebuilt, error) {
	var out erasure.Rebuilt
	s, err := v.server()
	if err != nil {
		return out, err
	}
	views, _, err := s.erasureViews(ctx, tables)
	if err != nil {
		return out, err
	}
	for _, j := range views {
		stale, err := s.staleView(ctx, j, since)
		if err != nil {
			return out, err
		}
		if !stale {
			continue
		}
		err = s.rebuildView(ctx, j, &erasure.ViewBuild{})
		var busy *viewBusy
		switch {
		case err == nil:
			out.Views++
		case errors.As(err, &busy):
			return out, erasure.Busy(err)
		case errors.Is(err, tasks.ErrNotFound):
			// Dropped meanwhile: nothing of it is left.
		case ctx.Err() != nil:
			return out, ctx.Err()
		default:
			out.Failed = append(out.Failed, j.Name+": "+err.Error())
		}
	}
	return out, nil
}

// viewBusy is a view whose refresh or replacement is running.
type viewBusy struct{ name string }

func (b *viewBusy) Error() string {
	return "a refresh or replacement of " + b.name + " is running"
}

func waitViewLease(ctx context.Context, store tasks.Store, kind, name string) (tasks.Lease, error) {
	key := tasks.JobKey(kind, name)
	deadline := time.Now().Add(leaseWait)
	for {
		l, ok, err := store.TryLease(ctx, key)
		if err != nil || ok {
			return l, err
		}
		if time.Now().After(deadline) {
			return nil, &viewBusy{name: name}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// rebuildView replaces j's table, as its owner, from its query, and drops
// its state, holding its job's lease so that no refresh runs meanwhile.
func (s *Server) rebuildView(ctx context.Context, j tasks.Job, build *erasure.ViewBuild) error {
	store := s.tasks.Store()
	lease, err := waitViewLease(ctx, store, j.Kind, j.Name)
	if err != nil {
		return err
	}
	defer lease.Release()
	// Recheck this definition under its lease. A replacement must keep its own state.
	ctx = tasks.WithGeneration(ctx, j)
	j, err = store.Job(ctx, j.Kind, j.Name)
	if err != nil {
		return err
	}
	owner, err := s.users.Get(ctx, j.Owner)
	if errors.Is(err, auth.ErrNotFound) {
		return fmt.Errorf("its owner %s no longer exists: an admin can create it again, or drop it", j.Owner)
	}
	if err != nil {
		return err
	}
	if owner.Disabled {
		return fmt.Errorf("its owner %s is disabled (ALTER USER %s LOGIN enables them)", owner.Name, owner.Name)
	}
	es, err := s.OpenEmbedded(ctx, owner, "erasure: replace "+j.Kind+" "+j.Name)
	if err != nil {
		return err
	}
	defer es.Close() //nolint:errcheck
	sess := es.sess
	sess.method, sess.job = methodTask, j.Kind+" "+j.Name
	schema, table, _ := strings.Cut(j.Name, ".")
	query, err := s.pinViewInputs(ctx, sess, j.Statement, build)
	if err != nil {
		return err
	}
	create := "CREATE OR REPLACE TABLE " + quoteName([]string{s.catalogName(), schema, table}) + " AS " + query
	// Where the files of a stopped refresh are, once it is another table.
	var old []string
	if s.ddl != nil {
		if tbl, err := s.ddl.LoadTable(ctx, schema, table); err == nil {
			old = append(old, tbl.Location())
		}
	}
	start := time.Now()
	// CREATE OR REPLACE TABLE ... AS: run again, it replaces the table as once.
	err = sess.runCancelable(ctx, create, s.rerunsAlone(sess, func(ctx context.Context) error {
		if err := lease.Held(ctx); err != nil {
			return err
		}
		if _, err := store.Job(ctx, j.Kind, j.Name); err != nil {
			return err
		}
		return s.execDDL(ctx, sess, owner, create)
	}))
	s.recordQuery(sess, queryRecord{text: create, start: start, err: err, rows: -1,
		written: []auth.Object{{Schema: schema, Table: table}}, stmtType: duckdb.STATEMENT_TYPE_CREATE})
	if err != nil {
		return err
	}
	// Files a stopped full refresh wrote under the old table's location,
	// in none of its snapshots, which dropping it may not have taken. No
	// refresh of the view runs while the request holds its lease.
	if err := s.clearRefreshFiles(ctx, schema, table, true, old...); err != nil {
		return fmt.Errorf("delete the files a stopped refresh of it left: %w", err)
	}
	s.dropViewState(ctx, sess, j)
	st := decodeRefresh(j.Refresh)
	st.Query, st.Sources, st.Table, st.State, st.StateSnapshot = "", nil, 0, "", 0
	st.Action, st.Detail, st.DataTimestamp = actionFull, "replaced by an erasure request", time.Now().UTC()
	if err := store.SetRefresh(ctx, j.Kind, j.Name, st.encode()); err != nil {
		return err
	}
	for name, used := range build.Inputs {
		current, _, err := s.viewVersion(ctx, name)
		if err != nil {
			return err
		}
		if current != used {
			return erasure.Busy(fmt.Errorf("%s changed while rebuilding %s", name, j.Name))
		}
	}
	build.Version, _, err = s.viewVersion(ctx, j.Name)
	if err != nil {
		return err
	}
	s.log.Info("erasure replaced a refreshed table", "kind", j.Kind, "name", j.Name)
	return nil
}
