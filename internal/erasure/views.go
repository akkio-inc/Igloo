package erasure

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Views are the materialized views and dynamic tables Igloo refreshes from
// tables' rows (package pgwire's refresh.go). Each keeps its query's
// result as a table of its own, and an aggregating one its groups' partial
// aggregates in a state table: both hold what the person's rows gave, in
// their current rows and their older snapshots, and a refresh, incremental
// or not, leaves the older snapshots. A request has each view that reads
// one of its tables, directly or through other views, replaced, once the
// rows are gone (its views step, after delete): its table made again from
// its query, as its owner, as CREATE OR REPLACE would, and its state
// dropped, so that the next refresh starts afresh. It completes only once
// none is left: a view it cannot replace, because its owner is gone or may
// no longer read its tables, blocks it (see Service.Close).
type Views interface {
	// Rebuild replaces each view whose query reads any of tables, or a
	// view that does, and whose table or state has a snapshot from before
	// since, upstream views first. It returns how many it replaced and
	// those it could not, with why, which are an error.
	Rebuild(ctx context.Context, tables []string, since time.Time) (Rebuilt, error)
	// Stale names the views Rebuild would replace: those that may hold
	// what the person's rows gave.
	Stale(ctx context.Context, tables []string, since time.Time) ([]string, error)
}

// VersionedViews lets erasure order affected views independently of job
// listing order and verify the exact upstream versions consumed. Names
// are lower-case schema.table. Versions must distinguish table replacement
// and snapshot changes, for example by combining table UUID and snapshot ID.
type VersionedViews interface {
	Views
	// ViewDependencies returns every affected view mapped to its direct
	// inputs, including base tables. A view may itself be in tables.
	ViewDependencies(ctx context.Context, tables []string) (map[string][]string, error)
	// ViewVersion reads the current identity of a view or base table.
	ViewVersion(ctx context.Context, name string) (string, error)
	// RebuildView replaces one view and its state, reporting the output
	// version and the input versions actually read by that build.
	RebuildView(ctx context.Context, name string, since time.Time) (ViewBuild, error)
}

// ViewBuild records a replacement and the upstream versions it consumed.
type ViewBuild struct {
	Version string            `json:"version"`
	Inputs  map[string]string `json:"inputs"`
}

// checkBuild rejects missing evidence and changes to either the dependency
// set or the versions read, even when every snapshot is newer than since.
func checkBuild(ctx context.Context, v VersionedViews, name string, deps []string, builds map[string]ViewBuild) (bool, error) {
	b := builds[name]
	if b.Version == "" || len(b.Inputs) != len(deps) {
		return false, nil
	}
	current, err := v.ViewVersion(ctx, name)
	if err != nil || current != b.Version {
		return false, err
	}
	for _, dep := range deps {
		used := b.Inputs[dep]
		if used == "" {
			return false, nil
		}
		if parent, ok := builds[dep]; ok && parent.Version != used {
			return false, nil
		}
		current, err := v.ViewVersion(ctx, dep)
		if err != nil || used != current {
			return false, err
		}
	}
	return true, nil
}

func rebuildVersioned(ctx context.Context, v VersionedViews, r *Request) (Rebuilt, error) {
	var res Rebuilt
	inputs, err := v.ViewDependencies(ctx, derivedTables(r))
	if err != nil {
		return res, err
	}
	order, err := viewOrder(inputs)
	if err != nil {
		return res, err
	}
	r.ViewBuilds = make(map[string]ViewBuild, len(order))
	for _, name := range order {
		b, err := v.RebuildView(ctx, name, r.ViewsSince)
		if err != nil {
			return res, fmt.Errorf("rebuild %s: %w", name, err)
		}
		res.Views++
		r.ViewBuilds[name] = b
		ok, err := checkBuild(ctx, v, name, inputs[name], r.ViewBuilds)
		if err != nil {
			return res, err
		}
		if !ok {
			return res, Busy(fmt.Errorf("%s did not read the completed upstream versions", name))
		}
	}
	return res, nil
}

// Busy marks err, from Views.Rebuild, as a refresh of a view running
// meanwhile: the request tries again a minute later, which does not count
// as a failed run.
func Busy(err error) error { return contended(err) }

// Rebuilt is what Views.Rebuild did.
type Rebuilt struct {
	Views int
	// Failed are the views it could not replace: schema.name: why.
	Failed []string
}

// rebuildViews is the views step: it replaces every view made from the
// request's tables before the step began, and has every replica empty its
// read cache of the old tables' files (see the cache step).
func (s *Service) rebuildViews(ctx context.Context, r *Request) error {
	v := s.opts.Views
	if v == nil {
		return nil
	}
	if r.ViewsSince.IsZero() {
		r.ViewsSince = s.now()
		if err := s.save(ctx, r); err != nil {
			return err
		}
	}
	var res Rebuilt
	var err error
	if versioned, ok := v.(VersionedViews); ok {
		res, err = rebuildVersioned(ctx, versioned, r)
	} else {
		res, err = v.Rebuild(ctx, derivedTables(r), r.ViewsSince)
	}
	r.ViewsRebuilt += res.Views
	r.ViewsFailed = nil
	for _, f := range res.Failed {
		r.ViewsFailed = append(r.ViewsFailed, scrub(r, f))
	}
	if res.Views > 0 {
		// The old tables' files are gone, or go with the purge step:
		// replicas' read caches go too.
		r.DeletedThrough = s.now()
	}
	switch {
	case len(r.ViewsFailed) > 0:
		s.log.Error("an erasure request could not replace materialized views or dynamic tables made from its tables, which may hold the "+
			"person's rows", "request", r.ID, "views", strings.Join(r.ViewsFailed, "; "))
		return terminal(fmt.Errorf("it could not replace %d materialized views or dynamic tables made from its tables, which may hold the "+
			"person's rows: %s; once each can be refreshed again (or is dropped), it goes on, or an admin can close it (CLOSE ERASURE REQUEST)",
			len(r.ViewsFailed), strings.Join(r.ViewsFailed, "; ")))
	case err != nil:
		return fmt.Errorf("replace the materialized views and dynamic tables made from its tables: %w", err)
	}
	return nil
}

// viewsRemaining counts, for verification, the views made from the
// request's tables that may still hold what the person's rows gave.
func (s *Service) viewsRemaining(ctx context.Context, r *Request) (int64, error) {
	stale, err := s.leaveViews(ctx, r)
	return int64(len(stale)), err
}

// leaveViews returns, for a request that is to be closed, the views made
// from its tables that it did not replace, which may hold what the
// person's rows gave and stay.
func (s *Service) leaveViews(ctx context.Context, r *Request) ([]string, error) {
	v := s.opts.Views
	if v == nil {
		return nil, nil
	}
	since := r.ViewsSince
	if since.IsZero() {
		since = s.now()
	}
	tables := derivedTables(r)
	stale, err := v.Stale(ctx, tables, since)
	versioned, ok := v.(VersionedViews)
	if err != nil {
		return nil, err
	}
	if !ok {
		if len(r.ViewBuilds) > 0 {
			return nil, fmt.Errorf("cannot verify the recorded view versions on this replica")
		}
		return stale, nil
	}
	inputs, err := versioned.ViewDependencies(ctx, tables)
	if err != nil {
		return nil, err
	}
	order, err := viewOrder(inputs)
	if err != nil {
		return nil, err
	}
	for _, name := range order {
		valid, err := checkBuild(ctx, versioned, name, inputs[name], r.ViewBuilds)
		if err != nil {
			return nil, err
		}
		if !valid && !slices.Contains(stale, name) {
			stale = append(stale, name)
		}
	}
	return stale, nil
}
