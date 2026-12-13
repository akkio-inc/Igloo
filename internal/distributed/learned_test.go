package distributed

import (
	"math"
	"testing"
	"time"
)

// Each blocking operator consumes the previous one's live output. A
// pipeline can release its own inputs before the next consumer starts.
func TestEstimatePipeline(t *testing.T) {
	var in lifetime
	for range 3 {
		in = pipeline("ORDER_BY", []lifetime{in}, 100)
	}
	if in.peak != 200 || in.live != 100 {
		t.Fatalf("three successive sorts: %+v", in)
	}
	build := lifetime{peak: 400, live: 50}
	if got := pipeline("HASH_JOIN", []lifetime{in, build}, 250); got.peak != 450 || got.live != 350 {
		t.Errorf("probe and build: %+v", got)
	}
	if got := pipeline("CTE", []lifetime{in, build}, 0); got.peak != 500 || got.live != 150 {
		t.Errorf("materialized result: %+v", got)
	}
	// Check that the plan walk charges less than the sum without dropping
	// the cost of the two sorts whose buffers coexist.
	tb := &Table{Name: "items", Rows: 1e7, Columns: []Column{{Name: "id", Type: "BIGINT"}}}
	root := op("TABLE_SCAN", nil, "Projections", "id")
	for range 3 {
		root = op("ORDER_BY", []map[string]any{root}, "Order By", "id ASC")
	}
	p, err := planOf(planJSON(t, root), tableStats([]*Table{tb}, 8))
	if err != nil {
		t.Fatal(err)
	}
	var all float64
	for _, part := range p.parts {
		all += part.bytes
	}
	if p.sorted == 0 || p.set >= all || p.set < all-p.sorted {
		t.Errorf("peak %g, additive %g, one sort %g", p.set, all, p.sorted)
	}
}

func TestEstimateFilterDomains(t *testing.T) {
	tb := &Table{Schema: "sales", Name: "events", Rows: 1e6, Columns: []Column{
		{Name: "day", Type: "INTEGER"}, {Name: "region", Type: "INTEGER"}},
		Bounds: map[string][2]float64{"day": {1, 100}}, Distinct: map[string]int64{"region": 25}}
	st := tableStats([]*Table{tb}, 4)
	for _, terms := range [][]string{
		{"day>=10", "day<=19", "region=7"},
		{"region=7", "events.day BETWEEN 10 AND 19"},
	} {
		scan := op("TABLE_SCAN", nil, "Projections", []string{"day", "region"}, "Filters", terms)
		p, err := planOf(planJSON(t, scan), st)
		if err != nil {
			t.Fatal(err)
		}
		// The more selective equality gets full weight. The two bounds
		// are one interval, with half weight in log space.
		if want := 1e6 / 25 * math.Sqrt(0.1); math.Abs(p.rows-want) > 1e-8 {
			t.Errorf("filters %v made %g rows, want %g", terms, p.rows, want)
		}
		project := op("PROJECTION", []map[string]any{scan}, "Projections", "__internal_compress_integral_utinyint(#0, 10)")
		group := op("HASH_GROUP_BY", []map[string]any{project}, "Groups", "#0", "Estimated Cardinality", "1000")
		q, err := planOf(planJSON(t, group), st)
		if err != nil || q.rows != 10 {
			t.Errorf("range through projection: %g rows, %v", q.rows, err)
		}
	}
	w := setWalker{st: st}
	for _, keys := range [][]column{{{distinct: 100}, {distinct: 25}}, {{distinct: 25}, {distinct: 100}}} {
		if got := w.distinctCount(keys); got != 500 {
			t.Errorf("composite groups %g, want 500", got)
		}
	}
}

func TestEstimateCompressedGroups(t *testing.T) {
	tb := &Table{Name: "events", Rows: 1e7, Columns: []Column{{Name: "region", Type: "VARCHAR"}},
		ColumnBytes: map[string]int64{"region": 5e6}}
	scan := op("TABLE_SCAN", nil, "Projections", "region")
	plan := planJSON(t, op("HASH_GROUP_BY", []map[string]any{scan}, "Groups", "#0", "Estimated Cardinality", "10000000"))
	groups := func() float64 {
		t.Helper()
		p, err := planOf(plan, tableStats([]*Table{tb}, 8))
		if err != nil {
			t.Fatal(err)
		}
		return p.rows
	}
	// Four bits per row suggests a small dictionary. Skew and repeated
	// runs can fit more than sixteen values into that space.
	if got := groups(); got <= 16 || got >= aggregateKeeps*float64(tb.Rows) {
		t.Errorf("compressed key: %g groups", got)
	}
	tb.Distinct = map[string]int64{"region": 32}
	if got := groups(); got != 32 {
		t.Errorf("analyzed key: %g groups, want 32", got)
	}
}

func TestTimeCompressedColumns(t *testing.T) {
	tb := &Table{Name: "items", Rows: 1e8, Bytes: 2e9,
		Columns:     []Column{{Name: "a", Type: "VARCHAR"}, {Name: "b", Type: "VARCHAR"}, {Name: "flag", Type: "BOOLEAN"}},
		ColumnBytes: map[string]int64{"a": 1e7, "b": 18e8, "flag": 2e6}}
	estimate := func(name string, extra ...any) planEstimate {
		t.Helper()
		scan := op("TABLE_SCAN", nil, append([]any{"Projections", name}, extra...)...)
		p, err := planOf(planJSON(t, scan), tableStats([]*Table{tb}, 16))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, b := estimate("a"), estimate("b")
	if a.bytes != 1e7 || b.bytes != 18e8 || a.work >= b.work || a.set >= b.set {
		t.Errorf("compressed scans: %+v, %+v", a, b)
	}
	if p := estimate("a", "Filters", "flag IS NOT NULL"); p.bytes != 12e6 {
		t.Errorf("predicate-only column: read %d bytes", p.bytes)
	}
	if p := estimate("a", "Filters", "a IS NOT NULL"); p.bytes != 1e7 {
		t.Errorf("charged a projected filter column twice: %d", p.bytes)
	}
	delete(tb.ColumnBytes, "b")
	if p := estimate("b"); p.bytes <= 0 || p.bytes >= tb.Bytes {
		t.Errorf("incomplete sizes: read %d bytes", p.bytes)
	}
}

func TestLearnedScanRanges(t *testing.T) {
	tb := &Table{Schema: "sales", Name: "events", Rows: 1e6, Columns: []Column{
		{Name: "day", Type: "INTEGER"}, {Name: "region", Type: "VARCHAR"}},
		Bounds: map[string][2]float64{"day": {1, 100}}}
	co := &Coordinator{plans: newRecentPlans(), learned: newLearned()}
	st := tableStats([]*Table{tb}, 8)
	st.learned = co.learned
	plan := func(expr string) string {
		return planJSON(t, op("TABLE_SCAN", nil, "Projections", "day", "Filters", expr))
	}
	narrow, wide := plan("day<=10"), plan("day<=20")
	co.plans.put("narrow", narrow, st)
	co.ObserveOperators("narrow", OperatorRows{Name: "TABLE_SCAN", Rows: 150000})
	check := func(plan string, want float64) {
		t.Helper()
		p, err := planOf(plan, st)
		if err != nil || math.Abs(p.rows-want) > 1 {
			t.Errorf("scan made %g rows, want %g: %v", p.rows, want, err)
		}
	}
	check(narrow, 150000)
	check(wide, 300000)
	co.plans.put("wide", wide, st)
	co.ObserveOperators("wide", OperatorRows{Name: "TABLE_SCAN", Rows: 180000})
	check(wide, 180000)
	check(narrow, 150000)
	// Neither a mismatched profile nor a non-finite count may poison it.
	co.ObserveOperators("narrow", OperatorRows{Name: "FILTER", Rows: 5})
	co.ObserveOperators("narrow", OperatorRows{Name: "TABLE_SCAN", Rows: math.NaN()})
	check(narrow, 150000)

	// An unknown equality has no statistics of its own, but the change
	// in the range still scales the observed share.
	mixed := plan("day<=10 AND region='north'")
	co.plans.put("mixed", mixed, st)
	co.ObserveOperators("mixed", OperatorRows{Name: "TABLE_SCAN", Rows: 25000})
	check(plan("day<=20 AND region='north'"), 50000)
}

func TestLearnedGroupAndJoinSizes(t *testing.T) {
	l := newLearned()
	l.observeScan("region", 0.25)
	if share, ok := l.scanFor("region"); !ok || share != 0.25 {
		t.Errorf("scan without bounds: %g, %v", share, ok)
	}
	for _, groups := range []float64{5000, 10000, 200, 50} {
		l.observeGroups("region", groups, 10000)
		if groups == 10000 {
			continue
		}
		if got, ok := l.groupsFor("region", 10000); !ok || math.Abs(got-groups) > 0.01 {
			t.Errorf("after %g groups: %g, %v", groups, got, ok)
		}
	}
	l.observeJoin("ids", 1000, 100, 400)
	l.observeJoin("ids", 1e6, 1e5, 2e6)
	if got, ok := l.joinFor("ids", 100, 1000); !ok || got != 400 {
		t.Errorf("smaller join: %g, %v", got, ok)
	}
	if _, ok := l.joinFor("ids", 1e9, 1e8); ok {
		t.Error("extrapolated beyond the observed join sizes")
	}
}

func TestLearnedPlanResources(t *testing.T) {
	tb := &Table{Name: "items", Rows: 1e7, Columns: []Column{{Name: "id", Type: "BIGINT"}}}
	co := &Coordinator{plans: newRecentPlans(), history: newHistory(), learned: newLearned(), opts: Options{Cores: 8}}
	scan := op("TABLE_SCAN", nil, "Projections", "id")
	sorted := op("ORDER_BY", []map[string]any{scan}, "Order By", "id ASC")
	estimate := func(key string, root map[string]any) planEstimate {
		t.Helper()
		plan := planJSON(t, root)
		st := newPlanStats([]*Stage{{Inputs: []Input{{Table: tb}}}}, 8)
		st.learned = co.learned
		co.plans.put(key, plan, st)
		p, err := planOf(plan, st)
		if err != nil {
			t.Fatal(err)
		}
		co.history.update(key, func(r *runs) { r.planSet, r.planWork = p.set, p.work })
		return p
	}
	before, plain := estimate("one", sorted), estimate("plain", scan)
	co.Observe("one", 0, time.Duration(2*before.work/8*float64(time.Second)))
	co.ObservePeak("one", int64(before.set/2))
	after := estimate("two", sorted)
	if after.set >= 0.75*before.set || after.work <= 1.5*before.work {
		t.Errorf("sort: memory %g to %g, work %g to %g", before.set, after.set, before.work, after.work)
	}
	if other := estimate("other", scan); other.work != plain.work || other.set != plain.set {
		t.Errorf("sort changed an unrelated scan: %+v to %+v", plain, other)
	}
}
