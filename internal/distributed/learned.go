package distributed

import (
	"encoding/json"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// learned corrects DuckDB's estimates of rows by the rows the operators of
// completed statements made, whatever statement they were in: how many
// groups a grouping's keys made of how many rows, and how many rows a join
// on a pair of keys made of its inputs' rows. Without distinct counts
// (ANALYZE, Iceberg's sketches) DuckDB takes a grouping to make a group of
// every row, and a join of keys it knows nothing of to keep its larger
// side's rows: a dashboard's tiles grouping a billion impressions by
// campaign and day were estimated at 1.8 to 7.1 GB, and held up to 1.8;
// a burst's joins of events to audiences' members, each in several, at 323
// MB, and held 3.4 GB. What one statement's operators made, any statement
// grouping or joining by the same columns of the same tables learns from.
type learned struct {
	mu sync.Mutex
	// groups are the distinct values a grouping's keys have, by its keys
	// (see groupingKey), as the groupings seen came to (see distinctFrom).
	groups map[string]float64
	// joins are what joins by the same keys made (see joinKeyOf).
	joins map[string]joinHistory
	// scans are the share of a table's rows its scans with the same
	// filters kept, by its table and filters (see scanKey).
	scans map[string]scanHistory
	// Immutable profiles of recent local runs, newest first. The
	// coordinator applies the replica-wide memory scale after planOf.
	recent []*estimateSample
	scale  float64
}

// joinSeen is what a join made: d is the larger distinct count of its keys,
// as l*r/out of its inputs' rows and its own come to; fan is how many rows it
// made for each of its larger input's; small and large its inputs' rows.
type joinSeen struct{ d, fan, small, large float64 }

// A join key can occur with both large and small inputs. A scan's
// constants can select quite different fractions of the same table.
// Keep a few recent cases per key, most recent first.
type joinHistory struct {
	entries [3]joinSeen
	n       int
}

type scanSeen struct {
	exact uint64
	prior float64
	share float64
}

type scanHistory struct {
	entries [4]scanSeen
	n       int
}

// OperatorRows are the rows each operator of a completed statement made,
// as DuckDB's profiler counted them: its operator's name, as DuckDB's plan
// names it, its rows, and its children's, in the plan's order.
type OperatorRows struct {
	Name     string
	Rows     float64
	Children []OperatorRows
}

// ObserveOperators learns from the rows the operators of a statement made
// that ran to its end on this replica, whose plan key is key, where its
// plan was estimated (see learned): later statements grouping or joining
// by the same columns, or scanning a table with the same filters, are
// estimated by what these operators made.
func (co *Coordinator) ObserveOperators(key string, ops OperatorRows) {
	if co == nil {
		return
	}
	plan, st, ok := co.plans.get(key)
	if !ok {
		return
	}
	actual, ok := planWithRows(plan, ops)
	if !ok {
		return
	}
	st.learned, st.observe = co.learned, true
	_, _ = planOf(actual, st)
}

// planWithRows is plan (EXPLAIN (FORMAT JSON)) with each operator's
// estimate of its rows replaced by the rows the operator made, ops, where
// ops, below its root's operators that are not the plan's, is the plan's
// tree; ok is false where it is not.
func planWithRows(plan string, ops OperatorRows) (string, bool) {
	var roots []*planNode
	if json.Unmarshal([]byte(plan), &roots) != nil || len(roots) != 1 || roots[0] == nil {
		return "", false
	}
	top := ops
	for !strings.EqualFold(top.Name, roots[0].Name) {
		if len(top.Children) != 1 {
			return "", false
		}
		top = top.Children[0]
	}
	same := true
	var walk func(n *planNode, o OperatorRows)
	walk = func(n *planNode, o OperatorRows) {
		if n == nil || !finite(o.Rows) || o.Rows < 0 || !strings.EqualFold(n.Name, o.Name) || len(n.Children) != len(o.Children) {
			same = false
			return
		}
		if n.Extra == nil {
			n.Extra = map[string]json.RawMessage{}
		}
		rows, _ := json.Marshal(strconv.FormatFloat(o.Rows, 'f', 0, 64))
		n.Extra["Estimated Cardinality"] = rows
		for i := range n.Children {
			walk(n.Children[i], o.Children[i])
		}
	}
	walk(roots[0], top)
	if !same {
		return "", false
	}
	out, err := json.Marshal(roots)
	return string(out), err == nil
}

// recentPlans are the plans of the statements estimated last, with their
// tables' statistics, by plan key, up to mostRecentPlans of them.
type recentPlans struct {
	mu    sync.Mutex
	plans map[string]recentPlan
	order []string
}

type recentPlan struct {
	plan string
	st   planStats
}

const mostRecentPlans = 1024

func newRecentPlans() *recentPlans { return &recentPlans{plans: map[string]recentPlan{}} }

func (r *recentPlans) put(key, plan string, st planStats) {
	if r == nil || key == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.plans[key]; !ok {
		r.order = append(r.order, key)
	}
	r.plans[key] = recentPlan{plan, st}
	for len(r.order) > mostRecentPlans {
		delete(r.plans, r.order[0])
		r.order = r.order[1:]
	}
}

func (r *recentPlans) get(key string) (string, planStats, bool) {
	if r == nil {
		return "", planStats{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.plans[key]
	return p.plan, p.st, ok
}

// maxLearned bounds what learned keeps of each kind.
const maxLearned = 100_000

func newLearned() *learned {
	return &learned{
		groups: map[string]float64{},
		joins:  map[string]joinHistory{},
		scans:  map[string]scanHistory{},
	}
}

// distinctFrom is how many distinct values keys have that made groups
// groups of in rows, were each row's values drawn at random from them:
// groups = d(1 - exp(-in/d)). A grouping that kept nearly every row tells
// only that the values are many: infinity.
func distinctFrom(groups, in float64) float64 {
	if groups <= 0 || in <= 0 || !finite(groups) || !finite(in) {
		return 0
	}
	if groups >= 0.99*in {
		return math.Inf(1)
	}
	lo, hi := groups, groups*1e9
	for range 60 {
		mid := math.Sqrt(lo * hi)
		if -mid*math.Expm1(-in/mid) < groups {
			lo = mid
		} else {
			hi = mid
		}
	}
	return hi
}

// groupsOf is how many groups keys of d distinct values make of in rows.
func groupsOf(d, in float64) float64 {
	if math.IsInf(d, 1) {
		return in
	}
	if d <= 0 || in <= 0 {
		return 0
	}
	return -d * math.Expm1(-in/d)
}

// observeGroups learns that a grouping by key made groups of in rows.
func (l *learned) observeGroups(key string, groups, in float64) {
	if l == nil || key == "" {
		return
	}
	d := distinctFrom(groups, in)
	if d <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// The input size is already accounted for by distinctFrom. A smaller
	// domain can replace an earlier large one. A nearly unique sample
	// supplies only a lower bound, so keep a finite estimate if it fits.
	old, ok := l.groups[key]
	if ok && math.IsInf(d, 1) && old >= groups {
		return
	}
	if ok || len(l.groups) < maxLearned {
		l.groups[key] = d
	}
}

// groupsFor is how many groups a grouping by key makes of in rows, by what
// was learned; ok is false if nothing was.
func (l *learned) groupsFor(key string, in float64) (float64, bool) {
	if l == nil || key == "" {
		return 0, false
	}
	l.mu.Lock()
	d, ok := l.groups[key]
	l.mu.Unlock()
	if !ok || math.IsInf(d, 1) {
		// Keys of about as many values as rows tell no more than DuckDB's
		// estimate, which an input taken for far too many rows would only
		// make worse.
		return 0, false
	}
	return groupsOf(d, in), true
}

// distinctOf is the distinct values learned of a grouping's keys, by key;
// zero if nothing was learned of them.
func (l *learned) distinctOf(key string) float64 {
	if l == nil || key == "" {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.groups[key]
}

// observeJoin learns that a join by key made out rows of left and right.
func (l *learned) observeJoin(key string, left, right, out float64) {
	if l == nil || key == "" || left <= 0 || right <= 0 || out <= 0 {
		return
	}
	seen := joinSeen{
		d: left * right / out, fan: out / max(left, right),
		small: min(left, right), large: max(left, right),
	}
	if !finite(seen.d) || seen.d <= 0 || !finite(seen.fan) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	h, ok := l.joins[key]
	if !ok && len(l.joins) >= maxLearned {
		return
	}
	pos := min(h.n, len(h.entries)-1)
	for i := range h.n {
		old := h.entries[i]
		if logDistance(old.small, seen.small, 1)+logDistance(old.large, seen.large, 1) < 0.16 {
			pos = i
			seen.fan = max(seen.fan, old.fan)
			break
		}
	}
	if pos == h.n {
		h.n++
	}
	copy(h.entries[1:pos+1], h.entries[:pos])
	h.entries[0] = seen
	l.joins[key] = h
}

// joinFor is how many rows a join by key makes of left and right, by what
// was learned: left*right over the larger distinct count of its keys, as
// their values were drawn apart from each other, but no more for each of
// its larger input's rows than it made before, as estimates of its inputs
// may be far off and their product further; ok is false if nothing was.
//
// Only of inputs within joinNear of those it was learned of: the rows a join
// read, as DuckDB's filters from the other side's keys leave them, may be a
// few hundredths of a table taken whole here, and the product of the two
// took TPC-DS's joins of sales to customers to 35 million rows where they
// made 18,000. Learned so, the corpus's statements run again were within
// twice what they held 70% of the time, against 81% without.
func (l *learned) joinFor(key string, left, right float64) (float64, bool) {
	if l == nil || key == "" || left <= 0 || right <= 0 {
		return 0, false
	}
	l.mu.Lock()
	h, ok := l.joins[key]
	l.mu.Unlock()
	if !ok {
		return 0, false
	}
	small, large := min(left, right), max(left, right)
	best := math.Inf(1)
	var seen joinSeen
	for i := range h.n {
		v := h.entries[i]
		if v.d <= 0 || !near(small, v.small) || !near(large, v.large) {
			continue
		}
		d := logDistance(small, v.small, 1) + logDistance(large, v.large, 1)
		if d < best {
			seen, best = v, d
		}
	}
	if seen.d <= 0 {
		return 0, false
	}
	return max(min(left*right/seen.d, large*max(seen.fan, 1)), 1), true
}

// joinNear is how many times more or fewer rows than a join was learned of
// its inputs may be for what was learned to stand (see joinFor).
const joinNear = 4

// near says rows estimated are within joinNear of rows seen.
func near(estimated, seen float64) bool {
	return estimated <= seen*joinNear && seen <= estimated*joinNear
}

// observeScan and scanFor support observations without filter bounds.
func (l *learned) observeScan(key string, share float64) {
	l.observeRange(key, 0, 0, share)
}

func (l *learned) scanFor(key string) (float64, bool) {
	return l.rangeFor(key, 0, 0)
}

// observeRange keeps the measured share alongside the share expected
// from the bounds at the time. A repeat replaces the previous reading.
func (l *learned) observeRange(key string, exact uint64, prior, share float64) {
	if l == nil || key == "" || share < 0 || !finite(share) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	h, ok := l.scans[key]
	if !ok && len(l.scans) >= maxLearned {
		return
	}
	pos := min(h.n, len(h.entries)-1)
	for i := range h.n {
		if h.entries[i].exact == exact {
			pos = i
			break
		}
	}
	if pos == h.n {
		h.n++
	}
	copy(h.entries[1:pos+1], h.entries[:pos])
	h.entries[0] = scanSeen{exact: exact, prior: prior, share: min(1, share)}
	l.scans[key] = h
}

// rangeFor prefers a repeat of the same constants. For a different range,
// transfer the error in the predicted share, weighted by similarity in
// range size and recency. A narrow interval should not teach the next
// wide scan to return just as few rows.
func (l *learned) rangeFor(key string, exact uint64, prior float64) (float64, bool) {
	if l == nil || key == "" {
		return 0, false
	}
	l.mu.Lock()
	h, ok := l.scans[key]
	l.mu.Unlock()
	if !ok || h.n == 0 {
		return 0, false
	}
	for i := range h.n {
		v := h.entries[i]
		if v.exact == exact {
			if prior > 0 && v.prior > 0 {
				ratio := prior / v.prior
				if ratio < 0.67 || ratio > 1.5 {
					return min(1, v.share*math.Pow(ratio, 0.78)), true
				}
			}
			return v.share, true
		}
	}
	if prior <= 0 {
		return h.entries[0].share, true
	}
	var weighted, weight float64
	for i := range h.n {
		v := h.entries[i]
		if v.prior <= 0 {
			continue
		}
		d := logDistance(prior, v.prior, 0)
		if d > 4.6 {
			continue
		}
		w := math.Exp(-1.1*d - 0.25*float64(i))
		residual := math.Log(max(v.share, 1e-12) / v.prior)
		weighted += w * bounded(residual, -4.6, 4.6)
		weight += w
	}
	if weight <= 0 {
		return 0, false
	}
	conf := min(1, math.Sqrt(weight/0.45))
	return bounded(prior*math.Exp(conf*weighted/weight), 0, 1), true
}

func logDistance(x, y, floor float64) float64 {
	return math.Abs(math.Log((max(x, 0) + floor) / (max(y, 0) + floor)))
}

const hashStart = uint64(14695981039346656037)

// mix incorporates a field and a separator into a rolling FNV-1a hash.
func mix(h uint64, s string) uint64 {
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return (h ^ 255) * 1099511628211
}

func filterHash(filters []string) uint64 {
	h := hashStart
	for _, f := range filters {
		h = mix(h, strings.TrimSpace(f))
	}
	return h
}

// literal matches the constants of a scan's filters.
var literal = regexp.MustCompile(`'(?:[^']|'')*'|\b\d+(?:\.\d+)?\b`)

func filterShape(s string) string {
	return strings.Join(strings.Fields(literal.ReplaceAllString(strings.ToLower(s), "?")), " ")
}

// scanKey groups scans of the same table and predicates across constants.
func scanKey(t *Table, filters []string) string {
	if t == nil || len(filters) == 0 {
		return ""
	}
	fs := make([]string, len(filters))
	for i, f := range filters {
		fs[i] = filterShape(f)
	}
	slices.Sort(fs)
	return t.key() + "|" + strings.Join(fs, "&")
}

// groupingKey names a grouping by its keys, each a table's column, in
// order; empty if one is not.
func groupingKey(keys []column) string {
	if len(keys) == 0 {
		return ""
	}
	names := make([]string, len(keys))
	for i, k := range keys {
		if k.table == "" || k.name == "" {
			return ""
		}
		names[i] = k.table + "." + k.name
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

// joinKeyOf names an equality join by the pairs of columns its conditions
// compare, each a table's column; empty if one is not.
func joinKeyOf(pairs [][2]column) string {
	if len(pairs) == 0 {
		return ""
	}
	names := make([]string, len(pairs))
	for i, p := range pairs {
		a, b := p[0], p[1]
		if a.table == "" || b.table == "" || a.name == "" || b.name == "" {
			return ""
		}
		x, y := a.table+"."+a.name, b.table+"."+b.name
		if y < x {
			x, y = y, x
		}
		names[i] = x + "=" + y
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

// Plan families have different sources of error. For example, a scan can
// spend most of its time reading buffers, while a sort of the same size
// spends it ordering rows. Match memory and time separately using the
// operators and their inputs. Keep only hashes of expressions.
const (
	recentEstimates = 160
	neighborCount   = 6
)

type resources struct {
	peak, seconds float64
}

type estimateProfile struct {
	shape, template, exact uint64
	threads, cores         float64
	base, scanned, io      float64
	build, groups, ordered float64
	scanHeld, hash, held   float64
	work, ioTime, serial   float64
	raw                    resources
	family                 string
}

type estimateSample struct {
	p      estimateProfile
	actual resources
}

func (p *estimateProfile) node(n *planNode, name string) {
	p.shape = mix(p.shape, name)
	p.shape = mix(p.shape, strconv.Itoa(len(n.Children)))
	if typ := n.Extra["Join Type"]; len(typ) > 0 {
		p.shape = mix(p.shape, string(typ))
	}
	for _, key := range []string{"Filters", "Expression", "Conditions", "Groups", "Aggregates", "Top", "Order By"} {
		if raw := n.Extra[key]; len(raw) > 0 {
			p.template = mix(mix(p.template, key), filterShape(string(raw)))
			p.exact = mix(p.exact, string(raw))
		}
	}
	if name == "WINDOW" {
		text := string(n.Extra["Projections"])
		p.template = mix(p.template, filterShape(text))
		p.exact = mix(p.exact, text)
	}
}

func (p *estimateProfile) source(t *Table, cols []column, rows float64) {
	if t != nil {
		p.shape = mix(p.shape, t.key())
		p.template = mix(p.template, t.key())
		p.base += max(0, float64(t.Rows))
	} else {
		p.base += rows
	}
	for _, c := range cols {
		p.shape = mix(p.shape, c.name)
	}
	p.scanned += rows
}

// observeResources pairs the original prediction with measurements from
// the same replica. Store wall time at the parallelism of the model so
// that the router can continue to price work in core-seconds.
func (l *learned) observeResources(p *estimateProfile, peak, seconds, scale float64, cores int) {
	if l == nil || p == nil || p.cores <= 0 || peak <= 0 || !finite(peak) || !finite(seconds) {
		return
	}
	if cores > 0 {
		seconds *= float64(cores) / p.cores
	}
	s := &estimateSample{p: *p, actual: resources{peak: peak, seconds: seconds}}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.recent) < recentEstimates {
		l.recent = append(l.recent, nil)
	}
	copy(l.recent[1:], l.recent)
	l.recent[0], l.scale = s, scale
}

// adjust compares the current plan with previous runs before applying
// any correction. This keeps a prediction from learning its own error
// adjustment a second time.
func (l *learned) adjust(p *estimateProfile, out *planEstimate) {
	l.mu.Lock()
	recent, scale := slices.Clone(l.recent), l.scale
	l.mu.Unlock()
	if len(recent) == 0 {
		return
	}
	mem, wall := p.neighbors(recent)
	if len(mem) != 0 && scale > 0 {
		out.set = refine(p, mem, out.set*scale, true) / scale
	}
	if len(wall) != 0 {
		out.work = refine(p, wall, p.raw.seconds, false) * p.cores
	}
}

type neighbor struct {
	s    *estimateSample
	dist float64
	same bool
}

func insertNeighbor(out []neighbor, v neighbor) []neighbor {
	if !finite(v.dist) || v.dist > 3.6 {
		return out
	}
	j := len(out)
	for j > 0 && v.dist < out[j-1].dist {
		j--
	}
	if j >= neighborCount {
		return out
	}
	if len(out) < neighborCount {
		out = append(out, neighbor{})
	}
	copy(out[j+1:], out[j:len(out)-1])
	out[j] = v
	return out
}

// Keep the nearest plans with a matching tree or predicate template.
// Distances are weighted log ratios, so doubling a size counts the same
// as halving it. Prefer recent runs and exact repeats.
func (p *estimateProfile) neighbors(recent []*estimateSample) ([]neighbor, []neighbor) {
	mem := make([]neighbor, 0, neighborCount)
	wall := make([]neighbor, 0, neighborCount)
	for age, s := range recent {
		q := &s.p
		same := p.template == q.template && p.template != hashStart
		if p.shape != q.shape && (!same || p.family != q.family) {
			continue
		}
		d := 0.23*logDistance(p.base, q.base, 1000) +
			0.26*logDistance(p.scanned, q.scanned, 1000) +
			0.17*logDistance(p.io, q.io, 1<<20) +
			0.34*logDistance(p.threads, q.threads, 0)
		if p.shape != q.shape {
			d += 0.63
		}
		if !same {
			d += 0.48
			if p.family != q.family {
				d += 0.32
			}
		}
		exact := p.exact != hashStart && p.exact == q.exact && p.shape == q.shape
		if exact {
			d *= 0.75
		}
		d += 0.0008 * float64(age)
		if !finite(d) || d > 2.85 {
			continue
		}
		if len(mem) == neighborCount && len(wall) == neighborCount &&
			d >= max(mem[neighborCount-1].dist, wall[neighborCount-1].dist) &&
			(!exact || d >= 0.10) {
			continue
		}
		md := d + 0.72*resourceDistance(p, q, true)
		td := d + 0.72*resourceDistance(p, q, false)
		if exact {
			if md < 0.10 {
				md *= 0.3
			}
			if td < 0.10 {
				td *= 0.3
			}
		}
		mem = insertNeighbor(mem, neighbor{s: s, dist: md, same: same})
		if s.actual.seconds > 0 {
			wall = insertNeighbor(wall, neighbor{s: s, dist: td, same: same})
		}
	}
	return mem, wall
}

func resourceDistance(p, q *estimateProfile, memory bool) float64 {
	if memory {
		return 0.24*logDistance(p.scanHeld, q.scanHeld, 4<<20) +
			0.25*logDistance(p.held, q.held, 4<<20) +
			0.11*logDistance(p.hash, q.hash, 4<<20) +
			0.10*logDistance(p.ordered, q.ordered, 10000) +
			0.30*logDistance(p.raw.peak, q.raw.peak, 1<<20)
	}
	return 0.28*logDistance(p.work, q.work, 0.05) +
		0.15*logDistance(p.ioTime, q.ioTime, 0.015) +
		0.10*logDistance(p.build, q.build, 10000) +
		0.09*logDistance(p.groups, q.groups, 10000) +
		0.12*logDistance(p.ordered, q.ordered, 10000) +
		0.22*logDistance(p.raw.seconds, q.raw.seconds, 0.02) +
		0.04*logDistance(p.serial, q.serial, 0.015)
}

type anchor struct {
	x, y, d, weight float64
	same            bool
}

// refine estimates the local relationship between measured and predicted
// values in log space. Choose between a fixed cost, sublinear growth and
// proportional growth using pairs of runs. Downweight outliers and fall
// back toward the plan when the neighbors are distant or disagree.
func refine(p *estimateProfile, near []neighbor, fallback float64, memory bool) float64 {
	if len(near) == 0 || fallback <= 0 || !finite(fallback) {
		return fallback
	}
	target := p.raw.seconds
	if memory {
		target = p.raw.peak
	}
	var a [neighborCount]anchor
	n, best := 0, math.Inf(1)
	for _, v := range near {
		q := &v.s.p
		x, y := q.raw.seconds, v.s.actual.seconds
		if memory {
			x, y = q.raw.peak, v.s.actual.peak
		}
		if x <= 0 || y <= 0 || !finite(x) || !finite(y) {
			continue
		}
		a[n] = anchor{x: math.Log(x), y: math.Log(y), d: v.dist, same: v.same}
		best = min(best, v.dist)
		n++
	}
	if n == 0 {
		return fallback
	}
	slopes := [3]float64{0, 0.55, 1}
	loss := [3]float64{0.23, 0.09, 0}
	var sumW, sameW float64
	for i := range n {
		w := math.Exp(-2.35 * (a[i].d - best))
		if !a[i].same {
			w *= 0.53
		}
		a[i].weight = w
		sumW += w
		if a[i].same {
			sameW += w
		}
		for j := range i {
			dx, dy := a[i].x-a[j].x, a[i].y-a[j].y
			if math.Abs(dx) < 0.12 {
				continue
			}
			pairW := math.Sqrt(w*a[j].weight) * min(1, math.Abs(dx))
			for k, slope := range slopes {
				loss[k] += pairW * min(1.6, math.Abs(dy-slope*dx))
			}
		}
	}
	if sumW <= 0 || !finite(sumW) {
		return fallback
	}
	chosen := 2
	for k := range 2 {
		if loss[k]+0.025 < loss[chosen] {
			chosen = k
		}
	}
	x := math.Log(target)
	var avg, spread float64
	for i := range n {
		dx := x - a[i].x
		y := a[i].y + dx + (slopes[chosen]-1)*bounded(dx, -1.6, 1.6)
		a[i].y = y
		avg += a[i].weight * y
	}
	avg /= sumW
	var centered, weights float64
	for i := range n {
		err := math.Abs(a[i].y - avg)
		w := a[i].weight / max(1, err/0.55)
		centered += w * a[i].y
		weights += w
		spread += a[i].weight * min(err, 2)
	}
	if weights <= 0 {
		return fallback
	}
	avg, spread = centered/weights, spread/sumW
	conf := (0.55 + 0.42*sameW/sumW) * math.Exp(-0.48*best-0.72*spread)
	if best < 0.035 && sameW > 0.8*sumW {
		conf = max(conf, 0.91*math.Exp(-0.6*spread))
	}
	if conf < 0.10 {
		return fallback
	}
	allowance := 0.10
	if memory {
		allowance = 0.16
	}
	avg += allowance * min(spread, 0.55)
	delta := avg - math.Log(fallback)
	limit := 1.15 + 2.3*math.Exp(-best)
	if best < 0.06 && sameW > 0.8*sumW {
		limit = 5.5
	}
	return fallback * math.Exp(conf*bounded(delta, -limit, limit))
}
