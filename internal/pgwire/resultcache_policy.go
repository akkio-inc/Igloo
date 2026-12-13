package pgwire

import (
	"cmp"
	"container/list"
	"slices"
	"strings"
	"time"
)

// All of the policy, including the histories of runs whose rows we didn't
// take, is under resultCache.mu. None of it decides whether a hit is valid.

// resultLRU ages out one key at a time. In particular, reaching the limit
// on verdicts mustn't make a whole dashboard need EXPLAIN again.
type resultLRU[K comparable, V any] struct {
	items map[K]*list.Element
	order list.List
}

type resultItem[K comparable, V any] struct {
	key   K
	value V
}

func (l *resultLRU[K, V]) get(key K) (V, bool) {
	if e := l.items[key]; e != nil {
		l.order.MoveToFront(e)
		return e.Value.(*resultItem[K, V]).value, true
	}
	var zero V
	return zero, false
}

func (l *resultLRU[K, V]) put(key K, value V, limit int) {
	if l.items == nil {
		l.items = make(map[K]*list.Element)
	}
	e := l.items[key]
	if e == nil && len(l.items) == limit {
		e = l.order.Back()
		delete(l.items, e.Value.(*resultItem[K, V]).key)
	}
	if e == nil {
		e = l.order.PushFront(&resultItem[K, V]{})
	} else {
		l.order.MoveToFront(e)
	}
	*e.Value.(*resultItem[K, V]) = resultItem[K, V]{key, value}
	l.items[key] = e
}

// A join's version is checked as a whole as before. Individual versions
// let a change seen by another statement reclaim all dependent results.
type tableStamp struct {
	name    string
	version uint64
}

type resultTable struct {
	tableStamp
	entries map[*list.Element]struct{}
	link    *list.Element
	checked uint64
}

// The engine can check a table by name without keeping its load headers.
// If the name is ambiguous, use the exact version of the load instead.
type resultCatalog interface {
	DataVersion() uint64
	TableVersion(schema, name string) uint64
}

func tableVersion(catalog resultCatalog, name string) (uint64, bool) {
	if catalog == nil {
		return 0, false
	}
	if name == "" {
		return catalog.DataVersion() ^ catalogStampMask, true
	}
	schema, table, ok := strings.Cut(name, ".")
	if !ok || strings.Contains(table, ".") {
		return 0, false
	}
	return catalog.TableVersion(schema, table), true
}

// Check every input now. When the catalog changed, also check a bounded
// number of other tables per lookup. This reclaims cold dashboards even
// if only unrelated queries run after a load. No catalog lock or I/O is
// needed to read the engine's version counters.
func (c *resultCache) checkTables(q resultQuery) {
	c.invalidate(q.tables)
	if q.catalog == nil {
		return
	}
	version := q.catalog.DataVersion()
	for range 8 {
		e := c.checks.Front()
		if e == nil {
			break
		}
		t := e.Value.(*resultTable)
		if t.checked == version {
			break
		}
		if v, ok := tableVersion(q.catalog, t.name); ok && v != t.version {
			c.invalidate([]tableStamp{{t.name, v}})
			continue
		}
		t.checked = version
		c.checks.MoveToBack(e)
	}
}

func (c *resultCache) invalidate(tables []tableStamp) {
	before := c.used
	for _, t := range tables {
		if old := c.tables[t.name]; old != nil && old.version != t.version {
			for e := range old.entries {
				c.drop(e)
			}
		}
	}
	if before != c.used {
		c.metrics.resultCacheBytes(c.used)
	}
}

func (c *resultCache) index(e *list.Element) {
	for _, t := range e.Value.(*cachedResult).tables {
		b := c.tables[t.name]
		if b == nil {
			b = &resultTable{tableStamp: t, entries: make(map[*list.Element]struct{})}
			b.link = c.checks.PushFront(b)
			c.tables[t.name] = b
		}
		b.entries[e] = struct{}{}
	}
}

const (
	firstRun    = iota
	singleReset // the previous version was requested only once
	activeReset
	secondRun
	laterRun
	runClasses
)

// A trial succeeds when the next request for the key sees the same data.
// Counting skipped requests too lets us learn that a scan has ended.
type resultTrials struct{ trials, paid uint32 }

func (t *resultTrials) observe() {
	if t.trials >= 1024 {
		t.trials /= 2
		t.paid /= 2
	}
	t.trials++
}

func (t *resultTrials) pay() {
	if t.paid < t.trials {
		t.paid++
	}
}

func (t resultTrials) probability(prior, weight float64) float64 {
	return (float64(t.paid) + prior*weight) / (float64(t.trials) + weight)
}

const (
	maxResultHistory = 65536
	maxResultShapes  = 4096
	// The cost of going through the row encoders and copying the result,
	// in nanoseconds per byte. Use the same units as the measured times.
	capturePerByte = float64(180*time.Microsecond) / 1024
)

type resultPolicy struct {
	clock   float64
	reuse   [runClasses]resultTrials
	history resultLRU[resultKey, *resultHistory]
	shapes  resultLRU[string, *resultCohort]
}

// The shape is the workload controller's, shared by queries differing
// only in their literals. It predicts cost and size, never identity.
type resultCohort struct {
	reuse [runClasses]resultTrials
	sizes [24]resultTrials // would the result have fit at 256, 512, ... bytes?
	cost  float64
}

type resultHistory struct {
	version                 uint64
	shape                   string
	run                     uint32
	class                   int
	last, heat, probability float64
	cost                    float64
	known, failed           int64 // measured size, or the largest limit it exceeded
}

func (c *resultCache) historyLimit() int {
	return int(min(maxResultHistory, max(64, c.max/1024)))
}

func (c *resultCache) request(key resultKey, version uint64, shape string, h *resultHistory) *resultHistory {
	p := &c.policy
	// Age by requests relative to the working set and by bytes admitted
	// (see finish). A burst of unique misses shouldn't erase all heat.
	p.clock += 0.42 / (float64(len(c.entries)) + 96)
	if h == nil {
		h, _ = p.history.get(key)
		if h == nil {
			h = &resultHistory{shape: shape}
			p.history.put(key, h, c.historyLimit())
		}
	}
	g, ok := p.shapes.get(h.shape)
	if !ok {
		g = &resultCohort{}
		p.shapes.put(h.shape, g, int(min(maxResultShapes, max(16, c.max/8192))))
	}
	switch {
	case h.run == 0:
		h.class, h.run = firstRun, 1
	case h.version != version:
		h.class = singleReset
		if h.run > 1 {
			h.class = activeReset
		}
		h.run, h.failed, h.known = 1, 0, 0
		h.heat *= 0.72
	default:
		p.reuse[h.class].pay()
		g.reuse[h.class].pay()
		h.run = min(1<<30, h.run+1)
		h.class = laterRun
		if h.run == 2 {
			h.class = secondRun
		}
		age := p.clock - h.last
		h.heat = min(96, (h.heat+1)/(1+0.65*age+0.12*age*age))
	}
	h.version, h.last = version, p.clock
	k := h.class
	p.reuse[k].observe()
	g.reuse[k].observe()
	prior := [...]float64{0.36, 0.38, 0.76, 0.66, 0.89}
	weight := [...]float64{40, 18, 18, 20, 28}
	global := p.reuse[k].probability(prior[k], weight[k])
	h.probability = g.reuse[k].probability(global, 14)
	return h
}

// learn records only the limits tested. When a capture stopped at a
// limit we know it would have failed at every smaller limit, but nothing
// about the larger ones. A complete result answers all the trials.
func (p *resultPolicy) learn(f *resultFill) {
	h := f.flight.history
	h.cost = float64(max(f.cost, time.Microsecond))
	over := f.over || f.size > f.max
	if over {
		h.known, h.failed = 0, f.max
	} else {
		h.known, h.failed = f.size, 0
	}
	g, ok := p.shapes.get(h.shape)
	if !ok {
		return
	}
	if g.cost == 0 {
		g.cost = h.cost
	} else {
		g.cost += 0.2 * (h.cost - g.cost)
	}
	for i := range g.sizes {
		limit := int64(256) << i
		if over && limit > f.max {
			break
		}
		g.sizes[i].observe()
		if !over && f.size <= limit {
			g.sizes[i].pay()
		}
	}
}

// captureLimit prices a miss before a row is boxed. A cold cache can
// try small results immediately. Once a shape proves to be a scan, wait
// for another request, even if the first run didn't take any rows.
func (c *resultCache) captureLimit(h *resultHistory, estimate time.Duration) int64 {
	g, _ := c.policy.shapes.get(h.shape)
	p := h.probability
	cost := max(float64(estimate), g.cost)
	if h.cost > 0 {
		cost = h.cost
	}
	free := c.max - c.used
	if h.class == firstRun && (p < 0.12 || free < c.entryMax && p < 0.5) {
		return 0
	}

	// Spend at most the expected work saved before the next miss. A
	// repeat that outgrew its last trial can try again at a larger limit.
	odds := p / max(0.01, 1-p)
	budget := cost * odds / capturePerByte
	limit := min(c.entryMax, 64<<10)
	if budget >= float64(c.max) {
		limit = c.max
	} else {
		limit = max(limit, int64(budget))
	}
	if h.known > 0 {
		if h.known > limit && h.run < 3 {
			return 0
		}
		limit = min(c.max, h.known+h.known/4+32)
	} else if h.failed > 0 {
		if h.failed >= c.max || h.run < 3 && limit <= h.failed {
			return 0
		}
		limit = max(limit, min(c.max, 2*h.failed))
	} else if h.class == firstRun {
		// Compare the expected savings at each observed ceiling with
		// the cost of reaching it on a failed probe.
		best, tested := 0.0, false
		var chosen int64
		for i, bin := range g.sizes {
			n := int64(256) << i
			if n > limit || bin.trials < 8 {
				break
			}
			tested = true
			fit := float64(bin.paid) / float64(bin.trials)
			gain := p*cost*fit - (1-fit)*float64(n)*capturePerByte
			if gain > best {
				best, chosen = gain, n
			}
		}
		if tested {
			limit = chosen
		}
	}
	if limit > free {
		// A known result that couldn't displace even the cheapest
		// candidate isn't worth copying again.
		if cheapest := c.cheapest(); cheapest > 0 {
			worth := 1.65 * cost * h.strength(c.policy.clock) / cheapest
			if worth < float64(limit) {
				limit = max(free, int64(worth))
			}
		}
	}
	if limit < h.known || limit <= h.failed || limit < resultOverhead {
		return 0
	}
	return limit
}

func (h *resultHistory) strength(now float64) float64 {
	age := now - h.last
	decay := 0.66
	if h.run == 1 {
		decay = 1.75
	}
	return (0.075 + 0.94*h.probability + h.heat) / (1 + decay*age + 0.28*age*age)
}

func (c *resultCache) density(r *cachedResult) float64 {
	return r.history.cost * r.history.strength(c.policy.clock) / float64(r.size)
}

// Sample a bounded window of older results. Most recent hits get a
// reprieve and neither a probe nor an admission scans the cache.
const resultSample = 64

func (c *resultCache) cheapest() float64 {
	var cheapest float64
	e := c.lru.Back()
	for i := 0; i < resultSample && e != nil; i++ {
		d := c.density(e.Value.(*cachedResult))
		if i == 0 || d < cheapest {
			cheapest = d
		}
		e = e.Prev()
	}
	return cheapest
}

// makeRoom compares the measured benefit with the whole cost of making
// room, before dropping anything. A large result must pay for all the
// smaller results it would displace.
func (c *resultCache) makeRoom(r *cachedResult) bool {
	need := r.size - (c.max - c.used)
	if need <= 0 {
		return true
	}
	type victim struct {
		e       *list.Element
		density float64
	}
	var pool [resultSample]victim
	n := 0
	for e := c.lru.Back(); e != nil && n < len(pool); e = e.Prev() {
		pool[n] = victim{e, c.density(e.Value.(*cachedResult))}
		n++
	}
	slices.SortFunc(pool[:n], func(a, b victim) int { return cmp.Compare(a.density, b.density) })
	budget := c.density(r) * float64(r.size)
	for i, v := range pool[:n] {
		size := v.e.Value.(*cachedResult).size
		// Surplus space can be reused. Charge part of it to this run.
		budget -= v.density * (float64(min(size, need)) + 0.22*float64(max(0, size-need)))
		if budget < 0 {
			return false
		}
		need -= size
		if need <= 0 {
			for _, drop := range pool[:i+1] {
				c.drop(drop.e)
			}
			return true
		}
	}
	return false
}
