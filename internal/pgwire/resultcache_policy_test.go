package pgwire

import (
	"container/list"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func cacheTestKey(i int) (k resultKey) {
	binary.LittleEndian.PutUint64(k[:], uint64(i))
	return k
}

// Check the real query startup and row sender. A one-row result fits in
// a single chunk, so a whole chunk proves even the first row wasn't boxed.
func TestResultCacheScanBypass(t *testing.T) {
	env := startRefreshServer(t, func(o *Options) { o.ResultCacheSize = 4 << 20 })
	conn := env.testServer.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, conn, "CREATE TABLE lake.public.visits AS SELECT i FROM range(100) t(i)")
	query := func(i int) int64 {
		t.Helper()
		before := chunksSent.Load()
		got := texts(t, conn, fmt.Sprintf("SELECT i FROM lake.public.visits WHERE i = %d", i))
		if len(got) != 1 || got[0] != strconv.Itoa(i) {
			t.Fatalf("query %d returned %v", i, got)
		}
		return chunksSent.Load() - before
	}
	if n := query(1); n != 0 {
		t.Fatalf("cold fill sent %d whole chunks", n)
	}
	for i := 2; i < 32; i++ {
		query(i)
	}
	if n := query(32); n != 1 {
		t.Fatalf("scan sent %d whole chunks, want one", n)
	}
	if n := query(32); n != 0 {
		t.Fatalf("repeat sent %d whole chunks instead of capturing", n)
	}
	env.srv.results.mu.Lock()
	defer env.srv.results.mu.Unlock()
	if len(env.srv.results.flights) != 0 || env.srv.results.policy.reuse[secondRun].trials == 0 {
		t.Fatal("skipped requests must leave no flight and count towards reuse")
	}
}

// Reading a third query on a changed table must reclaim both the first
// and a join, while leaving their other input's own result alone.
func TestResultCacheTableIndex(t *testing.T) {
	env := startRefreshServer(t, func(o *Options) { o.ResultCacheSize = 4 << 20 })
	conn := env.admin
	mustExec(t, conn, "CREATE TABLE lake.public.orders AS SELECT i FROM range(10) t(i)")
	mustExec(t, conn, "CREATE TABLE lake.public.customers AS SELECT i FROM range(12) t(i)")
	const join = "SELECT count(*) FROM lake.public.orders JOIN lake.public.customers USING (i)"
	for _, q := range []string{
		"SELECT count(*) FROM lake.public.orders",
		"SELECT count(*) FROM lake.public.customers", join,
	} {
		count(t, conn, q)
	}
	c := env.srv.results
	check := func(orders, customers, entries int) {
		t.Helper()
		c.mu.Lock()
		defer c.mu.Unlock()
		for name, n := range map[string]int{"public.orders": orders, "public.customers": customers} {
			table := c.tables[name]
			if table == nil || len(table.entries) != n {
				t.Fatalf("%s: got %+v, want %d dependencies", name, table, n)
			}
		}
		if len(c.entries) != entries || len(c.tables) != 2 {
			t.Fatalf("%d entries for %d tables, want %d entries for two tables", len(c.entries), len(c.tables), entries)
		}
	}
	check(2, 2, 3)
	mustExec(t, conn, "INSERT INTO lake.public.orders VALUES (10)")
	// The next query doesn't touch orders at all.
	if n := count(t, conn, "SELECT count(*) FROM lake.public.customers"); n != 12 {
		t.Fatalf("unrelated count %d", n)
	}
	c.mu.Lock()
	left, indexed := len(c.entries), c.tables["public.orders"] != nil
	c.mu.Unlock()
	if left != 1 || indexed {
		t.Fatalf("after an unrelated read: %d entries, orders still indexed: %v", left, indexed)
	}
	if n := count(t, conn, "SELECT max(i) FROM lake.public.orders"); n != 10 {
		t.Fatalf("new maximum %d", n)
	}
	check(1, 1, 2)
	if n := count(t, conn, join); n != 11 {
		t.Fatalf("stale join: %d rows", n)
	}
	check(2, 2, 3)
}

func TestResultCacheCaptureLimits(t *testing.T) {
	c := newResultCache(1<<20, nil)
	key := cacheTestKey(1)
	_, _, f := c.lookupQuery(key, resultQuery{version: 1, shape: "aggregate"})
	if f == nil || f.max != c.entryMax {
		t.Fatalf("unexpected cold limit: %+v", f)
	}
	f.add([]any{strings.Repeat("x", 96<<10)})
	f.cost, f.tag = 250*time.Millisecond, "SELECT 1"
	c.finish(f, nil, 1)
	g, _ := c.policy.shapes.get("aggregate")
	if !f.over || c.used != 0 || g.sizes[8].trials != 1 || g.sizes[8].paid != 0 || g.sizes[9].trials != 0 {
		t.Fatalf("overflow at 64 KiB must provide no evidence at 128 KiB: %+v", g.sizes)
	}
	_, _, f = c.lookupQuery(key, resultQuery{version: 1, shape: "aggregate"})
	if f == nil || f.max <= c.entryMax || f.max > c.max {
		t.Fatalf("expensive repeat did not get a larger trial: %+v", f)
	}
	f.add([]any{strings.Repeat("x", 96<<10)})
	f.cost, f.tag = 250*time.Millisecond, "SELECT 1"
	c.finish(f, nil, 1)
	if !c.has(key, resultQuery{version: 1}) || g.sizes[8].paid != 0 || g.sizes[9].paid != 1 || c.used <= c.entryMax || c.used > c.max {
		t.Fatalf("large aggregate: used %d, size trials %+v", c.used, g.sizes)
	}
}

func TestResultCacheEvictionValue(t *testing.T) {
	const size = 4096
	c := newResultCache(4*size, nil)
	insert := func(i int, bytes int64, cost time.Duration) {
		t.Helper()
		_, _, f := c.lookup(cacheTestKey(i), 1, nil, c.max)
		if f == nil {
			t.Fatalf("no fill for key %d", i)
		}
		f.tag, f.cost = "SELECT 1", cost
		f.size = bytes - resultOverhead - int64(len(f.tag))
		c.finish(f, nil, 1)
	}
	// Same size, different costs. The most expensive is the oldest.
	insert(0, size, time.Second)
	insert(1, size, time.Millisecond)
	insert(2, size, time.Millisecond)
	insert(3, size, 10*time.Millisecond)
	// An unsuccessful exchange must not evict even a single result.
	insert(4, 3*size, 2*time.Millisecond)
	if len(c.entries) != 4 || c.has(cacheTestKey(4), resultQuery{version: 1}) || c.used != c.max {
		t.Fatal("partially evicted the cache for an unaffordable result")
	}
	insert(5, 2*size, 100*time.Millisecond)
	if !c.has(cacheTestKey(0), resultQuery{version: 1}) || !c.has(cacheTestKey(3), resultQuery{version: 1}) || !c.has(cacheTestKey(5), resultQuery{version: 1}) || len(c.entries) != 3 || c.used != c.max {
		t.Fatalf("expected only the two cheap results to be evicted, %d entries, %d bytes", len(c.entries), c.used)
	}
}

func TestResultCachePolicyBounds(t *testing.T) {
	c := newResultCache(64<<10, nil)
	hot := cacheTestKey(0)
	for i := range max(maxMemos, maxVerdicts) + 3 {
		key := cacheTestKey(i)
		c.memos.put(key, memo{key: key}, maxMemos)
		c.verdicts.put(key, i%2 == 0, maxVerdicts)
		c.memos.get(hot)
		c.verdicts.get(hot)
		_, _, f := c.lookupQuery(key, resultQuery{version: 1, shape: strconv.Itoa(i), estimate: time.Millisecond})
		if f != nil {
			f.tag = "SELECT 0"
			c.finish(f, nil, 1)
		}
	}
	if len(c.memos.items) != maxMemos || len(c.verdicts.items) != maxVerdicts ||
		c.memos.items[hot] == nil || c.verdicts.items[hot] == nil ||
		c.memos.items[cacheTestKey(1)] != nil || c.verdicts.items[cacheTestKey(1)] != nil {
		t.Fatal("expected incremental eviction with the frequently used entries preserved")
	}
	if n, m := len(c.policy.history.items), len(c.policy.shapes.items); n > 64 || m > 16 || n == 0 || m == 0 {
		t.Fatalf("unbounded history: %d requests, %d shapes", n, m)
	}
	c.purge()
	if c.used != 0 || len(c.memos.items)+len(c.verdicts.items)+len(c.policy.history.items)+len(c.policy.shapes.items)+len(c.tables) != 0 {
		t.Fatal("purge retained state")
	}
}

func TestResultCacheFlightVersions(t *testing.T) {
	c := newResultCache(1<<20, nil)
	key := cacheTestKey(1)
	_, _, old := c.lookup(key, 1, nil, c.entryMax)
	_, waiting, _ := c.lookup(key, 1, nil, c.entryMax)
	_, _, fresh := c.lookup(key, 2, nil, c.entryMax)
	old.tag, fresh.tag = "SELECT 0", "SELECT 1"
	c.finish(fresh, nil, 2)
	c.finish(old, nil, 1)
	<-waiting.done
	if waiting.res != nil || !c.has(key, resultQuery{version: 2}) || c.has(key, resultQuery{version: 1}) {
		t.Fatal("a superseded flight published its result")
	}
	_, _, old = c.lookup(key, 3, nil, c.entryMax)
	old.tag = "SELECT 1"
	c.purge()
	_, _, fresh = c.lookup(key, 3, nil, c.entryMax)
	if fresh == nil {
		t.Fatal("new request joined a flight from before purge")
	}
	c.finish(old, nil, 3)
	c.finish(fresh, nil, 4)
	if c.used != 0 || len(c.flights)+len(c.entries) != 0 {
		t.Fatal("published a purged or changed result")
	}
}

func TestResultCacheConcurrentPolicy(t *testing.T) {
	c := newResultCache(32<<10, nil)
	var version atomic.Uint64
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for i := range 600 {
				if worker == 0 && i%29 == 0 {
					version.Add(1)
				}
				if worker == 1 && i%137 == 0 {
					c.purge()
				}
				v := version.Load()
				tables := []tableStamp{{"sales", v}}
				q := resultQuery{version: v, tables: tables, shape: "chart", estimate: time.Millisecond}
				res, flight, fill := c.lookupQuery(cacheTestKey((i+worker)%32), q)
				if fill != nil {
					fill.tag = "SELECT 1"
					fill.add([]any{v, strings.Repeat("a", 1024)})
					c.finish(fill, nil, version.Load())
				} else if flight != nil {
					<-flight.done
					res = flight.res
				}
				if res != nil && (res.version != v || res.rows[0][0] != v) {
					t.Errorf("received version %d for %d", res.version, v)
				}
				c.mu.Lock()
				if c.used < 0 || c.used > c.max || len(c.entries) != c.lru.Len() {
					t.Errorf("used %d, %d entries for %d nodes", c.used, len(c.entries), c.lru.Len())
				}
				c.mu.Unlock()
			}
		})
	}
	wg.Wait()
	var total int64
	for _, e := range c.entries {
		total += e.Value.(*cachedResult).size
		if _, ok := c.tables["sales"].entries[e]; !ok {
			t.Fatal("missing index link")
		}
	}
	if total != c.used || len(c.flights) != 0 {
		t.Fatalf("retained %d bytes, accounted %d, outstanding flights %d", total, c.used, len(c.flights))
	}
}

// The two policies see identical requests, executions and table updates.
// Hits save the trace's CPU time. Charge the reference serialization cost
// for every byte actually fed to resultFill.add, including partial fills.
// The benchmark additionally measures real copy time and allocations.
const traceCapacity = 512 << 10

type cacheRequest struct {
	key    resultKey
	shape  string
	tables []tableStamp
	rows   int
	cpu    time.Duration
}

func dashboardTrace(seed uint64) []cacheRequest {
	r := rand.New(rand.NewPCG(seed, 23))
	zipf := rand.NewZipf(r, 1.18, 1, 95)
	sources := []string{"sales", "clients", "inventory", "events"}
	var requests []cacheRequest
	for burst := range 32 {
		// Refresh the fact table every four bursts and the events
		// table every burst. Shift the active dashboard twice.
		versions := []uint64{uint64(burst / 4), 1, uint64(burst / 16), uint64(burst)}
		for range 64 {
			id := (int(zipf.Uint64()) + burst/12*32) % 96
			table := id % len(sources)
			q := cacheRequest{
				key: cacheTestKey(id), shape: sources[table],
				tables: []tableStamp{{sources[table], versions[table]}},
				rows:   8 << ((id*5 + 6) % 7), cpu: time.Duration(4+id*31%87) * time.Millisecond,
			}
			// Expensive grouped queries with a wider result.
			if id%8 == 0 {
				q.cpu = 240 * time.Millisecond
			}
			requests = append(requests, q)
		}
		// A notebook pages through new filters. Some results exceed
		// the old per-entry limit and some fit, displacing charts.
		for i := range 64 {
			requests = append(requests, cacheRequest{
				key: cacheTestKey(1000 + burst*64 + i), shape: "filters",
				tables: []tableStamp{{"events", versions[3]}},
				rows:   32 << r.IntN(6), cpu: time.Duration(1+r.IntN(8)) * time.Millisecond,
			})
		}
	}
	return requests
}

// traceLRU implements the previous policy: capture every miss up to
// 1/16 of the cache, check versions lazily and evict by recency alone.
type traceLRU struct {
	*resultCache
}

func (c *traceLRU) drop(e *list.Element) {
	r := c.lru.Remove(e).(*cachedResult)
	c.used -= r.size
	delete(c.entries, r.key)
}

func (c *traceLRU) lookup(q cacheRequest) (*cachedResult, *resultFill) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entries[q.key]; e != nil {
		r := e.Value.(*cachedResult)
		if r.version == q.tables[0].version {
			c.lru.MoveToFront(e)
			return r, nil
		}
		c.drop(e)
	}
	f := &resultFlight{version: q.tables[0].version, done: make(chan struct{})}
	c.flights[q.key] = f
	return nil, &resultFill{key: q.key, max: traceCapacity / 16, flight: f}
}

func (c *traceLRU) finish(f *resultFill, version uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.flights, f.key)
	defer close(f.flight.done)
	f.size += 32 + 40 + 96 + int64(len(f.tag))
	if f.over || f.size > f.max {
		return
	}
	r := &cachedResult{key: f.key, version: version, rows: f.rows, size: f.size, tag: f.tag}
	c.entries[r.key] = c.lru.PushFront(r)
	c.used += r.size
	for c.used > traceCapacity {
		c.drop(c.lru.Back())
	}
}

type cacheSavings struct {
	hits, captures int
	saved, penalty time.Duration
}

func (s cacheSavings) net() time.Duration { return s.saved - s.penalty }

func replayCacheTrace(t testing.TB, trace []cacheRequest, adaptive bool) cacheSavings {
	var stats cacheSavings
	c := newResultCache(traceCapacity, nil)
	old := traceLRU{newResultCache(traceCapacity, nil)}
	row := []any{uint64(0), 123.5, strings.Repeat("s", 56)}
	for _, q := range trace {
		var hit *cachedResult
		var fill *resultFill
		v := q.tables[0].version
		if adaptive {
			// No cost oracle. Only previously completed runs provide
			// estimates, including for queries that exceeded the limit.
			hit, _, fill = c.lookupQuery(q.key, resultQuery{version: v, tables: q.tables, shape: q.shape})
		} else {
			hit, fill = old.lookup(q)
		}
		if hit != nil {
			if hit.version != v || len(hit.rows) != q.rows || hit.rows[0][0] != v {
				t.Fatalf("stale hit: got version %d (%d rows), want %d (%d rows)", hit.version, len(hit.rows), v, q.rows)
			}
			stats.hits++
			stats.saved += q.cpu
			continue
		}
		if fill == nil {
			continue
		}
		stats.captures++
		row[0] = v
		for range q.rows {
			fill.add(row)
			if fill.over {
				break
			}
		}
		stats.penalty += time.Duration(float64(fill.size) * capturePerByte)
		fill.tag = "SELECT " + strconv.Itoa(q.rows)
		if adaptive {
			fill.cost = q.cpu
			c.finish(fill, nil, v)
		} else {
			old.finish(fill, v)
		}
		if c.used < 0 || c.used > c.max || old.used > traceCapacity {
			t.Fatalf("capacity exceeded: %d and %d bytes", c.used, old.used)
		}
	}
	return stats
}

func TestResultCacheTrace(t *testing.T) {
	for seed := range uint64(3) {
		trace := dashboardTrace(seed)
		old := replayCacheTrace(t, trace, false)
		got := replayCacheTrace(t, trace, true)
		t.Logf("seed %d, %d requests: LRU %d hits, %d captures, %v net saved, %v capture cost; cost-aware %d hits, %d captures, %v net saved, %v capture cost",
			seed, len(trace), old.hits, old.captures, old.net(), old.penalty, got.hits, got.captures, got.net(), got.penalty)
		if got.net() <= old.net()*3/2 || got.penalty*4 >= old.penalty {
			t.Errorf("seed %d: want at least 50%% more net CPU saved and 75%% less capture cost", seed)
		}
	}
}

func BenchmarkResultCacheTrace(b *testing.B) {
	trace := dashboardTrace(0)
	for _, policy := range []string{"LRU", "CostAware"} {
		b.Run(policy, func(b *testing.B) {
			b.ReportAllocs()
			var s cacheSavings
			for b.Loop() {
				s = replayCacheTrace(b, trace, policy == "CostAware")
			}
			b.ReportMetric(float64(s.net())/float64(time.Millisecond), "net-ms/trace")
			b.ReportMetric(float64(s.penalty)/float64(time.Millisecond), "capture-ms/trace")
			b.ReportMetric(float64(s.captures), "captures/trace")
			b.ReportMetric(float64(s.hits), "hits/trace")
		})
	}
}
