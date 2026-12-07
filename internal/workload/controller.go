package workload

import (
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Controller holds statements back until their limits allow them to start,
// on one replica: a statement counts against its Slots while it runs, its
// memory reservation against the replica's query memory (DuckDB's memory
// limit), and, if it is Counted, against the replica's own limit of
// statements at once (see LimitReplica).
//
// Statements that must wait do so in the order they would end if each started
// when it came and ran alone (see Limits.Expect, costs.go), which is arrival
// order for statements with no history. A statement never overtakes one ahead
// of it that waits for the same slots, nor, if it reserves memory, one that
// waits for memory, so a large reservation is not starved by a stream of
// small ones: a later statement goes first only if it would end first.
// Statements whose limits differ do not hold each other up.
//
// DuckDB has one memory pool per process and cannot stop a statement at
// its reservation: one that needs more spills to disk once the replica's
// memory is used up. Reservations decide how many statements start at
// once, not what each may use; for hard isolation, run a separate compute
// pool.
type Controller struct {
	// budget is the replica's query memory in bytes; zero means unknown,
	// and reservations are then not enforced.
	budget int64

	// replicaMax is the replica's limit of counted statements at once;
	// zero means none.
	replicaMax int

	// history estimates reservations from what statements allocated (see
	// footprints.go).
	history footprints
	took    localTimes

	// forms pick the form of each statement shape's FLATTENs (see forms.go).
	forms flattenForms
	// costs say how long statements take and which are light (see costs.go).
	costs costs

	mu       sync.Mutex
	reserved int64
	running  map[string]int
	// replicaRunning counts the counted statements running.
	replicaRunning int
	// apartRunning counts the statements running in the second DuckDB.
	apartRunning int
	queue        []*waiter
	// active are the statements running under the controller's limits,
	// whose peaks SampleMemory keeps.
	active map[*waiter]struct{}
	// unseen tracks first-seen statements except those whose plans are slight.
	unseen map[*waiter]struct{}
	// patience is how long a statement nothing is known of waits while none
	// such starts or ends, lastTurn when one last did, and lastLate when one
	// that had waited as long last went (see unseenPatience).
	patience time.Duration
	lastTurn time.Time
	lastLate time.Time
	// lateRunning counts the statements running that started late.
	lateRunning int
	// held is what DuckDB last held for running statements, as SampleMemory
	// read it; zero before it has.
	held int64
	// alone says a statement waits or runs alone (see Limits.Alone).
	alone bool

	waiting prometheus.Gauge
	waited  prometheus.Counter
}

// waiter is a statement waiting to start.
type waiter struct {
	slots  Slots
	memory int64
	// counted says it counts against the replica's limit.
	counted bool
	// unseen says no history or slight plan vouches for its working set.
	unseen bool
	// planned is a first-seen plan's working set, multiplied by planShort.
	// Zero means the plan gives no basis for starting beside another unseen.
	planned int64
	// overdue says it is unseen and has waited for as long as it does (see
	// unseenPatience), and late that it is the one of them that may start.
	overdue, late bool
	// apart says it runs in the second DuckDB (see Limits.Apart), and yields
	// that it holds nobody back as it waits (see Limits.Alone).
	apart, yields bool
	// due is its place in line: when it came, plus how long it takes alone.
	due time.Time
	// released says it has ended, and estimated that history set its memory, not
	// its role or user.
	released, estimated bool
	ready               chan struct{}
	// admitted is set, under the controller's lock, once the statement
	// holds its slot and reservation.
	admitted bool
	// peak is the most memory it was seen holding while it ran, and
	// sampled says a sample fell within its run (see SampleMemory).
	peak    int64
	sampled bool
}

// NewController enforces limits against budget bytes of query memory.
func NewController(budget int64) *Controller {
	return &Controller{
		budget:  budget,
		running: make(map[string]int),
		active:  make(map[*waiter]struct{}),
		unseen:  make(map[*waiter]struct{}),

		patience: unseenPatience,
		waiting: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "igloo_statements_waiting",
			Help: "Statements waiting for the replica's or their role's concurrency or memory limit before they start.",
		}),
		waited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "igloo_statement_wait_seconds_total",
			Help: "Time statements spent waiting for the replica's or their role's limits.",
		}),
	}
}

// LimitReplica lets at most n statements that are Counted run at once on
// the replica, whoever runs them, as a Snowflake warehouse's
// MAX_CONCURRENCY_LEVEL does; further ones wait in line. Zero or less
// means no limit. It is set once, before statements run.
func (c *Controller) LimitReplica(n int) { c.replicaMax = max(n, 0) }

// ReplicaLimit is LimitReplica's limit; zero means none.
func (c *Controller) ReplicaLimit() int {
	if c == nil {
		return 0
	}
	return c.replicaMax
}

// Metrics are the controller's Prometheus metrics.
func (c *Controller) Metrics() []prometheus.Collector {
	return []prometheus.Collector{c.waiting, c.waited}
}

// ErrAloneTaken is what Admit returns for a statement to run alone (see
// Limits.Alone) while another waits or runs so.
var ErrAloneTaken = errors.New("another statement is waiting to run alone, or running alone")

// admitAlone is Admit of a statement to run alone (see Limits.Alone). Six
// statements that ran out of memory beside a dashboard's load waited for all
// of it in line, and as each held back every statement behind it that reserved
// memory, nothing started for 150 s.
func (c *Controller) admitAlone(ctx context.Context, l Limits) (release func() (int64, bool), waited time.Duration, err error) {
	c.mu.Lock()
	if c.alone {
		c.mu.Unlock()
		return nil, 0, ErrAloneTaken
	}
	c.alone = true
	c.mu.Unlock()
	free := func() {
		c.mu.Lock()
		c.alone = false
		c.mu.Unlock()
	}
	l.Alone, l.Memory, l.Estimated, l.Unseen, l.yields = false, math.MaxInt64, false, false, true
	done, waited, err := c.Admit(ctx, l)
	if err != nil {
		free()
		return nil, waited, err
	}
	var once sync.Once
	return func() (int64, bool) {
		peak, sampled := done()
		once.Do(free)
		return peak, sampled
	}, waited, nil
}

// Budget is the replica's query memory in bytes, zero if unknown.
func (c *Controller) Budget() int64 {
	if c == nil {
		return 0
	}
	return c.budget
}

// Memory is what the controller knows of the memory now: what the running
// statements reserved, what DuckDB last held for them in all as
// SampleMemory read it, how many run, and how many wait.
type Memory struct {
	Reserved, Held   int64
	Running, Waiting int
}

// Memory returns what the controller knows of the memory now.
func (c *Controller) Memory() Memory {
	if c == nil {
		return Memory{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return Memory{Reserved: c.reserved, Held: c.held, Running: len(c.active), Waiting: len(c.queue)}
}

// Admit waits until a statement under l may start, or ctx ends, in which
// case it returns ctx's error. The statement must call release when it
// ends, which returns the most memory it was seen holding, peak, if a
// sample fell within its run, sampled (see SampleMemory). waited is how
// long it was held back.
func (c *Controller) Admit(ctx context.Context, l Limits) (release func() (peak int64, sampled bool), waited time.Duration, err error) {
	return c.AdmitPlanned(ctx, l, nil)
}

// AdmitPlanned is Admit with an optional estimate for a first-seen statement.
// Only ask for a plan if it would otherwise wait for memory.
func (c *Controller) AdmitPlanned(ctx context.Context, l Limits, estimate func(context.Context) (int64, bool)) (release func() (int64, bool), waited time.Duration, err error) {
	unlimited := func() (int64, bool) { return 0, false }
	if c != nil && l.Alone {
		return c.admitAlone(ctx, l)
	}
	if c == nil || !l.Limited() && !(l.Counted && c.replicaMax > 0) && !l.Unseen && !l.Sample {
		return unlimited, 0, nil
	}
	w := &waiter{slots: l.Slots, memory: c.reservation(l.Memory), estimated: l.Estimated, counted: l.Counted && c.replicaMax > 0, unseen: l.Unseen, apart: l.Apart,
		yields: l.yields, ready: make(chan struct{})}
	w.due = time.Now().Add(l.Expect)
	c.mu.Lock()
	if w.unseen && estimate != nil && c.full() {
		// Planning uses the session's connection and may wait on the catalog.
		// Recheck admission under the lock after it returns.
		c.mu.Unlock()
		memory, ok := estimate(ctx)
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if c.slight(memory, ok) {
			w.unseen = false
		} else if ok && memory >= 0 && memory <= c.budget/4/planShort {
			w.planned = memory * planShort
		}
		c.mu.Lock()
	}
	if w.slots.Max == 0 && w.memory == 0 && !w.counted && !w.unseen && !l.Sample {
		c.mu.Unlock()
		return unlimited, 0, nil
	}
	// After those due at the same time, so that statements with no history
	// keep their order.
	at := sort.Search(len(c.queue), func(i int) bool { return c.queue[i].due.After(w.due) })
	c.queue = slices.Insert(c.queue, at, w)
	c.admit()
	admitted := w.admitted
	c.mu.Unlock()

	if !admitted {
		start := time.Now()
		c.waiting.Inc()
		c.wait(ctx, w)
		c.waiting.Dec()
		waited = time.Since(start)
		c.waited.Add(waited.Seconds())

		c.mu.Lock()
		if !w.admitted {
			// Leaving the queue may let later statements start.
			c.remove(w)
			c.admit()
			c.mu.Unlock()
			return nil, waited, ctx.Err()
		}
		c.mu.Unlock()
	}
	if l.Elsewhere != nil {
		*l.Elsewhere = func() { c.elsewhere(w) }
	}
	var once sync.Once
	return func() (int64, bool) {
		once.Do(func() { c.release(w) })
		return w.peak, w.sampled
	}, waited, nil
}

// elsewhere has w, running, hold nothing of this replica from now on: it runs on
// workers, and what history said it would hold here and its place among the
// statements at once keep nobody from starting here. Its role's or user's limits
// stay, its slots and the memory they set, as they go by what its statements do
// wherever they run.
func (c *Controller) elsewhere(w *waiter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w.released {
		return
	}
	if w.estimated {
		c.reserved -= w.memory
		w.memory = 0
	}
	if w.counted {
		c.replicaRunning--
		w.counted = false
	}
	delete(c.active, w)
	c.turn(w)
	c.notLate(w)
	c.admit()
}

// turn has w, running, no longer count as one nothing is known of that runs; if it
// did, and did not start late, the line of such has moved (see unseenPatience). The
// caller holds c.mu, before notLate.
func (c *Controller) turn(w *waiter) {
	if _, ok := c.unseen[w]; ok {
		delete(c.unseen, w)
		if !w.late {
			c.lastTurn = time.Now()
		}
	}
}

// notLate has w, running, no longer count as the late statement that runs. The
// caller holds c.mu.
func (c *Controller) notLate(w *waiter) {
	if w.late && w.admitted {
		c.lateRunning--
		w.late = false
	}
}

// wait waits until w may start, or ctx ends. One nothing is known of stops waiting
// for the memory once it has waited patience while no other such started or ended,
// one of them at a time (see admit).
func (c *Controller) wait(ctx context.Context, w *waiter) {
	var late <-chan time.Time
	if w.unseen {
		timer := time.NewTimer(c.patience)
		defer timer.Stop()
		late = timer.C
	}
	for {
		select {
		case <-w.ready:
			return
		case <-ctx.Done():
			return
		case <-late:
			c.mu.Lock()
			w.overdue, late = true, nil
			c.admit()
			if !w.admitted {
				// Again once the line may have stood still for patience, and the
				// last late one had the time to grow.
				late = time.After(max(c.patience-time.Since(c.lastTurn), unseenGrows-time.Since(c.lastLate), time.Second))
			}
			c.mu.Unlock()
		}
	}
}

// reservation is what a statement reserving memory bytes takes from the
// budget: all of it at most, so that a reservation larger than the
// replica's memory makes the statement wait until no other reservation
// is held, rather than forever.
func (c *Controller) reservation(memory int64) int64 {
	if c.budget <= 0 {
		return 0
	}
	return min(memory, c.budget)
}

// admit starts every waiting statement that may start, in the line's order.
// The caller holds c.mu.
func (c *Controller) admit() {
	if c.lateRunning == 0 && time.Since(c.lastLate) >= unseenGrows && time.Since(c.lastTurn) >= c.patience &&
		!slices.ContainsFunc(c.queue, func(w *waiter) bool { return w.late }) {
		// The first overdue in line goes, whatever is held (see unseenPatience).
		if i := slices.IndexFunc(c.queue, func(w *waiter) bool { return w.overdue }); i >= 0 {
			c.queue[i].late, c.lastLate = true, time.Now()
		}
	}
	blocked := map[string]bool{}
	memoryBlocked, replicaBlocked, unseenBlocked := false, false, false
	kept := c.queue[:0]
	for _, w := range c.queue {
		slotsFree := w.slots.Max == 0 || !blocked[w.slots.Key] && c.running[w.slots.Key] < w.slots.Max
		memoryFree := w.memory == 0 || w.memory > 0 && !memoryBlocked && w.memory <= c.budget-c.reserved && c.heldLeaves(w.memory)
		if w.memory == 0 && w.unseen && !w.late && c.full() {
			// Leave three quarters for an unseen statement that can still grow.
			// Only one planned companion may use the remaining quarter, and it
			// cannot pass a reservation or an earlier unseen waiting for memory.
			memoryFree = !memoryBlocked && !unseenBlocked && c.lateRunning == 0 && len(c.unseen) == 1 &&
				w.planned > 0 && w.planned <= c.budget/4-max(c.held, c.reserved)
		}
		replicaFree := !w.counted || !replicaBlocked && c.replicaRunning < c.replicaMax
		if slotsFree && memoryFree && replicaFree {
			if w.slots.Max > 0 {
				c.running[w.slots.Key]++
			}
			if w.counted {
				c.replicaRunning++
			}
			c.reserved += w.memory
			if w.apart {
				c.apartRunning++
			} else {
				// What SampleMemory reads is the first DuckDB's.
				c.active[w] = struct{}{}
			}
			if w.unseen {
				c.unseen[w] = struct{}{}
				if !w.late {
					c.lastTurn = time.Now()
				}
			}
			if w.late {
				c.lateRunning++
			}
			w.admitted = true
			close(w.ready)
			continue
		}
		// Later statements with the same slots wait behind this one
		// whatever it waits for; others reserving memory only if it waits
		// for memory, and other counted ones only if it waits for the
		// replica's limit, not when it waits for its slots alone. None waits
		// behind one that yields (see Limits.Alone).
		if w.yields {
			kept = append(kept, w)
			continue
		}
		if w.slots.Max > 0 {
			blocked[w.slots.Key] = true
		}
		if !memoryFree && w.memory > 0 {
			memoryBlocked = true
		}
		if !memoryFree && w.unseen {
			unseenBlocked = true
		}
		if !replicaFree {
			replicaBlocked = true
		}
		kept = append(kept, w)
	}
	clear(c.queue[len(kept):])
	c.queue = kept
}

// fullShare is the share of the budget DuckDB must hold for the memory to
// count as nearly full.
const fullShare = 0.75

// unseenPatience is how long statements nothing is known of wait for the memory while
// none such starts or ends. What holds it may not end for hours: from no history, a
// report at a hundred times the data ran on one machine, on an estimate of 16 hours,
// its memory full, and a statement of a shape not seen yet that would have run on
// workers waited behind it, planning nothing, for as long as it ran. Past this they
// start whatever is held, one at a time: the next once the one before has ended, or
// gone to workers, as the line has not moved for them. While such statements start
// and end in their turn, as a dashboard's do the first time, the line moves, and none
// needs the late slot: a dashboard's 324 statements at ten times its data, with no
// history, waited up to ten minutes each. Each waiting at most a minute, 45 started
// beside another and the dashboard took 1,916 s; with the line moving, 1,787 s.
const unseenPatience = time.Minute

// unseenGrows is how long after one that waited its patience the next may start.
const unseenGrows = 30 * time.Second

// full reports whether an unplanned unseen statement must wait: another such
// runs, whose memory cannot show yet in what DuckDB holds and may grow to all of
// it, or DuckDB holds, or statements reserved, nearly all the budget. What they
// hold would make those running spill. One whose plan says it holds next to
// nothing is not taken for unknown (see Slight). Reservations cannot say so
// the first time a dashboard runs on a replica, when none of its statements has
// any: its heavy ones started together and spilled. Its 324 statements at ten
// times its data, from no history, took 3,145 s with up to three such at once
// while they were young, and 29,400 CPU-seconds where they take 14,000 once known;
// one at a time, 1,787 s and 14,100 CPU-seconds. The caller holds c.mu.
func (c *Controller) full() bool {
	if c.budget <= 0 {
		return false
	}
	// When nothing local runs, the last sample may be stale. Reservations
	// still count, including memory reserved by the second DuckDB.
	limit := fullShare * float64(c.budget)
	return len(c.unseen) > 0 || float64(c.reserved) >= limit || len(c.active) > 0 && float64(c.held) >= limit
}

// heldLeaves reports whether what DuckDB holds for the statements running leaves
// room for a reservation of memory, of which a statement that reserves more than
// three quarters of the budget needs only that much, so that it does not wait for
// the short statements that reserve nothing to stop altogether. Reservations are
// estimates, and those under a sixteenth of the budget count for nothing: 8
// statements of a dashboard at ten times its data reserved 15.6 GiB of 20.4, held all
// of it and spilled 10 GiB more. Its 324 queries took 1,945 s with this, not 2,086.
// While one nothing is known of runs, DuckDB counts as holding nearly all the
// budget (see full), so that only a reservation of a quarter of it or less starts
// beside it. The caller holds c.mu.
func (c *Controller) heldLeaves(memory int64) bool {
	if len(c.unseen) > 1 {
		// The second first-seen query already claimed part of the spare
		// quarter. A new reservation must leave that room until it ends.
		for running := range c.unseen {
			if running.planned > 0 && memory > c.budget/4-c.reserved-running.planned {
				return false
			}
		}
	}
	held := c.held
	if len(c.unseen) > 0 {
		held = max(held, int64(fullShare*float64(c.budget)))
	}
	return len(c.active) == 0 || min(memory, c.budget/4*3) <= c.budget-held
}

// Crowded reports whether a statement nothing is known of would wait to start now
// (see full): only then is what it holds worth estimating first (see Slight).
func (c *Controller) Crowded() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.full()
}

// Slight reports whether a statement nothing like has run of holds too little of
// the budget to count, as a reservation under a sixteenth of it does (see
// estimate), by what estimate says it holds, planShort times over; ok false says it
// cannot say. One that holds that little starts as a known one that holds as little
// does. Without a budget every statement is slight, and estimate is not called.
func (c *Controller) Slight(estimate func() (memory int64, ok bool)) bool {
	if c == nil || c.budget <= 0 {
		return true
	}
	return c.slight(estimate())
}

func (c *Controller) slight(memory int64, ok bool) bool {
	// Divide the budget before multiplying an estimate that might overflow.
	limit := c.budget / minReservationShare
	return ok && memory >= 0 && limit > 0 && memory <= (limit-1)/planShort
}

// planShort is how many times what a plan says a statement holds Slight takes it
// to hold. A dashboard's statements at ten times its data, joins and distinct counts
// that plans put at 0.1 to 1.1 GB, held 0.5 to 7.4 GB each, up to 45 times as
// much, and started together on 22 GB they spilled: the dashboard took 2,536 s.
// Taken sixteen times over, none of them counts as slight there, and it took 1,787 s,
// while a dashboard's tiles over a billion rows, which plans put at nothing, do.
const planShort = 16

// HeldBehindSecond reports whether statements wait in line while all that run
// run in the second DuckDB: what they wait for is that one's memory, so the
// first's caches keep nothing for anyone.
func (c *Controller) HeldBehindSecond() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.apartRunning > 0 && len(c.active) == 0 && len(c.queue) > 0
}

func (c *Controller) remove(w *waiter) {
	for i, other := range c.queue {
		if other == w {
			c.queue = append(c.queue[:i], c.queue[i+1:]...)
			return
		}
	}
}

func (c *Controller) release(w *waiter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w.released = true
	c.turn(w)
	c.notLate(w)
	if w.slots.Max > 0 {
		if c.running[w.slots.Key]--; c.running[w.slots.Key] <= 0 {
			delete(c.running, w.slots.Key)
		}
	}
	if w.counted {
		c.replicaRunning--
	}
	c.reserved -= w.memory
	if w.apart {
		c.apartRunning--
	}
	delete(c.active, w)
	c.admit()
}

// Running reports how many statements counting against key run now.
func (c *Controller) Running(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running[key]
}
