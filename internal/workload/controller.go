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
// when it came and ran alone (see Limits.Expect, costs.go). First-seen
// statements take their turn behind known short queries. A statement held
// back for memory leaves its slots available, and small, quick reservations
// can use spare memory until the oldest reservation needs it (see backfill).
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
	// unplanned counts first-seen statements without a bounded estimate.
	// Those with a plan charge their estimate to reserved instead.
	unplanned int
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
	// uncovered is the part of that sample above the statements' individual
	// reservations. A new reservation cannot cover an earlier statement's use.
	uncovered int64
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
	// overdue says it is unseen and has waited for as long as it does (see
	// unseenPatience), and late that it is the one of them that may start.
	overdue, late bool
	// apart says it runs in the second DuckDB (see Limits.Apart), and yields
	// that it holds nobody back as it waits (see Limits.Alone).
	apart, yields bool
	// due is its place in line: when it came, plus how long it takes alone.
	arrived, due time.Time
	// released says it has ended, and estimated that history set its memory, not
	// its role or user.
	released, estimated bool
	ready               chan struct{}
	// admitted is set, under the controller's lock, once the statement
	// holds its slot and reservation.
	admitted bool
	// share is its part of the last memory sample, peak the most it
	// was seen holding, and sampled whether a sample fell within its run.
	share   float64
	peak    int64
	sampled bool
}

// NewController enforces limits against budget bytes of query memory.
func NewController(budget int64) *Controller {
	return &Controller{
		budget:  budget,
		running: make(map[string]int),
		active:  make(map[*waiter]struct{}),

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
	w := &waiter{slots: l.Slots, memory: c.reservation(l.Memory), estimated: l.Estimated, counted: l.Counted && c.replicaMax > 0,
		unseen: l.Unseen && l.Memory == 0, apart: l.Apart, yields: l.yields, ready: make(chan struct{}), arrived: time.Now()}
	if w.unseen && l.Expect == 0 {
		// Unknown work keeps arrival order within its group, without
		// claiming to finish before even the shortest known statement.
		l.Expect = quickQuery
	}
	c.mu.Lock()
	if w.unseen && estimate != nil && c.full() {
		// Planning uses the session's connection and may wait on the catalog.
		// Recheck admission under the lock after it returns.
		c.mu.Unlock()
		memory, ok := estimate(ctx)
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		reservation, slight := c.PlanReservation(memory, ok)
		w.memory, w.estimated, w.unseen = reservation, true, !slight
		c.mu.Lock()
	}
	if w.slots.Max == 0 && w.memory == 0 && !w.counted && !w.unseen && !l.Sample {
		c.mu.Unlock()
		return unlimited, 0, nil
	}
	// Once a reservation starts draining, new arrivals cannot jump ahead
	// of it by having a shorter expected run.
	if w.memory > 0 {
		l.Expect = min(l.Expect, drainAfter)
	}
	w.due = w.arrived.Add(l.Expect)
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
	c.leave(w)
	if w.estimated {
		c.reserved -= w.memory
		w.memory = 0
	}
	if w.counted {
		c.replicaRunning--
		w.counted = false
	}
	c.admit()
}

// leave drops the local share before releasing any reservation. A statement
// that moves to workers can call this again when it ends. The caller holds c.mu.
func (c *Controller) leave(w *waiter) {
	if _, ok := c.active[w]; ok {
		delete(c.active, w)
		c.uncovered -= max(0, w.sampleBytes(c.held)-w.memory)
	}
	if w.unseen {
		w.unseen = false
		if w.memory == 0 {
			c.unplanned--
		}
		if !w.late {
			c.lastTurn = time.Now()
		}
	}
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

const (
	quickQuery = 5 * time.Second
	drainAfter = time.Minute
)

// backfill lets a known short query use a small part of the budget behind
// a larger reservation. Stop in time to let the memory empty even if short
// queries keep arriving. The actual room is checked separately in fits.
func (c *Controller) backfill(w, head *waiter, now time.Time) bool {
	expect := w.due.Sub(w.arrived)
	return expect > 0 && expect < quickQuery &&
		w.memory < head.memory && w.memory <= c.budget/8 &&
		now.Sub(head.arrived) < drainAfter-expect
}

// fits checks both the promises made to other statements and what DuckDB
// actually holds. A late statement disregards both (see unseenPatience): what
// holds the memory may not end for hours. Its reservation still counts, so
// that others wait for it.
func (c *Controller) fits(w *waiter) bool {
	if w.late {
		return true
	}
	if w.memory > 0 && w.memory > c.budget-c.reserved {
		return false
	}
	if w.unseen && c.full() {
		// Unplanned work may still grow into three quarters of the
		// budget. Plans can share the rest, each charged at planShort
		// times its working set, even before the first sample arrives.
		return c.unplanned == 1 && c.lateRunning == 0 && w.memory > 0 &&
			w.memory <= c.room(c.budget/4)
	}
	return w.memory == 0 || c.heldLeaves(w.memory)
}

// slotless reports whether w waits for one of its role's or the replica's
// slots, whatever memory is free. The caller holds c.mu.
func (c *Controller) slotless(w *waiter) bool {
	return w.slots.Max > 0 && c.running[w.slots.Key] >= w.slots.Max ||
		w.counted && c.replicaRunning >= c.replicaMax
}

// admit starts every waiting statement that may start, in the line's order.
// The caller holds c.mu.
func (c *Controller) admit() {
	if len(c.queue) == 0 {
		return
	}
	now := time.Now()
	if c.lateRunning == 0 && now.Sub(c.lastLate) >= unseenGrows && now.Sub(c.lastTurn) >= c.patience {
		// The first overdue in line goes, whatever is held (see unseenPatience),
		// but for those that wait for a slot and not for memory.
		if i := slices.IndexFunc(c.queue, func(w *waiter) bool { return w.overdue && !c.slotless(w) }); i >= 0 {
			c.queue[i].late = true
		}
	}
	slotBlocked := map[string]bool{}
	var memoryHead *waiter
	unseenBlocked := false
	kept := c.queue[:0]
	for _, w := range c.queue {
		// A full role cannot claim memory ahead of other roles. Conversely,
		// waiting for memory does not tie up a free slot in this role.
		if w.slots.Max > 0 && slotBlocked[w.slots.Key] || c.slotless(w) {
			if w.slots.Max > 0 && c.running[w.slots.Key] >= w.slots.Max && !w.yields {
				slotBlocked[w.slots.Key] = true
			}
			// One ahead took the slot: the late start is the next's to take.
			w.late = false
			kept = append(kept, w)
			continue
		}
		inTurn := memoryHead == nil || !w.unseen && (w.memory == 0 || c.backfill(w, memoryHead, now))
		if c.fits(w) && (w.late || inTurn && !(w.unseen && unseenBlocked)) {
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
				if w.memory == 0 {
					c.unplanned++
				}
				if !w.late {
					c.lastTurn = now
				}
			}
			if w.late {
				c.lateRunning++
				c.lastLate = now
			}
			w.admitted = true
			close(w.ready)
			continue
		}
		if !w.yields {
			if w.memory > 0 && memoryHead == nil {
				memoryHead = w
			}
			unseenBlocked = unseenBlocked || w.unseen
		}
		kept = append(kept, w)
	}
	clear(c.queue[len(kept):])
	c.queue = kept
}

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
	return c.budget > 0 && (c.unplanned > 0 || c.room(c.budget-c.budget/4) <= 0)
}

// room counts each reservation and the part of the sample it did not
// cover. Otherwise several arrivals between samples could each claim the
// same spare bytes. The caller holds c.mu.
func (c *Controller) room(limit int64) int64 {
	// When nothing local runs, the last sample may be stale. Reservations
	// still count, including memory reserved by the second DuckDB.
	free := limit - c.reserved
	if len(c.active) == 0 || free <= 0 {
		return free
	}
	return min(limit-c.held, free-c.uncovered)
}

// heldLeaves reports whether what DuckDB holds for the statements running leaves
// room for a reservation of memory, of which a statement that reserves more than
// three quarters of the budget needs only that much, so that it does not wait for
// the short statements that reserve nothing to stop altogether. Reservations are
// estimates, and those under a sixteenth of the budget count for nothing: 8
// statements of a dashboard at ten times its data reserved 15.6 GiB of 20.4, held all
// of it and spilled 10 GiB more. Its 324 queries took 1,945 s with this, not 2,086.
// While one nothing is known of runs, DuckDB counts as holding nearly all the
// budget (see full), leaving a quarter for all reservations beside it.
// The caller holds c.mu.
func (c *Controller) heldLeaves(memory int64) bool {
	if c.unplanned > 0 && memory > c.budget/4-c.reserved {
		return false
	}
	return min(memory, c.budget/4*3) <= c.room(c.budget)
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
	_, slight := c.PlanReservation(estimate())
	return slight
}

// PlanReservation reports what AdmitPlanned charges for an estimate and
// whether the statement is slight. A plan too large to fit in the spare
// quarter is treated like an unknown plan: no fixed charge, and no other
// unplanned statement beside it.
func (c *Controller) PlanReservation(memory int64, ok bool) (bytes int64, slight bool) {
	if c == nil || c.budget <= 0 {
		return 0, true
	}
	// Divide the budget before multiplying an estimate that might overflow.
	if !ok || memory < 0 || memory > c.budget/4/planShort {
		return 0, false
	}
	bytes = memory * planShort
	if bytes < c.budget/minReservationShare {
		return 0, true
	}
	return bytes, false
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
	c.leave(w)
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
	c.admit()
}

// Running reports how many statements counting against key run now.
func (c *Controller) Running(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running[key]
}
