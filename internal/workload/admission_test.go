package workload

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"
)

func TestUnseenPlannedCompanion(t *testing.T) {
	const gib = int64(1 << 30)
	const estimate = 500 << 20
	c := NewController(39 * gib)
	c.LimitReplica(3)
	unseen := Limits{Counted: true, Unseen: true}
	ctx := context.Background()
	first, _, err := c.AdmitPlanned(ctx, unseen, func(context.Context) (int64, bool) {
		t.Fatal("planned on an idle replica")
		return 0, false
	})
	if err != nil {
		t.Fatal(err)
	}
	defer first()
	try := func(l Limits, memory int64, ok, wantStart bool) func() (int64, bool) {
		t.Helper()
		short, cancel := context.WithTimeout(ctx, 15*time.Millisecond)
		defer cancel()
		done, _, err := c.AdmitPlanned(short, l, func(context.Context) (int64, bool) { return memory, ok })
		if wantStart && err != nil || !wantStart && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("plan %d bytes (known %v), want start %v: %v", memory, ok, wantStart, err)
		}
		return done
	}
	try(unseen, 0, false, false)
	try(unseen, math.MaxInt64, true, false)
	try(unseen, c.Budget()/4/planShort+1, true, false)
	companion := try(unseen, estimate, true, true)
	try(unseen, estimate, true, false)
	// Reservations arriving after the companion cannot spend its headroom again.
	spare := c.Budget()/4 - estimate*planShort
	try(Limits{Memory: spare + 1}, 0, false, false)
	small := try(Limits{Memory: spare}, 0, false, true)
	try(Limits{Memory: 1}, 0, false, false)
	small()
	// A slight plan still obeys the replica's slots.
	slight := try(unseen, 0, true, true)
	try(unseen, 0, true, false)
	slight()
	companion()

	// The estimate taken sixteen times over must fit in the spare quarter,
	// whether sampled or reserved memory has used it.
	c.sample(spare + 1)
	try(unseen, estimate, true, false)
	c.sample(spare)
	try(unseen, estimate, true, true)()
	c.sample(0)
	reserved, _, err := c.Admit(ctx, Limits{Memory: spare + 1, Slots: Slots{Key: "reader", Max: 1}})
	if err != nil {
		t.Fatal(err)
	}
	try(unseen, estimate, true, false)
	role := unseen
	role.Slots = Slots{Key: "reader", Max: 1}
	try(role, 0, true, false)
	reserved()
	try(role, estimate, true, true)()
}

func TestUnseenWaitsForBackgroundReservation(t *testing.T) {
	c := NewController(16 << 30)
	release, _, err := c.Admit(t.Context(), Limits{Apart: true, Memory: 12 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	short, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	_, _, err = c.AdmitPlanned(short, Limits{Unseen: true}, func(context.Context) (int64, bool) { return 128 << 20, true })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("started with three quarters reserved in the second DuckDB: %v", err)
	}
}

func TestUnseenPressureChangesDuringPlanning(t *testing.T) {
	const gib = int64(1 << 30)
	c := NewController(16 * gib)
	unseen := Limits{Unseen: true}
	first, _, _ := c.Admit(context.Background(), unseen)
	defer first()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, _, err := c.AdmitPlanned(ctx, unseen, func(context.Context) (int64, bool) {
		// A memory sample can arrive while DuckDB prepares the plan.
		c.sample(12 * gib)
		return gib / 8, true
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("started with three quarters of memory held: %v", err)
	}
}

func TestUnseenCompanionKeepsQueueOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewController(16 << 30)
		ctx := t.Context()
		unseen := Limits{Unseen: true}
		first, _, _ := c.Admit(ctx, unseen)
		next := make(chan func() (int64, bool), 1)
		go func() {
			release, _, _ := c.Admit(ctx, unseen)
			next <- release
		}()
		synctest.Wait()
		estimate := func(context.Context) (int64, bool) { return 128 << 20, true }
		short, cancel := context.WithTimeout(ctx, time.Millisecond)
		defer cancel()
		if _, _, err := c.AdmitPlanned(short, unseen, estimate); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("planned companion passed an earlier waiting unseen statement: %v", err)
		}
		first()
		second := <-next
		defer second()
		var elsewhere func()
		unseen.Elsewhere = &elsewhere
		companion, waited, err := c.AdmitPlanned(ctx, unseen, estimate)
		if err != nil || waited != 0 {
			t.Fatalf("after the earlier waiter started: waited %s: %v", waited, err)
		}
		defer companion()
		elsewhere()
		release, waited, err := c.AdmitPlanned(ctx, unseen, estimate)
		if err != nil || waited != 0 {
			t.Fatalf("after the companion moved to workers: waited %s: %v", waited, err)
		}
		release()
	})
}

func TestUnseenPlannedBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const gib = 1 << 30
		c := NewController(16 * gib)
		c.LimitReplica(6)
		unseen := Limits{Counted: true, Unseen: true}
		heavy, _, err := c.Admit(t.Context(), unseen)
		if err != nil {
			t.Fatal(err)
		}
		defer heavy()

		// Four first-seen tiles fit side by side in the spare quarter.
		plan := func(context.Context) (int64, bool) { return 64 << 20, true }
		started := 0
		for range 5 {
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			done, _, err := c.AdmitPlanned(ctx, unseen, plan)
			cancel()
			if err == nil {
				started++
				defer done()
			} else if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		}
		if m := c.Memory(); started != 4 || m.Reserved != 4*gib {
			t.Errorf("%d tiles started, %d bytes reserved, want 4 tiles and 4 GiB", started, m.Reserved)
		}
	})
}

func TestUnseenBehindKnownFastQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewController(16 << 30)
		c.LimitReplica(1)
		first, _, _ := c.Admit(t.Context(), Limits{Counted: true})
		started := make(chan string, 2)
		run := func(name string, l Limits) {
			release, _, err := c.Admit(t.Context(), l)
			if err != nil {
				t.Error(err)
				return
			}
			started <- name
			release()
		}
		go run("unseen", Limits{Counted: true, Unseen: true})
		synctest.Wait()
		go run("dashboard", Limits{Counted: true, Expect: 100 * time.Millisecond})
		synctest.Wait()
		first()
		if got := <-started; got != "dashboard" {
			t.Errorf("%s started first", got)
		}
	})
}

func TestUnseenPlansCannotReuseSampledRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const gib = 1 << 30
		c := NewController(16 * gib)
		unseen := Limits{Unseen: true}
		first, _, _ := c.Admit(t.Context(), unseen)
		defer first()
		c.sample(3 * gib)
		plan := func(context.Context) (int64, bool) { return 64 << 20, true }
		second, _, err := c.AdmitPlanned(t.Context(), unseen, plan)
		if err != nil {
			t.Fatal(err)
		}
		defer second()
		// The first was already holding three of the four spare GiB
		// before the second reserved the remaining one.
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, _, err := c.AdmitPlanned(ctx, unseen, plan); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("spent the last GiB twice: %v", err)
		}
	})
}

func TestAdmissionBackfillDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const gib = 1 << 30
		c := NewController(16 * gib)
		c.LimitReplica(2)
		first, _, _ := c.Admit(t.Context(), Limits{Memory: 12 * gib, Counted: true})
		role := Slots{Key: "reader", Max: 1}
		large := make(chan func() (int64, bool), 1)
		go func() {
			done, _, err := c.Admit(t.Context(), Limits{Memory: 16 * gib, Slots: role, Counted: true})
			if err != nil {
				t.Error(err)
				return
			}
			large <- done
		}()
		synctest.Wait()
		try := func(memory int64, expect time.Duration, want bool) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			defer cancel()
			r, _, err := c.Admit(ctx, Limits{Counted: true, Slots: role, Memory: memory, Expect: expect})
			if err == nil {
				r()
			}
			if want && err != nil || !want && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("reservation %d, duration %s, want start %v: %v", memory, expect, want, err)
			}
		}
		try(0, 0, true)
		try(gib, 100*time.Millisecond, true)
		try(gib, time.Minute, false)
		try(4*gib, time.Millisecond, false)
		// New reservations stop passing once the large statement has waited.
		time.Sleep(time.Minute)
		try(gib, time.Millisecond, false)
		first()
		synctest.Wait()
		select {
		case done := <-large:
			done()
		default:
			t.Fatal("large reservation did not start when the memory emptied")
		}
	})
}

// TestLateSlotNotHeldByOneThatCannotStart: what holds the memory may run for
// hours. A first-seen statement with a plan that does not fit beside it must
// start once its patience is up, as one without a plan does, and must not keep
// the late slot from the others.
func TestLateSlotNotHeldByOneThatCannotStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewController(16 << 30)
		long, _, err := c.Admit(t.Context(), Limits{Memory: 16 << 30})
		if err != nil {
			t.Fatal(err)
		}
		defer long()
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		type start struct {
			name   string
			waited time.Duration
			err    error
		}
		started := make(chan start, 2)
		run := func(name string, plan func(context.Context) (int64, bool)) {
			release, waited, err := c.AdmitPlanned(ctx, Limits{Unseen: true}, plan)
			if err == nil {
				release()
			}
			started <- start{name, waited, err}
		}
		go run("planned", func(context.Context) (int64, bool) { return 128 << 20, true })
		synctest.Wait()
		go run("unplanned", nil)
		for range 2 {
			if s := <-started; s.err != nil || s.waited > 5*unseenPatience {
				t.Errorf("%s waited %s behind a long statement: %v", s.name, s.waited, s.err)
			}
		}
	})
}

// TestLateSlotPassesOneWithoutASlot: an overdue statement that waits for its
// role's slot, not for memory, leaves the late start to the next in line.
func TestLateSlotPassesOneWithoutASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewController(16 << 30)
		busy := Slots{Key: "busy", Max: 1}
		long, _, err := c.Admit(t.Context(), Limits{Memory: 16 << 30, Slots: busy})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		blocked := make(chan error, 1)
		go func() {
			release, _, err := c.AdmitPlanned(ctx, Limits{Unseen: true, Slots: busy}, nil)
			if err == nil {
				release()
			}
			blocked <- err
		}()
		synctest.Wait()
		release, waited, err := c.AdmitPlanned(ctx, Limits{Unseen: true}, nil)
		if err != nil || waited > 5*unseenPatience {
			t.Fatalf("waited %s behind one without a slot: %v", waited, err)
		}
		release()
		long()
		if err := <-blocked; err != nil {
			t.Errorf("the one without a slot, once it was free: %v", err)
		}
	})
}
