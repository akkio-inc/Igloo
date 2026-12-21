package workload

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/akkio-inc/igloo/internal/auth"
)

func TestNormalize(t *testing.T) {
	ok := map[[2]string]string{
		{StatementTimeout, "300000"}:       "5min",
		{StatementTimeout, "'90s'"}:        "90s",
		{StatementTimeout, "0"}:            "0",
		{MaxConcurrentStatements, " 4 "}:   "4",
		{MemoryLimit, "8GB"}:               "8GB",
		{QueryTag, "client:acme;q:4"}:      "client:acme;q:4",
		{QueryTag, ""}:                     "",
		{MemoryLimit, "512 MiB"}:           "512 MiB",
		{StatementTimeout, "2h"}:           "2h",
		{MaxConcurrentStatements, "10000"}: "10000",
	}
	for in, want := range ok {
		if got, err := Normalize(in[0], in[1]); err != nil || got != want {
			t.Errorf("Normalize(%q, %q) = %q, %v; want %q", in[0], in[1], got, err, want)
		}
	}
	for _, in := range [][2]string{
		{StatementTimeout, "soon"}, {MaxConcurrentStatements, "0"}, {MaxConcurrentStatements, "1.5"},
		{MaxConcurrentStatements, "10001"}, {MemoryLimit, "0"}, {MemoryLimit, "lots"},
		{QueryTag, strings.Repeat("x", MaxQueryTag+1)}, {"work_mem", "4MB"},
	} {
		if _, err := Normalize(in[0], in[1]); err == nil {
			t.Errorf("Normalize(%q, %q) should fail", in[0], in[1])
		}
	}
}

func TestResolve(t *testing.T) {
	set := func(targetType, target, name, value string) auth.Setting {
		return auth.Setting{TargetType: targetType, Target: target, Name: name, Value: value}
	}
	settings := []auth.Setting{
		set(auth.TargetBuiltin, "reader", MaxConcurrentStatements, "8"),
		set(auth.TargetBuiltin, "reader", StatementTimeout, "1h"),
		set(auth.TargetBuiltin, "reader", QueryTag, "team:readers"),
		set(auth.GranteeRole, "analysts", StatementTimeout, "10min"),
		set(auth.GranteeRole, "analysts", MaxConcurrentStatements, "2"),
		set(auth.GranteeRole, "analysts", MemoryLimit, "8GB"),
		set(auth.GranteeRole, "acme", StatementTimeout, "30min"),
		set(auth.GranteeRole, "acme", MaxConcurrentStatements, "4"),
		set(auth.GranteeRole, "acme", MemoryLimit, "4GB"),
		set(auth.GranteeRole, "acme", QueryTag, "client:acme"),
		set(auth.GranteeRole, "zeta", QueryTag, "client:zeta"),
		set(auth.GranteeUser, "ana", QueryTag, "client:acme;user:ana"),
		set(auth.GranteeUser, "bo", StatementTimeout, "0"),
	}
	ana := auth.User{Name: "ana", Role: auth.RoleReader}
	// The user's own tag; the most generous of their roles' limits.
	got := Resolve(ana, []string{"acme", "analysts", "zeta"}, settings)
	want := Limits{QueryTag: "client:acme;user:ana", StatementTimeout: 30 * time.Minute,
		Slots: Slots{Key: "role acme", Max: 4}, Memory: 4_000_000_000}
	if got != want {
		t.Errorf("ana: got %+v\nwant %+v", got, want)
	}
	// Roles before the built-in role; the first role's tag by name.
	got = Resolve(auth.User{Name: "cy", Role: auth.RoleReader}, []string{"zeta", "analysts"}, settings)
	want = Limits{QueryTag: "client:zeta", StatementTimeout: 10 * time.Minute, Slots: Slots{Key: "role analysts", Max: 2}, Memory: 8_000_000_000}
	if got != want {
		t.Errorf("cy: got %+v\nwant %+v", got, want)
	}
	// Only the built-in role; a user's 0 lifts the timeout.
	got = Resolve(auth.User{Name: "bo", Role: auth.RoleReader}, nil, settings)
	want = Limits{QueryTag: "team:readers", Slots: Slots{Key: "built-in role reader", Max: 8}}
	if got != want {
		t.Errorf("bo: got %+v\nwant %+v", got, want)
	}
	if got := Resolve(auth.User{Name: "wu", Role: auth.RoleWriter}, nil, settings); got.Limited() || got != (Limits{}) {
		t.Errorf("a writer with no settings: %+v", got)
	}

	// AI caps: the most generous of the roles', 0 (none) above all.
	ai := []auth.Setting{
		set(auth.GranteeRole, "analysts", AIMaxCalls, "500"),
		set(auth.GranteeRole, "acme", AIMaxCalls, "2000"),
		set(auth.GranteeRole, "acme", AIMaxCostUSD, "2.5"),
		set(auth.GranteeRole, "zeta", AIMaxCostUSD, "0"),
		set(auth.TargetBuiltin, "reader", AIMaxCalls, "10"),
	}
	got = Resolve(ana, []string{"acme", "analysts"}, ai)
	if got.AIMaxCalls != 2000 || got.AIMaxCostUSD != 2.5 || got.AISet != [2]bool{true, true} || got.AISource[0] != "role acme" {
		t.Errorf("ana's AI caps: %+v", got)
	}
	got = Resolve(ana, []string{"acme", "zeta"}, ai)
	if got.AIMaxCostUSD != 0 || !got.AISet[1] || got.AISource[1] != "role zeta" {
		t.Errorf("a role without a cost cap: %+v", got)
	}
	if got = Resolve(ana, nil, ai); got.AIMaxCalls != 10 || got.AISet[1] {
		t.Errorf("the built-in role's: %+v", got)
	}
	for _, c := range []struct{ name, value, want string }{
		{AIMaxCalls, "100", "100"}, {AIMaxCostUSD, "0.25", "0.25"}, {AIMaxCostUSD, "0", "0"},
	} {
		if got, err := Normalize(c.name, c.value); err != nil || got != c.want {
			t.Errorf("%s = %s: %q %v", c.name, c.value, got, err)
		}
	}
	for _, c := range [][2]string{{AIMaxCalls, "-1"}, {AIMaxCalls, "1.5"}, {AIMaxCostUSD, "-2"}, {AIMaxCostUSD, "lots"}} {
		if _, err := Normalize(c[0], c[1]); err == nil {
			t.Errorf("%s = %s accepted", c[0], c[1])
		}
	}
}

func TestControllerLimitsSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewController(0)
		l := Limits{Slots: Slots{Key: "role analysts", Max: 2}}
		ctx := context.Background()
		r1, _, err := c.Admit(ctx, l)
		if err != nil {
			t.Fatal(err)
		}
		r2, _, _ := c.Admit(ctx, l)

		// A third waits until one of the two ends.
		started := make(chan time.Duration)
		go func() {
			r3, waited, err := c.Admit(ctx, l)
			if err != nil {
				t.Error(err)
			}
			started <- waited
			r3()
		}()
		select {
		case <-started:
			t.Fatal("a third statement started while two ran")
		case <-time.After(50 * time.Millisecond):
		}
		// Other limits are not held up.
		if r, _, err := c.Admit(ctx, Limits{Slots: Slots{Key: "role acme", Max: 1}}); err != nil {
			t.Fatal(err)
		} else {
			r()
		}
		r1()
		r1() // releasing twice frees one slot
		if waited := <-started; waited < 50*time.Millisecond {
			t.Errorf("waited %v", waited)
		}
		r2()
		synctest.Wait() // the third ends too
		if n := c.Running("role analysts"); n != 0 {
			t.Errorf("%d still running", n)
		}
	})
}

func TestControllerGivesUpWithTheContext(t *testing.T) {
	c := NewController(0)
	l := Limits{Slots: Slots{Key: "user ana", Max: 1}}
	r, _, _ := c.Admit(context.Background(), l)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, _, err := c.Admit(ctx, l); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	r()
	// The statement that gave up holds nothing.
	r, _, err := c.Admit(context.Background(), l)
	if err != nil {
		t.Fatal(err)
	}
	r()
}

func TestControllerMemoryInArrivalOrder(t *testing.T) {
	c := NewController(10)
	ctx := context.Background()
	small := Limits{Memory: 3}
	big := Limits{Memory: 8}
	r1, _, _ := c.Admit(ctx, small) // 3 of 10
	r2, _, _ := c.Admit(ctx, small) // 6 of 10

	var mu sync.Mutex
	var order []string
	var wg sync.WaitGroup
	start := func(name string, l Limits) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _, err := c.Admit(ctx, l)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			r()
		}()
		time.Sleep(20 * time.Millisecond)
	}
	start("big", big)     // needs 8: waits for both
	start("small", small) // would fit (9 of 10), but may not overtake big
	mu.Lock()
	if len(order) != 0 {
		t.Errorf("started too early: %v", order)
	}
	mu.Unlock()
	r1()
	r2()
	wg.Wait()
	if strings.Join(order, ",") != "big,small" {
		t.Errorf("order %v", order)
	}

	// A statement waiting only for its role's slots does not hold back
	// another role's reservation.
	analysts := Limits{Slots: Slots{Key: "role analysts", Max: 1}, Memory: 3}
	r1, _, _ = c.Admit(ctx, analysts)
	queued := make(chan struct{})
	go func() {
		r, _, err := c.Admit(ctx, analysts)
		if err != nil {
			t.Error(err)
		}
		close(queued)
		r()
	}()
	time.Sleep(20 * time.Millisecond)
	ctx1, cancel1 := context.WithTimeout(ctx, time.Second)
	defer cancel1()
	r2, waited, err := c.Admit(ctx1, Limits{Slots: Slots{Key: "role acme", Max: 1}, Memory: 3})
	if err != nil || waited != 0 {
		t.Fatalf("another role waited %v: %v", waited, err)
	}
	r2()
	r1()
	<-queued

	// A reservation larger than the replica's memory runs alone, rather
	// than never.
	r, _, err := c.Admit(ctx, Limits{Memory: 64})
	if err != nil {
		t.Fatal(err)
	}
	ctx2, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, _, err := c.Admit(ctx2, small); err == nil {
		t.Error("a reservation started next to one that takes all the memory")
	}
	r()
}

// TestControllerAlone checks that a statement to run alone waits until nothing
// is reserved, holding nobody back: a reservation that fits starts while it
// waits. A second one is refused while the first waits, and runs once the
// first has run.
func TestControllerAlone(t *testing.T) {
	c := NewController(10)
	ctx := context.Background()
	held, _, _ := c.Admit(ctx, Limits{Memory: 6})
	alone := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Alone: true})
		if err != nil {
			t.Error(err)
		}
		alone <- r
	}()
	for {
		c.mu.Lock()
		waiting := len(c.queue)
		c.mu.Unlock()
		if waiting == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, _, err := c.Admit(ctx, Limits{Alone: true}); !errors.Is(err, ErrAloneTaken) {
		t.Errorf("a second statement to run alone: %v", err)
	}
	// A reservation that fits starts beside the one waiting.
	ctx1, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	fits, waited, err := c.Admit(ctx1, Limits{Memory: 3})
	if err != nil || waited > 0 {
		t.Fatalf("a reservation that fits waited %v behind one waiting to run alone: %v", waited, err)
	}
	select {
	case <-alone:
		t.Fatal("ran alone beside reservations")
	case <-time.After(20 * time.Millisecond):
	}
	fits()
	held()
	r := <-alone
	ctx2, cancel2 := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel2()
	if _, _, err := c.Admit(ctx2, Limits{Memory: 3}); err == nil {
		t.Error("a reservation started beside a statement running alone")
	}
	r()
	r, _, err = c.Admit(ctx, Limits{Alone: true})
	if err != nil {
		t.Fatalf("after the first ran alone: %v", err)
	}
	r()
}

func TestControllerWithoutLimits(t *testing.T) {
	var c *Controller
	r, waited, err := c.Admit(context.Background(), Limits{Slots: Slots{Key: "x", Max: 1}})
	if err != nil || waited != 0 {
		t.Fatal(err)
	}
	r()
	// Without a known memory budget, reservations are not enforced.
	c = NewController(0)
	for range 3 {
		if _, _, err := c.Admit(context.Background(), Limits{Memory: 1 << 40}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestReplicaLimit checks the replica's limit of counted statements: they
// wait in order behind it, statements that are not counted never do, and
// one that waits for its role's slots alone does not hold the others up.
func TestReplicaLimit(t *testing.T) {
	c := NewController(0)
	c.LimitReplica(1)
	ctx := context.Background()
	counted := Limits{Counted: true}
	first, _, err := c.Admit(ctx, counted)
	if err != nil {
		t.Fatal(err)
	}
	// Not counted: starts at once.
	other, _, err := c.Admit(ctx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	other()
	// Counted: waits, in order.
	var mu sync.Mutex
	var order []int
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, _, err := c.Admit(ctx, counted)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
			release()
		}()
		// Each joins the line before the next.
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			c.mu.Lock()
			n := len(c.queue)
			c.mu.Unlock()
			if n == i+1 {
				break
			}
		}
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, waited, err := c.Admit(short, counted); !errors.Is(err, context.DeadlineExceeded) || waited < 20*time.Millisecond {
		t.Errorf("a counted statement behind the limit: %v after %s", err, waited)
	}
	first()
	wg.Wait()
	if len(order) != 3 || order[0] != 0 || order[1] != 1 || order[2] != 2 {
		t.Errorf("admitted in order %v", order)
	}
	// Without a limit, counted statements start at once.
	free := NewController(0)
	release, waited, err := free.Admit(ctx, counted)
	if err != nil || waited != 0 {
		t.Errorf("without a limit: %v, waited %s", err, waited)
	}
	release()
}

// TestEstimateFromHistory checks reservations learned from what statements
// allocated: a fraction of the latest, by shape; none for a shape not seen,
// one that allocated little, or with estimates off; and that a heavy
// statement's estimate holds it back while a light one, reserving nothing,
// starts at once.
func TestEstimateFromHistory(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	c.Observe("heavy", 40*gb)
	if got := c.Estimate("heavy"); got != 0 {
		t.Errorf("before EstimateFromHistory: %d", got)
	}
	c.EstimateFromHistory(0.5)
	c.Observe("heavy", 40*gb)
	c.Observe("medium", 4*gb)
	c.Observe("light", gb)
	for shape, want := range map[string]int64{"heavy": 20 * gb, "medium": 2 * gb, "light": 0, "unseen": 0, "": 0} {
		if got := c.Estimate(shape); got != want {
			t.Errorf("Estimate(%q) = %d, want %d", shape, got, want)
		}
	}
	// The median of its latest runs: one lighter run changes nothing, most do.
	c.Observe("heavy", 8*gb)
	if got := c.Estimate("heavy"); got != 20*gb {
		t.Errorf("after a lighter run: %d", got)
	}
	c.Observe("heavy", 8*gb)
	if got := c.Estimate("heavy"); got != 4*gb {
		t.Errorf("after lighter runs: %d", got)
	}

	ctx := context.Background()
	for range footprintRuns {
		c.Observe("heavy", 40*gb)
	}
	running, _, _ := c.Admit(ctx, Limits{Memory: c.Estimate("medium")})
	admitted := make(chan struct{})
	go func() {
		r, _, err := c.Admit(ctx, Limits{Memory: c.Estimate("heavy")})
		if err != nil {
			t.Error(err)
		}
		close(admitted)
		r()
	}()
	time.Sleep(20 * time.Millisecond)
	select {
	case <-admitted:
		t.Error("the heavy statement started next to another's reservation")
	default:
	}
	light, _, err := c.Admit(ctx, Limits{Memory: c.Estimate("light")})
	if err != nil {
		t.Fatal(err)
	}
	light()
	running()
	<-admitted

	c.EstimateFromHistory(0)
	if got := c.Estimate("heavy"); got != 0 {
		t.Errorf("with estimates off: %d", got)
	}
}

// TestPeaks checks what statements are seen holding: the most of their share
// of what DuckDB held while each ran, by what they reserved; none for one no
// sample fell within; FootprintOf, two thirds of what it allocated or what it
// was seen holding if more; and runs that ended early, which only raise their
// shape's footprint.
func TestPeaks(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(22 * gb)
	c.LimitReplica(8)
	ctx := context.Background()
	heavy, _, _ := c.Admit(ctx, Limits{Counted: true, Memory: 16 * gb})
	light, _, _ := c.Admit(ctx, Limits{Counted: true})
	c.sample(12 * gb)
	// 22 GB over 16: a share of 16 and of 1.375 GB.
	held := 15 * gb
	c.sample(held)
	smallest := 22 * gb / minReservationShare
	want := int64(float64(held) * float64(smallest) / float64(16*gb+smallest))
	if peak, ok := light(); !ok || peak != want {
		t.Errorf("the light statement's peak %d (%v), want %d", peak, ok, want)
	}
	// Alone, a statement is charged with all of it.
	c.sample(20 * gb)
	if peak, ok := heavy(); !ok || peak != 20*gb {
		t.Errorf("the heavy statement's peak %d (%v), want 20 GB", peak, ok)
	}
	short, _, _ := c.Admit(ctx, Limits{Counted: true})
	if _, ok := short(); ok {
		t.Error("a statement no sample fell within has a peak")
	}
	// With nothing to hold them back, only those that ask to be are sampled.
	free := NewController(22 * gb)
	asked, _, _ := free.Admit(ctx, Limits{Counted: true, Sample: true})
	unasked, _, _ := free.Admit(ctx, Limits{Counted: true})
	free.sample(3 * gb)
	if peak, ok := asked(); !ok || peak != 3*gb {
		t.Errorf("a statement that asked to be sampled, with no limits: peak %d (%v), want 3 GB", peak, ok)
	}
	if _, ok := unasked(); ok {
		t.Error("a statement that nothing holds back and that did not ask to be was sampled")
	}

	for _, f := range []struct {
		allocated, peak int64
		sampled         bool
		want            int64
	}{{84 * gb, 12 * gb, true, 56 * gb}, {3 * gb, 12 * gb, true, 3 * gb}, {3 * gb, 0, false, 2 * gb}, {3 * gb, -2 * gb, true, 2 * gb},
		{12 * gb, 10 * gb, true, 10 * gb}} {
		if got := FootprintOf(f.allocated, f.peak, f.sampled); got != f.want {
			t.Errorf("FootprintOf(%d, %d, %v) = %d, want %d", f.allocated, f.peak, f.sampled, got, f.want)
		}
	}
	c.Observe("s", 8*gb)
	c.ObserveUnfinished("s", 5*gb)
	if got, _ := c.Footprint("s"); got != 8*gb {
		t.Errorf("a run that held less before its end lowered the footprint to %d", got)
	}
	// What a completed run held proves the shape fits; a run cut short
	// that held more proves nothing (see Completed).
	if got, ok := c.Completed("s"); !ok || got != 8*gb {
		t.Errorf("completed, then cut short holding less: %d (%v)", got, ok)
	}
	c.ObserveUnfinished("s", 10*gb)
	c.ObserveUnfinished("new", 3*gb)
	if got, _ := c.Footprint("s"); got != 10*gb {
		t.Errorf("a run that held more before its end left the footprint at %d", got)
	}
	if got, ok := c.Footprint("new"); !ok || got != 3*gb {
		t.Errorf("an unfinished run of a new shape: %d (%v)", got, ok)
	}
	for _, shape := range []string{"s", "new", "never"} {
		if got, ok := c.Completed(shape); ok {
			t.Errorf("%s, latest cut short or never run: completed at %d", shape, got)
		}
	}
	c.Observe("s", 0)
	if got, ok := c.Footprint("s"); !ok || got != 0 {
		t.Errorf("a run that held nothing: %d (%v)", got, ok)
	}
	if got, ok := c.Completed("s"); !ok || got != 0 {
		t.Errorf("a completed run that held nothing: %d (%v)", got, ok)
	}

	// SampleMemory reads until its context ends.
	sctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		c.SampleMemory(sctx, time.Millisecond, func(context.Context) (int64, error) { return 3 * gb, nil })
		close(done)
	}()
	running, _, _ := c.Admit(ctx, Limits{Counted: true})
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		c.mu.Lock()
		sampled := false
		for w := range c.active {
			sampled = w.sampled
		}
		c.mu.Unlock()
		if sampled {
			break
		}
	}
	if peak, ok := running(); !ok || peak != 3*gb {
		t.Errorf("sampled peak %d (%v), want 3 GB", peak, ok)
	}
	stop()
	<-done
}

// TestFlattenForms checks the form each statement shape's FLATTENs take:
// the estimate's for the first statement, asked for once; the other for
// the next; either while neither has ended; and from then on the one whose
// latest runs took the less CPU time at best.
func TestFlattenForms(t *testing.T) {
	f := NewController(0)
	asked := 0
	estimate := func() bool { asked++; return true }
	for i, want := range []bool{true, false, true} {
		if got := f.ChooseForm("a", estimate); got != want {
			t.Errorf("statement %d: lists %v, want %v", i, got, want)
		}
	}
	if asked != 1 {
		t.Errorf("asked DuckDB %d times", asked)
	}
	f.ObserveForm("a", false, 2*time.Second, 0, 0)
	if f.ChooseForm("a", estimate) {
		t.Error("with only the lateral form's run ended, not the lateral form")
	}
	f.ObserveForm("a", true, 5*time.Second, 0, 0)
	if f.ChooseForm("a", estimate) {
		t.Error("the slower form")
	}
	f.ObserveForm("a", true, time.Second, 0, 0)
	if !f.ChooseForm("a", estimate) {
		t.Error("not the form that became faster")
	}
	// A run beside others takes longer: it changes nothing until the faster
	// run is no longer among the latest.
	f.ObserveForm("a", true, 5*time.Second, 0, 0)
	if !f.ChooseForm("a", estimate) {
		t.Error("a slower run of the faster form moved the shape off it")
	}
	for range formRuns {
		f.ObserveForm("a", true, 5*time.Second, 0, 0)
	}
	if f.ChooseForm("a", estimate) {
		t.Error("the form that became slower")
	}
	f.ObserveForm("unseen", true, time.Second, 0, 0)
	if f.ChooseForm("b", func() bool { return false }) || !f.ChooseForm("b", estimate) {
		t.Error("another shape: not the estimate's, then the other form")
	}
}

// TestFormsFromTheHistory checks what a restart keeps of a shape's forms: both
// seen, the faster; one seen, the other next, and then the faster.
func TestFormsFromTheHistory(t *testing.T) {
	never := func() bool { t.Error("asked DuckDB of a shape in the history"); return false }
	f := NewController(0)
	f.ObserveForm("both", false, 5*time.Second, 0, 0)
	f.ObserveForm("both", true, 2*time.Second, 0, 0)
	if !f.ChooseForm("both", never) {
		t.Error("with both seen, not the faster")
	}
	f.ObserveForm("one", true, 2*time.Second, 0, 0)
	if f.ChooseForm("one", never) {
		t.Error("with one seen, not the other next")
	}
	f.ObserveForm("one", false, 5*time.Second, 0, 0)
	if !f.ChooseForm("one", never) {
		t.Error("with both seen by then, not the faster")
	}
	var none *Controller
	none.ObserveForm("x", true, time.Second, 0, 0)
}

// TestFormsByMachineTime checks that a form is judged by the more of its CPU time
// over the cores and its footprint over the memory for as long as it ran: of two
// forms of a dashboard query, the one that took less CPU but held more than the
// replica's memory for longer is not taken, while for statements that hold little
// CPU time decides as before.
func TestFormsByMachineTime(t *testing.T) {
	const gb = int64(1) << 30
	never := func() bool { t.Error("asked DuckDB of a shape in the history"); return false }
	f := NewController(49 * gb)
	f.WeighCosts(16, LightCPU)
	// 180 CPU-seconds, 54.5 GB for 40 s: 11 s of the cores, 44 s of the memory.
	f.ObserveForm("heavy", false, 180*time.Second, 54*gb+gb/2, 40*time.Second)
	// 250 CPU-seconds, 43 GB for 30 s: 16 s of the cores, 26 s of the memory.
	f.ObserveForm("heavy", true, 250*time.Second, 43*gb, 30*time.Second)
	if !f.ChooseForm("heavy", never) {
		t.Error("the form that held the memory longer")
	}
	// A tile: 2 CPU-seconds and half a GB for half a second, against 3 and a
	// third: the cores decide.
	f.ObserveForm("tile", false, 2*time.Second, gb/2, time.Second/2)
	f.ObserveForm("tile", true, 3*time.Second, gb/3, time.Second/2)
	if f.ChooseForm("tile", never) {
		t.Error("a tile's form that took more CPU time")
	}
}

// TestFormsOnWorkers checks that runs on workers judge a shape's forms by what they
// took of the workers, the time on each of them, and that a run of the other form,
// tried, is judged so too.
func TestFormsOnWorkers(t *testing.T) {
	f := NewController(0)
	estimate := func() bool { return false }
	if f.ChooseForm("w", estimate) || !f.ChooseForm("w", estimate) {
		t.Fatal("not the estimate's form, then the other")
	}
	f.ObserveFormOnWorkers("w", false, 10*time.Minute, 16)
	f.ObserveFormOnWorkers("w", true, 9*time.Minute, 16)
	if !f.ChooseForm("w", estimate) {
		t.Error("not the form that took the workers less")
	}
	// On half the workers for the same time, the other.
	f.ObserveFormOnWorkers("w", false, 10*time.Minute, 8)
	if f.ChooseForm("w", estimate) {
		t.Error("not the form that took the workers less")
	}
	f.ObserveFormOnWorkers("x", true, 0, 16)
	f.ObserveFormOnWorkers("x", true, time.Minute, 0)
	if f.ChooseForm("x", func() bool { return false }) {
		t.Error("a run that says nothing set the form")
	}
}

// TestControllerLineByExpected checks that statements wait in the order they
// would end if each ran alone from when it came: a short one goes before a
// long one that came just before it, a long one before a short one that comes
// after it would have ended, and those with no history in arrival order.
func TestControllerLineByExpected(t *testing.T) {
	c := NewController(0)
	c.LimitReplica(1)
	ctx := context.Background()
	first, _, err := c.Admit(ctx, Limits{Counted: true})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var order []string
	var wg sync.WaitGroup
	start := func(name string, expect time.Duration) {
		before := func() int {
			c.mu.Lock()
			defer c.mu.Unlock()
			return len(c.queue)
		}
		n := before()
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, _, err := c.Admit(ctx, Limits{Counted: true, Expect: expect})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			release()
		}()
		for deadline := time.Now().Add(5 * time.Second); before() == n && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		}
	}
	start("long", time.Hour)
	start("short", time.Second)
	start("unknown", 0)
	start("unknown too", 0)
	start("medium", time.Minute)
	first()
	wg.Wait()
	if got := strings.Join(order, ","); got != "unknown,unknown too,short,medium,long" {
		t.Errorf("order %s", got)
	}

	// A statement that comes long after a long one's start does not pass it:
	// the long one is due first.
	c = NewController(0)
	c.LimitReplica(1)
	first, _, _ = c.Admit(ctx, Limits{Counted: true})
	order = nil
	start("long", 10*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	start("short", time.Millisecond)
	first()
	wg.Wait()
	if got := strings.Join(order, ","); got != "long,short" {
		t.Errorf("order %s", got)
	}
}

// TestCosts checks what the controller learns of what statements cost: the
// least of a shape's latest runs, over the cores, and which are light.
func TestCosts(t *testing.T) {
	c := NewController(0)
	if c.Expect("a") != 0 || c.Light("a") {
		t.Error("costs before WeighCosts")
	}
	c.ObserveCost("a", time.Second)
	if c.Expect("a") != 0 || c.Light("a") {
		t.Error("costs without WeighCosts")
	}
	c.WeighCosts(8, 8*time.Second)
	if c.Expect("b") != 0 || c.Light("b") {
		t.Error("a shape not seen has a cost")
	}
	c.ObserveCost("b", 160*time.Second)
	if c.Expect("b") != 20*time.Second || c.Light("b") {
		t.Errorf("b: expected %s, light %v", c.Expect("b"), c.Light("b"))
	}
	// A run beside others takes more than it would alone: the least counts.
	c.ObserveCost("b", 4*time.Second)
	c.ObserveCost("b", 160*time.Second)
	if c.Expect("b") != 500*time.Millisecond || !c.Light("b") {
		t.Errorf("b: expected %s, light %v", c.Expect("b"), c.Light("b"))
	}
	// Until it is no longer among the latest.
	for range costRuns {
		c.ObserveCost("b", 160*time.Second)
	}
	if c.Expect("b") != 20*time.Second || c.Light("b") {
		t.Errorf("b later: expected %s, light %v", c.Expect("b"), c.Light("b"))
	}
	c.WeighCosts(8, 0)
	c.ObserveCost("c", 0)
	if c.Light("c") {
		t.Error("light with no threshold")
	}
}

// TestUnseenWaitsWhileMemoryIsFull checks that a statement nothing is known of
// waits while DuckDB holds, or statements reserved, nearly all the memory for
// those running, and that one known to hold little does not.
func TestUnseenWaitsWhileMemoryIsFull(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(8 * gb)
	c.LimitReplica(8)
	ctx := context.Background()
	// Nothing runs yet: however much DuckDB held, an unseen one starts.
	c.sample(7 * gb)
	first, waited, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
	if err != nil || waited != 0 {
		t.Fatalf("with nothing running: waited %s: %v", waited, err)
	}
	first()
	// One known to reserve little runs; below the mark, an unseen one starts beside it.
	running, _, err := c.Admit(ctx, Limits{Counted: true})
	if err != nil {
		t.Fatal(err)
	}
	c.sample(gb)
	second, waited, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
	if err != nil || waited != 0 {
		t.Fatalf("below the mark: waited %s: %v", waited, err)
	}
	second()
	c.sample(7 * gb)
	// A known one starts whatever is held.
	known, waited, err := c.Admit(ctx, Limits{Counted: true})
	if err != nil || waited != 0 {
		t.Fatalf("a known statement waited %s: %v", waited, err)
	}
	known()
	started := make(chan struct{})
	go func() {
		r, _, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
		if err != nil {
			t.Error(err)
		}
		close(started)
		r()
	}()
	select {
	case <-started:
		t.Fatal("an unseen statement started with the memory full")
	case <-time.After(50 * time.Millisecond):
	}
	// The next sample that finds room lets it start.
	c.sample(2 * gb)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("an unseen statement did not start once there was room")
	}
	// What is reserved counts as held before DuckDB holds it.
	reserved, _, err := c.Admit(ctx, Limits{Memory: 7 * gb})
	if err != nil {
		t.Fatal(err)
	}
	soon, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if _, _, err := c.Admit(soon, Limits{Counted: true, Unseen: true}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("beside a reservation of nearly all the memory, not yet held: %v", err)
	}
	reserved()
	running()
	// Without a replica's limit, it waits all the same.
	free := NewController(8 * gb)
	r, _, _ := free.Admit(ctx, Limits{Memory: gb})
	free.sample(7 * gb)
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, _, err := free.Admit(short, Limits{Counted: true, Unseen: true}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("without a limit, with the memory full: %v", err)
	}
	r()
}

// TestUnseenStopsWaiting checks that statements nothing is known of do not wait for
// the memory for as long as what holds it runs, and start one at a time once they have
// waited long enough.
func TestUnseenStopsWaiting(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(8 * gb)
	c.patience = 20 * time.Millisecond
	ctx := context.Background()
	r, _, err := c.Admit(ctx, Limits{Memory: gb})
	if err != nil {
		t.Fatal(err)
	}
	defer r()
	c.sample(7 * gb)
	// A moderate plan held back by pressure has the same patience as an
	// unknown plan, and occupies the same single late slot once admitted.
	first, waited, err := c.AdmitPlanned(ctx, Limits{Counted: true, Unseen: true}, func(context.Context) (int64, bool) { return gb / 16, true })
	if err != nil || waited < c.patience {
		t.Fatalf("an unseen statement with the memory full: waited %s: %v", waited, err)
	}
	// The next waits for that one to end, however long past its patience.
	next := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
		if err != nil {
			t.Error(err)
		}
		next <- r
	}()
	c.mu.Lock()
	c.lastLate = time.Now().Add(-unseenGrows)
	c.mu.Unlock()
	select {
	case <-next:
		t.Fatal("a second late statement started beside the first")
	case <-time.After(100 * time.Millisecond):
	}
	c.mu.Lock()
	c.lastLate = time.Now().Add(-unseenGrows)
	c.mu.Unlock()
	first()
	select {
	case r := <-next:
		r()
	case <-time.After(5 * time.Second):
		t.Fatal("the next late statement did not start once the first ended")
	}
	c.mu.Lock()
	if c.lateRunning != 0 {
		t.Errorf("%d late statements running, with none", c.lateRunning)
	}
	c.mu.Unlock()
}

// TestLeavingEarly checks that a statement that lets go before it ends, as a canceled
// one does, lets those behind it start, and still says what it held when it ends.
func TestLeavingEarly(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(8 * gb)
	ctx := context.Background()
	done, _, err := c.Admit(ctx, Limits{Memory: gb})
	if err != nil {
		t.Fatal(err)
	}
	c.sample(7 * gb)
	started := make(chan struct{})
	go func() {
		r, _, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
		if err != nil {
			t.Error(err)
		}
		close(started)
		r()
	}()
	select {
	case <-started:
		t.Fatal("an unseen statement started with the memory full")
	case <-time.After(50 * time.Millisecond):
	}
	done()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("an unseen statement did not start once the other let go")
	}
	if peak, sampled := done(); peak != 7*gb || !sampled {
		t.Errorf("what it held: %d, sampled %v", peak, sampled)
	}
}

// TestTook checks how long a shape's statements take here, by its latest runs:
// the median, the lower one of two, of its completed runs, and the longest.
func TestTook(t *testing.T) {
	c := NewController(1 << 30)
	if _, _, ok := c.Took("a"); ok {
		t.Error("a time for a shape not seen")
	}
	c.ObserveTook("a", 0)
	c.ObserveTook("", time.Second)
	if _, _, ok := c.Took("a"); ok {
		t.Error("a time from a run that took none")
	}
	c.ObserveTook("a", 714*time.Second)
	if got, longest, ok := c.Took("a"); !ok || got != 714*time.Second || longest != got {
		t.Errorf("one run: %s, longest %s, %v", got, longest, ok)
	}
	c.ObserveTook("a", 400*time.Second)
	if got, longest, _ := c.Took("a"); got != 400*time.Second || longest != 714*time.Second {
		t.Errorf("two runs: %s, longest %s", got, longest)
	}
	// What a shape took says nothing of what it held.
	if _, ok := c.Footprint("a"); ok {
		t.Error("a footprint from runs' times")
	}
	for range footprintRuns {
		c.ObserveTook("a", time.Second)
	}
	if got, longest, _ := c.Took("a"); got != time.Second || longest != time.Second {
		t.Errorf("after as many shorter runs as it keeps: %s, longest %s", got, longest)
	}
	var none *Controller
	none.ObserveTook("a", time.Second)
	if _, _, ok := none.Took("a"); ok {
		t.Error("a time without a controller")
	}
}

// TestHeldBehindSecond checks when statements wait for what the second DuckDB's
// holds: with one running there, none in the first, and some in line.
func TestHeldBehindSecond(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	ctx := context.Background()
	if c.HeldBehindSecond() {
		t.Error("with nothing running")
	}
	report, _, err := c.Admit(ctx, Limits{Apart: true, Memory: 16 * gb})
	if err != nil {
		t.Fatal(err)
	}
	if c.HeldBehindSecond() {
		t.Error("with nothing in line")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r, _, err := c.Admit(ctx, Limits{Memory: 4 * gb})
		if err != nil {
			t.Error(err)
			return
		}
		r()
	}()
	for deadline := time.Now().Add(5 * time.Second); !c.HeldBehindSecond() && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
	}
	if !c.HeldBehindSecond() {
		t.Error("with a statement in line behind the report")
	}
	report()
	<-done
	if c.HeldBehindSecond() {
		t.Error("after the report")
	}
	// One running in the first keeps its caches.
	first, _, _ := c.Admit(ctx, Limits{Memory: gb})
	report, _, _ = c.Admit(ctx, Limits{Apart: true, Memory: gb})
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	go func() {
		if r, _, err := c.Admit(short, Limits{Memory: 16 * gb}); err == nil {
			r()
		}
	}()
	time.Sleep(20 * time.Millisecond)
	if c.HeldBehindSecond() {
		t.Error("with one running in the first")
	}
	first()
	report()
	var none *Controller
	if none.HeldBehindSecond() {
		t.Error("nil controller")
	}
}

// TestReservationsWaitForWhatIsHeld checks that a statement that reserves memory
// waits while what DuckDB holds leaves no room for it, whatever those running
// reserved, and one that reserves nothing does not.
func TestReservationsWaitForWhatIsHeld(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	ctx := context.Background()
	first, _, err := c.Admit(ctx, Limits{Memory: 2 * gb})
	if err != nil {
		t.Fatal(err)
	}
	// It holds more than it reserved.
	c.sample(12 * gb)
	second := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Memory: 6 * gb})
		if err != nil {
			t.Error(err)
		}
		second <- r
	}()
	select {
	case <-second:
		t.Fatal("a statement started with no room for what it reserved")
	case <-time.After(50 * time.Millisecond):
	}
	// One that reserves nothing starts all the same.
	small, waited, err := c.Admit(ctx, Limits{Counted: true, Unseen: false, Slots: Slots{Key: "small", Max: 8}})
	if err != nil || waited != 0 {
		t.Fatalf("one that reserves nothing waited %s: %v", waited, err)
	}
	small()
	// The next sample that finds room lets it start.
	c.sample(10 * gb)
	var r func() (int64, bool)
	select {
	case r = <-second:
	case <-time.After(5 * time.Second):
		t.Fatal("a statement did not start once there was room")
	}
	r()
	// One that reserves it all starts with a quarter still held, by what
	// reserves nothing, and only then.
	first()
	long, _, err := c.Admit(ctx, Limits{Slots: Slots{Key: "long", Max: 8}})
	if err != nil {
		t.Fatal(err)
	}
	c.sample(8 * gb)
	all := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Memory: 16 * gb})
		if err != nil {
			t.Error(err)
		}
		all <- r
	}()
	select {
	case <-all:
		t.Fatal("a statement that reserves it all started with half held")
	case <-time.After(50 * time.Millisecond):
	}
	c.sample(4 * gb)
	select {
	case r = <-all:
	case <-time.After(5 * time.Second):
		t.Fatal("a statement that reserves it all did not start with a quarter held")
	}
	r()
	long()
}

// TestRunsThatReadNothing checks that a run DuckDB planned to no rows for its
// literals says nothing of a shape with runs that read something, whichever comes
// first, and that a shape with no others has what such a run says.
func TestRunsThatReadNothing(t *testing.T) {
	const gb = int64(1) << 30
	if !ReadNothing(0, 300*time.Millisecond) || ReadNothing(1, time.Millisecond) || ReadNothing(0, 2*time.Second) {
		t.Error("what reads nothing")
	}
	c := NewController(16 * gb)
	c.EstimateFromHistory(1)
	c.WeighCosts(8, LightCPU)
	seen := func(shape string, held int64, expect time.Duration, light bool) {
		t.Helper()
		if got := c.Estimate(shape); got != held {
			t.Errorf("%s: reserves %d, want %d", shape, got, held)
		}
		if got := c.Expect(shape); got != expect {
			t.Errorf("%s: expected to take %s, want %s", shape, got, expect)
		}
		if got := c.Light(shape); got != light {
			t.Errorf("%s: light %v, want %v", shape, got, light)
		}
	}
	// After a run that read something.
	c.Observe("after", 4*gb)
	c.ObserveCost("after", 80*time.Second)
	c.ObserveEmpty("after")
	seen("after", 4*gb, 10*time.Second, false)
	// Before one: until it comes, a shape of next to nothing.
	c.ObserveEmpty("before")
	seen("before", 0, 0, true)
	if _, ok := c.Footprint("before"); !ok {
		t.Error("a shape with a run that read nothing is not seen")
	}
	c.Observe("before", 4*gb)
	c.ObserveCost("before", 80*time.Second)
	seen("before", 4*gb, 10*time.Second, false)
	// Several, and nothing else.
	c.ObserveEmpty("only")
	c.ObserveEmpty("only")
	seen("only", 0, 0, true)
}

// TestUnseenStartOneAtATime checks that statements nothing is known of start one at
// a time, as what each will hold cannot show yet, while known ones start beside
// them; that only reservations of a quarter of the memory or less start beside one;
// and that one that ends leaves room for the next.
func TestUnseenStartOneAtATime(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	c.LimitReplica(8)
	ctx := context.Background()
	if c.Crowded() {
		t.Error("crowded with nothing running")
	}
	first, waited, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
	if err != nil || waited != 0 {
		t.Fatalf("waited %s: %v", waited, err)
	}
	if !c.Crowded() {
		t.Error("not crowded beside one nothing is known of")
	}
	started := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
		if err != nil {
			t.Error(err)
		}
		started <- r
	}()
	select {
	case <-started:
		t.Fatal("a second started beside the first")
	case <-time.After(50 * time.Millisecond):
	}
	// One that knows it reserves nothing starts all the same, and one that
	// reserves a quarter of the memory; one that reserves more waits.
	known, waited, err := c.Admit(ctx, Limits{Counted: true})
	if err != nil || waited != 0 {
		t.Fatalf("a known statement waited %s: %v", waited, err)
	}
	known()
	quarter, waited, err := c.Admit(ctx, Limits{Counted: true, Memory: 4 * gb})
	if err != nil || waited != 0 {
		t.Fatalf("a quarter of the memory waited %s: %v", waited, err)
	}
	quarter()
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, _, err := c.Admit(short, Limits{Counted: true, Memory: 5 * gb}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("more than a quarter beside an unseen one: %v", err)
	}
	// One that ends leaves room.
	first()
	select {
	case r := <-started:
		r()
	case <-time.After(5 * time.Second):
		t.Fatal("the second did not start once the first had ended")
	}
}

// TestSlight checks which statements nothing like has run of count as holding too
// little to wait for others such: under a sixteenth of the budget by their plan,
// taken planShort times over.
func TestSlight(t *testing.T) {
	const gb = int64(1) << 30
	says := func(memory int64, ok bool) func() (int64, bool) { return func() (int64, bool) { return memory, ok } }
	c := NewController(16 * gb)
	for _, tc := range []struct {
		memory int64
		ok     bool
		want   bool
	}{{0, true, true}, {gb / 32, true, true}, {gb / 8, true, false}, {0, false, false}, {-1, true, false}, {math.MaxInt64, true, false}} {
		if got := c.Slight(says(tc.memory, tc.ok)); got != tc.want {
			t.Errorf("%d bytes, ok %v: slight %v", tc.memory, tc.ok, got)
		}
	}
	if !NewController(0).Slight(func() (int64, bool) { t.Error("estimated without a budget"); return 0, false }) {
		t.Error("without a budget, not slight")
	}
}

// TestUnseenLineMoves checks that statements nothing is known of do not start late,
// beside one another, while they start and end one after another, however long each
// waits; and that one waits no more than its patience once none starts or ends.
func TestUnseenLineMoves(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	c.LimitReplica(8)
	c.patience = 200 * time.Millisecond
	ctx := context.Background()
	release, _, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
	if err != nil {
		t.Fatal(err)
	}
	// Four more wait, and each starts as the one before it ends, 100 ms apart:
	// the last waits twice its patience.
	next := make(chan func() (int64, bool), 4)
	for range 4 {
		go func() {
			r, _, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
			if err != nil {
				t.Error(err)
			}
			next <- r
		}()
	}
	for range 4 {
		time.Sleep(100 * time.Millisecond)
		c.mu.Lock()
		late := c.lateRunning
		c.mu.Unlock()
		if late > 0 {
			t.Fatal("one started late while the line moved")
		}
		release()
		select {
		case release = <-next:
		case <-time.After(5 * time.Second):
			t.Fatal("the next did not start once the one before ended")
		}
	}
	// The line stands still: the next waits its patience, then starts beside it.
	r, waited, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
	if err != nil || waited < c.patience || waited > 5*time.Second {
		t.Errorf("with the line standing still: waited %s: %v", waited, err)
	}
	// One more, overdue too, goes as soon as that late one ends: the late one did not
	// move the line.
	after := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Counted: true, Unseen: true})
		if err != nil {
			t.Error(err)
		}
		after <- r
	}()
	time.Sleep(c.patience + 100*time.Millisecond)
	c.mu.Lock()
	c.lastLate = time.Now().Add(-unseenGrows)
	c.mu.Unlock()
	ended := time.Now()
	r()
	select {
	case r = <-after:
		if took := time.Since(ended); took >= c.patience {
			t.Errorf("the next late one started %s after the one before ended", took)
		}
		r()
	case <-time.After(5 * time.Second):
		t.Fatal("the next late one did not start")
	}
	release()
}

// TestAlike checks that a statement goes by the runs of the same text with the same
// literals if there are any, and otherwise by those alike but for its literals.
func TestAlike(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	c.EstimateFromHistory(1)
	if got := c.Alike("large", "shape"); got != "shape" {
		t.Errorf("with no runs: %q", got)
	}
	for _, key := range []string{"shape", "small"} {
		c.Observe(key, 2*gb)
	}
	if got := c.Alike("large", "shape"); got != "shape" {
		t.Errorf("with runs of others alike: %q", got)
	}
	for _, key := range []string{"shape", "large"} {
		c.Observe(key, 10*gb)
	}
	if got := c.Alike("large", "shape"); got != "large" || c.Estimate(got) != 10*gb {
		t.Errorf("with its own runs: %q, %d", got, c.Estimate(got))
	}
	if got := c.Alike("small", "shape"); got != "small" || c.Estimate(got) != 2*gb {
		t.Errorf("with its own runs: %q, %d", got, c.Estimate(got))
	}
	if got := c.Alike("", "shape"); got != "shape" {
		t.Errorf("with no exact key: %q", got)
	}
}

// TestElsewhere checks that a statement that goes on to run on workers gives back what
// it reserved and its place among the statements at once, but not its role's slots.
func TestElsewhere(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	c.LimitReplica(1)
	ctx := context.Background()
	var elsewhere func()
	slots := Slots{Key: "role analysts", Max: 1}
	report, _, err := c.Admit(ctx, Limits{Counted: true, Memory: 16 * gb, Estimated: true, Slots: slots, Elsewhere: &elsewhere})
	if err != nil || elsewhere == nil {
		t.Fatalf("admitted: %v, %v", elsewhere != nil, err)
	}
	dashboard := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Counted: true, Memory: 2 * gb})
		if err != nil {
			t.Error(err)
		}
		dashboard <- r
	}()
	same := make(chan func() (int64, bool), 1)
	go func() {
		r, _, err := c.Admit(ctx, Limits{Slots: slots})
		if err != nil {
			t.Error(err)
		}
		same <- r
	}()
	select {
	case <-dashboard:
		t.Fatal("a statement started behind what the report reserved")
	case <-time.After(50 * time.Millisecond):
	}
	elsewhere()
	var r func() (int64, bool)
	select {
	case r = <-dashboard:
	case <-time.After(5 * time.Second):
		t.Fatal("a statement did not start once the report ran on workers")
	}
	select {
	case <-same:
		t.Fatal("the report's role's limit let another start")
	case <-time.After(50 * time.Millisecond):
	}
	// The report's end gives back nothing twice.
	report()
	sameRole := <-same
	sameRole()
	c.mu.Lock()
	if c.reserved != 2*gb || c.replicaRunning != 1 {
		t.Errorf("reserved %d, running %d, with the dashboard's statement alone", c.reserved, c.replicaRunning)
	}
	c.mu.Unlock()
	elsewhere()
	r()
	c.mu.Lock()
	if c.reserved != 0 || c.replicaRunning != 0 {
		t.Errorf("reserved %d, running %d, with nothing running", c.reserved, c.replicaRunning)
	}
	c.mu.Unlock()
}

// TestElsewhereKeepsWhatARoleSet checks that what a role or user set of the memory
// stays reserved, wherever the statement runs.
func TestElsewhereKeepsWhatARoleSet(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	ctx := context.Background()
	var elsewhere func()
	report, _, err := c.Admit(ctx, Limits{Memory: 12 * gb, Elsewhere: &elsewhere})
	if err != nil {
		t.Fatal(err)
	}
	elsewhere()
	c.mu.Lock()
	if c.reserved != 12*gb {
		t.Errorf("reserved %d, with a user's 12 GiB", c.reserved)
	}
	c.mu.Unlock()
	report()
}

// TestRunsOnWorkers checks where statements are taken to run: where the latest with
// the same literals ran, or with none of those, the latest alike.
func TestRunsOnWorkers(t *testing.T) {
	c := NewController(1 << 30)
	if c.RunsOnWorkers("large", "shape") {
		t.Error("with no runs")
	}
	c.ObserveOnWorkers("shape")
	c.ObserveOnWorkers("large")
	if !c.RunsOnWorkers("large", "shape") || !c.RunsOnWorkers("other", "shape") {
		t.Error("after runs on workers")
	}
	c.Observe("small", 1<<20)
	if c.RunsOnWorkers("small", "shape") {
		t.Error("the same literals ran here")
	}
	c.Observe("shape", 1<<20)
	if c.RunsOnWorkers("other", "shape") {
		t.Error("the latest alike ran here")
	}
	if !c.RunsOnWorkers("large", "shape") {
		t.Error("the same literals ran on workers")
	}
}

// TestUnseenLiterals checks what a statement whose text with its literals has not run
// goes by: the most a run alike but for its literals took, not what most of them took.
func TestUnseenLiterals(t *testing.T) {
	const gb = int64(1) << 30
	c := NewController(16 * gb)
	c.EstimateFromHistory(1)
	c.WeighCosts(8, LightCPU)
	// The value nothing has, twice, and an audience of some size once.
	for _, r := range []struct {
		exact string
		held  int64
		cpu   time.Duration
	}{{"none-a", gb / 4, 2 * time.Second}, {"none-b", gb / 4, 2 * time.Second}, {"some", 12 * gb, 400 * time.Second}} {
		for _, key := range []string{"shape", r.exact} {
			c.Observe(key, r.held)
			c.ObserveCost(key, r.cpu)
		}
	}
	if memory, seen := c.Reserve("new", "shape"); memory != 12*gb || !seen {
		t.Errorf("a new value reserves %d, seen %v", memory, seen)
	}
	if expect, light := c.Cost("new", "shape"); expect != 50*time.Second || light {
		t.Errorf("a new value expected to take %s, light %v", expect, light)
	}
	// Its own runs, once it has any.
	if memory, _ := c.Reserve("none-a", "shape"); memory != 0 {
		t.Errorf("the value nothing has reserves %d", memory)
	}
	if expect, _ := c.Cost("none-a", "shape"); expect != time.Second/4 {
		t.Errorf("the value nothing has expected to take %s", expect)
	}
	// One that reads nothing is light the next time, and says nothing of the others.
	c.ObserveEmpty("folded")
	if _, light := c.Cost("folded", "other"); !light {
		t.Error("a statement that read nothing is not light the next time")
	}
	if _, seen := c.Reserve("new", "other"); seen {
		t.Error("a statement that read nothing says something of others alike")
	}
}

func TestCostConcurrentObserveRace(t *testing.T) {
	c := NewController(16 << 30)
	c.WeighCosts(4, LightCPU)
	c.ObserveCost("shape", 2*time.Second)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 2000 {
			c.ObserveCost("shape", time.Duration(i%10)*time.Second)
		}
	}()
	go func() {
		defer wg.Done()
		for range 2000 {
			c.Cost("unseen-exact", "shape")
		}
	}()
	wg.Wait()
}

func TestPeakCreditsNewGrowth(t *testing.T) {
	const gib = 1 << 30
	c := NewController(16 * gib)
	large, _, _ := c.Admit(t.Context(), Limits{Memory: 12 * gib})
	c.sample(4 * gib)
	next, _, _ := c.Admit(t.Context(), Limits{Sample: true})
	c.sample(10 * gib)
	if peak, sampled := next(); !sampled || peak != 6*gib {
		t.Errorf("new query credited %d bytes, want the 6 GiB rise", peak)
	}
	// The departing query's share is gone even if the total barely changes.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	third, _, err := c.Admit(ctx, Limits{Memory: gib})
	if err != nil {
		t.Fatal(err)
	}
	c.sample(9 * gib)
	if peak, sampled := third(); !sampled || peak != 5*gib {
		t.Errorf("replacement credited %d bytes, want 5 GiB", peak)
	}
	if peak, sampled := large(); !sampled || peak != 4*gib {
		t.Errorf("original query credited %d bytes, want 4 GiB", peak)
	}
}

func TestUnfinishedWatermarkDecays(t *testing.T) {
	const gib = 1 << 30
	c := NewController(16 * gib)
	c.EstimateFromHistory(1)
	c.ObserveUnfinished("report", 12*gib)
	c.ObserveUnfinished("empty", 12*gib)
	c.Observe("empty", 0)
	if got := c.Estimate("empty"); got != 9*gib {
		t.Errorf("a zero allocation removed the reservation: %d", got)
	}
	c.Observe("report", 1<<20)
	if got := c.Estimate("report"); got != 9*gib {
		t.Errorf("reserved %d bytes after a tiny run, want 9 GiB", got)
	}
	if _, ok := c.Completed("report"); ok {
		t.Error("a failed run's high-water mark was counted as a completed run")
	}
	if got, seen := c.Reserve("other", "report"); !seen || got != 9*gib {
		t.Errorf("new literal reserved %d bytes, want 9 GiB", got)
	}
	for range 12 {
		c.Observe("report", 1<<20)
	}
	if got := c.Estimate("report"); got != 0 {
		t.Errorf("reserved %d bytes after repeated small completions", got)
	}
}

func TestHistoryAtCapacity(t *testing.T) {
	c := NewController(16 << 30)
	for i := range maxFootprints {
		c.Observe(string(rune(0x10000+i)), 1<<30)
	}
	c.ObserveUnfinished(string(rune(0x10000)), 12<<30)
	if len(c.history.held) != maxFootprints {
		t.Fatal("updating a known statement evicted other histories")
	}
	c.Observe("new", 2<<30)
	if len(c.history.held) != maxFootprints || len(c.history.onWorkers) != maxFootprints {
		t.Fatal("an insertion at capacity did not replace just one key")
	}
	if got, ok := c.Footprint("new"); !ok || got != 2<<30 {
		t.Fatalf("new history: %d, seen %v", got, ok)
	}
}

func TestCostIgnoresIsolatedOutliers(t *testing.T) {
	c := NewController(16 << 30)
	c.WeighCosts(4, LightCPU)
	for range costRuns - 1 {
		c.ObserveCost("report", 40*time.Second)
		c.ObserveCost("tile", 40*time.Millisecond)
	}
	c.ObserveCost("report", time.Millisecond)
	c.ObserveCost("tile", time.Minute)
	if got := c.Expect("report"); got != 10*time.Second || c.Light("report") {
		t.Errorf("report expected %s, light %v", got, c.Light("report"))
	}
	if got, light := c.Cost("new", "tile"); got != 10*time.Millisecond || !light {
		t.Errorf("tile expected %s, light %v", got, light)
	}
}

func TestParseTimeoutOverflow(t *testing.T) {
	for _, ok := range []struct {
		in   string
		want time.Duration
	}{
		{"0", 0},
		{"106751d", 106751 * 24 * time.Hour},
		{"9223372036854ms", 9223372036854 * time.Millisecond},
	} {
		got, err := ParseTimeout(ok.in)
		if err != nil || got != ok.want {
			t.Errorf("ParseTimeout(%q) = (%v, %v), want (%v, nil)", ok.in, got, err, ok.want)
		}
	}
	for _, bad := range []string{
		"106752d",
		"9223372036855ms",
		"9223372036854775807",
		"999999999999999h",
		"9999999999999999s",
		"9999999999999999us",
	} {
		if d, err := ParseTimeout(bad); err == nil {
			t.Errorf("ParseTimeout(%q) = %v, want overflow error", bad, d)
		}
		if v, err := Normalize(StatementTimeout, bad); err == nil {
			t.Errorf("Normalize(statement_timeout, %q) = %q, want overflow error", bad, v)
		}
	}
}
