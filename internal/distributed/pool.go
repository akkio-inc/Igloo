package distributed

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// Compute starts and stops workers: pods of a Kubernetes Deployment, or
// machines started and stopped by commands.
type Compute interface {
	// Scale asks for at least n workers to run; n = 0 stops them all. It
	// never stops workers otherwise, since another coordinator may be
	// using them.
	Scale(ctx context.Context, n int) error
}

// Shrinker is a Compute that can stop some of the workers while the
// others run (see pool.shrink).
type Shrinker interface {
	// Shrink stops retired, workers that take no more tasks, of running,
	// as many as answered, and reports whether it did. It may stop none, as
	// when the workers changed meanwhile, more being started for another
	// coordinator.
	Shrink(ctx context.Context, retired []RetiredWorker, running int) (bool, error)
}

// RetiredWorker is a worker retired to be stopped: its address, its ID
// (its host name, a Kubernetes pod's name) and its cloud instance, where
// it says.
type RetiredWorker struct {
	Addr, ID, Instance string
}

// PoolOptions say where workers are and how to start them.
type PoolOptions struct {
	// Addresses are the workers' host:port. A host may resolve to several
	// workers, as a Kubernetes headless Service does.
	Addresses []string
	// Compute, if set, starts workers when a statement needs them and stops
	// them after IdleAfter without tasks. Without it workers are expected
	// to be running.
	Compute Compute
	// MaxWorkers caps the workers Compute starts.
	MaxWorkers int
	// IdleAfter is how long workers run without tasks before Compute stops
	// them; with IdleAuto, the most they do (see idleAfter).
	IdleAfter time.Duration
	IdleAuto  bool
	// StartTimeout bounds how long a statement waits for workers to start.
	StartTimeout time.Duration
	// Warm is how many workers past those busy stay up while some are, when
	// Compute can stop workers alone (Shrinker); below zero, none are
	// stopped but all together.
	Warm int
}

// pool tracks the workers.
type pool struct {
	opts    PoolOptions
	version string
	client  *http.Client
	log     *slog.Logger
	metrics *Metrics

	// beats watches the workers running tasks (see heartbeats).
	beats *heartbeats

	// demand covers the final idle check and stop, without holding mu
	// across a compute call. retirement serializes removal with take-back.
	demand     sync.Mutex
	retirement chan struct{}
	mu         sync.Mutex
	workers    []*worker
	refreshed  time.Time
	// down are workers that failed recently, by address, until when.
	down map[string]time.Time
	// used is when this coordinator last ran a task, or a statement that
	// ran tasks ended; busy counts the statements running that use
	// workers, which keep them from counting as idle (see keep).
	used time.Time
	busy int
	// scaled is the number of workers last asked for, and when.
	scaled   int
	scaledAt time.Time
	// startTook is how long the last start took, to estimate the next.
	startTook time.Duration
	// memory is the smallest memory limit workers reported at the last
	// check any answered, kept while none run.
	memory int64
	// retired are the workers this pool retired, by address, and when (see
	// shrink); erased, if set, is the latest deletion of erasure requests
	// the coordinator knows of.
	retired map[string]time.Time
	erased  func() int64
}

// worker is a worker that answered the last check.
type worker struct {
	addr   string
	status workerStatus
}

// smallestMemory is the smallest memory limit of ws, or 0 if none says.
func smallestMemory(ws []*worker) int64 {
	var mem int64
	for _, w := range ws {
		if m := w.status.MemoryBytes; m > 0 && (mem == 0 || m < mem) {
			mem = m
		}
	}
	return mem
}

// lastMemory is the smallest memory limit workers reported when some last
// answered, or 0 if none ever did.
func (p *pool) lastMemory() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.memory
}

// statusTimeout bounds a status check.
const statusTimeout = 3 * time.Second

func newPool(opts PoolOptions, t *transport, version string, metrics *Metrics, log *slog.Logger) *pool {
	if opts.StartTimeout == 0 {
		opts.StartTimeout = 3 * time.Minute
	}
	if opts.IdleAfter == 0 {
		opts.IdleAfter = 10 * time.Minute
	}
	p := &pool{
		opts:       opts,
		retirement: make(chan struct{}, 1),
		version:    version,
		log:        log,
		metrics:    metrics,
		client: &http.Client{Transport: &http.Transport{
			TLSClientConfig:     t.client,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     time.Minute,
			// A task's response starts only when its result is ready, which
			// may take a while. Its worker's heartbeat tells a worker that is
			// working from one that is not (see heartbeats); TCP keepalives
			// close what is left of a connection to a machine that is gone.
			DialContext: (&net.Dialer{Timeout: 5 * time.Second, KeepAliveConfig: net.KeepAliveConfig{
				Enable: true, Idle: 10 * time.Second, Interval: 5 * time.Second, Count: 3,
			}}).DialContext,
			// Its kernel accepts the connection of a worker that answers
			// nothing (see heartbeats); the handshake would wait for good.
			TLSHandshakeTimeout: 10 * time.Second,
		}},
		down:      map[string]time.Time{},
		startTook: 30 * time.Second,
	}
	p.beats = newHeartbeats(func(ctx context.Context, addr string) error { return statusAnswered(ctx, p.client, addr) },
		func(addr string, err error) {
			log.Warn("a worker stopped answering; it is taken for lost", "worker", addr, "err", err)
			p.markDown(addr)
		})
	return p
}

// known returns the workers that answered the last check, checking now
// only if there has been none.
func (p *pool) known(ctx context.Context) []*worker {
	p.mu.Lock()
	ws, checked := p.workers, !p.refreshed.IsZero()
	p.mu.Unlock()
	if !checked {
		ws = p.refresh(ctx)
	}
	return p.usable(ws)
}

// ready returns the workers that answer, checking again if the last check
// is more than a couple of seconds old.
func (p *pool) ready(ctx context.Context) []*worker {
	p.mu.Lock()
	fresh := time.Since(p.refreshed) < 2*time.Second
	ws := p.workers
	p.mu.Unlock()
	if fresh {
		return p.usable(ws)
	}
	return p.usable(p.refresh(ctx))
}

// usable leaves out workers that failed recently, and those retired.
func (p *pool) usable(ws []*worker) []*worker {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []*worker
	for _, w := range ws {
		if until, ok := p.down[w.addr]; ok && time.Now().Before(until) || w.status.Retiring {
			continue
		}
		out = append(out, w)
	}
	return out
}

// isDown reports whether a worker failed a task lately (see markDown).
func (p *pool) isDown(addr string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	until, ok := p.down[addr]
	return ok && time.Now().Before(until)
}

// markDown keeps a worker out of new tasks for a while after it failed one.
func (p *pool) markDown(addr string) {
	p.mu.Lock()
	p.down[addr] = time.Now().Add(30 * time.Second)
	p.refreshed = time.Time{}
	p.mu.Unlock()
}

// addresses resolves the worker addresses.
func (p *pool) addresses(ctx context.Context) []string {
	var addrs []string
	for _, a := range p.opts.Addresses {
		host, port, err := net.SplitHostPort(a)
		if err != nil {
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, statusTimeout)
		ips, err := net.DefaultResolver.LookupHost(rctx, host)
		cancel()
		if err != nil {
			continue
		}
		for _, ip := range ips {
			addrs = append(addrs, net.JoinHostPort(ip, port))
		}
	}
	slices.Sort(addrs)
	return slices.Compact(addrs)
}

// answering asks every worker the addresses resolve to for its status,
// and returns those that answered, whatever version of Igloo they run.
func (p *pool) answering(ctx context.Context) []*worker {
	addrs := p.addresses(ctx)
	results := make([]*worker, len(addrs))
	var wg sync.WaitGroup
	for i, addr := range addrs {
		wg.Go(func() {
			st, err := p.status(ctx, addr)
			if err != nil {
				p.log.Debug("worker did not answer", "addr", addr, "err", err)
				return
			}
			results[i] = &worker{addr: addr, status: st}
		})
	}
	wg.Wait()
	var ws []*worker
	for _, w := range results {
		if w != nil {
			ws = append(ws, w)
		}
	}
	return ws
}

// refresh resolves the worker addresses and asks every worker for its
// status. Workers of another Igloo version are left out.
func (p *pool) refresh(ctx context.Context) []*worker {
	var ws []*worker
	for _, w := range p.answering(ctx) {
		if w.status.Version != p.version {
			p.log.Warn("worker runs another version of Igloo; not using it", "addr", w.addr, "worker", w.status.Version, "coordinator", p.version)
			continue
		}
		ws = append(ws, w)
	}
	p.mu.Lock()
	p.workers, p.refreshed = ws, time.Now()
	if m := smallestMemory(ws); m > 0 {
		p.memory = m
	}
	p.mu.Unlock()
	p.metrics.setWorkers(len(ws))
	return ws
}

func (p *pool) status(ctx context.Context, addr string) (workerStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	var st workerStatus
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+statusPath, nil)
	if err != nil {
		return st, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		return st, fmt.Errorf("status %s", resp.Status)
	}
	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

// purgeTimeout bounds a purge: the worker waits for the tasks it cancels,
// then empties its read cache.
const purgeTimeout = 5 * time.Minute

// purge has the worker at addr purge what erasure requests deleted
// through through (see erasure.go), and returns its status after.
func (p *pool) purge(ctx context.Context, addr string, through int64) (workerStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, purgeTimeout)
	defer cancel()
	var st workerStatus
	body, err := json.Marshal(purgeRequest{Through: through})
	if err != nil {
		return st, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+purgePath, bytes.NewReader(body))
	if err != nil {
		return st, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return st, fmt.Errorf("worker answered %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

// canStart reports whether workers can be started on demand.
func (p *pool) canStart() bool { return p.opts.Compute != nil && p.opts.MaxWorkers > 0 }

// stopsAlone reports whether idle workers stop alone while others work
// (see shrink): Compute can stop them so, and IGLOO_WORKER_WARM is not off.
func (p *pool) stopsAlone() bool {
	_, ok := p.opts.Compute.(Shrinker)
	return ok && p.opts.Warm >= 0
}

// startEstimate is how long starting workers is expected to take.
func (p *pool) startEstimate() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.startTook
}

// ensure makes sure up to want workers run, starting them if it can, and
// returns the ones ready. It waits for a start only when wait is set,
// and then for at most StartTimeout.
func (p *pool) ensure(ctx context.Context, want int, wait bool) ([]*worker, error) {
	start := time.Now()
	startup, cancel := context.WithTimeout(ctx, p.opts.StartTimeout)
	defer cancel()
	ws := p.ready(startup)
	if len(ws) < want && p.unretire(startup, want-len(ws)) > 0 {
		if fresh := p.usable(p.refresh(startup)); startup.Err() == nil || len(fresh) > 0 {
			ws = fresh
		}
	}
	if len(ws) >= want || !p.canStart() {
		return ws, nil
	}
	want = min(want, p.opts.MaxWorkers)
	if err := p.scale(startup, want); err != nil {
		if len(ws) > 0 {
			return ws, nil
		}
		return nil, err
	}
	if !wait {
		return ws, nil
	}
	for {
		// A deadline partway through a poll need not lose workers that
		// already answered a complete poll.
		if fresh := p.usable(p.refresh(startup)); startup.Err() == nil || len(fresh) > 0 {
			ws = fresh
		}
		if len(ws) >= want {
			p.mu.Lock()
			p.startTook = time.Since(start)
			p.mu.Unlock()
			return ws, nil
		}
		select {
		case <-startup.Done():
			if len(ws) > 0 {
				return ws, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, errors.New("workers did not start in time")
		case <-time.After(time.Second):
		}
	}
}

// scale asks Compute for n workers, unless as many were asked for in the
// last half minute: something else, such as the scale-to-zero gateway, may
// have stopped them since.
func (p *pool) scale(ctx context.Context, n int) error {
	p.mu.Lock()
	if n <= p.scaled && time.Since(p.scaledAt) < 30*time.Second {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	err := p.opts.Compute.Scale(ctx, n)
	p.metrics.compute("start", err)
	if err != nil {
		p.log.Warn("could not start workers", "workers", n, "err", err)
		return fmt.Errorf("start workers: %w", err)
	}
	p.log.Info("started workers", "workers", n)
	p.mu.Lock()
	p.scaled, p.scaledAt = n, time.Now()
	p.mu.Unlock()
	return nil
}

// touch records that this coordinator used workers.
func (p *pool) touch() {
	p.mu.Lock()
	p.used = time.Now()
	p.mu.Unlock()
}

// keep keeps the workers from counting as idle until release is called, as
// they are while a statement that runs on them runs: its tasks, the rest
// of it on the coordinator, and running it again. A statement whose tasks
// failed, which ran on the coordinator for half an hour with every worker
// idle, had them stopped under it.
func (p *pool) keep() (release func()) {
	p.demand.Lock()
	defer p.demand.Unlock()
	p.mu.Lock()
	p.busy++
	p.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			p.busy--
			p.used = time.Now()
			p.mu.Unlock()
		})
	}
}

// run checks the workers every few seconds, so statements decide from a
// recent view of them without waiting, and stops idle workers (stopIdle)
// until ctx is done.
func (p *pool) run(ctx context.Context) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		ws := p.refresh(ctx)
		if !p.stopIdle(ctx, ws) {
			p.shrink(ctx, ws)
		}
	}
}

// idleFloor is the least time workers stay up without tasks with
// IdleAuto, and idleStarts how many times their start they stay up.
const (
	idleFloor  = 2 * time.Minute
	idleStarts = 3
)

// idleAfter is how long workers stay up without tasks. With IdleAuto it is
// three times what their last start took, from two minutes to IdleAfter:
// stopped workers cost nothing but a start, which bills their machines
// while they boot and has the next statement wait, so idle ones are kept
// about as long as a start costs. Workers that start in 30 seconds stop
// after 2 idle minutes rather than 10, which on a 32-core machine at
// $1.71 an hour saves $0.23 a burst.
func (p *pool) idleAfter() time.Duration {
	if !p.opts.IdleAuto {
		return p.opts.IdleAfter
	}
	return min(max(idleStarts*p.startEstimate(), idleFloor), p.opts.IdleAfter)
}

// stopIdle stops the workers, ws being those that answered, once this
// coordinator has neither used them nor asked for them for idleAfter, and
// every worker reports as long without tasks, so workers another
// coordinator uses keep running. Workers it has just asked for are about
// to be used, though none may answer yet: counting from its last task
// alone, a coordinator that had run none, or none for IdleAfter, stopped
// the workers it had started for a statement while they booted.
func (p *pool) stopIdle(ctx context.Context, ws []*worker) (stopped bool) {
	if !p.canStart() {
		return false
	}
	after := p.idleAfter()
	p.demand.Lock()
	defer p.demand.Unlock()
	p.mu.Lock()
	last := p.used
	if p.scaledAt.After(last) {
		last = p.scaledAt
	}
	idle := time.Since(last) >= after && p.busy == 0
	scaled := p.scaled
	p.mu.Unlock()
	if !idle {
		return false
	}
	busy := slices.ContainsFunc(ws, func(w *worker) bool {
		return w.status.Running > 0 || w.status.Exchanges > 0 || time.Duration(w.status.IdleSeconds*float64(time.Second)) < after
	})
	if busy || (len(ws) == 0 && scaled == 0) {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, p.opts.StartTimeout)
	defer cancel()
	err := p.opts.Compute.Scale(ctx, 0)
	p.metrics.compute("stop", err)
	if err != nil {
		p.log.Warn("could not stop idle workers", "err", err)
		return false
	}
	p.log.Info("stopped idle workers", "idle", after)
	p.mu.Lock()
	p.scaled, p.workers, p.refreshed, p.retired = 0, nil, time.Time{}, nil
	p.mu.Unlock()
	return true
}

// retireSettle is how long a worker retired is left before Compute stops
// it: long enough for Kubernetes to find it not ready (its readiness probe
// fails three times 2 s apart), so that scaling the Deployment down
// removes it and no other.
var retireSettle = 15 * time.Second

// retireGiveUp is how long a worker retired that Compute has not stopped,
// as while the workers kept changing, is left before it takes tasks again.
var retireGiveUp = 3 * time.Minute

// shrink stops workers alone while others work, keeping those busy (a task
// running, or one within idleAfter) and Warm more: of the workers ws that
// answered, it retires the idle ones past those, which then take no more
// tasks and are not ready, and once they have been retired retireSettle,
// has Compute stop them (Shrinker). Kubernetes, scaling the Deployment
// down from as many pods as answered, removes the pods that are not ready
// first; EC2 stops their instances. It retires only a worker whose read
// cache goes with it, or that was purged of what erasure requests deleted
// as far as the coordinator knows: one whose cache outlives it and that
// has not purged blocks requests until it comes back, which it would not
// for a while (see package erasure). Every worker says how long it has been
// idle, for any coordinator, so a worker another coordinator uses is busy.
func (p *pool) shrink(ctx context.Context, ws []*worker) {
	shrinker, ok := p.opts.Compute.(Shrinker)
	if !ok || p.opts.Warm < 0 {
		return
	}
	select {
	case p.retirement <- struct{}{}:
		defer func() { <-p.retirement }()
	case <-ctx.Done():
		return
	}
	if len(ws) == 0 {
		p.mu.Lock()
		clear(p.retired)
		p.mu.Unlock()
		return
	}
	after := p.idleAfter()
	now := time.Now()
	var erased int64
	if p.erased != nil {
		erased = p.erased()
	}
	p.mu.Lock()
	if p.retired == nil {
		p.retired = map[string]time.Time{}
	}
	var settled []RetiredWorker
	var idle []*worker
	var stale []string
	busy := 0
	seen := make(map[string]bool, len(ws))
	for _, w := range ws {
		seen[w.addr] = true
		st := w.status
		if !st.Retiring {
			delete(p.retired, w.addr)
		}
		switch at, mine := p.retired[w.addr]; {
		case st.Retiring && mine && now.Sub(at) >= retireGiveUp:
			stale = append(stale, w.addr)
		case st.Running > 0 || st.Exchanges > 0:
			busy++
		case st.Retiring && mine && now.Sub(at) >= retireSettle:
			settled = append(settled, RetiredWorker{Addr: w.addr, ID: st.ID, Instance: st.Instance})
		case st.Retiring:
		case time.Duration(st.IdleSeconds*float64(time.Second)) < after:
			busy++
		case st.Cache != "" && (!strings.Contains(st.Cache, "/kept/") || st.Erased >= erased):
			idle = append(idle, w)
		default:
			// A cache that outlives it, not purged: kept up, as if busy.
			busy++
		}
	}
	for addr := range p.retired {
		if !seen[addr] {
			delete(p.retired, addr)
		}
	}
	p.mu.Unlock()
	for _, addr := range stale {
		if _, err := p.retire(ctx, addr, false); err == nil {
			p.log.Info("took back a retired worker that was not stopped", "worker", addr)
			p.mu.Lock()
			delete(p.retired, addr)
			p.mu.Unlock()
		}
	}
	if busy == 0 {
		// All idle: stopIdle stops them together, once this coordinator
		// has not used them for idleAfter either.
		return
	}
	// Confirm admission is still closed on each selected process and it
	// holds no work or exchanges. A missing status is not evidence of idle.
	settled = slices.DeleteFunc(settled, func(r RetiredWorker) bool {
		st, err := p.status(ctx, r.Addr)
		return err != nil || !st.Retiring || st.Running != 0 || st.Exchanges != 0 ||
			strings.Contains(st.Cache, "/kept/") && st.Erased < erased
	})
	if len(settled) > 0 {
		switch stopped, err := shrinker.Shrink(ctx, settled, len(ws)); {
		case err != nil:
			p.log.Warn("could not stop idle workers", "workers", len(settled), "err", err)
			p.metrics.compute("stop", err)
		case stopped:
			p.log.Info("stopped idle workers while others work", "workers", len(settled), "running", len(ws))
			p.metrics.compute("stop", nil)
			p.mu.Lock()
			for _, r := range settled {
				delete(p.retired, r.Addr)
			}
			p.mu.Unlock()
		}
	}
	// The warm ones are the least idle; the others retire.
	slices.SortFunc(idle, func(a, b *worker) int { return cmp.Compare(a.status.IdleSeconds, b.status.IdleSeconds) })
	for _, w := range idle[min(p.opts.Warm, len(idle)):] {
		if _, err := p.setRetirement(ctx, w.addr, retireRequest{Retire: true, Boot: w.status.Boot, Generation: w.status.Generation}); err != nil {
			p.log.Warn("could not retire an idle worker", "worker", w.addr, "err", err)
			continue
		}
		p.mu.Lock()
		p.retired[w.addr] = now
		p.mu.Unlock()
	}
}

// unretire takes back up to n workers this pool retired that still answer,
// and returns how many it took back.
func (p *pool) unretire(ctx context.Context, n int) int {
	select {
	case p.retirement <- struct{}{}:
		defer func() { <-p.retirement }()
	case <-ctx.Done():
		return 0
	}
	p.mu.Lock()
	var addrs []string
	for addr := range p.retired {
		addrs = append(addrs, addr)
	}
	p.mu.Unlock()
	slices.Sort(addrs)
	back := 0
	for _, addr := range addrs {
		if back == n {
			break
		}
		st, err := p.retire(ctx, addr, false)
		switch {
		case err == nil && !st.Retiring:
			back++
			p.mu.Lock()
			delete(p.retired, addr)
			p.mu.Unlock()
		case err != nil && ctx.Err() == nil:
			p.mu.Lock()
			delete(p.retired, addr)
			p.mu.Unlock()
		}
	}
	return back
}

// retire retires the worker at addr, or takes it back, and returns its
// status after.
func (p *pool) retire(ctx context.Context, addr string, retire bool) (workerStatus, error) {
	return p.setRetirement(ctx, addr, retireRequest{Retire: retire})
}

func (p *pool) setRetirement(ctx context.Context, addr string, request retireRequest) (workerStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	var st workerStatus
	body, err := json.Marshal(request)
	if err != nil {
		return st, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+retirePath, bytes.NewReader(body))
	if err != nil {
		return st, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		return st, fmt.Errorf("worker answered %s", resp.Status)
	}
	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

// ParseAddresses splits a comma-separated list of worker addresses,
// adding the default port where one is missing.
func ParseAddresses(s string, defaultPort string) ([]string, error) {
	var out []string
	for _, a := range strings.Split(s, ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(a); err != nil {
			a = net.JoinHostPort(a, defaultPort)
			if _, _, err := net.SplitHostPort(a); err != nil {
				return nil, fmt.Errorf("worker address %q: %w", a, err)
			}
		}
		out = append(out, a)
	}
	return out, nil
}

// StartStop adapts a compute driver that only starts and stops all
// workers, such as a group of virtual machines.
type StartStop struct {
	Start, Stop func(ctx context.Context) error
}

// Scale starts the workers for n > 0 and stops them for n = 0.
func (s StartStop) Scale(ctx context.Context, n int) error {
	if n > 0 {
		return s.Start(ctx)
	}
	return s.Stop(ctx)
}
