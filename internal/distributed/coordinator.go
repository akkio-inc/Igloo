package distributed

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"maps"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/duckdb/duckdb-go/v2"
	"golang.org/x/sync/errgroup"

	"github.com/akkio-inc/igloo/internal/prices"
)

// Mode says when a session's statements run distributed: auto (when Igloo
// judges it worth it), on (whenever a statement can, for testing and
// benchmarks) or off.
type Mode string

const (
	ModeAuto Mode = "auto"
	ModeOn   Mode = "on"
	ModeOff  Mode = "off"
	// ModeOnRunning is on for users other than admins: whenever a statement
	// can, but only on workers already running and on no more of them than
	// the automatic decision would use, so that no user can start workers
	// or occupy them all at will.
	ModeOnRunning Mode = "on, running workers only"
)

// ParseMode parses a mode.
func ParseMode(s string) (Mode, bool) {
	switch m := Mode(strings.ToLower(strings.TrimSpace(s))); m {
	case ModeAuto, ModeOn, ModeOff:
		return m, true
	}
	return "", false
}

// When a part of a statement is worth considering for workers, in auto
// mode: when the coordinator would take a few seconds to read the table it
// would divide, cold, at its threads a core (see coldRateAt), whether the
// workers run or are stopped. The estimates then decide (see choose),
// counting stopped workers' start (see fleet), and the statement's history
// what it took on one machine. Workers stopped were once considered only
// for parts of a minute's reading and their start, about 20 GB: a report
// that took 1,798 s on one machine at ten times the data, its largest
// table 6.2 GB, stayed there again, with workers stopped, though they had
// taken 362 s.
const (
	warmSeconds = 4
	// bytesPerWorker is how much of the divided table each worker should
	// get at least; smaller statements use fewer workers.
	bytesPerWorker = 1 << 30
	// defaultBroadcast caps what every worker reads in full when workers'
	// memory is not known yet.
	defaultBroadcast = 1 << 30
	// maxAttempts is how often a task is tried, on different workers.
	maxAttempts = 3
	// maxThrottled is how often a task that object storage turned away
	// is run again, after throttleWait, three times as long each time.
	maxThrottled = 4
	// maxCacheRaces is how often a task whose read of a worker's read
	// cache raced another is run again, at once, on the next worker.
	maxCacheRaces = 3
)

// Options configures a coordinator.
type Options struct {
	Source  Source
	Pool    PoolOptions
	Secret  string
	Version string
	// TempDir holds partial results while the final query reads them. It
	// must be a directory DuckDB may read: the server's spill directory.
	TempDir string
	// Warehouse is the warehouse root, with a trailing slash. Partitioned
	// joins exchange rows under it.
	Warehouse string
	// Cores are the coordinator's cores, and Threads its DuckDB threads,
	// for estimating how long a statement would take on it; zero cores
	// means those Go may use (runtime.GOMAXPROCS), zero threads one a
	// core.
	Cores   int
	Threads int
	Metrics *Metrics
	// MaxSpoolBytes bounds what a statement's partial results may take on
	// the coordinator's disk; past it, the statement runs on the
	// coordinator instead. Zero means a quarter of the room free there as
	// the statement starts, and at least 1 GiB (see spoolLimit).
	MaxSpoolBytes int64
	// MemoryBytes is the coordinator's DuckDB memory limit, for estimating
	// whether a statement fits it (see choose); zero for unknown.
	MemoryBytes int64
	// ErasureNow, if set, stands for the clock in what erasure requests say, in
	// tests (see WorkerErasure.Now).
	ErasureNow func() time.Time
	// NoWorkerWrites keeps workers from writing tables' files: the
	// coordinator writes every table (IGLOO_WORKER_WRITES=off).
	NoWorkerWrites bool
	// MinWorkerWrite is the fewest bytes of files, as a statement's plan
	// estimates, that workers write rather than the coordinator; zero is
	// defaultMinWorkerWrite, less than zero none.
	MinWorkerWrite int64
	// WriteCredentials, if set, makes credentials that reach the files under
	// dir, an attempt of a task's directory, and nothing else, for the attempt
	// that writes them; it fails where it cannot, when workers use their own
	// identity.
	WriteCredentials func(ctx context.Context, dir string) (*WriteCredentials, error)
	// Threshold is how long a statement must take on one machine before
	// auto mode runs it on workers, unless it would run short of memory.
	// Zero means DefaultThreshold.
	Threshold time.Duration
	// Storage is the warehouse's object storage, where the coordinator
	// removes exchanges (see sweep).
	Storage Storage
	// LocalExchanges makes workers write exchanges to their own disks,
	// where their room allows, rather than to object storage
	// (IGLOO_EXCHANGES=local; see localx.go).
	LocalExchanges bool
	// AutoExchanges makes workers write exchanges to their own disks when
	// every worker a statement runs on reports room there and runs outside
	// Kubernetes, and to object storage otherwise (IGLOO_EXCHANGES=auto;
	// see localFor).
	AutoExchanges bool
	// WorkerPrice is what a worker costs an hour, for weighing how many a
	// statement runs on (see fleet.go); zero for unknown. Price is what this
	// replica's machine costs an hour (IGLOO_PRICE_PER_HOUR), which a
	// statement on workers keeps busy as long as it runs; zero for unknown,
	// when it is taken to go with its cores.
	WorkerPrice float64
	Price       float64
	// Large, with addresses, is the compute pool's large worker, which a
	// statement may run on alone (see fleet.go): where it is and how to
	// start it, its MaxWorkers taken as 1. LargeCores and LargeMemory are
	// its cores and DuckDB memory limit, for estimates until it has
	// answered, and LargePrice what it costs an hour, zero for unknown.
	Large       PoolOptions
	LargeCores  int
	LargeMemory int64
	LargePrice  float64
	// WorkerInstanceType and LargeInstanceType are the workers' and the
	// large worker's instance types, WorkerSpot and LargeSpot whether they
	// run on Spot capacity, and Region their region: where a price is not
	// set, the list price of such a machine stands for it (package prices),
	// and of what the workers themselves report where these are empty.
	WorkerInstanceType, LargeInstanceType string
	WorkerSpot, LargeSpot                 bool
	Region                                string
}

// Coordinator splits statements into parts that workers run.
type Coordinator struct {
	opts Options
	pool *pool
	// large is the large worker's, nil without one.
	large *pool
	// erased is the latest deletion of erasure requests it knows of, in
	// Unix nanoseconds, which statements' tasks carry (see erasure.go).
	erased atomic.Int64
	// ledger is where WatchErasures reads requests' deletions, for ErasedNow.
	ledger atomic.Pointer[ErasureLedger]
	// writeDeniedUntil is when workers may be asked to write tables' files
	// again after one was refused (see noteWriteDenied), in Unix nanoseconds.
	writeDeniedUntil atomic.Int64
	// maxBroadcast, if set, overrides what every worker may read in full,
	// for tests.
	maxBroadcast int64
	// aggregation, if set, overrides how aggregations complete their
	// groups, for tests (see planOptions); bitmaps, if set, whether
	// count(DISTINCT) combines roaring bitmaps.
	aggregation string
	// partialRows, if set, overrides whether stages write partial results a
	// row at a time, for tests (see planOptions).
	partialRows string
	bitmaps     *bool
	parser      *parser
	// aggs are the aggregate functions statements may call: the parser's,
	// and once a session has listed them, its extensions' (see
	// aggregates), under aggsMu.
	aggsMu         sync.Mutex
	aggs           map[string]bool
	aggsListed     bool
	dir            string
	releaseScratch func() error
	log            *slog.Logger
	stop           context.CancelFunc
	// background are the pool's checks and the sweeps, until stop.
	background sync.WaitGroup
	// history is what statements took before, for auto mode (see choose).
	history *history
	// outcomes are how relations of uncertain size came out (see probe.go).
	outcomes *outcomes
	// shapes are the plans statements' shapes got, and the shapes whose
	// planning ran past its budget (see budget.go).
	shapes planShapes
	// memory corrects the working sets DuckDB's plans give by what
	// statements were seen holding (see ObservePeak).
	memory memoryScale
	// learned are the rows completed statements' operators made, and plans
	// the plans of the statements estimated, by plan key, to learn from when
	// they complete (see ObserveOperators).
	learned *learned
	plans   *recentPlans

	// running are the statements whose exchanges are in use, by ID, which
	// sweeps leave (see hold); heartbeat is how often they write under
	// them.
	runningMu sync.Mutex
	running   map[string]bool
	heartbeat time.Duration
	// removals remove statements' exchanges in the background until
	// removeCtx is done.
	removals       sync.WaitGroup
	removeCtx      context.Context
	cancelRemovals context.CancelFunc
}

// NewCoordinator returns a coordinator for the workers opts.Pool names.
func NewCoordinator(opts Options, log *slog.Logger) (*Coordinator, error) {
	t, err := newTransport(opts.Secret)
	if err != nil {
		return nil, err
	}
	if opts.TempDir == "" {
		return nil, errors.New("distributed execution needs IGLOO_DUCKDB_TEMP_DIR for partial results")
	}
	if len(opts.Pool.Addresses) == 0 {
		return nil, errors.New("no worker addresses")
	}
	if opts.Storage == nil {
		return nil, errors.New("distributed execution needs the warehouse's storage for exchanges")
	}
	if opts.Cores <= 0 {
		opts.Cores = runtime.GOMAXPROCS(0)
	}
	p, err := newParser()
	if err != nil {
		return nil, err
	}
	aggs := map[string]bool{}
	rows, err := p.db.Query(AggregatesQuery)
	if err != nil {
		return nil, errors.Join(err, p.close())
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close() //nolint:errcheck
			return nil, errors.Join(err, p.close())
		}
		aggs[name] = true
	}
	if err := rows.Close(); err != nil {
		return nil, errors.Join(err, p.close())
	}
	dir, releaseScratch, err := claimScratch(filepath.Join(opts.TempDir, "igloo-distributed"))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("create directory for partial results: %w", err), p.close())
	}
	log = log.With("component", "distributed")
	ctx, stop := context.WithCancel(context.Background())
	removeCtx, cancelRemovals := context.WithCancel(context.Background())
	co := &Coordinator{
		opts: opts, parser: p, aggs: aggs, dir: dir, releaseScratch: releaseScratch, log: log, stop: stop,
		pool: newPool(opts.Pool, t, opts.Version, opts.Metrics, log), history: newHistory(), outcomes: &outcomes{byKey: map[string]outcome{}},
		running: map[string]bool{}, heartbeat: heartbeatEvery, removeCtx: removeCtx, cancelRemovals: cancelRemovals,
		learned: newLearned(), plans: newRecentPlans(),
	}
	if len(opts.Large.Addresses) > 0 {
		lo := opts.Large
		lo.MaxWorkers = 1
		// Its own metrics would take the workers' gauges over.
		co.large = newPool(lo, t, opts.Version, nil, log.With("worker", "large"))
		co.background.Go(func() { co.large.run(ctx) })
	}
	// Workers whose caches outlive them are stopped alone only once purged
	// of what erasure requests deleted (see pool.shrink).
	co.pool.erased = co.erased.Load
	if co.large != nil {
		co.large.erased = co.erased.Load
	}
	co.background.Go(func() { co.pool.run(ctx) })
	co.background.Go(func() { co.sweepLoop(ctx) })
	return co, nil
}

// Close stops the coordinator's background work. It waits closeGrace for
// the removal of exchanges, which sweeps finish otherwise.
func (co *Coordinator) Close() error {
	co.stop()
	co.background.Wait()
	removed := make(chan struct{})
	go func() {
		co.removals.Wait()
		close(removed)
	}()
	select {
	case <-removed:
	case <-time.After(closeGrace):
		co.cancelRemovals()
		<-removed
	}
	co.cancelRemovals()
	return errors.Join(co.parser.close(), co.releaseScratch())
}

// Table returns a catalog table as recently loaded (see Source.Table), its
// nested columns' types printed as DuckDB prints them.
func (co *Coordinator) Table(ctx context.Context, schema, name string) (*Table, error) {
	t, err := co.opts.Source.Table(ctx, schema, name)
	if err != nil || t == nil {
		return t, err
	}
	for i, c := range t.Columns {
		if c.Nested == nil {
			continue
		}
		typ, err := co.parser.typeName(c.Type)
		if err != nil {
			if t.Unsupported == "" {
				t.Unsupported = fmt.Sprintf("column %s has type %s", c.Name, c.Type)
			}
			continue
		}
		t.Columns[i].Type = typ
	}
	return t, nil
}

// Metrics returns the coordinator's metrics, which may be nil.
func (co *Coordinator) Metrics() *Metrics { return co.opts.Metrics }

// WorkerMemory returns how many workers a statement would run on and the
// smallest memory limit among them, zero if unknown: those running, or,
// when none are and Compute may start some, as many as it may start, with
// the memory those that ran last had (as plan takes them).
func (co *Coordinator) WorkerMemory(ctx context.Context) (workers int, memory int64) {
	if ws := co.pool.known(ctx); len(ws) > 0 {
		return len(ws), smallestMemory(ws)
	}
	if co.pool.canStart() {
		return co.opts.Pool.MaxWorkers, co.pool.lastMemory()
	}
	return 0, 0
}

// Workers returns the number of workers that answered the last check.
func (co *Coordinator) Workers(ctx context.Context) int { return len(co.pool.ready(ctx)) }

// Plan decides whether a statement runs distributed and, if so, how. query
// is the statement as the session prepared it. An error for which
// IsUnsupported is true means it runs on the coordinator as usual.
//
// Every SELECT comes here, so deciding is cheap: workers are known from the
// last background check, and tables' sizes may be up to a minute old.
// Execute reads the tables' current snapshots.
func (co *Coordinator) Plan(ctx context.Context, query string, env Env, mode Mode) (*Plan, error) {
	plan, d, err := co.plan(ctx, query, env, mode, false, nil)
	if err != nil {
		return nil, err
	}
	if !d.onWorkers {
		u := &errUnsupported{reason: "auto mode chose one machine: " + d.reason, key: plan.Key, tookOnWorkers: d.tookOnWorkers}
		if d.e.workers > 0 && !math.IsInf(d.e.onWorkers, 1) {
			u.oneMachine, u.onWorkers = d.e.oneMachine, d.e.onWorkers
		}
		return nil, u
	}
	plan.placement = d.placement()
	if plan.writes {
		plan.placement += "; its tasks write the table's files"
	}
	return plan, nil
}

// placement describes where the decision runs a statement and why, for
// the query history (see Plan.Placement).
func (d *decision) placement() string {
	switch {
	case !d.onWorkers:
		return "this replica: " + d.reason
	case d.forced:
		return "workers: " + d.reason
	}
	where := fmt.Sprintf("%d workers", d.e.workers)
	if d.e.large {
		where = LargePlacement
	}
	if d.e.fleet == "" {
		return where + ": " + d.reason
	}
	return where + ": " + d.reason + "; " + d.e.fleet
}

// LargePlacement begins the placement of a statement that ran on the large
// worker (Plan.Placement), as the query history records it.
const LargePlacement = "the large worker"

// OnLarge reports whether a placement the query history recorded is the
// large worker's, for Run.Large.
func OnLarge(placement string) bool { return strings.HasPrefix(placement, LargePlacement) }

// decision is where a statement runs and why, with the estimates that
// decided it.
type decision struct {
	onWorkers bool
	reason    string
	e         estimate
	ws        []*worker
	// tookOnWorkers is what the statement's last run on workers took, when
	// auto mode tries it on one machine after only such runs (see
	// LocalBudget).
	tookOnWorkers float64
	// forced says the session's mode, not auto mode, decided.
	forced bool
	// writes says the plan's tasks write the table it fills.
	writes bool
}

// plan plans query as Plan does, and says where it runs: on workers unless
// auto mode chooses one machine. A dry run, as EXPLAIN DISTRIBUTED's,
// leaves the history and the log alone. sizes are relations' sizes
// measured before (see Execute).
func (co *Coordinator) plan(ctx context.Context, query string, env Env, mode Mode, dry bool, sizes map[string]knownSize) (*Plan, *decision, error) {
	// Both plans describe the statement's parts once (see describeCache).
	ctx = withDescribes(ctx)
	plan, d, err := co.planOn(ctx, query, env, mode, dry, sizes, nil)
	if err != nil || !d.onWorkers || !d.e.large {
		return plan, d, err
	}
	// The large worker holds what a small one could not, so the statement
	// is planned again for it alone: fewer of its tables partitioned, fewer
	// exchanges.
	return co.planOn(ctx, query, env, mode, dry, sizes, d)
}

// planOn plans query as plan does: for the workers of the fleet, and then
// auto mode decides where it runs; or, with onLarge, the decision of a
// plan for the fleet that chose the large worker, for the large worker
// alone, as decided.
func (co *Coordinator) planOn(ctx context.Context, query string, env Env, mode Mode, dry bool, sizes map[string]knownSize, onLarge *decision) (*Plan, *decision, error) {
	if mode == ModeOff {
		return nil, nil, unsupported("distributed execution is off for this session")
	}
	opts := planOptions{force: mode == ModeOn || mode == ModeOnRunning, now: time.Now(), maxBroadcast: defaultBroadcast}
	p := co.pool
	if onLarge != nil {
		p = co.large
	}
	ws := p.known(ctx)
	cores := max(co.opts.Cores, 1)
	rate := int64(float64(cores) * coldRateAt(float64(max(co.opts.Threads, cores))/float64(cores)))
	switch {
	case mode == ModeOnRunning && len(ws) == 0:
		return nil, nil, unsupported("no workers are running, and only admins may start them at will")
	case len(ws) > 0:
		opts.minBytes = rate * warmSeconds
		if mem := smallestMemory(ws); mem > 0 {
			// Data files are compressed several times over, and hash tables
			// take more room than the values they hold.
			opts.maxBroadcast = mem / 8
		}
	case p.canStart():
		opts.minBytes = rate * warmSeconds
		// The workers it would start are those that ran before: a table
		// of 1.8 GB that workers of 24 GiB read in full would otherwise be
		// held to defaultBroadcast while they are stopped.
		mem := p.lastMemory()
		if onLarge != nil && mem == 0 {
			mem = co.opts.LargeMemory
		}
		if mem > 0 {
			opts.maxBroadcast = mem / 8
		}
	default:
		return nil, nil, unsupported("no workers are running")
	}
	if co.maxBroadcast > 0 {
		opts.maxBroadcast = co.maxBroadcast
	}
	opts.aggregation, opts.partials = co.aggregation, co.partialRows
	opts.bitmaps = co.bitmapsOn(ctx, env)
	fills, fill := env.(Fills)
	opts.writes = fill && fills.Fill() && fills.FillWrites() && co.workersMayWrite()
	// What a fill costs is in its rows, which no size of its tables says: a copy of
	// 205 MB of a table, each row's text repeated 400 times, writes 65 GB.
	opts.fill = fill && fills.Fill()
	opts.sizes, opts.taskMemory, opts.workers = sizes, taskMemory(ws), len(ws)
	if sizes == nil {
		// Relations measured large lately are planned as such at once.
		opts.large = co.outcomes.large(time.Now())
	}
	stmt, err := co.parser.parse(query)
	if err != nil {
		if IsUnsupported(err) {
			return nil, nil, err
		}
		return nil, nil, unsupported("%v", err)
	}
	// Auto mode stops planning a statement planning does not get on with
	// (see budget.go); forced runs, EXPLAIN DISTRIBUTED and a plan again
	// with relations' sizes plan for as long as planning takes.
	shape := ""
	if mode == ModeAuto && !dry && sizes == nil && onLarge == nil {
		shape = planKey(stmt, nil, rewriteMark(env))
		if u := co.staysHere(shape, env, len(ws)); u != nil {
			return nil, nil, u
		}
	}
	ctx = withDescribes(ctx)
	values, err := co.computedValues(ctx, env, stmt)
	if err != nil {
		return nil, nil, err
	}
	opts.values = valueNames(values)
	pl := newPlanner(ctx, env, co.parser, co.aggregates(ctx, env), opts)
	pl.describes = describesOf(ctx)
	var limits planLimits
	if shape != "" {
		limits = autoLimits(co.expectedLocal(pl, stmt, shape))
	}
	pctx, stop := limitPlanning(ctx, pl, limits)
	defer stop()
	pl.ctx = pctx
	plan, err := pl.plan(stmt)
	co.logPlanning(pl, plan, err, limits)
	if err != nil && ctx.Err() != nil {
		// Canceled or past its deadline while it planned, as when the
		// session could not describe a part in time: the statement ends,
		// rather than run on one machine for a reason it does not have.
		return nil, nil, context.Cause(ctx)
	}
	if err != nil && pctx.Err() != nil {
		why, _ := pl.stalled.Load().(string)
		err = unsupported("%s", why)
	}
	if err != nil {
		var u *errUnsupported
		if len(ws) == 0 && errors.As(err, &u) {
			// Not that they are stopped, but why the statement would not run
			// on them if they ran.
			err = &errUnsupported{reason: "workers are stopped; " + u.reason, key: u.key}
		}
		return nil, nil, err
	}
	plan.force, plan.mayStart = opts.force, mode != ModeOnRunning
	keyed := stmt
	if len(values) > 0 {
		// The coordinator's part reads the subqueries themselves, and the
		// statement is known by them, not by the variables.
		plan.values, plan.valueEnv = values, env.(ValueEnv)
		plan.final = restoreValues(clone(plan.final), values).(node)
		keyed = restoreValues(clone(stmt), values).(node)
	}
	plan.Key = planKey(keyed, plan.Stages, rewriteMark(env))
	if fe, ok := env.(Fills); ok && fe.Fill() {
		// A fill's runs time its write too: apart from reads of its query.
		plan.Key += "-fill"
	}
	if shape != "" {
		co.shapes.planned(shape, plan.Key)
	}
	plan.replan = func(sizes map[string]knownSize) (*Plan, error) {
		// Planned as the statement was, whatever auto mode would choose
		// now: it runs on workers already.
		p, _, err := co.planOn(ctx, query, env, mode, true, sizes, onLarge)
		if err == nil {
			p.Key = plan.Key
		}
		return p, err
	}
	if onLarge != nil {
		// Decided already, by the plan for the fleet.
		plan.writes = onLarge.writes && slices.ContainsFunc(plan.Stages, func(s *Stage) bool { return s.writeSQL != "" })
		plan.workers, plan.large, plan.shortOfMemory, plan.farBeyond = 1, true, onLarge.e.memory, onLarge.e.farBeyond
		return plan, &decision{onWorkers: true, reason: onLarge.reason, e: onLarge.e, ws: ws, tookOnWorkers: onLarge.tookOnWorkers}, nil
	}
	m := machine{cores: co.opts.Cores, threads: co.opts.Threads, memory: co.opts.MemoryBytes}
	if fe, ok := env.(Footprints); ok {
		m.allocated, m.ranHere = fe.Footprint()
	}
	others := 0
	if le, ok := env.(Loads); ok && mode == ModeAuto {
		others = le.Others()
	}
	// The large worker only where auto mode decides: forced statements run
	// on the fleet.
	f := co.fleet(ctx, ws, plan.mayStart, mode == ModeAuto)
	x := planFeatures(plan.Stages)
	r, found := co.history.get(plan.Key)
	x.fill = fill && fills.Fill()
	if mode == ModeAuto || x.fill {
		// The working set by DuckDB's plan of the statement, as the
		// session plans it, read once for a statement run again; a forced
		// fill's too, for whether this replica could write it after its
		// workers (see Plan.FitsHere).
		p, ok := co.planSet(ctx, env, query, plan.Key, plan.Stages, r)
		if ok && !dry && r.planSet != p.set {
			co.history.update(plan.Key, func(r *runs) {
				r.planSet, r.planBytes, r.planWork, r.planKeeps, r.planFields, r.planSorted = p.set, p.bytes, p.work, p.keeps, p.fields, p.sorted
				r.planJoins, r.planRows, r.planWidth = p.joins, p.rows, p.width
			})
		}
		x.planSet, x.planParts, x.planned = p.set*co.memory.scale(), p.parts, ok
		if ok && r.peak > 0 {
			// What it held here before, measured (see ObservePeak).
			x.planSet = r.peak
		}
		x.planBytes, x.planWork, x.planKeeps = p.bytes, p.work, p.keeps
		x.planFields, x.planSorted, x.planJoins, x.planRows = p.fields, p.sorted*co.memory.scale(), p.joins, p.rows
		x.planWidth = p.width
	}
	if x.fill && !dry && !(x.planned && x.planKeeps <= aggregateKeeps) {
		// What its rows take, which their types do not say (see rowBytes).
		x.fillWidth = co.fillWidth(ctx, env, query)
	}
	// Workers write the rows where their tasks hold them and there are
	// enough to be worth their files.
	x.workersWrite = opts.writes && slices.ContainsFunc(plan.Stages, func(s *Stage) bool { return s.writeSQL != "" }) &&
		(opts.force || x.fillOut() >= co.minWorkerWrite())
	if x.workersWrite && !dry {
		parts := co.fillPartitions(ctx, env, query, x)
		plan.writeParts, x.writeParts = int64(parts), parts
		plan.writeUnsorted = parts > 0 && !x.sortFits(f)
		if mode == ModeAuto && !co.partitionFilesFit(parts, x, f) {
			x.workersWrite = false
		}
	}
	if x.fill && !x.writeFits(f) {
		// Rows as wide as these are more than a task of theirs holds, in a file
		// of the table's or of its results; this replica, if it has the room.
		x.workersWrite = false
		if mode == ModeAuto && co.opts.MemoryBytes >= f.memory {
			return nil, nil, unsupported("its rows take about %d KB each, more than a task on a worker of %d MiB holds", int64(x.rowBytes())>>10, f.memory>>20)
		}
	}
	plan.writes = x.workersWrite
	if opts.force && x.fill && !plan.writes {
		co.log.Info("workers will not write a forced statement's table; this replica writes it", "reason", noWriteReason(fill && fills.FillWrites(), co.workersMayWrite(), plan.Stages, x, f))
	}
	e := x.estimate(m, f)
	e.others = others
	if found {
		r = comparable(r, m.memory, co.pool.lastMemory(), co.largeMemory())
		found = r.local > 0 || r.dist > 0 || r.large > 0 || r.outOfMemory || r.guarded || !r.explored.IsZero()
		// How many workers, or the large worker, by what it took on each
		// before (see correct).
		e.pick(r, f)
		// What it took on the way chosen, if it ran so, stands for its
		// runs on workers; otherwise its last run on the fleet does.
		switch t := r.fleets[fleetBucket(e.workers)]; {
		case e.large && r.large > 0:
			r.dist, r.distWorkers = r.large, 1
		case !e.large && t > 0:
			r.dist, r.distWorkers = t, e.workers
		}
		if e.picked.failed {
			// It failed there lately: as long as that run, and its run again.
			r.dist, r.distWorkers = e.picked.seconds, e.workers
		}
	}
	plan.workers, plan.large = e.workers, e.large
	plan.shortOfMemory, plan.farBeyond = e.memory || found && r.outOfMemory, e.farBeyond
	plan.writeBeyond = m.memory > 0 && x.writeHeld(max(m.threads, m.cores)) > memoryShare*float64(m.memory)
	d := &decision{onWorkers: true, reason: "distributed_execution is " + string(mode), e: e, ws: ws, forced: mode != ModeAuto, writes: plan.writes}
	if mode != ModeAuto {
		return plan, d, nil
	}
	now := time.Now()
	if r.local == 0 {
		if took, _, ok := localRun(env); ok {
			r.local, found = took.Seconds(), true
		}
	}
	if found && r.exchangeBytes > 0 && m.memory > 0 {
		r.heavy = float64(heldFactor*r.exchangeBytes) > memoryShare*float64(m.memory)
	}
	onWorkers, explore, reason := choose(e, r, found, cmp.Or(co.opts.Threshold, DefaultThreshold), now)
	if len(ws) == 0 {
		reason = "workers are stopped; " + reason
	}
	tryFleet := false
	if onWorkers && !explore && found && !dry {
		// A number of workers it has not run on, estimated near the
		// fastest it ran on, once a day.
		if o, ok := exploreFleet(e.options, e.picked, r, now); ok {
			e.fleet = fmt.Sprintf("%s once, to measure it, at %.0f s as its runs correct the estimate; otherwise %s", o, o.seconds, e.fleet)
			e.workers, e.large, e.onWorkers = o.workers, o.large, o.estimate
			plan.workers, plan.large = o.workers, o.large
			tryFleet = true
		}
	}
	d.onWorkers, d.reason = onWorkers, reason
	if !onWorkers && explore && found && r.dist > 0 && r.local == 0 {
		// Tried here after runs on workers only: a run here may take as
		// long as they took before the guard runs it there again, however
		// short one machine's estimate (see LocalBudget).
		d.tookOnWorkers = r.dist
	}
	if dry {
		return plan, d, nil
	}
	where := "one machine"
	if onWorkers {
		where = "workers"
	}
	co.log.Info("chose where a statement runs", "on", where, "reason", reason, "key", plan.Key,
		"one_machine_seconds", math.Round(e.oneMachine), "workers_seconds", math.Round(e.onWorkers), "workers", e.workers, "large", e.large,
		"fleet", e.fleet, "levels", e.levels, "stages", e.stages, "bytes", e.bytes, "local_bytes", e.localBytes, "exchanged", e.exchanged, "rows", e.rows,
		"short_of_memory", e.memory, "spills", e.spills, "spill_factor", math.Round(e.local.factor*10)/10, "working_set", int64(e.local.set),
		"measured_exchanged", r.exchangeBytes, "measured_rows", r.exchangeRows, "measured_fanout", math.Round(r.fanout*10)/10)
	if explore {
		co.history.update(plan.Key, func(r *runs) { r.explored = now })
	}
	if tryFleet {
		co.history.update(plan.Key, func(r *runs) { r.fleetExplored = now })
	}
	return plan, d, nil
}

// AggregatesQuery lists a DuckDB's aggregate functions, in lower case, for
// Env.Aggregates.
const AggregatesQuery = `SELECT DISTINCT lower(function_name) FROM duckdb_functions() WHERE function_type = 'aggregate'`

// aggregates returns the names of the aggregate functions statements may
// call: those of the parser's DuckDB, and the first time a session lists
// its own, those of the extensions it loaded, which the parser does not
// load (rb's rb_agg and rb_or_agg, spatial's, datasketches'). The planner
// takes a call of any other function for a scalar one: a GROUP BY around
// rb_agg(member) was refused ("column member is neither grouped nor
// aggregated"), and around more of a statement the rows were exchanged
// whole rather than as partial aggregates. Every session of the server
// loads the same extensions, at startup, so one session's list serves.
func (co *Coordinator) aggregates(ctx context.Context, env Env) map[string]bool {
	co.aggsMu.Lock()
	defer co.aggsMu.Unlock()
	if co.aggsListed {
		return co.aggs
	}
	names, err := env.Aggregates(ctx)
	if err != nil {
		if ctx.Err() == nil {
			co.log.Warn("could not list the session's aggregate functions", "err", err)
		}
		return co.aggs
	}
	aggs := maps.Clone(co.aggs)
	for _, name := range names {
		aggs[strings.ToLower(name)] = true
	}
	co.aggs, co.aggsListed = aggs, true
	return aggs
}

// fleet describes the workers for an estimate: ws, those that answer, and
// as many more as Compute may start if mayStart; and with large, the large
// worker, if it runs or may be started and its size is known.
func (co *Coordinator) fleet(ctx context.Context, ws []*worker, mayStart, large bool) fleet {
	f := fleet{cores: co.opts.Cores, running: len(ws), most: len(ws), memory: smallestMemory(ws),
		price:        co.price(co.opts.WorkerPrice, co.opts.WorkerInstanceType, co.opts.WorkerSpot, ws),
		replicaPrice: co.opts.Price, replicaCores: co.opts.Cores, alone: co.pool.stopsAlone()}
	for i, w := range ws {
		if i == 0 || w.status.Cores > f.cores {
			f.cores, f.threads = w.status.Cores, w.status.Threads
		}
	}
	if f.memory == 0 {
		f.memory = co.pool.lastMemory()
	}
	if mayStart && co.pool.canStart() {
		f.most = max(f.most, co.opts.Pool.MaxWorkers)
		f.start, f.tail = co.pool.startEstimate(), co.pool.idleAfter()
	}
	if large && mayStart {
		if l, ok := co.largeWorker(ctx); ok {
			f.large = &l
		}
	}
	return f
}

// planSet is what DuckDB's plan of a statement, query, of stages, as env's
// session plans it, says one machine does with it (see planOf), with what
// statements before it made (see learned), or what r, its runs, found it to
// be before; ok is false where the session cannot plan it or the plan says
// too little. Its parts are what the plan's operators hold, when it was
// read now; the plan is kept by key, its plan key, to learn from when it
// completes (see ObserveOperators).
func (co *Coordinator) planSet(ctx context.Context, env Env, query, key string, stages []*Stage, r runs) (planEstimate, bool) {
	if r.planSet > 0 {
		return planEstimate{set: r.planSet, bytes: r.planBytes, work: r.planWork, keeps: r.planKeeps, fields: r.planFields, sorted: r.planSorted,
			joins: r.planJoins, rows: r.planRows, width: r.planWidth}, true
	}
	ex, can := env.(Explainer)
	if !can {
		return planEstimate{}, false
	}
	plan, err := ex.Explain(ctx, query)
	var p planEstimate
	if err == nil {
		co.listFiles(ctx, stages)
		st := newPlanStats(stages, max(co.opts.Threads, co.opts.Cores))
		st.learned = co.learned
		co.plans.put(key, plan, st)
		p, err = planOf(plan, st)
	}
	if err != nil {
		co.log.Debug("no working set from DuckDB's plan; estimating it from what the stages read", "err", err)
		return planEstimate{}, false
	}
	return p, true
}

// listFiles lists the data files of the tables stages read, which the
// source keeps for each snapshot, for the statistics their manifests give
// the estimate of a statement's working set (Table.Bounds and ColumnBytes):
// a statement planned on workers lists them anyway before it runs (see
// preflight). A table that cannot be listed is estimated without them.
func (co *Coordinator) listFiles(ctx context.Context, stages []*Stage) {
	if co.opts.Source == nil {
		return
	}
	seen := map[*Table]bool{}
	for _, s := range stages {
		for _, in := range s.Inputs {
			if t := in.Table; t != nil && !seen[t] && t.Bounds == nil && t.ColumnBytes == nil {
				seen[t] = true
				_, _ = co.opts.Source.Files(ctx, t)
			}
		}
	}
}

// largeWorker describes the large worker for an estimate, as it answered
// or, stopped, as Options say; ok is false without one that runs or may be
// started, or whose size is not known.
func (co *Coordinator) largeWorker(ctx context.Context) (largeWorker, bool) {
	if co.large == nil {
		return largeWorker{}, false
	}
	ws := co.large.known(ctx)
	l := largeWorker{cores: co.opts.LargeCores, memory: co.largeMemory(), price: co.price(co.opts.LargePrice, co.opts.LargeInstanceType, co.opts.LargeSpot, ws),
		start: co.large.startEstimate(), tail: co.large.idleAfter()}
	if len(ws) > 0 {
		st := ws[0].status
		l.running, l.cores, l.threads, l.memory = true, st.Cores, st.Threads, st.MemoryBytes
	} else if !co.large.canStart() {
		return largeWorker{}, false
	}
	return l, l.cores > 0 && l.memory > 0
}

// price is what a worker costs an hour: set, if set; else the list price
// of the instance type typ, on Spot if spot (package prices); else that of
// the machine the first of ws that says reports; zero for unknown.
func (co *Coordinator) price(set float64, typ string, spot bool, ws []*worker) float64 {
	if set > 0 {
		return set
	}
	region := co.opts.Region
	if typ == "" {
		for _, w := range ws {
			if w.status.InstanceType != "" {
				typ, spot, region = w.status.InstanceType, w.status.Spot, cmp.Or(region, w.status.Region)
				break
			}
		}
	}
	p, _ := prices.Hourly(typ, region, spot)
	return p
}

// largeMemory is the large worker's memory limit, as it last answered or
// as Options say; zero without one.
func (co *Coordinator) largeMemory() int64 {
	if co.large == nil {
		return 0
	}
	return cmp.Or(co.large.lastMemory(), co.opts.LargeMemory)
}

// Execution is a statement whose distributed parts have run.
type Execution struct {
	// SQL is the rest of the statement, which reads the parts' combined
	// results; the session runs it, with the statement's parameters.
	SQL string
	// Workers is how many workers ran tasks, and Large says the large
	// worker did.
	Workers int
	Large   bool
	// Stages is how many stages ran, and Exchanges how many exchanges they
	// wrote, rows that later stages read.
	Stages, Exchanges int
	// Probes say what the relations of uncertain size measured, and how
	// the statement read them (see runProbing).
	Probes []string
	// Received is how many bytes of partial results the coordinator
	// received, which its part of the statement reads.
	Received int64

	dir string
	// exchanges describes what the statement's exchanges held, for tests'
	// failures and debug logs.
	exchanges string
	// merged are the merges SQL reads as views (see Merged).
	merged []*MergedView
	// wrote says the tasks wrote the statement's rows, written the files of
	// their winning attempts (see writes.go); erased is the latest deletion
	// of erasure requests known when it began.
	wrote   bool
	written []WrittenFile
	erased  int64
	co      *Coordinator
}

// MergedView is sorted rows merged as they are read (see mergeOrdered),
// which the execution's SQL reads through MergedFunction: the session runs
// SQL, prepared and run, under a context that holds them (WithMerged).
type MergedView struct {
	Reader array.RecordReader
}

// Merged returns the merges SQL reads, which the context SQL runs under
// must hold (see WithMerged).
func (e *Execution) Merged() []*MergedView { return e.merged }

// Close removes the partial results. Call it once SQL has run.
func (e *Execution) Close() {
	if e == nil {
		return
	}
	for _, m := range e.merged {
		m.Reader.Release()
	}
	e.merged = nil
	if e.dir != "" {
		_ = os.RemoveAll(e.dir)
	}
}

// ErrNoWorkers means no worker could run the statement's parts.
var ErrNoWorkers = errors.New("no workers available")

// memoryRetries is how many times a statement whose task ran out of memory
// on a worker runs again in smaller tasks before it fails.
const memoryRetries = 2

// maxRetryPartitions caps the partitions a statement's exchanges get when
// it runs again because a task over one partition ran out of memory (see
// retryPartitions); workers keep as many files open (see writePartitions).
const maxRetryPartitions = 4 * maxPartitions

// retryPartitions returns the partitions a statement's exchanges get when
// it runs again after a task that read one partition of them ran out of
// memory, parts the partitions it had, rows the most rows such an exchange
// held, on workers workers. Smaller tasks divide what tasks read of a
// table and group fewer partitions to a task, but a task over one
// partition reads it all again: at a hundred times the data, a report's
// tasks over one partition of 52.5 million rows of four lists of strings
// ran out of memory on every attempt at 202 partitions, until it ran out
// of time. So the partitions grow fourfold, up to maxRetryPartitions, but
// to no more than leave each writer, about one a worker, files of
// minPartitionRows of the rows the exchange held.
func retryPartitions(parts int, rows int64, workers int) int {
	next := min(4*parts, maxRetryPartitions)
	if floor := int(rows / (int64(max(workers, 1)) * minPartitionRows)); floor < next {
		next = max(floor, min(2*parts, maxPartitions), parts)
	}
	return next
}

// retryShape returns the partitions a statement's exchanges get, and the
// workers' slots each of its tasks takes (taskRequest.Slots), when it runs
// again after a task ran out of memory on a worker, of workers whose
// fewest slots are most; parts and slots are what it ran with, one is set
// when the task read one partition, and writers says how many partitions
// the tasks that write exchanges have memory for at a number of slots a
// task (see writerPartitions). Smaller tasks get twice the partitions, or
// for a task over one partition retryPartitions; but no more than their
// writers have memory for, which at a hundred times the data held a
// report's partitions where they were after its first run again, so that
// it ran again over the same partitions and ran out of memory the same
// way. A task over one partition whose partitions
// cannot double so takes twice the slots instead, up to all of a worker's,
// which gives it, and the writers, twice the memory: fewer tasks run at
// once.
func retryShape(parts, slots int, one *onePartition, workers, most int, writers func(slots int) int) (int, int) {
	want := min(2*parts, maxPartitions)
	if one != nil {
		want = retryPartitions(parts, one.rows, workers)
	}
	fit := func(slots int) int {
		if n := writers(slots); n > 0 {
			return min(want, max(n, workers, parts))
		}
		return want
	}
	next := fit(slots)
	if one != nil && next < 2*parts && slots < most {
		slots = min(2*slots, most)
		next = fit(slots)
	}
	return next, slots
}

// minSlots is the fewest slots of the workers ws (see taskSlots).
func minSlots(ws []*worker) int {
	n := 0
	for _, w := range ws {
		s := w.status.Slots
		if s <= 0 {
			s = taskSlots(w.status.Cores, w.status.MemoryBytes)
		}
		if n == 0 || s < n {
			n = s
		}
	}
	return max(n, 1)
}

// SetMaxBroadcast overrides what every worker may read in full, for tests of
// packages that plan statements of small tables as of large ones.
func (co *Coordinator) SetMaxBroadcast(n int64) { co.maxBroadcast = n }

// Keep keeps the workers from stopping as idle until release is called:
// the server holds them while a statement that ran tasks runs, on the
// coordinator too, and while one auto mode chose to run there runs, for
// the guard, which runs it on them. The large worker is not kept so:
// nothing runs on it but what Execute runs there, which holds it.
func (co *Coordinator) Keep() (release func()) { return co.pool.keep() }

// Setting is a session setting a statement runs with.
type Setting = setting

// Execute runs a plan's jobs on workers, with the session's values of
// SettingNames. An error that is not a *duckdb.Error from the data, nor the
// context's, means the statement should run on the coordinator instead.
func (co *Coordinator) Execute(ctx context.Context, plan *Plan, settings []Setting) (*Execution, error) {
	start := time.Now()
	p := co.pool
	if plan.large && co.large != nil {
		p = co.large
	}
	defer p.keep()()
	// Its tasks carry the latest deletion of erasure requests known before
	// it reads the tables' snapshots (see erasure.go).
	erased := co.erased.Load()
	ex := &Execution{dir: filepath.Join(co.dir, newID()), erased: erased, co: co}
	if err := os.MkdirAll(ex.dir, 0o700); err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			ex.Close()
		}
	}()
	qid := filepath.Base(ex.dir)

	// The values the stages read, computed before any worker starts, as a
	// value too large for them keeps the statement here.
	var vars []variable
	var err error
	if len(plan.values) > 0 {
		vid := qid + "-values"
		root := shuffleRoot(co.opts.Warehouse, vid)
		release := co.hold(vid, root)
		defer func() {
			release()
			co.removeLater(vid, root)
		}()
		if vars, err = plan.compute(ctx, co.opts.Storage, root); err != nil {
			return nil, err
		}
	}

	// As many workers as auto mode chose (see pick), or the large worker
	// alone, or every worker when an admin forces it. Forced by anyone
	// else, only workers already running, and no more than auto mode would
	// use. Of more running, those with the fewest tasks: the others serve
	// other statements, or stop when idle.
	want := max(1, plan.workers)
	var ws []*worker
	if plan.mayStart {
		if plan.force && p == co.pool {
			want = max(want, co.opts.Pool.MaxWorkers)
		}
		ws, err = p.ensure(ctx, want, true)
		if plan.force && p == co.pool {
			want = max(want, len(ws))
		}
	} else {
		ws = p.ready(ctx)
	}
	if err != nil || len(ws) == 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.Join(ErrNoWorkers, err)
	}
	ws = leastBusy(ws, want)
	p.touch()
	limit := co.spoolLimit()
	target := plan.target
	if target != nil {
		// Before the query runs, as a write refused would show only after.
		if err := co.probeWrite(ctx, ws, target, qid, erased); err != nil {
			return nil, err
		}
	}

	snapshots, files, err := co.preflight(ctx, plan)
	if err != nil {
		return nil, err
	}

	loaded := time.Since(start)
	var cleanups []func()
	defer func() {
		for _, f := range cleanups {
			f()
		}
	}()
	parts := exchangePartitions(plan.Stages, ws, len(ws), uploadBytes(co.opts.Warehouse))
	local := co.localFor(ws)
	if slices.ContainsFunc(plan.Stages, func(s *Stage) bool { return s.Out != nil }) {
		co.opts.Metrics.exchanged(local)
	}
	var run *execution
	planned := plan
	// Plans made again with relations' sizes are read as this one is.
	stream := plan.streamMerged
	// smaller counts the runs again in smaller tasks, slots are the
	// workers' slots each task takes (see retryShape), and lostOnce says
	// the statement ran again without a worker lost with exchanges on its
	// disk.
	smaller, slots, lostOnce := 0, 1, false
	for attempt := 0; ; attempt++ {
		// Each attempt's tasks and exchanges are its own, so that what a
		// canceled task of the last one still writes is not read; with
		// exchanges on workers' disks, a failed attempt's are removed before
		// the next runs, so that they do not take its room there.
		mark := len(cleanups)
		dropAttempt := func() {
			if !local {
				// Object storage has room: they go at the end, as ever.
				return
			}
			for _, f := range cleanups[mark:] {
				f()
			}
			cleanups = cleanups[:mark]
		}
		aqid := qid
		if attempt > 0 {
			aqid += "-" + strconv.Itoa(attempt)
		}
		newRun := func(id string) *execution {
			r := &execution{
				co: co, qid: id, dir: ex.dir, ws: ws, files: files, settings: settings, variables: vars, force: planned.force,
				sp: &spool{limit: limit}, parts: parts, smaller: smaller, slots: slots, roots: spreadRoots(co.opts.Warehouse, id), local: local, erased: erased,
				exchanges: map[int]*exchangeRun{}, results: map[int]*jobResult{}, used: map[string]bool{}, target: target,
				places: newPlaces(ws, slots),
			}
			// The exchanges are read only by the stages: once they have run,
			// the statement's rows need not wait for their removal.
			release := co.hold(id, r.roots...)
			releaseLocal := func() {}
			if local {
				releaseLocal = co.holdLocal(id, r.ws)
			}
			cleanups = append(cleanups, func() {
				r.stopWatching()
				release()
				releaseLocal()
				co.removeLater(id, r.roots...)
				if local {
					co.removeLocalLater(id, r.workers())
				}
			})
			return r
		}
		var err error
		if len(planned.uncertain) > 0 {
			ex.Probes = nil
		}
		run, plan, err = co.runProbing(ctx, planned, newRun(aqid), newRun, func(stages []*Stage) error {
			if err := co.loadMore(ctx, stages, snapshots, files); err != nil {
				return err
			}
			return checkVersions(plan.versions, snapshots)
		}, &ex.Probes)
		if err == nil {
			co.observeExchanges(plan.Key, run, plan.Stages)
			break
		}
		if OutOfMemory(err) && ctx.Err() == nil && attempt < memoryRetries {
			// Smaller tasks: twice the partitions, each task's share of a
			// divided table halved, and half the memory to group
			// partitions in (see groups).
			var one *onePartition
			errors.As(err, &one)
			stages, upload := planned.Stages, uploadBytes(co.opts.Warehouse)
			next, nextSlots := retryShape(parts, slots, one, len(ws), minSlots(ws), func(slots int) int {
				return writerPartitions(stages, ws, upload, slots)
			})
			co.log.Warn("a task ran out of memory on a worker; running the statement's parts again in smaller tasks",
				"query", qid, "attempt", attempt+1, "partitions", next, "task_slots", nextSlots, "one_partition", one != nil, "err", err)
			parts, slots = next, nextSlots
			smaller++
			dropAttempt()
			if len(plan.uncertain) == 0 {
				// Its relations measured, the plan made with their sizes
				// runs again, rather than measuring them again.
				planned = plan
			}
			continue
		}
		var lost *lostError
		if errors.As(err, &lost) && ctx.Err() == nil && !lostOnce && co.confirmLost(ctx, ws, lost.worker) {
			// What the lost worker wrote to its disk is gone, and readers
			// cannot have it: the statement's parts run again, once, on the
			// other workers.
			rest := slices.DeleteFunc(slices.Clone(ws), func(w *worker) bool { return w.addr == lost.worker || run.wentWithout(w.addr) })
			if len(rest) > 0 && len(rest) < len(ws) {
				co.log.Warn("a worker holding exchanged rows on its disk was lost; running the statement's parts again without it",
					"query", qid, "attempt", attempt+1, "worker", lost.worker, "err", err)
				co.pool.markDown(lost.worker)
				ws, lostOnce = rest, true
				dropAttempt()
				if len(plan.uncertain) == 0 {
					planned = plan
				}
				continue
			}
		}
		if WriteDenied(err) {
			co.noteWriteDenied(err)
		}
		switch {
		case ctx.Err() != nil:
			co.opts.Metrics.query("canceled", start)
			return nil, ctx.Err()
		case dataError(err):
			co.opts.Metrics.query("error", start)
		case OutOfMemory(err):
			co.opts.Metrics.query("out_of_memory", start)
		case BitmapMemory(err):
			co.opts.Metrics.query("bitmap_memory", start)
		}
		return nil, err
	}

	ex.wrote = target != nil && slices.ContainsFunc(plan.Stages, func(s *Stage) bool { return s.writeSQL != "" })
	if ex.wrote {
		ex.written = run.written
	} else {
		final := clone(plan.final).(node)
		co.mergeOrdered(ctx, final, plan.Stages, run, settings, ex.dir, qid, stream)
		for _, s := range plan.Stages {
			if s.Out != nil {
				continue
			}
			if m := run.results[s.ID].merged; m != nil {
				ex.merged = append(ex.merged, m)
			}
			ref, err := co.partials(run.results[s.ID])
			if err != nil {
				return nil, err
			}
			replaced := false
			rewrite(final, func(n node) (node, bool) {
				if isStageRef(n) && str(n["table_name"]) == s.placeholder {
					replaced = true
					return clone(ref).(node), true
				}
				return nil, false
			})
			if !replaced {
				return nil, fmt.Errorf("stage %d has no place in the statement", s.ID)
			}
		}
		if err := co.pin(final, plan.pins, snapshots); err != nil {
			return nil, err
		}
		if ex.SQL, err = co.parser.print(final); err != nil {
			return nil, err
		}
	}
	for _, x := range run.overfull() {
		co.log.Warn("an exchange has more files than its tasks times its partitions", "query", qid, "exchange", x)
	}
	ex.Workers, ex.Large = len(run.used), p == co.large
	ex.Stages, ex.Exchanges = len(plan.Stages), len(run.exchanges)
	ex.Received = run.sp.used.Load()
	ex.exchanges = run.describe()
	p.touch()
	co.log.Debug("ran a statement's parts", "query", qid, "stages", len(plan.Stages), "workers", ex.Workers, "exchanges", ex.exchanges,
		"received_bytes", ex.Received, "local", strings.Join(plan.local, "; "),
		"snapshots_seconds", loaded.Seconds(), "seconds", time.Since(start).Seconds())
	co.opts.Metrics.query("ok", start)
	ok = true
	return ex, nil
}

// leastBusy returns n of ws, those running the fewest tasks at their last
// check, the first by ID on a tie, ordered by ID.
func leastBusy(ws []*worker, n int) []*worker {
	ws = slices.Clone(ws)
	slices.SortFunc(ws, func(a, b *worker) int {
		return cmp.Or(cmp.Compare(a.status.Running, b.status.Running), strings.Compare(a.status.ID, b.status.ID))
	})
	ws = ws[:min(n, len(ws))]
	slices.SortFunc(ws, func(a, b *worker) int { return strings.Compare(a.status.ID, b.status.ID) })
	return ws
}

// checkVersions checks that the snapshots loaded for workers are those the
// statement pins tables to (see pinVersion). One that is not, as when a
// commit landed after the statement was prepared, keeps the statement on
// one machine, which reads the pinned snapshot itself.
func checkVersions(versions map[string]int64, tables map[string]*Table) error {
	for key, n := range versions {
		t, ok := tables[key]
		if ok && (!t.Versioned || t.Snapshot != n) {
			return unsupported("it reads %s at snapshot %d, where workers would read %d", t, n, t.Snapshot)
		}
	}
	return nil
}

// load brings every table the stages read to its current snapshot and lists
// its data files, once per table: the tables and their files, by key. The
// tables are all collected before any listing starts, so that nothing but
// its listing writes a table's files, however many inputs read it.
func (co *Coordinator) load(ctx context.Context, stages []*Stage) (map[string]*Table, map[string][]File, error) {
	tables := map[string]*Table{}
	for _, s := range stages {
		for _, in := range s.Inputs {
			if t := in.Table; t != nil && tables[t.key()] == nil {
				tables[t.key()] = t
			}
		}
	}
	files := make(map[string][]File, len(tables))
	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	for key, t := range tables {
		g.Go(func() error {
			if err := co.opts.Source.Refresh(gctx, t); err != nil {
				return err
			}
			fs, err := co.opts.Source.Files(gctx, t)
			if err != nil {
				return err
			}
			mu.Lock()
			files[key] = fs
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, nil, err
	}
	return tables, files, nil
}

// preflight loads each table plan's stages read, its current snapshot and
// its files, once per statement, so that the statement sees every commit
// made before it, and checks what keeps the statement here before any task
// runs: a table pinned to a snapshot that is no longer its current one,
// and one the coordinator's part reads that has none yet. Explain does the
// same, so that it says what running the statement would do.
func (co *Coordinator) preflight(ctx context.Context, plan *Plan) (map[string]*Table, map[string][]File, error) {
	snapshots, files, err := co.load(ctx, plan.Stages)
	if err != nil {
		return nil, nil, err
	}
	if err := checkVersions(plan.versions, snapshots); err != nil {
		return nil, nil, err
	}
	for _, key := range plan.pins {
		if t := snapshots[key]; t.Versioned && t.Snapshot == 0 {
			// No snapshot to read it at: it is empty, but a commit could
			// fill it before the coordinator's part reads it.
			return nil, nil, unsupported("table %s has no snapshot yet", t)
		}
	}
	return snapshots, files, nil
}

// loadMore loads, as load does, the tables stages read that tables and
// files do not hold yet, into them.
func (co *Coordinator) loadMore(ctx context.Context, stages []*Stage, tables map[string]*Table, files map[string][]File) error {
	var missing []*Stage
	for _, s := range stages {
		if slices.ContainsFunc(s.Inputs, func(in Input) bool { return in.Table != nil && tables[in.Table.key()] == nil }) {
			missing = append(missing, s)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	more, moreFiles, err := co.load(ctx, missing)
	if err != nil {
		return err
	}
	for k, t := range more {
		if tables[k] == nil {
			tables[k], files[k] = t, moreFiles[k]
		}
	}
	return nil
}

// pin points the coordinator's own reads, in final, of tables the jobs
// read at the snapshots the workers read (AT (VERSION => ...)): a commit
// made while the workers ran, by Igloo or another engine, adding rows or
// delete files or changing the schema, is not seen by either part.
func (co *Coordinator) pin(final node, pins map[string]string, tables map[string]*Table) error {
	if len(pins) == 0 {
		return nil
	}
	var err error
	rewrite(final, func(n node) (node, bool) {
		if err != nil || str(n["type"]) != "BASE_TABLE" {
			return nil, false
		}
		key, ok := pins[strings.ToLower(strings.Join(tableParts(n), "\x00"))]
		if !ok {
			return nil, false
		}
		t := tables[key]
		if t == nil || !t.Versioned {
			// A table without snapshots, as in tests: nothing to pin.
			return nil, false
		}
		tmpl, perr := co.parser.parse(fmt.Sprintf("SELECT 1 FROM t AT (VERSION => %d)", t.Snapshot))
		if perr != nil {
			err = perr
			return nil, false
		}
		n["at_clause"] = child(child(tmpl, "from_table"), "at_clause")
		return n, true
	})
	return err
}

// rowCount adds up the files' record counts.
func rowCount(fs []File) int64 {
	var n int64
	for _, f := range fs {
		n += f.Rows
	}
	return n
}

func paths(fs []File) []string {
	out := make([]string, len(fs))
	for i, f := range fs {
		out[i] = f.Path
	}
	return out
}

// assign divides files among workers by size. Each file goes to the worker
// that ranks highest for it (rendezvous hashing on the file's path and the
// worker's ID) unless that worker already has more than its share, so
// repeated statements send the same files to the same workers, whose read
// caches then hold them. A table with no files still gets one share, so
// the fragment runs once, over nothing.
func assign(files []File, ws []*worker) [][]File {
	shares := make([][]File, len(ws))
	if len(files) == 0 {
		return shares[:1]
	}
	var total int64
	for _, f := range files {
		total += max(f.Size, 1)
	}
	limit := total/int64(len(ws)) + total/int64(4*len(ws)) + 1
	sorted := slices.Clone(files)
	slices.SortStableFunc(sorted, func(a, b File) int {
		if a.Size != b.Size {
			if a.Size > b.Size {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Path, b.Path)
	})
	load := make([]int64, len(ws))
	for _, f := range sorted {
		best, bestScore := -1, uint64(0)
		least := 0
		for i, w := range ws {
			if load[i] < load[least] {
				least = i
			}
			if load[i]+max(f.Size, 1) > limit {
				continue
			}
			h := fnv.New64a()
			_, _ = h.Write([]byte(f.Path))
			_, _ = h.Write([]byte{0})
			_, _ = h.Write([]byte(w.status.ID))
			if s := h.Sum64(); best < 0 || s > bestScore {
				best, bestScore = i, s
			}
		}
		if best < 0 {
			best = least
		}
		shares[best] = append(shares[best], f)
		load[best] += max(f.Size, 1)
	}
	// Workers left without files do nothing.
	out := shares[:0]
	for _, s := range shares {
		if len(s) > 0 {
			out = append(out, s)
		}
	}
	return out
}

// dispatch runs a task, first on worker first (an index into ws), then on
// other workers if that one cannot be reached or stops answering. It
// returns the worker that ran it. A worker that answers with an error ran
// the task and is healthy, and another would answer the same: the error
// ends the job, without setting anyone's worker aside, and the statement
// runs on the coordinator unless the error is in its data. Two errors are
// not the task's: object storage turning its requests away for now, past
// DuckDB's retries (see storageRetries), which runs it again in a while,
// on the next worker, up to maxThrottled times; and a read of the worker's
// read cache racing another over a block's file (see cacheRaceError),
// which runs it again at once, on the next worker, up to maxCacheRaces
// times: a statement on the large worker alone failed for that, and ran
// on the coordinator for want of it. The result goes to path,
// within sp; a shuffle task writes each attempt to a directory of its own,
// so the files of a failed attempt are never read.
func (co *Coordinator) dispatch(ctx context.Context, task *taskRequest, ws []*worker, first int, path string, sp *spool) (*worker, *taskResult, error) {
	var last error
	// tried counts the workers tried; runs, every attempt, which names its
	// output; passed, the workers passed over.
	tried, throttles, races, passed := 0, 0, 0, 0
	for runs := 0; tried < min(maxAttempts, len(ws)); runs++ {
		w := ws[(first+tried+throttles+races+passed)%len(ws)]
		if passed < len(ws)-1 && co.pool.isDown(w.addr) {
			// Set aside since the statement began, as a worker another task
			// found hung is: while others remain, the task goes to them
			// rather than wait to find it hung again.
			passed++
			continue
		}
		t := *task
		// Each round's attempts have names of their own, as those before may have
		// left files.
		attempt := strconv.Itoa(task.round*roundAttempts + runs)
		if t.Shuffle != "" {
			t.Shuffle += "/a" + attempt
		}
		if t.Local != "" {
			t.Local += "/a" + attempt
		}
		if t.Write != nil {
			wr := *t.Write
			wr.Dir += "/a" + attempt
			wr.Credentials = co.writeCredentials(ctx, wr.Dir)
			t.Write = &wr
		}
		t.Worker = w.addr
		body, err := json.Marshal(&t)
		if err != nil {
			return nil, nil, err
		}
		head, err := co.fetch(ctx, w, body, path, sp)
		if err == nil {
			co.opts.Metrics.task("ok")
			if t.Write != nil {
				head.attempt = t.Write.Dir
			} else if t.Shuffle != "" {
				head.shuffleAttempt = "a" + attempt
			}
			return w, head, nil
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if IsUnsupported(err) {
			// Every worker would refuse it.
			return nil, nil, err
		}
		var th *throttledError
		if errors.As(err, &th) && throttles < maxThrottled {
			wait := throttleBackoff(throttles)
			throttles++
			co.opts.Metrics.task("throttled")
			co.log.Warn("object storage turned a task's requests away; running it again in a while", "query", task.Query,
				"task", task.Task, "worker", w.addr, "retry", throttles, "wait_seconds", wait.Seconds(), "err", err)
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-time.After(wait):
			}
			continue
		}
		var cr *cacheRaceError
		if errors.As(err, &cr) && races < maxCacheRaces {
			races++
			co.opts.Metrics.task("cache_race")
			co.log.Warn("a task's read of a worker's read cache raced another; running it again", "query", task.Query,
				"task", task.Task, "worker", w.addr, "retry", races, "err", err)
			continue
		}
		var te *transportError
		if !errors.As(err, &te) {
			co.opts.Metrics.task("failed")
			return nil, nil, err
		}
		if task.splittable && len(ws) > 2 {
			// Its caller runs it as smaller tasks on the others (see repair.go).
			co.opts.Metrics.task("lost")
			co.pool.markDown(w.addr)
			return nil, nil, &taskLostError{worker: w.addr, err: err}
		}
		tried++
		co.log.Warn("task failed on a worker; trying another", "query", task.Query, "task", task.Task, "worker", w.addr, "err", err)
		co.opts.Metrics.task("retried")
		co.pool.markDown(w.addr)
		last = err
	}
	co.opts.Metrics.task("failed")
	return nil, nil, fmt.Errorf("task %d failed on every worker tried: %w", task.Task, last)
}

// roundAttempts is how many attempts of a task's a round numbers (see repair.go), more
// than dispatch makes.
const roundAttempts = 100

// throttleWait is the wait before a task object storage turned away runs
// again the first time; a variable for tests.
var throttleWait = 2 * time.Second

// throttleBackoff is the wait before the nth+1 run of a task object
// storage turned away: throttleWait, three times as long each time, from
// half to one and a half times that, so that tasks turned away together do
// not come back together (2, 6, 18, 54 s on average).
func throttleBackoff(n int) time.Duration {
	d := throttleWait
	for range n {
		d *= 3
	}
	return d/2 + time.Duration(mrand.Int64N(int64(d)))
}

// transportError is a worker that could not be reached, broke off its
// answer or failed as a server (HTTP 5xx), rather than one that ran a task
// and answered with its error.
type transportError struct{ err error }

func (e *transportError) Error() string { return e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

// hungError is a worker that stopped answering while it ran a task.
type hungError struct {
	worker string
	err    error
}

func (e *hungError) Error() string {
	return fmt.Sprintf("worker %s stopped answering while it ran the task (%d status checks in a row: %v)", e.worker, taskCheckMisses, e.err)
}

// fetch sends a task to a worker and writes its result to path, within sp.
// A worker that stops answering while it runs the task fails it as one
// that cannot be reached does (see heartbeats), and dispatch runs the task
// on another worker.
func (co *Coordinator) fetch(ctx context.Context, w *worker, body []byte, path string, sp *spool) (*taskResult, error) {
	tctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	lost, why, release := co.pool.beats.watch(w.addr)
	defer release()
	go func() {
		select {
		case <-lost:
			co.log.Warn("a worker stopped answering while it ran a task; running the task elsewhere", "worker", w.addr, "err", why())
			stop(&hungError{worker: w.addr, err: why()})
		case <-tctx.Done():
		}
	}()
	res, err := co.fetchTask(tctx, w, body, path, sp)
	var hung *hungError
	if err != nil && ctx.Err() == nil && errors.As(context.Cause(tctx), &hung) {
		return nil, &transportError{hung}
	}
	return res, err
}

// mostTaskHead bounds the line that heads a task's answer: what it did and the
// files it wrote, of a few hundred bytes each.
const mostTaskHead = 64 << 20

// errHeadTooLong is a worker's answer whose head has no end in sight.
var errHeadTooLong = fmt.Errorf("it is longer than %d bytes", mostTaskHead)

// readHeadLine reads the line that heads a task's answer, up to mostTaskHead.
func readHeadLine(br *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		part, err := br.ReadSlice('\n')
		if len(line)+len(part) > mostTaskHead {
			return nil, errHeadTooLong
		}
		line = append(line, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

// fetchTask monitors response progress independently of worker health.
func (co *Coordinator) fetchTask(ctx context.Context, w *worker, body []byte, path string, sp *spool) (*taskResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+w.addr+tasksPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := co.pool.client.Do(req)
	if err != nil {
		return nil, &transportError{err}
	}
	defer resp.Body.Close() //nolint:errcheck
	// Execution can take arbitrarily long. Once headers arrive the
	// worker has finished computing and must keep sending bytes.
	timeout := stallTimeout
	stall := time.AfterFunc(timeout, cancel)
	defer stall.Stop()
	stream := &bodyReader{r: resp.Body, progress: func() { stall.Reset(timeout) }}
	br := bufio.NewReaderSize(stream, 1<<16)
	if resp.StatusCode >= 500 {
		return nil, &transportError{fmt.Errorf("worker answered %s", resp.Status)}
	}
	if resp.StatusCode != http.StatusOK {
		var res taskResult
		if err := json.NewDecoder(io.LimitReader(br, 1<<20)).Decode(&res); err != nil || res.Error == nil {
			if stream.err != nil {
				return nil, &transportError{stream.err}
			}
			return nil, fmt.Errorf("worker answered %s", resp.Status)
		}
		if res.Error.Unsupported {
			return nil, &errUnsupported{reason: strings.TrimPrefix(res.Error.Message, "cannot distribute: ")}
		}
		if res.Error.Lost != "" {
			return nil, &lostError{worker: res.Error.Lost, err: fmt.Errorf("a task on %s: %s", w.addr, res.Error.Message)}
		}
		if res.Error.Throttled {
			return nil, &throttledError{msg: fmt.Sprintf("a task on %s: %s", w.addr, res.Error.Message)}
		}
		if res.Error.CacheRace {
			return nil, &cacheRaceError{msg: fmt.Sprintf("a task on %s: %s", w.addr, res.Error.Message)}
		}
		if res.Error.WriteDenied {
			return nil, fmt.Errorf("%w: a task on %s: %s", ErrWriteDenied, w.addr, res.Error.Message)
		}
		if res.Error.Erased != 0 {
			// The statement began before an erasure request this worker
			// was purged for: it runs on the coordinator, and the next
			// statements carry the deletion (see erasure.go).
			co.noteErased(res.Error.Erased)
			return nil, &errUnsupported{reason: res.Error.Message, behind: true}
		}
		switch {
		case res.Error.Bitmap:
			// The message keeps the extension's words, which the session
			// recognizes to run the statement again without bitmaps.
			return nil, fmt.Errorf("%w: a task on %s: %s", ErrBitmapMemory, w.addr, res.Error.Message)
		case duckdb.ErrorType(res.Error.Type) == duckdb.ErrorTypeOutOfMemory:
			return nil, fmt.Errorf("%w: a task on %s: %s", ErrWorkerMemory, w.addr, res.Error.Message)
		case res.Error.OutOfMemory:
			return nil, fmt.Errorf("%w: %s, and canceled a task of the statement, which had run the longest there", ErrWorkerMemory, w.addr)
		}
		if res.Error.Type != 0 {
			return nil, &duckdb.Error{Type: duckdb.ErrorType(res.Error.Type), Msg: res.Error.Message}
		}
		return nil, res.Error
	}
	line, err := readHeadLine(br)
	if errors.Is(err, errHeadTooLong) {
		return nil, fmt.Errorf("read result header from %s: %w", w.addr, err)
	}
	if err != nil {
		return nil, &transportError{fmt.Errorf("read result header: %w", err)}
	}
	// A missing or null total must never look like a successful empty
	// write. Unmarshal leaves the sentinel unchanged in both cases.
	head := taskResult{Rows: -1}
	if err := json.Unmarshal(line, &head); err != nil {
		return nil, fmt.Errorf("read result header: %w", err)
	}
	if head.Rows < 0 || head.Error != nil {
		return nil, errors.New("invalid task result header")
	}
	if path == "" {
		// A shuffle task's rows are in object storage.
		return &head, nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	src := &spoolReader{r: br, sp: sp}
	n, err := io.Copy(f, src)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		// The next attempt replaces this destination. Release only this
		// copy's reservation, and only after removing the partial file.
		if removeErr := os.Remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return nil, errors.Join(err, removeErr)
		}
		if sp != nil {
			sp.used.Add(-src.charged)
		}
	}
	switch {
	case err == nil:
	case IsUnsupported(err):
		return nil, err
	case src.err != nil:
		return nil, &transportError{fmt.Errorf("receive result: %w", err)}
	default:
		return nil, fmt.Errorf("receive result: %w", err)
	}
	co.opts.Metrics.receive(n)
	return &head, nil
}

// spool bounds the disk a statement's partial results take on the
// coordinator, where they wait until every worker has answered.
type spool struct {
	limit int64
	used  atomic.Int64
}

// minLocalRoom is the least room for exchanges a worker reports for
// IGLOO_EXCHANGES=auto to have workers write them to their disks; a task
// whose share does not fit writes it to object storage all the same.
const minLocalRoom = 1 << 30

// localFor reports whether workers ws write a statement's exchanges to
// their own disks: always with LocalExchanges; with AutoExchanges, when
// every one reports minLocalRoom for them, which is room in a directory of
// theirs: on Kubernetes the chart's emptyDir, with a part of it set aside for
// them. At ten times the data on 16 workers with NVMe, two reports took 34 and
// 62 s with exchanges on workers' disks, 96 and 205 s through object storage,
// which also turned requests away under the load.
func (co *Coordinator) localFor(ws []*worker) bool {
	if co.opts.LocalExchanges {
		return true
	}
	if !co.opts.AutoExchanges || len(ws) == 0 {
		return false
	}
	for _, w := range ws {
		if w.status.LocalRoom < minLocalRoom {
			return false
		}
	}
	return true
}

// defaultMaxSpool is the least spool of a statement when Options say
// nothing (see spoolLimit).
const defaultMaxSpool = 1 << 30

// spoolLimit is what a statement's partial results may take on the
// coordinator's disk: Options.MaxSpoolBytes, or else a quarter of the room
// free there as it starts, which DuckDB's spilling shares, and at least
// defaultMaxSpool. A report at a hundred times the data sent the
// coordinator its groups, ranked there, past a fixed 1 GiB after 54
// minutes of stages, and then ran on one machine until it timed out.
func (co *Coordinator) spoolLimit() int64 {
	if co.opts.MaxSpoolBytes > 0 {
		return co.opts.MaxSpoolBytes
	}
	free, err := freeSpace(co.dir)
	if err != nil || free/4 < defaultMaxSpool {
		return defaultMaxSpool
	}
	return free / 4
}

// spoolReader reads a worker's result into the spool, and fails, with an
// error that sends the statement back to the coordinator, once the spool
// is full. err is the error reading from the worker, if any.
type spoolReader struct {
	r       io.Reader
	sp      *spool
	charged int64
	err     error
}

func (s *spoolReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		s.err = err
	}
	s.charged += int64(n)
	if s.sp != nil && s.sp.used.Add(int64(n)) > s.sp.limit {
		return n, unsupported("its partial results would take more than %d MiB of the coordinator's disk", s.sp.limit>>20)
	}
	return n, err
}

// partials returns the table reference that reads a job's partial
// results, each column cast back to the type the workers computed.
func (co *Coordinator) partials(r *jobResult) (node, error) {
	cols := make([]string, len(r.columns))
	for i, c := range r.columns {
		cols[i] = quoteIdent(c.Name)
		if _, err := co.parser.expr("CAST(NULL AS " + c.Type + ")"); err == nil {
			cols[i] = "CAST(" + quoteIdent(c.Name) + " AS " + c.Type + ") AS " + quoteIdent(c.Name)
		}
		// Otherwise a type DuckDB prints but cannot read, such as a row's
		// STRUCT(BIGINT, BIGINT), which Parquet keeps as it is.
	}
	var from string
	if r.merged != nil {
		from = MergedFunction + "()"
	} else {
		files := make([]string, len(r.files))
		for i, f := range r.files {
			files[i] = quoteLiteral(f)
		}
		// A merge's files (see mergeSorted) do not say which columns hold NaN.
		from = "read_parquet([" + strings.Join(files, ", ") + "], can_have_nan = true)"
	}
	n, err := co.parser.parse("SELECT * FROM (SELECT " + strings.Join(cols, ", ") + " FROM " + from + ") AS " + partialsAlias)
	if err != nil {
		return nil, err
	}
	return child(n, "from_table"), nil
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
