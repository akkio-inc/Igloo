package distributed

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A statement's working set on one machine, from DuckDB's own plan of it:
// the rows DuckDB estimates each operator that holds rows will hold, at
// the widths of their columns. Joins hold their build sides in hash
// tables, groupings their groups (no more than the distinct counts ANALYZE
// or Iceberg's statistics give their keys allow), distinct aggregates the
// pairs of groups and values, and sorts and windows their inputs. Auto
// mode estimated the working set at six times what the stages feeding
// joins and distinct counts read, compressed, which ran up to fifteen
// times off either way against the scale runs; DuckDB's plan knows which
// side a join builds on, what a filter leaves and how many groups a key
// makes. Where the session cannot say, the old estimate stands.
//
// DuckDB's estimates are corrected where the scale runs found them far
// off (see walk and joinRows). The branches of a UNION run one after
// another where memory is short, and hold no more than the largest of
// them: a report of 16 branches, each joining 400 million rows to 400
// million, was estimated at 793 GB by their sum, and held 33 GB, 14 GB of
// it in hash tables. DuckDB takes a join of rows to keys it knows nothing
// of to keep a fifth of them; joined to an audience of everyone, each of
// 157 million events kept its row. A join to one row, as of a scalar
// subquery's latest version, keeps as a filter by a constant does, where
// DuckDB keeps every row. A cross product with a small source of its own,
// as FLATTEN over a list of six objects becomes, makes a row for each
// pair, where DuckDB counts one. Those took a report's working set for 25
// GB where it held 51 GB in hash tables and spilled 55 GB, and another's
// for 439 GB where it held 9.5 GB.
//
// A UNION's rows are all its branches' rows, though they do not run at
// once, and what its branches' filters keep the most any of them keeps. It
// took its first branch's: of a union of an audience, one version's rows of
// a lookup, and everyone, the audience's hundredth of the rows, so that a
// report joining its events to that union, which held hundreds of
// gigabytes and took 714 s on one machine, was estimated at 5.6 GB and 15
// s, and stayed there.
//
// What the estimates above a report's aggregates rest on are DuckDB's guesses
// at their groups, and each operator's rows are corrected as its inputs' were,
// so errors compound: at a hundred times the data that report, by what it took
// for a join of its metrics to themselves, was estimated at 37.9 TB. So without
// a join's keys' distinct counts it does not multiply the rows of the side with
// more, and a grouping by keys it computes keeps no more than aggregateKeeps of
// its input. Now 4.7 TB, nine tenths of it what its aggregates hold of their
// input, about what a tenth of the data came to.
//
// The plan also says what one machine reads (each table's columns that
// its scans project, once: the read cache serves them again) and the
// core-seconds its operators take, by their rows (see operatorWork).

// Explainer is an Env whose session plans a query as DuckDB would run it
// on this replica: Explain returns DuckDB's EXPLAIN (FORMAT JSON) of query,
// its parameters bound to NULL.
type Explainer interface {
	Explain(ctx context.Context, query string) (string, error)
}

const (
	// hashEntryBytes is what a row of an aggregate's hash table or a sort
	// takes beside its columns: its hash, or its pointer; joinEntryBytes
	// what a row of a join's hash table takes: its hash, the pointer to the
	// next row of its chain, and its slot in the directory, twice as many
	// slots as rows.
	hashEntryBytes = 8
	joinEntryBytes = 20
	// maxBuildWidth bounds the columns a join's build side is taken to
	// keep, of the many its input has.
	maxBuildWidth = 48
	// planExprWidth is the width of a column the plan names by an
	// expression rather than a table's column.
	planExprWidth = 8
	// smallSource is the most rows a side of a cross product without
	// tables of its own may have for the product to count every pair.
	smallSource = 1024
	// unnestValues is how many rows UNNEST makes of a row, where DuckDB counts
	// one and nothing here knows the lists. Lists of 3, 6, 2 and 2 values,
	// FLATTEN's of a report, made more than three of a row, and taking it for one
	// took the working set of a report that counts people distinct over them for
	// half what DuckDB held, 2.9 GB of 5.4 GB; a report's of six objects at 157
	// million events held about what one a row would come to.
	unnestValues = 2
	// A grouping's threads each aggregate what they can in a hash table of a
	// few thousand groups, and past that hand rows on and start anew, keeping
	// what they handed on, not one row a group. So what DuckDB held went by
	// steps, measured on 16 threads, of 16 and of 64 million rows at about 60
	// bytes a row: next to nothing up to 10,000 groups; from 20,000 to 200,000
	// groups, 14 to 20 million rows whatever the input; and from 500,000, 86%
	// of the input and more. groupsInTable, groupRowsAThread and groupRowsAGroup,
	// and groupsKeptWhole, are those steps. A thread's count of groups, as this
	// took before, gave a fifth of what it held at 200,000 groups.
	groupsInTable    = 15_000
	groupRowsAThread = 900_000
	groupRowsAGroup  = 2
	groupsKeptWhole  = 300_000
)

// groupEntries is how many rows a grouping of in rows into groups holds, its
// threads apart before they are merged: see groupsInTable.
func groupEntries(in, groups, threads float64) float64 {
	held := groups * threads
	switch {
	case groups >= groupsKeptWhole:
		held = in
	case groups >= groupsInTable:
		held = threads * (groupRowsAThread + groupRowsAGroup*groups)
	}
	return min(in, held)
}

// heldFactors are how many times the rows and widths an operator holds by
// the plan DuckDB holds at its peak, for its layout: a hash join's
// directory of pointers, sized to a power of two, and its partitions; an
// aggregate's partitions; a window's sort beside its rows. Fitted against
// what DuckDB was seen holding (duckdb_memory(), as the server samples it
// for the query history's peaks) over joins of 4 million rows,
// groupings of 4 to 16 million groups, distinct counts, sorts and windows
// of 16 million rows (see TestWorkingSetCalibration).
// A window over the whole input without an order (OVER ()) buffers its
// rows once.
var heldFactors = map[string]float64{"join": 1.6, "group": 1.65, "distinct": 1.45, "sort": 1.2, "window": 1.65, "constant window": 1.0,
	"materialized": 1.2, "list": 1.0}

// planNode is an operator of DuckDB's EXPLAIN (FORMAT JSON).
type planNode struct {
	Name     string                     `json:"name"`
	Children []*planNode                `json:"children"`
	Extra    map[string]json.RawMessage `json:"extra_info"`
}

// planStats are what the statement's tables say of their columns, by
// lower-case name: their widths in memory, and their distinct counts where
// known; the tables' rows, for scans DuckDB gives no estimate; and the
// machine's threads, each of which aggregates its share of the rows apart
// before they are merged.
type planStats struct {
	width    map[string]float64
	distinct map[string]float64
	// owner is the table of the statement's that has a column, by its
	// lower-case name, where exactly one has it; span how many values its
	// bounds allow it, where they are known (see Table.Bounds), and
	// timestamp the columns that are timestamps.
	owner     map[string]string
	span      map[string]float64
	timestamp map[string]bool
	// bounds are the columns' bounds, as span is of them; date the columns
	// that are dates.
	bounds   map[string][2]float64
	date     map[string]bool
	integral map[string]bool
	tables   []*Table
	threads  int
	// learned are the rows operators made before (see learned), if any;
	// with observe, the plan's estimates are the rows its operators made in
	// a run, and walking it teaches learned.
	learned *learned
	observe bool
	// exact says the plan's estimates are the rows its operators made, as
	// when observing: they are taken as they are.
	exact bool
	// recentPlans keeps a copy of these statistics before planOf runs.
	// Publish the completed profile once so ObservePeak can use it
	// without re-planning or reading file statistics a second time.
	prediction *atomic.Pointer[estimateProfile]
}

// newPlanStats collects the columns of a plan's tables, for a machine of
// threads DuckDB threads.
func newPlanStats(stages []*Stage, threads int) planStats {
	var tables []*Table
	seen := map[*Table]bool{}
	for _, s := range stages {
		for _, in := range s.Inputs {
			if in.Table != nil && !seen[in.Table] {
				seen[in.Table] = true
				tables = append(tables, in.Table)
			}
		}
	}
	st := tableStats(tables, threads)
	st.prediction = new(atomic.Pointer[estimateProfile])
	return st
}

func finite(x float64) bool {
	return !math.IsNaN(x) && !math.IsInf(x, 0)
}

func bounded(x, lo, hi float64) float64 {
	if math.IsNaN(x) {
		return lo
	}
	return max(lo, min(hi, x))
}

func integerType(typ string) bool {
	switch strings.ToUpper(strings.TrimSpace(typ)) {
	case "TINYINT", "UTINYINT", "SMALLINT", "USMALLINT", "INTEGER", "UINTEGER",
		"BIGINT", "UBIGINT", "HUGEINT", "UHUGEINT", "DATE":
		return true
	}
	return false
}

// tableStats collects the columns of tables, for a machine of threads DuckDB
// threads.
func tableStats(tables []*Table, threads int) planStats {
	st := planStats{width: map[string]float64{}, distinct: map[string]float64{}, owner: map[string]string{}, span: map[string]float64{},
		timestamp: map[string]bool{}, bounds: map[string][2]float64{}, date: map[string]bool{}, integral: map[string]bool{}, tables: tables, threads: max(threads, 1)}
	owners := map[string]map[string]bool{}
	for _, t := range tables {
		for _, c := range t.Columns {
			name := strings.ToLower(c.Name)
			if owners[name] == nil {
				owners[name] = map[string]bool{}
				st.integral[name] = integerType(c.Type)
			} else {
				st.integral[name] = st.integral[name] && integerType(c.Type)
			}
			owners[name][t.key()] = true
			st.width[name] = max(st.width[name], memoryBytes(c.Type))
			if b, ok := t.Bounds[name]; ok && b[1] >= b[0] && finite(b[1]-b[0]) {
				st.span[name] = max(st.span[name], b[1]-b[0]+1)
				if old, seen := st.bounds[name]; seen {
					b = [2]float64{min(old[0], b[0]), max(old[1], b[1])}
				}
				st.bounds[name] = b
			}
			switch typ := strings.ToUpper(c.Type); {
			case strings.HasPrefix(typ, "TIMESTAMP"):
				st.timestamp[name] = true
			case typ == "DATE":
				st.date[name] = true
			}
			if n := t.Distinct[name]; n > 0 {
				st.distinct[name] = max(st.distinct[name], float64(n))
			}
		}
	}
	for name, ts := range owners {
		if len(ts) == 1 {
			for t := range ts {
				st.owner[name] = t
			}
		}
	}
	return st
}

// WorkingSet is what a statement holds on one machine whose DuckDB runs
// threads threads, as auto mode estimates it for this replica: from plan,
// DuckDB's EXPLAIN (FORMAT JSON) of the statement, and tables, those it
// reads (see ScanPlan.Tables). ok is false where they cannot say, as for a
// scan of a table not among tables.
func WorkingSet(plan string, tables []*Table, threads int) (bytes int64, ok bool) {
	p, err := planOf(plan, tableStats(tables, threads))
	if err != nil {
		return 0, false
	}
	return int64(p.set), true
}

// memoryBytes guesses how many bytes a value of type typ takes in a hash
// table or sort: strings their 16 bytes and a short heap, nested values
// several of those.
func memoryBytes(typ string) float64 {
	t := strings.ToUpper(strings.TrimSpace(typ))
	switch {
	case strings.HasSuffix(t, "]"), strings.HasPrefix(t, "MAP"), strings.HasPrefix(t, "STRUCT"), strings.HasPrefix(t, "UNION"):
		return 64
	case strings.HasPrefix(t, "VARCHAR"), t == "BLOB":
		return 32
	}
	return max(typeBytes(t), 4)
}

// What a scan's readers hold: each of the threads that read a row group of
// the table at once holds the part of it the columns the scan reads take,
// compressed, about scanChunkShare times over (the chunk as read, its pages
// decoded, the next one read ahead), as the table's data files' statistics
// give their sizes (see Table.ColumnBytes); where they do not, a buffer of
// scanThreadBytes and scanWidthShare of the columns' width a row. A sum of
// a column of a hundred million doubles held 230 MB on 19 threads, of the
// same rows' column of a thousand values 22 MB; a dashboard's tiles, joining
// a few thousand impressions to campaigns and grouping them, held 100 to
// 300 MB, where their hash tables held next to nothing. The table's row
// groups are as many rows as rowGroupRows makes of its bytes. Scans run
// one pipeline at a time, so the largest counts.
const (
	minRowGroup     = 122_880
	vectorRows      = 2048
	bufferBlock     = 256 << 10
	scanChunkShare  = 3.0
	scanThreadBytes = 11 << 20
	scanWidthShare  = 0.135
)

// The number of row groups limits how many readers can work at once.
// Interpolate between the smallest row groups and the size inferred from
// the table's compressed bytes.
func scanLanes(t *Table, cores float64) float64 {
	if t == nil || t.Rows <= 0 {
		return 0
	}
	total := float64(t.Rows)
	small := min(cores, math.Ceil(total/minRowGroup))
	large := min(cores, math.Ceil(total/float64(rowGroupRows(t))))
	return max(1, math.Sqrt(max(1, small)*max(1, large)))
}

// scanBytes returns the larger of compressed read-ahead and the readers'
// decoding buffers, and how much of it is due to those buffers alone.
func scanBytes(t *Table, cols []column, threads int) (float64, float64) {
	if t == nil || t.Rows <= 0 {
		return 0, 0
	}
	rows := float64(rowGroupRows(t))
	total := float64(t.Rows)
	busy := min(float64(threads), math.Ceil(total/rows))
	if compressed, ok := columnsBytes(t, cols); ok {
		physical := busy * scanChunkShare * compressed * min(rows/total, 1)
		perReader := float64(bufferBlock)
		localRows := min(rows, total/max(busy, 1))
		for _, c := range cols {
			decoded := localRows * max(c.width, 4)
			perReader += min(1<<20, max(vectorRows*max(c.width, 4), decoded))
		}
		scratch := min(busy*min(float64(scanThreadBytes), perReader), scanChunkShare*total*width(cols))
		return max(physical, scratch), max(0, scratch-physical)
	}
	return min(busy*(scanThreadBytes+scanWidthShare*min(rows, total)*width(cols)),
		scanChunkShare*total*width(cols)), 0
}

// columnsBytes is what cols take in t's data files, compressed; ok is
// false if one's size is not known.
func columnsBytes(t *Table, cols []column) (float64, bool) {
	if len(t.ColumnBytes) == 0 || len(cols) == 0 {
		return 0, false
	}
	var sum float64
	for _, c := range cols {
		n, ok := t.ColumnBytes[c.name]
		if !ok || n <= 0 {
			return 0, false
		}
		sum += float64(n)
	}
	return sum, true
}

// rowGroupRows is how many rows t's row groups have, as Igloo writes them:
// about 16 MiB of its compressed bytes a row (see filerewrite.TargetRows),
// 500,000 where its bytes are not known.
func rowGroupRows(t *Table) int64 {
	const target, most, unknown = 16 << 20, 16 << 20, 500_000
	if t.Bytes <= 0 || t.Rows <= 0 {
		return unknown
	}
	return int64(bounded(float64(target)*float64(t.Rows)/float64(t.Bytes), minRowGroup, most))
}

// memoryScale corrects the working sets DuckDB's plans give by what
// statements were seen holding at their peaks on the replica, which its
// sampling of DuckDB's memory records (the query history's memory_peak):
// the logarithm of peak over estimate, averaged with a weight of a tenth
// for each new statement, within a factor of four, and only for
// statements of at least scaleFloor both ways, as smaller ones hold
// mostly DuckDB's buffers.
type memoryScale struct {
	mu    sync.Mutex
	log   float64
	count int
}

const (
	scaleFloor = 256 << 20
	scaleBound = 4
	scaleAfter = 3
)

// observe takes in a statement estimated to hold set bytes that held peak.
func (m *memoryScale) observe(set, peak float64) {
	if set < scaleFloor || peak < scaleFloor || !finite(set) || !finite(peak) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.log = 0.9*m.log + 0.1*bounded(math.Log(peak/set), -math.Log(12), math.Log(12))
	m.log = max(min(m.log, math.Log(scaleBound)), -math.Log(scaleBound))
	m.count++
}

// scale is the correction, 1 until scaleAfter statements were taken in.
func (m *memoryScale) scale() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.count < scaleAfter {
		return 1
	}
	return math.Exp(m.log)
}

// ObservePeak records that a statement whose plan key is key held peak
// bytes at its peak on this replica, where it ran to its end, as its
// replica's sampling of DuckDB's memory saw it. It is its working set when
// it runs again, the most of its runs so, rather than its plan's estimate:
// of statements run alone again and again, every run's peak was within
// twice what the next held, where plans are for 80% of them on a first run.
// DuckDB's plans' other working sets are corrected by such peaks against
// what they estimated (see memoryScale). A peak at the memory limit's share
// may be one spilled, and says less than it held.
func (co *Coordinator) ObservePeak(key string, peak int64) {
	if key == "" || peak <= 0 || co.opts.MemoryBytes > 0 && float64(peak) >= memoryShare*float64(co.opts.MemoryBytes) {
		return
	}
	if r, ok := co.history.get(key); ok && r.planSet > 0 {
		set := r.planSet
		var p *estimateProfile
		if _, st, found := co.plans.get(key); found && st.prediction != nil {
			p = st.prediction.Load()
			if p != nil {
				set = p.raw.peak
			}
		}
		co.memory.observe(set, float64(peak))
		co.learned.observeResources(p, float64(peak), r.local, co.memory.scale(), co.opts.Cores)
	}
	co.history.update(key, func(r *runs) { r.peak = max(r.peak, float64(peak)) })
}

// heldPart is what one operator of a plan holds, for EXPLAIN DISTRIBUTED.
type heldPart struct {
	op          string
	rows, bytes float64
	scratch     float64 // temporary buffers in excess of the rows themselves
}

// workingSetOf estimates the bytes a statement whose DuckDB plan is plan
// (EXPLAIN (FORMAT JSON)) holds at its peak, by the plan's estimated rows
// and st's widths and distinct counts, and lists what each operator that
// holds rows holds. It fails for a plan with a scan whose rows neither
// DuckDB nor st knows.
func workingSetOf(plan string, st planStats) (float64, []heldPart, error) {
	p, err := planOf(plan, st)
	return p.set, p.parts, err
}

// planEstimate is what one machine does with a statement, by DuckDB's plan
// of it: set is its working set and parts what each operator holds; bytes
// what it reads of tables cold, each table's columns its scans project
// once, allowing for filters by constants (zero where no scan's table
// is known); work the core-seconds its operators take (see operatorWork).
type planEstimate struct {
	set   float64
	parts []heldPart
	bytes int64
	work  float64
	// width is the bytes of files a row its scans read takes, zero where not
	// known: bytes over the rows of the same tables, filters allowed for alike.
	width float64
	// keeps is the share of the rows its scans read that its result has,
	// up to maxKeeps: about 1 for a copy, next to nothing for an
	// aggregate's few groups.
	keeps float64
	// fields are its result's rows times its columns, which a read sends
	// the client; sorted is what its largest sort or window holds; joins
	// the share of the working set its joins' hash tables hold.
	fields, sorted, joins float64
	// rows are its result's rows, which a fill writes.
	rows float64
}

// maxKeeps is the most rows a result is taken to have for each row its
// scans read, as joins multiply them; aggregateKeeps the most an
// aggregate's is. DuckDB takes an aggregate's groups for all its input
// rows, without distinct counts of its keys: a count(DISTINCT) of a
// billion IDs by day and group kept 1,500 rows.
const (
	maxKeeps       = 4
	aggregateKeeps = 0.01
)

// topAggregate says a plan's result is an aggregate's, through the
// operators that order, project, filter or limit its rows.
func topAggregate(n *planNode) bool {
	for n != nil {
		name := strings.ToUpper(n.Name)
		switch {
		case strings.Contains(name, "GROUP_BY"), strings.Contains(name, "AGGREGATE"):
			return true
		case name == "CTE" && len(n.Children) == 2:
			n = n.Children[1]
		case len(n.Children) != 1:
			return false
		case name == "ORDER_BY", name == "PROJECTION", name == "FILTER", name == "TOP_N", strings.Contains(name, "LIMIT"):
			n = n.Children[0]
		default:
			return false
		}
	}
	return false
}

// A pipeline's live state is retained during consumption of its output.
// Its peak also includes state which can be released before consumption.
type lifetime struct {
	peak, live float64
}

func pipeline(name string, inputs []lifetime, own float64) lifetime {
	var in lifetime
	for _, c := range inputs {
		in.peak = max(in.peak, c.peak)
		in.live = max(in.live, c.live)
	}
	if len(inputs) == 2 {
		a, b := inputs[0], inputs[1]
		switch {
		case name == "CTE":
			return lifetime{
				peak: max(a.peak, a.live+b.peak),
				live: a.live + b.live,
			}
		case strings.Contains(name, "JOIN") || name == "CROSS_PRODUCT":
			return lifetime{
				peak: max(b.peak, b.live+own, a.peak+own),
				live: a.live + own,
			}
		}
	}
	if strings.HasSuffix(name, "DELIM_JOIN") && len(inputs) > 1 {
		return lifetime{peak: in.peak + own, live: in.live + own}
	}
	if own > 0 {
		return lifetime{peak: max(in.peak, in.live+own), live: own}
	}
	return in
}

// planOf estimates a statement by its DuckDB plan (see planEstimate).
func planOf(plan string, st planStats) (planEstimate, error) {
	var roots []*planNode
	if err := json.Unmarshal([]byte(plan), &roots); err != nil {
		return planEstimate{}, err
	}
	if len(roots) == 0 {
		return planEstimate{}, errors.New("an empty plan")
	}
	w := &setWalker{st: st, ctes: map[string]cte{}}
	if st.learned != nil && !st.observe && !st.exact {
		w.profile = &estimateProfile{shape: hashStart, template: hashStart, exact: hashStart,
			threads: float64(st.threads), cores: w.cores(), family: "SCAN"}
	}
	var result, peak float64
	var columns int
	aggregated := false
	for _, r := range roots {
		rows, cols := w.walk(r)
		peak = max(peak, w.stage.peak)
		result = rows.ours
		if result <= 0 {
			result = rows.duck
		}
		columns = len(cols)
		aggregated = topAggregate(r)
	}
	if w.unknown != "" {
		return planEstimate{}, errors.New("no estimate of the rows of " + w.unknown)
	}
	if aggregated && w.scanned > 0 {
		// DuckDB's guess at its groups, a client's to take on any way the
		// statement runs: at a hundred times the data, an aggregate by a table's
		// genre, of a few dozen rows, was estimated at 3,300 s of sending them
		// on 2 workers or 16, which took 2 for 3,999 s as near 16's 3,375, and
		// it took 449 s there and 25 s on 16.
		result = min(result, aggregateKeeps*w.scanned)
	}
	if w.scanHeld > 0 {
		w.parts = append(w.parts, heldPart{op: "SCAN", bytes: w.scanHeld, scratch: w.scanScratch})
	}
	cold, decoded, width := w.readBytes()
	out := planEstimate{parts: w.parts, bytes: cold, width: width, fields: result * float64(max(columns, 1)), rows: result}
	var joins, all, scratch float64
	largest := w.scanHeld
	for _, p := range w.parts {
		op := strings.ToUpper(p.op)
		if strings.Contains(op, "ORDER_BY") || strings.Contains(op, "WINDOW") {
			out.sorted = max(out.sorted, p.bytes)
		}
		if strings.Contains(op, "JOIN") {
			joins += p.bytes
		}
		if w.profile != nil {
			if p.bytes > largest {
				largest, w.profile.family = p.bytes, op
			}
			if strings.Contains(op, "JOIN") || strings.Contains(op, "GROUP_BY") {
				w.profile.hash += p.bytes
			}
		}
		all += p.bytes
		scratch += p.scratch
	}
	if all > 0 {
		out.joins = joins / all
	}
	if w.scanned > 0 {
		out.keeps = min(result/w.scanned, maxKeeps)
		if aggregated {
			out.keeps = min(out.keeps, aggregateKeeps)
		}
	}
	// The allocator can keep pages from an earlier pipeline. Discount more
	// of them as the share of the plan released before its peak grows.
	out.set = all
	if released := all - w.scanHeld - peak; peak > 0 && released > bufferBlock {
		out.set -= released * math.Sqrt(released/all)
	}
	if w.physicalScans > 0 && w.scanned > 0 {
		fill := min(1.0, w.scanned/minRowGroup)
		fixed := (1 << 20) * (1.4 + 1.1*math.Sqrt(float64(min(w.physicalScans, 16)))) * (fill * fill)
		if extra := max(0, fixed-0.8*scratch); extra > 0 {
			out.parts = append(out.parts, heldPart{op: "BUFFERS", bytes: extra})
			out.set += extra
		}
	}
	out.work = w.coreSeconds(decoded)
	if p := w.profile; p != nil {
		p.raw = resources{peak: out.set, seconds: out.work / p.cores}
		p.io, p.scanHeld, p.held = float64(out.bytes), w.scanHeld, max(0, out.set-w.scanHeld)
		p.work, p.serial = w.work, w.underfill
		p.ioTime = p.io / (p.cores * coldRateAt(p.threads/p.cores))
		if st.prediction != nil {
			st.prediction.Store(p)
		}
		st.learned.adjust(p, &out)
	}
	return out, nil
}

type setWalker struct {
	st      planStats
	stage   lifetime
	profile *estimateProfile
	parts   []heldPart
	// unknown names a scan whose rows nothing estimates.
	unknown string
	// ctes are the rows of the plan's common table expressions, by index,
	// for their scans; scans what each scan of a table reads; work the
	// core-seconds its operators take (see operatorWork).
	ctes  map[string]cte
	scans []scanRead
	work  float64
	// Seconds lost to idle cores on small inputs, and setup time for
	// readers that cannot overlap with the longest setup.
	underfill, setup, largestSetup float64
	physicalScans, hashJoins       int
	// scanned is the rows of the tables its scans read.
	scanned float64
	// scanHeld is what its largest scan's readers hold (see scanBytes).
	scanHeld, scanScratch float64
	// filterIn are the columns of the input of the filter being estimated
	// (see valuesShare).
	filterIn    []column
	filterTable *Table
	// delim is the correlated subquery the walk is in (see delimScope).
	delim delimScope
}

// delimScope is a delim join's correlated subquery, as its DELIM_SCAN and
// UNNEST see it: the rows of the join's input, which its DELIM_SCAN makes at
// most, their distinct values, and how many of their columns the join takes
// the subquery's rows back by. A FLATTEN of a row's object, as a report's
// profile of an audience writes it, unnests a list of the row's own columns,
// which the plan does not list: as many values as the columns it joins by.
// DuckDB took each DELIM_SCAN of such a report for every row of the largest
// table it read, 282 million, where it made 189,000.
type delimScope struct {
	rows, scale float64
	cols        int
}

// cte is a common table expression's rows and columns, for its scans.
type cte struct {
	rows rowsEstimate
	cols []column
}

// scanRead records the columns needed by a scan, whether it can skip
// row groups by value, and the share and count of rows surviving it.
type scanRead struct {
	t         *Table
	cols      columnSet
	selective bool
	share     float64
	rows      float64
}

// readBytes counts a table's columns once across its scans. A value
// predicate can skip row groups. Other filters still need the cold read
// but can avoid decoding some pages from cache. Interpolate between the
// full column and the surviving rows for that part of the work. width is
// the cold bytes a row of those tables takes, zero where a table's rows are
// not known.
func (w *setWalker) readBytes() (cold int64, decoded, width float64) {
	type read struct {
		cols          columnSet
		cold, decoded float64
	}
	reads := map[*Table]*read{}
	var order []*Table
	for _, s := range w.scans {
		r := reads[s.t]
		if r == nil {
			order = append(order, s.t)
			r = &read{cols: columnSet{}}
			reads[s.t] = r
		}
		maps.Copy(r.cols, s.cols)
		fetch, decode := 1.0, 1.0
		if s.selective {
			fetch = max(filterSelectivity, min(1, s.share))
			decode = fetch
		} else if len(s.t.ColumnBytes) > 0 && s.share > 0 {
			decode = math.Sqrt(min(1, s.share))
		}
		r.cold = max(r.cold, fetch)
		r.decoded = max(r.decoded, decode)
	}
	var total, rows float64
	counted := true
	for _, t := range order {
		r := reads[t]
		b := float64(r.cols.bytes(t))
		total += b * r.cold
		decoded += b * r.decoded
		rows += float64(max(t.Rows, 0)) * r.cold
		counted = counted && t.Rows > 0
	}
	if counted && rows > 0 {
		width = total / rows
	}
	return int64(bounded(total, 0, 1<<62)), decoded, width
}

// What a row costs DuckDB's operators, in seconds of a thread, fitted to the
// time each operator of the estimate corpus's statements took in their runs'
// profiles, by the rows it and its inputs made (bench/estimates.py keeps
// each operator's seconds): a scan's row, and each byte of the row it hands
// on; a hash join's row probed, row built on and row made; a delim join's row
// of input; an aggregate's row in and group made, and its row in again for
// each aggregate over distinct values or over all of a group's (median,
// list); a window's or a sort's row times log2 of their rows where it
// orders, and a window's row where it does not; an UNNEST's row made, of a
// list the statement writes, as FLATTEN of a row's object does, or of one a
// column holds; and a filter's row in. A statement's operators took 0.86 of
// its run's time on its machine's cores (operatorShare), at the median of
// those of a second or more.
//
// Hash tables' rows alone, the estimate before, missed what made reports
// long: a report's profile of an audience, FLATTENing its people's objects
// of 6 to 20 columns, spent 19 of its 90 s in UNNEST, at 1.9 µs a row, 17
// in scans of tables of 7 to 45 columns, and 26 building on 80 million
// rows, and was estimated at a third of it; the corpus's report that unnests
// three values of each of 14 million orders took 16 s and was estimated at
// 1.3. Over the operators of half a second or more, by their rows in the
// runs, the costs put 76 hash joins of 106, 71 aggregates of 126, 13 windows
// of 21, 13 unnests of 15 and 76 scans of 222 within twice what they took;
// over whole statements whose operators took 2 s or more, 100 of 157.
const (
	scanRowCost       = 20e-9
	scanByteCost      = 0.62e-9
	joinProbeCost     = 41e-9
	joinBuildCost     = 120e-9
	joinOutCost       = 56e-9
	delimInCost       = 140e-9
	aggregateInCost   = 31e-9
	aggregateOutCost  = 240e-9
	distinctInCost    = 120e-9
	holisticInCost    = 190e-9
	orderedRowCost    = 22e-9
	windowRowCost     = 100e-9
	writtenUnnestCost = 1.2e-6
	storedUnnestCost  = 5e-9
	filterInCost      = 6.4e-9
	operatorShare     = 0.86
)

// holistic matches an aggregate over all of a group's values, which it keeps.
var holistic = regexp.MustCompile(`(?i)\b(list|array_agg|string_agg|median|quantile\w*|mode|approx_quantile|histogram)\(`)

func physicalScan(name string) bool {
	return name == "ICEBERG_SCAN" || name == "TABLE_SCAN" || name == "SEQ_SCAN" ||
		name == "PARQUET_SCAN" || name == "INDEX_SCAN" || strings.HasPrefix(name, "READ_")
}

// operatorWork is the core-seconds an operator n takes, by the rows its
// children made, in, and it made, out, as made of columns cols; flattens says
// it is within a delim join's subquery that unnests a row's own columns (see
// delimScope).
func operatorWork(n *planNode, in []rowsEstimate, out rowsEstimate, cols []column, flattens bool) float64 {
	name := strings.ToUpper(n.Name)
	var all float64
	for _, r := range in {
		all += r.ours
	}
	ordered := func(rows float64) float64 { return rows * math.Log2(max(rows, 2)) * orderedRowCost }
	var cost float64
	switch {
	case len(in) == 0 && physicalScan(name):
		cost = out.ours * (scanRowCost + scanByteCost*width(cols))
	case strings.HasSuffix(name, "DELIM_JOIN") && len(in) > 0:
		cost = in[0].ours * delimInCost
	case strings.Contains(name, "JOIN") && len(in) >= 2:
		cost = in[0].ours*joinProbeCost + in[len(in)-1].ours*joinBuildCost + out.ours*joinOutCost
	case strings.HasSuffix(name, "GROUP_BY"), name == "UNGROUPED_AGGREGATE":
		cost = all * aggregateInCost
		if name != "UNGROUPED_AGGREGATE" {
			cost += out.ours * aggregateOutCost
		}
		for _, a := range n.strs("Aggregates") {
			if strings.Contains(strings.ToUpper(a), "DISTINCT") {
				cost += all * distinctInCost
			}
			if holistic.MatchString(a) {
				cost += all * holisticInCost
			}
		}
	case name == "WINDOW":
		p := strings.ToUpper(strings.Join(n.strs("Projections"), " "))
		if strings.Contains(p, "PARTITION BY") || strings.Contains(p, "ORDER BY") {
			cost = ordered(all)
		} else {
			cost = all * windowRowCost
		}
	case name == "ORDER_BY":
		// Beyond a key and a row pointer, a wide sort also moves the
		// payload through each pass.
		payload := max(0, width(cols)-2*planExprWidth)
		cost = all * math.Log2(max(all, 2)) * (orderedRowCost + payload*scanByteCost)
	case name == "TOP_N":
		cost = all * (4e-9 + 1.6e-9*math.Log2(max(2, out.ours)))
	case name == "UNNEST", name == "INOUT_FUNCTION" && unnestFunction(n):
		if _, written := writtenValues(n); written || flattens {
			cost = out.ours * writtenUnnestCost
		} else {
			cost = out.ours * storedUnnestCost
		}
	case name == "FILTER":
		cost = all * filterInCost
	}
	return cost / operatorShare
}

// The operator costs were measured on a 16-core replica. Estimate the
// idle portion of that many cores, or fewer for a smaller thread pool.
// The router divides the resulting core-seconds by the machine's cores.
func (w *setWalker) cores() float64 {
	return float64(min(16, max(1, w.st.threads)))
}

func (w *setWalker) coreSeconds(decoded float64) float64 {
	cores := w.cores()
	start := 0.014 + 0.0016*float64(min(w.physicalScans, 10))
	idle := w.underfill
	if w.hashJoins > 0 && w.physicalScans > 1 {
		start = 0.0125 + max(0, w.setup-w.largestSetup)
	} else {
		idle *= 0.58
	}
	// Even a warm scan must read the projected column chunks from cache.
	// The cost of a cold read is accounted for separately in cost.go.
	read := 0.035 * decoded / coldRateAt(float64(w.st.threads)/cores)
	// operatorShare already includes part of query startup. Treat
	// startup as a floor once that allowance covers it.
	return max(w.work+idle*cores, read) + max(0, start*cores-(1-operatorShare)*w.work)
}

// accountWork adds the cost of the operator and the time its pipeline
// cannot use all cores, for example when probing just a few row groups.
func (w *setWalker) accountWork(n *planNode, in []rowsEstimate, out rowsEstimate, cols []column, flattens bool) {
	work := operatorWork(n, in, out, cols, flattens)
	w.work += work
	cores := w.cores()
	if cores <= 1 {
		return
	}
	shortfall := func(work, lanes float64) float64 {
		if lanes <= 0 || lanes >= cores || work <= 0 {
			return 0
		}
		return work * (1/max(1, lanes) - 1/cores)
	}
	name := strings.ToUpper(n.Name)
	switch {
	case len(in) == 0 && physicalScan(name) && out.lanes > 0:
		w.underfill += shortfall(work, out.lanes)
		setup := max(0, 0.002-work/max(1, out.lanes))
		w.setup += setup
		w.largestSetup = max(w.largestSetup, setup)
	case name == "FILTER" && len(in) == 1:
		w.underfill += shortfall(work, in[0].lanes)
	case name == "HASH_JOIN" && len(in) == 2:
		probe := in[0].ours*joinProbeCost + min(in[0].ours, out.ours)*joinOutCost
		build := in[1].ours * joinBuildCost
		w.underfill += shortfall(probe/operatorShare, in[0].lanes)
		// The local build is tied to the scan. The merge of the hash
		// partitions, like the merge for a grouping, can use all cores.
		w.underfill += 0.38 * shortfall(build/operatorShare, in[1].lanes)
	case (strings.HasSuffix(name, "GROUP_BY") || name == "UNGROUPED_AGGREGATE") && len(in) == 1:
		local := in[0].ours * aggregateInCost / operatorShare
		w.underfill += 0.38 * shortfall(local, in[0].lanes)
	}
}

// notDistinct is how many of conds compare columns IS NOT DISTINCT FROM, as a
// delim join takes its subquery's rows back by its input's columns.
func notDistinct(conds []string) int {
	n := 0
	for _, c := range conds {
		n += strings.Count(strings.ToUpper(c), "IS NOT DISTINCT FROM")
	}
	return n
}

// column is a column an operator outputs: its name if it is one, its
// width, and its distinct count, zero for unknown.
type column struct {
	name            string
	width, distinct float64
	// table is the statement's table it is a column of, where that is
	// known: what learned keeps what its groupings and joins made by.
	table string
	// span is how many values its bounds allow it, zero if not known.
	span float64
	// domain is the unfiltered distinct count. limitedSpan is the part
	// of the original bounds still possible after a range filter.
	domain, limitedSpan float64
	source              int // one-based index in scans, to distinguish a self-join
}

// estimate is an operator's rows: as DuckDB estimates them, and as the
// distinct counts of its join keys correct that (see walk); kept is the
// share of the rows of its tables its filters keep, 1 where none do or
// it is not known.
type rowsEstimate struct {
	duck, ours, kept float64
	lanes            float64 // parallel readers feeding this pipeline, zero if unknown
}

// scaled is DuckDB's estimate of rows d corrected as an operator's input,
// in, was: by the ratio of ours to DuckDB's.
func (in rowsEstimate) scaled(d float64) float64 {
	if in.duck <= 0 {
		return d
	}
	return d * in.ours / in.duck
}

// adaptGroups accounts for keys that survive a change in the input row
// estimate. A common key is likely to remain even after most rows go.
func adaptGroups(in rowsEstimate, groups []column, card, ndv, base float64) float64 {
	if len(groups) == 0 || in.duck <= 0 || in.ours <= 0 || card <= 0 ||
		ndv <= base || base <= 0 || !finite(ndv) || !finite(base) ||
		in.ours == in.duck || card > in.duck {
		return base
	}
	var named, supported, restricted float64
	for _, c := range groups {
		if c.name != "" {
			named++
		}
		if c.distinct > 0 {
			supported++
		}
		if c.limitedSpan > 0 || (c.domain > 0 && c.distinct > 0 &&
			c.distinct < c.domain && c.distinct < in.ours) {
			restricted++
		}
	}
	k := float64(len(groups))
	reliability := math.Sqrt((supported / k) * (named / k))
	if reliability <= 0 {
		return base
	}
	ratio := in.ours / in.duck
	density := bounded(card/in.duck, 0, 1)
	upper := min(ndv, in.ours)
	if upper <= base {
		return base
	}
	var alternative, trust float64
	if ratio < 1 {
		survive := -math.Expm1(math.Log1p(-ratio) / max(density, 1e-15))
		alternative = min(upper, card*survive)
		saturation := min(1, card/max(ndv, 1))
		trust = reliability * (0.42 + 0.43*math.Sqrt(saturation)) *
			(1 - density) * (0.30 + 0.70*(1-restricted/k))
	} else {
		old := groupsOf(ndv, in.duck)
		if old <= 0 {
			return base
		}
		alternative = min(upper, card*groupsOf(ndv, in.ours)/old)
		trust = reliability * math.Sqrt(density) * 0.82
	}
	if alternative <= base || !finite(alternative) || trust <= 0 {
		return base
	}
	return min(upper, base*math.Exp(bounded(trust, 0, 1)*math.Log(alternative/base)))
}

// Combining independent dimensions by dampening every secondary key
// can impose a false upper bound. Use the optimizer as additional
// evidence, but only when it disagrees with that bound and keys have
// distinct, known sources.
func groupDomain(groups []column, damped, proposed, in float64) float64 {
	if len(groups) < 2 || damped <= 0 || !finite(damped) ||
		min(proposed, in) <= damped {
		return damped
	}
	byTable := map[string]float64{}
	for _, c := range groups {
		if c.table == "" || c.distinct <= 0 {
			return damped
		}
		d := c.distinct
		if c.limitedSpan > 0 {
			d = min(d, c.limitedSpan)
		}
		byTable[c.table] = max(byTable[c.table], d)
	}
	if len(byTable) < 2 {
		return damped
	}
	independent := 1.0
	for _, k := range slices.Sorted(maps.Keys(byTable)) {
		independent = min(in, independent*max(1, byTable[k]))
	}
	upper := min(independent, proposed, in)
	if upper <= damped {
		return damped
	}
	density := min(1, proposed/max(in, 1))
	trust := math.Sqrt(density) * float64(len(byTable)-1) / float64(len(groups)-1)
	return damped * math.Exp(trust*math.Log(upper/damped))
}

// walk adds what n and its children hold, and returns n's rows and its
// output columns. DuckDB estimates a join of tables without statistics of
// their keys' distinct values by rules of thumb: a TPC-H join of customers
// and suppliers by nation, many to many, it took for 2,000 rows where it
// made 12 million, and built a hash table of 18 million. Where the
// distinct counts of an inner join's keys are known (ANALYZE, Iceberg's
// statistics), its rows are taken to be the product of its inputs' over
// the larger distinct count of each pair of keys, and the operators above
// it are corrected by as much.
func (w *setWalker) walk(n *planNode) (made rowsEstimate, madeCols []column) {
	if n == nil {
		w.unknown = "missing operator"
		w.stage = lifetime{}
		return rowsEstimate{}, nil
	}
	name := strings.ToUpper(n.Name)
	if w.profile != nil {
		w.profile.node(n, name)
	}
	var rows []rowsEstimate
	var stages []lifetime
	var outs [][]column
	// Where each child's parts and scans begin, and end, the last.
	parts, scans := []int{len(w.parts)}, []int{len(w.scans)}
	outer := w.delim
	for i, c := range n.Children {
		r, o := w.walk(c)
		stages = append(stages, w.stage)
		rows, outs = append(rows, r), append(outs, o)
		parts, scans = append(parts, len(w.parts)), append(scans, len(w.scans))
		if name == "CTE" && i == 0 {
			w.ctes[strings.Join(n.strs("Table Index"), "")] = cte{r, o}
		}
		if strings.HasSuffix(name, "DELIM_JOIN") && i == 0 {
			// Its subquery's, after its input (see delimScope).
			w.delim = delimScope{rows: r.ours, scale: r.scaled(1), cols: notDistinct(n.strs("Conditions"))}
		}
	}
	w.delim = outer
	if name == "UNION" && len(rows) > 1 {
		w.largestBranch(parts)
	}
	card, ok := n.cardinality()
	start := len(w.parts)
	defer func() {
		// A profile reports output rows, including any multiplication by
		// joins or UNNEST. Pass those counts upstream unchanged.
		if ok && (w.st.observe || w.st.exact) {
			made.ours, made.duck = card, card
		}
		if w.st.observe {
			return
		}
		made.ours = bounded(made.ours, 0, 1e20)
		w.accountWork(n, rows, made, madeCols, w.delim.cols > 0)
		var own float64
		for _, part := range w.parts[start:] {
			own += part.bytes
		}
		w.stage = pipeline(name, stages, own)
	}()
	if !ok {
		for _, r := range rows {
			card = max(card, r.duck)
		}
		if name == "CROSS_PRODUCT" && len(rows) == 2 {
			// Every pair, as DuckDB takes it in the operators above, which
			// say so where it does not: took for its larger side's rows, what
			// they say counted the product's other side twice.
			card = rows[0].duck * rows[1].duck
		}
	}
	child := func(i int) (rowsEstimate, []column) {
		if i >= 0 && i < len(rows) {
			return rows[i], outs[i]
		}
		return rowsEstimate{}, nil
	}
	in, inCols := child(0)
	est := rowsEstimate{duck: card, ours: in.scaled(card), kept: in.kept}
	if len(rows) == 0 {
		est.ours, est.kept = card, 1
	}
	switch {
	case name == "CTE" && len(rows) == 2:
		// A statement's rows are its body's, not those of what it reads.
		return rows[1], outs[1]
	case name == "TOP_N":
		if top, err := strconv.ParseFloat(strings.TrimSpace(strings.Join(n.strs("Top"), "")), 64); err == nil && top >= 0 && finite(top) {
			est.ours, est.duck = min(est.ours, top), min(est.duck, top)
			if !w.st.observe && top > 0 {
				workers := float64(min(w.st.threads, 8))
				if in.lanes > 0 {
					workers = min(workers, in.lanes)
				}
				w.hold(name, "sort", min(in.ours, top*workers), width(inCols)+hashEntryBytes)
			}
		}
		return est, inCols

	case name == "UNION" && len(rows) > 1:
		return unionRows(rows, card, ok), unionColumns(outs)
	case name == "CTE_SCAN":
		// The common table expression's rows, as corrected.
		if c, found := w.ctes[strings.Join(n.strs("CTE Index"), "")]; found {
			est.ours, est.kept = c.rows.ours, c.rows.kept
			return est, limitDistinct(c.cols, est.ours)
		}
		return est, nil
	case strings.Contains(name, "SCAN"), strings.HasPrefix(name, "READ_"):
		cols := w.columns(n.strs("Projections"), nil)
		if name == "DELIM_SCAN" && w.delim.rows > 0 {
			// The delim scan operates on its parent input. A correction
			// to that input also changes the number of lists to unnest.
			est.ours = min(est.ours*w.delim.scale, w.delim.rows)
		}
		if len(n.Children) > 0 || name == "DUMMY_SCAN" || strings.HasPrefix(name, "CTE") || strings.HasPrefix(name, "DELIM") || name == "COLUMN_DATA_SCAN" || name == "EXPRESSION_SCAN" {
			return est, limitDistinct(cols, est.ours)
		}
		return w.scan(n, cols, est, ok)
	case name == "FILTER" && len(rows) == 1 && len(n.strs("Expression")) > 0:
		est.lanes = in.lanes
		w.filterIn = inCols
		f := w.conjunction(filterTerms(n.strs("Expression")))
		w.filterIn = nil
		if !w.st.exact && !w.st.observe {
			est.ours = max(f.rows(in.ours, in.scaled(card), ok), min(in.ours, 1))
		}
		if in.ours > 0 {
			est.kept = in.kept * min(est.ours/in.ours, 1)
		}
		kept := w.restrictColumns(inCols, f)
		if p := n.strs("Projections"); len(p) > 0 {
			kept = w.columns(p, kept)
		}
		return est, limitDistinct(kept, est.ours)
	case name == "PROJECTION" || name == "FILTER" && len(n.strs("Projections")) > 0:
		est.lanes = in.lanes
		if name == "PROJECTION" && len(rows) == 1 {
			est.ours = in.ours
		}
		exprs := n.strs("Projections")
		cols := w.columns(exprs, inCols)
		// For a single column projected under a new name DuckDB lists
		// just the alias. Carry the bounds through to a DISTINCT above.
		if len(cols) == 1 && len(inCols) == 1 && cols[0].name == "" && inCols[0].span > 0 {
			if alias := bareName(exprs[0]); alias != "" && identifier.FindString(alias) == alias {
				cols[0] = inCols[0]
			}
		}
		return est, limitDistinct(cols, est.ours)
	case strings.HasSuffix(name, "DELIM_JOIN") && len(rows) == 3:
		// A correlated subquery's join, or a LATERAL one's, as UNNEST over a
		// row's own values makes: its first child's rows are materialized
		// whole, and joined to what the subquery makes of their distinct
		// values (its second child's join, the third their grouping). A right
		// one builds its join's hash table on those rows, which the join's
		// own build side, an empty scan, stands for; a left one keeps them
		// apart and builds on the subquery's. Each of the rows gets the rows
		// the subquery makes of its values: as many as an UNNEST's list has,
		// one otherwise (DuckDB takes the subquery for one row a value).
		lhs, lhsCols := child(0)
		if strings.HasPrefix(name, "RIGHT") {
			w.hold(name, "join", lhs.ours, min(width(lhsCols), maxBuildWidth)+joinEntryBytes)
		} else {
			w.hold(name, "materialized", lhs.ours, width(lhsCols))
		}
		fan := 1.0
		if u := findUnnest(n.Children[1]); u != nil {
			fan = listValues(u, notDistinct(n.strs("Conditions")))
		}
		est.ours, est.kept = lhs.ours*fan, lhs.kept
		_, sub := child(1)
		return est, limitDistinct(append(slices.Clone(lhsCols), sub...), est.ours)
	case strings.Contains(name, "JOIN") || name == "CROSS_PRODUCT":
		// DuckDB builds on the right, the last child, keeping its keys and
		// the columns the operators above read, which the plan does not
		// list: at most maxBuildWidth of them.
		build, buildCols := child(len(rows) - 1)
		entry := min(width(buildCols), maxBuildWidth) + joinEntryBytes
		w.holdBuild(name, build, entry)
		if w.profile != nil {
			w.profile.build += build.ours
		}
		if name == "HASH_JOIN" {
			w.hashJoins++
		}
		var all []column
		for _, o := range outs {
			all = append(all, o...)
		}
		est.ours, est.kept = w.joinRows(n, rows, outs, card, scans)
		typ := strings.ToUpper(strings.Join(n.strs("Join Type"), ""))
		if name == "HASH_JOIN" && len(rows) == 2 {
			switch typ {
			case "INNER", "LEFT", "SEMI", "ANTI", "MARK":
				if est.ours <= in.ours {
					est.lanes = in.lanes
				}
			}
		}
		all = joinedDistinct(n, all)
		if len(outs) == 2 {
			switch typ {
			case "SEMI", "ANTI":
				all = outs[0]
			case "RIGHT_SEMI", "RIGHT_ANTI":
				all = outs[1]
			case "MARK":
				all = append(slices.Clone(outs[0]), column{width: 4, distinct: 2})
			}
		}
		return est, limitDistinct(all, est.ours)
	case strings.HasSuffix(name, "GROUP_BY"):
		return w.groupBy(n, in, inCols, est, ok)
	case name == "UNGROUPED_AGGREGATE":
		w.distinct(name, n.strs("Aggregates"), inCols, nil, in.ours)
		w.lists(name, n.strs("Aggregates"), inCols, in.ours)
		return rowsEstimate{duck: 1, ours: 1, kept: 1}, make([]column, len(n.strs("Aggregates")))
	case name == "UNNEST", name == "INOUT_FUNCTION" && unnestFunction(n):
		// As many rows as its lists have values (see listValues).
		if len(rows) == 1 && est.ours == 0 && in.ours > 0 {
			est.ours = in.ours
		}
		est.ours *= listValues(n, w.delim.cols)
		return est, limitDistinct(inCols, est.ours)
	case name == "ORDER_BY" || name == "WINDOW":
		est = in
		est.lanes = 0
		if w.profile != nil {
			w.profile.ordered += in.ours
		}
		if name == "WINDOW" {
			kind := "window"
			if constantWindow(n.strs("Projections")) {
				kind = "constant window"
			}
			entry := width(inCols) + hashEntryBytes
			if kind == "constant window" {
				entry = width(inCols)
			}
			w.hold(name, kind, in.ours, entry)
			out := slices.Clone(inCols)
			for range max(1, len(n.strs("Projections"))) {
				out = append(out, column{width: planExprWidth})
			}
			return est, out
		}
		w.hold(name, "sort", in.ours, width(inCols)+hashEntryBytes)
		return est, inCols
	}
	if name == "FILTER" || name == "STREAMING_LIMIT" {
		est.lanes = in.lanes
	}
	return est, inCols
}

// groupBy estimates both the number of groups made and the entries kept
// before the threads merge their hash tables.
func (w *setWalker) groupBy(n *planNode, in rowsEstimate, inCols []column, est rowsEstimate, ok bool) (rowsEstimate, []column) {
	name := strings.ToUpper(n.Name)
	card := est.duck
	groups := w.columns(n.strs("Groups"), inCols)
	// Fewer groups where the input has fewer rows than DuckDB took, but
	// not more where it has more: joins and unnesting that multiply rows
	// seldom multiply the keys (a report's groups of what an unnest
	// made, taken for 945 million where its input was, made thousands).
	if in.duck > 0 && len(n.Children) > 0 {
		est.ours = card * min(1, in.ours/in.duck)
	}
	key := groupingKey(groups)
	if w.st.observe {
		if len(n.Children) > 0 && ok {
			w.st.learned.observeGroups(key, card, in.duck)
		}
		return est, append(limitDistinct(groups, card), make([]column, len(n.strs("Aggregates")))...)
	}
	learnedGroups, known := w.st.learned.groupsFor(key, in.ours)
	if known {
		est.ours = learnedGroups
	}
	ndv := w.distinctCount(groups)
	if w.st.exact {
		est.ours = card
	} else if ndv > 0 {
		if !known && ok {
			ndv = groupDomain(groups, ndv, est.ours, in.ours)
		}
		est.ours = min(est.ours, ndv)
		if !known && ok {
			est.ours = adaptGroups(in, groups, card, ndv, est.ours)
		}
		// A nearly unique key continues to make groups as its input grows.
		if !known && len(groups) == 1 && groups[0].source > 0 && in.ours > 3*max(in.duck, 1) {
			g := groups[0]
			if t := w.scans[g.source-1].t; t.Rows > 0 && g.domain >= 0.9*float64(t.Rows) {
				est.ours = max(est.ours, 0.78*min(ndv, in.ours))
			}
		}
	} else if len(groups) > 0 && !known {
		// One group by DuckDB's estimate, of keys nothing knows, is no
		// one row to join to (see joinRows): it took a report's two
		// cohorts' sizes for one, and the report's scans below that join
		// for a filter's hundredth of what they read.
		est.ours = max(est.ours, 2)
	}
	est.ours = min(est.ours, max(in.ours, 1))
	// If all keys come from one scan, a join can repeat its values
	// but cannot make more combinations than that scan had rows.
	if len(groups) > 0 && groups[0].source > 0 && !w.st.exact {
		src := groups[0].source
		if !slices.ContainsFunc(groups, func(c column) bool { return c.source != src }) {
			if maximum := max(1, w.scans[src-1].rows); maximum < est.ours {
				est.ours, ndv = maximum, maximum
			}
		}
	}
	if ndv <= 0 && !known && !w.st.exact {
		est.ours = w.encodedGroups(groups, est.ours)
	}
	// Each thread aggregates its share of the rows apart, all the
	// groups it meets, before they are merged.
	threads := float64(w.st.threads)
	if in.lanes > 0 && in.lanes < w.cores() && est.ours < groupsInTable {
		threads = min(threads, max(1, math.Sqrt(threads*in.lanes)))
	}
	entries := groupEntries(in.ours, est.ours, threads)
	if ndv <= 0 && !known && !w.st.exact {
		// How many groups only by DuckDB's estimate, often far too many:
		// what the steps say of them is no better than a thread's count.
		entries = min(entries, est.ours*threads)
	}
	if len(n.Children) == 0 {
		entries = est.ours
	}
	aggs := n.strs("Aggregates")
	// A set of keys drawn from a filtered table can still cover
	// most of its domain. A subsequent join sees that key coverage.
	if len(aggs) == 0 && len(groups) == 1 && ndv > 0 && finite(ndv) && in.kept < 1 {
		domain := max(ndv, groups[0].domain, groups[0].span)
		est.kept = max(in.kept, min(est.ours, groupsOf(ndv, in.ours))/domain)
	}
	entry := width(groups) + float64(len(aggs))*planExprWidth + hashEntryBytes
	w.hold(name, "group", entries, entry)
	w.distinct(name, aggs, inCols, groups, in.ours)
	w.lists(name, aggs, inCols, in.ours)
	if computedKeys(groups) && ndv <= 0 {
		// Keys it computes, as a report's dimensions and their values:
		// rows above it are few, whatever it holds on its way to them
		// (see aggregateKeeps).
		est.ours = max(min(est.ours, aggregateKeeps*in.ours), min(est.ours, 2))
	}
	if w.profile != nil {
		w.profile.groups += est.ours
	}
	return est, append(limitDistinct(groups, est.ours), make([]column, len(aggs))...)
}

// scan binds projected columns to their source and applies the predicates
// once, both to estimate rows and to narrow the possible grouping keys.
func (w *setWalker) scan(n *planNode, cols []column, est rowsEstimate, ok bool) (rowsEstimate, []column) {
	filters := n.strs("Filters")
	t := w.scanTable(n, cols, filters)
	w.physicalScans++
	if t != nil {
		w.bindColumns(t, cols)
	}
	w.filterIn, w.filterTable = cols, t
	f := w.conjunction(filterTerms(filters))
	if t != nil && t.Rows > 0 {
		base := float64(t.Rows)
		w.scanned += base
		est.lanes = scanLanes(t, w.cores())
		if len(filters) > 0 && !w.st.exact {
			if !w.st.observe {
				est.ours = max(f.rows(base, est.duck, ok), 1)
			}
			if w.st.learned != nil {
				key := scanKey(t, filters)
				exact, prior := filterHash(filters), f.prior()
				if w.st.observe && ok {
					w.st.learned.observeRange(key, exact, prior, est.duck/base)
				} else if share, known := w.st.learned.rangeFor(key, exact, prior); known {
					est.ours = max(share*base, 1)
				}
			}
		} else if !ok || est.duck > base {
			est.ours = base
		}
		if !ok {
			est.duck = est.ours
		}
		est.kept = min(1, est.ours/base)
	} else if ok {
		w.scanned += est.duck
	} else {
		w.unknown = n.Name
	}
	if w.profile != nil {
		w.profile.source(t, cols, est.ours)
	}
	if t != nil && !w.st.observe {
		readCols := w.readColumns(t, cols, filters)
		held, scratch := scanBytes(t, cols, w.st.threads)
		if len(readCols) > len(cols) {
			full, fullScratch := scanBytes(t, readCols, w.st.threads)
			if len(cols) == 0 {
				held, scratch = full, fullScratch
			} else {
				// A predicate-only column feeds a selection vector. Only
				// a fraction of its decoded buffers coexist with output.
				overlap := 0.4 * math.Sqrt(est.kept)
				held += overlap * max(0, full-held)
				scratch += overlap * max(0, fullScratch-scratch)
			}
		}
		if held > w.scanHeld {
			w.scanHeld, w.scanScratch = held, min(held, scratch)
		}
		read := columnSet{}
		if len(t.ColumnBytes) == 0 && len(cols) != 0 {
			readCols = cols
		}
		for _, c := range readCols {
			read[c.name] = true
		}
		selective := filtersByValue(filters)
		w.scans = append(w.scans, scanRead{
			t: t, cols: read, selective: selective, share: est.kept, rows: est.ours,
		})
		for i := range cols {
			if cols[i].name != "" {
				cols[i].source = len(w.scans)
			}
		}
		if selective && t.Rows > 0 && est.kept < 0.12 {
			w.work += max(0, float64(t.Rows)*0.12-est.ours) * 8e-9 / operatorShare
		}
	}
	cols = w.restrictColumns(cols, f)
	w.filterIn, w.filterTable = nil, nil
	return est, limitDistinct(cols, est.ours)
}

// A hash build needs a block for each reader and smaller buffers for the
// partitions, even when the rows themselves would fit in less.
func (w *setWalker) holdBuild(name string, build rowsEstimate, entry float64) {
	if w.st.observe || build.ours <= 0 {
		return
	}
	payload := build.ours * entry * heldFactors["join"]
	held := payload
	if name == "HASH_JOIN" && build.lanes > 0 {
		workers := max(1, min(build.lanes, math.Ceil(build.ours/vectorRows)))
		localRows := build.ours / workers
		partitions := min(16.0, math.Ceil(localRows/float64(vectorRows/8)))
		scratch := workers * (bufferBlock + partitions*(bufferBlock/4))
		held = max(payload, scratch)
	}
	w.parts = append(w.parts, heldPart{
		op: name, rows: build.ours, bytes: held, scratch: max(0, held-payload),
	})
}

// unionRows is a UNION's rows, of its branches' rows: DuckDB's estimate of
// them, card, if ok says it has one, or else their sum, as the operators
// above it take it (a scan of it as a common table expression does), and
// ours their sum, of which its branches' filters keep the most any keeps.
func unionRows(rows []rowsEstimate, card float64, ok bool) rowsEstimate {
	var est rowsEstimate
	for _, r := range rows {
		est.duck += r.duck
		est.ours += r.ours
		est.kept = max(est.kept, r.kept)
	}
	if ok {
		est.duck = card
	}
	return est
}

// unionColumns are a UNION's columns: its first branch's, named and as wide,
// each of as many distinct values as its branches' come to, if all know
// theirs.
func unionColumns(branches [][]column) []column {
	if len(branches) == 0 {
		return nil
	}
	out := slices.Clone(branches[0])
	for _, b := range branches[1:] {
		for i := range out {
			switch {
			case i >= len(b) || b[i].distinct <= 0:
				out[i].distinct = 0
			case out[i].distinct > 0:
				out[i].distinct += b[i].distinct
			}
			out[i].source, out[i].limitedSpan = 0, 0
			if i < len(b) {
				out[i].width = max(out[i].width, b[i].width)
				if b[i].table != out[i].table || b[i].name != out[i].name {
					out[i].table, out[i].domain = "", 0
				}
			}
		}
	}
	return out
}

// computedKeys says a grouping has keys, and none is a table's column, which
// may have as many values as rows, and none has a distinct count.
func computedKeys(groups []column) bool {
	return len(groups) > 0 && !slices.ContainsFunc(groups, func(c column) bool { return c.name != "" || c.distinct > 0 })
}

// equality matches a join condition of equal columns.
var (
	equality   = regexp.MustCompile(`^\s*([^\s=<>!]+)\s*=\s*([^\s=<>!]+)\s*$`)
	inequality = regexp.MustCompile(`^\s*([^\s=<>!]+)\s*(<=|>=|<|>)\s*([^\s=<>!]+)\s*$`)
)

// Residual predicates do not participate in the equality hash lookup.
// Estimate the number of candidate comparisons separately from output
// cardinality, so a selective residual does not erase the probe cost.
func (w *setWalker) mixedJoin(conds []string, rows []rowsEstimate, outs [][]column, base float64) float64 {
	var eq []string
	residual := 0
	for _, c := range conds {
		if equality.MatchString(c) {
			eq = append(eq, c)
		} else if inequality.MatchString(c) {
			residual++
		} else {
			return base
		}
	}
	if residual == 0 || len(eq) == 0 {
		return base
	}
	pairs := joinPairs(eq, outs)
	if len(pairs) == 0 {
		return base
	}
	candidates, supported := w.distinctJoin(pairs, rows)
	if !supported {
		span := joinSpan(pairs)
		if span <= 0 || !finite(span) {
			return base
		}
		candidates = rows[0].ours * rows[1].ours / span
	}
	largest := max(rows[0].ours, rows[1].ours, 1)
	if candidates <= max(base, largest) || !finite(candidates) {
		return base
	}
	// Duplicated keys on both sides provide evidence for a genuine
	// many-to-many join. Back off smoothly for uncertain key coverage.
	fan := candidates / largest
	trust := 1 - 1/math.Sqrt(fan)
	if !supported {
		trust *= 0.65
	}
	excess := candidates - max(base, largest)
	w.work += trust * excess * (filterInCost + 0.35*joinProbeCost) / operatorShare
	alternative := candidates * math.Pow(0.5, float64(residual))
	if alternative <= base {
		return base
	}
	anchor := max(base, 1)
	return anchor * math.Exp(trust*0.72*math.Log(alternative/anchor))
}

// joinRows is a join's rows, and the share of its tables' rows its filters
// keep, by its inputs' (kept): for an inner join on equal columns whose
// distinct counts are all known, the product of its inputs' rows over the
// larger distinct count of each pair; otherwise DuckDB's estimate, card,
// corrected as its inputs were, but
//   - for an inner join on equal columns to one row, as of a scalar
//     subquery, the other side's rows a filter by a constant keeps: over
//     the distinct count of its key, or filterSelectivity of them, its
//     scans, from scans, counted as filtered so;
//   - for any other inner join on equal columns, no fewer than the rows of
//     the side with more, as its filters leave them, that the other side's
//     filters keep, each row of it joined to its key's row of the other, and
//     no more than that side's: nothing says it multiplies them, however
//     DuckDB's guesses at its inputs compound (see the package's notes);
//   - for a left join, no fewer than its left side's rows;
//   - for a cross product, or a join of a small source of its own, every
//     pair of its sides' rows.
func (w *setWalker) joinRows(n *planNode, rows []rowsEstimate, outs [][]column, card float64, scans []int) (float64, float64) {
	scaled, kept := card, 1.0
	for _, r := range rows {
		if r.duck > 0 {
			scaled *= r.ours / r.duck
		}
		kept *= r.kept
	}
	if len(rows) != 2 {
		return scaled, kept
	}
	l, r := rows[0], rows[1]
	conds := n.strs("Conditions")
	typ := strings.ToUpper(strings.Join(n.strs("Join Type"), ""))
	equal := len(conds) > 0
	for _, c := range conds {
		equal = equal && equality.MatchString(c)
	}
	small := func(i int) bool { return rows[i].ours <= smallSource && scans[i] == scans[i+1] }
	var pairs [][2]column
	if equal {
		pairs = joinPairs(conds, outs)
	}
	if equal && typ == "INNER" && w.st.learned != nil {
		// What a join by the same columns made before (see learned).
		if key := joinKeyOf(pairs); key != "" {
			if w.st.observe {
				w.st.learned.observeJoin(key, l.duck, r.duck, card)
			} else if out, ok := w.st.learned.joinFor(key, l.ours, r.ours); ok {
				return out, kept
			}
		}
	}
	name := strings.ToUpper(n.Name)
	loop := strings.Contains(name, "NL_JOIN") || strings.Contains(name, "NESTED_LOOP")
	switch {
	case name == "CROSS_PRODUCT", loop && (len(conds)+len(n.strs("Condition")) == 0 || small(0) || small(1)):
		return max(scaled, l.ours*r.ours), kept
	case equal && (typ == "INNER" || typ == "SEMI") && (l.ours <= 1 || r.ours <= 1):
		side, other := 0, l
		if l.ours <= 1 {
			side, other = 1, r
		}
		share := filterSelectivity
		if c, found := w.joinKey(conds[0], outs[side]); found {
			share = 1 / max(1, c.distinct)
		}
		latest, latestShare, isLatest := w.latestRows(n.Children[1-side], conds[0], scans[side], scans[side+1])
		for i := scans[side]; i < scans[side+1]; i++ {
			if w.scans[i].selective {
				// DuckDB's rows already are its filter's: one audience's rows,
				// as a lookup's are taken for by every audience's share of
				// them, of which the latest version is most of a large one.
				share = 1
			}
		}
		for i := scans[side]; i < scans[side+1]; i++ {
			if !w.scans[i].selective {
				w.scans[i].share = share
			}
			w.scans[i].selective = true
		}
		out := max(other.ours*share, 1)
		if isLatest {
			// No more than the rows of the files that hold the latest value.
			out, share = max(min(out, latest), 1), min(share, latestShare)
		}
		if typ == "SEMI" {
			out = min(out, l.ours)
		}
		return out, other.kept * share
	case (equal || strings.Contains(name, "HASH")) && typ == "INNER":
		// A hash join compares at least one pair of columns for equality,
		// whatever else its conditions compare (a report's join of a year's
		// sales to the next year's by item and store, syear = syear + 1).
		if exact, found := w.distinctJoin(pairs, rows); found {
			return exact, kept
		}
		fact, dim, side := l, r, 0
		if r.ours > l.ours {
			fact, dim, side = r, l, 1
		}
		// The other side's filters keep of the keys the side with more has,
		// not of all of its own: a filter of two centuries of dates that
		// keeps a year, joined to five years of sales, keeps a fifth of
		// them, not a two-hundredth. So the share they keep is taken of the
		// keys' bounds the side with more has, where both sides' are known.
		dimKept := dim.kept
		for _, p := range pairs {
			if f, d := p[side], p[1-side]; f.span > 0 && d.span > f.span {
				dimKept *= d.span / f.span
			}
		}
		capped := max(min(scaled, fact.ours), fact.ours*min(dimKept, 1))
		// No fewer than its keys' bounds make of its inputs' rows: keys of at
		// most span values, drawn apart, make l*r/span rows or more, as five
		// memberships of each person, joined to each person's events, made
		// five rows of each event.
		if span := joinSpan(pairs); span > 0 {
			capped = max(capped, l.ours*r.ours/span)
		}
		if !equal && len(conds) > 1 && !w.st.observe {
			capped = w.mixedJoin(conds, rows, outs, capped)
		}
		return capped, kept
	case equal && typ == "SEMI":
		// Each key of the other side keeps a row at least, where its rows are
		// that many: DuckDB takes it to keep a fifth of them.
		return min(max(scaled, r.ours), l.ours), kept
	case typ == "LEFT":
		return max(min(scaled, max(l.ours, r.ours)), l.ours), l.kept
	case typ == "RIGHT":
		return max(min(scaled, max(l.ours, r.ours)), r.ours), r.kept
	case typ == "MARK":
		return l.ours, l.kept
	case typ == "ANTI":
		return min(scaled, l.ours), l.kept
	case typ == "RIGHT_SEMI", typ == "RIGHT_ANTI":
		return min(scaled, r.ours), r.kept
	}
	return scaled, kept
}

// joinPairs are the columns, of a join's two inputs' (outs), that its
// conditions of equal columns compare, nil if one compares columns not
// found so.
func joinPairs(conds []string, outs [][]column) [][2]column {
	if len(outs) != 2 {
		return nil
	}
	find := func(name string, side []column) (column, bool) {
		name = bareName(name)
		if strings.HasPrefix(name, "#") {
			if i, err := strconv.Atoi(name[1:]); err == nil && i >= 0 && i < len(side) {
				return side[i], true
			}
		}
		for _, c := range side {
			if c.name == name {
				return c, true
			}
		}
		return column{}, false
	}
	var pairs [][2]column
	for _, c := range conds {
		m := equality.FindStringSubmatch(c)
		if m == nil {
			return nil
		}
		a, okA := find(m[1], outs[0])
		b, okB := find(m[2], outs[1])
		if !okA || !okB {
			a, okA = find(m[2], outs[0])
			b, okB = find(m[1], outs[1])
		}
		if !okA || !okB {
			return nil
		}
		pairs = append(pairs, [2]column{a, b})
	}
	return pairs
}

// joinSpan is the most combinations of values the keys of a join's pairs
// of columns allow, by their bounds: the product over the pairs of the
// larger span of each; zero unless every pair's bounds are known.
func joinSpan(pairs [][2]column) float64 {
	if len(pairs) == 0 {
		return 0
	}
	span := 1.0
	for _, p := range pairs {
		if p[0].span <= 0 || p[1].span <= 0 {
			return 0
		}
		span *= max(p[0].span, p[1].span)
	}
	return span
}

// joinKey is the column of side, a join's input's columns, that a join
// condition of equal columns compares, if its distinct count is known.
func (w *setWalker) joinKey(cond string, side []column) (column, bool) {
	m := equality.FindStringSubmatch(cond)
	if m == nil {
		return column{}, false
	}
	for _, name := range []string{bareName(m[1]), bareName(m[2])} {
		for _, c := range side {
			if c.name == name && c.distinct > 0 {
				return c, true
			}
		}
	}
	return column{}, false
}

// latestRows is, for a join on cond of one table's scan, scans from to to,
// to one row, one, that is the most value of a column over its table
// unfiltered, as of a scalar subquery's latest version: the rows of the
// scanned table's files whose upper bound of the key is its most value
// (Table.TopRows), or of their row groups that hold it, by their footers
// (Table.latestRows), which hold every row of that value; and their share
// of its rows. ok is false where one is not such a row, or where its
// table's most value may be below the scanned table's, whose rows of it
// other files may hold. A lookup of 1.41 billion rows over versions 0 to 2
// had 189,400 at version 2, where a third of its rows, by the versions'
// distinct count, took a report's working set for 191 GB, ten times what it
// held. Its 2 files that hold version 2 have 19.7 million rows, and their
// row groups that do 384,204: the report is estimated at 15 GB.
func (w *setWalker) latestRows(one *planNode, cond string, from, to int) (rows, share float64, ok bool) {
	if to-from != 1 || w.scans[from].t == nil || w.scans[from].t.Rows <= 0 {
		return 0, 0, false
	}
	t := w.scans[from].t
	m := equality.FindStringSubmatch(cond)
	if m == nil {
		return 0, 0, false
	}
	key := ""
	for _, name := range []string{bareName(m[1]), bareName(m[2])} {
		if _, found := t.TopRows[name]; found {
			key = name
		}
	}
	col, found := mostOf(one)
	if key == "" || !found {
		return 0, 0, false
	}
	tables := w.tablesOf([]column{{name: col}})
	for _, v := range tables {
		if b, bounded := v.Bounds[col]; !bounded || b[1] < t.Bounds[key][1] {
			return 0, 0, false
		}
	}
	if len(tables) == 0 {
		return 0, 0, false
	}
	top := float64(t.TopRows[key])
	if t.latestRows != nil {
		// Of those files, the row groups that hold it.
		if n, counted := t.latestRows(key); counted {
			top = min(top, float64(n))
		}
	}
	return top, min(1, top/float64(t.Rows)), true
}

// mostOf is the column whose most value one is, through a scalar
// subquery's projections and checks of its single row: an ungrouped
// max(...) of a scan's one column, which no filter narrows.
func mostOf(one *planNode) (string, bool) {
	n := one
	for len(n.Children) == 1 && !isMost(n) {
		switch strings.ToUpper(n.Name) {
		case "PROJECTION", "UNGROUPED_AGGREGATE":
			n = n.Children[0]
		default:
			return "", false
		}
	}
	if !isMost(n) {
		return "", false
	}
	for n = n.Children[0]; strings.ToUpper(n.Name) == "PROJECTION" && len(n.Children) == 1; n = n.Children[0] {
	}
	name := strings.ToUpper(n.Name)
	cols := n.strs("Projections")
	if !strings.Contains(name, "SCAN") || strings.HasPrefix(name, "CTE") || strings.HasPrefix(name, "DELIM") ||
		len(n.Children) > 0 || len(n.strs("Filters")) > 0 || len(cols) != 1 {
		return "", false
	}
	return bareName(cols[0]), true
}

// isMost says n is an ungrouped aggregate of a single max(...).
func isMost(n *planNode) bool {
	aggs := n.strs("Aggregates")
	return strings.ToUpper(n.Name) == "UNGROUPED_AGGREGATE" && len(n.Children) == 1 && len(aggs) == 1 &&
		strings.HasPrefix(strings.ToLower(strings.TrimSpace(aggs[0])), "max(")
}

// distinctJoin is the rows of an inner join on equal columns whose
// distinct counts are all known: the product of its inputs' rows over the
// larger distinct count of each pair; found is false where one is not.
func (w *setWalker) distinctJoin(pairs [][2]column, rows []rowsEstimate) (float64, bool) {
	if len(pairs) == 0 {
		return 0, false
	}
	// Each row of one side meets no more rows of the other than the other's
	// table has of a value of its keys: a fact's row meets one dimension's.
	// So the inputs' estimates, however far off, are not multiplied past it.
	out, dupL, dupR := rows[0].ours*rows[1].ours, math.Inf(1), math.Inf(1)
	for _, p := range pairs {
		if p[0].distinct <= 0 || p[1].distinct <= 0 {
			return 0, false
		}
		// Two filtered subsets need not cover the same keys. Use some
		// of the original domain when the overlap is uncertain.
		denom := max(p[0].distinct, p[1].distinct, 1)
		if len(pairs) == 1 && p[0].domain > 0 && p[1].domain > 0 &&
			rows[0].kept < 0.8 && rows[1].kept < 0.8 &&
			p[0].distinct > 1 && p[1].distinct > 1 {
			domain := max(p[0].domain, p[1].domain)
			if domain > 2*denom {
				denom *= min(4, math.Sqrt(domain/denom))
			}
		}
		if len(pairs) == 1 {
			for i := 0; i < 2; i++ {
				f, d := p[i], p[1-i]
				if f.domain >= 16 && f.span > 2.5*f.domain &&
					d.domain > 0 && d.span >= f.span && d.domain >= 0.85*d.span &&
					d.distinct >= 4 && d.distinct < 0.35*f.span &&
					rows[i].kept > 0.65 && rows[1-i].kept < 0.35 &&
					f.span < 1e8 && d.span < 1e9 {
					denom = max(denom, min(f.span, f.domain*math.Sqrt(f.span/f.domain)))
				}
			}
		}
		out /= denom
		dupL, dupR = min(dupL, w.dup(p[0])), min(dupR, w.dup(p[1]))
	}
	out = min(out, rows[1].ours*dupL, rows[0].ours*dupR)
	return max(out, 1), true
}

// dup is how many rows of its table a value of column c has, on average,
// by its distinct count; infinity where that is not known.
func (w *setWalker) dup(c column) float64 {
	if c.distinct <= 0 || c.table == "" {
		return math.Inf(1)
	}
	for _, t := range w.st.tables {
		if t.Rows > 0 && t.key() == c.table {
			return max(float64(t.Rows)/c.distinct, 1)
		}
	}
	return math.Inf(1)
}

// largestBranch keeps, of the parts the branches of a UNION hold, those of
// the branch that holds most: the branches run one after another where
// memory is short (see the package's notes above). parts are where each
// branch's parts begin in w.parts, and where the last ends.
func (w *setWalker) largestBranch(parts []int) {
	best, most := 0, -1.0
	for i := 0; i+1 < len(parts); i++ {
		var sum float64
		for _, p := range w.parts[parts[i]:parts[i+1]] {
			sum += p.bytes
		}
		if sum > most {
			best, most = i, sum
		}
	}
	kept := slices.Clone(w.parts[parts[best]:parts[best+1]])
	w.parts = append(w.parts[:parts[0]], kept...)
}

// filterValue matches a scan's filter by a constant: a column equal to a
// value or in a list of them.
var filterValue = regexp.MustCompile(`(?i)(^|[^<>!=])=\s*[^=]|\sIN\s*\(`)

// filtersByValue reports whether a scan's filters compare a column to a
// constant with = or IN, which DuckDB reads only the row groups of whose
// values may match (see filtersSelectively); IS NULL and ranges do not
// count.
func filtersByValue(filters []string) bool {
	for _, f := range filters {
		if filterValue.MatchString(f) {
			return true
		}
	}
	return false
}

// constantWindow reports whether a window's functions are all over the
// whole input without an order, OVER ().
func constantWindow(projections []string) bool {
	for _, p := range projections {
		if !strings.Contains(strings.ToUpper(p), "OVER ()") {
			return false
		}
	}
	return len(projections) > 0
}

// Start with the most selective predicate and halve the weight of
// each successive predicate to allow for correlation. DuckDB takes each
// filter it has no statistics for to keep a fifth. Filters that a column is set, or
// not empty, or not one value keep nearly every row, and the scans of a
// dashboard burst's audiences and attributes, filtered so, were taken for a
// twentieth of what they read. So a conjunct keeps:
//   - all of its rows, as IS NOT NULL, != and <>;
//   - a twentieth, as IS NULL;
//   - for the ranges of a column with bounds (an integer, a date, a
//     timestamp), taken together, the share of the bounds they leave;
//   - for equality with a constant, one over the column's distinct count,
//     or else over the values its bounds allow, for an integer or a date;
//     for IN, as many times that as its list has values;
//   - for an OR, what its branches keep, together, as many as there are;
//   - half, for anything else, as LIKE or a function's result;
//   - as DuckDB estimates it, for equality or a range of a column of which
//     the statement's tables tell neither: DuckDB may know more (Igloo hands
//     it ANALYZE's distinct counts), and took an audience of 3.3 million of
//     412 million memberships for one million where a fifth would be 82
//     million.
//
// A scan's optional filters, the values a filter above it compares, as
// DuckDB pushes them down to skip what it can, keep all its rows: the filter
// above does the keeping.
const (
	nullShare    = 0.05
	equalShare   = 0.2
	unknownShare = 0.5
)

func filterTerms(exprs []string) []string {
	var conj []string
	for _, e := range exprs {
		if !strings.HasPrefix(e, "optional: ") {
			conj = append(conj, filterConjuncts(e)...)
		}
	}
	return conj
}

// A filter's prior is its expected selectivity from column statistics.
// A missing estimate leaves the learned share unscaled.
func (f filter) prior() float64 {
	// A deferred equality can coexist with a known range. Its unknown
	// multiplier cancels when comparing ranges of the same scan.
	if f.deferred && len(f.ranges) == 0 || !finite(f.share) {
		return 0
	}
	return f.share
}

// rows uses DuckDB's estimate for terms without column statistics.
func (f filter) rows(in, duck float64, ok bool) float64 {
	switch {
	case !f.deferred:
		return in * f.share
	case !ok:
		return in * f.share * equalShare
	case f.others && !f.deferredOther:
		duck /= equalShare
	}
	return min(duck, in) * f.share
}

// filter keeps both the expected share of rows and the remaining domain
// of each constrained column, for joins and groupings above it.
type filter struct {
	share                           float64
	deferred, deferredOther, others bool
	ranges                          map[string][2]float64
	terms                           []string
}

func (w *setWalker) conjunction(conj []string) filter {
	f := filter{share: 1, terms: conj}
	var factors []float64
	for _, c := range conj {
		if col, side, v, ok := w.rangeOf(c); ok {
			if f.ranges == nil {
				f.ranges = make(map[string][2]float64)
			}
			r, seen := f.ranges[col]
			if !seen {
				r, _ = w.boundsOf(col)
			}
			if side == 0 {
				r[0] = max(r[0], v)
			} else {
				r[1] = min(r[1], v)
			}
			f.ranges[col], f.others = r, true
			continue
		}
		share, equal, known := w.conjunctShare(c)
		if !known {
			f.deferred = true
			f.deferredOther = f.deferredOther || !equal
			continue
		}
		factors = append(factors, share)
		f.others = f.others || !equal
	}
	for col, r := range f.ranges {
		b, _ := w.boundsOf(col)
		full := w.spanOf(col, b)
		if full > 0 {
			factors = append(factors, bounded(w.spanOf(col, r)/full, 0, 1))
		}
	}
	slices.Sort(factors)
	power := 1.0
	for _, x := range factors {
		f.share *= math.Pow(x, power)
		power *= 0.5
	}
	return f
}

func (w *setWalker) boundsOf(col string) ([2]float64, bool) {
	if w.filterTable != nil && w.st.owner[col] == "" {
		b, ok := w.filterTable.Bounds[col]
		return b, ok && b[1] >= b[0] && finite(b[1]-b[0])
	}
	b, ok := w.st.bounds[col]
	return b, ok
}

// rangeOf is a conjunct comparing a column with bounds to a constant: the
// column, the side of the column's values it leaves (0 those at least v, 1
// those at most v) and v, in the units of its bounds.
func (w *setWalker) rangeOf(c string) (col string, side int, v float64, ok bool) {
	m := rangeCompare.FindStringSubmatch(c)
	if m == nil {
		return "", 0, 0, false
	}
	col = bareName(m[1])
	if b, known := w.boundsOf(col); !known || b[1] <= b[0] {
		return "", 0, 0, false
	}
	v, ok = w.constant(col, strings.TrimSpace(m[3]))
	if !ok {
		return "", 0, 0, false
	}
	step := 0.0
	if w.discrete(col) {
		step = 1
	}
	switch m[2] {
	case ">":
		return col, 0, v + step, true
	case ">=":
		return col, 0, v, true
	case "<":
		return col, 1, v - step, true
	}
	return col, 1, v, true
}

// discrete says column col's values are whole steps of its bounds: an
// integer's or a date's, not a timestamp's or a fraction's.
func (w *setWalker) discrete(col string) bool {
	b, _ := w.boundsOf(col)
	return !w.st.timestamp[col] && b[0] == math.Trunc(b[0]) && b[1] == math.Trunc(b[1])
}

// spanOf is how many values of column col lie from r[0] to r[1]: as many
// as whole steps, both ends counted, for a discrete column.
func (w *setWalker) spanOf(col string, r [2]float64) float64 {
	if w.discrete(col) {
		return r[1] - r[0] + 1
	}
	return r[1] - r[0]
}

// restrictColumns carries fixed values and range limits through projections.
// A time bucket uses the restricted span, while a join still needs the
// original span to compare the two sides' coverage.
func (w *setWalker) restrictColumns(cols []column, f filter) []column {
	if len(cols) == 0 || len(f.terms) == 0 {
		return cols
	}
	out := slices.Clone(cols)
	for _, term := range f.terms {
		col, k, ok := fixedValues(term)
		if !ok {
			continue
		}
		for i := range out {
			c := &out[i]
			if c.name == col && (c.distinct <= 0 || c.distinct > k) {
				c.distinct = k
			}
		}
	}
	for i := range out {
		c := &out[i]
		r, ok := f.ranges[c.name]
		if !ok || !w.st.integral[c.name] && !w.st.timestamp[c.name] {
			continue
		}
		if w.filterTable == nil && w.st.owner[c.name] == "" {
			continue
		}
		b, _ := w.boundsOf(c.name)
		span := max(1, math.Ceil(w.spanOf(c.name, r)))
		if span < w.spanOf(c.name, b) && (c.limitedSpan <= 0 || c.limitedSpan > span) {
			c.limitedSpan = span
		}
	}
	return out
}

// fixedValues is the column a conjunct holds to constants, and how many:
// as equality, IN or an OR of those of one column.
func fixedValues(c string) (col string, k float64, ok bool) {
	c = unwrap(strings.TrimSpace(c))
	if branches := splitTop(c, " OR "); len(branches) > 1 {
		for _, b := range branches {
			bc, bk, bok := fixedValues(b)
			if !bok || (col != "" && bc != col) {
				return "", 0, false
			}
			col, k = bc, k+bk
		}
		return col, k, true
	}
	if m := inList.FindStringSubmatch(c); m != nil {
		return bareName(m[1]), float64(len(splitTop(m[2], ","))), true
	}
	if m := equalCompare.FindStringSubmatch(c); m != nil && !strings.ContainsAny(m[2], "(") {
		return bareName(m[1]), 1, true
	}
	return "", 0, false
}

// Split only on top-level ANDs that are not part of a BETWEEN.
func filterConjuncts(e string) []string {
	e = unwrap(strings.TrimSpace(e))
	var out []string
	depth, start, quote := 0, 0, false
	between := false
	for i := 0; i < len(e); i++ {
		switch c := e[i]; {
		case c == '\'':
			quote = !quote
		case quote:
		case c == '(':
			depth++
		case c == ')':
			depth--
		case depth == 0 && strings.HasPrefix(e[i:], " BETWEEN "):
			between = true
		case depth == 0 && strings.HasPrefix(e[i:], " AND "):
			if between {
				between = false
				continue
			}
			out = append(out, unwrap(strings.TrimSpace(e[start:i])))
			start = i + len(" AND ")
			i = start - 1
		}
	}
	out = append(out, unwrap(strings.TrimSpace(e[start:])))
	var expanded []string
	for _, c := range out {
		if m := betweenCompare.FindStringSubmatch(c); m != nil {
			expanded = append(expanded, m[1]+">="+strings.TrimSpace(m[2]), m[1]+"<="+strings.TrimSpace(m[3]))
		} else {
			expanded = append(expanded, c)
		}
	}
	return expanded
}

// unwrap removes parentheses around the whole of e.
func unwrap(e string) string {
	for len(e) > 1 && e[0] == '(' && e[len(e)-1] == ')' {
		depth, whole, quote := 0, true, false
		for i := 0; i < len(e)-1; i++ {
			if e[i] == '\'' {
				quote = !quote
			}
			if quote {
				continue
			}
			if e[i] == '(' {
				depth++
			} else if e[i] == ')' {
				depth--
			}
			if depth == 0 {
				whole = false
				break
			}
		}
		if !whole {
			break
		}
		e = strings.TrimSpace(e[1 : len(e)-1])
	}
	return e
}

const filterColumn = `((?:"?[A-Za-z_][A-Za-z0-9_]*"?\.)*"?[A-Za-z_][A-Za-z0-9_]*"?)`

var (
	rangeCompare   = regexp.MustCompile(`^` + filterColumn + `\s*(>=|<=|>|<)\s*(.+)$`)
	equalCompare   = regexp.MustCompile(`^` + filterColumn + `\s*=\s*(.+)$`)
	betweenCompare = regexp.MustCompile(`(?i)^` + filterColumn + `\s+BETWEEN\s+(.+?)\s+AND\s+(.+)$`)
	inList         = regexp.MustCompile(`(?i)^` + filterColumn + `\s+IN\s*\((.*)\)$`)
	dateLiteral    = regexp.MustCompile(`(?i)^(?:(?:DATE|TIMESTAMP)\s+)?'(\d{4}-\d{2}-\d{2})(?:[ T](\d{2}:\d{2}:\d{2}(?:\.\d+)?))?'(?:::\w+(?: WITH TIME ZONE)?)?$`)
)

// conjunctShare is what one conjunct of a filter keeps (see filtered);
// equal says it is an equality with constants, and known that this knows
// what it keeps.
func (w *setWalker) conjunctShare(c string) (share float64, equal, known bool) {
	upper := strings.ToUpper(c)
	switch {
	case strings.HasPrefix(upper, "NOT ") && strings.HasSuffix(upper, "IS NULL)"), strings.HasSuffix(upper, " IS NOT NULL"):
		return 1, false, true
	case strings.HasSuffix(upper, " IS NULL"):
		return nullShare, false, true
	case strings.Contains(c, "!=") || strings.Contains(c, "<>") || strings.Contains(upper, " NOT IN "):
		return 1, false, true
	}
	if branches := splitTop(c, " OR "); len(branches) > 1 {
		// Its branches' shares, summed: DuckDB takes an OR of the values a
		// store's city or a household's size may have for a fifth, which
		// keep a tenth or a quarter.
		sum := 0.0
		for _, b := range branches {
			f := w.conjunction(filterConjuncts(b))
			if f.deferred {
				f.share *= equalShare
			}
			sum += f.share
		}
		return min(sum, 1), false, true
	}
	if rangeCompare.MatchString(c) {
		return 0, false, false
	}
	if m := inList.FindStringSubmatch(c); m != nil {
		share, known := w.valuesShare(bareName(m[1]), float64(len(splitTop(m[2], ","))))
		return share, true, known
	}
	if m := equalCompare.FindStringSubmatch(c); m != nil && !strings.ContainsAny(m[2], "(") {
		share, known := w.valuesShare(bareName(m[1]), 1)
		return share, true, known
	}
	return unknownShare, false, true
}

// valuesShare is what equality of column col with one of k constants
// keeps: k over its distinct count, where known, or else over the values
// its bounds allow, for a discrete column (a year, a month, a date), which
// has no more. Its count is the filter's input's where that has it: a
// scan of dates DuckDB filtered to three years for the filter above it,
// one year and two months of the others, keeps that filter a third of its
// rows, not a two-hundredth of them.
func (w *setWalker) valuesShare(col string, k float64) (float64, bool) {
	for _, c := range w.filterIn {
		if c.name == col && c.distinct > 0 {
			return min(k/c.distinct, 1), true
		}
	}
	d := w.st.distinct[col]
	if w.filterTable != nil && w.st.owner[col] == "" {
		d = float64(w.filterTable.Distinct[col])
	}
	if d > 0 {
		return min(k/d, 1), true
	}
	if b, ok := w.boundsOf(col); ok && b[1] > b[0] && w.discrete(col) {
		return min(k/w.spanOf(col, b), 1), true
	}
	return 0, false
}

// constant is value, a constant compared to col, in the units of col's
// bounds: a number as it is, a date as days since 1970, a timestamp as
// microseconds.
func (w *setWalker) constant(col, value string) (float64, bool) {
	if f, err := strconv.ParseFloat(strings.Trim(value, "'"), 64); err == nil && finite(f) {
		return f, true
	}
	m := dateLiteral.FindStringSubmatch(value)
	if m == nil {
		return 0, false
	}
	layout, text := "2006-01-02", m[1]
	if m[2] != "" {
		layout, text = "2006-01-02 15:04:05", m[1]+" "+m[2]
	}
	at, err := time.Parse(layout, text)
	if err != nil {
		return 0, false
	}
	switch {
	case w.st.timestamp[col]:
		return float64(at.UnixMicro()), true
	case w.st.date[col]:
		return math.Floor(float64(at.Unix()) / 86400), true
	}
	return 0, false
}

// splitTop splits e at sep where sep is outside parentheses and quotes.
func splitTop(e, sep string) []string {
	var out []string
	depth, start, quote := 0, 0, false
	for i := 0; i < len(e); i++ {
		switch c := e[i]; {
		case c == '\'':
			quote = !quote
		case quote:
		case c == '(':
			depth++
		case c == ')':
			depth--
		case depth == 0 && strings.HasPrefix(e[i:], sep):
			out = append(out, e[start:i])
			start = i + len(sep)
		}
	}
	return append(out, e[start:])
}

// unnestFunction says a table in-out function is UNNEST, as DuckDB plans
// the UNNEST of a LATERAL join.
func unnestFunction(n *planNode) bool {
	return strings.EqualFold(strings.TrimSpace(strings.Join(n.strs("Name"), "")), "unnest")
}

// findUnnest is the first UNNEST in n's subtree, if any.
func findUnnest(n *planNode) *planNode {
	name := strings.ToUpper(n.Name)
	if name == "UNNEST" || name == "INOUT_FUNCTION" && unnestFunction(n) {
		return n
	}
	for _, c := range n.Children {
		if u := findUnnest(c); u != nil {
			return u
		}
	}
	return nil
}

// listValues is how many rows an UNNEST, n, makes of a row: as many as the
// list it unnests has, where the statement writes it (see writtenValues);
// within a delim join's subquery that takes its rows back by delimCols of
// its input's columns, as a FLATTEN of a row's object of as many columns
// does, as many as those (see delimScope); unnestValues otherwise. A
// report's four FLATTENs of people's objects made 6, 8.2, 20 and 19.2 rows of
// each, and took 6, 12, 20 and 26 of their columns back.
func listValues(n *planNode, delimCols int) float64 {
	if k, ok := writtenValues(n); ok {
		return k
	}
	if delimCols > 0 {
		return float64(delimCols)
	}
	return unnestValues
}

// writtenValues is how many values the list an UNNEST, n, unnests has where
// the statement writes it, as a report's FLATTEN of its row's own values
// does (list_value(a, b, c) makes three); ok is false otherwise.
func writtenValues(n *planNode) (values float64, ok bool) {
	var exprs []string
	for _, c := range n.Children {
		exprs = append(exprs, c.strs("Projections")...)
	}
	exprs = append(exprs, n.strs("Projections")...)
	for _, e := range exprs {
		if k := listArgs(e); k > 0 {
			return float64(k), true
		}
	}
	return 0, false
}

// listArgs is how many values a list_value(...) expression at the start of
// e lists, zero if e is not one.
func listArgs(e string) int {
	e = strings.TrimSpace(e)
	const head = "list_value("
	if !strings.HasPrefix(strings.ToLower(e), head) {
		return 0
	}
	depth, args, quote := 0, 1, byte(0)
	for i := len(head); i < len(e); i++ {
		c := e[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '(' || c == '[' || c == '{':
			depth++
		case c == ')' || c == ']' || c == '}':
			if depth == 0 {
				return args
			}
			depth--
		case c == ',' && depth == 0:
			args++
		}
	}
	return 0
}

// joinedDistinct gives the columns an inner join compares for equality
// the smaller of their distinct counts: a customer's nation joined to the
// nations of one region has that region's few.
func joinedDistinct(n *planNode, cols []column) []column {
	if !strings.EqualFold(strings.Join(n.strs("Join Type"), ""), "INNER") {
		return cols
	}
	out := slices.Clone(cols)
	for _, c := range n.strs("Conditions") {
		m := equality.FindStringSubmatch(c)
		if m == nil {
			continue
		}
		a, b := bareName(m[1]), bareName(m[2])
		least := math.Inf(1)
		for _, col := range out {
			if (col.name == a || col.name == b) && col.distinct > 0 {
				least = min(least, col.distinct)
			}
		}
		for i := range out {
			if (out[i].name == a || out[i].name == b) && !math.IsInf(least, 1) {
				out[i].distinct = least
			}
		}
	}
	return out
}

// bareName is a column's name without quotes or qualifier, in lower case.
func bareName(name string) string {
	name = strings.ToLower(strings.Trim(strings.TrimSpace(name), `"`))
	if k := strings.LastIndexByte(name, '.'); k >= 0 {
		name = strings.Trim(name[k+1:], `"`)
	}
	return name
}

// limitDistinct caps columns' distinct counts at an operator's rows.
func limitDistinct(cols []column, rows float64) []column {
	if rows <= 0 {
		return cols
	}
	out := make([]column, len(cols))
	for i, c := range cols {
		if c.distinct > rows {
			c.distinct = rows
		}
		out[i] = c
	}
	return out
}

// hold records that operator op, of kind (see heldFactors), holds rows of
// width bytes.
func (w *setWalker) hold(op, kind string, rows, width float64) {
	if rows > 0 && width > 0 && !w.st.observe {
		w.parts = append(w.parts, heldPart{op: op, rows: rows, bytes: rows * width * heldFactors[kind]})
	}
}

// tableOf is the one table of the statement's that has every column of
// cols, by name, if exactly one has.
func (w *setWalker) tableOf(cols []column) *Table {
	found := w.tablesOf(cols)
	if len(found) != 1 {
		return nil
	}
	return found[0]
}

// tablesOf are the statement's tables that have every column of cols, by
// name.
func (w *setWalker) tablesOf(cols []column) []*Table {
	var found []*Table
	for _, t := range w.st.tables {
		names := map[string]bool{}
		for _, c := range t.Columns {
			names[strings.ToLower(c.Name)] = true
		}
		all := len(cols) > 0
		for _, c := range cols {
			all = all && c.name != "" && names[c.name]
		}
		if all {
			found = append(found, t)
		}
	}
	return found
}

// identifier matches the names a scan's filters compare.
var identifier = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)

// scanTable is the table a scan reads, by the columns it projects and those
// its filters compare: a dashboard's campaigns and impressions both have
// campaign_id, which is all a scan of either for a join may project, and
// only the campaigns' scan filters by advertiser.
func (w *setWalker) scanTable(n *planNode, cols []column, filters []string) *Table {
	for _, key := range []string{"Table", "Table Name"} {
		name := strings.ToLower(strings.Join(n.strs(key), ""))
		if name == "" {
			continue
		}
		var found *Table
		matches := 0
		for _, t := range w.st.tables {
			if t.key() == name {
				return t
			}
			if bareName(name) == strings.ToLower(t.Name) {
				found, matches = t, matches+1
			}
		}
		if matches == 1 {
			return found
		}
	}
	if t := w.tableOf(cols); t != nil {
		return t
	}
	if len(w.st.tables) == 1 && physicalScan(strings.ToUpper(n.Name)) && len(cols) == 0 {
		return w.st.tables[0]
	}
	return w.tableOf(w.readColumns(nil, cols, filters))
}

// bindColumns resolves names shared by several tables against the table
// actually being read, including its own bounds and distinct counts.
func (w *setWalker) bindColumns(t *Table, cols []column) {
	for i := range cols {
		c := &cols[i]
		if c.name == "" || w.st.owner[c.name] != "" {
			continue
		}
		for _, src := range t.Columns {
			if strings.EqualFold(c.name, src.Name) {
				c.table, c.width = t.key(), memoryBytes(src.Type)
				c.distinct = float64(t.Distinct[c.name])
				c.domain, c.span = c.distinct, 0
				if b, ok := t.Bounds[c.name]; ok && b[1] >= b[0] && finite(b[1]-b[0]) {
					c.span = b[1] - b[0] + 1
				}
				break
			}
		}
	}
}

// readColumns includes columns read only to evaluate pushed-down filters.
// With no table yet identified, their names help identify the source.
func (w *setWalker) readColumns(t *Table, cols []column, filters []string) []column {
	if len(filters) == 0 {
		return cols
	}
	seen := columnSet{}
	for _, c := range cols {
		seen[c.name] = true
	}
	out := slices.Clone(cols)
	for _, f := range filters {
		for _, id := range identifier.FindAllString(literal.ReplaceAllString(f, ""), -1) {
			name := strings.ToLower(id)
			if seen[name] || w.st.width[name] == 0 {
				continue
			}
			seen[name] = true
			if t == nil {
				out = append(out, column{name: name})
				continue
			}
			for _, c := range t.Columns {
				if strings.EqualFold(c.Name, name) {
					out = append(out, column{name: name, width: memoryBytes(c.Type)})
					break
				}
			}
		}
	}
	return out
}

// distinctArg matches an aggregate over DISTINCT values of a column.
var distinctArg = regexp.MustCompile(`(?i)\(\s*DISTINCT\s+([^),]+)`)

// distinct records the pairs of groups and values that aggregates over
// DISTINCT values hold: DuckDB groups them as it groups rows (see
// groupEntries), keeping about every row of their input where the pairs are
// many (16 million rows of 200,000 strings held 715 MB) and next to nothing
// where they are few (a count of 1,000 values in 10 groups of 100 million
// rows held 125 MB); where how many is not known, every row.
func (w *setWalker) distinct(op string, aggs []string, in, groups []column, inRows float64) {
	for _, a := range aggs {
		m := distinctArg.FindStringSubmatch(a)
		if m == nil {
			continue
		}
		c := w.columns([]string{strings.TrimSpace(m[1])}, in)[0]
		entries := inRows
		if pairs := w.distinctCount(append(slices.Clone(groups), c)); pairs > 0 {
			entries = groupEntries(inRows, pairs, float64(w.st.threads))
		}
		w.hold(op+" DISTINCT", "distinct", entries, width(groups)+c.width+hashEntryBytes)
	}
}

// listAgg matches an aggregate that keeps every value of its input, in a
// list or a string, and its argument.
var listAgg = regexp.MustCompile(`(?i)^\s*(list|array_agg|string_agg|group_concat|listagg|histogram)\(\s*([^,)]+)`)

// listEntryBytes is what a value an aggregate keeps in a list takes beside
// itself: its list's segments and their headers. Lists of a hundred
// million values in ten million groups held 10.6 GB.
const listEntryBytes = 64

// lists records the values aggregates that keep them hold: every row of
// their input.
func (w *setWalker) lists(op string, aggs []string, in []column, inRows float64) {
	for _, a := range aggs {
		m := listAgg.FindStringSubmatch(a)
		if m == nil {
			continue
		}
		c := w.columns([]string{strings.TrimSpace(m[2])}, in)[0]
		w.hold(op+" LIST", "list", inRows, c.width+listEntryBytes)
	}
}

// encodedGroups is a fallback when neither statistics nor past runs
// tell us the number of groups. A dictionary with d values needs about
// log2(d) bits per row for its indices. Runs of equal values or skew
// can compress further, so blend that hint with the plan in log space
// instead of treating it as a bound or using it to estimate joins.
func (w *setWalker) encodedGroups(keys []column, estimate float64) float64 {
	if len(keys) == 0 || estimate <= 1 {
		return estimate
	}
	var bits float64
	for _, c := range keys {
		if c.distinct > 0 {
			bits += math.Log2(max(1, c.distinct))
			continue
		}
		if c.source == 0 {
			return estimate
		}
		t := w.scans[c.source-1].t
		size := t.ColumnBytes[c.name]
		if t.Rows <= 0 || size <= 0 {
			return estimate
		}
		bits += 8 * float64(size) / float64(t.Rows)
	}
	if bits >= math.Log2(estimate) {
		return estimate
	}
	return math.Sqrt(estimate * math.Exp2(bits))
}

// distinctCount gives the largest key its full weight and uses the square
// root of the remaining counts. Related columns such as city and state
// rarely produce the full Cartesian product.
func (w *setWalker) distinctCount(cols []column) float64 {
	if len(cols) == 0 {
		return 0
	}
	p, largest := 1.0, 1.0
	for _, c := range cols {
		d := c.distinct
		if d <= 0 {
			d = w.st.learned.distinctOf(groupingKey([]column{c}))
		}
		if d <= 0 || math.IsInf(d, 1) {
			d = c.span
		}
		if c.limitedSpan > 0 && w.st.integral[c.name] {
			if d <= 0 || d > c.limitedSpan {
				d = c.limitedSpan
			}
		}
		if d <= 0 {
			return 0
		}
		// Keep the largest count intact. Even a tiny rounding error at
		// a groupEntries threshold can change the assumed hash layout.
		if d > largest {
			d, largest = largest, d
		}
		p *= math.Sqrt(d)
		if p > 1e18 {
			return math.Inf(1)
		}
	}
	return p * largest
}

var internalEncoding = regexp.MustCompile(`(?i)^__internal_(?:de)?compress_(?:integral|string)(?:_[a-z0-9_]+)?\(\s*(#[0-9]+|"?[a-z_][a-z_0-9]*"?)\s*(?:,.*)?\)$`)

// columns resolves the expressions an operator lists: #i is the ith of its
// child's columns, a name a table's column, anything else an expression of
// planExprWidth.
func (w *setWalker) columns(exprs []string, in []column) []column {
	out := make([]column, len(exprs))
	for i, e := range exprs {
		e = strings.TrimSpace(e)
		if len(in) > 0 && strings.HasPrefix(e, "__internal_") {
			if m := internalEncoding.FindStringSubmatch(e); m != nil {
				e = m[1]
			}
		}
		if strings.HasPrefix(e, "#") {
			if j, err := strconv.Atoi(e[1:]); err == nil && j >= 0 && j < len(in) {
				out[i] = in[j]
				continue
			}
		}
		name := bareName(e)
		if wd, ok := w.st.width[name]; ok {
			match := -1
			for j, c := range in {
				if c.name == name {
					if match >= 0 {
						match = -2
						break
					}
					match = j
				}
			}
			if match >= 0 {
				out[i] = in[match]
				continue
			}
			out[i] = column{
				name: name, width: wd, distinct: w.st.distinct[name],
				table: w.st.owner[name], span: w.st.span[name], domain: w.st.distinct[name],
			}
			continue
		}
		out[i] = column{width: planExprWidth, span: w.timeSpan(e, in)}
	}
	return out
}

func width(cols []column) float64 {
	var w float64
	for _, c := range cols {
		w += max(c.width, planExprWidth/2)
	}
	return w
}

// Time units in microseconds, as for timestamp bounds.
var (
	timeUnits = map[string]float64{
		"second": 1e6, "minute": 60e6, "hour": 3600e6, "day": 86400e6,
		"week": 7 * 86400e6, "month": 28 * 86400e6,
		"quarter": 90 * 86400e6, "year": 365 * 86400e6,
	}
	timeTrunc  = regexp.MustCompile(`(?i)^date_trunc\('(\w+)',\s*"?(\w+|#[0-9]+)"?\)$`)
	timeDate   = regexp.MustCompile(`(?i)^CAST\("?(\w+|#[0-9]+)"? AS DATE\)$`)
	timePart   = regexp.MustCompile(`(?i)^(hour|dayofweek|isodow|dayofmonth|day|month|quarter)\("?(\w+|#[0-9]+)"?\)$`)
	timeBucket = regexp.MustCompile(`(?i)^time_bucket\(\s*(?:INTERVAL\s*)?'([0-9]+)\s+([a-z]+)'(?:::INTERVAL)?\s*,\s*"?(\w+|#[0-9]+)"?\s*\)$`)
)

// timeSpan estimates the number of time buckets surviving the filters on
// the source column. DuckDB may name the column by its input position.
func (w *setWalker) timeSpan(e string, in []column) float64 {
	if m := timePart.FindStringSubmatch(e); m != nil {
		switch strings.ToLower(m[1]) {
		case "hour":
			return 24
		case "dayofweek", "isodow":
			return 7
		case "dayofmonth", "day":
			return 31
		case "month":
			return 12
		case "quarter":
			return 4
		}
	}
	unit, col := 0.0, ""
	if m := timeTrunc.FindStringSubmatch(e); m != nil {
		unit, col = timeUnits[strings.ToLower(m[1])], strings.ToLower(m[2])
	} else if m := timeDate.FindStringSubmatch(e); m != nil {
		unit, col = timeUnits["day"], strings.ToLower(m[1])
	} else if m := timeBucket.FindStringSubmatch(e); m != nil {
		n, err := strconv.ParseFloat(m[1], 64)
		if err == nil && n > 0 {
			unit = n * timeUnits[strings.TrimSuffix(strings.ToLower(m[2]), "s")]
			col = strings.ToLower(m[3])
		}
	}
	if unit <= 0 || col == "" {
		return 0
	}
	var source column
	if strings.HasPrefix(col, "#") {
		if i, err := strconv.Atoi(col[1:]); err == nil && i >= 0 && i < len(in) {
			source = in[i]
			col = source.name
		}
	} else {
		for _, c := range in {
			if c.name == col {
				if source.name != "" {
					source = column{}
					break
				}
				source = c
			}
		}
	}
	if col == "" {
		return 0
	}
	span := w.st.span[col]
	if source.span > 0 {
		span = source.span
	}
	if source.limitedSpan > 0 {
		span = source.limitedSpan
	}
	if span <= 0 {
		return 0
	}
	if !w.st.timestamp[col] {
		unit /= 86400e6
	}
	return math.Ceil(span/max(unit, 1)) + 1
}

// product is the product of the columns' distinct counts, zero if any is
// unknown.
func product(cols []column) float64 {
	if len(cols) == 0 {
		return 0
	}
	p := 1.0
	for _, c := range cols {
		if c.distinct <= 0 {
			return 0
		}
		p *= c.distinct
		if p > 1e18 {
			return math.Inf(1)
		}
	}
	return p
}

// cardinality is the rows DuckDB estimates the operator outputs.
func (n *planNode) cardinality() (float64, bool) {
	s := strings.TrimLeft(strings.TrimSpace(strings.Join(n.strs("Estimated Cardinality"), "")), "~")
	s = strings.ReplaceAll(s, ",", "")
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || !finite(f) || f < 0 {
		return 0, false
	}
	return f, true
}

// strs reads an extra_info value: a list of strings, or a string of lines.
func (n *planNode) strs(key string) []string {
	raw, ok := n.Extra[key]
	if !ok {
		return nil
	}
	var list []string
	if json.Unmarshal(raw, &list) == nil {
		return list
	}
	var s string
	if json.Unmarshal(raw, &s) != nil || s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}
