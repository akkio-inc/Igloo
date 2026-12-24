package workload

import (
	"slices"
	"sync"
	"time"
)

// What statements cost, from their runs. A statement that takes a second alone
// has no reason to wait for one that takes a minute: in arrival order, a
// dashboard's short queries at ten times the data waited behind its heavy ones
// for most of their time. The controller learns the CPU time of each shape's
// runs, favoring the faster ones since a run beside others takes more than
// it would alone, and uses it twice: a statement waits in line by when it would
// end if it started when it came and ran alone, not by when it came (see
// Limits.Expect), and a shape that takes next to nothing does not wait in line
// at all (see Light). Over the dashboard's 96 queries the
// slowest tenth took 94 s rather than 102, and they ran 2,800 s in all rather
// than 3,370.

// costRuns is how many of a shape's latest runs Expect and Light look at.
const costRuns = 8

// LightCPU is the CPU time under which a run makes its shape light.
const LightCPU = time.Second

// costs are the CPU times of each shape's latest runs.
type costs struct {
	mu    sync.Mutex
	cores int
	below time.Duration
	runs  map[string][]time.Duration
}

// WeighCosts makes the controller order its line by what statements cost on
// cores cores (see Expect), and treats those whose estimated CPU time is
// below light as light (see Light). Zero
// cores turn the order off and zero light turns the second off. It is set
// once, before statements run.
func (c *Controller) WeighCosts(cores int, light time.Duration) {
	c.costs.cores, c.costs.below = max(cores, 0), max(light, 0)
}

// ObserveCost records the CPU time, over all of DuckDB's threads, that a run
// of a statement of shape took on this replica; the server seeds them from
// the query history when it starts.
func (c *Controller) ObserveCost(shape string, cpu time.Duration) {
	if c == nil || shape == "" || cpu < 0 {
		return
	}
	k := &c.costs
	k.mu.Lock()
	defer k.mu.Unlock()
	runs := k.runs[shape]
	if cpu > 0 {
		// A run that read nothing is only ever all it has (see ObserveEmpty).
		runs = slices.DeleteFunc(runs, func(d time.Duration) bool { return d == 0 })
	}
	runs = append(runs, cpu)
	if len(runs) > costRuns {
		runs = runs[len(runs)-costRuns:]
	}
	putHistory(&k.runs, shape, runs)
}

// cpu uses the lower quartile for a repeat and the upper quartile for
// unfamiliar literals. With fewer than four runs, keep the fastest and
// slowest respectively. After that a single outlier cannot set either cost.
func (k *costs) cpu(shape string, upper bool) (time.Duration, bool) {
	var recent [costRuns]time.Duration
	k.mu.Lock()
	n := copy(recent[:], k.runs[shape])
	k.mu.Unlock()
	if n == 0 {
		return 0, false
	}
	slices.Sort(recent[:n])
	i := n / 4
	if upper {
		i = n - 1 - i
	}
	return recent[i], true
}

// Expect estimates how long a statement takes alone from its recent CPU
// times and the replica's cores. It is zero for a shape not seen yet.
func (c *Controller) Expect(shape string) time.Duration {
	if c == nil || shape == "" || c.costs.cores == 0 {
		return 0
	}
	cpu, ok := c.costs.cpu(shape, false)
	if !ok {
		return 0
	}
	return cpu / time.Duration(c.costs.cores)
}

// Cost returns where a statement waits in line (see Expect) and whether it is light
// (see Light), by the runs of the same text with the same literals if there are any,
// and otherwise by the slower runs alike but for their literals (see Reserve).
func (c *Controller) Cost(exact, shape string) (expect time.Duration, light bool) {
	key := c.Alike(exact, shape)
	if c == nil || key == "" {
		return 0, false
	}
	k := &c.costs
	cpu, ok := k.cpu(key, exact != "" && key != exact)
	if !ok {
		return 0, false
	}
	if k.cores > 0 {
		expect = cpu / time.Duration(k.cores)
	}
	return expect, k.below > 0 && cpu < k.below
}

// Light reports whether a statement's estimated CPU time falls below the
// threshold WeighCosts gave. A shape not seen yet is not light.
func (c *Controller) Light(shape string) bool {
	if c == nil || shape == "" || c.costs.below == 0 {
		return false
	}
	cpu, ok := c.costs.cpu(shape, false)
	return ok && cpu < c.costs.below
}
