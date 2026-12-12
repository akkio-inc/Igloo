// Package activity tracks whether Igloo is doing work: running statements
// or a maintenance pass. The scale-to-zero gateway (internal/gateway) reads
// it over HTTP so that it never stops Igloo in the middle of a query.
package activity

import (
	"sync"
	"time"
)

// Tracker counts work in progress and remembers when work last started or
// ended. A nil *Tracker records nothing.
type Tracker struct {
	mu      sync.Mutex
	running int64
	last    time.Time
}

// New returns a tracker that has been idle since now.
func New() *Tracker {
	return &Tracker{last: time.Now()}
}

// Begin marks the start of some work. Call the returned function when it
// ends.
func (t *Tracker) Begin() (end func()) {
	if t == nil {
		return func() {}
	}
	t.change(1)
	return sync.OnceFunc(func() { t.change(-1) })
}

// Publish the count and time together so the last end cannot make a long
// statement look like a long idle interval.
func (t *Tracker) change(delta int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.running += delta
	t.last = time.Now()
}

// Snapshot reports how much work is running and how long it has been since
// work last started or ended.
func (t *Tracker) Snapshot() (running int64, idle time.Duration) {
	if t == nil {
		return 0, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.running, time.Since(t.last)
}
