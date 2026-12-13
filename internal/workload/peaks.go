package workload

import (
	"context"
	"time"
)

// SampleMemory reads, every interval until ctx ends, the memory that
// DuckDB holds for running statements (read), and keeps for each statement
// running under the controller's limits the most of its share of it: its
// peak, which its release returns. A peak is exact for a statement alone.
// Beside others it is an estimate, bounded by what the statement allocated
// when learning from a completed run (see FootprintOf).
func (c *Controller) SampleMemory(ctx context.Context, every time.Duration, read func(context.Context) (int64, error)) {
	if c == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if held, err := read(ctx); err == nil {
			c.sample(held)
		}
	}
}

// sampleBytes bounds the conversion even when the sample rounds up to 2^63.
func (w *waiter) sampleBytes(held int64) int64 {
	if w.share >= float64(held) {
		return held
	}
	return int64(w.share)
}

// sample keeps the shares of statements still running. A rise as another
// starts belongs to the newcomer first, even if it reserved nothing. Using
// only reservations would keep teaching it the same small reservation.
func (c *Controller) sample(held int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	held = max(0, held)
	weight := func(w *waiter) float64 { return float64(max(w.memory, c.budget/minReservationShare, 1)) }
	// Summing only live shares drops those released or moved to workers
	// since the last sample. A newcomer may take a sample to start growing.
	var prior, entering, total float64
	for w := range c.active {
		prior += w.share
		total += weight(w)
		if w.share == 0 {
			entering += weight(w)
		}
	}
	delta := float64(held) - prior
	c.held, c.uncovered = held, 0
	for w := range c.active {
		switch {
		case len(c.active) == 1:
			w.share = float64(held)
		case delta < 0:
			w.share *= float64(held) / prior
		case entering > 0:
			if w.share == 0 {
				w.share = delta * weight(w) / entering
			}
		default:
			// With no new arrivals there is less evidence. Use reservations
			// up to their sum and split any excess growth evenly.
			extra := min(delta, max(0, float64(held)-total))
			w.share += (delta-extra)*weight(w)/total + extra/float64(len(c.active))
		}
		share := w.sampleBytes(held)
		c.uncovered += max(0, share-w.memory)
		w.peak = max(w.peak, share)
		w.sampled = true
	}
	if len(c.queue) > 0 {
		// Those waiting for the memory to empty may start now.
		c.admit()
	}
}
