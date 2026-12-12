package audit

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"
)

// MemoryStore keeps the most recent records of one replica in memory, for
// servers without a metadata database.
type MemoryStore struct {
	mu      sync.Mutex
	queries history[Query]
	logins  history[Login]
	compute []Compute
}

// Default bounds of a MemoryStore.
const (
	MemoryQueries = 10_000
	MemoryLogins  = 10_000
)

// NewMemoryStore keeps up to maxQueries queries and maxLogins logins,
// dropping the oldest.
func NewMemoryStore(maxQueries, maxLogins int) *MemoryStore {
	return &MemoryStore{queries: history[Query]{limit: maxQueries}, logins: history[Login]{limit: maxLogins}}
}

func (m *MemoryStore) WriteQueries(_ context.Context, qs []Query) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries.append(qs)
	return nil
}

func (m *MemoryStore) WriteLogins(_ context.Context, ls []Login) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logins.append(ls)
	return nil
}

func (m *MemoryStore) Queries(_ context.Context, v Viewer, p Page) ([]Query, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Query
	for i := m.queries.size - 1; i >= 0; i-- {
		q := *m.queries.at(i)
		if visible(v, q.User) && p.includes(q.Start, q.ID) {
			out = append(out, q)
		}
	}
	return limit(sortNewest(out, func(q Query) (time.Time, string) { return q.Start, q.ID }), p.Limit), nil
}

func (m *MemoryStore) Logins(_ context.Context, v Viewer, p Page) ([]Login, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Login
	for i := m.logins.size - 1; i >= 0; i-- {
		x := *m.logins.at(i)
		if visible(v, x.User) && p.includes(x.Time, x.ID) {
			out = append(out, x)
		}
	}
	return limit(sortNewest(out, func(x Login) (time.Time, string) { return x.Time, x.ID }), p.Limit), nil
}

func (m *MemoryStore) Prune(_ context.Context, before time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries.prune(func(q Query) bool { return q.Start.Before(before) })
	m.logins.prune(func(x Login) bool { return x.Time.Before(before) })
	m.compute = dropOlder(m.compute, func(c Compute) bool { return c.Day.Add(24 * time.Hour).Before(before) })
	return nil
}

func (m *MemoryStore) Close() {}

func visible(v Viewer, user string) bool { return v.All || user == v.User }

// includes reports whether a record at t with id belongs on the page.
func (p Page) includes(t time.Time, id string) bool {
	if !p.Since.IsZero() && t.Before(p.Since) {
		return false
	}
	if !p.Until.IsZero() && !t.Before(p.Until) {
		return false
	}
	if !p.AfterTime.IsZero() && !(t.Before(p.AfterTime) || t.Equal(p.AfterTime) && id < p.AfterID) {
		return false
	}
	return true
}

// history stores records in insertion order. The oldest entry is at
// head, regardless of the records' timestamps. Allocate on the first write.
type history[T any] struct {
	buf               []T
	head, size, limit int
}

func (h *history[T]) at(i int) *T { return &h.buf[(h.head+i)%h.limit] }

func (h *history[T]) append(records []T) {
	if h.limit <= 0 || len(records) == 0 {
		return
	}
	if h.buf == nil {
		h.buf = make([]T, h.limit)
	}
	if len(records) >= h.limit {
		copy(h.buf, records[len(records)-h.limit:])
		h.head, h.size = 0, h.limit
		return
	}
	for i := range records {
		*h.at(h.size) = records[i]
		if h.size < h.limit {
			h.size++
		} else {
			h.head = (h.head + 1) % h.limit
		}
	}
}

// Records may arrive out of time order. Compact in logical order, then
// release every discarded reference, including across the wrap point.
func (h *history[T]) prune(old func(T) bool) {
	kept := 0
	for i := range h.size {
		item := h.at(i)
		if !old(*item) {
			if kept != i {
				*h.at(kept) = *item
			}
			kept++
		}
	}
	var zero T
	for i := kept; i < h.size; i++ {
		*h.at(i) = zero
	}
	h.size = kept
}

func dropOlder[T any](s []T, old func(T) bool) []T {
	out := s[:0]
	for _, r := range s {
		if !old(r) {
			out = append(out, r)
		}
	}
	return out
}

// sortNewest orders records newest first, then by descending ID, the order
// pages continue in.
func sortNewest[T any](s []T, key func(T) (time.Time, string)) []T {
	slices.SortFunc(s, func(a, b T) int {
		ta, ia := key(a)
		tb, ib := key(b)
		if c := tb.Compare(ta); c != 0 {
			return c
		}
		return strings.Compare(ib, ia)
	})
	return s
}

func limit[T any](s []T, n int) []T {
	if n > 0 && len(s) > n {
		return s[:n]
	}
	return s
}
