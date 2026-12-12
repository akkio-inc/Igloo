package iddomain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MemoryStore keeps everything in memory, for tests and for servers
// without a metadata database.
type MemoryStore struct {
	mu       sync.Mutex
	version  int64
	catalog  Catalog
	counters map[string]counter
	leases   map[string]lease
	erased   map[string]int64
}

type counter struct {
	generation int
	next       int64
}

func checkAllocation(domain string, next, n int64) error {
	if next < 0 || next > MaxIDs {
		return fmt.Errorf("%w: ID domain %s has next id %d", ErrInvalid, domain, next)
	}
	if n > MaxIDs-next {
		return fmt.Errorf("ID domain %s %w", domain, ErrExhausted)
	}
	return nil
}

type lease struct {
	holder     string
	expires    time.Time
	token      int64
	reentrant  bool // only the legacy Lock operation can reenter by holder
	publishing bool // the dictionary append still holds this domain past expiry
}

// NewMemoryStore returns an empty store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{counters: map[string]counter{}, leases: map[string]lease{}, erased: map[string]int64{}}
}

func (m *MemoryStore) Load(context.Context) (*Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &Snapshot{Version: m.version, Catalog: m.catalog.clone()}, nil
}

func (m *MemoryStore) Version(context.Context) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.version, nil
}

func (m *MemoryStore) Update(_ context.Context, change func(*Catalog) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.catalog.clone()
	if err := change(&c); err != nil {
		return err
	}
	m.catalog = c
	m.version++
	return nil
}

func (m *MemoryStore) Allocate(_ context.Context, domain string, generation int, n int64) (int64, error) {
	if n <= 0 {
		return 0, fmt.Errorf("%w: allocate %d ids", ErrInvalid, n)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counters[domain]
	switch {
	case c.generation > generation:
		return 0, fmt.Errorf("%w: ID domain %s is at generation %d, not %d", ErrInvalid, domain, c.generation, generation)
	case c.generation < generation:
		c = counter{generation: generation}
	}
	if err := checkAllocation(domain, c.next, n); err != nil {
		return 0, err
	}
	first := c.next
	c.next += n
	m.counters[domain] = c
	return first, nil
}

func (m *MemoryStore) Next(_ context.Context, domain string) (int64, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counters[domain]
	return c.next, c.generation, nil
}

// leaseStore extends the built-in stores without changing Store or
// emulating token-checked renewal with Lock on older implementations.
type leaseStore interface {
	tryAcquire(context.Context, *Lease, bool) (bool, error)
	withLease(context.Context, *Lease, func() error) error
	release(*Lease)
}

// Lease identifies a single period of ownership of a domain.
type Lease struct {
	store          leaseStore
	domain, holder string
	ttl            time.Duration
	token          int64
}

// AcquireLease waits up to wait for exclusive ownership, even if holder
// is the same as a previous caller. Renew and Publish extend this acquisition.
func AcquireLease(ctx context.Context, s Store, domain, holder string, ttl, wait time.Duration) (*Lease, error) {
	store, ok := s.(leaseStore)
	if !ok {
		return nil, fmt.Errorf("%w: store does not support assignment lease tokens", ErrInvalid)
	}
	l := &Lease{store: store, domain: domain, holder: holder, ttl: ttl}
	if err := l.acquire(ctx, wait, false); err != nil {
		return nil, err
	}
	return l, nil
}

// Token increases with each acquisition of this domain, including after
// a release. Renewal leaves it unchanged.
func (l *Lease) Token() int64 { return l.token }

// Renew extends a live lease by its original ttl from now. On any error
// stop publishing. An expired or superseded lease returns ErrLeaseLost.
func (l *Lease) Renew(ctx context.Context) error { return l.store.withLease(ctx, l, nil) }

// Publish renews this acquisition and prevents another writer from
// acquiring the domain until appendIDs returns, even if the append takes
// longer than the lease. A stale writer gets ErrLeaseLost without running
// appendIDs and must recompute its candidates.
func (l *Lease) Publish(ctx context.Context, appendIDs func() error) error {
	return l.store.withLease(ctx, l, appendIDs)
}

// Release gives up this acquisition without disturbing a later one.
func (l *Lease) Release() { l.store.release(l) }

func (l *Lease) acquire(ctx context.Context, wait time.Duration, reentrant bool) error {
	if l.ttl <= 0 {
		return fmt.Errorf("%w: nonpositive lease duration", ErrInvalid)
	}
	err := waitLease(ctx, wait, func() (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return l.store.tryAcquire(ctx, l, reentrant)
	})
	return wrapBusy(l.domain, err)
}

func lock(ctx context.Context, s leaseStore, domain, holder string, ttl, wait time.Duration) (func(), error) {
	l := &Lease{store: s, domain: domain, holder: holder, ttl: ttl}
	if err := l.acquire(ctx, wait, true); err != nil {
		return nil, err
	}
	return l.Release, nil
}

func (m *MemoryStore) Lock(ctx context.Context, domain, holder string, ttl, wait time.Duration) (func(), error) {
	return lock(ctx, m, domain, holder, ttl, wait)
}

func (m *MemoryStore) tryAcquire(_ context.Context, l *Lease, reentrant bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	prev := m.leases[l.domain]
	if prev.publishing {
		return false, nil
	}
	if prev.expires.After(now) {
		if !reentrant || !prev.reentrant || prev.holder != l.holder {
			return false, nil
		}
	} else {
		if prev.token == math.MaxInt64 {
			return false, errors.New("assignment lease token exhausted")
		}
		prev.token++
	}
	l.token = prev.token
	m.leases[l.domain] = lease{holder: l.holder, expires: now.Add(l.ttl), token: l.token, reentrant: reentrant}
	return true, nil
}

func (m *MemoryStore) renew(ctx context.Context, l *Lease, publishing bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	cur := m.leases[l.domain]
	now := time.Now()
	if cur.token != l.token || cur.holder != l.holder || !cur.expires.After(now) {
		return ErrLeaseLost
	}
	if cur.publishing {
		return ErrBusy
	}
	cur.expires = now.Add(l.ttl)
	cur.publishing = publishing
	m.leases[l.domain] = cur
	return nil
}

func (m *MemoryStore) withLease(ctx context.Context, l *Lease, appendIDs func() error) error {
	if err := m.renew(ctx, l, appendIDs != nil); err != nil || appendIDs == nil {
		return err
	}
	// Pin only this domain. Unrelated assignments and catalog reads must
	// not wait for the dictionary's Iceberg commit.
	defer func() {
		m.mu.Lock()
		cur := m.leases[l.domain]
		cur.publishing = false
		m.leases[l.domain] = cur
		m.mu.Unlock()
	}()
	return appendIDs()
}

func (m *MemoryStore) release(l *Lease) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur := m.leases[l.domain]; cur.token == l.token && cur.holder == l.holder {
		m.leases[l.domain] = lease{token: l.token, publishing: cur.publishing}
	}
}

func (m *MemoryStore) Erased(_ context.Context, domain string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.erased[domain], nil
}

func (m *MemoryStore) MarkErased(_ context.Context, domain string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.erased[domain]++
	return nil
}

func (m *MemoryStore) Close() {}

func wrapBusy(domain string, err error) error {
	if errors.Is(err, ErrBusy) {
		return fmt.Errorf("ID domain %s %w", domain, ErrBusy)
	}
	return err
}

// PostgresStore keeps everything in the metadata database, in the schema
// igloo_iddomain, so every replica shares it.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// migrationKey serializes creating the tables across replicas starting at
// the same time.
const migrationKey int64 = 0x49676c6f6f494464 // "IglooIDd"

var migrations = []string{
	`CREATE SCHEMA IF NOT EXISTS igloo_iddomain`,
	// One row: the domains and members as JSON, and their version, which
	// every change increments.
	`CREATE TABLE IF NOT EXISTS igloo_iddomain.catalog (
		id         smallint PRIMARY KEY CHECK (id = 1),
		version    bigint NOT NULL,
		doc        jsonb NOT NULL,
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`INSERT INTO igloo_iddomain.catalog (id, version, doc) VALUES (1, 0, '{}') ON CONFLICT (id) DO NOTHING`,
	// The next id each domain hands out, which only goes up within a
	// generation.
	`CREATE TABLE IF NOT EXISTS igloo_iddomain.counters (
		domain     text PRIMARY KEY,
		generation integer NOT NULL,
		next_id    bigint NOT NULL CHECK (next_id >= 0 AND next_id <= 4294967296)
	)`,
	// Keep the last token even when the lease is released. Existing
	// leases were all acquired through the reentrant Lock API.
	`CREATE TABLE IF NOT EXISTS igloo_iddomain.leases (
		domain     text PRIMARY KEY,
		holder     text NOT NULL,
		expires_at timestamptz NOT NULL
	)`,
	`ALTER TABLE igloo_iddomain.leases
		ADD COLUMN IF NOT EXISTS token bigint NOT NULL DEFAULT 1,
		ADD COLUMN IF NOT EXISTS reentrant boolean NOT NULL DEFAULT true`,
	// How many times erasures deleted from each domain's dictionary.
	`CREATE TABLE IF NOT EXISTS igloo_iddomain.erasures (
		domain text PRIMARY KEY,
		times  bigint NOT NULL
	)`,
}

// OpenPostgres connects to url with a small pool of its own and creates the
// tables if needed.
func OpenPostgres(ctx context.Context, url string) (*PostgresStore, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationKey); err != nil {
			return err
		}
		for _, m := range migrations {
			if _, err := tx.Exec(ctx, m); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("create ID domain tables: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

func (s *PostgresStore) Load(ctx context.Context) (*Snapshot, error) {
	var (
		version int64
		doc     []byte
	)
	if err := s.pool.QueryRow(ctx, `SELECT version, doc FROM igloo_iddomain.catalog WHERE id = 1`).Scan(&version, &doc); err != nil {
		return nil, err
	}
	var c Catalog
	if err := json.Unmarshal(doc, &c); err != nil {
		return nil, fmt.Errorf("read ID domains: %w", err)
	}
	return &Snapshot{Version: version, Catalog: c}, nil
}

func (s *PostgresStore) Version(ctx context.Context) (int64, error) {
	var version int64
	err := s.pool.QueryRow(ctx, `SELECT version FROM igloo_iddomain.catalog WHERE id = 1`).Scan(&version)
	return version, err
}

// Update locks the row, so changes from several replicas apply one after
// the other.
func (s *PostgresStore) Update(ctx context.Context, change func(*Catalog) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var doc []byte
		if err := tx.QueryRow(ctx, `SELECT doc FROM igloo_iddomain.catalog WHERE id = 1 FOR UPDATE`).Scan(&doc); err != nil {
			return err
		}
		var c Catalog
		if err := json.Unmarshal(doc, &c); err != nil {
			return fmt.Errorf("read ID domains: %w", err)
		}
		if err := change(&c); err != nil {
			return err
		}
		doc, err := json.Marshal(&c)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE igloo_iddomain.catalog SET version = version + 1, doc = $1, updated_at = now() WHERE id = 1`, doc)
		return err
	})
}

func (s *PostgresStore) Allocate(ctx context.Context, domain string, generation int, n int64) (int64, error) {
	if n <= 0 {
		return 0, fmt.Errorf("%w: allocate %d ids", ErrInvalid, n)
	}
	var first int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO igloo_iddomain.counters (domain, generation, next_id) VALUES ($1, $2, 0)
			ON CONFLICT (domain) DO NOTHING`, domain, generation); err != nil {
			return err
		}
		var gen int
		var next int64
		if err := tx.QueryRow(ctx, `SELECT generation, next_id FROM igloo_iddomain.counters WHERE domain = $1 FOR UPDATE`, domain).Scan(&gen, &next); err != nil {
			return err
		}
		switch {
		case gen > generation:
			return fmt.Errorf("%w: ID domain %s is at generation %d, not %d", ErrInvalid, domain, gen, generation)
		case gen < generation:
			next = 0
		}
		if err := checkAllocation(domain, next, n); err != nil {
			return err
		}
		first = next
		_, err := tx.Exec(ctx, `UPDATE igloo_iddomain.counters SET generation = $2, next_id = $3 WHERE domain = $1`, domain, generation, next+n)
		return err
	})
	return first, err
}

func (s *PostgresStore) Next(ctx context.Context, domain string) (int64, int, error) {
	var next int64
	var gen int
	err := s.pool.QueryRow(ctx, `SELECT next_id, generation FROM igloo_iddomain.counters WHERE domain = $1`, domain).Scan(&next, &gen)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, nil
	}
	return next, gen, err
}

func (s *PostgresStore) Lock(ctx context.Context, domain, holder string, ttl, wait time.Duration) (func(), error) {
	return lock(ctx, s, domain, holder, ttl, wait)
}

func (s *PostgresStore) tryAcquire(ctx context.Context, l *Lease, reentrant bool) (bool, error) {
	// A publication can hold the row longer than the caller's wait. Skip
	// locked rows before the upsert so waitLease controls the deadline.
	err := s.pool.QueryRow(ctx, `INSERT INTO igloo_iddomain.leases AS old (domain, holder, expires_at, reentrant)
		SELECT $1, $2, clock_timestamp() + make_interval(secs => $3), $4
		WHERE NOT EXISTS (SELECT FROM igloo_iddomain.leases WHERE domain = $1)
		   OR EXISTS (SELECT FROM igloo_iddomain.leases WHERE domain = $1 FOR UPDATE SKIP LOCKED)
		ON CONFLICT (domain) DO UPDATE SET
			holder = EXCLUDED.holder, reentrant = EXCLUDED.reentrant,
			token = CASE WHEN old.expires_at > clock_timestamp() THEN old.token ELSE old.token + 1 END,
			expires_at = clock_timestamp() + make_interval(secs => $3)
		WHERE old.expires_at <= clock_timestamp()
			OR (old.reentrant AND EXCLUDED.reentrant AND old.holder = EXCLUDED.holder)
		RETURNING token`, l.domain, l.holder, l.ttl.Seconds(), reentrant).Scan(&l.token)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *PostgresStore) withLease(ctx context.Context, l *Lease, appendIDs func() error) error {
	// Check the wall clock after locking the row: waiting for a concurrent
	// transaction can outlast the lease even if it leaves the row unchanged.
	// Keep that same lock through publication in the dictionary.
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `WITH held AS MATERIALIZED (
				SELECT domain, expires_at FROM igloo_iddomain.leases
				WHERE domain = $1 AND holder = $2 AND token = $3 FOR UPDATE
			)
			UPDATE igloo_iddomain.leases AS l SET expires_at = clock_timestamp() + make_interval(secs => $4)
			FROM held WHERE l.domain = held.domain AND held.expires_at > clock_timestamp()`,
			l.domain, l.holder, l.token, l.ttl.Seconds())
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		if appendIDs != nil {
			return appendIDs()
		}
		return nil
	})
}

func (s *PostgresStore) release(l *Lease) {
	// A lease that cannot be let go now runs out at its expiry.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = s.pool.Exec(ctx, `UPDATE igloo_iddomain.leases SET expires_at = '-infinity'
		WHERE domain = $1 AND holder = $2 AND token = $3`, l.domain, l.holder, l.token)
}

func (s *PostgresStore) Erased(ctx context.Context, domain string) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT times FROM igloo_iddomain.erasures WHERE domain = $1`, domain).Scan(&n)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return n, err
}

func (s *PostgresStore) MarkErased(ctx context.Context, domain string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO igloo_iddomain.erasures (domain, times) VALUES ($1, 1)
		ON CONFLICT (domain) DO UPDATE SET times = igloo_iddomain.erasures.times + 1`, domain)
	return err
}

func (s *PostgresStore) Close() { s.pool.Close() }

var (
	_ Store = (*MemoryStore)(nil)
	_ Store = (*PostgresStore)(nil)
)
