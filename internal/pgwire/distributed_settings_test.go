package pgwire

import (
	"context"
	"database/sql/driver"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/config"
	"github.com/akkio-inc/igloo/internal/engine"
)

type countingSettingsEngine struct {
	Engine
	connects atomic.Int32
}

func (e *countingSettingsEngine) Connect(ctx context.Context) (*duckdb.Conn, error) {
	e.connects.Add(1)
	return e.Engine.Connect(ctx)
}

// TestDistributedSettingsCachesBaselineAndAllowsMemoryLimit verifies that
// distributedSettings caches duckdb_settings() baseline once per engine (not
// re-opening a fresh connection on every query), retries after a canceled first
// call, treats memory_limit and max_memory as harmless, and still rejects
// unknown session setting changes.
func TestDistributedSettingsCachesBaselineAndAllowsMemoryLimit(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(ctx, config.Config{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close() //nolint:errcheck
	wrapped := &countingSettingsEngine{Engine: eng}
	srv := &Server{engine: wrapped}

	conn, err := eng.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close() //nolint:errcheck
	sess := &session{conn: conn}

	// Canceled first call must not permanently latch failure.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := srv.distributedSettings(canceledCtx, sess); err == nil {
		t.Fatal("expected canceled context error")
	}

	// First live call fetches baseline via Connect; subsequent calls hit cache.
	if _, err := srv.distributedSettings(ctx, sess); err != nil {
		t.Fatalf("first distributedSettings: %v", err)
	}
	before := wrapped.connects.Load()
	for range 5 {
		if _, err := srv.distributedSettings(ctx, sess); err != nil {
			t.Fatalf("cached distributedSettings: %v", err)
		}
	}
	if got := wrapped.connects.Load(); got != before {
		t.Errorf("baseline settings not cached: Connect called %d times, want %d", got, before)
	}

	// Changing memory_limit / max_memory must be accepted as harmless.
	for _, stmt := range []string{"SET memory_limit = '512MB'", "SET max_memory = '512MB'"} {
		if _, err := conn.ExecContext(ctx, stmt, nil); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
		if _, err := srv.distributedSettings(ctx, sess); err != nil {
			t.Errorf("distributedSettings rejected %s: %v", stmt, err)
		}
	}

	// Changing a compute-affecting setting not forwarded to workers must still fail.
	if _, err := conn.ExecContext(ctx, "SET SESSION pivot_limit = 10", []driver.NamedValue{}); err != nil {
		t.Fatalf("set pivot_limit: %v", err)
	}
	if _, err := srv.distributedSettings(ctx, sess); err == nil {
		t.Error("expected distributedSettings to reject pivot_limit change")
	}
}

// TestDistributedSettingsIgnoresOwnSettings checks that the settings Igloo
// moves itself as it runs do not keep statements from the workers: the
// baseline is read once, and the read cache's reserve moves with its disk.
func TestDistributedSettingsIgnoresOwnSettings(t *testing.T) {
	ctx := context.Background()
	cfg := newViewCatalog(t).cfg
	cfg.Cache.Dir, cfg.DuckDB.TempDir = t.TempDir(), t.TempDir()
	eng, err := engine.Open(ctx, cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close() //nolint:errcheck
	conn, err := eng.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close() //nolint:errcheck
	srv, sess := &Server{engine: eng}, &session{conn: conn}
	if _, err := srv.distributedSettings(ctx, sess); err != nil {
		t.Fatal(err)
	}
	have, err := settingValues(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"cache_httpfs_min_disk_bytes_for_cache": "123456789", "cache_httpfs_type": "noop", "memory_limit": "1234MiB",
	} {
		if _, ok := have[name]; !ok {
			t.Logf("no setting %s: the cache_httpfs extension is not installed", name)
			continue
		}
		if _, err := conn.ExecContext(ctx, "SET GLOBAL "+name+" = '"+value+"'", nil); err != nil {
			t.Fatal(err)
		}
		if _, err := srv.distributedSettings(ctx, sess); err != nil {
			t.Errorf("after a change to %s: %v", name, err)
		}
	}
}
