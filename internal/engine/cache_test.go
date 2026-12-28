package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/akkio-inc/igloo/internal/config"
	"github.com/akkio-inc/igloo/internal/erasure"
	"github.com/akkio-inc/igloo/internal/prefetch"
)

const gib = 1 << 30

func TestCacheLimits(t *testing.T) {
	cases := []struct {
		name                        string
		total, avail, used, maxSize uint64
		dedicated                   bool
		wantLimit, wantReserve      uint64
	}{
		{"half of the free space", 100 * gib, 60 * gib, 0, 0, false, 30 * gib, 30 * gib},
		{"the same after the cache filled up", 100 * gib, 30 * gib, 30 * gib, 0, false, 30 * gib, 30 * gib},
		{"less once other files grow", 100 * gib, 10 * gib, 30 * gib, 0, false, 20 * gib, 20 * gib},
		{"at most 100 GiB", 2048 * gib, 1500 * gib, 0, 0, false, 100 * gib, 1400 * gib},
		{"nothing on a nearly full disk", 100 * gib, 4 * gib, 0, 0, false, 0, 5 * gib},
		{"IGLOO_CACHE_SIZE", 100 * gib, 60 * gib, 0, 10 * gib, false, 10 * gib, 50 * gib},
		{"IGLOO_CACHE_SIZE above the 100 GiB cap", 2048 * gib, 1500 * gib, 0, 500 * gib, false, 500 * gib, 1000 * gib},
		{"IGLOO_CACHE_SIZE takes at most half of the free space", 100 * gib, 60 * gib, 0, 1024 * gib, false, 30 * gib, 30 * gib},
		{"IGLOO_CACHE_SIZE on a small disk", 30 * gib, 20 * gib, 0, 45 * gib, false, 10 * gib, 10 * gib},
		{"and the same once full", 30 * gib, 10 * gib, 10 * gib, 45 * gib, false, 10 * gib, 10 * gib},
		{"a volume of its own fills to IGLOO_CACHE_SIZE", 50 * gib, 50 * gib, 0, 45 * gib, true, 45 * gib, 5 * gib},
		{"and stays there once full", 50 * gib, 5 * gib, 45 * gib, 45 * gib, true, 45 * gib, 5 * gib},
		{"or to 100 GiB without it", 200 * gib, 200 * gib, 0, 0, true, 100 * gib, 100 * gib},
		{"and still keeps 5% free", 50 * gib, 50 * gib, 0, 1024 * gib, true, 47.5 * gib, 2.5 * gib},
	}
	for _, c := range cases {
		limit, reserve := cacheLimits(c.total, c.avail, c.used, c.maxSize, c.dedicated)
		if limit != c.wantLimit || reserve != c.wantReserve {
			t.Errorf("%s: got limit %d GiB, reserve %d GiB; want %d GiB, %d GiB",
				c.name, limit/gib, reserve/gib, c.wantLimit/gib, c.wantReserve/gib)
		}
	}
}

// TestCopiesShare checks how the read cache and copies of table files divide what
// they may take: together never more than the read cache alone would.
func TestCopiesShare(t *testing.T) {
	cases := []struct {
		name                          string
		both, copies, wanted, maxSize uint64
		wantShare, wantKept           uint64
	}{
		{"nothing to copy leaves the read cache all", 90 * gib, 0, 0, 0, 45 * gib, 0},
		{"copies take their place", 90 * gib, 10 * gib, 0, 0, 45 * gib, 10 * gib},
		{"and room for those that found none", 90 * gib, 10 * gib, 5 * gib, 0, 45 * gib, 15 * gib},
		{"up to half", 90 * gib, 40 * gib, 500 * gib, 0, 45 * gib, 45 * gib},
		{"or IGLOO_DECODED_CACHE_SIZE", 90 * gib, 10 * gib, 500 * gib, 20 * gib, 20 * gib, 20 * gib},
		{"which is no more than half", 90 * gib, 10 * gib, 500 * gib, 80 * gib, 45 * gib, 45 * gib},
		{"copies that alone take what both may go", 10 * gib, 12 * gib, 0, 0, 0, 0},
		{"no room for either", 0, 0, 0, 0, 0, 0},
	}
	for _, c := range cases {
		share, kept := copiesShare(c.both, c.copies, c.wanted, c.maxSize)
		if share != c.wantShare || kept != c.wantKept {
			t.Errorf("%s: got share %d GiB, kept %d GiB; want %d GiB, %d GiB", c.name, share/gib, kept/gib, c.wantShare/gib, c.wantKept/gib)
		}
	}
}

// TestBlocksGiveWayToCopies checks that a read cache that is full makes room for
// files worth copying, of the blocks no query has read for a while, and only then.
func TestBlocksGiveWayToCopies(t *testing.T) {
	root := t.TempDir()
	d := &decodedCache{dir: filepath.Join(root, decodedSubdir)}
	d.stats.Store(&DecodedStats{})
	blocks := filepath.Join(root, cacheSubdir)
	if err := os.MkdirAll(blocks, 0o750); err != nil {
		t.Fatal(err)
	}
	const block = 1 << 10
	for i := range 90 {
		name := filepath.Join(blocks, prefetch.BlockName(fmt.Sprintf("s3://b/%d.parquet", i%9), int64(i)*block, block))
		// The earlier written, the later read: the first 60 in the last ten minutes.
		read := time.Now().Add(-time.Duration(i) * 10 * time.Second)
		if err := errors.Join(os.WriteFile(name, make([]byte, block), 0o600), os.Chtimes(name, read, read)); err != nil {
			t.Fatal(err)
		}
	}
	writing := filepath.Join(blocks, prefetch.BlockName("s3://b/new.parquet", 0, block)+".tmp")
	if err := errors.Join(os.WriteFile(writing, nil, 0o600), os.Chtimes(writing, time.Unix(0, 0), time.Unix(0, 0))); err != nil {
		t.Fatal(err)
	}
	give := func(wanted uint64) uint64 {
		d.stats.Store(&DecodedStats{Wanted: wanted})
		// 90 blocks of a cache of 100 on a disk of its own.
		used, unread := fileBytes(blocks, time.Now().Add(-blockUnread))
		_, _, n := d.divide(1000*block, 910*block, used, unread, 100*block, true)
		return n
	}
	if n := give(0); n != 0 {
		t.Errorf("with nothing to copy, %d bytes are to go", n)
	}
	if n := give(8 * block); n != 0 {
		t.Errorf("with room for what is wanted, %d bytes are to go", n)
	}
	if n := give(1000 * block); n != 30*block {
		t.Errorf("with much to copy, %d blocks are to go, want the 30 no query has read for ten minutes", n/block)
	}
	// The room there is, and that of those 30.
	if spare := d.spare.Load(); spare != 40*block {
		t.Errorf("there is room for %d blocks' worth of copies, want 40", spare/block)
	}
	if n := dropOldest(blocks, give(30*block)); n != 20*block {
		t.Errorf("dropped %d blocks, want 20", n/block)
	}
	for i := range 90 {
		_, err := os.Stat(filepath.Join(blocks, prefetch.BlockName(fmt.Sprintf("s3://b/%d.parquet", i%9), int64(i)*block, block)))
		if gone := errors.Is(err, os.ErrNotExist); gone != (i >= 70) {
			t.Errorf("block %d, read %d seconds ago: %v", i, 10*i, err)
		}
	}
	if _, err := os.Stat(writing); err != nil {
		t.Errorf("a block being written: %v", err)
	}
	// Copies made while the disk seemed to have room, on a volume of 100: what
	// is over goes, though nothing more is wanted.
	d.stats.Store(&DecodedStats{})
	if err := errors.Join(os.MkdirAll(d.dir, 0o750), os.WriteFile(filepath.Join(d.dir, "1.duckdb"), make([]byte, 45*block), 0o600)); err != nil {
		t.Fatal(err)
	}
	if limit, _, n := d.divide(1000*block, 885*block, dirBytes(blocks), 0, 100*block, true); n != 15*block || limit != 55*block {
		t.Errorf("over the limit: blocks may take %d, %d are to go; want 55 and 15", limit/block, n/block)
	}
	if limit, _, n := (*decodedCache)(nil).divide(1000*block, 910*block, 90*block, 90*block, 100*block, true); n != 0 || limit != 100*block {
		t.Errorf("without copies: limit %d, %d to go", limit, n)
	}
	if _, _, n := (*decodedCache)(nil).divide(1000*block, 880*block, 120*block, 0, 100*block, true); n != 20*block {
		t.Errorf("without copies, over the limit: %d blocks to go, want 20", n/block)
	}
}

// TestCopiesGoBeforeBlocks checks that when other files fill the disk the
// copies go and the read cache's blocks keep their room.
func TestCopiesGoBeforeBlocks(t *testing.T) {
	d := &decodedCache{dir: t.TempDir()}
	d.stats.Store(&DecodedStats{Files: 1})
	const block = 1 << 10
	if err := os.WriteFile(filepath.Join(d.dir, "1.duckdb"), make([]byte, 25*block), 0o600); err != nil {
		t.Fatal(err)
	}
	// Spill files left 20 of a disk of 100 that has 25 of copies and 3 of blocks.
	limit, reserve, give := d.divide(100*block, 20*block, 3*block, 0, 0, false)
	if d.share.Load() != 0 || limit != 24*block || reserve != 24*block || give != 0 {
		t.Errorf("copies may take %d, blocks %d leaving %d, %d are to go; want 0, 24, 24 and 0",
			d.share.Load()/block, limit/block, reserve/block, give/block)
	}
	// A disk full without the copies too.
	if limit, _, _ := d.divide(1000*block, 2*block, 3*block, 0, 0, false); limit != 0 {
		t.Errorf("on a full disk blocks may take %d", limit/block)
	}
	// Deleted, with a transaction still reading them: the blocks may not take their room yet.
	if err := os.Remove(filepath.Join(d.dir, "1.duckdb")); err != nil {
		t.Fatal(err)
	}
	d.stats.Store(&DecodedStats{Bytes: 25 * block})
	if limit, _, _ := d.divide(1000*block, 900*block, 75*block, 0, 100*block, true); limit != 75*block {
		t.Errorf("beside copies still open blocks may take %d, want 75", limit/block)
	}
}

// TestCacheTurnedOffIsDeleted checks that Open deletes what a cache that is off
// now had kept, and nothing else.
func TestCacheTurnedOffIsDeleted(t *testing.T) {
	dir := t.TempDir()
	cached := []string{filepath.Join(cacheSubdir, prefetch.BlockName("s3://b/1.parquet", 0, 1)),
		filepath.Join(decodedSubdir, "1.duckdb"), filepath.Join(decodedSubdir, "2.duckdb.new")}
	others := []string{filepath.Join(cacheSubdir, "notes"), filepath.Join(decodedSubdir, "notes")}
	for _, name := range append(slices.Clone(cached), others...) {
		name = filepath.Join(dir, name)
		if err := errors.Join(os.MkdirAll(filepath.Dir(name), 0o750), os.WriteFile(name, []byte("rows"), 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.Config{}
	cfg.Cache.Leftover, cfg.DuckDB.TempDir = dir, t.TempDir()
	e, err := Open(t.Context(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close() //nolint:errcheck
	for i, name := range append(slices.Clone(cached), others...) {
		_, err := os.Stat(filepath.Join(dir, name))
		if gone := errors.Is(err, os.ErrNotExist); gone != (i < len(cached)) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestCopiesHaveAnIdentity checks that a replica whose only cache on disk is its
// copies tells erasure requests so.
func TestCopiesHaveAnIdentity(t *testing.T) {
	for _, c := range []struct {
		ephemeral bool
		want      string
	}{{false, "disk:"}, {true, erasure.PodCache}} {
		e := &Engine{decoded: &decodedCache{dir: filepath.Join(t.TempDir(), decodedSubdir)}}
		e.cfg.Cache.Ephemeral = c.ephemeral
		id, _, save, err := e.CacheIdentity()
		if err != nil || !strings.HasPrefix(id, c.want) || save == nil {
			t.Errorf("ephemeral %t: got %q, %v", c.ephemeral, id, err)
		}
		if again, _, _, err := e.CacheIdentity(); err != nil || again != id {
			t.Errorf("then %q, %v", again, err)
		}
	}
}

func TestCacheStatements(t *testing.T) {
	stmts := cacheStatements("/var/lib/igloo/cache/blocks", "s3://my.bucket/ware'house/", 42, true, 0)
	got := joined(stmts)
	for _, want := range []string{
		"SET GLOBAL cache_httpfs_cache_directory = '/var/lib/igloo/cache/blocks'",
		"SET GLOBAL cache_httpfs_min_disk_bytes_for_cache = 42",
		"SET GLOBAL cache_httpfs_enable_cache_validation = true",
		"SET GLOBAL cache_httpfs_evict_policy = 'lru_sp'",
		"SET GLOBAL cache_httpfs_parallel_read_mode = 'duckdb_task_scheduler'",
		"SET GLOBAL enable_external_file_cache = true",
		`SELECT cache_httpfs_add_exclusion_regex('^(?!s3://my\.bucket/ware''house/)')`,
		`SELECT cache_httpfs_add_exclusion_regex('^s3://my\.bucket/ware''house/_igloo_shuffle/')`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	// Whatever fails later, listings, handles and sizes are never cached.
	for i, stmt := range cacheOffStatements()[1:] {
		if stmts[i] != stmt {
			t.Errorf("statement %d is %q, want %q", i, stmts[i], stmt)
		}
	}
	if last := stmts[len(stmts)-1]; last != "SET GLOBAL cache_httpfs_type = 'on_disk'" {
		t.Errorf("the cache should be switched on last, not %q", last)
	}
	// On a full disk the extension is configured but left passing reads
	// through.
	if got := joined(cacheStatements("/c", "s3://b/w/", 42, true, 8)); !strings.Contains(got, "cache_httpfs_parallel_read_mode = 'internal_thread_pool'") ||
		!strings.Contains(got, "cache_httpfs_max_fanout_subrequest = 8") || strings.Contains(got, "duckdb_task_scheduler") {
		t.Errorf("a worker's reads: %s", got)
	}
	stmts = cacheStatements("/c", "s3://b/w/", 42, false, 0)
	if last := stmts[len(stmts)-1]; last != "SET GLOBAL cache_httpfs_type = 'noop'" {
		t.Errorf("a paused cache should end in noop, not %q", last)
	}
}

func TestCacheAdjustments(t *testing.T) {
	c := &readCache{reserve: 10, on: true}
	if got := c.adjustments(10, true, 5); len(got) != 0 {
		t.Errorf("nothing changed, yet %q", got)
	}
	if got := c.adjustments(20, true, 5); !slices.Equal(got, []string{"SET GLOBAL cache_httpfs_min_disk_bytes_for_cache = 20"}) {
		t.Errorf("new reserve: %q", got)
	}
	pause := []string{"SET GLOBAL cache_httpfs_type = 'noop'", "SELECT cache_httpfs_clear_cache()"}
	if got := c.adjustments(10, false, 5); !slices.Equal(got, pause) {
		t.Errorf("full disk: %q", got)
	}

	c.on = false
	if got := c.adjustments(10, false, 0); len(got) != 0 {
		t.Errorf("paused and empty, yet %q", got)
	}
	if got := c.adjustments(10, false, 5); !slices.Equal(got, pause) {
		t.Errorf("paused at start with blocks left from before: %q", got)
	}
	if got := c.adjustments(10, true, 0); !slices.Equal(got, []string{"SET GLOBAL cache_httpfs_type = 'on_disk'"}) {
		t.Errorf("room again: %q", got)
	}
}

// recorder stands in for DuckDB, failing the statements in fail.
type recorder struct {
	ran  []string
	fail []string
}

func (r *recorder) exec(stmt string) error {
	r.ran = append(r.ran, stmt)
	for _, f := range r.fail {
		if strings.HasPrefix(stmt, f) {
			return errors.New("refused")
		}
	}
	return nil
}

func s3Config(dir string) config.Config {
	return config.Config{
		Cache:   config.Cache{Dir: dir},
		Storage: config.Storage{Type: config.StorageS3, Location: "s3://bucket/warehouse"},
	}
}

func TestSetupCache(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dir := t.TempDir()

	e, r := &Engine{}, &recorder{}
	if err := e.setupCache(r.exec, s3Config(dir), log); err != nil {
		t.Fatal(err)
	}
	if e.cache == nil || e.cache.dir != filepath.Join(dir, "blocks") {
		t.Fatalf("cache not set up in %s: %+v", dir, e.cache)
	}
	if r.ran[0] != "LOAD cache_httpfs" || !slices.Equal(r.ran[1:], cacheStatements(e.cache.dir, "s3://bucket/warehouse/", e.cache.reserve, e.cache.on, 0)) {
		t.Errorf("ran %q", r.ran)
	}
	if entries, _ := os.ReadDir(e.cache.dir); len(entries) != 0 {
		t.Errorf("the writability probe was left behind: %v", entries)
	}

	off := []struct {
		name string
		cfg  config.Config
	}{
		{"no directory", s3Config("")},
		{"Azure", func() config.Config { c := s3Config(dir); c.Storage.Type = config.StorageAzure; return c }()},
		{"unwritable directory", s3Config(filepath.Join(dir, "blocks", "not-a-dir", "x"))},
	}
	if err := os.WriteFile(filepath.Join(dir, "blocks", "not-a-dir"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range off {
		e, r := &Engine{}, &recorder{}
		if err := e.setupCache(r.exec, c.cfg, log); err != nil || e.cache != nil || len(r.ran) != 0 {
			t.Errorf("%s: cache %+v, ran %q, err %v", c.name, e.cache, r.ran, err)
		}
	}

	// Without the extension, Igloo runs uncached.
	e, r = &Engine{}, &recorder{fail: []string{"LOAD"}}
	if err := e.setupCache(r.exec, s3Config(dir), log); err != nil || e.cache != nil || len(r.ran) != 1 {
		t.Errorf("failed load: cache %+v, ran %q, err %v", e.cache, r.ran, err)
	}

	// A setting the extension rejects turns it into plain httpfs.
	e, r = &Engine{}, &recorder{fail: []string{"SET GLOBAL cache_httpfs_evict_policy"}}
	if err := e.setupCache(r.exec, s3Config(dir), log); err != nil || e.cache != nil {
		t.Errorf("failed setting: cache %+v, err %v", e.cache, err)
	}
	if tail := r.ran[len(r.ran)-len(cacheOffStatements()):]; !slices.Equal(tail, cacheOffStatements()) {
		t.Errorf("cache not turned off after a failed setting: %q", tail)
	}

	// If it cannot even be turned off, Igloo must not start with it.
	e, r = &Engine{}, &recorder{fail: []string{"SET GLOBAL cache_httpfs_enable_glob_cache"}}
	if err := e.setupCache(r.exec, s3Config(dir), log); err == nil {
		t.Error("an extension stuck caching listings must stop startup")
	}
}

func TestDirBytes(t *testing.T) {
	dir := t.TempDir()
	for name, size := range map[string]int{"a": 100, "b": 23} {
		if err := os.WriteFile(filepath.Join(dir, name), make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "lost+found"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got := dirBytes(dir); got != 123 {
		t.Errorf("got %d bytes, want 123", got)
	}
	if got := dirBytes(filepath.Join(dir, "missing")); got != 0 {
		t.Errorf("missing directory: got %d", got)
	}
}

func TestDiskSpace(t *testing.T) {
	total, avail, err := diskSpace(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if total == 0 || avail > total {
		t.Errorf("total %d, available %d", total, avail)
	}
}

func TestCacheMetrics(t *testing.T) {
	e := &Engine{}
	reg := prometheus.NewRegistry()
	reg.MustRegister(e.Metrics()...)
	if n, err := testutil.GatherAndCount(reg, "igloo_cache_size_bytes", "igloo_cache_limit_bytes"); err != nil || n != 2 {
		t.Fatalf("got %d metrics, %v", n, err)
	}

	e.cache = &readCache{}
	e.cache.size.Store(7)
	e.cache.limit.Store(9)
	want := `
# HELP igloo_cache_size_bytes Bytes of object storage data cached on local disk, measured every 5 minutes.
# TYPE igloo_cache_size_bytes gauge
igloo_cache_size_bytes 7
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "igloo_cache_size_bytes"); err != nil {
		t.Error(err)
	}
}

// TestSetupPrefetch starts the prefetcher with the read cache when
// IGLOO_PREFETCH is on, with its metrics among the engine's, and not
// otherwise.
func TestSetupPrefetch(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, on := range []bool{false, true} {
		cfg := s3Config(t.TempDir())
		cfg.Prefetch.Enabled = on
		e := &Engine{}
		if err := e.setupCache((&recorder{}).exec, cfg, log); err != nil {
			t.Fatal(err)
		}
		if (e.Prefetcher() != nil) != on {
			t.Fatalf("IGLOO_PREFETCH=%v: prefetcher %v", on, e.Prefetcher())
		}
		reg := prometheus.NewRegistry()
		reg.MustRegister(e.Metrics()...)
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, f := range families {
			found = found || f.GetName() == "igloo_prefetch_bytes_total"
		}
		if found != on {
			t.Errorf("IGLOO_PREFETCH=%v: prefetch metrics %v", on, found)
		}
		if p := e.Prefetcher(); p != nil {
			p.Close()
		}
	}
	// Without the cache, nothing to read ahead into.
	cfg := s3Config("")
	cfg.Prefetch.Enabled = true
	e := &Engine{}
	if err := e.setupCache((&recorder{}).exec, cfg, log); err != nil || e.Prefetcher() != nil {
		t.Errorf("without a cache: %v %v", err, e.Prefetcher())
	}
	if _, err := (&objectOpener{}).open(context.Background(), "s3:/bucket"); err == nil {
		t.Error("opened a path without a bucket and key")
	}
}

// TestCacheIdentity keeps the read cache's ID and purge token in a file
// beside it, whatever the host name, so a container made again on the
// same volume goes on with its cache; a file from before purge tokens
// keeps its ID on the machine it names.
func TestCacheIdentity(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dir := t.TempDir()
	e := &Engine{}
	if err := e.setupCache((&recorder{}).exec, s3Config(dir), log); err != nil {
		t.Fatal(err)
	}
	id, token, save, err := e.CacheIdentity()
	if err != nil || !strings.HasPrefix(id, "disk:") || !strings.HasPrefix(token, "t:") || save == nil {
		t.Fatalf("first: %q %q %v", id, token, err)
	}
	again, againToken, _, err := e.CacheIdentity()
	if err != nil || again != id || againToken != token {
		t.Errorf("again: %q %q, want %q %q (%v)", again, againToken, id, token, err)
	}
	if err := save("disk:other", "t:new"); err != nil {
		t.Fatal(err)
	}
	if got, gotToken, _, err := e.CacheIdentity(); err != nil || got != "disk:other" || gotToken != "t:new" {
		t.Errorf("after save: %q %q %v", got, gotToken, err)
	}
	file := filepath.Join(filepath.Dir(e.cache.dir), cacheIDFile)
	if err := os.WriteFile(file, []byte("disk:old "+machineID()+"\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	got, gotToken, _, err := e.CacheIdentity()
	if err != nil || got != "disk:old" || !strings.HasPrefix(gotToken, "t:") {
		t.Errorf("a file from before tokens, on its machine: %q %q %v", got, gotToken, err)
	}
	if b, _ := os.ReadFile(file); strings.TrimSpace(string(b)) != got+" "+gotToken {
		t.Errorf("the file now: %q", b)
	}
	// Without a cache on disk, the process's own.
	if id, _, save, err := (&Engine{}).CacheIdentity(); err != nil || save != nil || !strings.HasPrefix(id, "memory:") {
		t.Errorf("without a cache on disk: %q %v %v", id, save != nil, err)
	}

	// On a volume that goes with the pod: an ID of that kind, kept across
	// restarts in the pod.
	cfg := s3Config(t.TempDir())
	cfg.Cache.Ephemeral = true
	pod := &Engine{}
	if err := pod.setupCache((&recorder{}).exec, cfg, log); err != nil {
		t.Fatal(err)
	}
	podID, podToken, _, err := pod.CacheIdentity()
	if err != nil || !strings.HasPrefix(podID, "pod:") {
		t.Fatalf("on a volume that goes with the pod: %q %v", podID, err)
	}
	if again, againToken, _, err := pod.CacheIdentity(); err != nil || again != podID || againToken != podToken {
		t.Errorf("restarted in its pod: %q %q, want %q %q (%v)", again, againToken, podID, podToken, err)
	}
}

// TestMeasureAgain checks that a small cache is measured often and a large one
// for a hundredth of a core.
func TestMeasureAgain(t *testing.T) {
	for took, want := range map[time.Duration]time.Duration{
		time.Millisecond:       time.Second,
		400 * time.Millisecond: 40 * time.Second,
		2 * time.Second:        time.Minute,
	} {
		if got := measureAgain(took); got != want {
			t.Errorf("after %s: %s, want %s", took, got, want)
		}
	}
}
