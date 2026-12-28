package engine

// Copies of the table files queries keep reading, in DuckDB's own format,
// which scans read in place of the Parquet (see
// extensions/rb/src/rb_decoded.cpp, which keeps them and says why a copy
// cannot go stale). TPC-H's 22 queries over 10 GB, warm, on 8 threads of a
// Graviton4, ran 1.6 times as fast, for a little over 60% of the CPU.
//
// This process makes them, one file at a time, once queries have read a file
// twice, of the columns they read. They share the read cache's disk and its
// limit (see measureCache): they take at most half of it, or
// IGLOO_DECODED_CACHE_SIZE, and nothing until files are worth copying. What
// queries read of them is held in DuckDB's memory, within its limit, as any
// other table's blocks are. They do not outlive the process.

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/config"
)

const (
	// decodedSubdir is the copies' directory in IGLOO_CACHE_DIR. Open deletes
	// what it finds there, copies on or off.
	decodedSubdir = "decoded"
)

// DecodedSettle is how long a file waits for its copy once queries have read it
// often enough: a dashboard's other queries say meanwhile which more of its
// columns they read, or it would be copied again for each. A variable, for tests.
var DecodedSettle = 30 * time.Second

// DecodedMinFile is the size of the smallest file copied: a copy takes half a
// megabyte, however few its rows. Maintenance merges small files into larger
// ones, which are. A variable, for tests.
var DecodedMinFile = 1 << 20

// DecodedLookEvery is how often Igloo looks for a file worth copying. A variable,
// for tests.
var DecodedLookEvery = time.Second

// decodedCache is the loop that makes the copies, and their part of the disk.
type decodedCache struct {
	dir string
	// maxSize is IGLOO_DECODED_CACHE_SIZE, or 0 for half of what the read cache
	// may take.
	maxSize uint64
	// blocks is the read cache's directory, or "" without one.
	blocks string
	// both is what the copies and the read cache's blocks may take together,
	// share what the copies may of it, spare the room there is or could be
	// for more of them, and floor the free space that making them leaves on
	// the disk, as of the last measurement: nothing before the first.
	both, share, spare, floor atomic.Uint64
	// measured is whether that was since the last look for a file to copy.
	measured atomic.Bool
	// stats is the copies' state as of the last look, for the metrics.
	stats atomic.Pointer[DecodedStats]

	cancel context.CancelFunc
	done   chan struct{}
}

// decodedDir returns the copies' directory, or "" when they are off.
func decodedDir(cfg config.Config) string {
	if cfg.Cache.DecodedSize < 0 || cfg.Cache.Dir == "" {
		return ""
	}
	return filepath.Join(cfg.Cache.Dir, decodedSubdir)
}

// openDecodedCache deletes an earlier process's copies, which hold rows no
// erasure request would reach, and sets the cache up, if copies are on.
func (e *Engine) openDecodedCache(ctx context.Context, cfg config.Config) error {
	if err := removeCopies(cfg.Cache.Dir); err != nil {
		return err
	}
	dir := decodedDir(cfg)
	if dir == "" || !e.bitmaps {
		return nil
	}
	if err := checkWritable(dir); err != nil {
		return err
	}
	if _, err := e.decodedCall(ctx, fmt.Sprintf("SELECT * FROM system.main.igloo_decoded_cache_open(%s, %s, %d, %d)",
		literal(dir), literal(cfg.Storage.Root()), DecodedSettle.Milliseconds(), DecodedMinFile)); err != nil {
		return err
	}
	e.decoded = &decodedCache{dir: dir, maxSize: uint64(cfg.Cache.DecodedSize), done: make(chan struct{})}
	e.decoded.stats.Store(&DecodedStats{})
	if e.cache != nil {
		e.decoded.blocks = e.cache.dir
	}
	return nil
}

func removeCopies(dir string) error {
	dir = filepath.Join(dir, decodedSubdir)
	left, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	for _, copied := range left {
		if strings.Contains(copied.Name(), ".duckdb") {
			err = errors.Join(err, os.Remove(filepath.Join(dir, copied.Name())))
		}
	}
	return err
}

// startDecodedCache makes copies until Close.
func (e *Engine) startDecodedCache(log *slog.Logger) {
	d := e.decoded
	loop, cancel := context.WithCancel(context.Background())
	d.cancel = cancel
	go func() {
		defer close(d.done)
		t := time.NewTicker(DecodedLookEvery)
		defer t.Stop()
		var measured time.Time
		for {
			if e.cache == nil && time.Since(measured) >= cacheMeasureInterval {
				// Without a read cache, which measures the disk for both.
				measured = time.Now()
				if err := d.measure(e.cfg.Cache); err != nil {
					log.Warn("cannot measure the disk of the copies of table files", "err", err)
				}
			}
			select {
			case <-loop.Done():
				return
			case <-t.C:
			}
			if err := e.copyFiles(loop, log); err != nil && loop.Err() == nil {
				level := slog.LevelWarn
				if strings.Contains(err.Error(), "HTTP 404") {
					// Its table was dropped since queries read it.
					level = slog.LevelDebug
				}
				log.Log(loop, level, "could not copy a table file into DuckDB's format", "err", err)
			}
			if s, err := e.DecodedStats(loop); err == nil {
				d.stats.Store(&s)
			}
		}
	}()
	log.Info("copying the table files queries keep reading into DuckDB's format", "dir", d.dir)
}

// copyFiles copies the files worth copying now that there is room for, the most
// read first, or deletes the copies if other files need their disk.
func (e *Engine) copyFiles(ctx context.Context, log *slog.Logger) error {
	d := e.decoded
	for ctx.Err() == nil {
		size := dirBytes(d.dir)
		total, avail, err := DiskSpace(d.dir)
		if err != nil {
			return err
		}
		share := d.share.Load()
		s, err := e.DecodedStats(ctx)
		if err != nil {
			return err
		}
		d.stats.Store(&s)
		// Both caches leave 5% of the disk free: with half of that gone,
		// something else is filling it.
		if s.Files > 0 && (share == 0 || avail < total/40) {
			log.Warn("deleting the copies of table files: their disk is almost full", "dir", d.dir, "bytes", size, "disk_free", avail)
			d.share.Store(0)
			return e.clearDecodedCache(ctx)
		}
		// A file there was no room for may fit since. Listing a large cache's
		// blocks takes a while, so not at every look.
		if !d.measured.Swap(false) && s.Waiting == 0 {
			return nil
		}
		room := max(size, s.Bytes)
		if floor := d.floor.Load(); avail > floor {
			room += avail - floor
		}
		// Other files may have gone and left more space free than when the
		// disk was measured. The caches may take no more of it for that: a
		// Kubernetes volume's sizeLimit, passed, ends the pod.
		if both, blocks := d.both.Load(), dirBytes(d.blocks); both > blocks {
			share = min(share, both-blocks)
		} else {
			share = 0
		}
		path, err := e.decodedCall(ctx, fmt.Sprintf("SELECT * FROM system.main.igloo_decoded_cache_copy(%d)", min(room, share)))
		if err != nil || path == nil {
			return err
		}
	}
	return nil
}

// measure measures the copies' disk when no read cache shares it.
func (d *decodedCache) measure(cfg config.Cache) error {
	total, avail, err := DiskSpace(d.dir)
	if err != nil {
		return err
	}
	d.divide(total, avail, 0, 0, uint64(cfg.MaxSize), cfg.Dedicated)
	return nil
}

// divide is cacheLimits for a read cache that shares its disk and its limit with
// the copies: it sets their share, and returns what is left for the read cache's
// blocks, which take used bytes, and how many of those are to go now: what is
// over IGLOO_CACHE_SIZE, or the room that files worth copying want. The
// extension evicts only when a read misses, and once all that queries read is in
// the cache, none does. Of blocks in use only what is over goes: copies take the
// room of the unread bytes that no query has read for a while. Blocks of files
// that have copies are soon among them.
func (d *decodedCache) divide(total, avail, used, unread, maxSize uint64, dedicated bool) (limit, reserve, give uint64) {
	if d == nil {
		limit, reserve = cacheLimits(total, avail, used, maxSize, dedicated)
		return limit, reserve, over(used, maxSize)
	}
	stats := d.stats.Load()
	// The directory does not name those deleted that a transaction still reads.
	copies := max(dirBytes(d.dir), stats.Bytes)
	both, reserve := cacheLimits(total, avail, used+copies, maxSize, dedicated)
	spare := both - min(both, used+copies) + unread
	share, kept := copiesShare(both, copies, min(stats.Wanted, spare), d.maxSize)
	d.spare.Store(min(spare, share-min(share, copies)))
	d.both.Store(both)
	d.floor.Store(reserve)
	d.share.Store(share)
	d.measured.Store(true)
	if share == 0 {
		// The copies are to go (see copyFiles) and leave the blocks their room.
		limit, reserve = cacheLimits(total, avail+copies, used, maxSize, dedicated)
		return limit, reserve, over(used, maxSize)
	}
	limit, wanted := both-min(both, max(copies, kept)), kept-min(copies, kept)
	give = max(min(wanted, used-min(used, limit)), min(used, over(used+copies, maxSize)))
	return limit, reserve + wanted, give
}

// over is by how much bytes pass IGLOO_CACHE_SIZE, if it is set. The extension
// watches the disk's free space, not what it has cached, so it goes over when
// other files leave the disk: and Kubernetes evicts a pod for a volume over its
// sizeLimit.
func over(bytes, maxSize uint64) uint64 {
	if maxSize == 0 {
		return 0
	}
	return bytes - min(bytes, maxSize)
}

// copiesShare returns what copies of table files may take of the bytes the read
// cache and they may take together, and what of it the read cache must leave
// them: what they have, and what files that found no room want. So a read cache
// whose files no query reads twice, which has no use for copies, keeps it all.
// Copies that alone take what both may, because other files came to fill the
// disk, are to go.
func copiesShare(both, copies, wanted, maxSize uint64) (share, kept uint64) {
	if copies >= both {
		return 0, 0
	}
	share = both / 2
	if maxSize > 0 {
		share = min(share, maxSize)
	}
	return share, min(share, copies+wanted)
}

// clearDecodedCache deletes every copy. A transaction that has read one keeps
// them open until it ends, though no file names them any longer, as it keeps the
// rows it holds in memory.
func (e *Engine) clearDecodedCache(ctx context.Context) error {
	if e.isBackground || e.cfg.Cache.Dir == "" {
		return nil
	}
	var err error
	if e.decoded == nil {
		// Unless Open could not, it has deleted what an earlier process left.
		err = removeCopies(e.cfg.Cache.Dir)
	} else {
		_, err = e.decodedCall(ctx, "SELECT * FROM system.main.igloo_decoded_cache_clear()")
	}
	if err != nil {
		return fmt.Errorf("delete the copies of table files: %w", err)
	}
	return nil
}

// stopDecodedCache stops making copies and deletes them.
func (e *Engine) stopDecodedCache() {
	d := e.decoded
	if d == nil {
		return
	}
	d.cancel()
	// This interrupts a copy being made, which the loop waits for.
	_, err := e.decodedCall(context.Background(), "SELECT * FROM system.main.igloo_decoded_cache_close()")
	<-d.done
	if err != nil {
		e.log.Warn("could not delete the copies of table files; the next start does", "err", err)
	}
}

// DecodedStats says what the copies hold and how scans used them: files read
// from a copy (Hits), those with none (Misses), and those whose copy could
// not do what the scan asked (HandedOver); the copies that gave way to others
// (Evicted); the bytes to make room for (Wanted), of files that found none and
// that could have it; and the files to copy now (Waiting).
type DecodedStats struct {
	Files, Bytes, Hits, Misses, HandedOver, Evicted, Wanted, Waiting uint64
}

// DecodedStats returns the copies' state, zero when they are off.
func (e *Engine) DecodedStats(ctx context.Context) (DecodedStats, error) {
	if e.decoded == nil {
		return DecodedStats{}, nil
	}
	v, err := e.decodedCall(ctx, fmt.Sprintf("SELECT system.main.igloo_decoded_cache_stats(%d)", e.decoded.spare.Load()))
	if err != nil {
		return DecodedStats{}, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return DecodedStats{}, fmt.Errorf("read the copies' state: got %T", v)
	}
	n := func(name string) uint64 { u, _ := m[name].(uint64); return u }
	return DecodedStats{Files: n("files"), Bytes: n("bytes"), Hits: n("hits"), Misses: n("misses"),
		HandedOver: n("handed_over"), Evicted: n("evicted"), Wanted: n("wanted"), Waiting: n("waiting")}, nil
}

// decodedCall returns the one value query returns.
func (e *Engine) decodedCall(ctx context.Context, query string) (any, error) {
	c, err := e.connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	defer c.Close() //nolint:errcheck
	rows, err := c.(*duckdb.Conn).QueryContext(ctx, query, nil)
	if err != nil {
		return nil, err
	}
	defer rows.Close() //nolint:errcheck
	dest := make([]driver.Value, 1)
	if err := rows.Next(dest); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, err
	}
	return dest[0], nil
}
