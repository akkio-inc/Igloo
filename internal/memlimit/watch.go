package memlimit

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// DuckDB keeps to its memory_limit only for the memory its buffer manager
// tracks. Some operators allocate outside it: a reservoir sample (USING
// SAMPLE n ROWS) of 600,000 rows of 60 text columns peaked at 7.8 GB under a
// 500 MB limit, and one of a million rows of a 384-column table took a
// replica on a 32 GB machine down with it. So Igloo also watches what the
// process can still allocate, and when that runs low cancels the statement
// that has run longest (see Watch) rather than wait for the kernel to kill
// the process, and every session with it.

// Low is the memory left, of total, below which Watch sheds work: a
// sixteenth of it, at least 256 MiB. Memory runs out at hundreds of
// megabytes a second when it does: on a 61 GiB machine, a statement that
// took DuckDB 8.5 GiB past its limit was canceled with 1.6 GiB left, under
// a second before it would have run out, when Low was a thirty-second.
func Low(total int64) int64 {
	return max(total/16, 256<<20)
}

// Critical is the memory left, of total, below which the watch gives up on a
// statement it canceled that has not stopped, and the process exits rather
// than page until the machine stops answering: a sixty-fourth of total, a
// quarter of Low, at least 64 MiB.
func Critical(total int64) int64 {
	return max(total/64, 64<<20)
}

// watchEvery is how often Watch checks what is left while there is enough of
// it. Samples that did not fit a container of 3.4 GB took 2 to 3 GB a second:
// checked 200 ms apart, memory was often all but gone when it was first seen
// low, and the kernel killed Igloo in 6 samples of 32, where it did in none of
// 43 checked 20 ms apart.
//
// Once memory is low, Watch checks a tenth as often. A canceled statement goes
// on for up to 0.3 s, in a step of DuckDB's that does not look, and others
// canceled meanwhile, for what it still takes, are lost for nothing.
const watchEvery = 20 * time.Millisecond

// settle is how long Watch gives a canceled statement to let go of its
// memory before it sheds again, unless memory keeps running out faster.
const settle = 15 * time.Second

// Watch checks every watchEvery what the process can still allocate
// (Available) and, while that is below Low(total), calls shed, which
// cancels work and reports whether it did. After shedding it waits for the
// memory to come back. While memory stays low it waits up to settle,
// shedding sooner if what is left falls by another half of Low(total)
// or crosses below Critical(total). It returns when ctx ends, and does
// nothing when total is 0.
func Watch(ctx context.Context, total int64, shed func(available int64) bool) {
	watch(ctx, total, watchEvery, Available, shed)
}

// WatchFunc is Watch with what the process can still allocate read from
// available, and every for watchEvery, for tests of what shed cancels.
func WatchFunc(ctx context.Context, total int64, every time.Duration, available func() (int64, bool), shed func(available int64) bool) {
	watch(ctx, total, every, available, shed)
}

func watch(ctx context.Context, total int64, every time.Duration, available func() (int64, bool), shed func(int64) bool) {
	if total <= 0 {
		return
	}
	low, critical := Low(total), Critical(total)
	t := time.NewTicker(every)
	defer t.Stop()
	var shedAt time.Time
	var shedLeft int64
	var wasCritical bool
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		left, ok := available()
		if !ok {
			continue
		}
		if left >= low || (left < critical && !wasCritical) {
			shedAt = time.Time{}
		}
		wasCritical = left < critical
		if left >= low {
			t.Reset(every)
			continue
		}
		t.Reset(10 * every)
		if !shedAt.IsZero() && time.Since(shedAt) < settle && left > shedLeft-low/2 {
			continue
		}
		if shed(left) {
			shedAt, shedLeft = time.Now(), left
		}
	}
}

// Available returns the memory the process can still allocate before the
// kernel's out-of-memory killer acts: the least of what its cgroups'
// limits leave of what they hold and the kernel cannot take back at once
// (usage less reclaimable) and the machine's MemAvailable. ok is false when
// none of these can be read, as outside Linux.
func Available() (int64, bool) {
	return available("/")
}

func available(root string) (int64, bool) {
	var left int64
	ok := false
	lower := func(n int64) {
		if !ok || n < left {
			left, ok = n, true
		}
	}
	if n, found := meminfoField(filepath.Join(root, "proc/meminfo"), "MemAvailable:"); found {
		lower(n)
	}
	data, err := os.ReadFile(filepath.Join(root, "proc/self/cgroup"))
	if err == nil {
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			parts := strings.SplitN(line, ":", 3)
			if len(parts) != 3 {
				continue
			}
			switch {
			case parts[0] == "0" && parts[1] == "":
				for _, dir := range candidates(filepath.Join(root, "sys/fs/cgroup"), parts[2]) {
					if limit := readLimit(filepath.Join(dir, "memory.max")); limit > 0 {
						used := readCounter(filepath.Join(dir, "memory.current"))
						lower(limit - used + min(used, reclaimable(filepath.Join(dir, "memory.stat"), statV2)))
					}
				}
			case hasItem(parts[1], "memory"):
				for _, dir := range candidates(filepath.Join(root, "sys/fs/cgroup/memory"), parts[2]) {
					if limit := readLimit(filepath.Join(dir, "memory.limit_in_bytes")); limit > 0 {
						used := readCounter(filepath.Join(dir, "memory.usage_in_bytes"))
						lower(limit - used + min(used, reclaimable(filepath.Join(dir, "memory.stat"), statV1)))
					}
				}
			}
		}
	}
	return max(left, 0), ok
}

// readCounter reads a cgroup file that holds one number, or returns 0.
func readCounter(path string) int64 {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	return n
}

// statNames are the names of a cgroup's memory.stat counters that
// reclaimable reads.
type statNames struct {
	file, shmem, active, inactive, dirty, writeback, mapped string
}

// The names in cgroup v2, and in v1, where those with total_ count the
// cgroups below too, as v2's do.
var (
	statV2 = statNames{"file", "shmem", "active_file", "inactive_file", "file_dirty", "file_writeback", "file_mapped"}
	statV1 = statNames{"total_cache", "total_shmem", "total_active_file", "total_inactive_file", "total_dirty", "total_writeback", "total_mapped_file"}
)

// reclaimable is the page cache of a cgroup that the kernel takes back the
// moment the cgroup reaches its limit, by its memory.stat at path: the pages
// of files, less shared memory and locked pages (on neither of the kernel's
// two lists of files' pages), those it has to write out first, and those
// mapped into processes, as Igloo's own code is.
//
// Both lists count, as in the kernel's MemAvailable. A page read twice is on
// the active one, and as easily taken back. Counted as taken, as in container
// tools' "working set", the pages of Igloo's read cache, which it reads again
// and again, left a container no room: one of 10 GiB, with 4.5 GiB of them,
// canceled statements 0.3 s after they started.
//
// But the lists alone count too much. Memory an allocator gives back lazily
// (MADV_FREE) goes on the inactive list, and stays there when the process
// takes it into use again: in a container of 3.4 GB the lists held 731 MiB
// more than its files' pages, of which 2 were free. So no more counts than
// file, which leaves that memory out.
func reclaimable(path string, names statNames) int64 {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	stat := map[string]int64{}
	for _, line := range strings.Split(string(data), "\n") {
		name, value, _ := strings.Cut(line, " ")
		stat[name], _ = strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	}
	files := min(stat[names.file]-stat[names.shmem], stat[names.active]+stat[names.inactive])
	return max(files-stat[names.dirty]-stat[names.writeback]-stat[names.mapped], 0)
}

// meminfoField reads a field of /proc/meminfo in bytes.
func meminfoField(path, field string) (int64, bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer f.Close() //nolint:errcheck
	s := bufio.NewScanner(f)
	for s.Scan() {
		rest, ok := strings.CutPrefix(s.Text(), field)
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) != 2 || fields[1] != "kB" {
			return 0, false
		}
		n, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			return 0, false
		}
		return n << 10, true
	}
	return 0, false
}
