package memlimit

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestAvailable(t *testing.T) {
	const machine = "MemTotal:       31457280 kB\nMemAvailable:    8388608 kB\n" // 8 GiB available
	mib := func(n int64) string { return strconv.FormatInt(n<<20, 10) + "\n" }
	for _, c := range []struct {
		name  string
		files map[string]string
		want  int64
		ok    bool
	}{
		{"machine", map[string]string{
			"proc/meminfo":             machine,
			"proc/self/cgroup":         "0::/\n",
			"sys/fs/cgroup/memory.max": "max\n",
		}, 8 << 30, true},
		{"container (cgroup v2): its limit less what it cannot give back", map[string]string{
			"proc/meminfo":                 machine,
			"proc/self/cgroup":             "0::/\n",
			"sys/fs/cgroup/memory.max":     "4294967296\n",                              // 4 GiB
			"sys/fs/cgroup/memory.current": "3758096384\n",                              // 3.5 GiB, of which
			"sys/fs/cgroup/memory.stat":    "file 536870912\ninactive_file 536870912\n", // 0.5 GiB reclaimable
		}, 1 << 30, true},
		// A moment of a benchmark's container of 10 GiB, full with the pages
		// of its read cache.
		{"files read again and again are not memory taken", map[string]string{
			"proc/meminfo":                 machine,
			"proc/self/cgroup":             "0::/\n",
			"sys/fs/cgroup/memory.max":     mib(10240),
			"sys/fs/cgroup/memory.current": mib(10239),
			"sys/fs/cgroup/memory.stat": "anon " + mib(4412) + "file " + mib(6012) + "file_mapped " + mib(160) +
				"file_dirty " + mib(204) + "file_writeback " + mib(0) + "active_file " + mib(4475) + "inactive_file " + mib(1537),
		}, (10240 - 10239 + 4475 + 1537 - 204 - 160) << 20, true},
		{"pages to write out, being written, mapped, shared or locked are", map[string]string{
			"proc/meminfo":                 machine,
			"proc/self/cgroup":             "0::/\n",
			"sys/fs/cgroup/memory.max":     mib(4096),
			"sys/fs/cgroup/memory.current": mib(4096),
			"sys/fs/cgroup/memory.stat": "file " + mib(3000) + "shmem " + mib(600) + "file_mapped " + mib(300) + "file_dirty " + mib(700) +
				"file_writeback " + mib(500) + "active_file " + mib(1200) + "inactive_file " + mib(700) + "unevictable " + mib(500),
		}, 400 << 20, true},
		// Sampled in a container of 3.4 GB: memory given back lazily and in
		// use again is on the inactive list, and not a file's.
		{"memory on the lists that is no file's is taken", map[string]string{
			"proc/meminfo":                 machine,
			"proc/self/cgroup":             "0::/\n",
			"sys/fs/cgroup/memory.max":     mib(3400),
			"sys/fs/cgroup/memory.current": mib(3248),
			"sys/fs/cgroup/memory.stat": "anon " + mib(1800) + "file " + mib(1367) + "file_mapped " + mib(59) +
				"active_file " + mib(1277) + "inactive_file " + mib(821),
		}, (3400 - 3248 + 1367 - 59) << 20, true},
		{"no more is given back than is held", map[string]string{
			"proc/meminfo":                 machine,
			"proc/self/cgroup":             "0::/\n",
			"sys/fs/cgroup/memory.max":     mib(1024),
			"sys/fs/cgroup/memory.current": mib(100),
			"sys/fs/cgroup/memory.stat":    "file " + mib(120) + "active_file " + mib(120), // counted a moment later
		}, 1 << 30, true},
		{"nor less than nothing", map[string]string{
			"proc/meminfo":                 machine,
			"proc/self/cgroup":             "0::/\n",
			"sys/fs/cgroup/memory.max":     mib(1024),
			"sys/fs/cgroup/memory.current": mib(500),
			"sys/fs/cgroup/memory.stat":    "file " + mib(210) + "shmem " + mib(200) + "active_file " + mib(10) + "file_mapped " + mib(200),
		}, 524 << 20, true},
		{"container (cgroup v1)", map[string]string{
			"proc/meminfo":     machine,
			"proc/self/cgroup": "4:memory:/docker/abc\n",
			"sys/fs/cgroup/memory/memory.limit_in_bytes": "2147483648\n",
			"sys/fs/cgroup/memory/memory.usage_in_bytes": "1610612736\n",
			"sys/fs/cgroup/memory/memory.stat":           "total_inactive_file 0\n",
		}, 512 << 20, true},
		{"container (cgroup v1) with files read again and again", map[string]string{
			"proc/meminfo":     machine,
			"proc/self/cgroup": "4:memory:/docker/abc\n",
			"sys/fs/cgroup/memory/memory.limit_in_bytes": mib(2048),
			"sys/fs/cgroup/memory/memory.usage_in_bytes": mib(2048),
			// The counts without total_ leave out the cgroups below this one.
			"sys/fs/cgroup/memory/memory.stat": "cache " + mib(1) + "active_file " + mib(1) + "dirty " + mib(1) + "total_cache " + mib(1150) + "total_shmem " + mib(50) + "total_mapped_file " + mib(30) + "total_dirty " + mib(20) +
				"total_writeback " + mib(10) + "total_inactive_file " + mib(200) + "total_active_file " + mib(900),
		}, 1040 << 20, true},
		{"a container over its limit has none left", map[string]string{
			"proc/meminfo":                 machine,
			"proc/self/cgroup":             "0::/\n",
			"sys/fs/cgroup/memory.max":     "1073741824\n",
			"sys/fs/cgroup/memory.current": "1200000000\n",
		}, 0, true},
		{"nothing to read", map[string]string{}, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, ok := available(files(t, c.files))
			if got != c.want || ok != c.ok {
				t.Errorf("available: %d %v, want %d %v", got, ok, c.want, c.ok)
			}
		})
	}
}

// TestWatch checks when Watch sheds: only below Low, and after shedding,
// not again while the canceled statement's memory comes back, unless
// memory keeps running out.
func TestWatch(t *testing.T) {
	const total = 32 << 30 // Low is 2 GiB
	var mu sync.Mutex
	left := int64(4 << 30)
	set := func(n int64) {
		mu.Lock()
		left = n
		mu.Unlock()
	}
	sheds := make(chan int64, 16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go watch(ctx, total, time.Millisecond, func() (int64, bool) {
		mu.Lock()
		defer mu.Unlock()
		return left, true
	}, func(n int64) bool {
		sheds <- n
		return true
	})
	quiet := func(what string) {
		t.Helper()
		select {
		case n := <-sheds:
			t.Fatalf("%s: shed at %d bytes left", what, n)
		case <-time.After(50 * time.Millisecond):
		}
	}
	quiet("with plenty left")
	set(1800 << 20)
	select {
	case <-sheds:
	case <-time.After(time.Second):
		t.Fatal("did not shed below Low")
	}
	// Memory stays low while the canceled statement lets go of it.
	quiet("while the memory comes back")
	// Another statement keeps eating it: shed again.
	set(500 << 20)
	select {
	case <-sheds:
	case <-time.After(time.Second):
		t.Fatal("did not shed again as memory kept running out")
	}
}

// TestWatchInTime runs a container of 3.4 GB out of memory as fast as a
// statement did in one, at 3.5 GB a second, with its page cache full of files
// read again and again. Watch has to leave the statement alone while the kernel
// can give it those pages, cancel it early enough that what it takes in the
// 50 ms it goes on for still fits, and cancel nothing else meanwhile.
func TestWatchInTime(t *testing.T) {
	const total, atFirst, perSecond = 3400 << 20, 1700 << 20, 3500 << 20
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var canceled []time.Time
		left := func() int64 {
			if len(canceled) > 0 && time.Since(canceled[0]) > 50*time.Millisecond {
				return total - atFirst // it stopped, and gave its memory back
			}
			return total - atFirst - int64(perSecond*time.Since(start).Seconds())
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		watch(ctx, total, watchEvery, func() (int64, bool) {
			file := strconv.FormatInt(max(left(), 0), 10) + "\n"
			return available(files(t, map[string]string{
				"proc/self/cgroup":             "0::/\n",
				"sys/fs/cgroup/memory.max":     strconv.Itoa(total) + "\n",
				"sys/fs/cgroup/memory.current": strconv.Itoa(total) + "\n",
				"sys/fs/cgroup/memory.stat":    "file " + file + "active_file " + file,
			}))
		}, func(int64) bool {
			if n := left(); n >= Low(total) {
				t.Errorf("canceled a statement with %d MiB left", n>>20)
			} else if n -= perSecond / 20; n <= 0 {
				t.Errorf("canceled a statement %d MiB too late", -n>>20)
			}
			canceled = append(canceled, time.Now())
			return true
		})
		if len(canceled) != 1 {
			t.Errorf("canceled %d statements, want the one that took the memory", len(canceled))
		}
	})
}

func TestWatchRecoveryAndCriticalTransitions(t *testing.T) {
	const total = 32 << 30
	const mib = 1 << 20
	// All samples arrive within one cooldown. A partial recovery above
	// Critical also permits a fresh crossing, even if still below Low.
	samples := []int64{900, 900, 4096, 900, 510, 32, 600, 32, 32, 4096, 32}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var got []int64
	watch(ctx, total, time.Millisecond, func() (int64, bool) {
		if len(samples) == 0 {
			cancel()
			return 0, false
		}
		left := samples[0]
		samples = samples[1:]
		return left * mib, true
	}, func(n int64) bool {
		got = append(got, n/mib)
		return true
	})
	if want := []int64{900, 900, 510, 32, 32}; !slices.Equal(got, want) {
		t.Fatalf("shed with %v MiB left, want %v", got, want)
	}
}
