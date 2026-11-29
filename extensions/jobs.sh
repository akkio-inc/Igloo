# shellcheck shell=bash
# Sourced by the extensions' build scripts. build_jobs BYTES prints how many
# compiles to run at once: as many as there is memory for at BYTES each,
# counting the memory available and any cgroup limit (a container's), at
# least one and at most one a core. A compiler run out of memory is killed,
# and the build with it: a VM of 6 GB could not build either extension with
# a compile a core, or all of rb's at once. A Mac counts all of its memory.
build_jobs() {
	local free room used reclaimable max_mem jobs cores
	if [ "$(uname -s)" = Darwin ]; then
		free=$(sysctl -n hw.memsize) cores=$(getconf _NPROCESSORS_ONLN)
	else
		free=$(($(awk '/^MemAvailable:/ { print $2 }' /proc/meminfo) * 1024))
		if [ -r /sys/fs/cgroup/memory.max ] && [ -r /sys/fs/cgroup/memory.current ]; then
			max_mem=$(cat /sys/fs/cgroup/memory.max)
			if [ "$max_mem" != max ]; then
				# Subtract reclaimable page cache (inactive_file) so cached
				# build files do not make cgroup headroom look artificially low.
				reclaimable=0
				if [ -r /sys/fs/cgroup/memory.stat ]; then
					reclaimable=$(awk '$1 == "inactive_file" { print $2; found = 1; exit } END { if (!found) print 0 }' /sys/fs/cgroup/memory.stat)
				fi
				used=$(($(cat /sys/fs/cgroup/memory.current) - reclaimable))
				if [ "$used" -lt 0 ]; then used=0; fi
				room=$((max_mem - used))
				if [ "$room" -lt "$free" ]; then free=$room; fi
			fi
		fi
		cores=$(nproc)
	fi
	jobs=$((free / $1))
	if [ "$jobs" -gt "$cores" ]; then jobs=$cores; fi
	if [ "$jobs" -lt 1 ]; then jobs=1; fi
	echo "$jobs"
}
