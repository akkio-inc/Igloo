#!/usr/bin/env bash
# Builds the rb extension, rb.duckdb_extension, for this machine's system
# (Linux or macOS) and architecture, and its SHA-256 beside it:
#
#   extensions/rb/build.sh OUT_DIR
#
# It compiles against DuckDB's headers at the version duckdb-go's bindings
# were built from, and links no DuckDB of its own: duckdb-go links the
# bindings' static libraries with -rdynamic (a macOS binary exports its
# symbols anyway), so the igloo binary (and every Go test binary) exports
# DuckDB's symbols, and the extension's calls resolve to the very DuckDB that
# loads it. It is half a megabyte rather than 34 MB, and cannot run a
# different DuckDB than igloo's; it loads only into such a binary. Needs go,
# gcc, g++, git, perl and sha256sum, as golang:bookworm has; on macOS, the
# Xcode command line tools.
# DuckDB's headers, its own, its JSON extension's and those of the libraries
# they include (rb_json.cpp runs the JSON functions' code), are fetched once,
# checked against the pinned commit, into $RB_CACHE (default ~/.cache/igloo);
# DUCKDB_HEADERS points at the src/include directory of a DuckDB source tree
# to use instead.
set -euo pipefail

# DuckDB v1.5.6, which duckdb-go-bindings v0.10506.0 is built from. Bump all
# three together with third_party/duckdb-go.
duckdb_tag=v1.5.6
duckdb_commit=069cc9f9b5be802405797faecc284961b07c70ef
bindings_version=v0.10506.0

out=${1:?usage: extensions/rb/build.sh OUT_DIR}
here=$(dirname "$(readlink -f "$0")")
root=$(readlink -f "$here/../..")
# shellcheck source=extensions/jobs.sh
. "$here/../jobs.sh"

arch=$(go env GOARCH)
case "$arch" in
amd64 | arm64) ;;
*)
	echo "rb: unsupported architecture $arch" >&2
	exit 1
	;;
esac
# DuckDB names macOS osx, the bindings darwin.
case "$(uname -s)" in
Linux) os=linux bindings_os=linux ;;
Darwin) os=osx bindings_os=darwin ;;
*)
	echo "rb: unsupported system $(uname -s)" >&2
	exit 1
	;;
esac
platform="${os}_$arch"

lib_module="github.com/duckdb/duckdb-go-bindings/lib/$bindings_os-$arch"
have=$(go -C "$root" list -m -f '{{.Version}}' "$lib_module")
if [ "$have" != "$bindings_version" ]; then
	echo "rb: go.mod has $lib_module $have; this script pins DuckDB $duckdb_tag for $bindings_version." >&2
	echo "rb: update duckdb_tag, duckdb_commit and bindings_version in $0" >&2
	exit 1
fi

tmp_dirs=()
cleanup() {
	if [ "${#tmp_dirs[@]}" -gt 0 ]; then
		rm -rf "${tmp_dirs[@]}"
	fi
}
trap cleanup EXIT

header_dirs=(src/include extension/json/include third_party/yyjson/include third_party/fmt/include)
headers=${DUCKDB_HEADERS:-}
if [ -z "$headers" ]; then
	cache=${RB_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/igloo}
	mkdir -p "$cache"
	# Held to the end: builds with one OUT_DIR share its object files too.
	lock_cache "$cache"
	checkout="$cache/duckdb-$duckdb_commit"
	headers="$checkout/src/include"
	if [ ! -f "$headers/duckdb.hpp" ]; then
		tmp=$(mktemp -d "$cache/duckdb-fetch.XXXXXX")
		tmp_dirs+=("$tmp")
		git -c advice.detachedHead=false clone --quiet --depth 1 --filter=blob:none --sparse \
			--branch "$duckdb_tag" https://github.com/duckdb/duckdb "$tmp/duckdb"
		git -C "$tmp/duckdb" sparse-checkout set "${header_dirs[@]}"
		got=$(git -C "$tmp/duckdb" rev-parse HEAD)
		if [ "$got" != "$duckdb_commit" ]; then
			echo "rb: DuckDB $duckdb_tag is commit $got, not the pinned $duckdb_commit" >&2
			exit 1
		fi
		rm -rf "$checkout"
		mv "$tmp/duckdb" "$checkout"
	else
		# A cache from before rb read the JSON extension's headers gets
		# them, at the commit checked when it was fetched.
		for d in "${header_dirs[@]}"; do
			if [ ! -d "$checkout/$d" ]; then
				git -C "$checkout" sparse-checkout set "${header_dirs[@]}"
				break
			fi
		done
	fi
fi
duckdb_src=$(readlink -f "$headers/../..")
for d in "${header_dirs[@]}"; do
	if [ ! -d "$duckdb_src/$d" ]; then
		echo "rb: $duckdb_src has no $d" >&2
		exit 1
	fi
done

# object files go in OUT_DIR/.obj, overwritten by each build
obj="$out/.obj"
mkdir -p "$obj"

src="$here/src"
croaring="$root/third_party/croaring"
gcc -std=c11 -O3 -fPIC -fvisibility=hidden -I"$croaring" -c "$croaring/roaring.c" -o "$obj/roaring.o"
units=(rb_extension rb_aggregate rb_scalar rb_memory rb_rewrite rb_stats rb_fold rb_strings rb_divide rb_flatten rb_filecache rb_decoded rb_json)

# Each unit's compile peaks at 0.8 GB: 1 GiB each.
jobs=$(build_jobs $((1 << 30)))
printf '%s\n' "${units[@]}" | xargs -P "$jobs" -I{} \
	g++ -std=c++17 -O2 -fPIC -DNDEBUG -DDUCKDB_BUILD_LOADABLE_EXTENSION -I"$headers" \
	-I"$duckdb_src/extension/json/include" -I"$duckdb_src/third_party/yyjson/include" \
	-I"$duckdb_src/third_party/fmt/include" -I"$croaring" -I"$src" \
	-c "$src/{}.cpp" -o "$obj/{}.o"

objs=("${units[@]/#/$obj/}")
if [ "$os" = osx ]; then
	# DuckDB's symbols are left for the binary that loads it to provide.
	g++ -shared -undefined dynamic_lookup -Wl,-x -o "$obj/rb.so" "$obj/roaring.o" "${objs[@]/%/.o}"
else
	g++ -shared -Wl,-s -o "$obj/rb.so" "$obj/roaring.o" "${objs[@]/%/.o}" -lstdc++ -lm
fi

# DuckDB's extension footer, unsigned: 22 bytes of WebAssembly custom-section
# header, eight 32-byte fields in reverse order (magic "4", platform, DuckDB
# version, extension version, ABI), then 256 bytes of signature.
field() { printf '%s' "$1"; head -c $((32 - ${#1})) /dev/zero; }
{
	printf '\0\223\004\020duckdb_signature\200\004'
	for f in "" "" "" CPP 1 "$duckdb_tag" "$platform" 4; do field "$f"; done
	head -c 256 /dev/zero
} >>"$obj/rb.so"

mv "$obj/rb.so" "$out/rb.duckdb_extension"
if command -v sha256sum >/dev/null; then sha256=(sha256sum); else sha256=(shasum -a 256); fi
"${sha256[@]}" "$out/rb.duckdb_extension" | cut -d' ' -f1 >"$out/rb.duckdb_extension.sha256"
echo "built $out/rb.duckdb_extension ($platform, DuckDB $duckdb_tag): $(cat "$out/rb.duckdb_extension.sha256")"
