#!/bin/bash
# Build cache_get_bench (micro), kvbench (db) or shared_cache_bench (shared)
# against one version of the cache. Where the linker happens to put the code
# changes the speed by some percent, so link it several times with different
# alignments.
# usage: build.sh micro|db|shared OUTPUT_DIR NAME [CFLAGS...]   (run from the source tree)
# output: OUTPUT_DIR/NAME/bin.0 ... bin.$((LAYOUTS - 1))
set -e
kind=$1 out=$2 name=$3; shift 3
root=$out/$name
obj=$root/release/obj
native=${NATIVE:+-march=native}
flags="$native $*"
bench=cache_get_bench
if [ "$kind" = db ]; then
   bench=kvbench
   flags="-DKVBENCH_CLOSE_HAS_FORCE $flags"
elif [ "$kind" = shared ]; then
   bench=shared_cache_bench
fi
inputs="$obj/benchmarks/$bench.o $root/release/lib/libsplinterdb.a"
mkdir -p "$root"
CFLAGS="$flags" make -s -j8 CC=gcc BUILD_ROOT="$root" $inputs > "$root/build.log" 2>&1 \
   || { tail -30 "$root/build.log"; exit 1; }
layouts=("" "-falign-functions=64" "-falign-functions=32 -falign-loops=32" "-fno-align-loops -fno-align-jumps")
newer() { for f in $inputs; do [ "$f" -nt "$1" ] && return 0; done; return 1; }
for ((i = 0; i < ${LAYOUTS:-1}; i++)); do
   [ -x "$root/bin.$i" ] && ! newer "$root/bin.$i" && continue
   gcc -ggdb -pthread -O3 -ffast-math $native -flto=4 ${layouts[i]} -o "$root/bin.$i" $inputs \
      -lm -lpthread -laio -lxxhash &
done
wait
for ((i = 0; i < ${LAYOUTS:-1}; i++)); do test -x "$root/bin.$i"; done
echo "built $name: $flags"
