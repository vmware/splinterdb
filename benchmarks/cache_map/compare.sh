#!/bin/bash
# Build several versions of SplinterDB and compare them. Run from the source tree.
# usage: compare.sh micro|db BUILD_DIR VERSIONS ARGS...
# VERSIONS is a file with a line for each version: NAME SOURCE_TREE [CFLAGS...].
# The name of the baseline is main. ARGS go to run_micro.py, which measures the
# cache alone (cache_get_bench), or to run_db.py, which measures databases (kvbench).
# LAYOUTS says how many code layouts to build of each, see build.sh. JOBS is how
# many versions to build at once. NATIVE=1 builds for this CPU.
set -e
kind=$1 b=$2/$1 versions=$3; shift 3
top=$PWD
mkdir -p "$b"
bins=()
while read -r name tree flags; do
   [ -z "$name" ] && continue
   for f in cache_get_bench.c kvbench.c; do
      cmp -s "benchmarks/$f" "$tree/benchmarks/$f" || cp "benchmarks/$f" "$tree/benchmarks/"
   done
   # The Makefile wants a directory of its own for each set of flags.
   dir=$name-$(echo "$name $tree $flags $NATIVE" | md5sum | cut -c1-6)
   (cd "$tree" && bash "$top/benchmarks/cache_map/build.sh" "$kind" "$b" "$dir" $flags) &
   for ((i = 0; i < ${LAYOUTS:-1}; i++)); do bins+=(--bin "$name=$b/$dir/bin.$i"); done
   while [ "$(jobs -rp | wc -l)" -ge "${JOBS:-2}" ]; do wait -n; done
done < "$versions"
wait
for a in "${bins[@]}"; do [ "$a" = --bin ] || test -x "${a#*=}"; done
[ -n "$BUILD_ONLY" ] || exec python3 "benchmarks/cache_map/run_$kind.py" "${bins[@]}" "$@"
