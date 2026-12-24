#!/bin/bash

# Copyright 2018-2026 VMware, Inc.
# SPDX-License-Identifier: Apache-2.0

# Checks that C source files follow our formatting conventions

set -eu -o pipefail

# Run from the source root, regardless of the caller's working directory.
cd "$(dirname "$0")"

# different tool versions yield different results
# so we standardize on this version
TOOL="clang-format-19"

# Check if TOOL exists
if ! command -v "$TOOL" &> /dev/null; then
   echo "Error: missing required tool $TOOL

This tool is typically provided by the clang-format package"
   exit 1
fi

source_files() {
   # Keep generated builds and frozen benchmark source snapshots out of both
   # checking and fixall. Include new files in the maintained source directories.
   find src include tests examples tools benchmarks \
      -type d \( -path benchmarks/branch-prefix-history \
                 -o -path 'benchmarks/results-*' \) -prune -o \
      -type f \( -name '*.c' -o -name '*.h' \) -print0
}

if [ "${1:-""}" = "fixall" ]; then
   source_files | xargs -0 -r "$TOOL" -i
   exit 0
fi

# If only a function's definition is marked MAY_WAIT, and not the declaration
# that its callers see, the callers compile without the mark. Clang does not
# warn about this. See docs/waiting.md.
check_wait_marks() {
   awk '
      FNR == 1 { previous = "" }
      previous ~ /^[A-Za-z_]/ && match($0, /^[a-z_][a-z_0-9]*\(/) {
         name = substr($0, 1, RLENGTH - 1)
         if (previous ~ /(^| )static /) {
            name = FILENAME ":" name
         }
         marked = previous ~ /^MAY_WAIT /
         if (!(name in first)) {
            first[name] = FILENAME ":" FNR
            first_marked[name] = marked
         } else if (marked && !first_marked[name]) {
            print first[name] ": needs MAY_WAIT, like " FILENAME ":" FNR
            misplaced = 1
         }
      }
      { previous = $0 }
      END { exit misplaced }
   ' src/*.h src/platform_*/*.h src/*.c src/platform_*/*.c
}

if ! check_wait_marks; then
   echo "Mark the first declaration of each function which may wait."
   exit 1
fi

if source_files | xargs -0 -r "$TOOL" --Werror --dry-run; then
   echo Format OK
   exit 0
else
   echo "Source files must be formatted.  Try running

   ${0} fixall
"

   exit 1
fi
