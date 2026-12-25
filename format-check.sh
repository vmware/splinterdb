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

# Clang does not warn if
# - a function's definition has a stronger mark than the declaration that its
#   callers see;
# - a function is stored in a member of an _ops struct whose mark is weaker.
# Either way, the callers compile without the mark. See docs/waiting.md.
check_wait_marks() {
   awk '
      BEGIN { num_marks = split("MIGHT_SPIN MIGHT_WAIT MIGHT_HELP", mark) }
      function level(text,   i) {
         for (i = num_marks; i > 0; i--) {
            if (text ~ "(^| |CALL_)" mark[i] " ") {
               return i
            }
         }
         return 0
      }
      FNR == 1 { previous = "" }
      previous ~ /^[A-Za-z_]/ && match($0, /^[a-z_][a-z_0-9]*\(/) {
         name = substr($0, 1, RLENGTH - 1)
         if (previous ~ /(^| )static /) {
            name = FILENAME ":" name
         }
         if (!(name in first)) {
            first[name] = FILENAME ":" FNR
            first_level[name] = level(previous)
         } else if (level(previous) > first_level[name]) {
            print first[name] ": needs " mark[level(previous)] ", like " \
                  FILENAME ":" FNR
            missing = 1
         }
      }
      /^typedef struct [a-z_0-9]*_ops [{]$/ { ops = $3 }
      /^[a-z].*_ops [a-z_0-9]* = [{]$/ { ops = $(NF - 3) }
      /^}/ { ops = "" }
      ops != "" && level($0) > 0 {
         member_level[ops "." substr($3, 1, length($3) - 1)] = level($0)
      }
      ops != "" && $1 ~ /^[.]/ && $2 == "=" {
         member = ops $1
         name = $3
         sub(/,$/, "", name)
         static_name = FILENAME ":" name
         needed = first_level[(static_name in first) ? static_name : name]
         if (needed > member_level[member]) {
            print FILENAME ":" FNR ": " name " is " mark[needed] ", so " \
                  member " needs CALL_" mark[needed]
            missing = 1
         }
      }
      { previous = $0 }
      END { exit missing }
   ' src/*.h src/platform_*/*.h src/*.c src/platform_*/*.c
}

if ! check_wait_marks; then
   echo "Mark each function which might wait. See docs/waiting.md."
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
