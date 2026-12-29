#!/usr/bin/env python3
# Copyright 2026 VMware, Inc.
# SPDX-License-Identifier: Apache-2.0
"""
Check that every build in CI runs every test function in test.sh once.

run-tests.yml lists the functions separately for each build. Without this
check, nobody would notice if one is missing from a list.
"""

from collections import Counter
from pathlib import Path
import re
import sys

import yaml

# These take too long, except in release builds.
RELEASE_ONLY = {"large_insert_stress_tests_2", "large_insert_stress_tests_3"}

root = Path(__file__).resolve().parent.parent
script = (root / "test.sh").read_text()
workflow = (root / ".github/workflows/run-tests.yml").read_text()
jobs = yaml.safe_load(workflow)["jobs"]

body = re.search(r"^function all_tests\(\) \{(.*?)^\}", script, re.M | re.S)
all_tests = set(body[1].split())
coop_sim_tests = set(re.findall(r"^function (coop_sim_\w+)", script, re.M))
tsan_tests = set(re.findall(r"^function (tsan_\w+)", script, re.M))
builds = {
    "release-tests": all_tests,
    "debug-tests": all_tests - RELEASE_ONLY,
    "asan-tests": all_tests - RELEASE_ONLY | {"fault_tests"},
    "msan-tests": all_tests - RELEASE_ONLY,
    "coop-sim-tests": coop_sim_tests,
    "tsan-tests": tsan_tests,
}

failed = False
for build, expected in builds.items():
    lists = jobs[build]["strategy"]["matrix"]["tests"]
    runs = Counter(" ".join(lists).split())
    for test in sorted(expected | runs.keys()):
        if runs[test] != (test in expected):
            print(f"{build} should run {test} {int(test in expected)} times, "
                  f"not {runs[test]}")
            failed = True
sys.exit(failed)
