#!/bin/bash

set -e

source timing_utils.sh

DB_CAPACITY="--db-capacity-gib 25"

# Checkpoint many times during a short run. The defaults are one cache of log,
# plus a grace period of two memtables in which to wait for a memtable to fill.
CHECKPOINT_OFTEN="--checkpoint-log-size-mib 2 --checkpoint-log-grace-mib 2"

function run()
{
    run_with_timing "$*" ${BINDIR}/$@ $DB_CAPACITY
    rm -f db
}

# The benchmark verifies all its results, but does not take the options that
# run() adds.
function run_blob_key_bench()
{
    run_with_timing "blob_key_bench $*" ${BINDIR}/blob_key_bench --db db "$@"
    rm -f db
}

# Run a workload that is expected to complete at least one checkpoint, and fail
# if it completes none.
#
# A plain run() would pass whether or not checkpointing ever fired, so a
# regression that quietly stopped taking checkpoints would look green.  The
# caller must pass --log (to enable the log, and hence auto-checkpointing) and
# --stats (so core_print_insertion_stats() emits the "| checkpoints:" line this
# parses).  Several drivers dump stats more than once and the counter is
# cumulative, so take the largest value printed.
function run_checkpointed()
{
    local logfile
    logfile=$(mktemp)

    set +e
    run_with_timing "$*" ${BINDIR}/$@ $DB_CAPACITY > "$logfile" 2>&1
    local rc=$?
    set -e

    cat "$logfile"
    rm -f db

    if [ "$rc" -ne 0 ]; then
        rm -f "$logfile"
        echo "FAILED: $* exited with status $rc"
        exit 1
    fi

    local checkpoints
    checkpoints=$(grep -oE '\| checkpoints: +[0-9]+' "$logfile" \
                  | grep -oE '[0-9]+' | sort -rn | head -1)
    rm -f "$logfile"

    if [ -z "$checkpoints" ]; then
        echo "FAILED: $* printed no checkpoint statistics" \
             "(both --log and --stats are required)"
        exit 1
    fi
    if [ "$checkpoints" -eq 0 ]; then
        echo "FAILED: $* completed 0 checkpoints;" \
             "lower --checkpoint-log-size-mib or grow the workload"
        exit 1
    fi
    echo "PASSED: $* completed ${checkpoints} checkpoints"
}

# 14 minutes
function cache_tests_1() {
    # 25 sec each
    run driver_test cache_test --perf
    run driver_test cache_test --perf     --use-shmem
    # 3 sec each
    run driver_test cache_test --seed 135
    run driver_test cache_test --seed 135 --use-shmem

    # 8 sec
    run driver_test cache_test --async

}

function cache_tests_2() {
    # 390 sec each
    run driver_test cache_test --perf --cache-capacity-gib 4
}

function cache_tests_3() {
        # 390 sec each
    run driver_test cache_test --perf --cache-capacity-gib 4 --use-shmem
}

# 12 minutes
function functionality_tests() {
    # 50 sec each
    run driver_test splinter_test --functionality  1000000  100                                                                                                            --seed 135
    run driver_test splinter_test --functionality  1000000  100                                                      --num-normal-bg-threads 4 --num-memtable-bg-threads 2 --seed 135
    run driver_test splinter_test --functionality  1000000  100             --key-size 102                                                                                 --seed 135
    run driver_test splinter_test --functionality  1000000  100             --key-size 8                                                                                   --seed 135
    run driver_test splinter_test --functionality  1000000  100 --use-shmem                                                                                                --seed 135
    run driver_test splinter_test --functionality  1000000  100 --use-shmem                                          --num-normal-bg-threads 4 --num-memtable-bg-threads 2 --seed 135
    run driver_test splinter_test --functionality  1000000  100 --use-shmem --key-size 102                                                                                 --seed 135
    run driver_test splinter_test --functionality  1000000  100 --use-shmem --key-size 8                                                                                   --seed 135
    run driver_test splinter_test --functionality  1000000 1000                            --cache-capacity-mib 1024
    run driver_test splinter_test --functionality  1000000 1000                            --cache-capacity-mib 512
    run driver_test splinter_test --functionality 10000000 1000                            --cache-capacity-mib 4096
}

# Logging (and hence auto-checkpointing) is off by default in every other group
# here, so without these the checkpoint machinery goes essentially unexercised
# outside the unit tests.  Most of them use CHECKPOINT_OFTEN so that checkpoints
# fire many times during a short run; run_checkpointed() asserts they actually
# did.
# 2 minutes
function checkpoint_tests_1() {
    # 3 sec each.  Correctness under checkpointing: the shadow-verified
    # workload, which will catch a checkpoint that corrupts or loses data.
    run_checkpointed driver_test splinter_test --functionality 500000 100 --seed 135 --log $CHECKPOINT_OFTEN --stats
    run_checkpointed driver_test splinter_test --functionality 500000 100 --use-shmem --seed 135 --log $CHECKPOINT_OFTEN --stats

    # 10 sec.  Concurrent inserts/lookups/range-lookups across a log cut.
    run_checkpointed driver_test splinter_test --perf --max-async-inflight 0 --num-insert-threads 4 --num-lookup-threads 4 --num-range-lookup-threads 4 --num-inserts 1200000 --cache-capacity-mib 512 --log $CHECKPOINT_OFTEN --stats --num-normal-bg-threads 2 --num-memtable-bg-threads 2

    # 90 sec.  Deletes.
    run_checkpointed driver_test splinter_test --delete --tree-size-mib 512 --log $CHECKPOINT_OFTEN --stats
}

# 2.5 minutes
function checkpoint_tests_2() {
    # 50 sec each.  Regression coverage for the pending_gcs crash: a checkpoint
    # retiring the old root while an async lookup still pins it in the cache
    # deferred the node's destruction onto a scratch context that was freed
    # immediately after.  Needs async lookups AND frequent checkpoints together.
    run_checkpointed driver_test splinter_test --parallel-perf --max-async-inflight 10 --num-pthreads 8 --tree-size-mib 512 --num-normal-bg-threads 4 --num-memtable-bg-threads 2 --log $CHECKPOINT_OFTEN --stats
    run_checkpointed driver_test splinter_test --parallel-perf --max-async-inflight 0 --num-pthreads 8 --lookup-positive-percent 10 --tree-size-mib 512 --log $CHECKPOINT_OFTEN --stats

    # 40 sec.  A realistic cadence rather than a pathological one, so the
    # coverage does not depend solely on a tiny threshold.
    run_checkpointed driver_test splinter_test --parallel-perf --max-async-inflight 10 --num-pthreads 8 --tree-size-mib 512 --num-normal-bg-threads 4 --num-memtable-bg-threads 2 --log --checkpoint-log-size-mib 64 --stats
}

# 2 minutes
function checkpoint_tests_3() {
    # Repeated overwrite rounds; this is the workload that never advances the
    # memtable generation, so it exercises the log-size trigger rather than the
    # generation-count one.
    run_checkpointed driver_test splinter_test --periodic --tree-size-mib 128 --log $CHECKPOINT_OFTEN --stats
}

function parallel_perf_test_1() {
    # 115 sec each
    run driver_test splinter_test --parallel-perf --max-async-inflight  0 --num-pthreads  8 --lookup-positive-percent 10 --tree-size-gib 8                                                        
}

function parallel_perf_test_2() {
    # 115 sec each
    run driver_test splinter_test --parallel-perf --max-async-inflight  0 --num-pthreads  8 --lookup-positive-percent 10 --tree-size-gib 8                                                        --use-shmem
}

function parallel_perf_test_3() {
    # 115 sec each
    run driver_test splinter_test --parallel-perf --max-async-inflight 10 --num-pthreads 20                              --tree-size-gib 5 --num-normal-bg-threads 20 --num-memtable-bg-threads 2 
}

function parallel_perf_test_4() {
    # 115 sec each
    run driver_test splinter_test --parallel-perf --max-async-inflight 10 --num-pthreads 20                              --tree-size-gib 5 --num-normal-bg-threads 20 --num-memtable-bg-threads 2 --use-shmem
}


# 10 minutes
function perf_tests_1() {
    # 60 sec each
    run driver_test splinter_test --perf                                    --num-insert-threads 4  --num-lookup-threads 4                                                                             --num-inserts 10000 --cache-capacity-mib 512                    --num-normal-bg-threads 1 --num-memtable-bg-threads 1
    run driver_test splinter_test --perf                                    --num-insert-threads 63                        --num-range-lookup-threads 0                              --tree-size-gib 1
    run driver_test splinter_test --perf             --max-async-inflight 0 --num-insert-threads 4  --num-lookup-threads 4 --num-range-lookup-threads 0                              --tree-size-gib 2                     --cache-capacity-mib 512
    run driver_test splinter_test --perf             --max-async-inflight 0 --num-insert-threads 4  --num-lookup-threads 4 --num-range-lookup-threads 4 --lookup-positive-percent 10                   --num-inserts 10000 --cache-capacity-mib 512 --verbose-progress
    run driver_test splinter_test --perf             --max-async-inflight 0 --num-insert-threads 8  --num-lookup-threads 8 --num-range-lookup-threads 8 --lookup-positive-percent 10 --tree-size-gib 4                                              --verbose-progress
}

# 10 minutes
function perf_tests_2() {
    # 60 sec each
    run driver_test splinter_test --perf --use-shmem                        --num-insert-threads 4  --num-lookup-threads 4                                                                             --num-inserts 10000 --cache-capacity-mib 512                    --num-normal-bg-threads 1 --num-memtable-bg-threads 1
    run driver_test splinter_test --perf --use-shmem                        --num-insert-threads 63                        --num-range-lookup-threads 0                              --tree-size-gib 1
    run driver_test splinter_test --perf --use-shmem --max-async-inflight 0 --num-insert-threads 4  --num-lookup-threads 4 --num-range-lookup-threads 0                              --tree-size-gib 2                     --cache-capacity-mib 512
    run driver_test splinter_test --perf --use-shmem --max-async-inflight 0 --num-insert-threads 4  --num-lookup-threads 4 --num-range-lookup-threads 4 --lookup-positive-percent 10                   --num-inserts 10000 --cache-capacity-mib 512 --verbose-progress
    run driver_test splinter_test --perf --use-shmem --max-async-inflight 0 --num-insert-threads 8  --num-lookup-threads 8 --num-range-lookup-threads 8 --lookup-positive-percent 10 --tree-size-gib 4                                              --verbose-progress
}

# 2.5 minutes
function splinter_misc_tests_1()
{
    # 30 sec each
    run driver_test splinter_test --delete        --tree-size-gib 1
    run driver_test splinter_test --seq-perf      --tree-size-gib 1
    run driver_test splinter_test --semiseq-perf  --tree-size-gib 1
}

function splinter_misc_tests_2()
{
    # 60 sec
    run driver_test splinter_test --periodic      --tree-size-gib 1
}

function large_insert_stress_tests_1() {
    # 25, 50 sec each
    run unit/large_inserts_stress_test             --num-inserts  1000000
    run unit/large_inserts_stress_test             --num-inserts  2000000 --num-normal-bg-threads  4 --num-memtable-bg-threads 3
    run unit/large_inserts_stress_test --use-shmem --num-inserts  1000000
    run unit/large_inserts_stress_test --use-shmem --num-inserts  2000000 --num-normal-bg-threads  4 --num-memtable-bg-threads 3
}

function large_insert_stress_tests_2() {
    # 250 sec
    run unit/large_inserts_stress_test             --num-inserts  6000000 --num-normal-bg-threads 20 --num-memtable-bg-threads 8
}

function large_insert_stress_tests_3() {
    # 250 sec
    run unit/large_inserts_stress_test --use-shmem --num-inserts  6000000 --num-normal-bg-threads 20 --num-memtable-bg-threads 8
}

function forked_child_tests() {
    # 1 sec
    run unit/splinterdb_process_exit_test
    # MSan cannot see what other processes write to shared memory, and so it
    # reports values that they initialized.
    if [[ "$BINDIR" != *-msan* ]]; then
        # 40 sec
        run unit/splinterdb_sharing_test
        # 30 sec
        run unit/splinterdb_forked_child_test
    fi
}

function filter_tests() {
    # 2 sec each
    run driver_test filter_test --seed 135
    run driver_test filter_test --seed 135 --use-shmem
    # 255 sec
    run driver_test filter_test --perf

}

function unit_tests_1() {
    # 40 sec
    run unit_test
}

function unit_tests_2() {
    # 40 sec
    run unit_test --use-shmem
}

function btree_tests() {
    # 15 sec each
    #                                          default:  24
    run driver_test btree_test                            --seed 135
    run driver_test btree_test                --use-shmem --seed 135
    run driver_test btree_test --key-size   8             --seed 135
    run driver_test btree_test --key-size   8 --use-shmem --seed 135
    run driver_test btree_test --key-size 100             --seed 135
    run driver_test btree_test --key-size 100 --use-shmem --seed 135

    # 17 sec each
    #                                               default: 1 (but --perf requires >= 4)
    run driver_test btree_test --perf --cache-capacity-gib 4 --seed 135
    run driver_test btree_test --perf --cache-capacity-gib 4 --seed 135 --use-shmem
}

function misc_tests() {
    # 1 sec each
    run driver_test log_test --seed 135
    run driver_test log_test --seed 135 --use-shmem
    run driver_test log_test --crash
    # 14 sec
    run driver_test log_test --perf

    # 12 sec each
    run unit/splinter_test             --num-inserts 2000000
    run unit/splinter_test --use-shmem --num-inserts 2000000

    # Small runs, to check that the benchmark still works
    run_blob_key_bench --checks --cache-mib 64
    run_blob_key_bench --records 256 --queries 512 --common-prefix 4088 --cache-mib 32
    run_blob_key_bench --records 256 --queries 512 --variable --cache-mib 32
    run_blob_key_bench --records 256 --queries 512 --mode inline --key-bytes 128 --cache-mib 32
}

# The coop_sim_* groups need a build with BUILD_COOP_SIM=1, in which one thread
# runs at a time and only until it yields. See docs/waiting.md. They are not in
# all_tests.
function check_coop_sim_build()
{
    if [[ "$BINDIR" != *-coop* ]]; then
        echo "FAILED: ${FUNCNAME[1]} needs a build with BUILD_COOP_SIM=1"
        exit 1
    fi
    # On a busy machine, a long scan of cached pages, which need not yield, can
    # keep the CPU for longer than the default. So can a slow disk.
    export COOP_SIM_WATCHDOG_SECS=${COOP_SIM_WATCHDOG_SECS:-120}
    export COOP_SIM_STUCK_SECS=${COOP_SIM_STUCK_SECS:-300}
}

# Do "run ..." or "run_checkpointed ..." twice: switching threads in turn, and
# then at random, with every wait for I/O having to poll for itself.
function on_both_schedules()
{
    "$@"
    COOP_SIM_SEED=135 COOP_SIM_NO_IO_REAPER=1 "$@"
}

function coop_sim_unit_tests() {
    check_coop_sim_build
    on_both_schedules run unit_test
}

function coop_sim_module_tests() {
    check_coop_sim_build
    on_both_schedules run driver_test cache_test --seed 135
    on_both_schedules run driver_test cache_test --seed 135 --use-shmem
    on_both_schedules run driver_test cache_test --async
    on_both_schedules run driver_test btree_test --seed 135
    on_both_schedules run driver_test filter_test --seed 135
    on_both_schedules run driver_test log_test --seed 135
    on_both_schedules run driver_test log_test --crash
    on_both_schedules run driver_test io_apis_test
    on_both_schedules run unit/splinter_test --num-inserts 1000000
}

function coop_sim_splinter_tests() {
    check_coop_sim_build
    on_both_schedules run              driver_test splinter_test --functionality 1000000 100             --seed 135 --num-normal-bg-threads 4 --num-memtable-bg-threads 2
    on_both_schedules run_checkpointed driver_test splinter_test --functionality 1000000 100             --seed 135 --log $CHECKPOINT_OFTEN --stats
    on_both_schedules run_checkpointed driver_test splinter_test --functionality  500000 100 --use-shmem --seed 135 --log $CHECKPOINT_OFTEN --stats

    # A small cache, so that threads wait for free pages and for I/O.
    # The first is too short to count on a checkpoint when threads take turns.
    on_both_schedules run              driver_test splinter_test --perf          --max-async-inflight  0 --num-insert-threads 4 --num-lookup-threads 4 --num-range-lookup-threads 4 --num-inserts 300000 --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --num-normal-bg-threads 2 --num-memtable-bg-threads 2
    on_both_schedules run_checkpointed driver_test splinter_test --parallel-perf --max-async-inflight 10 --num-pthreads 8 --tree-size-mib 128                              --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --stats --num-normal-bg-threads 4 --num-memtable-bg-threads 2
    on_both_schedules run_checkpointed driver_test splinter_test --parallel-perf --max-async-inflight  0 --num-pthreads 8 --lookup-positive-percent 10 --tree-size-mib 128 --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --stats
    on_both_schedules run_checkpointed driver_test splinter_test --delete        --tree-size-mib 128 --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --stats
    on_both_schedules run_checkpointed driver_test splinter_test --periodic      --tree-size-mib 32 --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --stats
}

function coop_sim_stress_tests() {
    check_coop_sim_build
    # This includes tests with several processes. One cannot poll for the I/O of
    # another, so keep the background I/O thread.
    run                   unit/large_inserts_stress_test --num-inserts 1000000 --num-normal-bg-threads 4 --num-memtable-bg-threads 3
    COOP_SIM_SEED=135 run unit/large_inserts_stress_test --num-inserts 1000000 --num-normal-bg-threads 4 --num-memtable-bg-threads 3
}

# This group needs a build with BUILD_MEMORY_FAULT_INJECTION=1, in which memory
# allocations can fail. See docs/testing.md. It is not in all_tests.
function fault_tests() {
    if [[ "$BINDIR" != *-fault* ]]; then
        echo "FAILED: fault_tests needs a build with BUILD_MEMORY_FAULT_INJECTION=1"
        exit 1
    fi
    run unit/allocation_failure_test
    run unit/allocation_failure_test --use-shmem

    # Once it is set up, which takes fewer than 100 allocations, the cache must
    # work even if all others fail.
    run driver_test cache_test --seed 135 --fault-alloc-range 100 1000000000
    run driver_test cache_test --async    --fault-alloc-range 100 1000000000
}

# The tsan_* groups need a build with BUILD_TSAN=1, which reports data races but
# is about 10 times slower. So they are small, and mostly use several threads.
# See docs/testing.md. They are not in all_tests.
function check_tsan_build()
{
    if [[ "$BINDIR" != *-tsan* ]]; then
        echo "FAILED: ${FUNCNAME[1]} needs a build with BUILD_TSAN=1"
        exit 1
    fi
    # Remember enough to show the stacks of both threads, or of both locks.
    export TSAN_OPTIONS=${TSAN_OPTIONS:-history_size=5 second_deadlock_stack=1}
}

function tsan_unit_tests() {
    check_tsan_build
    run unit_test
}

function tsan_module_tests() {
    check_tsan_build
    run driver_test cache_test --seed 135
    run driver_test cache_test --async --cache-capacity-mib 256
    run driver_test btree_test --seed 135
    run driver_test filter_test --seed 135
    run driver_test log_test --seed 135
    run driver_test log_test --crash
    run driver_test io_apis_test
}

function tsan_splinter_tests() {
    check_tsan_build
    run_checkpointed driver_test splinter_test --functionality 200000 100             --seed 135 --log $CHECKPOINT_OFTEN --stats --num-normal-bg-threads 4 --num-memtable-bg-threads 2
    run_checkpointed driver_test splinter_test --functionality 200000 100 --use-shmem --seed 135 --log $CHECKPOINT_OFTEN --stats --num-normal-bg-threads 4 --num-memtable-bg-threads 2

    # A small cache, so that threads wait for free pages and for I/O.
    run_checkpointed driver_test splinter_test --perf          --max-async-inflight  0 --num-insert-threads 4 --num-lookup-threads 4 --num-range-lookup-threads 4 --num-inserts 300000 --memtable-capacity-mib 4 --cache-capacity-mib 48 --log $CHECKPOINT_OFTEN --stats --num-normal-bg-threads 2 --num-memtable-bg-threads 2
    run_checkpointed driver_test splinter_test --parallel-perf --max-async-inflight 10 --num-pthreads 8 --tree-size-mib 128                              --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --stats --num-normal-bg-threads 4 --num-memtable-bg-threads 2
    run_checkpointed driver_test splinter_test --parallel-perf --max-async-inflight  0 --num-pthreads 8 --lookup-positive-percent 10 --tree-size-mib 128 --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --stats
    run_checkpointed driver_test splinter_test --delete        --tree-size-mib 128 --cache-capacity-mib 192 --log $CHECKPOINT_OFTEN --stats
    run_checkpointed driver_test splinter_test --periodic      --tree-size-mib 32 --memtable-capacity-mib 4 --cache-capacity-mib 48 --log $CHECKPOINT_OFTEN --stats
}

function tsan_stress_tests() {
    check_tsan_build

    # Only tests which insert from several threads. The name must come last.
    DB_CAPACITY="" run unit/large_inserts_stress_test --num-inserts 1000000 --num-normal-bg-threads 4 --num-memtable-bg-threads 3 test_random_keys_
    DB_CAPACITY="" run unit/large_inserts_stress_test --num-inserts 1000000 --num-normal-bg-threads 4 --num-memtable-bg-threads 3 test_seq_key_seq_values_inserts_threaded
}

function all_tests() {
    cache_tests_1
    cache_tests_2
    cache_tests_3
    functionality_tests
    checkpoint_tests_1
    checkpoint_tests_2
    checkpoint_tests_3
    parallel_perf_test_1
    parallel_perf_test_2
    parallel_perf_test_3
    parallel_perf_test_4
    perf_tests_1
    perf_tests_2
    splinter_misc_tests_1
    splinter_misc_tests_2
    large_insert_stress_tests_1
    large_insert_stress_tests_2
    large_insert_stress_tests_3
    forked_child_tests
    btree_tests
    misc_tests
    filter_tests
    unit_tests_1
    unit_tests_2
}

# TESTS_FUNCTION names the functions to run, separated by spaces.
function main() {
    local tests_function
    for tests_function in ${TESTS_FUNCTION:-all_tests}; do
        $tests_function
    done
    cat_exec_log_file
}

main "$@"
