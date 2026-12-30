# Striped reader counters

Batch reader locks use `BATCH_RWLOCK_READER_STRIPES` aggregate counters per
lock, independent of `MAX_THREADS`. The default is 32 stripes; a build can
override the constant for hardware tuning. Every translation unit must use the
same value. A stripe accepts any number of readers subject to ordinary resource
and integer-representation limits; it is not an execution slot.

Reader acquisition preserves the sequentially consistent increment, writer-flag
recheck, and rollback protocol. A successful claim subtracts exactly one reader
reference before the writer drains all stripes. Unclaim restores one reference.
A live shared reference is released on its acquiring thread. A claim can move
to another thread because it carries no reader reference during that interval.
Each stripe row starts on a cache-line boundary. Debug builds provide a
quiescence-configured scheduling hook for the reader-admission regression test.

Batch readers, cache readers and pins use unsigned 32-bit counters. Each
acquisition performs one sequentially consistent atomic increment. A release
build asserts that the result is at most `INT32_MAX` (2,147,483,647)
outstanding references per reader stripe or pins per page. Reserving the
high bit means the first excess increment leaves a nonzero count while
the assertion fires. This assumes fewer than 2³¹ further increments can
race the fatal assertion. Counts across cache stripes are summed in 64 bits
for diagnostics.

`page_handle.read_ref_stripe` records the acquiring cache stripe explicitly.
Release and write upgrade use that receipt even after a thread handoff or the
acquiring thread exits. The async cache state retains a separate statistics TID;
its stripe uses existing alignment padding, keeping the 320-byte inline state
buffer and the 16-byte page handle unchanged.

At four cache reader stripes, reader and pin metadata use 20 bytes per
cached page, up from 9 bytes on main. This adds 2.75 MiB per GiB of 4 KiB
cached pages. With 32 stripes the release batch lock occupies 4,160 bytes,
the same size as on main. These changes do not affect the disk format.

This is the first step toward removing participant-count caps. The platform
registration allocator, statistics arrays, scratch arrays, task state, WAL
participants, and process-indexed AIO still use `MAX_THREADS`. The library-wide
registration limit has not been removed by this change.

## Validation and measurement

Focused batch tests cover colliding readers/claimants, the admission race,
cross-stripe claim transfer, shared-process draining, 128 simultaneous synthetic
identities beyond the platform registration range, the last valid count, and
failure on the first excess reference. Cache tests cover the last valid
reader and pin increments, 64-bit reference totals, and release after a
thread handoff, asynchronous operation or thread exit.

Build and run the focused suites with:

```sh
make BUILD_MODE=debug build/debug/bin/unit/batch_rwlock_test unit/writeback_set_test
build/debug/bin/unit/batch_rwlock_test
build/debug/bin/unit/writeback_set_test
build/debug/bin/unit/writeback_set_test --use-shmem
```

The reproducible paired comparison harness is documented in
[`benchmarks/striped_counters/README.md`](../benchmarks/striped_counters/README.md).
It preserves exact build identities, raw per-thread samples, tail latencies,
synchronized insertion slowdowns, and independent reopen verification.

The [32-bit comparison on fox](../benchmarks/striped_counters/ATOMIC32.md)
measures this implementation against main and the
[original 64-bit version](../benchmarks/striped_counters/RESULTS.md).
