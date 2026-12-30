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

Batch readers and clockcache readers/pins use 64-bit counters. Increments check
exhaustion before publishing a wrapped counter, so a writer or evictor cannot
mistake overflow for zero readers/pins. Aggregate cache-reference diagnostics
saturate at `UINT64_MAX` and are not ownership predicates.

`page_handle.read_ref_stripe` records the acquiring cache stripe explicitly.
Release and write upgrade use that receipt even after a thread handoff or the
acquiring thread exits. The async cache state retains a separate statistics TID;
its stripe uses existing alignment padding, keeping the 320-byte inline state
buffer and the 16-byte page handle unchanged.

At four cache reader stripes, reader/pin metadata grows from 9 to 40 bytes per
cached page: an additional 7.75 MiB per GiB of 4096-byte cached pages. A release
batch lock is 8256 bytes at 32 stripes, compared with 4160 bytes on the base
commit. These changes are in-memory only and do not change the disk format.

This is the first step toward removing participant-count caps. The platform
registration allocator, statistics arrays, scratch arrays, task state, WAL
participants, and process-indexed AIO still use `MAX_THREADS`. The library-wide
registration limit has not been removed by this change.

## Validation and measurement

Focused batch tests cover colliding readers/claimants, the admission race,
cross-stripe claim transfer, shared-process draining, 128 simultaneous synthetic
identities beyond the platform registration range, wide counts, and pre-wrap
failure. Cache tests exceed the old 16-bit reader and 8-bit pin limits and retain
cross-thread/async/after-thread-exit receipt coverage.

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

The [2026-12-29 comparison on fox](../benchmarks/striped_counters/RESULTS.md)
reports throughput, latency, memory use, validation and machine variability.
