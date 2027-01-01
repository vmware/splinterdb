# Coalescing queued WAL barriers on snafu

On January 1, 2027 we compared `a2c6a0b9f` with `f86418681` on snafu.
Both versions used the [same ring and insert pacer](WAL_RING.md)
with 1,024 slots, 32 stripes and a budget of 512 groups. We later
[removed the pacer](../../docs/thread-state.md#backpressure) and
[measured insert stalls under overload](WAL_OVERLOAD.md). This comparison
isolates coalescing with pacing enabled in both versions. The change lets
a [queued barrier](../../docs/async-durable-barriers.md) sync a contiguous
prefix of closed groups on the same WAL. The worker can wait for extra
I/O but never pauses to collect more requests.

**Coalescing improved throughput and reduced observed p99 latency in
all 24 pipeline pairs.** Even where the backlog stayed below the pacing
threshold, sharing the device sync cut the time spent draining the burst.
The largest gain came at depth 256, where coalescing also kept the
backlog below the threshold in every measured run.

## Pipelined barriers

One writer submitted a barrier after every 64 inserts. Each run issued
1,536 requests and wrote 18 MiB. Depth is the number of submissions per
burst before waiting for all notifications. The table gives medians
before and after coalescing. Changes are medians of within-pair changes
with 95% paired bootstrap intervals.

| Depth | Updates/s | Throughput change | `fdatasync` calls | Observed p99 (ms) | p99 change |
|---:|---:|---:|---:|---:|---:|
| 64 | 289,114 → 353,523 | +22.2% [+17.9, +25.4] | 1,512 → 543.5 | 10.52 → 2.05 | −80.2% [−86.2, −70.4] |
| 128 | 307,639 → 360,197 | +17.6% [+14.7, +21.7] | 1,524 → 538.5 | 18.73 → 1.43 | −92.3% [−93.1, −85.4] |
| 256 | 239,664 → 360,909 | +49.9% [+47.2, +63.1] | 1,530 → 532 | 52.32 → 2.36 | −96.1% [−97.0, −94.7] |

We sampled closed groups awaiting durability immediately after each
submission, using the published accepting ID and durable ticket. We
checked that each submission closed one new group. A group may already
be durable while its notification is still queued.

| Depth | Range of per-run peak backlog before | After | Median time inserting before → after |
|---:|---:|---:|---:|
| 64 | 44–55 | 8–31 | 259 → 256 ms |
| 128 | 85–123 | 8–33 | 254 → 262 ms |
| 256 | 134–156 | 8–33 | 364 → 265 ms |

At depth 256 the original code reached at least 128 pending groups on
305–457 submissions per run with another insert due in the burst.
Coalescing reduced that count to zero. The median paired change in
insert time was −26.6% [−36.3, −25.0]. These samples identify when the
pacer could engage. They do not count actual sleeps or isolate how much
of the gain came from avoiding them. At depths 64 and 128, the paired
intervals for insert time included zero.

We counted device sync calls in the timed region with a link-time
wrapper around `fdatasync`. Observed latency starts just before
submission. After each submission the writer polled notifications in
order until it found an incomplete one. At burst end it waited in order
for all completions. We used the first successful observation for each
request, an upper bound on its completion time. Deferring observation
until the final waits includes time spent inserting later records. At
depth 256 that alternative p99 was 64.80 → 44.43 ms.

## One outstanding barrier

Each version issued one device sync per request. The throughput and
p99 intervals all include zero. These runs leave uncertainty about
small throughput changes and considerable uncertainty about tail latency.

| Inserts per barrier | Writers | Throughput change | Observed p99 change |
|---:|---:|---:|---:|
| 32 | 1 | +1.4% [−2.0, +6.0] | −4.9% [−25.0, +30.7] |
| 4,096 | 1 | +4.0% [−2.9, +6.5] | +10.1% [−12.9, +45.0] |
| 4,096 | 4 | +1.3% [−4.6, +6.8] | +1.9% [−42.6, +39.3] |

## Conditions and validation

- We used snafu's i7-12800H on AC power, CPUs 12–19 (efficiency cores),
  GCC 14.2 release builds and the same instrumented harness in both
  private worktrees. The host was hot. We observed `cpptools` using
  a full CPU before the run. Package temperatures sampled at run
  boundaries were 92–100 °C and the package throttle counter advanced.
  As a sensitivity check, we excluded pairs where either sampled
  efficiency core throttle counter (CPUs 12 and 16) advanced during
  either invocation. The median pipeline gains were +22.2%, +17.5%
  and +49.9% over 8, 5 and 8 remaining pairs. Thermal conditions and
  background load limit how precisely these short timings generalize.
- We used [the WAL ring workloads](WAL_RING.md#measurement-method)
  with fresh databases, direct I/O, 256 MiB cache, statistics off and
  automatic cuts and log-size checkpoints disabled. Each workload had
  one excluded warmup per version and eight measured pairs. We shuffled
  workloads and alternated version order, four pairs each way. Intervals
  use 10,000 bootstrap resamples of paired percentage changes with no
  adjustment for multiple comparisons. No timed reads were recorded
  and write volume matched in every pair.
- After each writer exited without closing, the parent reopened the
  database and verified every key and value and the end of the scan.
  All 96 measured runs passed, covering 13,146,112 inserts and 93,248
  requests. The 12 warmups passed too. The reservation was
  `wal-coalesce-0101-01bc38847264`. The driver SHA-256 was
  `a41f61987b200ff73e9c0e2304eda59cfcbe180eb6601da027a56ac543da6aee`.
  The driver, manifests and individual measurements remain outside Git.
- Targeted WAL, pacer and barrier tests passed in release, debug with
  allocation failures enabled, four-slot single-stripe debug, cooperative
  simulation and ThreadSanitizer. We repeated the cooperative barrier
  and log checks with seed 135 and the I/O reaper disabled. The new
  cases cover a pinned writer, allocation failure, writeback failure
  and a failed shared device sync followed by retry. Each functional log
  run recovered 500,000 records, including shared memory and crash tests
  in release and debug. We did not rerun the full unit suites.
