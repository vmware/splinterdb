# Insert latency when the WAL ring fills on fox

On January 1, 2027 we compared `e1f18000e` (paced) with `647332662`
(unpaced) on fox. Both versions [coalesce queued barriers](WAL_COALESCING.md)
and have the same [1,024-slot WAL ring](../../docs/thread-state.md#backpressure).
The old pacer could delay an insert starting at 128 pending groups, a
quarter of its 512-group budget.

**Removing pacing increased throughput and lowered insert p99 and p99.9
in all 30 pairs. Insert p99.99 and maximum latency rose in every pair.**
With one asynchronous barrier every four inserts and no intermediate
waits, the unpaced writer filled the ring even without added sync delay.
In that case the median of the slowest insert in each run rose from
0.89 ms to 60.25 ms.

We subsequently [paced barrier submission](WAL_SUBMISSION.md) and repeated
the experiment with fresh controls on snafu.

## Throughput and insert latency

Each row compares paced → unpaced medians across ten pairs. Throughput
includes submitting the barriers and waiting for all completions. Changes
are medians of within-pair percentages with 95% paired bootstrap intervals.

| Delay added per `fdatasync` | Inserts/s | Throughput change | Syncs per run | Peak pending groups |
|---:|---:|---:|---:|---:|
| 0 ms | 45,108 → 73,364 | +63.2% [+39.8, +68.5] | 111 → 24.5 | 155 → 1,023 |
| 5 ms | 20,966 → 51,793 | +147.8% [+136.8, +156.7] | 107.5 → 23 | 159 → 1,023 |
| 50 ms | 5,407 → 31,875 | +490.6% [+476.4, +495.2] | 100 → 17 | 180 → 1,023 |

We timed each `splinterdb_insert` with a monotonic clock, excluding key
preparation, barrier submission and the final drain. We computed nearest-rank
percentiles and the maximum per run before taking medians.

| Added delay | p99 (µs) | p99.9 (µs) | p99.99 (ms) | Maximum (ms) |
|---:|---:|---:|---:|---:|
| 0 ms | 413 → 15.9 | 647 → 27.7 | 0.86 → 44.69 | 0.89 → 60.25 |
| 5 ms | 829 → 17.4 | 1,039 → 36.2 | 1.49 → 64.97 | 2.35 → 77.03 |
| 50 ms | 3,400 → 17.4 | 4,607 → 38.9 | 8.39 → 107.47 | 10.47 → 113.10 |

## Where the writer waited

One slot holds the open group. We sampled closed groups awaiting
durability after each submission and immediately before the next group's
first insert. At 1,023 pending groups, [the WAL](../../src/shard_log.c)
pins the stream and returns the last closed ticket. [The insert](../../src/core.c)
releases the insert lock and waits for durability through that ticket before retrying.
It can wait behind an existing sync and then issue a sync of its own.

Every unpaced run hit capacity. In each run, just seven or eight of
32,768 inserts (0.021–0.024%) accounted for most of the elapsed time.
This is why the stalls disappear at p99.9. The time share below is the
median fraction of the entire run spent inside those inserts. The two
rightmost columns count individual events across ten runs per delay.

| Added delay | Full-ring inserts per unpaced run | Time share | Inserts over 10 ms, paced → unpaced | Unpaced writer syncs before final drain |
|---:|---:|---:|---:|---:|
| 0 ms | 7 | 73.5% | 0 → 70 | 70 |
| 5 ms | 7 | 69.5% | 0 → 70 | 70 |
| 50 ms | 8 | 82.2% | 21 → 80 | 79 |

All 220 unpaced inserts immediately following a full sample took over
10 ms. Every other unpaced insert took under 0.32 ms. All 219 syncs
issued by the writer before the final drain occurred in groups that
started with a full sample. The longest unpaced insert was 134.22 ms.
With pacing, the backlog never exceeded 183 groups, the writer issued
no syncs before the drain and the longest insert was 12.80 ms.

Barrier submission itself remained relatively quick. At 50 ms added
delay, median per-run submission p99 rose from 8.0 to 18.1 µs. That
measures the call to enqueue the barrier, excluding time to completion.

This workload deliberately lets a single writer outrun durability.
It shows how removing pacing concentrates waiting in a few inserts.
It does not estimate stall frequency with a bounded pipeline, ordinary
barrier rates or competing writers. A caller that needs smoother inserts
can limit outstanding barriers and wait for completions between bursts.

## Method and validation

- We used GCC 14.2 release builds in private worktrees on fox
  (i7-6820HQ, CPUs 0–7, AC power). Package temperature samples ranged
  from 41 to 46 °C. The package throttle counter stayed unchanged.
- Each run used a fresh 8 GiB database, direct I/O, 256 MiB cache, one
  normal worker and one memtable worker. We disabled statistics, automatic
  cuts, log-size checkpoints and foreground help triggered by queue length
  (`queue_scale_percent = UINT64_MAX`). The writer could help during
  the final notification waits.
- The writer submitted 8,192 barriers on one stream, each after four
  sequential 24-byte keys with 100-byte values. A link-time wrapper
  slept before each real `fdatasync` in the timed region. Each sync
  could cover many groups. We simulated repeatedly slow syncs, leaving
  page writes unchanged. The zero-delay control used the same submission
  pattern. Each run recorded 32 MiB written and zero bytes read during
  timing.
- We excluded one warmup per version and delay, shuffled delay order
  each round and alternated version order (five pairs each way per delay).
  Intervals use 10,000 resamples of pairs without adjustment for multiple
  comparisons.
- We checked every cut, notification and final durable ticket. After the
  writer exited without closing, the parent reopened the database and
  checked every key and value and the end of the scan. All 60 measured
  runs passed, covering 1,966,080 inserts and 491,520 barriers. All six
  warmups also passed.
- The fox reservation was `fox-wal-stall-0101-363d9617ac4e`. Both builds
  used driver SHA-256
  `2531a16194371e24672efc7c1221249b11b5932d6bc0722b94929fa625272231`.
  The driver, scripts, manifests and traces remain outside Git.
