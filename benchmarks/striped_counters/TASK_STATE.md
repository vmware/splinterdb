# Step 3 on fox

On December 31, 2026, we compared [task workers and waits](../../docs/thread-state.md)
at `9f7de507e9295cd47b239669602944bda0cf0bff` with `origin/main` at
`7f97a55737e0ccd9216ddbb446d5f3ded6fa8b4f` (#719). Both builds used GCC
14.2 and the release settings. The comparison covers the whole change,
including the move of the platform waits. The registration limit remains 64.

**The clearest cost was CPU time with both worker groups active and no WAL.**
The same workload used 4.32% more CPU time in the first comparison and
4.67% more in a fresh window. The corresponding throughput changes were
+0.28% and −0.35%. We did not find a consistent throughput loss in the
two checkpoint cases we repeated.

## Paired results

The table gives the median paired percentage change from main with a 95%
bootstrap interval across 12 pairs per row. Higher throughput is better.
Lower latency and CPU time are better. The two worker counts are memtable
and normal workers, respectively. Depth is the number of barriers launched
after each batch of inserts.

| Durability | Workers | Depth | Updates/s on main | Throughput change | Completion p99 change | Process CPU time change |
|---|---|---|---:|---:|---:|---:|
| Checkpoint | 0 + 0 | 8 | 4,125 | −0.94% [−2.59, −0.01] | +1.65% [+0.21, +5.08] | +2.35% [−0.15, +3.50] |
| Checkpoint | 1 + 0 | 8 | 4,143 | −0.89% [−1.57, +0.49] | −0.24% [−1.88, +3.12] | +1.87% [−0.51, +2.53] |
| Checkpoint | 1 + 1 | 8 | 3,505 | +0.28% [−0.25, +2.65] | +0.40% [−1.46, +1.90] | +4.32% [+1.74, +6.27] |
| WAL | 0 + 0 | 8 | 74,145 | −0.43% [−1.34, +0.57] | +0.34% [−1.94, +2.89] | +0.63% [−2.69, +2.76] |
| WAL | 1 + 1 | 1 | 74,228 | −0.79% [−1.61, +1.11] | −0.04% [−0.47, +1.12] | +0.93% [−0.25, +3.97] |

## Follow-up

We repeated the two checkpoint cases that showed a throughput or CPU
difference in the first window. We kept the binaries, inputs and hardware
fixed, reversed the starting order and took 16 fresh pairs per case.

| Workers | Updates/s on main | Throughput change | Completion p99 change | Process CPU time change |
|---|---:|---:|---:|---:|
| 0 + 0 | 4,117 | −0.09% [−1.18, +1.38] | +1.33% [−0.79, +2.25] | +0.37% [−1.75, +2.04] |
| 1 + 1 | 3,517 | −0.35% [−0.86, +0.94] | +1.89% [+0.05, +3.96] | +4.67% [+2.48, +7.98] |

With zero workers, the initial throughput drop did not repeat. With both
groups staffed, the candidate used more CPU in 10 of 12 initial pairs and
13 of 16 repeat pairs. Median process CPU time rose from 2.35 s to 2.46 s
in the repeat. Median observed completion p99 went from 42.63 ms to 43.46 ms.
The latency signal was weaker in the first window. These measurements do
not distinguish changes in scheduling, busy waiting and compaction work.

All 184 measured runs passed the recovery check, covering 6,656,000 updates
and 195,200 barriers. The 14 warmup runs also passed. Both windows had
sampled package temperatures of 41–50 °C and an unchanged thermal throttle
counter. The runner checked AC power and boot time against monotonic time
before and after each run. Neither window crossed a suspend.

## Method

- Both versions ran on AC power on fox, an Intel Core i7-6820HQ with
  four cores and eight logical CPUs. Each window held both reservation
  locks and had no other registered participants. All timings here come
  from fresh post-resume windows on fox. We excluded the pre-suspend
  smoke tests on snafu.
- One client issued 100 batches of 128 sequential inserts without the WAL
  or 400 batches of 256 with it. Keys were 24 bytes, values 100 bytes.
  After each batch the client launched all barriers together, waited for
  notifications in submission order and verified each status. A burst of
  WAL barriers can share a cut. Completion measures time from submission
  until the client observes the result and includes time spent on other
  notifications. Throughput includes inserts, barrier launches and waits.
  CPU time covers all threads in the writer process.
- Each run used a fresh 8 GiB database, 256 MiB cache, direct I/O,
  queue scale 100%, statistics off and automatic WAL cuts and checkpoints
  disabled. Median timed read traffic was zero. Writes were about 34–37 MiB
  without the WAL and 16 MiB with it. After each run the writer exited
  without closing, the parent reopened and scanned the database, checked
  every key and value in order and rejected missing or extra records.
  Creation, recovery and validation were outside the timer.
- Each case started with one excluded warmup pair. We shuffled cases per
  round and alternated order within each case. The estimates use the
  median of within-pair percentage changes and 10,000 bootstrap resamples.
  Intervals are per metric and do not adjust for multiple comparisons.
  This workload concentrates on queued barriers. It does not estimate the
  cost of sustained compaction, registration or worker startup.
- The same harness source was linked with each static library, using
  `benchmarks/build_barrier_bench.py` with a separate burst driver.
  The source SHA-256 was
  `b81b2c8c9d742af486cfaab742107f6a23163cfb3ed2d1fb71c70a44f972556d`.
  The reservation records, binary hashes and raw samples remain outside
  Git in fox windows `fox-task-state-1231-s3-2eee04692068` and
  `fox-task-state-1231-s3-767750155b18`.

## Correctness

- On snafu both release unit suites, private and shared, completed before
  suspension. Each passed 332 tests with 6 skips and no failures.
  Clang 19 debug builds exercised worker allocation failures, partial
  starts, zero workers, per-group assistance and barrier completion.
  Release tests also covered the opener closing first, child processes,
  process exit and a failed close.
- On fox the task, wait, asynchronous barrier and checkpoint publication
  tests passed under the cooperative simulator on both round-robin and
  randomized schedules. The latter used seed 135 with no I/O reaper.
  The task and asynchronous barrier tests also passed under ThreadSanitizer.
