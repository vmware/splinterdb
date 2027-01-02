# Pacing asynchronous WAL submissions on snafu

On January 1, 2027 we compared `647332662` (unpaced) with `8b8dea503`
([submission pacing](../../docs/thread-state.md#backpressure)). Both builds
coalesce queued barriers and use the same 1,024-slot ring. Neither delays
inserts based on WAL backlog below full capacity.

**Each of the 30 unpaced runs filled the ring. None of the 30 paced runs
did.** Pacing eliminated all 225 observed inserts over 10 ms. The longest
paced insert across 983,040 inserts took 0.241 ms. Every submission
succeeded. The cost was higher submission latency, higher insert p99.9
and lower throughput with repeated slow syncs.

## How much waiting moved into submission?

Each cell compares unpaced → paced medians of ten runs per version.
“Maximum” is the median of each run's slowest insert. Submission p99
measures the asynchronous call, excluding time to completion.

| Delay per sync | Insert p99 (µs) | Insert p99.9 (µs) | Insert p99.99 (ms) | Maximum insert (ms) | Submission p99 (ms) |
|---:|---:|---:|---:|---:|---:|
| 0 ms | 5.43 → 5.85 | 10.8 → 13.0 | 30.73 → 0.027 | 33.77 → 0.063 | 0.0044 → 1.081 |
| 5 ms | 5.31 → 6.02 | 11.9 → 14.2 | 37.88 → 0.033 | 40.06 → 0.063 | 0.0041 → 1.094 |
| 50 ms | 5.28 → 9.69 | 12.4 → 23.5 | 98.92 → 0.035 | 101.08 → 0.056 | 0.0040 → 1.194 |

A new asynchronous cut backs off once for 1 ms with a normal worker
and at least 895 pending groups. If the retry would take the last slot
reserved for blocking callers, it returns EAGAIN. This keeps asynchronous
cuts alone from filling the default ring, even with multiple submitters.
Paced peak backlog ranged from 911–919, 915–927 and 987–1,018 groups at
the three respective delays. The writer issued no syncs before the final
drain with pacing. The 1 ms backoff is a requested delay. The longest
submission measured 6.03 ms.

## Throughput including final drain

Changes are median within-pair percentages with 95% paired bootstrap
intervals. The last column gives the median share of total elapsed time
inside the submission calls, including pacing.

| Delay per sync | Inserts/s | Paired change | Syncs per run | Share in submission |
|---:|---:|---:|---:|---:|
| 0 ms | 116,428 → 117,629 | +0.73% [−2.79, +5.09] | 25 → 20 | 3.6% → 79.2% |
| 5 ms | 94,552 → 87,087 | −7.78% [−12.03, −1.95] | 17.5 → 19 | 2.8% → 82.3% |
| 50 ms | 37,088 → 27,445 | −25.58% [−26.32, −24.82] | 17 → 18 | 1.0% → 87.2% |

Without injected delay the throughput interval includes zero. With
50 ms delay the paced build was slower in all ten pairs. At that delay
the median length of the final drain also rose from 52.7 to 110.2 ms.

## Conditions and validation

- Both versions ran on snafu, an i7-12800H on AC power, pinned to CPUs
  12–19, with GCC 14.2 release builds. Package samples ranged from
  96 to 100 °C and the package throttle counter advanced. Excluding
  pairs where the sampled efficiency core throttle counters (CPUs 12
  and 16) advanced during either run left 8, 9 and 8 pairs. Their median
  throughput changes were +1.9%, −6.8% and −25.4%. The hot machine and
  short runs limit precision.
- We reused the [overload workload](WAL_OVERLOAD.md#method-and-validation)
  on fresh 8 GiB databases with 256 MiB cache and direct I/O. A single
  writer submitted 8,192 asynchronous barriers after four inserts apiece
  with no intermediate waits. Each real timed `fdatasync` had 0, 5 or
  50 ms added. We used one normal and one memtable worker, statistics
  off, automatic cuts and checkpoints disabled, and
  `queue_scale_percent = UINT64_MAX` to isolate ring pressure from
  foreground task assistance. Blocking barriers or insert threads
  helping queued tasks can still wait for I/O. These measurements give
  no general latency bound.
- We shuffled delay order each round and alternated build order, five
  pairs each way per delay. We excluded one warmup per build and delay.
  We computed nearest-rank insert and submission percentiles per run
  and used 10,000 bootstrap resamples of pairs without adjustment for
  multiple comparisons.
- All 60 measured runs and six warmups passed. Each timed run recorded
  32 MiB written and zero bytes read. We verified every notification,
  the final durable ticket and the recovered contents after the writer
  exited without closing. Measured runs covered 1,966,080 inserts and
  491,520 barriers.
- Reservation `wal-submit-0101-dcfacce417c3` used driver SHA-256
  `2531a16194371e24672efc7c1221249b11b5932d6bc0722b94929fa625272231`.
  The raw traces and driver stay outside Git. A subsequent change to
  [automatic retry after failure](../../docs/log-group-limit.md)
  is outside the measured commits and workload.

## Regression coverage

The automatic, asynchronous, blocking and concurrent barrier tests passed
after the retry change in release, debug with allocation failures enabled,
four-slot single-stripe debug, cooperative simulation and ThreadSanitizer.
The tests cover a stalled device, workerless submission, shared cuts at the
limit, rejection without consuming the notification, blocking recovery
and a backlog left by failed syncs. With the default ring, the last test
fails 895 consecutive syncs and verifies that later inserts restore
automatic durability. We ran targeted tests, leaving the full suites to CI.
