# WAL groups and pacing on fox

These measurements predate [barrier coalescing](WAL_COALESCING.md).
We kept the [ring capacity limit](../../docs/thread-state.md#backpressure)
and later removed the soft insert pacer tested here.

On December 31, 2026, we compared the [step 4 WAL design](../../docs/thread-state.md#pinning-wal-groups)
at `bb12505fed291035154f87c7356aaec9495b4dcc` with `origin/main` at
`1ad7897fbbfa76718d021b27dea2254a9292e94d` (#721). The new code uses
a 1,024-slot ring and 32 stripes. The platform still limits registration
to 64 threads.

**The soft budget controls the cost of deep pipelines.** A budget of 64
started slowing writers after only 16 pending groups. We repeated the
comparison with larger budgets and selected 512. This starts pacing at
128 closed groups and leaves 512 slots beyond the soft budget. The
tradeoff is a larger backlog during a stall. The ring limits group count
per stream. It gives no fixed bound on bytes or pending notifications.

## Selected budget of 512

We built the same commit with `-DWAL_PACER_BUDGET=512`. The table gives
main medians and median within-pair changes with 95% bootstrap intervals
across eight pairs per workload. Higher throughput and lower latency
are better.

| Workload | Updates/s on main | Throughput change | Observed completion p99 change |
|---|---:|---:|---:|
| 32 inserts per barrier | 14,892 | −0.30% [−0.39, +0.76] | −2.88% [−5.31, +1.65] |
| 4,096 inserts, one writer | 295,422 | −3.74% [−8.88, +3.52] | −9.81% [−43.51, +2.18] |
| 4,096 inserts, four writers | 378,645 | −1.38% [−15.89, +8.46] | −4.15% [−12.32, +8.48] |
| 64 pipelined barriers | 53,817 | +3.43% [+0.57, +10.81] | −13.71% [−17.39, −4.91] |
| 128 pipelined barriers | 59,600 | +5.91% [+0.22, +7.45] | −8.49% [−14.56, +1.09] |
| 256 pipelined barriers | 61,227 | −12.15% [−14.08, −7.70] | +16.49% [+10.22, +18.04] |

A burst of up to 128 submissions followed by a full drain can finish
before the next insert incurs a delay. The gains at 64 and 128 are
specific to these runs. The 256-deep pipeline can exceed that threshold.
At that depth, insert time rose 50.16% [44.75, 61.94] and throughput fell
in both orders. With frequent barriers, insert time rose 2.70% [1.14, 3.82]
even though the end-to-end throughput interval included zero. Both
large-batch results were too noisy to rule out meaningful losses.

All 96 measured runs verified 13,146,112 inserts after 93,248 barriers.
All 12 warmups passed. Median timed reads were zero. Writes matched at
8.59 MiB for frequent barriers, 35.63 MiB for large batches and 18 MiB
for the pipelines. Temperatures were 45–49 °C with an unchanged throttle
counter. The window was `fox-wal-ring-1231-eaed657eeecd`.

## Initial comparison with a 64-group soft budget

We started with eight pairs per workload.

| Workload | Updates/s on main | Throughput change | Observed completion p99 change |
|---|---:|---:|---:|
| 32 inserts per barrier | 14,753 | +0.76% [−1.97, +1.42] | −1.71% [−7.59, +6.76] |
| 4,096 inserts, one writer | 283,338 | +0.73% [−4.71, +12.07] | −15.51% [−59.26, +6.62] |
| 4,096 inserts, four writers | 360,385 | +2.97% [−14.69, +16.78] | +6.16% [−1.18, +22.66] |
| 64 pipelined barriers | 54,882 | −21.94% [−32.18, −16.16] | +39.27% [+26.24, +49.43] |

The pipeline spent a median 2.06 s inserting, up from 1.13 s. Both
orders showed a throughput loss. In the frequent case time in inserts
rose 3.32% [2.07, 6.26]. The end-to-end throughput interval including
device waits crossed zero. Four-writer results
depended on order (−13.52% when main ran first, +10.34% when it ran
second). The data leave considerable uncertainty about that case.

All 64 measured runs verified recovery of 10,000,384 inserts after
44,096 barriers. Eight warmups also passed. Median timed reads were
zero, and write volume matched across versions. Sampled package
temperatures were 41–45 °C. The thermal throttle counter did not change.
The window was `fox-wal-ring-1231-5a66a094470c`.

## Isolating pacing

In a fresh window we tested the same main binary and two builds of
`bb12505fe` differing in `WAL_PACER_BUDGET`. We used 12 rounds per depth,
running all six possible orders twice and excluding one warmup round.
Each pipeline issued 1,536 barriers with 64 inserts before each one.
For depth 128 we halved the number of rounds of notifications from 24
to 12. The following changes are paired against main.

| Depth | Budget | Updates/s on main | Throughput change | Observed completion p99 change |
|---:|---:|---:|---:|---:|
| 64 | 64 | 55,999 | −24.41% [−27.77, −22.21] | +44.18% [+39.52, +50.15] |
| 64 | 256 | 55,999 | +2.27% [−0.41, +8.06] | −10.17% [−14.48, +2.41] |
| 128 | 64 | 60,695 | −34.32% [−36.26, −32.08] | +75.13% [+63.91, +78.74] |
| 128 | 256 | 60,695 | −10.34% [−13.06, −8.61] | +5.47% [+1.85, +12.58] |

The larger budget beat the smaller one in all 24 direct throughput
comparisons. At depth 64 the median change was +37.80% [32.93, 43.84].
At depth 128 it was +34.40% [32.20, 40.23]. With the 64-group budget,
pacing starts after 16 closed groups. At depth 128 this raised median
insert time from 0.99 s to 2.32 s and reduced time in notification waits
from 0.50 s to 0.13 s. The shorter wait recovered only part of the time
spent delaying inserts. A budget of 256 starts pacing after 64 groups,
so a burst of 64 can finish before the next insert needs to wait.

All 72 measured runs verified 7,077,888 inserts after 110,592 barriers.
The six warmups passed too. Median timed reads were zero and writes
were 18 MiB for each version and depth. Temperatures were 43–50 °C with
an unchanged throttle counter. The window was
`fox-wal-ring-1231-d962eba017f4`.

## Measurement method

All measurements used fox, an i7-6820HQ with four cores and eight logical
CPUs (0–7). We built both static libraries in separate checkouts with
GCC 14.2 in release mode and linked the same public API driver using
`benchmarks/build_barrier_bench.py`. The driver source SHA-256 was
`41f6f429ef5baf3514db0d0dac6e2bc1268480665b49ca270f598cebcb440f53`.
The source, commands, binary hashes and individual samples remain outside
Git in the reservation directories on fox.

Each run created a fresh 8 GiB database with a 256 MiB cache and direct
I/O. Logging was enabled. Statistics, automatic group cuts and automatic
log-size checkpoints were disabled. The driver inserted sequential 24-byte
keys with 100-byte values. The timer covers inserts, barrier submission
and notification waits. CPU time includes all threads in the writer process.
After the last wait the writer exited without closing. The parent reopened
the database and checked every key and value in order, including the end of
the scan. Creation, recovery and verification were outside the timer.

- The frequent case ran 1,100 batches of 32 inserts, with no workers.
  One barrier per batch exercises a full lap of the ring.
- Both larger batches ran 60 rounds of 4,096 inserts and one barrier per
  round with a memtable worker and a normal worker. Four writers divided
  each batch by key index modulo four and synchronized at both ends.
- The pipeline used one writer and the same two workers. It submitted a
  barrier after every 64 inserts and waited for notifications in order
  after each burst. There were 24 bursts of 64, 12 of 128 or 6 of 256.
  Queue scale was `UINT64_MAX` here and 100% elsewhere. This lets
  the normal worker fall behind without foreground queue assistance
  on each insert. Observed latency includes later inserts
  and waits for earlier notifications.

Each case started with one excluded warmup per version. The runner shuffled
cases in each round. Two-version windows alternated which version ran
first within each pair. Each window used a fresh reservation on AC power
with both locks held and no other registered participants. The runner
checked for suspension and AC loss before and after each run.
Intervals are the 2.5th and 97.5th percentiles of 10,000 paired bootstrap
resamples of median percentage change. We did not adjust for multiple
comparisons. These short runs measure logged inserts and durability.
They cannot establish sustained compaction
performance or scalability beyond the current platform limit.

## Correctness

On snafu the initial implementation (`ffcfacdd4`) passed 344 tests in
each release unit suite, private and shared, with six skips each. All
six forked-child tests passed with two processes and one million inserts.

After moving writer and staging allocation ahead of blob construction
(`bb12505fe`), targeted tests passed on snafu with the original 64-group
budget in release, Clang 19 debug with allocation failures enabled,
a four-slot single-stripe debug build,
cooperative simulation and ThreadSanitizer. The functional log test
recovered 500,000 records, including in shared-memory and crash runs.
The cooperative simulation also passed with seed 135 and the I/O reaper
disabled.

On fox the release build with the selected 512-group budget passed all
60 tests in `splinter_test` in both private and shared memory, the six
forked-child tests and all three pacer tests. The ordinary, shared-memory
and crash runs of `log_test` each recovered 500,000 records. The final
source change made the tested override the default. We did not repeat
the aggregate unit suites or sanitizers after that tuning change.

The tests suspend a writer across ring reuse, hold 129 preparations on
one stripe, inject allocation failures before blob creation and during
packing, and exercise a full ring with no workers. They check that a
failed device barrier preserves the slots, that rejection leaves the
notification idle and that an insert waiting for space can fail before
changing the key.
