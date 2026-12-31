# Step 2 performance on fox

On December 31, 2026, [step 2](../../docs/thread-state.md) reduced
single-writer unlogged insert throughput by **2.93% with statistics enabled**.
All four pairs were slower. With statistics disabled the estimate was
−0.67% and its interval included zero. The lookup estimates were within
the variation seen between identical binaries. The short four-writer
workloads gave wide intervals.

The baseline was `537314065cd56904600b4e3e5573fd0f1750e3ed` from
`origin/main`, which already includes the striped reader counters in #716.
The candidate was `00fab487de96b69f947c62b3e5f2175af725b17e`. Both used
GCC 14.2 release builds and the default stripe counts. These runs measure
the combined effect of the cache hints, platform scratch and statistics
changes. They do not test a larger registration limit.

The [histogram follow-up](#removing-the-histogram-sample-counter) compares
the next revision directly with this version of step 2.

## Paired results

Throughput columns show medians in thousands of operations per second.
Changes use the geometric mean of the four candidate/main ratios. The
intervals are per-workload 95% Student t intervals on the paired log
ratios, with no correction for multiple comparisons. The last column gives
the two medians of per-run p99 service latency, in microseconds.

| Workload | Stats | Main | Step 2 | Change | 95% interval | p99 main → step 2 |
|---|---|---:|---:|---:|---:|---:|
| 16 readers, resident | Off | 3,619 | 3,597 | −0.61% | [−2.55%, +1.37%] | 2.688 → 2.720 |
| 16 readers, resident | On | 3,505 | 3,491 | −0.10% | [−1.08%, +0.90%] | 2.784 → 2.784 |
| 1 writer, WAL off | Off | 955 | 951 | −0.67% | [−1.71%, +0.37%] | 5.312 → 5.312 |
| 1 writer, WAL off | On | 908 | 882 | −2.93% | [−4.53%, −1.32%] | 5.248 → 5.312 |
| 4 writers, WAL on | On | 2,082 | 2,026 | −1.39% | [−11.40%, +9.74%] | 10.880 → 10.880 |
| 4 writers and 4 readers, WAL off, inserts | On | 1,726 | 1,800 | +3.27% | [−4.40%, +11.56%] | 9.088 → 9.088 |
| Same mixed runs, queries | On | 1,346 | 1,359 | +0.26% | [−2.93%, +3.55%] | 5.824 → 5.888 |
| Control, identical main in both lookup slots | Off | 3,620 | 3,582 | −0.91% | [−1.43%, −0.39%] | 2.688 → 2.720 |

The lookup control itself showed an apparent loss, so its narrow interval
understates the uncertainty around small differences. There was no
identical-binary insert control. In an exploratory comparison, dividing
the stats-on insert ratio by the stats-off ratio within each block gives
an additional −2.28% [−3.62%, −0.92%]. The stats-enabled path is the
first place to investigate. The experiment cannot attribute that cost to
a specific counter, histogram or instruction.

## Conditions and checks

- All benchmark builds, fixtures, measurements and performance checks ran on fox,
  an i7-6820HQ with four physical cores and CPUs 0–7. The other registered
  fox project acknowledged the window. Both exclusive locks were held.
  AC power stayed on, sampled package temperature peaked at 81 °C and the
  package throttle counter did not increase.
- The [paired harness](README.md) used identical benchmark sources for both
  revisions within each stats setting. The frozen copies set `use_stats`
  explicitly, set a 20 ms insert reporting interval and captured final
  per-reader counts and hits after timing. Each of four blocks ran six
  workload configurations and one identical-main lookup control. Each
  configuration ran twice in each order. Cooling pauses lasted 5–19 seconds.
- Each run used a 512 MiB cache, 16 GiB database capacity, 24 MiB memtables,
  one memtable worker, four normal workers and seed 1. Resident uniform
  lookups used a common one-million-record main fixture per stats setting,
  direct I/O, a full warm scan, three seconds of warmup and six measured
  seconds. The measured phases reported zero read bytes and no swapping.
- Inserts used fresh images, buffered I/O, 16-byte keys and values, and
  fixed totals of five million records for one writer and three million
  for four writers. Four-writer throughput represents roughly 1.5–1.8
  seconds of insertion per run. The mixed readers chose completed keys.
  All queries hit. All inserts completed, closed successfully and passed
  1,027 sampled reopen checks per writer. A separate 12-run validation
  used full scans of the smaller insert images.
- All 56 timed runs are included. The one-second monitor saw a sample
  below 1 GHz on all CPUs in four runs, potentially including untimed
  work. Omitting the corresponding pairs changes the stats-off lookup
  estimate to −0.13%, the stats-off single-writer estimate to −0.38%,
  the logged estimate to −3.56% and the control to −0.84%. Each of
  those three-pair intervals includes zero. No stats-on single-writer
  pair had such a sample.

The fox project was `threadstate-1231-s2`. Build, validation and measurement
windows were `fox-threadstate-1231-s2-6d9198bb8136`,
`fox-threadstate-1231-s2-af192efebaba` and
`fox-threadstate-1231-s2-6a92519a1180`. Build manifests, frozen scripts,
hashes and raw measurements remain in the project results directories
on fox.

## Correctness on snafu

The default GCC release unit suite passed 326 tests with six skips in each
of private and shared memory. All five fork tests passed with two child
processes and one million inserts per writer in the load tests. The initial
fork run exposed a divide by zero in the test's rate calculation for
subsecond runs. The test now uses fractional seconds. A logged 30,000-operation
functionality run with shared memory and statistics also passed.

With `STATS_STRIPES=1` and `CC_FREE_HAND_STRIPES=1`, the Clang debug
fault-injection build passed the platform, task, writeback and shared-memory
quick suites, including failed scratch allocation and retry. Two forked
writers left exact totals in the shared histogram and insert counter.
The focused cooperative-scheduling and AddressSanitizer runs each passed
38 tests. ThreadSanitizer passed 37 and skipped the forked child automatic cleanup test.
These checks exercise collisions while the existing registration limit is still in force.

## Removing the histogram sample counter

Removing `histogram.num` saved one atomic increment per sample. With
statistics enabled, the new version won **10 of 12 single-writer pairs**
on fox. The median paired gain was **0.37%**. Both losses were about 68%
and coincided with prolonged low CPU clocks on the candidate runs.
The evidence suggests a small gain at typical clock speeds. The full
sample is too noisy to establish a throughput improvement.

The baseline was `72dd4e7a6f620b03e6ba375ed38b6968c1fb2e53`, which adds
only documentation to the step 2 candidate above. The new revision was
`fa5b34de5e1415c173e3b8a28d7c9e2def7b6fce`. This comparison leaves the
remaining cost relative to main unmeasured.

### All pairs

Throughput columns are medians in thousands of inserts per second. Changes
and intervals use the paired log ratios as above. The control uses the
old binary in both slots.

| Workload | Pairs | With `num` | Without `num` | Change | 95% interval | Median p99 µs, before → after |
|---|---:|---:|---:|---:|---:|---:|
| 1 writer, WAL off | 12 | 893.3 | 899.9 | −16.88% | [−37.51%, +10.56%] | 5.248 → 5.312 |
| 4 writers, WAL on | 6 | 1,923.9 | 1,923.5 | +23.70% | [−35.96%, +138.95%] | 9.856 → 9.856 |
| Control, 1 writer, WAL off | 6 | 890.0 | 888.4 | −0.18% | [−0.50%, +0.14%] | 5.312 → 5.312 |

### Sensitivity to low CPU clocks

The runner also computed the change after excluding a pair if **either**
run had a sample with all eight logical CPUs below 1 GHz. The monitor
sampled once per second from the start of the run through reopen
verification. This conservative check can flag idle time during verification.
The two unusually slow single-writer candidates each had 12 such samples.
One four-writer baseline had 15. The other three flagged runs each had one.
AC stayed on, peak sampled package temperature was 77 °C and the package
throttle counter did not increase. The cause of the low clocks is unknown.

| Workload | Pairs retained | Change | 95% interval |
|---|---:|---:|---:|
| 1 writer, WAL off | 9 | +0.82% | [+0.34%, +1.30%] |
| 4 writers, WAL on | 5 | −4.05% | [−14.10%, +7.18%] |
| Control, 1 writer, WAL off | 4 | −0.09% | [−0.63%, +0.46%] |

All nine retained single-writer pairs favored the change. The gains
averaged 0.92% with the old binary first and 0.61% with the new one first.
The 20 ms completion polling interval is about 0.36% of a typical
single-writer run. The four-writer result remains inconclusive.

### Checks and reproducibility

The same fox hardware, GCC release configuration, default stripe counts,
insert settings and verification procedure described above applied here.
Each pair used fresh images with five million total inserts for one writer
or eight million for four. Each workload ran equally often in both orders.
All 48 timed runs passed the worker-count, close and sampled reopen checks.
Four separate 90,000-record runs passed full scans. The other fox project
acknowledged the measurement window and both locks were held.

Fox project `hist-1231-s2` retains the build manifests, frozen scripts and
raw results. The build, validation and measurement windows were
`fox-hist-1231-s2-4ecc0817b034`, `fox-hist-1231-s2-11c834ef501a` and
`fox-hist-1231-s2-225e340aae65`.

On snafu, all 20 focused test invocations passed across GCC release,
single-stripe Clang debug with fault injection, and single-stripe
ThreadSanitizer builds. They covered bucket boundaries, merges, empty
and single-bucket reports, reset and worker exit in private and shared
memory. The release and debug builds also checked totals after two
forked writers exited.
