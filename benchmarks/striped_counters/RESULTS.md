# Cost of striped reader counters on fox

The [follow-up comparison](ATTRIBUTION.md) separates the batch-lock
and cache changes and tests forced stripe sharing on the same laptop.

Measured on 2026-12-29 against `origin/main` at `5f9a44a1a`. The tested library
is `89abc3161` and the comparison harness is `3db5732cc`. The rebase keeps the
upstream wait protocol, including the yielding backoff. This is the combined
cost of 32 batch reader stripes, wider checked counters for readers and pins,
and carrying the cache stripe through asynchronous operations. Cache reads
continue to use four stripes. These tests do not isolate individual changes.

The clearest costs were **4.66% lower throughput for 16-thread resident
lookups** and **3.82% lower throughput for single-thread inserts without
WAL** in separate confirmation runs. Both slowed in every pair in both
windows. Four-thread lookups showed a smaller 1.52% loss in the broad
comparison. The long logged workload is still unresolved because the
machine's clock varied sharply even between runs of the same executable.
I would budget for a small CPU cost and investigate the cache reader
path before tuning the stripe counts. These data do not establish
performance at more than 64 registered participants.

## Memory and remaining limits

| Release build on fox | Main | Branch | Difference |
|---|---:|---:|---:|
| Reader and pin metadata per page | 9 B | 40 B | +31 B |
| Batch lock containing 32 locks | 4,160 B | 8,256 B | +4 KiB |
| Page handle | 16 B | 16 B | 0 |
| Inline async state buffer | 320 B | 320 B | 0 |

For 4 KiB pages the extra metadata is 7.75 MiB per GiB of cache, or
3.875 MiB for this benchmark's 512 MiB cache. This is the cost of those
arrays alone. The on-disk format is unchanged. A stripe can have many
readers. The library still limits registration to 64 identities, and
statistics, scratch space, tasks, WAL participants and process AIO contexts
still depend on `MAX_THREADS`. The 128-identity lock test exercises synthetic
IDs outside the normal allocator.

## Setup

Both libraries, all fixtures, all runs and all verification used fox, a
four-core i7-6820HQ with eight logical CPUs (0–7) and 30 GiB of usable RAM.
Foreground threads share those CPUs with one memtable and four normal
background workers. Sixteen foreground threads oversubscribe this machine.
The governor was powersave with AC connected. The two GCC 14.2 release
libraries used the same flags. Benchmark binaries used the same sources and
flags including `-O3 -ffast-math -flto -march=native`. Library builds did
not specify `-march=native`. No other laptop's data enters any comparison.

* Lookups use uniform random hits on a shared 1M-record fixture within each
  window, 24-byte keys and 100-byte values, direct I/O, no WAL and
  `use_stats=0`. A validating scan and a three-second warmup precede each
  seven-second timed phase.
* Inserts start with fresh 16 GiB sparse images, 16-byte keys and values,
  24 MiB memtables, buffered I/O, `use_stats=1`, no readers, automatic
  checkpoints disabled, and default automatic log groups when logging is
  enabled. Filesystem cache is additional to the 512 MiB Splinter cache.
  Measured time includes startup of the load and worker joins. Creation,
  final drain, close and independent reopen verification are outside it.
  Each worker's completed prefix has 1,027 sampled key and boundary checks.
  Large databases were not scanned in full.
* Each pair alternates run order across repetitions. Control pairs run
  the exact main executable in both slots. Throughputs and p99 latencies
  in columns are medians of runs. Changes use the geometric mean of paired
  branch/main ratios, with per-case 95% Student t intervals on log ratios.
  Negative throughput changes mean slower runs on the branch. These
  intervals omit multiple-comparison adjustment and cannot account for
  systematic machine effects. All observations are included.

## Broad comparison

Four pairs per row with 12-second insert loads and seven-second lookups.
The three control rows use the main executable on both sides.

| Workload | Threads | Main ops/s | Branch ops/s | Change | 95% interval | p99 µs, main → branch |
|---|---:|---:|---:|---:|---:|---:|
| Lookup | 1 | 667,262 | 640,099 | +24.15% | −43.29 to +171.77% | 1.90 → 2.07 |
| Lookup | 4 | 2,518,384 | 2,483,164 | −1.52% | −2.18 to −0.85% | 2.00 → 2.08 |
| Lookup | 8 | 3,640,660 | 3,510,504 | −3.67% | −8.72 to +1.66% | 2.69 → 2.78 |
| Lookup | 16 | 3,607,223 | 3,416,149 | −5.72% | −6.72 to −4.71% | 2.72 → 2.85 |
| Inserts without WAL | 1 | 933,358 | 886,031 | −5.11% | −7.94 to −2.19% | 3.04 → 3.23 |
| Inserts without WAL | 8 | 2,696,343 | 1,832,756 | −16.40% | −62.90 to +88.41% | 5.95 → 27.01 |
| Inserts without WAL | 16 | 1,097,961 | 1,056,010 | −11.86% | −38.65 to +26.64% | 4.61 → 4.80 |
| Inserts with WAL | 1 | 713,035 | 701,462 | −3.15% | −10.96 to +5.34% | 7.81 → 7.74 |
| Inserts with WAL | 8 | 2,264,340 | 1,741,715 | −6.94% | −48.27 to +67.40% | 12.93 → 20.80 |
| Inserts with WAL | 16 | 899,746 | 894,304 | −9.62% | −74.55 to +220.98% | 16.96 → 13.95 |
| Control, lookup | 8 | 3,595,446 | 3,613,074 | +15.57% | −26.57 to +81.89% | 2.72 → 2.66 |
| Control, inserts with WAL | 8 | 2,201,033 | 2,205,438 | +0.55% | −0.33 to +1.43% | 13.57 → 13.44 |
| Control, inserts with WAL | 16 | 935,254 | 923,858 | +9.31% | −20.63 to +50.53% | 13.57 → 13.57 |

The single-thread lookup estimate is dominated by a main run at 227k ops/s
versus 590k for its partner. One identical-main lookup pair also swung
+77.22%. The package throttle counter increased during the window. Clock
samples at workload boundaries cannot establish what happened inside those
runs. The 16-thread logged pairs ranged from −67.67% to +125.82%. None
of the 8- or 16-thread inserts showed an all-worker zero-progress sample
during the post-warmup portion with all workers active. The slowest logged
16-thread run still used 7.91 CPU cores on average. Some timed inserts
spent as long as 6.09 seconds joining after the last sample. Equal-count
repeats below address the timer issue and cover more of the database growth.

## Confirmation on a fresh fixture

I chose the two largest consistent slowdowns from the broad comparison for
six new pairs each, with six corresponding main/main pairs apiece. Lookup
parameters stayed the same. The insert runs each completed 10M records
without logging. Alternating lookup and single-inserter pairs reduced
sustained CPU load. A separate sampler recorded clocks, power and package
temperature once per second.

| Workload | Main ops/s | Branch ops/s | Change | 95% interval | p99 µs, main → branch |
|---|---:|---:|---:|---:|---:|
| Lookup, 16 threads | 3,621,460 | 3,450,321 | −4.66% | −5.83 to −3.48% | 2.66 → 2.85 |
| Lookup control | 3,618,206 | 3,621,976 | +0.07% | −0.16 to +0.31% | 2.66 → 2.66 |
| Inserts, 1 thread | 915,850 | 879,578 | −3.82% | −4.89 to −2.73% | 3.14 → 3.33 |
| Insert control | 920,112 | 907,549 | −1.07% | −2.32 to +0.21% | 3.10 → 3.10 |

All six lookup pairs and all six insert pairs were slower on the branch.
Lookups per CPU second fell 4.70% (95% interval −5.84 to −3.54%).
The package throttle counter stayed flat during every lookup. Sampled
average clocks during the approximate timed phases ranged from 2.8 to
2.9 GHz on the branch and were 2.9 GHz on main. The observed cost includes
any clock differences.

For inserts the median time to 10M keys rose from 10.92 to 11.37 seconds.
CPU time per record rose 3.05% (95% interval +2.37 to +3.74%) while
process write bytes per record changed +0.30% (−0.78 to +1.40%).
These use the sum of the 100 ms rates times actual interval duration
through the last sample. Median time with throughput below half of the
positive-sample median after five seconds was 0.401 s on both builds.
The package peaked at 97°C and throttle counts rose during insert runs.
The identical-main insert control also drifted down 1.07%. These findings
support a small CPU cost on this hardware. They do not identify the
responsible function or separate the cost of atomics from memory layout
and frequency effects.

## Long logged inserts

Sixteen workers inserted 64M keys per image, crossing 55M on every run.
Four branch/main pairs and two main/main pairs used the same frozen
binaries with a 12–30 second cooldown before each run. Median throughput
was 644,784 ops/s on main and 559,848 on the branch. The paired change
was **−16.82% (95% interval −46.55 to +29.42%)**. All four branch runs
were slower, but the size of the change is unresolved. Median p99 was
40.45 vs 42.50 µs and p99.9 was 7.93 vs 8.13 ms.

| Pair | First build | Main seconds | Branch seconds | Throughput change | Mean sampled GHz, main → branch |
|---|---|---:|---:|---:|---:|
| 1 | Main | 105.42 | 107.44 | −1.88% | 2.09 → 2.09 |
| 2 | Branch | 93.78 | 104.85 | −10.56% | 2.46 → 2.17 |
| 3 | Main | 73.79 | 133.83 | −44.86% | 3.18 → 1.62 |
| 4 | Branch | 120.82 | 122.13 | −1.08% | 1.79 → 1.86 |
| Control 1 | Main slot | 107.42 | 73.48 | +46.18% | 2.13 → 3.19 |
| Control 2 | Branch slot | 72.87 | 78.62 | −7.31% | 3.17 → 3.02 |

The controls also use main in the branch slot. Seconds are the first
100 ms samples reaching the target. Worker joins took less than 1 ms.
Clocks are one-second snapshots of Linux `scaling_cur_freq`, averaged
over eight CPUs, trimming three seconds from both ends of the approximate
load. These snapshots cannot measure cycles per operation. Fox stayed
on AC, peaked at 99°C and recorded 9,820 additional package throttle
events. In pair 3, 68 of 125 branch samples averaged at most 1 GHz,
compared with zero of 68 on main. The first control showed a similar
imbalance in the opposite direction. There is no clock adjustment or
run exclusion in the estimates.

The longest all-worker zero-progress span of each run occurred at
52.27–54.22M keys, including the controls. Across comparison pairs the
median longest spans were 0.603 s on main and 0.601 s on the branch.
The longest individual spans were 0.901 and 0.801 s respectively. In
pair 3 the branch was already 44.1 seconds behind at 50M, accounting
for most of the 60.0 second final gap. The observed pauses near 55M
cannot explain that gap. This campaign did not trace blocking call stacks.

## Reproduction and validation

See the [harness instructions](README.md) and the
[implementation notes](../../docs/striped-reader-counters.md). The comparison
uses the following commits and frozen build manifest.

| Identity | Value |
|---|---|
| Main | `5f9a44a1abaab2df6f7916a12059bee6cbfcc7a3` |
| Candidate | `89abc316175cb8ee9e0692eccdfb254aab7a1574` |
| Controller | `3db5732cc1b8aaed2c3929fd8fbc147b7d800901` |
| Build manifest SHA-256 | `f0e9199189e370d1becae6be26d9c2a9cdaa7a4a11cfae56f60ffeba874765ec` |

Each window had its own fox reservation, both exclusive locks, no other
registered fox projects and a successful matching release. The fox results
directory is `/home/agent/projects/splinterdb/results/striped-1229-r1/`.
The following directories contain the command plans, build metadata,
per-run logs, CSVs, analysis and verification. Raw data stays out of Git.

| Purpose | Window |
|---|---|
| Validation only, excluded from estimates | `fox-striped-1229-r1-ec7da7deb1e2` |
| Broad comparison | `fox-striped-1229-r1-c9aa80cb7749` |
| Confirmation | `fox-striped-1229-r1-7d3bc3290a0e` |
| Long logged inserts | `fox-striped-1229-r1-c45d2d03a017` |

The candidate release unit suite passed 320 tests with six skips in
each of the normal and shared-memory runs. Focused debug suites passed
all eight batch-lock and 29 writeback tests, including shared-memory
coverage. The GCC cooperative simulation also passed both focused suites.
The Clang 19 cooperative build rejected a GCC-specific warning flag.
Release cache functional tests passed for normal, shared-memory and async
runs. All four stall-analysis tests passed. A separate validation pair
fully scanned 40,000 inserted records on each build.

All 164 timed runs passed validation. All 64 lookup runs scanned the full
fixture without errors and recorded zero timed storage reads or swap.
All 100 insert images reopened successfully with 829,816 sampled checks.
All 36 fixed-count runs reached their exact targets. Every pair is
complete, and all run records match the same build manifest and fox boot.
