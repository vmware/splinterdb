# 32-bit atomic reader and pin counters on fox

On 2026-12-30, the 32-bit version recovered the lookup loss measured
with the earlier 64-bit compare-and-swap (CAS) version. Its 16-thread
lookup throughput was within 0.3% of main, with an interval spanning
zero. Single-thread unlogged inserts retained a small cost. Throughput
improved over the 64-bit version in all eight blocks on each workload.

| Throughput comparison | 16-thread resident lookup | Single-thread unlogged insert |
|---|---:|---:|
| 32-bit add vs main | +0.22% [−0.08, +0.51] | −1.12% [−2.07, −0.16] |
| 64-bit CAS vs main | −4.95% [−5.73, −4.17] | −4.23% [−5.55, −2.89] |
| 32-bit add vs 64-bit CAS | +5.44% [+4.49, +6.40] | +3.25% [+2.11, +4.39] |
| Main vs identical main | +0.09% [−0.46, +0.64] | −0.23% [−1.01, +0.56] |

Brackets give 95% intervals in percent. The 32-bit build used 0.78%
more CPU time per insert than main [+0.16, +1.41], consistent with
a small cost despite the coarse completion timer. CPU time per lookup
changed −0.23% [−0.53, +0.08]. A small effect is still possible.

| Run medians | Lookups/s | Lookup p99 µs | Inserts/s | Insert p99 µs |
|---|---:|---:|---:|---:|
| Main | 3,603,314 | 2.720 | 907,498 | 3.104 |
| 64-bit CAS | 3,417,701 | 2.848 | 864,311 | 3.296 |
| 32-bit add | 3,613,675 | 2.720 | 895,318 | 3.168 |
| Main control | 3,605,853 | 2.720 | 903,422 | 3.104 |

## Implementation and memory

The candidate keeps 32 batch reader stripes and four clockcache reader
stripes. Batch readers, cache readers and pins now use a sequentially
consistent 32-bit atomic increment followed by a release-build assertion
that the high bit is clear. In the GCC 14.2 lookup binary, all inspected
increment sites compiled to a locked 32-bit add. The update changes both
width and increment algorithm together, so this comparison measures their
combined effect.

Each stripe can hold 2,147,483,647 outstanding reader references, and each
page the same number of pins. The first excess increment sets the high
bit and aborts with a nonzero count. This leaves room for concurrent
increments while the assertion fires. Cache reference diagnostics sum
the stripes in 64 bits. See the [implementation notes](../../docs/striped-reader-counters.md)
for overflow assumptions and remaining participant limits.

| Release layout measured on fox | Main | 64-bit CAS | 32-bit add |
|---|---:|---:|---:|
| Batch lock containing 32 locks | 4,160 B | 8,256 B | 4,160 B |
| Reader and pin metadata per page | 9 B | 40 B | 20 B |
| Page handle | 16 B | 16 B | 16 B |

With 4 KiB pages the metadata uses 2.75 MiB more per GiB of cache than
main and 5 MiB less than the 64-bit version.

## Scope and method

All builds, fixtures, runs and validation used fox, a four-core
i7-6820HQ with eight logical CPUs (0–7), on AC with the powersave governor.
The [earlier study](ATTRIBUTION.md) identified the two workloads. This
comparison contains only fresh measurements. All binaries used identical
benchmark sources and release settings. The libraries used GCC 14.2 with
`-O3 -ffast-math -flto`. The benchmark link also used `-march=native`.

* Uniform random hits used 16 foreground threads, a shared 1M-key
  fixture, 24-byte keys, 100-byte values, direct I/O, WAL off and
  `use_stats=0`. Each run performed a full validating scan and three
  seconds of warmup before seven seconds of timing. This oversubscribes
  the eight hardware threads.
* One foreground inserter wrote exactly 10M records per fresh database,
  with 16-byte keys and 16-byte values, WAL off, `use_stats=1`, buffered
  I/O and 24 MiB memtables. The measured interval includes worker joins
  and excludes database creation, final drain, close and reopen. The
  100 ms completion poll is about 0.9% of load time. CPU time per record
  integrates sampled process CPU usage including background tasks.
* Both workloads used 512 MiB of Splinter cache, 16 GiB sparse images,
  one memtable worker and four normal background workers. Each of eight
  blocks alternated reads and inserts for main, the previous branch,
  the candidate and a second run of main's exact executable. Each version
  occupied each position twice within each workload. The controller waited
  four seconds before each run and up to 17 additional seconds for package
  temperature to reach 54°C or lower.
* Statistics use eight within-block ratios per comparison, with separate
  95% Student t intervals on the mean log ratio, transformed back to
  percentages. There is no multiple-comparison adjustment, clock correction
  or run exclusion. The two workloads do not cover logged writes or
  performance above the current registration limit.

## Validation and evidence

All 64 runs passed. The 32 lookup runs recorded zero timed storage reads
and swap activity, with no errors or violations. All 32 insert databases
reopened successfully and passed 1,027 sampled key and boundary checks
per database. Eight separate validation runs, excluded from the tables,
used 100k lookup keys and full scans of the 40k insert images.

The timed window recorded 1,331 one-second samples, AC throughout, an
80°C peak and no package throttle count increase. Median observed lookup
clocks were 2.888 GHz for both main and the candidate and 2.833 GHz for
the 64-bit comparison. These approximate Linux frequency samples do not
rule out a contribution from clock variation.

On the 32-bit candidate, release unit tests passed 320 with six skips
in each of normal and shared-memory modes. The debug and cooperative
builds passed all eight batch and 29 writeback tests. Release cache tests
passed in normal, shared-memory and async modes.

| Version | Git commit |
|---|---|
| Main | `5f9a44a1abaab2df6f7916a12059bee6cbfcc7a3` |
| 64-bit CAS | `89abc316175cb8ee9e0692eccdfb254aab7a1574` |
| 32-bit add | `6d9d5178f98d1c3c2f7fa812062e49a6e8c6ce05` |
| [Harness](README.md) | `3db5732cc1b8aaed2c3929fd8fbc147b7d800901` |

The validation and timing windows used fresh requests and both exclusive
locks. Fox had no other registered users. Both releases matched and
succeeded. Evidence is under `/home/agent/projects/splinterdb/results/stripe32-1229-r1/`.
The measurement directory contains the build manifest, order, runner,
analysis script, machine samples, per-run data and `split-summary.json`.

| Purpose | Fox directory |
|---|---|
| Layout and disassembly | `fox-stripe32-1229-r1-eae0760e2607` |
| Validation | `fox-stripe32-1229-r1-2134b62a878f` |
| Measurement | `fox-stripe32-1229-r1-50fae64e719f` |

Build manifest SHA-256 is
`bf5c6e1afb7d56ba8e71dfd478128ad7f224791ba55bab5b9950bfdc15cf77ca`.
