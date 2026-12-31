# Which counter changes cost throughput?

This study covers the 64-bit branch. The [32-bit follow-up](ATOMIC32.md)
compares the revised atomic increments against both main and that branch.

On fox, **the cache changes explain most of the measured loss** on the two
workloads that consistently slowed down in the [original study](RESULTS.md).
The default 32-stripe batch lock was within 0.3% of main in both throughput
estimates. Its intervals still allow small effects. When we deliberately
made 16 lookup threads share four batch stripes, throughput fell 3.39%
relative to the otherwise identical 32-stripe build.

Keep the 32-stripe batch design for now. Focus optimization on cache
references, preserving overflow checks and the acquisition stripe needed
for handoff. These runs leave the optimal stripe count on larger systems open.

## Throughput compared with main

Each entry is the paired change and its 95% interval. Negative values
mean lower throughput. The single-thread workload has one foreground
inserter plus background workers.

| Build vs main | Resident lookup, 16 threads | Inserts without WAL, 1 thread |
|---|---:|---:|
| Identical main control | +0.11% [−0.49, +0.71] | +0.39% [−0.43, +1.21] |
| Batch only | −0.27% [−0.86, +0.32] | +0.26% [−0.89, +1.42] |
| Cache only | −5.34% [−6.35, −4.32] | −3.75% [−5.16, −2.31] |
| Full branch | −5.47% [−6.31, −4.62] | −3.38% [−4.10, −2.66] |
| CAS16 | −2.88% [−3.38, −2.38] | +0.13% [−0.99, +1.25] |

The result holds when adding one change to a build that already has the
other. Both cache-only and full were slower than main in all seven blocks
on each workload. The interaction estimate divides the full/main ratio
by the product of the batch/main and cache/main ratios.

| Within-block comparison | Lookup throughput | Insert throughput |
|---|---:|---:|
| Add batch to cache (full/cache) | −0.14% [−0.89, +0.62] | +0.38% [−0.65, +1.42] |
| Add cache to batch (full/batch) | −5.21% [−5.71, −4.72] | −3.63% [−4.59, −2.66] |
| Interaction | +0.13% [−0.79, +1.06] | +0.12% [−1.85, +2.13] |
| Force batch sharing (Share4/batch) | −3.39% [−3.91, −2.87] | 0.00% [−0.48, +0.48] |
| Remaining cache changes (cache/CAS16) | −2.53% [−3.50, −1.55] | −3.87% [−4.96, −2.76] |

## Where the cache cost comes from

For **lookups**, changing only the 16-bit cache reader increment to a
checked compare-and-swap loop (CAS16) reproduced roughly half the loss.
For **inserts**, that change alone had no clear effect. Process CPU time
per insert changed +0.09% [−0.41, +0.59] for CAS16 and +3.16%
[+2.74, +3.59] for cache-only, both relative to main. My earlier
suspicion that the reader increment alone explained the insert slowdown
does not fit this evidence.

The remaining cache comparison includes wider readers and pins, pin
checks, acquisition-stripe bookkeeping and any resulting code layout or
clock effects. It cannot distinguish their individual costs. The next
useful experiment is to separate reader width and memory layout from
the pin and handle changes, keeping the pre-increment overflow check.

The compiled lookup binaries confirm a 16-bit locked add on main,
a 16-bit locked compare-and-swap on CAS16 and a 64-bit locked
compare-and-swap on cache-only and full at the inspected reader increment
sites. This does not measure retry counts. In both specialized batch
reader functions the only instruction change between batch and Share4
was the mask, from `0x1f` to `0x03`.

## Run medians

| Build | Lookup ops/s | Lookup p99 µs | CPU µs/lookup | Insert ops/s | Insert p99 µs | CPU µs/insert |
|---|---:|---:|---:|---:|---:|---:|
| Main | 3,598,308 | 2.720 | 2.220 | 907,509 | 3.168 | 1.577 |
| Control | 3,610,366 | 2.720 | 2.214 | 907,516 | 3.104 | 1.580 |
| Batch | 3,591,992 | 2.720 | 2.226 | 907,501 | 3.104 | 1.577 |
| Cache | 3,400,229 | 2.848 | 2.350 | 868,069 | 3.296 | 1.629 |
| Full | 3,410,181 | 2.848 | 2.343 | 875,672 | 3.296 | 1.626 |
| CAS16 | 3,494,861 | 2.784 | 2.286 | 907,507 | 3.104 | 1.581 |
| Share4 | 3,472,482 | 2.784 | 2.302 | 907,495 | 3.104 | 1.577 |

## What changed

The four main builds are a two-by-two comparison. Starting from main
`5f9a44a1a`, **batch** applies only `src/batch_rwlock.c` and
`src/batch_rwlock.h` from `89abc3161`. **Cache** applies only
`src/cache.h`, `src/clockcache.c` and `src/clockcache.h`. **Full**
is `89abc3161` and contains both changes. Those five files are the
entire production diff. All builds keep the four cache reader stripes
already on main.

* Batch switches from one row per thread ID to 32 shared rows. It also
  widens the counts, checks increments before wraparound and changes
  writer scans from 64 rows to 32. The lowest-free-ID allocator normally
  gives this workload IDs below 32. This experiment did not trace IDs.
* Cache changes the increments, widens 16-bit reader and 8-bit pin
  counters to 64 bits, and saves the acquisition stripe in the page
  handle and async state. Counter arrays grow from 9 to 40 bytes per
  cached page.
* **CAS16** starts from main and replaces just the reader increment in
  `clockcache_inc_ref_by_number` with a checked load and compare-and-swap
  loop at the original 16-bit width. It leaves the pin counters, stripe
  selection, memory layout and page handles unchanged.
* **Share4** starts from batch and changes just the reader mapping in
  `batch_rwlock_reader_stripe` to `platform_get_tid() % 4`. It still
  allocates and scans all 32 rows. Sixteen foreground readers now have
  to share rows. This is an intentional stress case.
* **Control** executes the exact main binaries again. Each block has
  one main observation shared across its comparisons. The control is
  a separate observation and provides a check on run variability.

## Measurement

The [original comparison](RESULTS.md) identified the two workloads to
repeat. All builds, fixtures, validation and timing for this follow-up
ran on fox, an i7-6820HQ with four cores and eight logical CPUs. All
workers shared CPUs 0–7. Both windows used the same boot, powersave
governor, AC power, GCC 14.2 release libraries, LTO and benchmark sources
from `3db5732cc`. The benchmark executables used `-march=native`.
The library build did not specify a target architecture.

* Each window loaded its own shared, one-million-key lookup fixture.
  The 16 foreground threads performed uniform random hits on 24-byte
  keys and 100-byte values, with direct I/O, WAL off and `use_stats=0`.
  A full validating scan and a three-second warmup preceded seven timed
  seconds. Sixteen threads oversubscribe this laptop.
* One foreground inserter completed 10 million 16-byte keys with 16-byte
  values per fresh database. Inserts used buffered I/O, `use_stats=1`,
  24 MiB memtables, WAL off and automatic checkpoints disabled. The
  measurement includes worker join and excludes close and verification.
  Completion is polled every 100 ms, about 0.9% of the load time. CPU
  time per insert integrates the process CPU samples through completion,
  including background workers.
* Both workloads used a 512 MiB cache, 16 GiB sparse images, one
  memtable worker and four normal background workers. Each block
  alternated lookup and insert runs. The runner waited four seconds
  before each run, then up to 17 more seconds for the package to cool
  to 54°C. The seven blocks place each build once in every position
  within each workload. They span two independently reserved windows
  of four and three complete blocks. Comparisons always use the same
  block and fixture. No observation was discarded or clock-adjusted.
* Each reported effect is the geometric mean of seven within-block
  throughput ratios minus one. The 95% intervals use Student's t on
  log ratios with six degrees of freedom, without a multiple-comparison
  correction. Row medians are descriptive. These are workload-specific
  costs and do not estimate sustainable logged write throughput or
  performance beyond the current registration limit.

## Validation and machine health

All 98 timed runs passed. Each of the 49 lookup runs completed a full
one-million-key warm scan with no errors or violations, and recorded zero
storage reads and zero swap activity during measurement. All 49 fresh
insert databases reached 10M keys and passed independent reopen checks
of 1,027 sampled values and boundaries each. The separate validation
window used 100k lookup keys and fully scanned each 40k insert image.
Its 14 runs are excluded from the timing tables.

During timing, 1,939 samples showed AC connected, a maximum package
temperature of 83°C and zero increase in the package throttle counter.
Median sampled lookup clocks were 2.886 GHz for main, 2.890 for batch,
2.892 for CAS16, 2.814 for cache and 2.828 for full. These are approximate
Linux frequency snapshots averaged over the eight CPUs, taken once per
second. This frequency difference could explain part of the measured
cache cost. The estimates include clock changes during execution.

## Reproduction

The [benchmark harness](README.md) built three pairs of clean release
trees using the same C sources. The measurement-only revisions derive
from main with the file selections and two diagnostic edits described
above. They do not modify the production branch.

| Build | Git revision |
|---|---|
| Main | `5f9a44a1abaab2df6f7916a12059bee6cbfcc7a3` |
| Batch | `6dfd57716b92192e162a2514c524a1caa186da8b` |
| Cache | `3495579c6c00d56e14a9361e3a5f504b5d938c19` |
| Full | `89abc316175cb8ee9e0692eccdfb254aab7a1574` |
| CAS16 | `a2c48eb485a520e3a0ccda36357476c794e367bc` |
| Share4 | `2be947bdeadc5b76ed69b4fe38e2ce5348ff4d7b` |

All artifacts are under `/home/agent/projects/splinterdb/results/stripe-split-1229/`
on fox. Each timing directory contains the frozen binaries and sources,
`build.json`, `plan.py`, `order.json`, `machine.csv`, `analyze.py`,
`split-summary.json` and per-run results. The manifest SHA-256 is
`2acd63beb496e886d4ed67ca0d7378381650c28fa3490632faec54f4396a2983`.
For every measurement the helper held both exclusive locks under a
fresh request with no other registered fox projects. All releases
matched and succeeded.

| Purpose on 2026-12-29 | Fox directory |
|---|---|
| Validation | `fox-stripe-split-1229-833d3887e6b8` |
| Blocks 1–4 | `fox-stripe-split-1229-0ac4266d6c1e` |
| Blocks 5–7 | `fox-stripe-split-1229-b5d217a2e752` |
