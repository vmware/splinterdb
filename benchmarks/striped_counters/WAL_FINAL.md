# WAL performance against main on snafu

On January 1, 2027 we compared `origin/main` at `1ad7897fb` with
`robj/wal-ring` at `73a77fdc6`. The branch includes the striped ring,
on-demand staging, packing, coalescing, submission pacing and automatic
retry after failure. Both versions still limit thread registration.

**The branch increased throughput and reduced observed completion p99
in all 24 pipeline pairs.** The other six workloads had median paired
throughput changes between −1.8% and +1.4%. Their intervals all include
zero. CPU time rose 3% with one writer and a barrier every 4,096 inserts.

## Throughput and insert latency

Arrows show the median for main → branch. Changes are the median of the
eight within-pair percentage changes, with 95% paired bootstrap intervals.
The direction can differ from the difference between the two column
medians. Throughput includes all waits. Insert latency times the individual
`splinterdb_insert` call, including any foreground assistance it performs.

| Workload | Inserts/s | Paired change | Insert p99 (µs) | Paired change |
|---|---:|---:|---:|---:|
| Automatic, 1 writer | 401,639 → 395,497 | −1.49% [−2.14, +1.16] | 33.09 → 33.13 | +0.27% [−7.79, +6.98] |
| Automatic, 16 writers | 1,446,863 → 1,436,754 | +1.32% [−2.58, +6.48] | 376.36 → 363.30 | −2.28% [−5.80, +3.51] |
| Checkpoints, 4 writers | 937,367 → 946,497 | +0.37% [−1.95, +1.82] | 83.93 → 82.13 | −3.32% [−4.99, +1.74] |
| Every 32 inserts, 1 writer | 47,049 → 47,917 | −1.00% [−2.98, +4.40] | 54.60 → 53.76 | −0.66% [−22.79, +2.39] |
| Every 4,096 inserts, 1 writer | 423,774 → 415,884 | −1.79% [−5.13, +1.42] | 31.91 → 32.91 | +1.80% [−5.79, +7.91] |
| Every 4,096 inserts, 4 writers | 767,991 → 741,347 | +0.76% [−6.53, +6.46] | 81.83 → 79.53 | −2.34% [−2.99, +6.08] |
| Pipeline 64 | 255,449 → 355,689 | +39.67% [+37.84, +42.11] | 64.50 → 62.86 | −1.87% [−4.25, +0.57] |
| Pipeline 128 | 257,306 → 365,767 | +42.31% [+34.19, +48.45] | 64.92 → 62.66 | −0.99% [−6.22, +1.18] |
| Pipeline 256 | 255,567 → 368,724 | +46.03% [+44.65, +51.11] | 64.75 → 64.36 | −0.18% [−8.25, +3.43] |

With a barrier every 4,096 inserts and one writer, process CPU time
rose 3.02% [+1.82, +6.43], from 0.981 to 1.013 seconds per run. The paired
median rose in both run orders. Throughput changed by −5.11% with main
first and +1.29% with the branch first. The data allow a throughput
regression of several percent. These runs measure the entire branch
and cannot attribute the CPU cost to a particular change.

All nine insert p99 intervals include zero. In the checkpoint case the
median of each run's longest insert rose from 97 to 107 ms, a paired
change of +10.0% [−10.4, +28.1]. With four writers and 4,096 inserts per
barrier it rose from 33.7 to 34.5 ms, +1.4% [+0.3, +4.9]. These maxima
are sensitive to individual stalls.

## Explicit barriers

Submission times the asynchronous API call. Observed completion measures
from notification setup until the first successful observation. The writer
polled notifications in order after each pipeline submission and waited
in order at the end of the burst. This gives an upper bound on completion
time. We counted calls to `fdatasync` in the timed region with a link-time
wrapper.

| Workload | Syncs/run | Submission p99 (µs) | Observed p99 (ms) | Observed p99 change |
|---|---:|---:|---:|---:|
| Every 32 inserts, 1 writer | 1,100 → 1,100 | 1.70 → 0.73 | 2.38 → 2.17 | −4.31% [−11.76, +8.83] |
| Every 4,096 inserts, 1 writer | 128 → 128 | 6.43 → 4.62 | 1.74 → 1.48 | −11.61% [−37.59, +63.91] |
| Every 4,096 inserts, 4 writers | 128 → 128 | 17.28 → 8.38 | 2.25 → 1.43 | −16.16% [−43.55, +14.36] |
| Pipeline 64 | 1,512 → 523 | 148.71 → 2.97 | 12.59 → 2.76 | −80.03% [−86.93, −71.38] |
| Pipeline 128 | 1,524 → 516.5 | 147.89 → 3.05 | 23.81 → 2.74 | −88.60% [−93.20, −78.08] |
| Pipeline 256 | 1,530 → 475 | 168.80 → 3.54 | 44.68 → 4.01 | −91.88% [−96.73, −89.27] |

Every pipeline issued 1,536 requests and wrote 18 MiB. Fewer syncs for
the same writes are consistent with [coalescing](WAL_COALESCING.md).
The branch used 26–31% less process CPU time in these pipelines.
Maximum burst depth was 256, well below the [895-group threshold](../../docs/thread-state.md#backpressure).
The [overload comparison](WAL_SUBMISSION.md) separately measures the
cost of pacing when submissions outrun a stalled device.

## Workloads and validation

Both GCC 14.2 release builds used the same driver on snafu's i7-12800H
on AC power. Each run used a fresh 8 GiB database, 256 MiB cache, direct
I/O, logging enabled and statistics disabled. Writers inserted sequential
24-byte keys with 100-byte values, dividing keys by index modulo writer
count. The timer covered inserts, submissions, polling and waits. It
excluded creation, reopening and verification.

- **Automatic barriers.** We inserted 524,288 records with the default
  1,024-page group threshold, 256 MiB checkpoint threshold, zero
  background workers and queue scale zero. The only explicit barrier
  was a final submit and wait. Main issued 19 syncs per run and the
  branch issued 19 or 20. Neither published a checkpoint.
- **Sustained inserts.** Four writers inserted 2,097,152 records with
  automatic barriers and one final explicit submit and wait. We set
  the checkpoint threshold to 32 MiB, retained the default 48 MiB
  grace, and used one memtable worker, one normal worker and 100%
  queue scale. We sampled checkpoint counters under the state lock
  immediately before and after timing. Every run published and completed
  five or six checkpoints, 81 in all across the 16 measured runs.
  This was the only workload with timed reads. Median reads were
  210 → 216 MiB and writes were 947 → 956 MiB.
- **Explicit barriers.** Automatic barriers and log-size checkpoints
  were disabled. We waited after each of 1,100 batches of 32 inserts
  without workers or 128 batches of 4,096 inserts with one worker of
  each type. Both used 100% queue scale. Pipelines used one writer,
  one worker of each type and `queue_scale_percent = UINT64_MAX`.
  The writer submitted every 64 inserts and drained all notifications
  after each burst of 64, 128 or 256 requests.
- **Recovery.** After the last wait, the writer process exited without
  closing. The parent reopened the database and checked every key and
  value in order, the end of the scan and iterator status. All 144
  measured runs passed, covering 72,390,656 inserts and 95,472 explicit
  barriers. All 18 warmups passed. The driver checked each notification
  for successful completion.

## Uncertainty and machine conditions

We excluded one warmup per version and workload, shuffled workloads
each round and alternated order within pairs, four pairs each way. We
used nearest-rank percentiles within each run and 10,000 bootstrap
resamples of paired changes without adjustment for multiple comparisons.

- The 16-writer runs used CPUs 0–19. All others used CPUs 12–19.
  Samples ranged from 93 to 100 °C and the package throttle counter
  advanced. Excluding pairs where a core throttle counter advanced
  on any allowed CPU during either run left 8, 8 and 7 pipeline pairs.
  Median gains were +39.7%, +42.3% and +46.0%. No pairs survived
  that filter for 16 writers or checkpoints.
- Frequent-barrier runs took about 3.4 seconds on both builds in
  round six. During round seven, main took 2.20 seconds and the branch
  took 0.69 seconds, giving an outlying +222% pair. We retained all
  samples. As a sensitivity check, omitting rounds six and seven
  across all workloads left the frequent-barrier median at −1.4%,
  other non-pipeline medians between −2.1% and +1.4%, and pipeline
  gains of +38.4%, +41.4% and +45.9%. The changing barrier latencies
  and heat limit precision, especially for small effects.
- Snafu reservation `wal-final-0101-12ee124ca962` held both locks with a fresh
  peer acknowledgement. The runner checked AC power, suspension,
  available space and the reservation around each run. It verified
  commit, library, binary and driver identities before and after the
  campaign. Driver SHA-256 was
  `5e7e40b324950206b9b224e5c84fe585e70fcc44b0904055a7ebec471f78a2d9`.
  The driver, manifests and individual samples remain outside Git.
