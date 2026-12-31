# Striped reader-counter performance comparison

This harness reuses `benchmarks/kvbench.c` and `benchmarks/insert_benchmark.c`.
The build script freezes identical copies for both libraries. Its sole insertion
harness change prints exact per-worker completion counts after measurement;
these support independent reopen checks. No timed workload code is changed.

Build the baseline and candidate release libraries with the same compiler and
flags, then run from the candidate repository:

```sh
python3 benchmarks/striped_counters/build.py \
  --baseline /path/to/baseline --candidate /path/to/candidate --out /path/to/results
```

Keep both builds, fixture creation, measurements and validation on one reserved machine. **Measurements must
run inside the coordinator's exclusive ownership of both benchmark.lock and
machine.lock, after every active project/child has acknowledged its current
request.** The runner does not arrange coordination itself; `--locks-held` is an
explicit assertion by that coordinator, not evidence that locks were obtained.
Archive the matching request and acknowledgements with the results. On fox
use the reservation helper and pass its `SPLINTERDB_WINDOW` as the reservation.
Use separate output directories per machine and build. The report checks the
recorded machine and workload settings before pairing runs.

```sh
python3 benchmarks/striped_counters/run.py --out /path/to/results \
  --reservation CURRENT_REQUEST_ID --locks-held --pairs 3
python3 benchmarks/striped_counters/report.py --out /path/to/results
```

Defaults: 1M point-query keys in a 512MiB cache; 1/8/16 foreground threads;
10-second point phases after a validating full scan and 3-second warmup;
20-second fresh-database insertion phases with and without WAL, 100ms samples,
1 memtable/4 normal workers, 24MiB memtables, 16GiB sparse images. Point queries
use direct I/O and report measured read bytes. Inserts use buffered I/O, so OS
page cache is additional memory. The process affinity defaults to all allowed
CPUs and is recorded. This is a short screening campaign, not steady-state
storage or sustainable-throughput characterization.

`--cases point-t1,insert-log1-t8` narrows a segment. `--rep-start 3 --pairs 2`
adds repetitions 3 and 4 after an initial three-pair screen. Order alternates
within pairs and across cases. Completed runs are reusable only for the same
frozen build; unfinished images are deliberately retained for diagnosis.

Use `--control` to run the baseline executable in both slots. The runner
reports these cases separately with a `control-` prefix. Use `--insert-records N`
in place of `--insert-seconds` to compare completion of a fixed number of
inserts. Those cases have an `-nN` suffix. Time-limited runs must reach the
timer, fixed-count runs must finish all records, and resident point runs must
show no storage reads or swap activity in the timed phase. Each run records
the machine, reservation, workload, sampled power and thermal state, and
validation results. The controller verifies the binary hashes before starting.

Insertion reopen verification samples 1027 lookups per worker, including the
first/last expected key and first absent boundary, and validates values. Add
`--full-verify` to scan every record, validate key ordering, decode original IDs,
and compare exact per-worker counts. Verification is outside measurement.
Images are removed only after successful verification unless `--keep-images`.
The shared point fixture is retained for later repetitions.

The report includes paired throughput intervals, p99/p99.9/max latency details
in JSON, and time/longest spans where all inserters simultaneously fall below
half or one tenth of their individual median positive post-warmup rates. Threads without positive samples
count as stalled when their rate is zero. Separate all-zero duration and longest
span metrics measure simultaneous no progress independently of those references. It preserves raw per-thread
samples, I/O counts, source/library/binary hashes, compiler flags, hardware and
commands. Three pairs give limited uncertainty information; extend material
cases and preserve all attempts.

Report analysis version 2 derives corrected stalls directly from the retained raw
CSVs. Original result.json and frozen benchmark/build files remain unchanged.
analysis.json records the updated analysis-source hashes; summary.json retains
per-run original and corrected stalls and aggregate latency-tail results. The
table point estimate is the paired geometric-mean change, matching its log-ratio
confidence interval; paired medians remain available separately in JSON.
