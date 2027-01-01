# Speed of a cache for several databases

[docs/cache-disks.md](../../docs/cache-disks.md) describes how the
databases in an environment share its cache. These measurements answer two
questions: what does this cost a database which is alone in its environment, and
what do databases gain which share one?

## Cost for a database which is alone

This compares main (`1ad7897fb`), where a cache has only one disk, with the
first version of the branch (`9d650c561`), which had another public interface.
[Below](#the-environments) is a comparison with the environments. Point queries
in memory take about 1% more CPU cycles. Short range queries take up to 1%
fewer. Inserts with one thread take 1.5% more, and the other operations about as
many as before.

| Operation | Cycles on main | Change of the cycles | Change of the operations per second |
|---|---:|---:|---:|
| Query, small, uniform | 3,569 | +0.3% [0.0, +0.7] | −0.4% [−1.1, +0.2] |
| Query, small, Zipf | 3,165 | +0.7% [+0.3, +1.0] | −0.8% [−1.3, −0.3] |
| Query, aged, uniform | 4,687 | +0.9% [+0.5, +1.7] | −0.8% [−1.5, −0.3] |
| Query, aged, Zipf | 4,058 | +1.4% [+0.7, +1.7] | −1.2% [−1.9, −1.0] |
| Query, medium, uniform, 6 threads | 6,754 | +0.7% [−1.1, +1.4] | −1.6% [−3.7, +1.4] |
| Query, medium, Zipf, 6 threads | 6,174 | +1.3% [+0.7, +2.4] | +0.1% [−4.8, +4.6] |
| Range of 100 keys, small | 67,461 | −0.3% [−0.3, 0.0] | 0.0% [−0.5, +0.8] |
| Range of 100 keys, aged | 137,533 | −1.0% [−1.1, −0.9] | +1.0% [+0.6, +1.4] |
| Insert | 3,969 | +1.5% [+1.0, +1.9] | −2.0% [−2.2, −0.5] |
| Insert, 4 threads | 3,986 | +0.2% [−1.2, +2.1] | −1.4% [−4.0, +2.8] |
| Overwrite | 3,748 | −0.3% [−2.5, +1.0] | −1.4% [−2.5, −0.3] |
| Overwrite, 4 threads | 4,413 | +0.2% [−0.4, +0.8] | −1.3% [−2.1, +0.6] |
| Query, from SSD, 6 threads | 9,265 | +0.6% [−1.2, +1.0] | −0.1% [−0.7, +0.3] |
| Range of 1000 keys, from SSD, 6 threads | 622,922 | −0.4% [−1.0, −0.2] | +0.3% [−0.3, +0.7] |

A cache hit, which gets a page and releases it, takes 19 more instructions. Most
of them run in parallel to others. If the address of each page is on the page
before, a hit takes 1.5 to 3 more cycles.

| Cycles per page | Hot pages | main | branch |
|---|---:|---:|---:|
| Each page has the address of the next | 10 MiB | 116 | 118 |
| The same | 256 MiB | 508 | 511 |
| The addresses are known in advance | 10 MiB | 68 | 71 |
| The same | 256 MiB | 189 | 201 |

On an older CPU with 4 cores, an i7-6820HQ, point queries are 1% to 2% slower.
Range queries are as fast as before. Inserts and overwrites vary so much there
that a change of several percent could go unnoticed.

| Operation | Operations per second on main | Change |
|---|---:|---:|
| Query, small, uniform | 726,000 | −0.8% [−1.9, −0.4] |
| Query, small, Zipf | 862,000 | −1.0% [−1.4, +1.5] |
| Query, medium, uniform, 4 threads | 1,440,000 | −1.7% [−3.2, −1.6] |
| Query, medium, Zipf, 4 threads | 1,600,000 | −1.8% [−9.5, −1.0] |
| Range of 100 keys, small | 36,300 | 0.0% [−0.8, +0.7] |
| Insert | 829,000 | −0.8% [−9.2, +2.6] |
| Overwrite | 904,000 | −0.3% [−6.4, +6.4] |

### The environments

The environments replaced the first public interface, and changed little in the
cache. This compares both versions with main in the same runs. The differences
between them are smaller than the noise. The machine was hotter than for the
first table, and the aged database was created again, and read more from the
disk. So compare numbers only within this table.

| Operation | Cycles on main | Change, first version | Change, environments |
|---|---:|---:|---:|
| Query, small, uniform | 3,604 | +0.4% [−2.1, +1.0] | −0.4% [−3.9, +1.9] |
| Query, small, Zipf | 3,174 | +0.5% [−0.3, +1.0] | +1.0% [+0.1, +3.2] |
| Query, aged, uniform | 7,736 | +0.8% [−1.2, +1.6] | +0.5% [−1.5, +1.9] |
| Query, aged, Zipf | 5,127 | +1.0% [−0.7, +2.8] | +1.2% [+0.1, +2.8] |
| Range of 100 keys, small | 67,705 | −0.4% [−1.1, +0.1] | −0.4% [−1.4, +0.5] |
| Range of 100 keys, aged | 571,665 | +0.6% [+0.2, +1.8] | +1.1% [+0.4, +2.0] |
| Insert | 3,968 | +1.2% [+0.5, +1.4] | +1.2% [+0.6, +1.7] |
| Overwrite | 3,646 | +1.1% [−0.6, +2.6] | +0.7% [−0.5, +2.3] |

## Gain for databases which share a cache

Four databases with 0.55 GiB each are in one environment, or each of them has
its own. The caches have the same size together. Six threads read or overwrite
keys.

If one database gets 90% of the work, it can use most of a shared cache. This
makes reads five times as fast if the keys are uniform. Then a separate cache
would hold less than half of the database, but the shared one holds all of it.
With a Zipf distribution, reads are twice as fast, and overwrites with uniform
keys 1.7 times as fast.

If all databases get equal work, or if all of them fit into their own caches,
there is no measurable difference.

These numbers, too, are from the first version of the branch. With environments
and 4 rounds on the hotter machine, the shared cache made reads 3.2 times as
fast with uniform keys, 2.3 times with Zipf, and overwrites 1.9 times, if one
database got 90% of the work. The reads varied a lot, with intervals from 2.1 to
20 times and from 1.1 to 2.5 times. With equal work, there was again no
measurable difference.

| Operation, caches | Work on the first database | Separate | Shared | Change | SSD reads per operation |
|---|---|---:|---:|---:|---:|
| Read, uniform, 1 GiB | 25% | 158,000/s | 159,000/s | +1% [−9, +2] | 0.54 → 0.54 |
| Read, uniform, 1 GiB | 90% | 161,000/s | 803,000/s | +398% [+386, +412] | 0.53 → 0.07 |
| Read, Zipf, 1 GiB | 25% | 748,000/s | 747,000/s | −1% [−4, +2] | 0.08 → 0.08 |
| Read, Zipf, 1 GiB | 90% | 785,000/s | 1,534,000/s | +96% [+92, +106] | 0.08 → 0.02 |
| Overwrite, uniform, 1 GiB | 25% | 2,130,000/s | 2,070,000/s | 0% [−27, +21] | 0.05 → 0.05 |
| Overwrite, uniform, 1 GiB | 90% | 1,280,000/s | 2,070,000/s | +67% [+41, +92] | 0.07 → 0.04 |
| Read, uniform, 6 GiB | 25% | 1,870,000/s | 1,920,000/s | +2% [−1, +5] | 0 |
| Read, uniform, 6 GiB | 90% | 2,130,000/s | 2,100,000/s | 0% [−8, +3] | 0 |
| Read, Zipf, 6 GiB | 25% | 2,170,000/s | 2,160,000/s | +3% [−10, +9] | 0 |
| Read, Zipf, 6 GiB | 90% | 2,300,000/s | 2,330,000/s | +4% [−5, +10] | 0 |

**Opening and closing.** A database which shares a cache opens faster, because
it need not create one. With a large cache, closing takes longer, because it
goes through the whole cache several times.

| Caches | Open, separate | Open, shared | Close, separate | Close, shared |
|---|---:|---:|---:|---:|
| 1 GiB | 11 ms | 9 ms | 85 ms | 84 ms |
| 6 GiB | 26 ms | 9 ms | 94 ms | 112 ms |

Environments did not change that measurably. This includes a database which is
alone in an environment with 6 GiB of cache. Closing it and deinitializing the
environment took 171 ms with the first version and 169 ms with environments. The
median of the changes within the 16 pairs of runs was +7 ms [−9, +25].

**Number of databases.** More databases in a cache do not slow it down. Here,
8 million keys are in one database, or spread over several, and all of them are
in the same cache of 6 GiB. Reads even get faster, because the trees are
smaller.

| Databases | Reads per second, uniform | Reads per second, Zipf |
|---:|---:|---:|
| 1 | 2,040,000 | 2,170,000 |
| 4 | 2,350,000 | 2,610,000 |
| 16 | 2,920,000 | 3,180,000 |

## Method

- **Machine:** an i7-12800H, with 48 KiB of L1 and 1.25 MiB of L2 cache for each
  performance core and 24 MiB of L3 cache. Queries with one thread ran on CPU 4,
  and all else on CPUs 0 to 11, which are the performance cores. An unrelated
  program used one CPU all the time. The i7-6820HQ is another machine, and its
  numbers are only compared with each other.
- **Builds:** release builds with GCC 14.2 and link-time optimization. To
  compare main with the branch, each was linked in 4 ways, and the tables
  compare builds which were linked in the same way.
- **Runs:** each round ran each build or kind of cache once, in another order,
  for 1 to 4 seconds per kind of operation, after a warm-up. There were 20 pairs
  of runs for each row of the first table, 16 or 20 on the older CPU, and 6, 8
  or 14 for shared caches.
- **Numbers:** changes are medians of the changes in all pairs of runs. The
  brackets have 95% confidence intervals from the sign test.
- **Data:** keys of 24 bytes and values of 100 bytes, without a log. The
  databases in the first table are the same as in the
  [measurements of the map](../cache_map/RESULTS.md#method).

## How to repeat this

To compare main with the branch, see
[benchmarks/cache_map](../cache_map/RESULTS.md#how-to-repeat-this). This
measures shared caches.

```sh
mkdir -p /tmp/build
bash benchmarks/cache_map/build.sh shared /tmp/build branch
python3 benchmarks/cache_disks/run_shared.py --out /tmp/results \
   --dir /path/on/a/real/disk --bench /tmp/build/branch/bin.0 --rounds 6 \
   --setup "4 4000000 1024 16 6" --warmup 4 \
   --phases "read:uniform:even read:uniform:90 read:zipf:even read:zipf:90"
```

[`shared_cache_bench.c`](../shared_cache_bench.c) explains the phases.
