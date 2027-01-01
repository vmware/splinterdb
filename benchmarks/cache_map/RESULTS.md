# Speed of the cache's map

[docs/cache-map.md](../../docs/cache-map.md) describes the map from disk
addresses to cache entries. It replaced an array with an element for each page
of the disk. These measurements compare five versions.

| Version | Map | Reference counts found without a division | Page header loaded early |
|---|---|---|---|
| main (`7f97a5573`) | array | no | no |
| map | new | no | no |
| map, index | new | yes | no |
| branch | new | yes | yes |
| array, tuned | array | yes | yes |

The last two columns are changes which make cache hits faster with any map. So
the cost of the new map is the difference between the last two versions.

## Cost of the new map

These are the changes from the tuned array to the branch, so only the map is
different. Point queries of a database in memory take between 0.4% fewer and
1.4% more CPU cycles. The new map costs most in the aged database, where 3% of
the pages are not at home. Inserts, overwrites and range queries take about 1%
more cycles. If most pages come from the SSD, and so enter and leave the map all
the time, it is about 2%. That hardly changes the throughput, because these
operations mostly wait for the SSD.

| Operation | CPU cycles | Operations per second |
|---|---:|---:|
| Query, small, uniform | −0.4% [−0.6, −0.1] | +0.8% [+0.7, +1.0] |
| Query, small, Zipf | −0.2% [−0.4, +0.1] | +0.3% [0.0, +1.0] |
| Query, aged, uniform | +1.4% [+1.0, +1.8] | −0.1% [−6.7, +2.1] |
| Query, aged, Zipf | +0.6% [+0.1, +1.3] | −0.1% [−1.0, 0.0] |
| Query, medium, uniform, 6 threads | +0.2% [−0.2, +1.5] | −0.7% [−2.2, +2.0] |
| Query, medium, Zipf, 6 threads | +0.9% [−1.6, +2.1] | +4.1% [−0.3, +6.0] |
| Insert | +0.8% [−0.2, +2.2] | −0.9% [−3.1, +0.6] |
| Insert, 4 threads | +0.9% [+0.2, +3.4] | −1.5% [−4.4, +2.7] |
| Overwrite | +0.9% [+0.1, +1.7] | −1.7% [−2.4, −0.3] |
| Overwrite, 4 threads | +0.9% [+0.2, +1.1] | −0.1% [−2.8, +0.8] |
| Range of 100 keys, small | +0.5% [+0.4, +0.7] | −0.7% [−1.3, 0.0] |
| Range of 100 keys, aged | +0.9% [+0.5, +1.3] | −0.6% [−1.6, +0.7] |
| Scan, medium, 6 threads | +1.3% [−0.5, +3.3] | +0.4% [−0.6, +1.1] |
| Query, from SSD, 6 threads | +2.4% [+1.5, +3.0] | +0.3% [−1.5, +1.4] |
| Range of 1000 keys, from SSD, 6 threads | +2.2% [+1.4, +2.5] | −0.7% [−3.3, −0.2] |
| Scan, from SSD, 6 threads | +2.1% [+1.1, +2.8] | −1.4% [−3.2, +0.6] |

## Point queries in memory

The new map alone is as fast as the array on main, within what these
measurements can tell. With the two other changes, queries take 7% to 11% fewer
cycles.

Change of the CPU cycles per query from main:

| Database, queries | main | map | map, index | branch | array, tuned |
|---|---:|---:|---:|---:|---:|
| Small, uniform | 3,988 | −0.7% [−1.3, −0.2] | −2.2% [−2.8, −1.8] | −11.3% [−11.6, −10.7] | −10.8% [−11.5, −10.5] |
| Small, Zipf | 3,415 | +0.2% [−0.4, +0.4] | −1.6% [−1.9, −1.2] | −7.8% [−8.3, −7.5] | −7.7% [−8.0, −7.2] |
| Aged, uniform | 6,101 | +0.8% [−0.2, +1.7] | −2.1% [−2.5, −1.4] | −9.3% [−10.3, −8.8] | −10.6% [−11.5, −9.7] |
| Aged, Zipf | 5,026 | +0.7% [−0.5, +1.7] | −1.4% [−1.9, −1.0] | −7.1% [−7.7, −6.5] | −7.8% [−8.2, −7.0] |
| Medium, uniform, 6 threads | 8,543 | −0.3% [−0.8, +1.3] | −2.8% [−4.1, −1.3] | −9.5% [−10.3, −7.6] | −9.5% [−10.6, −7.9] |
| Medium, Zipf, 6 threads | 7,673 | +0.2% [−0.4, +1.8] | −2.6% [−6.7, −0.7] | −8.0% [−8.9, −7.3] | −8.1% [−9.0, −7.0] |

Change of the queries per second:

| Database, queries | main | map | map, index | branch | array, tuned |
|---|---:|---:|---:|---:|---:|
| Small, uniform | 893,000 | +0.7% [+0.3, +1.2] | +2.5% [+1.7, +3.3] | +10.7% [+9.7, +11.1] | +9.9% [+8.5, +10.4] |
| Small, Zipf | 1,080,000 | +0.2% [−0.5, +0.6] | +1.5% [+1.1, +2.1] | +7.1% [+6.6, +7.5] | +6.5% [+6.0, +7.1] |
| Aged, uniform | 340,000 | −1.1% [−3.0, +0.4] | +2.1% [+0.4, +5.4] | +8.7% [−0.8, +11.4] | +8.8% [+6.7, +15.9] |
| Aged, Zipf | 695,000 | −0.9% [−1.5, +0.4] | +1.1% [+0.8, +1.7] | +5.1% [+4.4, +5.7] | +5.5% [+4.4, +6.9] |
| Medium, uniform, 6 threads | 1,810,000 | −2.3% [−5.0, +1.8] | +0.7% [−1.5, +4.5] | +8.2% [+6.2, +10.4] | +8.3% [+4.4, +10.7] |
| Medium, Zipf, 6 threads | 1,970,000 | −1.5% [−4.3, +0.9] | +4.0% [−2.1, +9.8] | +8.0% [+6.5, +12.3] | +6.2% [+1.7, +9.8] |

## Other operations

Inserts and overwrites also gain from the two other changes, and short range
queries a little. Operations which read most pages from the SSD take as long as
before.

Change of the CPU cycles per operation from main (for a scan, per key):

| Operation | main | branch | array, tuned |
|---|---:|---:|---:|
| Insert | 4,159 | −3.8% [−4.8, −2.8] | −4.2% [−5.3, −3.5] |
| Insert, 4 threads | 4,098 | −3.3% [−4.1, −1.6] | −3.9% [−5.1, −2.5] |
| Overwrite | 3,811 | −2.1% [−2.6, −1.1] | −2.9% [−3.6, −1.8] |
| Overwrite, 4 threads | 4,517 | −2.5% [−2.9, −2.3] | −3.1% [−3.8, −3.0] |
| Range of 100 keys, small | 69,230 | −1.9% [−2.2, −1.7] | −2.4% [−2.8, −2.1] |
| Range of 100 keys, aged | 249,770 | −0.5% [−0.8, 0.0] | −1.2% [−1.6, −0.8] |
| Scan, medium, 6 threads | 1,019 | −0.1% [−0.9, +1.1] | −1.7% [−2.3, −0.9] |
| Query, from SSD, 6 threads | 11,804 | −6.2% [−7.7, −5.8] | −8.5% [−9.6, −7.5] |
| Range of 1000 keys, from SSD, 6 threads | 1,649,145 | −0.1% [−0.6, +0.4] | −2.0% [−2.6, −1.7] |
| Scan, from SSD, 6 threads | 1,035 | +0.5% [−0.2, +1.8] | −1.1% [−2.6, +0.5] |

Change of the operations per second:

| Operation | main | branch | array, tuned |
|---|---:|---:|---:|
| Insert | 1,060,000 | +3.8% [+2.3, +4.6] | +4.6% [+3.0, +6.2] |
| Insert, 4 threads | 2,780,000 | +3.7% [+0.1, +6.6] | +5.4% [+0.3, +7.8] |
| Overwrite | 1,170,000 | +3.6% [+2.6, +4.5] | +4.9% [+3.6, +6.4] |
| Overwrite, 4 threads | 2,540,000 | +3.4% [+1.7, +4.3] | +3.4% [+1.6, +4.9] |
| Range of 100 keys, small | 51,600 | +1.1% [+0.8, +2.1] | +2.1% [+1.7, +2.4] |
| Range of 100 keys, aged | 10,100 | −0.4% [−1.9, +0.9] | −0.4% [−2.5, +1.6] |
| Scan, medium, 6 threads | 6,700,000 | +0.3% [−1.8, +2.3] | +0.4% [−1.3, +2.6] |
| Query, from SSD, 6 threads | 112,000 | +0.6% [−0.2, +2.2] | +0.8% [−0.9, +1.5] |
| Range of 1000 keys, from SSD, 6 threads | 1,270 | +0.7% [−1.0, +1.4] | +1.8% [+0.2, +2.2] |
| Scan, from SSD, 6 threads | 7,730,000 | +0.3% [−4.6, +1.7] | +1.0% [−3.7, +3.5] |

## On an older CPU

These are measurements of the same databases on an i7-6820HQ, which has 4 cores,
256 KiB of L2 cache for each, and 8 MiB of L3 cache. Here too, the new map alone
is as fast as the array, or less than 1% slower. The two other changes gain more
than on the newer CPU: with them, queries are 11% to 16% faster than on main,
and inserts and overwrites 16% to 17%. In a direct comparison of the last two
versions, the new map is 0.6% to 2.0% slower, except for scans, where the noise
is larger than the difference. There are no numbers of cycles, because this
machine does not let users count them.

Change of the operations per second:

| Operation | main | map | map, index | branch | array, tuned |
|---|---:|---:|---:|---:|---:|
| Small, uniform | 526,000 | +0.2% [−2.2, +1.5] | +3.8% [+2.8, +5.3] | +16.1% [+12.8, +19.4] | +16.2% [+13.4, +20.2] |
| Small, Zipf | 784,000 | −0.1% [−0.9, +0.3] | +2.6% [+2.1, +3.3] | +16.1% [+15.1, +16.5] | +18.0% [+17.8, +18.6] |
| Medium, uniform, 4 threads | 1,390,000 | −0.8% [−1.1, −0.5] | +5.2% [+4.8, +5.6] | +11.2% [+11.0, +11.9] | +12.0% [+11.8, +12.7] |
| Medium, Zipf, 4 threads | 1,520,000 | −0.7% [−1.0, −0.6] | +5.3% [+5.1, +5.5] | +14.0% [+13.8, +14.1] | +14.7% [+14.4, +15.0] |
| Range of 100 keys, small | 35,100 | +0.1% [−0.2, +0.2] | +1.5% [+1.4, +1.7] | +7.9% [+7.2, +8.2] | +8.7% [+8.4, +9.0] |
| Scan, medium, 4 threads | 11,600,000 | +1.7% [−3.7, +3.0] | +0.8% [−1.2, +3.2] | +2.0% [−1.2, +5.1] | +0.8% [−3.2, +4.2] |
| Insert | 761,000 |  |  | +16.3% [+15.1, +17.1] | +17.1% [+15.5, +19.5] |
| Overwrite | 828,000 |  |  | +17.1% [+15.5, +18.5] | +18.4% [+17.2, +20.9] |

## Method

- **Machine:** an i7-12800H, with 48 KiB of L1 and 1.25 MiB of L2 cache for each
  performance core and 24 MiB of L3 cache. Queries with one thread ran on CPU 4,
  and all else on CPUs 0 to 11, which are the performance cores.
- **Builds:** release builds with GCC 14.2 and link-time optimization. Where the
  linker puts the code changes the speed by some percent. So each version was
  linked in 4 ways, and the tables compare builds which were linked in the same
  way.
- **Runs:** each round ran each build once for 1 to 3 seconds per kind of
  operation, in another order. All builds of a round read the same database file.
  To measure inserts and overwrites, each run created a database.
- **Numbers:** changes are medians of the changes in all pairs of runs. The
  brackets have 95% confidence intervals from the sign test, which tolerates
  outliers. They do not cover differences between machines or databases.
- **Cycles** are counted in user mode with the CPU's performance counters. They
  depend less on the clock frequency than the throughput does.
- **Data:** keys of 24 bytes and values of 100 bytes, without a log.

| Database | Keys | Cache | Disk | History |
|---|---:|---:|---:|---|
| Small | 1 million | 512 MiB | 8 GiB | Loaded in random order |
| Aged | 1 million | 512 MiB | 16 GiB | Then overwritten 86 times |
| Medium | 8.4 million | 4 GiB | 32 GiB | Loaded in random order |
| Medium, from SSD | 8.4 million | 512 MiB | 32 GiB | Same file |
| Inserts and overwrites, 1 thread | 2 million | 512 MiB | 16 GiB | Empty at first |
| Inserts and overwrites, 4 threads | 4 million | 512 MiB | 16 GiB | Empty at first |

## How to repeat this

Run this from the root of the source tree. It builds each version with 4 code
layouts, creates the database if it does not exist, and compares the versions.

```sh
cat > versions.txt <<EOF
main ../main
branch .
EOF
LAYOUTS=4 bash benchmarks/cache_map/compare.sh db /tmp/build versions.txt \
   --out /tmp/results --db /path/on/a/real/disk/small.db --setup "1000000 512 8" \
   --rounds 5 --threads 1 --cpus 4 --secs 1 --warmup 0 \
   --phases "warm point:uniform point:zipf"
```

`compare.sh micro` measures the cache alone, without a database, with
[`cache_get_bench`](../cache_get_bench.c).
