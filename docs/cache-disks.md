# One cache for several disks

Databases in the same environment share its cache. So the memory goes to the
pages which are used most, whichever database they belong to. Inside, the cache
serves several disks, one for each database. A disk here is a file or a device,
together with its I/O handle and its allocator. This page explains how that
works, for those who want to change it. [docs/usage.md](usage.md#environments)
explains how to use it.

- Pointers on a disk are plain addresses on that disk. So it can be mounted in
  any cache, next to any other disks.
- The users of a disk do not see how the cache tells the disks apart. Code which
  works with a `cache *`, such as the B-trees and the trunk, knows nothing about
  other disks.
- Disks can be mounted and unmounted while others are in use.
- A database which is alone in its environment works in the same way. Its disk
  is the only one in the cache.

## Interface

Applications initialize an environment, and then open databases in it.

```c
rc = splinterdb_env_init(&env, &env_cfg);
rc = splinterdb_open(&env, &cfg, &db);
```

[`splinterdb_env.c`](../src/splinterdb_env.c) implements environments. Each has
one `clockcache` and one heap, from which all of its databases get their memory.
The `splinterdb_env` of the application only points to them, and counts the
databases which the process has open. So if processes share the environment,
each has its own count.

`splinterdb_open()` mounts the disk of the database, and `splinterdb_close()`
unmounts it. Mounting a disk creates a handle for it. The handle is a `cache`,
and the addresses which are passed to it are addresses on its disk. Inside, a
database does this.

```c
rc = clockcache_mount(&disk, &cc, io, al, max_pinned_bytes, use_stats);
rc = core_mount(&spl, &cfg, al, &disk.super, io, ...);
...
rc = core_unmount(&spl, force); // flushes the disk
clockcache_unmount(&disk);
// Now it can destroy the allocator and the I/O handle.
```

The `clockcache` itself is not a `cache`, because an address means nothing
without a disk. Mounting and unmounting are not in `cache_ops`, just as
initializing a cache is not. [`clockcache.h`](../src/clockcache.h) describes
these functions.

## Calls

Each call through a handle is one indirect call, which leads to a function like
this one.

```c
static platform_status
clockcache_get_virtual(cache       *c,
                       uint64       addr,
                       bool32       blocking,
                       page_type    type,
                       page_handle *page)
{
   clockcache_disk *disk = (clockcache_disk *)c;
   uint64           key  = clockcache_disk_key(disk, addr);
   return clockcache_get(disk, key, blocking, type, page);
}
```

Functions which get a page instead of an address, such as `cache_unget()` and
`cache_lock()`, need only the cache. In debug builds, they check that the page
is on the disk.

A wrapper which works with any `cache` would not only add a second indirect
call. It could not work, because the cache must know its disks. `cache_flush()`
and unmounting concern the pages of one disk only. And a thread which needs a
free page may have to write back a page of any disk.

## Keys

Inside the cache, a key of 64 bits stands for a page.

```
 63          52 51                                                    0
+--------------+-------------------------------------------------------+
|  id of the   |                 address on the disk                   |
|     disk     |                   divided by 4096                     |
+--------------+-------------------------------------------------------+
```

A page has at least 4 KiB, so the lower 12 bits of its address are always 0.
Without them, every 64-bit address leaves room for an id of 12 bits. So a disk
can have any size, and 4094 disks can be mounted. Other limits are lower. By
default, Linux allows about 250 disks, because each has its own queue for
asynchronous I/O. And a process can have only 64 threads, including the
background threads of all its databases.

The id must be a part of the key. A cache entry fills a cache line, so it has no
room for a separate one. And threads which hold no lock check whether an entry
holds the page they want. They need to read the disk and the address at once.

- **Corrupt pointers.** The shift leaves the upper 12 bits 0, whatever the
  address is. So a corrupt pointer cannot lead to a page of another disk. But if
  it is not a multiple of 4096, the shift would turn it into a valid one. So the
  handle checks the lower 12 bits first, and uses a key instead which is never
  in the map. The disk's allocator rejects all other bad addresses. In both
  cases, the caller gets `STATUS_BAD_PARAM`.
- **From a key to an address.** `page_handle_addr()` returns `key << 12`, which
  drops the id. Callers store these addresses on the disk. The function does not
  know the cache, so the shift must be a constant. If the pages have 8 KiB, the
  lowest bit of a key is always 0.
- **Inside the cache**, functions work with keys. The next page of an extent has
  the next key, or the one after that if pages have 8 KiB. Two pages are in the
  same extent if their keys differ only in the lowest bits. The cache needs
  addresses only for the allocator, for I/O, and for messages. There it uses the
  handle which it was called with, or finds the disk in a table, at `key >> 52`.
  A hit does not need the table.
- **No disk has the id 0.** So a key never looks like an address, and debug
  builds can check that every key has an id. Then tests notice if some code
  confuses the two, even with only one disk.

The id could also take the place of the lower 12 bits, without a shift. But then
code which rounds addresses, or compares extents, would silently ignore the
disk.

## The map

The [map](cache-map.md) computes the home slot of a page from its key. Most
disks fill up from the start, so their pages have the same addresses, but they
should not have the same homes. So the map uses the id, and the cache chooses
the ids so that this works well.

A new disk gets the smallest number from 1 on which is free. Its id is this
number with its 12 bits in reverse order: 2048, 1024, 3072, 512, and so on. So
even a few disks differ in the highest bits of their ids. The map XORs these
with the highest bits of the slot number.

```c
home = (key ^ (key >> 5) ^ (key >> (64 - log_num_slots))) & slot_mask;
tag  = (uint32)(key ^ (key >> 32)) & tag_mask;
```

With 16 disks, the first pages of each have a sixteenth of the table for
themselves. It is still true that no two pages of a window have the same home.
The tag contains the id so that a lookup does not read the entry of another
disk's page in vain.

This is how many pages are at home in a simulated cache of 512 MiB.

| Disks | At home without the id | At home with it |
|---|---:|---:|
| One with 16 GiB | 95% | 95% |
| 16 with 1 GiB each | 79% | 95% |
| 16 with 32 MiB each, all of it in the cache | 6% | 100% |
| 16 with 16 GiB each, only one page of each extent in the cache | 64% | 97% |

These are the numbers when the cache has filled up for the first time. When its
content has been replaced about four times, 90% of the pages are at home with
one disk, and also with 16 disks of 1 GiB each.

Another way would be to add an offset of 0.618 windows for each disk. That is as
good in the first three rows, but leaves only 66% of the pages at home in the
last one.

## What the operations work on

| Operations | Work on |
|---|---|
| `cache_get()`, `cache_alloc()`, `cache_prefetch()` and others with an address | that page or extent of the disk |
| `cache_unget()`, `cache_lock()`, `cache_pin()` and others with a page | that page |
| `cache_flush()`, `cache_writeback_dirty()`, `cache_evict()`, `cache_count_dirty()` | all pages of the disk |
| `cache_durable_barrier()`, `cache_get_io_handle()`, `cache_get_allocator()`, statistics | the disk |
| `cache_get_config()`, `cache_print()` | the whole cache |

The operations on all pages of a disk go through all entries of the cache, and
skip the other disks. So a checkpoint takes longer if the cache is large, even
if the database is small (see [below](#measurements)). If that becomes a
problem, we can keep a list of the dirty pages of each disk.

Three things need care, because the cache is never idle while other databases
use it.

- **Others evict and clean pages of this disk.** A thread of another database
  can have claimed a page for writeback, and not have started the I/O yet, so
  that `io_wait_all()` does not wait for it. So `cache_flush()` waits for each
  page, as `cache_writeback_dirty()` does. Or the thread can hold a page for a
  moment to evict it. So `cache_evict()` tries again for up to 10 s before it
  returns `STATUS_BUSY`. Recovery uses it, so otherwise a database might not
  open after a crash. If a page is dirty or pinned, it returns at once.
- **A claim cannot be given back.** An operation checks the disk of a page
  before it claims the page for writeback. In between, a page of another disk
  can take the entry. Then the thread must write that page to the other disk.
- **Dirty generations.** All disks share the counter. A checkpoint of one disk
  increments it, which does not affect the others.

## Unmounting

While a disk is unmounted, threads of other databases can still be evicting its
pages or writing them back, and prefetches can still be in progress.
`clockcache_unmount()` takes these steps.

1. Go through all entries. For each page of the disk, wait until its I/O has
   finished, then remove it. If its last write has failed, do not try again.
2. Call `io_wait_all()`, so that the last completion callbacks have finished.
3. Remove the disk from the table, and wait until no other thread works with it.
4. Make its number available for another disk.

It holds no lock while it waits, so others can mount and unmount disks in the
meantime.

**Threads of other databases** work with the disk in two cases: when they need a
free page, and write back a page of this disk to get one, and when they poll the
I/O of all disks (see [below](#waiting-for-io)). In both cases, they can access
the disk's I/O handle when the I/O has completed already. For example,
`laio_submit()` counts an I/O there after the kernel has accepted it. So steps 1
and 2 are not enough. If the caller destroyed the I/O handle then, such a thread
could access freed memory.

So the table has a counter of visitors for each disk. In both cases, a thread
increments it first, and decrements it when it is done. Step 3 waits until the
counter is 0. This is safe for these reasons.

- A thread which writes back a page increments the counter before it starts the
  I/O, and step 1 waits for that.
- A thread which polls checks that the disk is in the table after it has
  incremented the counter.

**Dirty pages** are dropped. A forced close needs that when the disk is broken.
A normal close has flushed the disk before.

`clockcache_deinit()` can only be called after all disks have been unmounted. So
`splinterdb_env_deinit()` returns `EBUSY` if the process still has databases
open.

## Waiting for I/O

A thread which waits for a certain page waits for the I/O of its disk. A thread
which waits for any free page may need the I/O of any disk. On a cooperative
scheduler, it may be the only one which can process the completions. So it polls
all disks.

It does not use `io_cleanup()` for that. As long as a disk has I/O in progress,
`io_cleanup()` waits for a completion, so a disk which hangs would stop the
threads of all databases. Instead, it calls `io_process_completions()`, which
processes only the completions that have already arrived.

A prefetch is an exception. It gives up if it cannot find a free page soon. If
it only polled, it would give up before a read could complete. So it also waits
for the I/O of its own disk.

No thread waits for the lock on an entry which does not hold the page it wants.
That could be a page of a disk which hangs.

Because threads poll all disks, the callback of an asynchronous get can run in a
thread of another database. Callbacks cannot rely on their thread anyway,
because the I/O layer has a thread of its own which runs them.

## Sharing the memory

- **No quotas.** The clock treats the pages of all disks alike. So a database
  which reads a lot can push out the pages of the others.
- **Pinned pages** cannot be evicted. Memtables are pinned, so they must fit
  into the cache. If several databases share it, only the cache can check that.
  So each of them says how much it may pin when it mounts its disk.
  `clockcache_mount()` fails if all of them together could pin more than the
  cache can hold.
- **Broken disks.** A page whose write has failed stays in the cache until a
  write succeeds. So the dirty pages of a broken disk can fill the cache, and
  then the other databases hang, too. Closing the broken one in time prevents
  that, because unmounting its disk drops its pages. A limit for the dirty pages
  of each disk would be safer. If a disk does not even report errors, its pages
  cannot be dropped, because the kernel may still access them. So unmounting it
  waits forever, but the other databases go on.

## Several processes

A cache in shared memory can have several disks. But `clockcache_mount()`
returns `STATUS_NOTSUP` after the first fork. The other processes would not have
the disk's file, and any of them may have to write back its pages.

For the same reason, closing a database is not enough for a process to be done
with its disk. While others still use the database, a process which has closed
it can still have to write back its pages to get a free one. So the handle and
the I/O handle remain in the shared memory, and each process keeps the file open
until it deinitializes the environment.

**If a process ends without closing a database**, nobody flushes the disk or
unmounts it. Its dirty pages stay in the cache, and the other processes write
them back at some time. If somebody opened the database again meanwhile, and
recovered it, these writes would damage it. So the file is locked, with
`flock()`, from before the disk is mounted until after it has been unmounted.
Otherwise, it stays locked until all processes have deinitialized the
environment or ended. Until then, the functions which create or open a database
return `EBUSY`, in any environment.

**To deinitialize an environment** which others can have, a process only unmaps
its memory. When the last one has done that, or has ended, the OS frees the
memory. So nobody has to count the processes, which would go wrong if one of
them crashed.

An environment in private memory cannot be shared with a child. So as long as a
process has one, its children cannot use SplinterDB.

## Tests

- [`cache_disks_test.c`](../tests/unit/cache_disks_test.c) tests the cache
  itself, with disks that come and go, disks whose writes fail, and disks which
  are slow or hang.
- [`splinterdb_env_test.c`](../tests/unit/splinterdb_env_test.c) tests
  environments with several databases.
- [`splinterdb_sharing_test.c`](../tests/unit/splinterdb_sharing_test.c) tests
  processes which share an environment, and kills some of them.

All disks there have different data at the same addresses, so the tests notice
if a page gets to the wrong disk.

## Measurements

[benchmarks/cache_disks](../benchmarks/cache_disks/RESULTS.md) has the results
and the method.

- **A database which is alone in its environment.** Keys and disks cost point
  queries in memory about 1% more CPU cycles, and single-threaded inserts 1.5%.
  All other operations take about as long as before.
- **Databases which share an environment.** Four databases had one cache of 1
  GiB, or four of 256 MiB. When one of them got 90% of the work, reads were 2 to
  5 times as fast with the shared cache, and overwrites 1.7 times. When all got
  equal work, there was no measurable difference.
- **Checkpoints and closing** go through the whole cache. So closing a database
  took 112 ms in a shared cache of 6 GiB, and 94 ms if it was alone with a cache
  of 1.5 GiB.
