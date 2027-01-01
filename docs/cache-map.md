# How the cache finds a page

A query of a database in memory asks the cache for about ten pages, by their
disk addresses. For each, the cache has to find the entry which holds the page.
The map which does this is in [`clockcache_map.h`](../src/clockcache_map.h).
The comments there describe the data structure. This page gives the reasons for
its design, for those who want to change it.

The map used to be an array with 4 bytes for each page of the disk. Nothing is
faster, but 1 TiB of disk took 1 GiB of memory, however small the cache was, and
SplinterDB refused disks which were more than 1024 times as large as the cache.
Now the map is a table whose size depends only on the size of the cache.

## Design

**One place to look.** A lookup mostly waits for memory. So it must not touch
more cache lines than it did with the array, and the CPU must be able to predict
its branches. That is why each page has one home slot, and why almost every page
is at home.

Tables with buckets, chains, or several slots to choose from can be almost full.
But then a lookup often has to look in more than one place. That is not worth it
here, because a slot takes 4 bytes and a page 4096, so there can be many empty
slots. An earlier prototype hashed the extent number and had chains. It made
point queries 1% to 6% slower than the array. Buckets of fingerprints, which it
compared with vector instructions, were no better. In another prototype, with 4
slots for each entry and a hash function for the home slot, one lookup in six
mispredicted a branch, and lookups took 9% longer on average than in the array.

**Homes are not random.** The home slot is the page number modulo the number of
slots, except that we XOR it with the extent number. A hash function would let
some pages collide even in a small database. Here, no two pages of a window
collide. A window is a region of the disk with as many pages as the table has
slots, so it is 6 to 12 times as large as the cache. In addition, the pages of
an extent stay together, in two cache lines of the table. Pages which are used
together, such as the nodes of a branch, are often in the same extent.

The XOR is for pages with the same position in different extents, such as the
first ones. Without it, their slots would be 128 bytes apart, and use only half
of the sets of the CPU's caches. Then queries of an aged database took about 1%
more cycles.

**Few pages elsewhere.** In a larger database, pages of different windows can
have the same home. Then one of them goes to its second slot, which depends on
the window, or to a linked list. This is where the pages end up when a cache of
512 MiB, whose window is 4 GiB, is full of random extents.

| Data | At home | In the second slot | In a list |
|---|---:|---:|---:|
| 4 GiB | 100% | 0 | 0 |
| 16 GiB | 95.2% | 4.3% | 0.4% |
| 256 GiB | 93.8% | 5.8% | 0.5% |
| 256 GiB, only one page of each extent in the cache | 96.8% | 3.0% | 0.3% |

In a real database of 1 million keys, after 86 million overwrites, queries found
97% of their pages at home and 0.3% in lists.

**Slots of 32 bits.** A slot has room for an entry number and for some bits of
the page number. Together with the position of the slot, these identify a page
on a disk of up to 16 TiB. So the lookup of a page which is not in the cache
almost never reads an entry. A lookup always compares the address in the entry
as well. That costs little, because its caller reads the entry anyway.

## Lookups without locks

A lookup writes nothing, so threads which look up the same page do not slow each
other down. It works while other threads change the map, for these reasons.

- If a page stays in the cache during the whole lookup, the lookup returns its
  entry. Writeback relies on that when it looks up pages which it has claimed.
  Otherwise, the answer can be out of date as soon as the caller gets it. So the
  caller takes a reference on the entry, and then checks that the entry still
  holds the page. All this was so with the array.
- A page stays in the same place from its insertion to its removal. So a lookup
  can only miss it if it is in a list, and if the lookup strays from that list,
  because an entry was removed and inserted into another while the lookup was
  there. A count of removals tells it to start again.
- A thread which inserts a page takes a spinlock which belongs to the page's
  home. So two threads cannot insert the same page into different places.
- The thread writes the page's address into its entry only while it holds that
  lock, and only if the page is not in the map yet. A lookup can come to this
  entry through a slot or a link which it read earlier, when the entry held
  another page. If the page is in the map already, the lookup must not take this
  entry for it.
- Only one thread can remove a page: the one which has write-locked its entry to
  evict or discard it, or whose read of the page failed. To empty a slot, it
  needs no lock.

## Memory

The map takes 40 bytes for each page of the cache if their number is a power of
two, which is 1% of the size of the cache, and otherwise 30 to 60 bytes. The
array took less than that only if the disk was less than about 10 times as large
as the cache.

Half as many slots would take half as much memory. Then 87% to 89% of the pages
of the larger databases in the table above would be at home, and queries of an
aged database took less than 1% more cycles.

The size of the disk is still limited, by the reference counts of the extents,
which the allocator keeps in memory. They take 4 bits for each extent, and must
not take more memory than the cache. So a cache of 64 MiB can serve a disk of
16 TiB.

## More than one disk

A cache can serve [several disks](cache-disks.md). So the code does not look up
an address but a key, which consists of the id of the disk and the address on
it. The id also moves the homes of the pages, because most disks fill up from
the start, and so their pages have the same addresses. All of the above is about
the pages of one disk. For them, the id makes no difference, because it moves
all of their homes in the same way.

## Measurements

[`benchmarks/cache_map`](../benchmarks/cache_map/RESULTS.md) has the results and
the programs which measured them.
