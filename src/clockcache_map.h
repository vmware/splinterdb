// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * clockcache_map.h --
 *
 *     Finds the cache entry which holds the page at a disk address.
 *
 *     The map is a table with 6 to 12 slots for each cache entry, so its size
 *     does not depend on the size of the disk. Each page has a home slot. If
 *     that is taken, the page goes to a second slot, and if that is taken too,
 *     to a linked list, which runs through the entries. So there is always
 *     room.
 *
 *     Almost every page is at home, where a lookup finds it with one memory
 *     access. The home slot is the page number, XORed with the extent number,
 *     modulo the number of slots. Within an aligned region of the disk with as
 *     many pages as the table has slots, no two pages have the same home. We
 *     call such a region a window. So while the pages in the cache come from
 *     one window, all are at home. The pages of an extent are always next to
 *     each other in the table. The XOR spreads pages which are at the same
 *     position in different extents, such as the first ones, over more of the
 *     CPU's cache sets.
 *
 *     A slot is 32 bits wide. The low bits are the number of an entry. The
 *     others are a tag, the page number's bits at the same position. XORing a
 *     slot with the tag of the wanted page gives the entry number if the tags
 *     are equal, and a number which is too large if they are not, or if the
 *     slot is empty. A page's home and its tag identify it on a disk of up to
 *     16 TiB. Lookups check the address in the entry anyway, because some
 *     disks are larger, and because entries can be reused at any time.
 *
 *     The address can be any 64-bit number which is a multiple of the page
 *     size. So a cache of several disks could give each disk its own range of
 *     these numbers. docs/cache-map.md says what that would take.
 *
 *     Lookups take no locks. A page does not move while it is in the map, and
 *     only one thread can remove it: the one which evicts or discards it, or
 *     whose read of it failed. Threads which insert the same page take the
 *     same lock.
 *
 *     docs/cache-map.md gives the reasons for this design.
 */

#pragma once

#include "clockcache.h"
#include "might_wait.h"

/* The entry number of a page which is not in the cache */
#define CC_UNMAPPED_ENTRY UINT32_MAX

/* The address of an entry which is not in the map */
#define CC_UNMAPPED_ADDR UINT64_MAX

/* How much memory a map for this many entries allocates */
uint64
clockcache_map_num_bytes(uint32 num_entries);

platform_status
clockcache_map_init(clockcache_map   *map,
                    clockcache_entry *entry,
                    uint32            num_entries,
                    uint64            page_size);

void
clockcache_map_deinit(clockcache_map *map);

/* Unmap the map's memory from this process. Others can go on using it. */
void
clockcache_map_detach(const clockcache_map *map);

/*
 * Map addr to an entry, and set the entry's address, unless addr is in the map
 * already. Returns whether it did.
 *
 * The entry must be write-locked, because a thread which looked up addr
 * earlier, when the same entry held it, can still have the entry number.
 */
MIGHT_SPIN bool32
clockcache_map_insert(clockcache_map *map, uint64 addr, uint32 entry_number);

/*
 * Remove addr, which must be mapped to entry_number, and clear the entry's
 * address. No other thread may do so at the same time.
 */
MIGHT_SPIN void
clockcache_map_remove(clockcache_map *map, uint64 addr, uint32 entry_number);

/* Nothing may use the map at the same time. */
bool32
clockcache_map_is_empty(const clockcache_map *map);

uint32
clockcache_map_lookup_away(const clockcache_map *map, uint64 addr);

/*
 * An entry can be reused while others inspect its address, so all accesses to
 * the address are atomic.
 */
static inline uint64
clockcache_entry_addr(const clockcache_entry *entry)
{
   return __atomic_load_n(&entry->page.disk_addr, __ATOMIC_RELAXED);
}

static inline void
clockcache_entry_set_addr(clockcache_entry *entry, uint64 addr)
{
   __atomic_store_n(&entry->page.disk_addr, addr, __ATOMIC_RELAXED);
}

static inline uint64
clockcache_map_home(const clockcache_map *map, uint64 addr)
{
   uint64 page_no = addr >> map->log_page_size;
   return (page_no ^ (page_no >> CC_MAP_LOG_EXTENT_PAGES)) & map->slot_mask;
}

static inline uint32
clockcache_map_tag(const clockcache_map *map, uint64 addr)
{
   return (uint32)(addr >> map->log_page_size) & map->tag_mask;
}

/* Whether the number, which came from a slot or a list, leads to addr */
static inline bool32
clockcache_map_matches(const clockcache_map *map,
                       uint32                entry_number,
                       uint64                addr)
{
   return LIKELY(entry_number < map->num_entries)
          && LIKELY(clockcache_entry_addr(&map->entry[entry_number]) == addr);
}

/*
 * Returns the number of the entry which holds addr, or CC_UNMAPPED_ENTRY.
 *
 * If addr stays in the map during the call, for example because the caller has
 * claimed the page for writeback, this returns its entry. Otherwise the entry
 * can be reused at any time. So take a reference on it, and then check that it
 * still holds addr.
 *
 * Any addr is safe, even one which is not on the disk, or not a multiple of
 * the page size. Such an address is never in the map.
 */
static inline uint32
clockcache_map_lookup(const clockcache_map *map, uint64 addr)
{
   // After the atomic load, the compiler would compute the page number again.
   uint32 tag  = clockcache_map_tag(map, addr);
   uint32 slot = __atomic_load_n(&map->slot[clockcache_map_home(map, addr)],
                                 __ATOMIC_ACQUIRE);
   uint32 entry_number = slot ^ tag;
   if (clockcache_map_matches(map, entry_number, addr)) {
      return entry_number;
   }
   return clockcache_map_lookup_away(map, addr);
}
