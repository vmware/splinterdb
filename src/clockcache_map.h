// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * clockcache_map.h --
 *
 *     Finds the cache entry which holds the page with a certain key. The key
 *     consists of the id of the disk and the address on it. See clockcache.h.
 *
 *     The map is a table with 6 to 12 slots for each cache entry, so its size
 *     does not depend on the size of the disks. Each page has a home slot. If
 *     that is taken, the page goes to a second slot, and if that is taken too,
 *     to a linked list, which runs through the entries. So there is always
 *     room.
 *
 *     Almost every page is at home, where a lookup finds it with one memory
 *     access. The home slot is the page number, XORed with the extent number,
 *     modulo the number of slots. Within an aligned region of a disk with as
 *     many pages as the table has slots, no two pages have the same home. We
 *     call such a region a window. So while the pages in the cache come from
 *     one window, all are at home. The pages of an extent are always next to
 *     each other in the table. The XOR spreads pages which are at the same
 *     position in different extents, such as the first ones, over more of the
 *     CPU's cache sets.
 *
 *     Most disks fill up from the start, so their pages have the same
 *     addresses. To give them different homes, the highest bits of the id are
 *     XORed with those of the slot number. clockcache_map_disk_id() gives ids
 *     which differ in these bits. So if the cache holds all pages of 2^n disks,
 *     and each of them has at most 1/2^n as many pages as the table has slots,
 *     all are at home.
 *
 *     A slot is 32 bits wide. The low bits are the number of an entry. The
 *     others are a tag, the bits of the key at the same position, XORed with
 *     the id. XORing a slot with the tag of the wanted page gives the entry
 *     number if the tags are equal, and a number which is too large if they are
 *     not, or if the slot is empty. Two pages with the same home seldom have
 *     the same tag. Lookups check the key in the entry anyway, for those which
 *     do, and because entries can be reused at any time.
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

/* The key of an entry which is not in the map. No disk has this id. */
#define CC_UNMAPPED_KEY UINT64_MAX

/*
 * The id to use for the disk with this number. The numbers start at 1, and end
 * at CC_MAX_DISKS. The ids of the first few disks differ in the highest bits.
 */
uint32
clockcache_map_disk_id(uint32 disk_no);

/* How much memory a map for this many entries allocates */
uint64
clockcache_map_num_bytes(uint32 num_entries, uint64 keys_per_page);

/*
 * All keys must be multiples of keys_per_page. The others take up slots too, so
 * there are keys_per_page times as many.
 */
platform_status
clockcache_map_init(clockcache_map   *map,
                    clockcache_entry *entry,
                    uint32            num_entries,
                    uint64            keys_per_page);

void
clockcache_map_deinit(clockcache_map *map);

/* Unmap the map's memory from this process. Others can go on using it. */
void
clockcache_map_detach(const clockcache_map *map);

/*
 * Map key to an entry, and set the entry's key, unless key is in the map
 * already. Returns whether it did.
 *
 * The entry must be write-locked, because a thread which looked up key
 * earlier, when the same entry held it, can still have the entry number.
 */
MIGHT_SPIN bool32
clockcache_map_insert(clockcache_map *map, uint64 key, uint32 entry_number);

/*
 * Remove key, which must be mapped to entry_number, and clear the entry's key.
 * No other thread may do so at the same time.
 */
MIGHT_SPIN void
clockcache_map_remove(clockcache_map *map, uint64 key, uint32 entry_number);

/* Nothing may use the map at the same time. */
bool32
clockcache_map_is_empty(const clockcache_map *map);

uint32
clockcache_map_lookup_away(const clockcache_map *map, uint64 key);

/*
 * An entry can be reused while others inspect its key, so all accesses to the
 * key are atomic.
 */
static inline uint64
clockcache_entry_key(const clockcache_entry *entry)
{
   return __atomic_load_n(&entry->page.key, __ATOMIC_RELAXED);
}

static inline void
clockcache_entry_set_key(clockcache_entry *entry, uint64 key)
{
   __atomic_store_n(&entry->page.key, key, __ATOMIC_RELAXED);
}

static inline uint64
clockcache_map_home(const clockcache_map *map, uint64 key)
{
   return (key ^ (key >> CC_MAP_LOG_EXTENT_PAGES) ^ (key >> map->top_shift))
          & map->slot_mask;
}

static inline uint32
clockcache_map_tag(const clockcache_map *map, uint64 key)
{
   return (uint32)(key ^ (key >> 32)) & map->tag_mask;
}

/* Whether the number, which came from a slot or a list, leads to key */
static inline bool32
clockcache_map_matches(const clockcache_map *map,
                       uint32                entry_number,
                       uint64                key)
{
   return LIKELY(entry_number < map->num_entries)
          && LIKELY(clockcache_entry_key(&map->entry[entry_number]) == key);
}

/*
 * Returns the number of the entry which holds key, or CC_UNMAPPED_ENTRY.
 *
 * If key stays in the map during the call, for example because the caller has
 * claimed the page for writeback, this returns its entry. Otherwise the entry
 * can be reused at any time. So take a reference on it, and then check that it
 * still holds key.
 *
 * Any key is safe, even one which is not on any disk, or not a multiple of
 * keys_per_page. Such a key is never in the map.
 */
static inline uint32
clockcache_map_lookup(const clockcache_map *map, uint64 key)
{
   // After the atomic load, the compiler would load map's fields again.
   uint32 tag  = clockcache_map_tag(map, key);
   uint32 slot = __atomic_load_n(&map->slot[clockcache_map_home(map, key)],
                                 __ATOMIC_ACQUIRE);
   uint32 entry_number = slot ^ tag;
   if (clockcache_map_matches(map, entry_number, key)) {
      return entry_number;
   }
   return clockcache_map_lookup_away(map, key);
}
