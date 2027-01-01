// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * clockcache_map.c --
 *
 *     The parts of the map from keys to cache entries which are not needed to
 *     find a page in its home slot. See clockcache_map.h.
 */

#include "clockcache_map.h"
#include "poison.h"

/* How many slots share a lock, and how many share an overflow list */
#define CC_MAP_SLOTS_PER_LOCK (PLATFORM_CACHELINE_SIZE / sizeof(uint32))
#define CC_MAP_SLOTS_PER_LIST (CC_MAP_SLOTS_PER_LOCK / CC_MAP_LISTS_PER_LOCK)

/* The table has 8 slots per entry if the number of entries is a power of 2. */
#define CC_MAP_MIN_SLOTS_PER_ENTRY 6

#define CC_MAP_EXTENT_PAGES (1ULL << CC_MAP_LOG_EXTENT_PAGES)

uint32
clockcache_map_disk_id(uint32 disk_no)
{
   // Reverse the order of the bits.
   uint32 id = 0;
   for (uint32 bit = 1; bit < CC_NUM_DISK_IDS; bit <<= 1) {
      id = 2 * id + ((disk_no & bit) != 0);
   }
   return id;
}

/*
 * The pages which have the same home are in different windows, or on different
 * disks. To give them different second slots, move each window of each disk by
 * a number of extents which is a hash of the upper bits of the key.
 */
static uint64
clockcache_map_second(const clockcache_map *map, uint64 key)
{
   uint64 window = key >> map->log_num_slots;
   uint64 hash   = window * 0x9e3779b97f4a7c15ULL; // 2^64 / golden ratio
   uint64 move   = (hash >> map->top_shift) & ~(CC_MAP_EXTENT_PAGES - 1);
   return (clockcache_map_home(map, key) + move) & map->slot_mask;
}

static clockcache_map_overflow *
clockcache_map_get_overflow(const clockcache_map *map, uint64 key)
{
   uint64 home = clockcache_map_home(map, key);
   return &map->overflow[home / CC_MAP_SLOTS_PER_LOCK];
}

static uint32 *
clockcache_map_get_list(const clockcache_map *map, uint64 key)
{
   uint64 list = clockcache_map_home(map, key) / CC_MAP_SLOTS_PER_LIST;
   return &clockcache_map_get_overflow(map, key)
              ->first[list % CC_MAP_LISTS_PER_LOCK];
}

/*
 * Look everywhere, not only in the home slot.
 *
 * If this returns CC_UNMAPPED_ENTRY, then there was a moment during the call
 * when key was not in the map. A page does not move while it is in the map,
 * so we can overlook it only if it is in the list, and we leave that list
 * because an entry on our way was removed and inserted into another. Then the
 * number of removals has changed, and we start over.
 */
uint32
clockcache_map_lookup_away(const clockcache_map *map, uint64 key)
{
   uint32 tag      = clockcache_map_tag(map, key);
   uint64 slots[2] = {clockcache_map_home(map, key),
                      clockcache_map_second(map, key)};
   for (uint64 i = 0; i < ARRAY_SIZE(slots); i++) {
      uint32 entry_number =
         __atomic_load_n(&map->slot[slots[i]], __ATOMIC_ACQUIRE) ^ tag;
      if (clockcache_map_matches(map, entry_number, key)) {
         return entry_number;
      }
   }

   clockcache_map_overflow *overflow = clockcache_map_get_overflow(map, key);
   uint32                  *list     = clockcache_map_get_list(map, key);
   uint32                   removals;
   do {
      removals = __atomic_load_n(&overflow->removals, __ATOMIC_ACQUIRE);
      uint32 entry_number = __atomic_load_n(list, __ATOMIC_ACQUIRE);
      while (entry_number != CC_UNMAPPED_ENTRY) {
         clockcache_entry *entry = &map->entry[entry_number];
         if (clockcache_entry_key(entry) == key) {
            return entry_number;
         }
         entry_number = __atomic_load_n(&entry->map_next, __ATOMIC_ACQUIRE);
      }
   } while (__atomic_load_n(&overflow->removals, __ATOMIC_ACQUIRE) != removals);
   return CC_UNMAPPED_ENTRY;
}

/*
 * The slot can be the home of one page and the second slot of another, and
 * those can have different locks.
 */
static bool32
clockcache_map_claim_slot(clockcache_map *map, uint64 slot_no, uint32 new_slot)
{
   uint32 *slot  = &map->slot[slot_no];
   uint32  empty = CC_UNMAPPED_ENTRY;
   return __atomic_load_n(slot, __ATOMIC_RELAXED) == empty
          && __atomic_compare_exchange_n(
             slot, &empty, new_slot, FALSE, __ATOMIC_RELEASE, __ATOMIC_RELAXED);
}

/* No other thread changes a slot which holds our entry. */
static bool32
clockcache_map_release_slot(clockcache_map *map,
                            uint64          slot_no,
                            uint32          old_slot)
{
   uint32 *slot = &map->slot[slot_no];
   if (__atomic_load_n(slot, __ATOMIC_RELAXED) != old_slot) {
      return FALSE;
   }
   __atomic_store_n(slot, CC_UNMAPPED_ENTRY, __ATOMIC_RELEASE);
   return TRUE;
}

MIGHT_SPIN bool32
clockcache_map_insert(clockcache_map *map, uint64 key, uint32 entry_number)
{
   clockcache_map_overflow *overflow = clockcache_map_get_overflow(map, key);
   clockcache_entry        *entry    = &map->entry[entry_number];
   uint32 new_slot = entry_number ^ clockcache_map_tag(map, key);

   debug_assert(entry_number < map->num_entries);
   debug_assert(clockcache_entry_key(entry) == CC_UNMAPPED_KEY);

   platform_spin_lock(&overflow->lock);
   bool32 absent = clockcache_map_lookup_away(map, key) == CC_UNMAPPED_ENTRY;
   if (absent) {
      /*
       * Do not set the entry's key before we know that key is absent. Another
       * thread's lookup can still come to our entry, through a slot or a link
       * which it read when the entry held another page. If it looks for key,
       * and key is mapped to another entry, it must not find it here.
       */
      clockcache_entry_set_key(entry, key);
      if (!clockcache_map_claim_slot(
             map, clockcache_map_home(map, key), new_slot)
          && !clockcache_map_claim_slot(
             map, clockcache_map_second(map, key), new_slot))
      {
         uint32 *list = clockcache_map_get_list(map, key);
         __atomic_store_n(&entry->map_next,
                          __atomic_load_n(list, __ATOMIC_RELAXED),
                          __ATOMIC_RELEASE);
         __atomic_store_n(list, entry_number, __ATOMIC_RELEASE);
      }
   }
   platform_spin_unlock(&overflow->lock);
   return absent;
}

MIGHT_SPIN static void
clockcache_map_remove_from_list(clockcache_map *map,
                                uint64          key,
                                uint32          entry_number)
{
   clockcache_map_overflow *overflow = clockcache_map_get_overflow(map, key);
   platform_spin_lock(&overflow->lock);
   uint32 *link = clockcache_map_get_list(map, key);
   uint32  next;
   while ((next = __atomic_load_n(link, __ATOMIC_RELAXED)) != entry_number) {
      platform_assert(next != CC_UNMAPPED_ENTRY,
                      "entry %u with key 0x%lx is not in the map",
                      entry_number,
                      key);
      link = &map->entry[next].map_next;
   }
   next = __atomic_load_n(&map->entry[entry_number].map_next, __ATOMIC_RELAXED);
   __atomic_store_n(link, next, __ATOMIC_RELEASE);
   __atomic_store_n(
      &overflow->removals, overflow->removals + 1, __ATOMIC_RELEASE);
   platform_spin_unlock(&overflow->lock);
}

MIGHT_SPIN void
clockcache_map_remove(clockcache_map *map, uint64 key, uint32 entry_number)
{
   clockcache_entry *entry    = &map->entry[entry_number];
   uint32            old_slot = entry_number ^ clockcache_map_tag(map, key);
   debug_assert(clockcache_entry_key(entry) == key);
   if (!clockcache_map_release_slot(
          map, clockcache_map_home(map, key), old_slot)
       && !clockcache_map_release_slot(
          map, clockcache_map_second(map, key), old_slot))
   {
      clockcache_map_remove_from_list(map, key, entry_number);
   }
   clockcache_entry_set_key(entry, CC_UNMAPPED_KEY);
}

bool32
clockcache_map_is_empty(const clockcache_map *map)
{
   for (uint64 i = 0; i < map->num_slots; i++) {
      if (map->slot[i] != CC_UNMAPPED_ENTRY) {
         return FALSE;
      }
   }
   for (uint64 i = 0; i < map->num_slots / CC_MAP_SLOTS_PER_LOCK; i++) {
      for (uint64 j = 0; j < CC_MAP_LISTS_PER_LOCK; j++) {
         if (map->overflow[i].first[j] != CC_UNMAPPED_ENTRY) {
            return FALSE;
         }
      }
   }
   return TRUE;
}

/* The smallest n such that x < 2^n */
static uint32
clockcache_map_num_bits(uint64 x)
{
   return x == 0 ? 0 : 64 - __builtin_clzll(x);
}

static uint32
clockcache_map_log_num_slots(uint32 num_entries, uint64 keys_per_page)
{
   uint64 min_slots = num_entries * keys_per_page * CC_MAP_MIN_SLOTS_PER_ENTRY;
   return MAX(clockcache_map_num_bits(min_slots - 1), CC_MAP_LOG_EXTENT_PAGES);
}

uint64
clockcache_map_num_bytes(uint32 num_entries, uint64 keys_per_page)
{
   uint64 num_slots =
      1ULL << clockcache_map_log_num_slots(num_entries, keys_per_page);
   return num_slots * sizeof(uint32)
          + num_slots / CC_MAP_SLOTS_PER_LOCK * sizeof(clockcache_map_overflow);
}

platform_status
clockcache_map_init(clockcache_map   *map,
                    clockcache_entry *entry,
                    uint32            num_entries,
                    uint64            keys_per_page)
{
   // With this many bits for the entry number, an empty slot gives a number
   // which is too large, whatever the tag is.
   uint32 entry_bits = clockcache_map_num_bits(num_entries);
   platform_assert(num_entries > 0);

   ZERO_CONTENTS(map);
   map->entry       = entry;
   map->num_entries = num_entries;
   map->tag_mask    = (uint32)(~0ULL << entry_bits);
   map->log_num_slots =
      clockcache_map_log_num_slots(num_entries, keys_per_page);
   map->num_slots = 1ULL << map->log_num_slots;
   map->slot_mask = map->num_slots - 1;
   map->top_shift = 64 - map->log_num_slots;

   platform_status rc = platform_buffer_init(
      &map->slot_bh, map->num_slots * sizeof(map->slot[0]));
   if (!SUCCESS(rc)) {
      return rc;
   }
   uint64 num_locks = map->num_slots / CC_MAP_SLOTS_PER_LOCK;
   rc               = platform_buffer_init(&map->overflow_bh,
                             num_locks * sizeof(map->overflow[0]));
   if (!SUCCESS(rc)) {
      platform_status deinit_rc = platform_buffer_deinit(&map->slot_bh);
      platform_assert_status_ok(deinit_rc);
      return rc;
   }
   map->slot     = platform_buffer_getaddr(&map->slot_bh);
   map->overflow = platform_buffer_getaddr(&map->overflow_bh);
   _Static_assert(CC_UNMAPPED_ENTRY == UINT32_MAX, "memset with 0xff");
   memset(map->slot, 0xff, map->num_slots * sizeof(map->slot[0]));
   for (uint64 i = 0; i < num_locks; i++) {
      platform_status lock_rc = platform_spinlock_init(&map->overflow[i].lock);
      platform_assert_status_ok(lock_rc);
      map->overflow[i].removals = 0;
      memset(map->overflow[i].first, 0xff, sizeof(map->overflow[i].first));
   }
   return STATUS_OK;
}

void
clockcache_map_deinit(clockcache_map *map)
{
   if (map->slot == NULL) {
      return;
   }
   for (uint64 i = 0; i < map->num_slots / CC_MAP_SLOTS_PER_LOCK; i++) {
      platform_spinlock_destroy(&map->overflow[i].lock);
   }
   platform_status rc = platform_buffer_deinit(&map->overflow_bh);
   platform_assert_status_ok(rc);
   rc = platform_buffer_deinit(&map->slot_bh);
   platform_assert_status_ok(rc);
   map->slot = NULL;
}

void
clockcache_map_detach(const clockcache_map *map)
{
   platform_buffer_detach(&map->overflow_bh);
   platform_buffer_detach(&map->slot_bh);
}
