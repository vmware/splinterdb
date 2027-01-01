// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * clockcache_map_test.c --
 *
 *     Tests the map from disk addresses to cache entries, without a cache.
 */

#include "clockcache_map.h"
#include "platform_threads.h"
#include "platform_units.h"
#include "../functional/random.h"
#include "ctest.h" // This is required for all test-case files.
#include "unit_tests.h"
#include "poison.h"

#define PAGE_SIZE    4096ULL
#define EXTENT_PAGES 32
#define NUM_ENTRIES  64
#define NUM_PAGES    128

CTEST_DATA(clockcache_map)
{
   platform_heap_id hid;
   clockcache_entry entry[NUM_ENTRIES];
   clockcache_map   map;
   // Pages which compete for few slots
   uint64 addr[NUM_PAGES];
};

static void
init_entries(clockcache_entry *entry, uint32 num_entries)
{
   memset(entry, 0, num_entries * sizeof(*entry));
   for (uint32 i = 0; i < num_entries; i++) {
      clockcache_entry_set_addr(&entry[i], CC_UNMAPPED_ADDR);
   }
}

CTEST_SETUP(clockcache_map)
{
   ASSERT_EQUAL(0, platform_register_thread());
   ASSERT_TRUE(SUCCESS(platform_heap_create(
      platform_get_module_id(), 16 * MiB, FALSE, &data->hid)));
   init_entries(data->entry, NUM_ENTRIES);
   ASSERT_TRUE(SUCCESS(
      clockcache_map_init(&data->map, data->entry, NUM_ENTRIES, PAGE_SIZE)));

   /*
    * A page's two slots are a multiple of 32 slots apart. So the pages whose
    * home is 3 modulo 128 share one slot in 32, and one list in 16.
    */
   uint64 num_pages = 0;
   for (uint64 page_no = 0; num_pages < NUM_PAGES; page_no++) {
      if (clockcache_map_home(&data->map, page_no * PAGE_SIZE) % 128 == 3) {
         data->addr[num_pages++] = page_no * PAGE_SIZE;
      }
   }
   // So when all entries are used, most of them are in a few long lists.
   ASSERT_EQUAL(512, data->map.num_slots);
}

CTEST_TEARDOWN(clockcache_map)
{
   clockcache_map_deinit(&data->map);
   platform_heap_destroy(&data->hid);
   platform_deregister_thread();
}

static uint64
count_pages_in_table(const clockcache_map *map)
{
   uint64 count = 0;
   for (uint64 i = 0; i < map->num_slots; i++) {
      count += map->slot[i] != CC_UNMAPPED_ENTRY;
   }
   return count;
}

/* Within a window, homes are unique, and extents stay together. */
CTEST2(clockcache_map, test_homes_in_a_window)
{
   uint64  num_slots = data->map.num_slots;
   bool32 *used      = TYPED_ARRAY_MALLOC(data->hid, used, num_slots);
   ASSERT_NOT_NULL(used);
   for (uint64 window = 0; window < 100; window += 33) {
      memset(used, 0, num_slots * sizeof(*used));
      for (uint64 i = 0; i < num_slots; i++) {
         uint64 page_no = window * num_slots + i;
         uint64 home    = clockcache_map_home(&data->map, page_no * PAGE_SIZE);
         uint64 first   = page_no / EXTENT_PAGES * EXTENT_PAGES;
         ASSERT_TRUE(home < num_slots);
         ASSERT_FALSE(used[home]);
         used[home] = TRUE;
         ASSERT_EQUAL(clockcache_map_home(&data->map, first * PAGE_SIZE)
                         / EXTENT_PAGES,
                      home / EXTENT_PAGES);
      }
   }
   platform_free(data->hid, used);
}

/* Compare the map with an array, while most pages are in overflow lists. */
CTEST2(clockcache_map, test_random_operations)
{
   uint32 entry_of[NUM_PAGES];
   uint32 free_entry[NUM_ENTRIES];
   uint32 num_free     = NUM_ENTRIES;
   uint64 max_overflow = 0;
   memset(entry_of, 0xff, sizeof(entry_of));
   for (uint32 i = 0; i < NUM_ENTRIES; i++) {
      free_entry[i] = i;
   }
   random_state rng;
   random_init(&rng, 42, 0);

   for (uint64 step = 0; step < 20000; step++) {
      uint64 page = random_next_uint64(&rng) % NUM_PAGES;
      uint64 addr = data->addr[page];
      if (entry_of[page] != CC_UNMAPPED_ENTRY && step % 2 == 0) {
         clockcache_map_remove(&data->map, addr, entry_of[page]);
         free_entry[num_free++] = entry_of[page];
         entry_of[page]         = CC_UNMAPPED_ENTRY;
      } else if (num_free > 0) {
         uint32 entry_number = free_entry[num_free - 1];
         bool32 absent       = entry_of[page] == CC_UNMAPPED_ENTRY;
         ASSERT_EQUAL(absent,
                      clockcache_map_insert(&data->map, addr, entry_number));
         if (absent) {
            entry_of[page] = entry_number;
            num_free--;
         }
      }
      uint64 in_table = count_pages_in_table(&data->map);
      max_overflow    = MAX(max_overflow, NUM_ENTRIES - num_free - in_table);
      for (uint64 i = 0; i < NUM_PAGES; i++) {
         ASSERT_EQUAL(entry_of[i],
                      clockcache_map_lookup(&data->map, data->addr[i]));
      }
      ASSERT_EQUAL(num_free == NUM_ENTRIES,
                   clockcache_map_is_empty(&data->map));
   }
   ASSERT_TRUE(max_overflow > NUM_ENTRIES / 2);

   for (uint64 i = 0; i < NUM_PAGES; i++) {
      if (entry_of[i] != CC_UNMAPPED_ENTRY) {
         clockcache_map_remove(&data->map, data->addr[i], entry_of[i]);
      }
   }
   ASSERT_TRUE(clockcache_map_is_empty(&data->map));
}

/* Fill maps of several sizes with an extent, and with pages far away. */
CTEST2(clockcache_map, test_sizes)
{
   uint32 sizes[] = {1, 2, 3, 31, 33, 42, 43, 63, NUM_ENTRIES};
   for (uint64 i = 0; i < ARRAY_SIZE(sizes); i++) {
      uint32         size = sizes[i];
      clockcache_map map;
      ASSERT_TRUE(
         SUCCESS(clockcache_map_init(&map, data->entry, size, PAGE_SIZE)));
      // 6 to 12 slots of 5 bytes for each entry, but at least 32 slots
      ASSERT_TRUE(clockcache_map_num_bytes(size) >= 30 * size);
      ASSERT_TRUE(clockcache_map_num_bytes(size) <= MAX(60 * size, 160));
      for (uint64 step = 1; step <= 1ULL << 40; step <<= 10) {
         for (uint32 j = 0; j < size; j++) {
            ASSERT_TRUE(clockcache_map_insert(&map, j * step * PAGE_SIZE, j));
         }
         for (uint32 j = 0; j < size; j++) {
            ASSERT_EQUAL(j, clockcache_map_lookup(&map, j * step * PAGE_SIZE));
         }
         for (uint32 j = 0; j < size; j++) {
            clockcache_map_remove(&map, j * step * PAGE_SIZE, j);
         }
         ASSERT_TRUE(clockcache_map_is_empty(&map));
      }
      clockcache_map_deinit(&map);
   }
}

/*
 * Fill the map with random extents of several disks, whose data begins at the
 * start of each disk. Return the number of pages which end up in lists.
 */
static uint64
count_pages_in_lists(clockcache_map *map,
                     uint64          num_disks,
                     uint64          extents_per_disk)
{
   random_state rng;
   random_init(&rng, num_disks, 0);
   for (uint32 num_mapped = 0; num_mapped < map->num_entries;) {
      uint64 disk   = random_next_uint64(&rng) % num_disks;
      uint64 extent = random_next_uint64(&rng) % extents_per_disk;
      uint64 addr   = (disk << 48) + extent * EXTENT_PAGES * PAGE_SIZE;
      if (clockcache_map_lookup(map, addr) == CC_UNMAPPED_ENTRY) {
         for (uint64 i = 0; i < EXTENT_PAGES; i++) {
            ASSERT_TRUE(
               clockcache_map_insert(map, addr + i * PAGE_SIZE, num_mapped++));
         }
      }
   }
   uint64 count = map->num_entries - count_pages_in_table(map);
   for (uint32 i = 0; i < map->num_entries; i++) {
      clockcache_map_remove(map, clockcache_entry_addr(&map->entry[i]), i);
   }
   return count;
}

/* It takes longer to find a page which is in a list, so there must be few. */
CTEST2(clockcache_map, test_few_pages_in_lists)
{
   uint32            num_entries = 4096;
   uint64            num_extents = num_entries / EXTENT_PAGES;
   clockcache_entry *entry = TYPED_ARRAY_MALLOC(data->hid, entry, num_entries);
   ASSERT_NOT_NULL(entry);
   init_entries(entry, num_entries);
   clockcache_map map;
   ASSERT_TRUE(
      SUCCESS(clockcache_map_init(&map, entry, num_entries, PAGE_SIZE)));

   // One disk with more data than fits into the cache
   ASSERT_EQUAL(0, count_pages_in_lists(&map, 1, num_extents * 8));
   ASSERT_TRUE(count_pages_in_lists(&map, 1, num_extents * 32)
               < num_entries / 50);
   ASSERT_TRUE(count_pages_in_lists(&map, 1, num_extents * 1000)
               < num_entries / 50);
   // All data of several disks is in the cache, and has the same few homes.
   for (uint64 num_disks = 2; num_disks <= 16; num_disks *= 2) {
      uint64 num_in_lists =
         count_pages_in_lists(&map, num_disks, num_extents / num_disks);
      ASSERT_TRUE(num_in_lists < num_entries / 10);
   }
   ASSERT_TRUE(clockcache_map_is_empty(&map));
   clockcache_map_deinit(&map);
   platform_free(data->hid, entry);
}

/* On large disks, a page's home and tag do not identify it. */
CTEST2(clockcache_map, test_large_and_invalid_addresses)
{
   clockcache_map *map  = &data->map;
   uint64          addr = data->addr[5];
   uint64          far  = addr + (1ULL << 32) * PAGE_SIZE;
   ASSERT_EQUAL(clockcache_map_home(map, addr), clockcache_map_home(map, far));
   ASSERT_EQUAL(clockcache_map_tag(map, addr), clockcache_map_tag(map, far));

   ASSERT_TRUE(clockcache_map_insert(map, addr, 7));
   ASSERT_EQUAL(CC_UNMAPPED_ENTRY, clockcache_map_lookup(map, far));
   ASSERT_TRUE(clockcache_map_insert(map, far, 8));
   ASSERT_FALSE(clockcache_map_insert(map, addr, 9));
   ASSERT_FALSE(clockcache_map_insert(map, far, 9));
   ASSERT_EQUAL(7, clockcache_map_lookup(map, addr));
   ASSERT_EQUAL(8, clockcache_map_lookup(map, far));
   clockcache_map_remove(map, addr, 7);
   ASSERT_EQUAL(CC_UNMAPPED_ENTRY, clockcache_map_lookup(map, addr));
   ASSERT_EQUAL(8, clockcache_map_lookup(map, far));

   uint64 invalid[] = {far + 1, far + PAGE_SIZE - 1, UINT64_MAX, 1};
   for (uint64 i = 0; i < ARRAY_SIZE(invalid); i++) {
      ASSERT_EQUAL(CC_UNMAPPED_ENTRY, clockcache_map_lookup(map, invalid[i]));
   }
   clockcache_map_remove(map, far, 8);
   ASSERT_TRUE(clockcache_map_is_empty(map));
}

/*
 * Each thread maps pages to its own entries. A page which a thread mapped is
 * its own until it removes it. The first pages are always in the map, and all
 * threads must find them there, whatever happens to the others.
 */
#define NUM_THREADS     4
#define NUM_FIXED_PAGES 24
#define OWN_ENTRIES     ((NUM_ENTRIES - NUM_FIXED_PAGES) / NUM_THREADS)

typedef struct {
   platform_thread thread;
   clockcache_map *map;
   const uint64   *addr;
   uint32         *owner; // of each page: thread index + 1, or 0
   uint32          index;
   uint64          num_mapped;
   uint64          num_refused;
   uint64          num_lost;       // own pages found nowhere or elsewhere
   uint64          num_lost_fixed; // the same for the fixed pages
   uint64          num_shared;     // pages which had two owners
} map_test_thread;

static void
map_test_unmap(map_test_thread *t, uint64 page, uint32 entry_number)
{
   uint64 addr = t->addr[page];
   t->num_lost += clockcache_map_lookup(t->map, addr) != entry_number;
   uint32 owner = __atomic_exchange_n(&t->owner[page], 0, __ATOMIC_RELAXED);
   t->num_shared += owner != t->index + 1;
   clockcache_map_remove(t->map, addr, entry_number);
}

static void
map_test_run(void *arg)
{
   map_test_thread *t         = arg;
   uint32           own_first = NUM_FIXED_PAGES + t->index * OWN_ENTRIES;
   uint64           own_page[OWN_ENTRIES];
   random_state     rng;
   memset(own_page, 0xff, sizeof(own_page));
   random_init(&rng, 17, (uint64)t->index << 32);

   for (uint64 step = 0; step < 200000; step++) {
      uint32 own  = random_next_uint64(&rng) % OWN_ENTRIES;
      uint64 page = NUM_FIXED_PAGES
                    + random_next_uint64(&rng) % (NUM_PAGES - NUM_FIXED_PAGES);
      if (own_page[own] != UINT64_MAX) {
         map_test_unmap(t, own_page[own], own_first + own);
         own_page[own] = UINT64_MAX;
      } else if (clockcache_map_insert(t->map, t->addr[page], own_first + own))
      {
         uint32 owner = __atomic_exchange_n(
            &t->owner[page], t->index + 1, __ATOMIC_RELAXED);
         t->num_shared += owner != 0;
         own_page[own] = page;
         t->num_mapped++;
      } else {
         t->num_refused++;
      }
      for (page = step % 4; page < NUM_FIXED_PAGES; page += 4) {
         t->num_lost_fixed +=
            clockcache_map_lookup(t->map, t->addr[page]) != page;
      }
   }
   for (uint32 own = 0; own < OWN_ENTRIES; own++) {
      if (own_page[own] != UINT64_MAX) {
         map_test_unmap(t, own_page[own], own_first + own);
      }
   }
}

CTEST2(clockcache_map, test_concurrent_operations)
{
   uint32          owner[NUM_PAGES] = {0};
   map_test_thread threads[NUM_THREADS];
   // Map the fixed pages last, so that they are in the lists.
   for (uint32 i = 0; i < NUM_ENTRIES - NUM_FIXED_PAGES; i++) {
      ASSERT_TRUE(clockcache_map_insert(
         &data->map, data->addr[NUM_FIXED_PAGES + i], NUM_FIXED_PAGES + i));
   }
   for (uint32 i = 0; i < NUM_FIXED_PAGES; i++) {
      ASSERT_TRUE(clockcache_map_insert(&data->map, data->addr[i], i));
   }
   for (uint32 i = 0; i < NUM_ENTRIES - NUM_FIXED_PAGES; i++) {
      clockcache_map_remove(
         &data->map, data->addr[NUM_FIXED_PAGES + i], NUM_FIXED_PAGES + i);
   }

   for (uint32 i = 0; i < NUM_THREADS; i++) {
      threads[i] = (map_test_thread){
         .map = &data->map, .addr = data->addr, .owner = owner, .index = i};
      ASSERT_TRUE(SUCCESS(platform_thread_create(
         &threads[i].thread, FALSE, map_test_run, &threads[i], data->hid)));
   }
   for (uint32 i = 0; i < NUM_THREADS; i++) {
      ASSERT_TRUE(SUCCESS(platform_thread_join(&threads[i].thread)));
   }
   for (uint32 i = 0; i < NUM_THREADS; i++) {
      ASSERT_EQUAL(0, threads[i].num_lost);
      ASSERT_EQUAL(0, threads[i].num_lost_fixed);
      ASSERT_EQUAL(0, threads[i].num_shared);
      ASSERT_TRUE(threads[i].num_mapped > 0 && threads[i].num_refused > 0);
   }
   for (uint32 i = 0; i < NUM_FIXED_PAGES; i++) {
      clockcache_map_remove(&data->map, data->addr[i], i);
   }
   ASSERT_TRUE(clockcache_map_is_empty(&data->map));
}

/*
 * A thread uses an entry for several pages in turn. At times, the entry is in
 * front of another page's entry in the same list. Threads which look up that
 * page then pass the thread's entry. They must always find the page's own
 * entry, although the other can move to another list while they are there, and
 * although the thread also tries to map the same page to it.
 */
#define NUM_READS 400000

typedef struct {
   platform_thread thread;
   clockcache_map *map;
   uint64          addr;
   uint32          entry_number;
   uint64          num_wrong;
} map_test_reader;

static void
map_test_read(void *arg)
{
   map_test_reader *t = arg;
   for (uint64 i = 0; i < NUM_READS; i++) {
      uint32 found = clockcache_map_lookup(t->map, t->addr);
      t->num_wrong += found != t->entry_number;
   }
}

CTEST2(clockcache_map, test_lookup_passes_reused_entry)
{
   clockcache_map *map       = &data->map;
   uint32          fixed     = NUM_ENTRIES - 2;
   uint32          reused    = NUM_ENTRIES - 1;
   uint64          addr      = data->addr[fixed];
   uint64          in_front  = UINT64_MAX; // goes into the list of addr
   uint64          elsewhere = UINT64_MAX; // goes into another list
   for (uint32 i = 0; i <= fixed; i++) {
      ASSERT_TRUE(clockcache_map_insert(map, data->addr[i], i));
   }
   uint64 in_table = count_pages_in_table(map);
   for (uint64 i = NUM_ENTRIES; i < NUM_PAGES; i++) {
      ASSERT_TRUE(clockcache_map_insert(map, data->addr[i], reused));
      if (count_pages_in_table(map) == in_table) {
         if (map->entry[reused].map_next == fixed) {
            in_front = data->addr[i];
         } else {
            elsewhere = data->addr[i];
         }
      }
      clockcache_map_remove(map, data->addr[i], reused);
   }
   ASSERT_NOT_EQUAL_U(UINT64_MAX, in_front);
   ASSERT_NOT_EQUAL_U(UINT64_MAX, elsewhere);

   map_test_reader readers[NUM_THREADS - 1];
   for (uint32 i = 0; i < ARRAY_SIZE(readers); i++) {
      readers[i] =
         (map_test_reader){.map = map, .addr = addr, .entry_number = fixed};
      ASSERT_TRUE(SUCCESS(platform_thread_create(
         &readers[i].thread, FALSE, map_test_read, &readers[i], data->hid)));
   }
   uint64 num_wrong = 0;
   for (uint64 i = 0; i < NUM_READS / 4; i++) {
      num_wrong += !clockcache_map_insert(map, in_front, reused);
      clockcache_map_remove(map, in_front, reused);
      num_wrong += clockcache_map_insert(map, addr, reused);
      num_wrong += !clockcache_map_insert(map, in_front, reused);
      clockcache_map_remove(map, in_front, reused);
      num_wrong += !clockcache_map_insert(map, elsewhere, reused);
      clockcache_map_remove(map, elsewhere, reused);
   }
   for (uint32 i = 0; i < ARRAY_SIZE(readers); i++) {
      ASSERT_TRUE(SUCCESS(platform_thread_join(&readers[i].thread)));
      num_wrong += readers[i].num_wrong;
   }
   ASSERT_EQUAL(0, num_wrong);
   for (uint32 i = 0; i <= fixed; i++) {
      clockcache_map_remove(map, data->addr[i], i);
   }
   ASSERT_TRUE(clockcache_map_is_empty(map));
}
