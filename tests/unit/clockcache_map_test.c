// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * clockcache_map_test.c --
 *
 *     Tests the map from keys to cache entries, without a cache.
 */

#include "clockcache_map.h"
#include "platform_threads.h"
#include "platform_units.h"
#include "../functional/random.h"
#include "ctest.h" // This is required for all test-case files.
#include "unit_tests.h"
#include "poison.h"

#define EXTENT_PAGES 32
#define NUM_ENTRIES  64
#define NUM_PAGES    128

CTEST_DATA(clockcache_map)
{
   platform_heap_id hid;
   clockcache_entry entry[NUM_ENTRIES];
   clockcache_map   map;
   // Pages which compete for few slots
   uint64 key[NUM_PAGES];
};

/* The key of a page, if each page has one key */
static uint64
page_key(uint32 disk_no, uint64 page_no)
{
   return ((uint64)clockcache_map_disk_id(disk_no) << CC_DISK_ID_SHIFT)
          | page_no;
}

static void
init_entries(clockcache_entry *entry, uint32 num_entries)
{
   memset(entry, 0, num_entries * sizeof(*entry));
   for (uint32 i = 0; i < num_entries; i++) {
      clockcache_entry_set_key(&entry[i], CC_UNMAPPED_KEY);
   }
}

CTEST_SETUP(clockcache_map)
{
   ASSERT_EQUAL(0, platform_register_thread());
   ASSERT_TRUE(SUCCESS(platform_heap_create(
      platform_get_module_id(), 16 * MiB, FALSE, &data->hid)));
   init_entries(data->entry, NUM_ENTRIES);
   ASSERT_TRUE(
      SUCCESS(clockcache_map_init(&data->map, data->entry, NUM_ENTRIES, 1)));

   /*
    * A page's two slots are a multiple of 32 slots apart. So the pages whose
    * home is 3 modulo 128 share one slot in 32, and one list in 16.
    */
   uint64 num_pages = 0;
   for (uint64 page_no = 0; num_pages < NUM_PAGES; page_no++) {
      uint64 key = page_key(1, page_no);
      if (clockcache_map_home(&data->map, key) % 128 == 3) {
         data->key[num_pages++] = key;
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
         uint64 key   = page_key(1, window * num_slots + i);
         uint64 home  = clockcache_map_home(&data->map, key);
         uint64 first = key / EXTENT_PAGES * EXTENT_PAGES;
         ASSERT_TRUE(home < num_slots);
         ASSERT_FALSE(used[home]);
         used[home] = TRUE;
         ASSERT_EQUAL(clockcache_map_home(&data->map, first) / EXTENT_PAGES,
                      home / EXTENT_PAGES);
      }
   }
   platform_free(data->hid, used);
}

/* No page has the id of a key which is not in the map. */
CTEST2(clockcache_map, test_disk_ids_are_unique)
{
   static bool32 used[CC_NUM_DISK_IDS];
   memset(used, 0, sizeof(used));
   used[CC_NO_DISK_ID]                       = TRUE;
   used[CC_UNMAPPED_KEY >> CC_DISK_ID_SHIFT] = TRUE;
   for (uint32 disk_no = 1; disk_no <= CC_MAX_DISKS; disk_no++) {
      uint32 id = clockcache_map_disk_id(disk_no);
      ASSERT_TRUE(id < CC_NUM_DISK_IDS);
      ASSERT_FALSE(used[id]);
      used[id] = TRUE;
   }
}

/* The first pages of up to 16 disks have unique homes. */
CTEST2(clockcache_map, test_homes_on_several_disks)
{
   uint64  num_slots = data->map.num_slots;
   bool32 *used      = TYPED_ARRAY_MALLOC(data->hid, used, num_slots);
   ASSERT_NOT_NULL(used);
   for (uint32 num_disks = 1; num_disks <= 16; num_disks *= 2) {
      memset(used, 0, num_slots * sizeof(*used));
      for (uint32 disk_no = 1; disk_no <= num_disks; disk_no++) {
         for (uint64 i = 0; i < num_slots / num_disks; i++) {
            uint64 home = clockcache_map_home(&data->map, page_key(disk_no, i));
            ASSERT_TRUE(home < num_slots);
            ASSERT_FALSE(used[home]);
            used[home] = TRUE;
         }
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
      uint64 key  = data->key[page];
      if (entry_of[page] != CC_UNMAPPED_ENTRY && step % 2 == 0) {
         clockcache_map_remove(&data->map, key, entry_of[page]);
         free_entry[num_free++] = entry_of[page];
         entry_of[page]         = CC_UNMAPPED_ENTRY;
      } else if (num_free > 0) {
         uint32 entry_number = free_entry[num_free - 1];
         bool32 absent       = entry_of[page] == CC_UNMAPPED_ENTRY;
         ASSERT_EQUAL(absent,
                      clockcache_map_insert(&data->map, key, entry_number));
         if (absent) {
            entry_of[page] = entry_number;
            num_free--;
         }
      }
      uint64 in_table = count_pages_in_table(&data->map);
      max_overflow    = MAX(max_overflow, NUM_ENTRIES - num_free - in_table);
      for (uint64 i = 0; i < NUM_PAGES; i++) {
         ASSERT_EQUAL(entry_of[i],
                      clockcache_map_lookup(&data->map, data->key[i]));
      }
      ASSERT_EQUAL(num_free == NUM_ENTRIES,
                   clockcache_map_is_empty(&data->map));
   }
   ASSERT_TRUE(max_overflow > NUM_ENTRIES / 2);

   for (uint64 i = 0; i < NUM_PAGES; i++) {
      if (entry_of[i] != CC_UNMAPPED_ENTRY) {
         clockcache_map_remove(&data->map, data->key[i], entry_of[i]);
      }
   }
   ASSERT_TRUE(clockcache_map_is_empty(&data->map));
}

/*
 * Fill maps of several sizes with an extent, and with pages far away. Do it for
 * pages with one key and with two.
 */
CTEST2(clockcache_map, test_sizes)
{
   uint32 sizes[] = {1, 2, 3, 31, 33, 42, 43, 63, NUM_ENTRIES};
   for (uint64 i = 0; i < 2 * ARRAY_SIZE(sizes); i++) {
      uint32         size          = sizes[i / 2];
      uint64         keys_per_page = 1 + i % 2;
      uint64         num_keys      = size * keys_per_page;
      clockcache_map map;
      ASSERT_TRUE(
         SUCCESS(clockcache_map_init(&map, data->entry, size, keys_per_page)));
      // 6 to 12 slots of 5 bytes for each key, but at least 32 slots
      uint64 num_bytes = clockcache_map_num_bytes(size, keys_per_page);
      ASSERT_TRUE(num_bytes >= 30 * num_keys);
      ASSERT_TRUE(num_bytes <= MAX(60 * num_keys, 160));
      for (uint64 step = keys_per_page; step <= 1ULL << 40; step <<= 10) {
         for (uint32 j = 0; j < size; j++) {
            ASSERT_TRUE(clockcache_map_insert(&map, page_key(3, j * step), j));
         }
         for (uint32 j = 0; j < size; j++) {
            ASSERT_EQUAL(j, clockcache_map_lookup(&map, page_key(3, j * step)));
         }
         for (uint32 j = 0; j < size; j++) {
            clockcache_map_remove(&map, page_key(3, j * step), j);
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
      uint64 key    = page_key(1 + disk, extent * EXTENT_PAGES);
      if (clockcache_map_lookup(map, key) == CC_UNMAPPED_ENTRY) {
         for (uint64 i = 0; i < EXTENT_PAGES; i++) {
            ASSERT_TRUE(clockcache_map_insert(map, key + i, num_mapped++));
         }
      }
   }
   uint64 count = map->num_entries - count_pages_in_table(map);
   for (uint32 i = 0; i < map->num_entries; i++) {
      clockcache_map_remove(map, clockcache_entry_key(&map->entry[i]), i);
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
   ASSERT_TRUE(SUCCESS(clockcache_map_init(&map, entry, num_entries, 1)));

   // One disk with more data than fits into the cache
   ASSERT_EQUAL(0, count_pages_in_lists(&map, 1, num_extents * 8));
   ASSERT_TRUE(count_pages_in_lists(&map, 1, num_extents * 32)
               < num_entries / 50);
   ASSERT_TRUE(count_pages_in_lists(&map, 1, num_extents * 1000)
               < num_entries / 50);
   for (uint64 num_disks = 2; num_disks <= 16; num_disks++) {
      // Together, the disks have 4 times as much data as fits into the cache.
      ASSERT_EQUAL(
         0, count_pages_in_lists(&map, num_disks, num_extents * 4 / num_disks));
      // Each of them has 8 times as much.
      ASSERT_TRUE(count_pages_in_lists(&map, num_disks, num_extents * 8)
                  < num_entries / 50);
   }
   ASSERT_TRUE(clockcache_map_is_empty(&map));
   clockcache_map_deinit(&map);
   platform_free(data->hid, entry);
}

/* On large disks, a page's home and tag do not identify it. */
CTEST2(clockcache_map, test_large_and_invalid_keys)
{
   clockcache_map *map = &data->map;
   uint64          key = data->key[5];
   uint64          far = key + (1ULL << 32);
   ASSERT_EQUAL(clockcache_map_home(map, key), clockcache_map_home(map, far));
   ASSERT_EQUAL(clockcache_map_tag(map, key), clockcache_map_tag(map, far));

   ASSERT_TRUE(clockcache_map_insert(map, key, 7));
   ASSERT_EQUAL(CC_UNMAPPED_ENTRY, clockcache_map_lookup(map, far));
   ASSERT_TRUE(clockcache_map_insert(map, far, 8));
   ASSERT_FALSE(clockcache_map_insert(map, key, 9));
   ASSERT_FALSE(clockcache_map_insert(map, far, 9));
   ASSERT_EQUAL(7, clockcache_map_lookup(map, key));
   ASSERT_EQUAL(8, clockcache_map_lookup(map, far));
   clockcache_map_remove(map, key, 7);
   ASSERT_EQUAL(CC_UNMAPPED_ENTRY, clockcache_map_lookup(map, key));
   ASSERT_EQUAL(8, clockcache_map_lookup(map, far));

   uint64 invalid[] = {far + 1, far ^ (1ULL << 63), 0, 1, CC_UNMAPPED_KEY};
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
   const uint64   *key;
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
   uint64 key = t->key[page];
   t->num_lost += clockcache_map_lookup(t->map, key) != entry_number;
   uint32 owner = __atomic_exchange_n(&t->owner[page], 0, __ATOMIC_RELAXED);
   t->num_shared += owner != t->index + 1;
   clockcache_map_remove(t->map, key, entry_number);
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
      } else if (clockcache_map_insert(t->map, t->key[page], own_first + own)) {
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
            clockcache_map_lookup(t->map, t->key[page]) != page;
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
         &data->map, data->key[NUM_FIXED_PAGES + i], NUM_FIXED_PAGES + i));
   }
   for (uint32 i = 0; i < NUM_FIXED_PAGES; i++) {
      ASSERT_TRUE(clockcache_map_insert(&data->map, data->key[i], i));
   }
   for (uint32 i = 0; i < NUM_ENTRIES - NUM_FIXED_PAGES; i++) {
      clockcache_map_remove(
         &data->map, data->key[NUM_FIXED_PAGES + i], NUM_FIXED_PAGES + i);
   }

   for (uint32 i = 0; i < NUM_THREADS; i++) {
      threads[i] = (map_test_thread){
         .map = &data->map, .key = data->key, .owner = owner, .index = i};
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
      clockcache_map_remove(&data->map, data->key[i], i);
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
   uint64          key;
   uint32          entry_number;
   uint64          num_wrong;
} map_test_reader;

static void
map_test_read(void *arg)
{
   map_test_reader *t = arg;
   for (uint64 i = 0; i < NUM_READS; i++) {
      uint32 found = clockcache_map_lookup(t->map, t->key);
      t->num_wrong += found != t->entry_number;
   }
}

CTEST2(clockcache_map, test_lookup_passes_reused_entry)
{
   clockcache_map *map       = &data->map;
   uint32          fixed     = NUM_ENTRIES - 2;
   uint32          reused    = NUM_ENTRIES - 1;
   uint64          key       = data->key[fixed];
   uint64          in_front  = UINT64_MAX; // goes into the list of key
   uint64          elsewhere = UINT64_MAX; // goes into another list
   for (uint32 i = 0; i <= fixed; i++) {
      ASSERT_TRUE(clockcache_map_insert(map, data->key[i], i));
   }
   uint64 in_table = count_pages_in_table(map);
   for (uint64 i = NUM_ENTRIES; i < NUM_PAGES; i++) {
      ASSERT_TRUE(clockcache_map_insert(map, data->key[i], reused));
      if (count_pages_in_table(map) == in_table) {
         if (map->entry[reused].map_next == fixed) {
            in_front = data->key[i];
         } else {
            elsewhere = data->key[i];
         }
      }
      clockcache_map_remove(map, data->key[i], reused);
   }
   ASSERT_NOT_EQUAL_U(UINT64_MAX, in_front);
   ASSERT_NOT_EQUAL_U(UINT64_MAX, elsewhere);

   map_test_reader readers[NUM_THREADS - 1];
   for (uint32 i = 0; i < ARRAY_SIZE(readers); i++) {
      readers[i] =
         (map_test_reader){.map = map, .key = key, .entry_number = fixed};
      ASSERT_TRUE(SUCCESS(platform_thread_create(
         &readers[i].thread, FALSE, map_test_read, &readers[i], data->hid)));
   }
   uint64 num_wrong = 0;
   for (uint64 i = 0; i < NUM_READS / 4; i++) {
      num_wrong += !clockcache_map_insert(map, in_front, reused);
      clockcache_map_remove(map, in_front, reused);
      num_wrong += clockcache_map_insert(map, key, reused);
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
      clockcache_map_remove(map, data->key[i], i);
   }
   ASSERT_TRUE(clockcache_map_is_empty(map));
}
