// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * cache_disks_test.c --
 *
 *     Tests of a clockcache with several disks. See docs/cache-disks.md.
 *
 *     All disks fill up from the start, so the same addresses are in use on
 * each of them. Every page says which disk it belongs on, so the tests notice
 * if one gets to the wrong place.
 */

#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.

#include "../config.h"
#include "../functional/random.h"
#include "clockcache.h"
#include "clockcache_map.h"
#include "platform_io.h"
#include "platform_sleep.h"
#include "platform_typed_alloc.h"
#include "platform_units.h"
#include "rc_allocator.h"
#include "splinterdb/data.h"
#include <unistd.h>
#include "poison.h"

#define PAGE_SIZE        IO_DEFAULT_PAGE_SIZE
#define EXTENT_SIZE      IO_DEFAULT_EXTENT_SIZE
#define PAGES_PER_EXTENT (EXTENT_SIZE / PAGE_SIZE)
#define WORDS_PER_PAGE   (PAGE_SIZE / sizeof(uint64))

#define MAX_TEST_EXTENTS 128

/****************************************
 * Disks
 ****************************************/

typedef struct test_disk {
   clockcache_disk  handle; // must be first
   uint64           number;
   io_config        io_cfg;
   allocator_config al_cfg;
   io_handle       *io;
   rc_allocator     al;

   uint64 num_extents;
   uint64 extent[MAX_TEST_EXTENTS];
   // What each page should contain. The lock on the page protects this.
   uint64 version[MAX_TEST_EXTENTS * PAGES_PER_EXTENT];
} test_disk;

static cache *
disk_cache(test_disk *disk)
{
   return &disk->handle.super;
}

static uint64
disk_num_pages(const test_disk *disk)
{
   return disk->num_extents * PAGES_PER_EXTENT;
}

static uint64
page_addr(const test_disk *disk, uint64 page_no)
{
   return disk->extent[page_no / PAGES_PER_EXTENT]
          + page_no % PAGES_PER_EXTENT * PAGE_SIZE;
}

static uint64
page_word(const test_disk *disk, uint64 page_no, uint64 version, uint64 word_no)
{
   return (disk->number << 56) + (version << 32) + (page_no << 12) + word_no;
}

static void
fill_page(const test_disk *disk, uint64 page_no, void *data)
{
   uint64 *word = data;
   for (uint64 i = 0; i < WORDS_PER_PAGE; i++) {
      word[i] = page_word(disk, page_no, disk->version[page_no], i);
   }
}

static void
check_page(const test_disk *disk, uint64 page_no, const void *data)
{
   const uint64 *word = data;
   for (uint64 i = 0; i < WORDS_PER_PAGE; i++) {
      uint64 expected = page_word(disk, page_no, disk->version[page_no], i);
      platform_assert(word[i] == expected,
                      "disk %lu page %lu word %lu: 0x%lx instead of 0x%lx",
                      disk->number,
                      page_no,
                      i,
                      word[i],
                      expected);
   }
}

static void
get_page(test_disk *disk, uint64 page_no, page_handle *page)
{
   platform_status rc = cache_get(
      disk_cache(disk), page_addr(disk, page_no), TRUE, PAGE_TYPE_MISC, page);
   platform_assert_status_ok(rc);
}

static void
read_page(test_disk *disk, uint64 page_no)
{
   page_handle page;
   get_page(disk, page_no, &page);
   check_page(disk, page_no, page_handle_data(&page));
   cache_unget(disk_cache(disk), &page);
}

/* Changes the page, unless another thread has claimed it. */
static void
write_page(test_disk *disk, uint64 page_no)
{
   cache      *cc = disk_cache(disk);
   page_handle page;
   get_page(disk, page_no, &page);
   if (cache_try_claim(cc, &page)) {
      cache_lock(cc, &page);
      check_page(disk, page_no, page_handle_data(&page));
      disk->version[page_no]++;
      fill_page(disk, page_no, page_handle_data(&page));
      cache_unlock(cc, &page);
      cache_unclaim(cc, &page);
   }
   cache_unget(cc, &page);
}

/* Writes all pages of an extent which has just been allocated. */
static void
write_new_extent(test_disk *disk, uint64 extent_no)
{
   cache *cc = disk_cache(disk);
   for (uint64 i = 0; i < PAGES_PER_EXTENT; i++) {
      uint64      page_no = extent_no * PAGES_PER_EXTENT + i;
      page_handle page;
      cache_alloc(cc, page_addr(disk, page_no), PAGE_TYPE_MISC, &page);
      disk->version[page_no]++;
      fill_page(disk, page_no, page_handle_data(&page));
      cache_unlock(cc, &page);
      cache_unclaim(cc, &page);
      cache_unget(cc, &page);
   }
}

static void
write_all_pages(test_disk *disk)
{
   for (uint64 i = 0; i < disk->num_extents; i++) {
      write_new_extent(disk, i);
   }
}

/* Checks what is on the disk, not what is in the cache. */
static void
check_disk(const test_disk *disk)
{
   buffer_handle   buffer;
   platform_status rc = platform_buffer_init(&buffer, EXTENT_SIZE);
   platform_assert_status_ok(rc);
   char *data = platform_buffer_getaddr(&buffer);
   for (uint64 i = 0; i < disk->num_extents; i++) {
      rc = io_read(disk->io, data, EXTENT_SIZE, disk->extent[i]);
      platform_assert_status_ok(rc);
      for (uint64 j = 0; j < PAGES_PER_EXTENT; j++) {
         check_page(disk, i * PAGES_PER_EXTENT + j, data + j * PAGE_SIZE);
      }
   }
   rc = platform_buffer_deinit(&buffer);
   platform_assert_status_ok(rc);
}

/* How many pages of the disk are in the cache? */
static uint64
count_resident_pages(const test_disk *disk)
{
   uint64 count = 0;
   for (uint64 i = 0; i < disk_num_pages(disk); i++) {
      uint64 key =
         disk->handle.key_base | (page_addr(disk, i) / CACHE_KEY_UNIT);
      count += clockcache_map_lookup(&disk->handle.cc->map, key) != UINT32_MAX;
   }
   return count;
}

/*
 * Opens the file of the disk, and allocates its extents, but does not mount it.
 * The disk is on the heap, so that sanitizers notice a use after
 * destroy_disk().
 */
static test_disk *
create_disk(uint64 number, uint64 num_extents)
{
   test_disk *disk = TYPED_ZALLOC(PROCESS_PRIVATE_HEAP_ID, disk);
   platform_assert(disk != NULL);
   platform_assert(num_extents <= MAX_TEST_EXTENTS);
   disk->number      = number;
   disk->num_extents = num_extents;

   char filename[MAX_STRING_LENGTH];
   int  len = snprintf(
      filename, sizeof(filename), "splinterdb_cache_disks_test_%lu_db", number);
   platform_assert(0 < len && len < sizeof(filename));
   io_config_init(&disk->io_cfg,
                  PAGE_SIZE,
                  EXTENT_SIZE,
                  O_RDWR | O_CREAT,
                  0600,
                  IO_DEFAULT_ASYNC_QUEUE_DEPTH,
                  filename);
   disk->io = io_handle_create(&disk->io_cfg, PROCESS_PRIVATE_HEAP_ID);
   platform_assert(disk->io != NULL);

   allocator_config_init(
      &disk->al_cfg, &disk->io_cfg, 2 * MAX_TEST_EXTENTS * EXTENT_SIZE);
   platform_status rc = rc_allocator_init(&disk->al,
                                          &disk->al_cfg,
                                          disk->io,
                                          PROCESS_PRIVATE_HEAP_ID,
                                          platform_get_module_id());
   platform_assert_status_ok(rc);
   for (uint64 i = 0; i < num_extents; i++) {
      rc = allocator_alloc(
         (allocator *)&disk->al, &disk->extent[i], PAGE_TYPE_MISC);
      platform_assert_status_ok(rc);
   }
   return disk;
}

static void
destroy_disk(test_disk *disk)
{
   for (uint64 i = 0; i < disk->num_extents; i++) {
      allocator *al  = (allocator *)&disk->al;
      refcount   ref = allocator_dec_ref(al, disk->extent[i], PAGE_TYPE_MISC);
      platform_assert(ref == AL_NO_REFS);
      ref = allocator_dec_ref(al, disk->extent[i], PAGE_TYPE_MISC);
      platform_assert(ref == AL_FREE);
   }
   rc_allocator_deinit(&disk->al);
   io_handle_destroy(disk->io);
   unlink(disk->io_cfg.filename);
   platform_free(PROCESS_PRIVATE_HEAP_ID, disk);
}

static void
mount_disk(test_disk *disk, clockcache *cc)
{
   platform_status rc = clockcache_mount(
      &disk->handle, cc, disk->io, (allocator *)&disk->al, 0, TRUE);
   platform_assert_status_ok(rc);
}

/****************************************
 * Threads which use some disks all the time
 ****************************************/

typedef struct worker_group {
   test_disk     **disk;
   uint64          num_disks;
   uint64          num_operations; // of all threads so far
   bool32          stop;
   uint64          num_threads;
   uint64          next_seed;
   platform_thread thread[16];
} worker_group;

static void
worker(void *arg)
{
   worker_group *group = arg;
   random_state  rs;
   random_init(
      &rs, 17, __atomic_fetch_add(&group->next_seed, 1, __ATOMIC_RELAXED));
   while (!__atomic_load_n(&group->stop, __ATOMIC_RELAXED)) {
      test_disk *disk = group->disk[random_next_uint64(&rs) % group->num_disks];
      uint64     page_no = random_next_uint64(&rs) % disk_num_pages(disk);
      switch (random_next_uint64(&rs) % 8) {
         case 0:
         case 1:
         case 2:
            write_page(disk, page_no);
            break;
         case 3:
            cache_prefetch(disk_cache(disk),
                           disk->extent[page_no / PAGES_PER_EXTENT],
                           PAGE_TYPE_MISC);
            break;
         default:
            read_page(disk, page_no);
            break;
      }
      __atomic_fetch_add(&group->num_operations, 1, __ATOMIC_RELAXED);
   }
}

static void
start_workers(worker_group *group,
              uint64        num_threads,
              test_disk   **disk,
              uint64        num_disks)
{
   ZERO_CONTENTS(group);
   platform_assert(num_threads <= ARRAY_SIZE(group->thread));
   group->disk        = disk;
   group->num_disks   = num_disks;
   group->num_threads = num_threads;
   for (uint64 i = 0; i < num_threads; i++) {
      platform_status rc = platform_thread_create(
         &group->thread[i], FALSE, worker, group, PROCESS_PRIVATE_HEAP_ID);
      platform_assert_status_ok(rc);
   }
}

/* Waits until the workers have done some more, and fails if they cannot. */
static void
wait_for_workers(worker_group *group, uint64 num_operations)
{
   uint64 *counter = &group->num_operations;
   uint64  target = __atomic_load_n(counter, __ATOMIC_RELAXED) + num_operations;
   timestamp start = platform_get_timestamp();
   while (__atomic_load_n(counter, __ATOMIC_RELAXED) < target) {
      platform_assert(platform_timestamp_elapsed(start) < SEC_TO_NSEC(60),
                      "The workers are stuck");
      platform_sleep_ns(USEC_TO_NSEC(100));
   }
}

static void
stop_workers(worker_group *group)
{
   __atomic_store_n(&group->stop, TRUE, __ATOMIC_RELAXED);
   for (uint64 i = 0; i < group->num_threads; i++) {
      platform_status rc = platform_thread_join(&group->thread[i]);
      platform_assert_status_ok(rc);
   }
}

/****************************************
 * Broken disks
 ****************************************/

/*
 * Replaces the functions of an I/O handle. One test at a time can do this, with
 * one disk.
 */
typedef enum io_problem {
   // All writes fail.
   WRITES_FAIL,
   // No asynchronous I/O finishes until release_io().
   NO_IO_FINISHES,
   // Asynchronous I/O takes 2 ms longer. Only one thread can use this.
   IO_IS_SLOW,
   // Everything works, but threads stay inside the I/O layer for a while after
   // they have done their work, as if they had lost the CPU.
   THREADS_ARE_SLOW,
   // The same, but only for those which run completion callbacks.
   CALLBACKS_ARE_SLOW,
} io_problem;

static struct {
   io_problem                problem;
   const io_ops             *original;
   io_ops                    ops;
   const io_async_state_ops *original_state_ops;
   io_async_state_ops        state_ops;
   uint64    num_users;    // of the I/O handle: threads and operations
   uint64    num_polls;    // calls of io_process_completions()
   uint64    num_finished; // operations
   uint64    num_initialized;
   uint64    num_held;
   timestamp last_release;  // by release_io(), or 0
   bool32    is_unmounting; // set by tests with CALLBACKS_ARE_SLOW
   struct {
      io_async_cmd      cmd;
      timestamp         start; // or 0
      io_async_state   *state; // NULL if it is not held any more
      async_callback_fn callback;
      void             *callback_arg;
   } held[1024];
} broken;

static void
broken_enter(void)
{
   __atomic_fetch_add(&broken.num_users, 1, __ATOMIC_SEQ_CST);
}

static void
broken_leave(void)
{
   __atomic_fetch_sub(&broken.num_users, 1, __ATOMIC_SEQ_CST);
}

/* Completion callbacks also do this, and they may only spin. */
static void
broken_delay(uint64 us)
{
   timestamp start = platform_get_timestamp();
   while (platform_timestamp_elapsed(start) < USEC_TO_NSEC(us)) {
   }
}

MIGHT_WAIT static async_status
broken_run(io_async_state *state)
{
   switch (broken.problem) {
      case WRITES_FAIL:
         return ASYNC_STATUS_DONE;
      case NO_IO_FINISHES:
         return ASYNC_STATUS_RUNNING;
      case IO_IS_SLOW:
         // Only now is the I/O outstanding.
         for (uint64 i = 0; i < broken.num_initialized; i++) {
            if (broken.held[i].state == state) {
               broken.held[i].start = platform_get_timestamp();
               __atomic_fetch_add(&broken.num_held, 1, __ATOMIC_SEQ_CST);
            }
         }
         return ASYNC_STATUS_RUNNING;
      default:
      {
         broken_enter();
         async_status status = broken.original_state_ops->run(state);
         if (status != ASYNC_STATUS_DONE && broken.problem == THREADS_ARE_SLOW)
         {
            // Now, another thread can finish the I/O, and free the state. Stay
            // for longer than that thread does, so that this one is the last.
            broken_delay(1000);
         }
         broken_leave();
         return status;
      }
   }
}

static platform_status
broken_get_result(io_async_state *state)
{
   return STATUS_IO_ERROR;
}

static platform_status
broken_init(io_async_state   *state,
            uint64            buffer_size,
            io_handle        *io,
            io_async_cmd      cmd,
            uint64            addr,
            async_callback_fn callback,
            void             *callback_arg)
{
   platform_status rc = broken.original->async_state_init(
      state, buffer_size, io, cmd, addr, callback, callback_arg);
   if (!SUCCESS(rc)
       || (broken.problem == WRITES_FAIL && cmd != io_async_pwritev))
   {
      return rc;
   }
   broken_enter();
   state->ops = &broken.state_ops;
   if (broken.problem == NO_IO_FINISHES || broken.problem == IO_IS_SLOW) {
      uint64 i =
         __atomic_fetch_add(&broken.num_initialized, 1, __ATOMIC_SEQ_CST);
      platform_assert(i < ARRAY_SIZE(broken.held));
      broken.held[i].cmd          = cmd;
      broken.held[i].state        = state;
      broken.held[i].callback     = callback;
      broken.held[i].callback_arg = callback_arg;
      if (broken.problem == NO_IO_FINISHES) {
         __atomic_fetch_add(&broken.num_held, 1, __ATOMIC_SEQ_CST);
      }
   }
   return rc;
}

/* Callbacks do this last, when the pages are available again. */
static void
broken_deinit(io_async_state *state)
{
   broken.original_state_ops->deinit(state);
   __atomic_fetch_add(&broken.num_finished, 1, __ATOMIC_SEQ_CST);
   if (broken.problem == THREADS_ARE_SLOW) {
      broken_delay(300);
   } else if (broken.problem == CALLBACKS_ARE_SLOW) {
      // Stay until the test unmounts the disk, which can take a while on a busy
      // machine. If this is the test's own thread, it cannot do that.
      timestamp start = platform_get_timestamp();
      while (!__atomic_load_n(&broken.is_unmounting, __ATOMIC_SEQ_CST)
             && platform_timestamp_elapsed(start) < USEC_TO_NSEC(5000))
      {
      }
      broken_delay(1000);
   }
   broken_leave();
}

/* Starts a read or write that was held. */
static void
release_held_io(uint64 i)
{
   io_async_state *state = broken.held[i].state;
   broken.held[i].state  = NULL;
   state->ops            = broken.original_state_ops;
   broken.held[i].callback(broken.held[i].callback_arg);
   broken_leave();
   __atomic_fetch_sub(&broken.num_held, 1, __ATOMIC_SEQ_CST);
}

static void
release_slow_io(void)
{
   if (broken.problem != IO_IS_SLOW) {
      return;
   }
   for (uint64 i = 0; i < broken.num_initialized; i++) {
      if (broken.held[i].state != NULL && broken.held[i].start != 0
          && platform_timestamp_elapsed(broken.held[i].start)
                > USEC_TO_NSEC(2000))
      {
         release_held_io(i);
      }
   }
}

/*
 * While I/O is outstanding, this waits for a completion, as on a real disk. So
 * after release_io(), return for a while, so that the callers notice what has
 * finished, although other I/O is still held.
 */
MIGHT_WAIT static void
broken_cleanup(io_handle *io, uint64 count)
{
   broken_enter();
   while (__atomic_load_n(&broken.num_held, __ATOMIC_SEQ_CST) != 0
          && platform_timestamp_elapsed(
                __atomic_load_n(&broken.last_release, __ATOMIC_SEQ_CST))
                > USEC_TO_NSEC(100000))
   {
      release_slow_io();
      broken.original->process_completions(io);
      platform_sleep_ns(USEC_TO_NSEC(100));
   }
   broken.original->cleanup(io, count);
   broken_leave();
}

MIGHT_WAIT static void
broken_process_completions(io_handle *io)
{
   broken_enter();
   __atomic_fetch_add(&broken.num_polls, 1, __ATOMIC_RELAXED);
   release_slow_io();
   broken.original->process_completions(io);
   if (broken.problem == THREADS_ARE_SLOW) {
      broken_delay(300);
   }
   broken_leave();
}

static void
break_io(io_handle *io, io_problem problem)
{
   io_wait_all(io);
   ZERO_CONTENTS(&broken);
   // Get the functions of an asynchronous operation.
   io_async_state_page_buffer buffer;
   platform_status            rc =
      io_async_state_init_page(buffer, io, io_async_preadv, 0, NULL, NULL);
   platform_assert_status_ok(rc);
   broken.original_state_ops = ((io_async_state *)buffer)->ops;
   io_async_state_deinit(buffer);
   broken.state_ops        = *broken.original_state_ops;
   broken.state_ops.run    = broken_run;
   broken.state_ops.deinit = broken_deinit;
   if (problem == WRITES_FAIL) {
      broken.state_ops.get_result = broken_get_result;
   }

   broken.problem                 = problem;
   broken.original                = io->ops;
   broken.ops                     = *io->ops;
   broken.ops.async_state_init    = broken_init;
   broken.ops.cleanup             = broken_cleanup;
   broken.ops.process_completions = broken_process_completions;
   io->ops                        = &broken.ops;
}

/* From now on, the disk works. Nobody may use it during this call. */
static void
repair_io(io_handle *io)
{
   io->ops = broken.original;
}

/* Starts the reads or writes that did not finish. */
static void
release_io(io_async_cmd cmd)
{
   for (uint64 i = 0; i < broken.num_initialized; i++) {
      if (broken.held[i].cmd == cmd) {
         release_held_io(i);
      }
   }
   __atomic_store_n(
      &broken.last_release, platform_get_timestamp(), __ATOMIC_SEQ_CST);
}

/* The I/O handle can be destroyed only if this holds. */
static void
check_nobody_uses_io(void)
{
   uint64 num_users = __atomic_load_n(&broken.num_users, __ATOMIC_SEQ_CST);
   platform_assert(
      num_users == 0, "%lu still use an unmounted disk", num_users);
}

/****************************************
 * Test cases
 ****************************************/

CTEST_DATA(cache_disks)
{
   clockcache_config cfg;
   clockcache        cc;
};

static void
init_cache(struct CTEST_IMPL_DATA_SNAME(cache_disks) * data, uint64 num_pages)
{
   clockcache_config_init(
      &data->cfg, PAGE_SIZE, EXTENT_SIZE, num_pages * PAGE_SIZE, NULL);
   platform_status rc = clockcache_init(&data->cc,
                                        &data->cfg,
                                        "cache_disks",
                                        PROCESS_PRIVATE_HEAP_ID,
                                        platform_get_module_id());
   platform_assert_status_ok(rc);
}

CTEST_SETUP(cache_disks)
{
   ASSERT_EQUAL(0, platform_register_thread());
}

CTEST_TEARDOWN(cache_disks)
{
   platform_deregister_thread();
}

/* The cache is much smaller than the disks, so threads always need pages. */
CTEST2(cache_disks, test_same_addresses_on_all_disks)
{
   enum { NUM_DISKS = 5, NUM_EXTENTS = 32 };
   init_cache(data, 512);
   test_disk *disk[NUM_DISKS];
   for (uint64 i = 0; i < NUM_DISKS; i++) {
      disk[i] = create_disk(i + 1, NUM_EXTENTS);
      mount_disk(disk[i], &data->cc);
      write_all_pages(disk[i]);
      ASSERT_EQUAL(
         0, memcmp(disk[0]->extent, disk[i]->extent, sizeof(disk[i]->extent)));
   }

   worker_group workers;
   start_workers(&workers, 8, disk, NUM_DISKS);
   wait_for_workers(&workers, 200000);
   stop_workers(&workers);

   for (uint64 i = 0; i < NUM_DISKS; i++) {
      cache *cc = disk_cache(disk[i]);
      cache_flush(cc);
      ASSERT_EQUAL(0, cache_count_dirty(cc));
      check_disk(disk[i]);
      cache_assert_free(cc);
      ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
      ASSERT_EQUAL(0, count_resident_pages(disk[i]));
   }
   for (uint64 i = 0; i < NUM_DISKS; i++) {
      clockcache_unmount(&disk[i]->handle);
      destroy_disk(disk[i]);
   }
   clockcache_deinit(&data->cc);
}

typedef struct mounter {
   clockcache *cc;
   uint64      disk_number;
} mounter;

static void
mount_and_unmount(void *arg)
{
   enum { NUM_ROUNDS = 70 };
   const mounter *m = arg;
   for (uint64 round = 0; round < NUM_ROUNDS; round++) {
      test_disk *disk = create_disk(m->disk_number, 6);
      for (uint64 i = 0; i < 20; i++) {
         // This is quick, so others often do the same just now.
         mount_disk(disk, m->cc);
         clockcache_unmount(&disk->handle);
      }
      mount_disk(disk, m->cc);
      write_all_pages(disk);
      if (round % 2 == 0) {
         cache_flush(disk_cache(disk));
      }
      for (uint64 i = 0; i < disk->num_extents; i++) {
         // Nobody waits for these.
         cache_prefetch(disk_cache(disk), disk->extent[i], PAGE_TYPE_MISC);
      }
      clockcache_unmount(&disk->handle);
      if (round % 2 == 0) {
         check_disk(disk);
      }
      destroy_disk(disk);
   }
}

/*
 * Several threads mount and unmount disks at once. Meanwhile, others need pages
 * for their disks, so they write back the pages of all disks.
 */
CTEST2(cache_disks, test_mount_while_others_need_pages)
{
   enum { NUM_OTHERS = 2, NUM_MOUNTERS = 3 };
   init_cache(data, 512);
   test_disk *other[NUM_OTHERS];
   for (uint64 i = 0; i < NUM_OTHERS; i++) {
      other[i] = create_disk(i + 1, 32);
      mount_disk(other[i], &data->cc);
      write_all_pages(other[i]);
   }

   worker_group workers;
   start_workers(&workers, 5, other, NUM_OTHERS);
   mounter         mounters[NUM_MOUNTERS];
   platform_thread thread[NUM_MOUNTERS];
   for (uint64 i = 0; i < NUM_MOUNTERS; i++) {
      mounters[i] = (mounter){&data->cc, NUM_OTHERS + 1 + i};
      ASSERT_TRUE(SUCCESS(platform_thread_create(&thread[i],
                                                 FALSE,
                                                 mount_and_unmount,
                                                 &mounters[i],
                                                 PROCESS_PRIVATE_HEAP_ID)));
   }
   for (uint64 i = 0; i < NUM_MOUNTERS; i++) {
      ASSERT_TRUE(SUCCESS(platform_thread_join(&thread[i])));
   }
   wait_for_workers(&workers, 1000);
   stop_workers(&workers);

   for (uint64 i = 0; i < NUM_OTHERS; i++) {
      cache_flush(disk_cache(other[i]));
      check_disk(other[i]);
      clockcache_unmount(&other[i]->handle);
      destroy_disk(other[i]);
   }
   clockcache_deinit(&data->cc);
}

/*
 * Threads which write back the pages of a disk, or poll its I/O, can be slow.
 * clockcache_unmount() must wait until they have left the I/O layer, because
 * its caller is going to close the file.
 */
CTEST2(cache_disks, test_unmount_waits_for_slow_threads)
{
   // Keep most of the cache in use, so that the workers must wait for pages.
   enum { NUM_PAGES_IN_USE = 320 };
   init_cache(data, 512);
   test_disk *other = create_disk(1, 32);
   test_disk *fixed = create_disk(2, NUM_PAGES_IN_USE / PAGES_PER_EXTENT);
   mount_disk(other, &data->cc);
   mount_disk(fixed, &data->cc);
   write_all_pages(other);
   write_all_pages(fixed);
   page_handle page[NUM_PAGES_IN_USE];
   for (uint64 i = 0; i < NUM_PAGES_IN_USE; i++) {
      get_page(fixed, i, &page[i]);
   }

   worker_group workers;
   start_workers(&workers, 4, &other, 1);
   test_disk *disk = create_disk(3, 8);
   break_io(disk->io, THREADS_ARE_SLOW);
   for (uint64 round = 0; round < 200; round++) {
      mount_disk(disk, &data->cc);
      write_all_pages(disk);
      if (round % 2 == 0) {
         cache_flush(disk_cache(disk));
         platform_status rc = cache_evict(disk_cache(disk), FALSE);
         ASSERT_TRUE(SUCCESS(rc), "%s", platform_status_to_string(rc));
         for (uint64 i = 0; i < disk->num_extents; i++) {
            cache_prefetch(disk_cache(disk), disk->extent[i], PAGE_TYPE_MISC);
         }
      }
      clockcache_unmount(&disk->handle);
      check_nobody_uses_io();
   }
   stop_workers(&workers);
   ASSERT_TRUE(broken.num_polls > 0);
   repair_io(disk->io);
   destroy_disk(disk);

   for (uint64 i = 0; i < NUM_PAGES_IN_USE; i++) {
      cache_unget(disk_cache(fixed), &page[i]);
   }
   cache_flush(disk_cache(other));
   check_disk(other);
   clockcache_unmount(&other->handle);
   clockcache_unmount(&fixed->handle);
   destroy_disk(other);
   destroy_disk(fixed);
   clockcache_deinit(&data->cc);
}

/* The same for the thread which runs the callback for an I/O. */
CTEST2(cache_disks, test_unmount_waits_for_callbacks)
{
   init_cache(data, 512);
   test_disk *disk = create_disk(1, 2);
   cache     *cc   = disk_cache(disk);
   mount_disk(disk, &data->cc);
   write_all_pages(disk);
   cache_flush(cc);
   clockcache_unmount(&disk->handle);

   break_io(disk->io, CALLBACKS_ARE_SLOW);
   for (uint64 round = 0; round < 100; round++) {
      mount_disk(disk, &data->cc);
      uint64 num_finished;
      if (round % 2 == 0) {
         num_finished = __atomic_load_n(&broken.num_finished, __ATOMIC_SEQ_CST);
         cache_prefetch(cc, disk->extent[1], PAGE_TYPE_MISC);
      } else {
         write_page(disk, 0);
         num_finished = __atomic_load_n(&broken.num_finished, __ATOMIC_SEQ_CST);
         platform_status rc =
            cache_writeback_extent(cc, disk->extent[0], PAGE_TYPE_MISC, NULL);
         ASSERT_TRUE(SUCCESS(rc), "%s", platform_status_to_string(rc));
      }
      timestamp start = platform_get_timestamp();
      while (__atomic_load_n(&broken.num_finished, __ATOMIC_SEQ_CST)
             == num_finished)
      {
         if (platform_timestamp_elapsed(start) > USEC_TO_NSEC(10000)) {
            // Without a background thread for I/O, we must do it.
            io_process_completions(disk->io);
         }
         platform_sleep_ns(1000);
      }
      // Now the pages are not busy any more, but the thread still is.
      __atomic_store_n(&broken.is_unmounting, TRUE, __ATOMIC_SEQ_CST);
      clockcache_unmount(&disk->handle);
      check_nobody_uses_io();
      __atomic_store_n(&broken.is_unmounting, FALSE, __ATOMIC_SEQ_CST);
   }
   repair_io(disk->io);
   check_disk(disk);
   destroy_disk(disk);
   clockcache_deinit(&data->cc);
}

static uint64
count_free_entries(const clockcache *cc)
{
   uint64 count = 0;
   for (uint32 i = 0; i < cc->cfg->page_capacity; i++) {
      count += cc->entry[i].page.key == UINT64_MAX;
   }
   return count;
}

/* Unmounting drops all pages, even if they are dirty or pinned. */
CTEST2(cache_disks, test_unmount_drops_pages)
{
   init_cache(data, 1024);
   test_disk *other = create_disk(1, 4);
   mount_disk(other, &data->cc);
   write_all_pages(other);

   test_disk *disk = create_disk(2, 8);
   mount_disk(disk, &data->cc);
   write_all_pages(disk);
   cache_flush(disk_cache(disk));
   uint64 version[ARRAY_SIZE(disk->version)];
   memcpy(version, disk->version, sizeof(version));

   page_handle page;
   get_page(disk, 3, &page);
   ASSERT_TRUE(cache_try_claim(disk_cache(disk), &page));
   cache_lock(disk_cache(disk), &page);
   cache_pin(disk_cache(disk), &page);
   cache_unlock(disk_cache(disk), &page);
   cache_unclaim(disk_cache(disk), &page);
   cache_unget(disk_cache(disk), &page);
   for (uint64 i = 0; i < 100; i++) {
      write_page(disk, i);
   }
   ASSERT_EQUAL(100, cache_count_dirty(disk_cache(disk)));
   clockcache_unmount(&disk->handle);

   ASSERT_EQUAL(1024 - disk_num_pages(other), count_free_entries(&data->cc));
   ASSERT_EQUAL(disk_num_pages(other), cache_count_dirty(disk_cache(other)));
   for (uint64 i = 0; i < disk_num_pages(other); i++) {
      read_page(other, i);
   }

   // It gets the same id again, so this would find the old pages.
   uint64 key_base = disk->handle.key_base;
   mount_disk(disk, &data->cc);
   ASSERT_EQUAL(key_base, disk->handle.key_base);
   memcpy(disk->version, version, sizeof(version));
   for (uint64 i = 0; i < disk_num_pages(disk); i++) {
      read_page(disk, i);
   }
   check_disk(disk);

   clockcache_unmount(&disk->handle);
   clockcache_unmount(&other->handle);
   ASSERT_EQUAL(1024, count_free_entries(&data->cc));
   destroy_disk(disk);
   destroy_disk(other);
   clockcache_deinit(&data->cc);
}

/*
 * Flushing and evicting one disk must not be confused by threads of others,
 * which write back or evict its pages at the same time.
 */
CTEST2(cache_disks, test_flush_and_evict_while_others_need_pages)
{
   init_cache(data, 512);
   test_disk *other = create_disk(1, 32);
   test_disk *disk  = create_disk(2, 6);
   mount_disk(other, &data->cc);
   mount_disk(disk, &data->cc);
   write_all_pages(other);
   write_all_pages(disk);

   worker_group workers;
   start_workers(&workers, 7, &other, 1);
   for (uint64 round = 0; round < 1000; round++) {
      cache *cc = disk_cache(disk);
      for (uint64 i = 0; i < 64; i++) {
         write_page(disk, (round + 3 * i) % disk_num_pages(disk));
      }
      cache_flush(cc);
      ASSERT_EQUAL(0, cache_count_dirty(cc));
      if (round % 8 == 0) {
         check_disk(disk);
      }
      if (round % 2 == 0) {
         cache_assert_free(cc);
         platform_status rc = cache_evict(cc, FALSE);
         ASSERT_TRUE(SUCCESS(rc), "%s", platform_status_to_string(rc));
         ASSERT_EQUAL(0, count_resident_pages(disk));
      }
   }
   stop_workers(&workers);

   cache_flush(disk_cache(other));
   check_disk(other);
   clockcache_unmount(&disk->handle);
   clockcache_unmount(&other->handle);
   destroy_disk(disk);
   destroy_disk(other);
   clockcache_deinit(&data->cc);
}

/* Unmounting a disk whose writes fail makes room for the others. */
CTEST2(cache_disks, test_disk_with_failing_writes)
{
   init_cache(data, 512);
   test_disk *other = create_disk(1, 32);
   test_disk *disk  = create_disk(2, 12);
   mount_disk(other, &data->cc);
   mount_disk(disk, &data->cc);
   write_all_pages(other);
   write_all_pages(disk);
   cache_flush(disk_cache(disk));
   test_disk *before = TYPED_MALLOC(PROCESS_PRIVATE_HEAP_ID, before);
   ASSERT_NOT_NULL(before);
   *before = *disk;

   // All of its pages stay in the cache, and take up three quarters of it.
   break_io(disk->io, WRITES_FAIL);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   for (uint64 i = 0; i < disk_num_pages(disk); i++) {
      write_page(disk, i);
   }
   worker_group workers;
   start_workers(&workers, 4, &other, 1);
   wait_for_workers(&workers, 10000);
   platform_status rc = cache_writeback_dirty(disk_cache(disk));
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_IO_ERROR));
   ASSERT_EQUAL(disk_num_pages(disk), cache_count_dirty(disk_cache(disk)));
   ASSERT_EQUAL(disk_num_pages(disk), count_resident_pages(disk));

   clockcache_unmount(&disk->handle);
   wait_for_workers(&workers, 10000);
   stop_workers(&workers);
   set_log_streams_for_tests(MSG_LEVEL_INFO);

   cache_flush(disk_cache(other));
   check_disk(other);
   clockcache_unmount(&other->handle);
   ASSERT_EQUAL(512, count_free_entries(&data->cc));
   check_disk(before); // nothing has been written since
   platform_free(PROCESS_PRIVATE_HEAP_ID, before);
   repair_io(disk->io);
   destroy_disk(disk);
   destroy_disk(other);
   clockcache_deinit(&data->cc);
}

typedef struct unmounter {
   clockcache_disk *disk;
   bool32           done;
} unmounter;

static void
unmount_thread(void *arg)
{
   unmounter *u = arg;
   clockcache_unmount(u->disk);
   __atomic_store_n(&u->done, TRUE, __ATOMIC_SEQ_CST);
}

/*
 * A disk does not even report errors. Its pages cannot be evicted, but threads
 * which use other disks must not wait for it.
 */
CTEST2(cache_disks, test_disk_which_hangs)
{
   init_cache(data, 512);
   test_disk *other = create_disk(1, 32);
   test_disk *disk  = create_disk(2, 12);
   cache     *cc    = disk_cache(disk);
   mount_disk(other, &data->cc);
   mount_disk(disk, &data->cc);
   write_all_pages(other);
   write_all_pages(disk);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));

   // Half of the extents are being written, and the others are being read.
   uint64 half = disk->num_extents / 2;
   for (uint64 i = 0; i < half * PAGES_PER_EXTENT; i++) {
      write_page(disk, i);
   }
   break_io(disk->io, NO_IO_FINISHES);
   for (uint64 i = 0; i < half; i++) {
      ASSERT_TRUE(SUCCESS(
         cache_writeback_extent(cc, disk->extent[i], PAGE_TYPE_MISC, NULL)));
   }
   ASSERT_EQUAL(half, broken.num_held);
   for (uint64 i = half; i < disk->num_extents; i++) {
      cache_prefetch(cc, disk->extent[i], PAGE_TYPE_MISC);
   }
   ASSERT_TRUE(half < broken.num_held);
   worker_group workers;
   start_workers(&workers, 4, &other, 1);
   wait_for_workers(&workers, 20000);

   // The kernel may still access its pages, so this must wait.
   unmounter       u = {.disk = &disk->handle};
   platform_thread thread;
   ASSERT_TRUE(SUCCESS(platform_thread_create(
      &thread, FALSE, unmount_thread, &u, PROCESS_PRIVATE_HEAP_ID)));
   wait_for_workers(&workers, 20000);
   ASSERT_FALSE(__atomic_load_n(&u.done, __ATOMIC_SEQ_CST));
   release_io(io_async_preadv);
   wait_for_workers(&workers, 20000);
   ASSERT_FALSE(__atomic_load_n(&u.done, __ATOMIC_SEQ_CST));
   release_io(io_async_pwritev);
   ASSERT_TRUE(SUCCESS(platform_thread_join(&thread)));
   check_nobody_uses_io();
   repair_io(disk->io);
   wait_for_workers(&workers, 1000);
   stop_workers(&workers);

   check_disk(disk);
   cache_flush(disk_cache(other));
   check_disk(other);
   clockcache_unmount(&other->handle);
   destroy_disk(disk);
   destroy_disk(other);
   clockcache_deinit(&data->cc);
}

/****************************************
 * Limits and invalid arguments
 ****************************************/

static void
unused_callback(void *UNUSED_PARAM(arg))
{
}

static void
check_bad_addr(test_disk *disk, uint64 addr)
{
   cache      *cc = disk_cache(disk);
   page_handle page;
   for (bool32 blocking = FALSE; blocking <= TRUE; blocking++) {
      platform_status rc = cache_get(cc, addr, blocking, PAGE_TYPE_MISC, &page);
      ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_BAD_PARAM),
                  "addr 0x%lx: %s",
                  addr,
                  platform_status_to_string(rc));
      ASSERT_TRUE(page_handle_is_null(&page));
   }
   page_get_async_state_buffer state;
   cache_get_async_state_init(
      &state, cc, addr, PAGE_TYPE_MISC, unused_callback, NULL);
   ASSERT_EQUAL(ASYNC_STATUS_DONE, cache_get_async(&state));
   platform_status rc = cache_get_async_state_result(&state, &page);
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_BAD_PARAM));
   ASSERT_FALSE(cache_in_use(cc, addr));
}

/* No corrupt pointer leads to another page, and not to another disk either. */
CTEST2(cache_disks, test_prefetch_from_slow_disk)
{
   init_cache(data, 64);
   test_disk *other = create_disk(1, 2);
   test_disk *disk  = create_disk(2, 1);
   mount_disk(other, &data->cc);
   mount_disk(disk, &data->cc);
   write_all_pages(other);
   cache_flush(disk_cache(other));
   write_all_pages(disk);
   cache_flush(disk_cache(disk));
   platform_status rc = cache_evict(disk_cache(disk), FALSE);
   ASSERT_TRUE(SUCCESS(rc), "%s", platform_status_to_string(rc));

   // Leave one page for the disk.
   page_handle held[63];
   for (uint64 i = 0; i < ARRAY_SIZE(held); i++) {
      get_page(other, i, &held[i]);
   }
   cache_reset_stats(disk_cache(disk));

   // So each page can be read only after the one before has arrived. This must
   // not make the cache give up, although it can search for a free page many
   // times in the meantime.
   break_io(disk->io, IO_IS_SLOW);
   cache_prefetch(disk_cache(disk), disk->extent[0], PAGE_TYPE_MISC);
   io_waiter waiter = IO_WAITER(disk->io);
   while (__atomic_load_n(&broken.num_held, __ATOMIC_SEQ_CST) != 0) {
      io_wait(&waiter);
   }
   io_wait_all(disk->io);
   repair_io(disk->io);
   cache_stats *stats = &disk->handle.stats[stats_stripe(platform_get_tid())];
   ASSERT_EQUAL(PAGES_PER_EXTENT,
                stats_load(&stats->page_reads[PAGE_TYPE_MISC]));
   ASSERT_EQUAL(1, count_resident_pages(disk));
   read_page(disk, PAGES_PER_EXTENT - 1);
   ASSERT_EQUAL(0, stats_load(&stats->cache_misses[PAGE_TYPE_MISC]));

   for (uint64 i = 0; i < ARRAY_SIZE(held); i++) {
      cache_unget(disk_cache(other), &held[i]);
   }
   clockcache_unmount(&disk->handle);
   clockcache_unmount(&other->handle);
   destroy_disk(disk);
   destroy_disk(other);
   clockcache_deinit(&data->cc);
}

/*
 * Plays the other threads in the tests below, while the test's own thread polls
 * for I/O because it cannot find a free page.
 */
static struct {
   const io_ops *original;
   io_ops        ops;
   test_disk    *disk;
   uint64        page_no;   // the page which the thread wants to load
   page_handle  *held;      // somebody else's pages, in all entries
   page_handle   loaded;    // the page, once somebody else has loaded it
   uint64        num_polls; // since then
   bool32        is_stuck;  // The thread does not notice the page.
} full_cache;

MIGHT_WAIT static void
full_cache_process_completions(io_handle *io)
{
   enum { MAX_POLLS = 100 };
   full_cache.original->process_completions(io);
   cache *cc = disk_cache(full_cache.disk);
   if (++full_cache.num_polls == 1) {
      // Loading the page can get us here again.
      cache_unget(cc, &full_cache.held[0]);
      get_page(full_cache.disk, full_cache.page_no, &full_cache.loaded);
      full_cache.num_polls = 1;
   } else if (full_cache.num_polls == MAX_POLLS
              && !page_handle_is_null(&full_cache.loaded))
   {
      // Let the thread go on, so that the test fails instead of hanging.
      full_cache.is_stuck = TRUE;
      cache_unget(cc, &full_cache.held[1]);
   }
}

/*
 * A thread misses a page and looks for a free entry. In the meantime, another
 * thread loads that page, and there are no free entries any more. If they wait
 * for this thread to release other pages, there will never be one. So it has to
 * notice that the page is there.
 */
static void
load_page_into_full_cache(struct CTEST_IMPL_DATA_SNAME(cache_disks) * data,
                          bool32 is_async)
{
   enum { NUM_ENTRIES = 64 };
   init_cache(data, NUM_ENTRIES);
   test_disk *disk = create_disk(1, NUM_ENTRIES / PAGES_PER_EXTENT + 1);
   cache     *cc   = disk_cache(disk);
   mount_disk(disk, &data->cc);
   write_all_pages(disk);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));

   page_handle held[NUM_ENTRIES];
   for (uint64 i = 0; i < NUM_ENTRIES; i++) {
      get_page(disk, i, &held[i]);
   }

   ZERO_CONTENTS(&full_cache);
   full_cache.original                = disk->io->ops;
   full_cache.ops                     = *disk->io->ops;
   full_cache.ops.process_completions = full_cache_process_completions;
   full_cache.disk                    = disk;
   full_cache.page_no                 = NUM_ENTRIES;
   full_cache.held                    = held;
   disk->io->ops                      = &full_cache.ops;

   page_handle page;
   if (is_async) {
      page_get_async_state_buffer state;
      cache_get_async_state_init(&state,
                                 cc,
                                 page_addr(disk, full_cache.page_no),
                                 PAGE_TYPE_MISC,
                                 unused_callback,
                                 NULL);
      ASSERT_EQUAL(ASYNC_STATUS_DONE, cache_get_async(&state));
      ASSERT_TRUE(SUCCESS(cache_get_async_state_result(&state, &page)));
   } else {
      get_page(disk, full_cache.page_no, &page);
   }
   disk->io->ops = full_cache.original;

   ASSERT_FALSE(page_handle_is_null(&full_cache.loaded));
   ASSERT_FALSE(full_cache.is_stuck,
                "waited for a free entry although the page was in the cache");
   ASSERT_TRUE(page.page == full_cache.loaded.page);
   check_page(disk, full_cache.page_no, page_handle_data(&page));

   cache_unget(cc, &page);
   cache_unget(cc, &full_cache.loaded);
   for (uint64 i = 1; i < NUM_ENTRIES; i++) {
      cache_unget(cc, &held[i]);
   }
   cache_assert_free(cc);
   clockcache_unmount(&disk->handle);
   destroy_disk(disk);
   clockcache_deinit(&data->cc);
}

CTEST2(cache_disks, test_get_while_others_load_page_into_full_cache)
{
   load_page_into_full_cache(data, FALSE);
}

CTEST2(cache_disks, test_async_get_while_others_load_page_into_full_cache)
{
   load_page_into_full_cache(data, TRUE);
}

CTEST2(cache_disks, test_bad_addresses)
{
   enum { NUM_DISKS = 3 };
   init_cache(data, 1024);
   test_disk *disk[NUM_DISKS];
   for (uint64 i = 0; i < NUM_DISKS; i++) {
      disk[i] = create_disk(i + 1, 4);
      mount_disk(disk[i], &data->cc);
      write_all_pages(disk[i]);
   }
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   for (uint64 i = 0; i < NUM_DISKS; i++) {
      uint64 good = page_addr(disk[i], 5);
      for (uint64 bit = 0; bit < CACHE_LOG_KEY_UNIT; bit++) {
         check_bad_addr(disk[i], good + (1ULL << bit));
      }
      check_bad_addr(disk[i], disk[i]->al_cfg.capacity);
      for (uint64 bit = 40; bit < 64; bit++) {
         check_bad_addr(disk[i], good + (1ULL << bit));
         check_bad_addr(disk[i], 1ULL << bit);
      }
      check_bad_addr(disk[i], UINT64_MAX);
      check_bad_addr(disk[i], UINT64_MAX - PAGE_SIZE + 1);
      for (uint64 j = 0; j < NUM_DISKS; j++) {
         // The key of a page is not an address.
         check_bad_addr(disk[i], disk[j]->handle.key_base + good / PAGE_SIZE);
         check_bad_addr(disk[i], disk[j]->handle.key_base + good);
      }
   }
   set_log_streams_for_tests(MSG_LEVEL_INFO);
   for (uint64 i = 0; i < NUM_DISKS; i++) {
      for (uint64 j = 0; j < disk_num_pages(disk[i]); j++) {
         read_page(disk[i], j);
      }
      cache_assert_free(disk_cache(disk[i]));
      clockcache_unmount(&disk[i]->handle);
      destroy_disk(disk[i]);
   }
   clockcache_deinit(&data->cc);
}

CTEST2(cache_disks, test_mount_limits)
{
   init_cache(data, 1024);
   clockcache *cc       = &data->cc;
   uint64      capacity = data->cfg.capacity;
   test_disk  *a        = create_disk(1, 1);
   test_disk  *b        = create_disk(2, 1);
   allocator  *al_b     = (allocator *)&b->al;
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);

   // Together, the users of all disks cannot pin more than the cache can hold.
   ASSERT_TRUE(SUCCESS(clockcache_mount(
      &a->handle, cc, a->io, (allocator *)&a->al, capacity / 4, TRUE)));
   ASSERT_TRUE(STATUS_IS_EQ(
      clockcache_mount(&b->handle, cc, b->io, al_b, capacity * 3 / 4 + 1, TRUE),
      STATUS_LIMIT_EXCEEDED));
   ASSERT_TRUE(STATUS_IS_EQ(
      clockcache_mount(&b->handle, cc, b->io, al_b, UINT64_MAX, TRUE),
      STATUS_LIMIT_EXCEEDED));
   ASSERT_TRUE(SUCCESS(
      clockcache_mount(&b->handle, cc, b->io, al_b, capacity * 3 / 4, TRUE)));
   clockcache_unmount(&a->handle);
   clockcache_unmount(&b->handle);
   ASSERT_TRUE(
      SUCCESS(clockcache_mount(&b->handle, cc, b->io, al_b, capacity, TRUE)));
   clockcache_unmount(&b->handle);

   // The sizes of pages and extents must match.
   b->io_cfg.page_size = 2 * PAGE_SIZE;
   ASSERT_TRUE(
      STATUS_IS_EQ(clockcache_mount(&b->handle, cc, b->io, al_b, 0, TRUE),
                   STATUS_BAD_PARAM));
   b->io_cfg.page_size   = PAGE_SIZE;
   b->io_cfg.extent_size = 2 * EXTENT_SIZE;
   ASSERT_TRUE(
      STATUS_IS_EQ(clockcache_mount(&b->handle, cc, b->io, al_b, 0, TRUE),
                   STATUS_BAD_PARAM));
   b->io_cfg.extent_size = EXTENT_SIZE;

   // Mount as many as possible. Each needs another id.
   clockcache_disk *disk =
      TYPED_ARRAY_MALLOC(PROCESS_PRIVATE_HEAP_ID, disk, CC_MAX_DISKS + 1);
   ASSERT_NOT_NULL(disk);
   for (uint32 i = 0; i < CC_MAX_DISKS; i++) {
      ASSERT_TRUE(
         SUCCESS(clockcache_mount(&disk[i], cc, b->io, al_b, 0, TRUE)));
      ASSERT_TRUE(disk[i].key_base != 0);
   }
   ASSERT_TRUE(STATUS_IS_EQ(
      clockcache_mount(&disk[CC_MAX_DISKS], cc, b->io, al_b, 0, TRUE),
      STATUS_LIMIT_EXCEEDED));
   uint64 key_base = disk[1000].key_base;
   clockcache_unmount(&disk[1000]);
   ASSERT_TRUE(
      SUCCESS(clockcache_mount(&disk[1000], cc, b->io, al_b, 0, TRUE)));
   ASSERT_EQUAL(key_base, disk[1000].key_base);
   for (uint32 i = 0; i < CC_MAX_DISKS; i++) {
      clockcache_unmount(&disk[i]);
   }
   clockcache_deinit(cc);
   platform_free(PROCESS_PRIVATE_HEAP_ID, disk);

   set_log_streams_for_tests(MSG_LEVEL_INFO);
   destroy_disk(a);
   destroy_disk(b);
}

#if SPLINTER_DEBUG
/****************************************
 * Races which hooks in the cache force
 ****************************************/

typedef struct race {
   test_disk *disk;
   test_disk *other;
   uint64     page_no;
   bool32     done;
} race;

static void
dirty_the_page(clockcache *cc, uint64 addr, uint32 entry, void *arg)
{
   race *r = arg;
   if (!r->done && addr == page_addr(r->disk, r->page_no)) {
      r->done = TRUE;
      write_page(r->disk, r->page_no);
   }
}

/*
 * A page gets dirty just before another thread tries to evict it. That thread
 * must not claim it any more: see the assertion in clockcache_try_evict().
 */
CTEST2(cache_disks, test_page_gets_dirty_before_eviction)
{
   init_cache(data, 64);
   test_disk *disk = create_disk(1, 1);
   mount_disk(disk, &data->cc);
   write_all_pages(disk);
   cache_flush(disk_cache(disk));

   race r                           = {.disk = disk, .page_no = 7};
   data->cc.before_eviction_ref_arg = &r;
   data->cc.before_eviction_ref     = dirty_the_page;
   ASSERT_TRUE(STATUS_IS_EQ(cache_evict(disk_cache(disk), FALSE), STATUS_BUSY));
   data->cc.before_eviction_ref = NULL;
   ASSERT_TRUE(r.done);
   ASSERT_EQUAL(1, cache_count_dirty(disk_cache(disk)));
   read_page(disk, r.page_no);

   clockcache_unmount(&disk->handle);
   destroy_disk(disk);
   clockcache_deinit(&data->cc);
}

static void
replace_the_page(clockcache *clock, uint64 addr, uint32 entry, void *arg)
{
   race *r = arg;
   if (r->done || addr != page_addr(r->disk, r->page_no)) {
      return;
   }
   r->done = TRUE;

   cache      *cc = disk_cache(r->disk);
   page_handle page;
   get_page(r->disk, r->page_no, &page);
   cache_writeback_request req;
   platform_status rc = cache_writeback_page(cc, &page, PAGE_TYPE_MISC, &req);
   platform_assert_status_ok(rc);
   cache_unget(cc, &page);
   platform_assert(cache_wait_for_writeback(cc, &req)
                   == CACHE_WRITEBACK_COMPLETE);
   rc = cache_evict(cc, FALSE);
   platform_assert_status_ok(rc);

   write_new_extent(r->other, 0);
   platform_assert(
      clock->entry[entry].page.key
      == (r->other->handle.key_base | page_addr(r->other, 0) / CACHE_KEY_UNIT));
}

/*
 * A checkpoint of one disk finds a dirty page. But before it claims that, a
 * page of another disk takes the entry. Claims cannot be given back, so the
 * checkpoint must write that page, to the disk where it belongs.
 */
CTEST2(cache_disks, test_checkpoint_claims_page_of_another_disk)
{
   init_cache(data, 64);
   test_disk *disk  = create_disk(1, 1);
   test_disk *other = create_disk(2, 1);
   mount_disk(disk, &data->cc);
   mount_disk(other, &data->cc);
   write_all_pages(disk);
   cache_flush(disk_cache(disk));
   ASSERT_TRUE(SUCCESS(cache_evict(disk_cache(disk), FALSE)));
   write_page(disk, 0);

   race r = {.disk = disk, .other = other, .page_no = 0};
   data->cc.before_writeback_claim_arg = &r;
   data->cc.before_writeback_claim     = replace_the_page;
   ASSERT_TRUE(SUCCESS(cache_writeback_dirty(disk_cache(disk))));
   data->cc.before_writeback_claim = NULL;
   ASSERT_TRUE(r.done);

   cache_flush(disk_cache(other));
   check_disk(disk);
   check_disk(other);
   clockcache_unmount(&disk->handle);
   clockcache_unmount(&other->handle);
   destroy_disk(disk);
   destroy_disk(other);
   clockcache_deinit(&data->cc);
}
#endif
