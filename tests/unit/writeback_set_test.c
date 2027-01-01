// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * writeback_set_test.c --
 *
 *     Unit tests for the writeback set (src/writeback_set.c).
 *
 *     These drive a bare clockcache: allocate pages, dirty them, and check that
 *     a set issues their writes, waits for completion, and makes them durable.
 *     The observable that matters is cache_count_dirty() -- if
 *     writeback_set_wait() returned before the writes landed, pages would still
 *     be dirty afterwards.
 */

#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.

#include "functional/test.h"
#include "splinterdb/data.h"
#include "../config.h"
#include "platform_io.h"
#include "platform_units.h"
#include "platform_sleep.h"
#include "rc_allocator.h"
#include "one_disk_cache.h"
// For the init_*_config_from_master_config() helpers.
#include "btree_test_common.h"
#include "writeback_set.h"
#include "poison.h"

CTEST_DATA(writeback_set)
{
   master_config     master_cfg;
   data_config      *data_cfg;
   io_config         io_cfg;
   allocator_config  allocator_cfg;
   clockcache_config cache_cfg;

   platform_heap_id hid;
   io_handle       *io;
   rc_allocator     al;
   one_disk_cache   cc;
};

CTEST_SETUP(writeback_set)
{
   ASSERT_EQUAL(0, platform_register_thread());
   config_set_defaults(&data->master_cfg);
   data->master_cfg.cache_capacity = MiB_TO_B(64);
   data->data_cfg                  = test_data_config;

   if (!SUCCESS(
          config_parse(&data->master_cfg, 1, Ctest_argc, (char **)Ctest_argv))
       || !init_data_config_from_master_config(data->data_cfg,
                                               &data->master_cfg)
       || !init_io_config_from_master_config(&data->io_cfg, &data->master_cfg)
       || !init_rc_allocator_config_from_master_config(
          &data->allocator_cfg, &data->master_cfg, &data->io_cfg)
       || !init_clockcache_config_from_master_config(&data->cache_cfg,
                                                     &data->master_cfg))
   {
      ASSERT_TRUE(FALSE, "Failed to parse args\n");
   }

   if (!SUCCESS(platform_heap_create(platform_get_module_id(),
                                     512 * MiB,
                                     data->master_cfg.use_shmem,
                                     &data->hid)))
   {
      ASSERT_TRUE(FALSE, "Failed to init heap\n");
   }

   data->io = io_handle_create(&data->io_cfg, data->hid);
   ASSERT_NOT_NULL(data->io);

   ASSERT_TRUE(SUCCESS(rc_allocator_init(&data->al,
                                         &data->allocator_cfg,
                                         data->io,
                                         data->hid,
                                         platform_get_module_id())));
   ASSERT_TRUE(SUCCESS(one_disk_cache_init(&data->cc,
                                           &data->cache_cfg,
                                           data->io,
                                           (allocator *)&data->al,
                                           "test",
                                           data->hid,
                                           platform_get_module_id())));
}

CTEST_TEARDOWN(writeback_set)
{
   one_disk_cache_deinit(&data->cc);
   rc_allocator_deinit(&data->al);
   io_handle_destroy(data->io);
   platform_heap_destroy(&data->hid);
   platform_deregister_thread();
}

/*
 * One extent, deliberately. Issuing many writes before waiting is *less*
 * sensitive, not more: each submission to the io layer tends to reap earlier
 * completions, so a large set cleans itself during the issue phase and a
 * writeback_set_wait() that never waited would still look correct. Keeping the
 * issue phase short leaves the completions genuinely outstanding when wait() is
 * called.
 */

/*
 * Allocate one extent's worth of pages and dirty every one of them. Returns the
 * extent's base address; page i is at base + i * page_size.
 */
static uint64
alloc_and_dirty_extent(one_disk_cache *cc, rc_allocator *al)
{
   uint64          base_addr;
   platform_status rc =
      allocator_alloc((allocator *)al, &base_addr, PAGE_TYPE_MISC);
   ASSERT_TRUE(SUCCESS(rc));

   cache *ccp       = (cache *)cc;
   uint64 page_size = cache_config_page_size(cache_get_config(ccp));
   uint64 pages_per_extent =
      cache_config_pages_per_extent(cache_get_config(ccp));

   for (uint64 i = 0; i < pages_per_extent; i++) {
      uint64       addr = base_addr + i * page_size;
      page_handle  storage;
      page_handle *page = cache_alloc(ccp, addr, PAGE_TYPE_MISC, &storage);
      ASSERT_NOT_NULL(page);
      // cache_alloc hands back a dirty, write-locked page.
      memset(page_handle_data(page), (int)(i & 0xff), page_size);
      cache_unlock(ccp, page);
      cache_unclaim(ccp, page);
      cache_unget(ccp, page);
   }
   return base_addr;
}

/* Reject submissions synchronously, as io_submit() does on a hard error.
 * Preserve the real backend's iovec bookkeeping and state cleanup. */
static const io_ops      *submission_saved_ops;
static io_ops             submission_io_ops;
static io_async_state_ops submission_state_ops;
static uint64             submission_rejections;

static async_status
reject_submission(io_async_state *state)
{
   submission_rejections++;
   return ASYNC_STATUS_DONE;
}

static platform_status
rejected_submission_result(io_async_state *state)
{
   return STATUS_IO_ERROR;
}

static platform_status
reject_write_init(io_async_state   *state,
                  uint64            buffer_size,
                  io_handle        *io,
                  io_async_cmd      cmd,
                  uint64            addr,
                  async_callback_fn callback,
                  void             *callback_arg)
{
   platform_status rc = submission_saved_ops->async_state_init(
      state, buffer_size, io, cmd, addr, callback, callback_arg);
   if (SUCCESS(rc) && cmd == io_async_pwritev) {
      submission_state_ops            = *state->ops;
      submission_state_ops.run        = reject_submission;
      submission_state_ops.get_result = rejected_submission_result;
      state->ops                      = &submission_state_ops;
   }
   return rc;
}

static void
reject_write_submissions(io_handle *io)
{
   io_wait_all(io);
   submission_saved_ops               = io->ops;
   submission_io_ops                  = *io->ops;
   submission_io_ops.async_state_init = reject_write_init;
   submission_rejections              = 0;
   io->ops                            = &submission_io_ops;
}

static void
assert_failed_request(writeback_set *set)
{
   ASSERT_EQUAL(1, writeback_set_num_requests(set));
   writeback_set_entry *entry = vector_get_ptr(&set->entries, 0);
   /* Check before waiting so a regression fails instead of hanging. */
   ASSERT_EQUAL(CACHE_WRITEBACK_FAILED,
                cache_writeback_get_status(set->cc, &entry->request));
   ASSERT_TRUE(STATUS_IS_EQ(writeback_set_wait(set), STATUS_IO_ERROR));
}

CTEST2(writeback_set, test_rejected_page_submission)
{
   cache *ccp       = (cache *)&data->cc;
   uint64 num_pages = cache_config_pages_per_extent(cache_get_config(ccp));
   uint64 base_addr = alloc_and_dirty_extent(&data->cc, &data->al);
   writeback_set set;
   writeback_set_init(&set, ccp, data->hid);
   page_handle acquired_page =
      test_cache_get_page(ccp, base_addr, TRUE, PAGE_TYPE_MISC);
   page_handle *page = &acquired_page;

   reject_write_submissions(data->io);
   ASSERT_TRUE(SUCCESS(writeback_set_add_page(&set, page, PAGE_TYPE_MISC)));
   data->io->ops = submission_saved_ops;
   cache_unget(ccp, page);
   ASSERT_EQUAL(1, submission_rejections);
   assert_failed_request(&set);
   ASSERT_EQUAL(num_pages, cache_count_dirty(ccp));

   ASSERT_TRUE(SUCCESS(writeback_set_retry_incomplete(&set)));
   ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
   ASSERT_EQUAL(num_pages - 1, cache_count_dirty(ccp));
   ASSERT_TRUE(SUCCESS(writeback_set_make_durable(&set)));
   writeback_set_deinit(&set);
}

CTEST2(writeback_set, test_rejected_extent_submissions)
{
   cache *ccp       = (cache *)&data->cc;
   uint64 page_size = cache_config_page_size(cache_get_config(ccp));
   uint64 num_pages = cache_config_pages_per_extent(cache_get_config(ccp));
   uint64 base_addr = alloc_and_dirty_extent(&data->cc, &data->al);
   writeback_set set;
   writeback_set_init(&set, ccp, data->hid);

   /* A clean middle page splits the extent into two separate submissions. */
   page_handle acquired_page = test_cache_get_page(
      ccp, base_addr + (num_pages / 2) * page_size, TRUE, PAGE_TYPE_MISC);
   page_handle *page = &acquired_page;
   ASSERT_TRUE(SUCCESS(writeback_set_add_page(&set, page, PAGE_TYPE_MISC)));
   cache_unget(ccp, page);
   ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
   writeback_set_reset(&set);

   reject_write_submissions(data->io);
   ASSERT_TRUE(
      SUCCESS(writeback_set_add_extent(&set, base_addr, PAGE_TYPE_MISC)));
   data->io->ops = submission_saved_ops;
   ASSERT_EQUAL(2, submission_rejections);
   assert_failed_request(&set);
   ASSERT_EQUAL(num_pages - 1, cache_count_dirty(ccp));

   ASSERT_TRUE(SUCCESS(writeback_set_retry_incomplete(&set)));
   ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
   ASSERT_EQUAL(0, cache_count_dirty(ccp));
   ASSERT_TRUE(SUCCESS(writeback_set_make_durable(&set)));
   writeback_set_deinit(&set);
}

CTEST2(writeback_set, test_rejected_cleaner_submission)
{
   cache *ccp       = (cache *)&data->cc;
   uint64 num_pages = cache_config_pages_per_extent(cache_get_config(ccp));
   alloc_and_dirty_extent(&data->cc, &data->al);

   reject_write_submissions(data->io);
   platform_status rc = cache_writeback_dirty(ccp);
   data->io->ops      = submission_saved_ops;
   ASSERT_NOT_EQUAL(0, submission_rejections);
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_IO_ERROR));
   ASSERT_EQUAL(num_pages, cache_count_dirty(ccp));

   ASSERT_TRUE(SUCCESS(cache_writeback_dirty(ccp)));
   ASSERT_EQUAL(0, cache_count_dirty(ccp));
   ASSERT_TRUE(SUCCESS(cache_durable_barrier(ccp)));
}

/*
 * A set of individually added pages is issued, waited for, and made durable,
 * and the pages really are clean afterwards.
 */
CTEST2(writeback_set, test_wait_makes_pages_clean)
{
   cache *ccp       = (cache *)&data->cc;
   uint64 page_size = cache_config_page_size(cache_get_config(ccp));
   uint64 num_pages = cache_config_pages_per_extent(cache_get_config(ccp));

   uint64 base_addr = alloc_and_dirty_extent(&data->cc, &data->al);
   ASSERT_EQUAL(num_pages, cache_count_dirty(ccp));

   writeback_set set;
   writeback_set_init(&set, ccp, data->hid);

   for (uint64 i = 0; i < num_pages; i++) {
      uint64      addr = base_addr + i * page_size;
      page_handle acquired_page =
         test_cache_get_page(ccp, addr, TRUE, PAGE_TYPE_MISC);
      page_handle *page = &acquired_page;
      ASSERT_NOT_NULL(page);
      ASSERT_TRUE(SUCCESS(writeback_set_add_page(&set, page, PAGE_TYPE_MISC)));
      cache_unget(ccp, page);
   }
   ASSERT_EQUAL(num_pages, writeback_set_num_requests(&set));

   ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
   /*
    * Checked before make_durable(), deliberately: wait() is what establishes
    * completion, and letting the barrier run first would give the I/O extra
    * time to land and mask a wait() that did not actually wait.
    */
   ASSERT_EQUAL(0, cache_count_dirty(ccp));

   ASSERT_TRUE(SUCCESS(writeback_set_make_durable(&set)));
   writeback_set_deinit(&set);
}

/* The same, but adding the extent in one call rather than page by page. */
CTEST2(writeback_set, test_add_extent)
{
   cache *ccp = (cache *)&data->cc;

   uint64 base_addr = alloc_and_dirty_extent(&data->cc, &data->al);
   ASSERT_NOT_EQUAL(0, cache_count_dirty(ccp));

   writeback_set set;
   writeback_set_init(&set, ccp, data->hid);

   ASSERT_TRUE(
      SUCCESS(writeback_set_add_extent(&set, base_addr, PAGE_TYPE_MISC)));
   // One request covers the whole extent, however many pages it holds.
   ASSERT_EQUAL(1, writeback_set_num_requests(&set));

   ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
   ASSERT_EQUAL(0, cache_count_dirty(ccp)); // before the barrier; see above

   ASSERT_TRUE(SUCCESS(writeback_set_make_durable(&set)));
   writeback_set_deinit(&set);
}

/* Waiting on an empty set is legal and does nothing. */
CTEST2(writeback_set, test_empty_set)
{
   cache        *ccp = (cache *)&data->cc;
   writeback_set set;
   writeback_set_init(&set, ccp, data->hid);

   ASSERT_EQUAL(0, writeback_set_num_requests(&set));
   ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
   ASSERT_TRUE(SUCCESS(writeback_set_make_durable(&set)));

   writeback_set_deinit(&set);
}

/*
 * Adding an already-clean page is a no-op the set still accounts for: the
 * request carries gen == 0, and waiting on it completes immediately.
 */
CTEST2(writeback_set, test_add_clean_page)
{
   cache *ccp       = (cache *)&data->cc;
   uint64 page_size = cache_config_page_size(cache_get_config(ccp));
   uint64 num_pages = cache_config_pages_per_extent(cache_get_config(ccp));

   uint64 base_addr = alloc_and_dirty_extent(&data->cc, &data->al);

   // Clean everything first, so the pages below are already written back.
   writeback_set flush;
   writeback_set_init(&flush, ccp, data->hid);
   ASSERT_TRUE(
      SUCCESS(writeback_set_add_extent(&flush, base_addr, PAGE_TYPE_MISC)));
   ASSERT_TRUE(SUCCESS(writeback_set_wait(&flush)));
   writeback_set_deinit(&flush);
   ASSERT_EQUAL(0, cache_count_dirty(ccp));

   writeback_set set;
   writeback_set_init(&set, ccp, data->hid);
   for (uint64 i = 0; i < num_pages; i++) {
      uint64      addr = base_addr + i * page_size;
      page_handle acquired_page =
         test_cache_get_page(ccp, addr, TRUE, PAGE_TYPE_MISC);
      page_handle *page = &acquired_page;
      ASSERT_NOT_NULL(page);
      ASSERT_TRUE(SUCCESS(writeback_set_add_page(&set, page, PAGE_TYPE_MISC)));
      cache_unget(ccp, page);
   }

   ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
   ASSERT_EQUAL(0, cache_count_dirty(ccp)); // before the barrier; see above

   ASSERT_TRUE(SUCCESS(writeback_set_make_durable(&set)));
   writeback_set_deinit(&set);
}

/*
 * A set may be reused across rounds: dirty, flush, dirty again, flush again.
 * Catches a wait() that trusted stale receipts from an earlier round.
 */
CTEST2(writeback_set, test_repeated_rounds)
{
   cache *ccp       = (cache *)&data->cc;
   uint64 page_size = cache_config_page_size(cache_get_config(ccp));
   uint64 num_pages = cache_config_pages_per_extent(cache_get_config(ccp));

   uint64 base_addr = alloc_and_dirty_extent(&data->cc, &data->al);

   for (uint64 round = 0; round < 4; round++) {
      if (round > 0) {
         // Re-dirty every page.
         for (uint64 i = 0; i < num_pages; i++) {
            uint64      addr = base_addr + i * page_size;
            page_handle acquired_page =
               test_cache_get_claimed_page(ccp, addr, PAGE_TYPE_MISC);
            page_handle *page = &acquired_page;
            ASSERT_NOT_NULL(page);
            cache_lock(ccp, page);
            memset(page_handle_data(page), (int)(round & 0xff), page_size);
            cache_unlock(ccp, page);
            cache_unclaim(ccp, page);
            cache_unget(ccp, page);
         }
         ASSERT_NOT_EQUAL(0, cache_count_dirty(ccp));
      }

      writeback_set set;
      writeback_set_init(&set, ccp, data->hid);
      ASSERT_TRUE(
         SUCCESS(writeback_set_add_extent(&set, base_addr, PAGE_TYPE_MISC)));
      ASSERT_TRUE(SUCCESS(writeback_set_wait(&set)));
      ASSERT_EQUAL(0, cache_count_dirty(ccp)); // before the barrier; see above
      ASSERT_TRUE(SUCCESS(writeback_set_make_durable(&set)));
      writeback_set_deinit(&set);
   }
}

/* Exercise cache read failures below the cache API, including shared loading
 * entries. A timeout (rather than EIO) verifies exact status propagation. */
static const io_ops      *read_saved_ops;
static io_ops             read_fault_ops;
static io_async_state_ops read_fault_state_ops;
static async_callback_fn  read_fault_callback;
static void              *read_fault_callback_arg;
static bool32             read_fault_complete;
static bool32             read_fault_reject_init;
static bool32             read_fault_reject_append;
static uint64             read_fault_attempts;

static platform_status
reject_read(io_handle *io, void *buf, uint64 bytes, uint64 addr)
{
   read_fault_attempts++;
   return STATUS_TIMEDOUT;
}

static async_status
read_fault_run(io_async_state *state)
{
   return read_fault_complete ? ASYNC_STATUS_DONE : ASYNC_STATUS_RUNNING;
}

static platform_status
read_fault_result(io_async_state *state)
{
   return STATUS_TIMEDOUT;
}

static platform_status
read_fault_append(io_async_state *state, void *buf)
{
   return STATUS_NO_MEMORY;
}

static platform_status
read_fault_init(io_async_state   *state,
                uint64            buffer_size,
                io_handle        *io,
                io_async_cmd      cmd,
                uint64            addr,
                async_callback_fn callback,
                void             *callback_arg)
{
   if (cmd == io_async_preadv) {
      read_fault_attempts++;
   }
   if (cmd == io_async_preadv && read_fault_reject_init) {
      return STATUS_NO_MEMORY;
   }
   platform_status rc = read_saved_ops->async_state_init(
      state, buffer_size, io, cmd, addr, callback, callback_arg);
   if (SUCCESS(rc) && cmd == io_async_preadv) {
      read_fault_state_ops            = *state->ops;
      read_fault_state_ops.run        = read_fault_run;
      read_fault_state_ops.get_result = read_fault_result;
      if (read_fault_reject_append) {
         read_fault_state_ops.append_page = read_fault_append;
      }
      state->ops              = &read_fault_state_ops;
      read_fault_callback     = callback;
      read_fault_callback_arg = callback_arg;
   }
   return rc;
}

static void
read_fault_install(io_handle *io)
{
   io_wait_all(io);
   read_saved_ops                  = io->ops;
   read_fault_ops                  = *io->ops;
   read_fault_ops.read             = reject_read;
   read_fault_ops.async_state_init = read_fault_init;
   read_fault_complete             = FALSE;
   read_fault_reject_init          = FALSE;
   read_fault_reject_append        = FALSE;
   read_fault_attempts             = 0;
   io->ops                         = &read_fault_ops;
}

static void
read_ready(void *arg)
{
   bool32 *ready = arg;
   *ready        = TRUE;
}

static void
assert_cache_rejects_address(cache *cc, uint64 addr)
{
   for (unsigned blocking = 0; blocking <= 1; blocking++) {
      page_handle page = {.page = (cache_page *)1};
      ASSERT_TRUE(
         STATUS_IS_EQ(cache_get(cc, addr, blocking, PAGE_TYPE_MISC, &page),
                      STATUS_BAD_PARAM));
      ASSERT_TRUE(page_handle_is_null(&page));
      cache_assert_free(cc);
   }

   page_get_async_state_buffer state;
   bool32                      ready = FALSE;
   cache_get_async_state_init(
      &state, cc, addr, PAGE_TYPE_MISC, read_ready, &ready);
   ASSERT_EQUAL(ASYNC_STATUS_DONE, cache_get_async(&state));
   page_handle page = {.page = (cache_page *)1};
   ASSERT_TRUE(STATUS_IS_EQ(cache_get_async_state_result(&state, &page),
                            STATUS_BAD_PARAM));
   ASSERT_TRUE(page_handle_is_null(&page));
   ASSERT_FALSE(ready);
   cache_assert_free(cc);

   /* Invalid speculative hints must not abort before the demand read can
    * return its error, nor publish a loading entry or issue any read. */
   cache_prefetch_page(cc, addr, PAGE_TYPE_MISC);
   cache_prefetch(cc, addr, PAGE_TYPE_MISC);
   cache_assert_free(cc);
}

static void
assert_cache_reads_address(cache *cc, uint64 addr)
{
   page_handle page;
   ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &page)));
   ASSERT_EQUAL(addr, page_handle_addr(&page));
   ASSERT_EQUAL(0, (unsigned char)page_handle_data(&page)[0]);
   cache_unget(cc, &page);
   ASSERT_TRUE(SUCCESS(cache_get(cc, addr, FALSE, PAGE_TYPE_MISC, &page)));
   cache_unget(cc, &page);

   page_get_async_state_buffer state;
   bool32                      ready = FALSE;
   cache_get_async_state_init(
      &state, cc, addr, PAGE_TYPE_MISC, read_ready, &ready);
   ASSERT_EQUAL(ASYNC_STATUS_DONE, cache_get_async(&state));
   ASSERT_TRUE(SUCCESS(cache_get_async_state_result(&state, &page)));
   ASSERT_EQUAL(addr, page_handle_addr(&page));
   cache_unget(cc, &page);
   cache_assert_free(cc);
}

CTEST2(writeback_set, test_cache_invalid_address_shapes)
{
   cache *cc          = (cache *)&data->cc;
   uint64 addr        = alloc_and_dirty_extent(&data->cc, &data->al);
   uint64 page_size   = cache_page_size(cc);
   uint64 extent_size = cache_extent_size(cc);
   uint64 capacity    = allocator_get_capacity((allocator *)&data->al);
   uint64 invalid[]   = {0,
                         page_size,
                         extent_size - page_size,
                         addr + 1,
                         addr + page_size - 1,
                         capacity,
                         capacity + page_size,
                         UINT64_MAX - (page_size - 1),
                         UINT64_MAX};

   /* Check misalignment with the containing page both resident and absent.
    * The largest aligned address also catches overflow-prone end checks. */
   for (unsigned resident = 0; resident < 2; resident++) {
      read_fault_install(data->io);
      read_fault_reject_init = TRUE;
      for (unsigned i = 0; i < ARRAY_SIZE(invalid); i++) {
         assert_cache_rejects_address(cc, invalid[i]);
      }
      data->io->ops = read_saved_ops;
      ASSERT_EQUAL(0, read_fault_attempts);
      assert_cache_reads_address(cc, addr);
      cache_flush(cc);
      ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   }
}

CTEST2(writeback_set, test_cache_unallocated_and_freed_addresses)
{
   cache     *cc          = (cache *)&data->cc;
   allocator *al          = (allocator *)&data->al;
   uint64     page_size   = cache_page_size(cc);
   uint64     extent_size = cache_extent_size(cc);
   uint64     unallocated = allocator_get_capacity(al) - extent_size;
   ASSERT_EQUAL(AL_FREE, allocator_get_refcount(al, unallocated));

   uint64 freed = alloc_and_dirty_extent(&data->cc, &data->al);
   assert_cache_reads_address(cc, freed);
   ASSERT_EQUAL(AL_NO_REFS, allocator_dec_ref(al, freed, PAGE_TYPE_MISC));
   cache_extent_discard(cc, freed, PAGE_TYPE_MISC);
   ASSERT_EQUAL(AL_FREE, allocator_dec_ref(al, freed, PAGE_TYPE_MISC));

   read_fault_install(data->io);
   read_fault_reject_init = TRUE;
   uint64 invalid[]       = {unallocated,
                             unallocated + extent_size - page_size,
                             freed,
                             freed + extent_size - page_size};
   for (unsigned i = 0; i < ARRAY_SIZE(invalid); i++) {
      assert_cache_rejects_address(cc, invalid[i]);
   }
   data->io->ops = read_saved_ops;
   ASSERT_EQUAL(0, read_fault_attempts);

   /* Failed reads must not poison admission or subsequent disk reads. */
   uint64 retry = alloc_and_dirty_extent(&data->cc, &data->al);
   assert_cache_reads_address(cc, retry);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   assert_cache_reads_address(cc, retry);
}

CTEST2(writeback_set, test_cache_sync_read_error_and_retry)
{
   cache *cc   = (cache *)&data->cc;
   uint64 addr = alloc_and_dirty_extent(&data->cc, &data->al);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   page_handle page = {.page = (cache_page *)1};
   ASSERT_TRUE(STATUS_IS_EQ(cache_get(cc, addr, FALSE, PAGE_TYPE_MISC, &page),
                            STATUS_BUSY));
   ASSERT_TRUE(page_handle_is_null(&page));
   read_fault_install(data->io);
   platform_status rc = cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &page);
   data->io->ops      = read_saved_ops;
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_TIMEDOUT));
   ASSERT_TRUE(page_handle_is_null(&page));
   cache_assert_free(cc);
   ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &page)));
   ASSERT_EQUAL(addr, page_handle_addr(&page));
   ASSERT_EQUAL(0, (unsigned char)page_handle_data(&page)[0]);
   cache_unget(cc, &page);
}

CTEST2(writeback_set, test_cache_async_read_setup_failures)
{
   cache *cc   = (cache *)&data->cc;
   uint64 addr = alloc_and_dirty_extent(&data->cc, &data->al);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   for (unsigned fail_step = 0; fail_step < 3; fail_step++) {
      read_fault_install(data->io);
      read_fault_reject_init   = fail_step == 0;
      read_fault_reject_append = fail_step == 1;
      read_fault_complete      = fail_step == 2;
      page_get_async_state_buffer state;
      bool32                      ready = FALSE;
      cache_get_async_state_init(
         &state, cc, addr, PAGE_TYPE_MISC, read_ready, &ready);
      ASSERT_EQUAL(ASYNC_STATUS_DONE, cache_get_async(&state));
      page_handle     page;
      platform_status rc = cache_get_async_state_result(&state, &page);
      data->io->ops      = read_saved_ops;
      ASSERT_TRUE(
         STATUS_IS_EQ(rc, fail_step == 2 ? STATUS_TIMEDOUT : STATUS_NO_MEMORY));
      ASSERT_TRUE(page_handle_is_null(&page));
      cache_assert_free(cc);
   }
   page_handle page;
   ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &page)));
   cache_unget(cc, &page);
}

CTEST2(writeback_set, test_cache_failed_load_wakes_waiters)
{
   cache *cc   = (cache *)&data->cc;
   uint64 addr = alloc_and_dirty_extent(&data->cc, &data->al);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   read_fault_install(data->io);
   page_get_async_state_buffer states[3];
   bool32                      ready[3] = {FALSE};
   for (unsigned i = 0; i < ARRAY_SIZE(states); i++) {
      cache_get_async_state_init(
         &states[i], cc, addr, PAGE_TYPE_MISC, read_ready, &ready[i]);
      ASSERT_EQUAL(ASYNC_STATUS_RUNNING, cache_get_async(&states[i]));
   }
   /* The first operation owns I/O; the others wait on its cache entry. */
   read_fault_complete = TRUE;
   read_fault_callback(read_fault_callback_arg);
   data->io->ops = read_saved_ops;
   for (unsigned i = 0; i < ARRAY_SIZE(states); i++) {
      ASSERT_TRUE(ready[i]);
      while (cache_get_async(&states[i]) != ASYNC_STATUS_DONE) {
         cache_cleanup(cc);
      }
      page_handle     page;
      platform_status rc = cache_get_async_state_result(&states[i], &page);
      if (i == 0) {
         ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_TIMEDOUT));
         ASSERT_TRUE(page_handle_is_null(&page));
      } else {
         /* Queued readers retry identity/readiness after a wakeup. */
         ASSERT_TRUE(SUCCESS(rc));
         ASSERT_EQUAL(addr, page_handle_addr(&page));
         ASSERT_EQUAL(0, (unsigned char)page_handle_data(&page)[0]);
         cache_unget(cc, &page);
      }
   }
   cache_assert_free(cc);
}

static const cache_ops *reclaim_saved_ops;
static cache_ops        reclaim_fault_ops;
static uint64           reclaim_failed_addr;
static uint64           reclaim_reads;

static platform_status
reclaim_fail_second_read(cache       *cc,
                         uint64       addr,
                         bool32       blocking,
                         page_type    type,
                         page_handle *page)
{
   if (addr == reclaim_failed_addr && ++reclaim_reads == 2) {
      *page = (page_handle){0};
      return STATUS_TIMEDOUT;
   }
   return reclaim_saved_ops->page_get(cc, addr, blocking, type, page);
}

CTEST2(writeback_set, test_partial_reclamation_requires_recovery)
{
   cache     *cc = (cache *)&data->cc;
   allocator *al = (allocator *)&data->al;
   uint64     meta_head;
   ASSERT_TRUE(SUCCESS(allocator_alloc(al, &meta_head, PAGE_TYPE_MISC)));
   mini_allocator mini;
   ASSERT_TRUE(
      SUCCESS(mini_init(&mini, cc, meta_head, 0, 1, PAGE_TYPE_MISC, NULL)));
   uint64 first_extent = 0;
   uint64 last_extent;
   do {
      ASSERT_TRUE(SUCCESS(mini_alloc_extent(&mini, 0, &last_extent, NULL)));
      if (first_extent == 0) {
         first_extent = last_extent;
      }
   } while (mini.meta_tail == meta_head);
   mini_release(&mini);
   reclaim_saved_ops          = cc->ops;
   reclaim_fault_ops          = *cc->ops;
   reclaim_fault_ops.page_get = reclaim_fail_second_read;
   reclaim_failed_addr        = mini.meta_tail;
   reclaim_reads              = 0;
   cc->ops                    = &reclaim_fault_ops;
   /* The validation pass succeeds. The release pass frees the first page's
    * extents and then fails, making a restart from the head unsafe. */
   ASSERT_EQUAL(0, mini_dec_ref(cc, meta_head, PAGE_TYPE_MISC));
   cc->ops = reclaim_saved_ops;
   ASSERT_EQUAL(2, reclaim_reads);
   ASSERT_EQUAL(AL_FREE, allocator_get_refcount(al, first_extent));
   ASSERT_EQUAL(AL_ONE_REF, allocator_get_refcount(al, last_extent));
   ASSERT_TRUE(STATUS_IS_EQ(allocator_reclamation_status(al), STATUS_TIMEDOUT));
   uint64 state_addr = UINT64_MAX;
   ASSERT_TRUE(
      STATUS_IS_EQ(allocator_persist(al, &state_addr), STATUS_TIMEDOUT));
   ASSERT_EQUAL(0, state_addr);
   cache_assert_free(cc);

   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   /* An empty reachable-root set does not visit the abandoned metadata. */
   ASSERT_TRUE(SUCCESS(allocator_recovery_begin(al)));
   allocator_recovery_finish(al);
   ASSERT_EQUAL(AL_FREE, allocator_get_refcount(al, meta_head));
   ASSERT_EQUAL(AL_FREE, allocator_get_refcount(al, last_extent));
   ASSERT_TRUE(SUCCESS(allocator_reclamation_status(al)));
}

CTEST2(writeback_set, test_failed_prefetch_leaves_demand_read_retryable)
{
   cache *cc   = (cache *)&data->cc;
   uint64 addr = alloc_and_dirty_extent(&data->cc, &data->al);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   for (unsigned fail_step = 0; fail_step < 3; fail_step++) {
      read_fault_install(data->io);
      read_fault_reject_init   = fail_step == 0;
      read_fault_reject_append = fail_step == 1;
      read_fault_complete      = TRUE;
      cache_prefetch(cc, addr, PAGE_TYPE_MISC);
      data->io->ops = read_saved_ops;
      cache_assert_free(cc);
      page_handle page;
      ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &page)));
      ASSERT_EQUAL(0, (unsigned char)page_handle_data(&page)[0]);
      cache_unget(cc, &page);
      ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   }
}

CTEST2(writeback_set, test_prefetch_with_one_free_slot)
{
   uint64 addr = alloc_and_dirty_extent(&data->cc, &data->al);
   cache_flush(&data->cc.disk.super);
   ASSERT_TRUE(SUCCESS(cache_evict(&data->cc.disk.super, FALSE)));

   // Use a single clock batch so its index never wraps.
   const uint64      page_size = data->io_cfg.page_size;
   clockcache_config cfg;
   clockcache_config_init(
      &cfg, page_size, data->io_cfg.extent_size, 64 * page_size, NULL);
   one_disk_cache small;
   ASSERT_TRUE(SUCCESS(one_disk_cache_init(&small,
                                           &cfg,
                                           data->io,
                                           (allocator *)&data->al,
                                           "prefetch",
                                           data->hid,
                                           platform_get_module_id())));
   clockcache *clock    = &small.clock;
   cache      *cc       = &small.disk.super;
   small.disk.use_stats = TRUE;
   cache_stats *stats   = &small.disk.stats[stats_stripe(platform_get_tid())];
   ASSERT_EQUAL_U(1, cfg.batch_capacity);

   // Model another caller publishing a hint just before a cleaner claims
   // the only batch. Prefetch must still give up without stealing the lock.
   uint32 *hint =
      &clock->free_hand[platform_get_tid() % CC_FREE_HAND_STRIPES].batch;
   ASSERT_EQUAL_U(UINT32_MAX, __atomic_load_n(hint, __ATOMIC_RELAXED));
   __atomic_store_n(hint, 0, __ATOMIC_RELAXED);
   clock->batches[0].busy = TRUE;
   cache_prefetch_page(cc, addr, PAGE_TYPE_MISC);
   ASSERT_TRUE(clock->batches[0].busy);
   ASSERT_EQUAL_U(0, stats_load(&stats->prefetches_issued[PAGE_TYPE_MISC]));
   clock->batches[0].busy = FALSE;
   __atomic_store_n(hint, UINT32_MAX, __ATOMIC_RELAXED);

   page_handle guards[63];
   uint64      base = 0;
   for (uint64 i = 0; i < ARRAY_SIZE(guards); i++) {
      uint64 offset = i % cfg.pages_per_extent;
      if (offset == 0) {
         ASSERT_TRUE(SUCCESS(
            allocator_alloc(cache_get_allocator(cc), &base, PAGE_TYPE_MISC)));
      }
      cache_alloc(cc, base + offset * page_size, PAGE_TYPE_MISC, &guards[i]);
      memset(page_handle_data(&guards[i]), 0, page_size);
   }
   ASSERT_EQUAL_U(0, __atomic_load_n(hint, __ATOMIC_RELAXED));
   ASSERT_FALSE(clock->batches[0].busy);

   // Hold the first completion past the retry. The partial read must be
   // submitted even though the rest of the extent cannot be admitted.
   read_fault_install(data->io);
   cache_prefetch(cc, addr, PAGE_TYPE_MISC);
   ASSERT_EQUAL_U(1, stats_load(&stats->prefetches_issued[PAGE_TYPE_MISC]));
   ASSERT_EQUAL_U(1, stats_load(&stats->page_reads[PAGE_TYPE_MISC]));
   read_fault_complete = TRUE;
   read_fault_callback(read_fault_callback_arg);
   data->io->ops = read_saved_ops;

   // With completions enabled the same slot can service every page.
   cache_reset_stats(cc);
   cache_prefetch(cc, addr, PAGE_TYPE_MISC);
   io_wait_all(data->io);
   ASSERT_EQUAL_U(cfg.pages_per_extent,
                  stats_load(&stats->prefetches_issued[PAGE_TYPE_MISC]));
   ASSERT_EQUAL_U(cfg.pages_per_extent,
                  stats_load(&stats->page_reads[PAGE_TYPE_MISC]));
   uint64      last = cfg.pages_per_extent - 1;
   page_handle page =
      test_cache_get_page(cc, addr + last * page_size, FALSE, PAGE_TYPE_MISC);
   ASSERT_EQUAL_U(last, (uint8)page_handle_data(&page)[0]);
   cache_unget(cc, &page);
   for (uint64 i = 0; i < ARRAY_SIZE(guards); i++) {
      cache_unlock(cc, &guards[i]);
      cache_unclaim(cc, &guards[i]);
      cache_unget(cc, &guards[i]);
   }
   cache_assert_free(cc);
   one_disk_cache_deinit(&small);
}

typedef struct sync_read_waiter {
   cache          *cc;
   uint64          addr;
   platform_status rc;
   page_handle     page;
} sync_read_waiter;

static void
sync_read_wait_for_load(void *arg)
{
   sync_read_waiter *waiter = arg;
   waiter->rc =
      cache_get(waiter->cc, waiter->addr, TRUE, PAGE_TYPE_MISC, &waiter->page);
   if (SUCCESS(waiter->rc)) {
      cache_unget(waiter->cc, &waiter->page);
   }
}

CTEST2(writeback_set, test_failed_load_releases_synchronous_waiter)
{
   cache *cc   = (cache *)&data->cc;
   uint64 addr = alloc_and_dirty_extent(&data->cc, &data->al);
   cache_flush(cc);
   ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
   read_fault_install(data->io);
   page_get_async_state_buffer state;
   bool32                      ready = FALSE;
   cache_get_async_state_init(
      &state, cc, addr, PAGE_TYPE_MISC, read_ready, &ready);
   ASSERT_EQUAL(ASYNC_STATUS_RUNNING, cache_get_async(&state));
   /* The async owner holds this entry stable. Wait until the synchronous
    * reader owns its reference before publishing the failed completion. */
   uint32           entry   = test_find_entry(&data->cc.disk, addr);
   page_handle      loading = {.page = &data->cc.clock.entry[entry].page};
   sync_read_waiter waiter  = {.cc = cc, .addr = addr};
   platform_thread  thread;
   ASSERT_TRUE(SUCCESS(platform_thread_create(
      &thread, FALSE, sync_read_wait_for_load, &waiter, data->hid)));
   timestamp start = platform_get_timestamp();
   while (cache_get_read_ref(cc, &loading) < 2
          && platform_timestamp_elapsed(start) < SEC_TO_NSEC(5))
   {
      platform_sleep_ns(USEC_TO_NSEC(50));
   }
   bool32 waiting      = cache_get_read_ref(cc, &loading) >= 2;
   read_fault_complete = TRUE;
   read_fault_callback(read_fault_callback_arg);
   ASSERT_TRUE(SUCCESS(platform_thread_join(&thread)));
   ASSERT_EQUAL(ASYNC_STATUS_DONE, cache_get_async(&state));
   page_handle     page;
   platform_status owner_rc = cache_get_async_state_result(&state, &page);
   data->io->ops            = read_saved_ops;
   ASSERT_TRUE(waiting);
   ASSERT_TRUE(STATUS_IS_EQ(owner_rc, STATUS_TIMEDOUT));
   ASSERT_TRUE(STATUS_IS_EQ(waiter.rc, STATUS_TIMEDOUT));
   ASSERT_TRUE(page_handle_is_null(&waiter.page));
   cache_assert_free(cc);
}

typedef struct page_handoff {
   cache                       *cc;
   page_handle                 *page;
   threadid                     source_tid;
   threadid                     receiver_tid;
   bool32                       allocated;
   page_get_async_state_buffer *async_result;
   platform_status              rc;
} page_handoff;

static void
page_handoff_receive(void *arg)
{
   page_handoff *handoff = arg;
   cache        *cc      = handoff->cc;
   handoff->receiver_tid = platform_get_tid();
   if (handoff->async_result != NULL) {
      handoff->rc =
         cache_get_async_state_result(handoff->async_result, handoff->page);
      platform_assert_status_ok(handoff->rc);
   }
   if (handoff->allocated) {
      wait_note_acquired(WAIT_RESOURCE_PAGE_CLAIM);
      cache_unlock(cc, handoff->page);
      cache_unclaim(cc, handoff->page);
   }
   /* A second acquisition must not overwrite the first handle's receipt,
    * including when the first handle came directly from cache_alloc(). */
   page_handle second;
   handoff->rc = cache_get(
      cc, page_handle_addr(handoff->page), TRUE, PAGE_TYPE_MISC, &second);
   if (!SUCCESS(handoff->rc)) {
      cache_unget(cc, handoff->page);
      return;
   }
   platform_assert(second.read_ref_stripe
                   == handoff->receiver_tid % CC_RC_WIDTH);
   platform_assert(handoff->page->read_ref_stripe
                   == handoff->source_tid % CC_RC_WIDTH);
   cache_unget(cc, &second);
   platform_assert(cache_try_claim(cc, handoff->page));
   cache_lock(cc, handoff->page);
   page_handle_data(handoff->page)[0] = 42;
   cache_unlock(cc, handoff->page);
   cache_unclaim(cc, handoff->page);
   cache_unget(cc, handoff->page);
}

CTEST2(writeback_set, test_page_handle_thread_handoff)
{
   cache *cc               = (cache *)&data->cc;
   uint64 addr             = alloc_and_dirty_extent(&data->cc, &data->al);
   data->cc.disk.use_stats = TRUE;
   for (unsigned mode = 0; mode < 3; mode++) {
      cache_reset_stats(cc);
      page_handle                 owned;
      page_get_async_state_buffer state;
      page_handle                *page = &owned;
      if (mode == 0) {
         ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, page)));
      } else if (mode == 1) {
         cache_flush(cc);
         ASSERT_TRUE(SUCCESS(cache_evict(cc, FALSE)));
         bool32 ready = FALSE;
         cache_get_async_state_init(
            &state, cc, addr, PAGE_TYPE_MISC, read_ready, &ready);
         while (cache_get_async(&state) != ASYNC_STATUS_DONE) {
            cache_cleanup(cc);
         }
         /* Extract the completed result on the receiving thread, below. */
      } else {
         uint64 allocated_addr;
         ASSERT_TRUE(SUCCESS(allocator_alloc(
            (allocator *)&data->al, &allocated_addr, PAGE_TYPE_MISC)));
         page = cache_alloc(cc, allocated_addr, PAGE_TYPE_MISC, &owned);
         memset(page_handle_data(page), 0, cache_page_size(cc));
      }
      uint64       page_addr = mode == 1 ? addr : page_handle_addr(page);
      page_handoff handoff   = {.cc           = cc,
                                .page         = page,
                                .source_tid   = platform_get_tid(),
                                .allocated    = mode == 2,
                                .async_result = mode == 1 ? &state : NULL};
      if (handoff.allocated) {
         wait_note_released(WAIT_RESOURCE_PAGE_CLAIM);
      }
      platform_thread thread;
      ASSERT_TRUE(SUCCESS(platform_thread_create(
         &thread, FALSE, page_handoff_receive, &handoff, data->hid)));
      ASSERT_TRUE(SUCCESS(platform_thread_join(&thread)));
      ASSERT_TRUE(SUCCESS(handoff.rc));
      ASSERT_NOT_EQUAL(handoff.source_tid % CC_RC_WIDTH,
                       handoff.receiver_tid % CC_RC_WIDTH);
      // The receiver always gets a second reference. Its hit must survive
      // thread exit, even when both threads update the same statistics stripe.
      uint64 source   = stats_stripe(handoff.source_tid);
      uint64 receiver = stats_stripe(handoff.receiver_tid);
      for (uint64 i = 0; i < STATS_STRIPES; i++) {
         const cache_stats *stats = &data->cc.disk.stats[i];
         uint64             hits = (i == receiver) + (mode == 0 && i == source);
         uint64             misses = mode == 1 && i == source;
         ASSERT_EQUAL_U(hits, stats_load(&stats->cache_hits[PAGE_TYPE_MISC]));
         ASSERT_EQUAL_U(misses,
                        stats_load(&stats->cache_misses[PAGE_TYPE_MISC]));
      }
      cache_assert_free(cc);
      ASSERT_TRUE(
         SUCCESS(cache_get(cc, page_addr, TRUE, PAGE_TYPE_MISC, &owned)));
      ASSERT_EQUAL(42, page_handle_data(&owned)[0]);
      cache_unget(cc, &owned);
   }
}

typedef struct exited_handoff {
   cache          *cc;
   uint64          addr;
   page_handle     page;
   platform_status rc;
} exited_handoff;

static void
page_handoff_acquire_and_exit(void *arg)
{
   exited_handoff *handoff = arg;
   handoff->rc             = cache_get(
      handoff->cc, handoff->addr, TRUE, PAGE_TYPE_MISC, &handoff->page);
}

CTEST2(writeback_set, test_page_handle_outlives_acquiring_thread)
{
   cache          *cc      = (cache *)&data->cc;
   uint64          addr    = alloc_and_dirty_extent(&data->cc, &data->al);
   exited_handoff  handoff = {.cc = cc, .addr = addr};
   platform_thread source;
   ASSERT_TRUE(SUCCESS(platform_thread_create(
      &source, FALSE, page_handoff_acquire_and_exit, &handoff, data->hid)));
   ASSERT_TRUE(SUCCESS(platform_thread_join(&source)));
   ASSERT_TRUE(SUCCESS(handoff.rc));
   ASSERT_NOT_EQUAL(platform_get_tid() % CC_RC_WIDTH,
                    handoff.page.read_ref_stripe);
   /* A new thread can reuse the registration while the old reference exists. */
   exited_handoff reused = {.cc = cc, .addr = addr};
   ASSERT_TRUE(SUCCESS(platform_thread_create(
      &source, FALSE, page_handoff_acquire_and_exit, &reused, data->hid)));
   ASSERT_TRUE(SUCCESS(platform_thread_join(&source)));
   ASSERT_TRUE(SUCCESS(reused.rc));
   ASSERT_EQUAL(handoff.page.read_ref_stripe, reused.page.read_ref_stripe);
   ASSERT_EQUAL(2, cache_get_read_ref(cc, &handoff.page));
   cache_unget(cc, &reused.page);
   ASSERT_TRUE(cache_try_claim(cc, &handoff.page));
   cache_lock(cc, &handoff.page);
   cache_unlock(cc, &handoff.page);
   cache_unclaim(cc, &handoff.page);
   cache_unget(cc, &handoff.page);
   cache_assert_free(cc);
}

/* Hold the first write back until release_write(). */
static const io_ops             *held_saved_ops;
static io_ops                    held_io_ops;
static const io_async_state_ops *held_saved_state_ops;
static io_async_state_ops        held_state_ops;
static io_async_state           *held_state;
static async_callback_fn         held_callback;
static void                     *held_callback_arg;

static async_status
held_run(io_async_state *state)
{
   return ASYNC_STATUS_RUNNING;
}

static platform_status
held_init(io_async_state   *state,
          uint64            buffer_size,
          io_handle        *io,
          io_async_cmd      cmd,
          uint64            addr,
          async_callback_fn callback,
          void             *callback_arg)
{
   platform_status rc = held_saved_ops->async_state_init(
      state, buffer_size, io, cmd, addr, callback, callback_arg);
   if (SUCCESS(rc) && cmd == io_async_pwritev && held_state == NULL) {
      held_saved_state_ops = state->ops;
      held_state_ops       = *state->ops;
      held_state_ops.run   = held_run;
      state->ops           = &held_state_ops;
      held_state           = state;
      held_callback        = callback;
      held_callback_arg    = callback_arg;
   }
   return rc;
}

static void
hold_write(io_handle *io)
{
   io_wait_all(io);
   held_saved_ops               = io->ops;
   held_io_ops                  = *io->ops;
   held_io_ops.async_state_init = held_init;
   held_state                   = NULL;
   io->ops                      = &held_io_ops;
}

static void
release_write(void)
{
   held_state->ops = held_saved_state_ops;
   held_callback(held_callback_arg);
}

/* No other thread may be doing I/O, as in hold_write(). */
static void
stop_holding_writes(io_handle *io)
{
   io->ops = held_saved_ops;
}

typedef struct waiting_writer {
   cache *cc;
   uint64 addr;
} waiting_writer;

static void
lock_and_unlock_page(void *arg)
{
   waiting_writer *writer = arg;
   cache          *cc     = writer->cc;
   page_handle     page =
      test_cache_get_page(cc, writer->addr, TRUE, PAGE_TYPE_MISC);
   platform_assert(cache_try_claim(cc, &page));
   cache_lock(cc, &page);
   cache_unlock(cc, &page);
   cache_unclaim(cc, &page);
   cache_unget(cc, &page);
}

/*
 * A writer locks a page and then waits for its writeback, so a page can be
 * write-locked with a write in flight. Extent writeback must wait for that
 * write, and must fail only if the page is locked and nobody is writing it.
 */
CTEST2(writeback_set, test_extent_with_write_locked_page)
{
   cache      *cc    = (cache *)&data->cc;
   uint64      addr  = alloc_and_dirty_extent(&data->cc, &data->al);
   uint32      entry = test_find_entry(&data->cc.disk, addr);
   page_handle page  = test_cache_get_page(cc, addr, TRUE, PAGE_TYPE_MISC);
   cache_writeback_request page_req, extent_req;

   hold_write(data->io);
   ASSERT_TRUE(
      SUCCESS(cache_writeback_page(cc, &page, PAGE_TYPE_MISC, &page_req)));
   cache_unget(cc, &page);

   waiting_writer  writer = {.cc = cc, .addr = addr};
   platform_thread thread;
   ASSERT_TRUE(SUCCESS(platform_thread_create(
      &thread, FALSE, lock_and_unlock_page, &writer, data->hid)));
   const uint32 write_locked = 1u << 5; // CC_WRITELOCKED in clockcache.c
   timestamp    start        = platform_get_timestamp();
   while (
      !(__atomic_load_n(&data->cc.clock.entry[entry].status, __ATOMIC_SEQ_CST)
        & write_locked)
      && platform_timestamp_elapsed(start) < SEC_TO_NSEC(5))
   {
      platform_sleep_ns(USEC_TO_NSEC(50));
   }
   bool32 locked =
      (__atomic_load_n(&data->cc.clock.entry[entry].status, __ATOMIC_SEQ_CST)
       & write_locked)
      != 0;
   platform_status rc =
      cache_writeback_extent(cc, addr, PAGE_TYPE_MISC, &extent_req);
   cache_writeback_status status = cache_writeback_get_status(cc, &extent_req);
   release_write();
   ASSERT_TRUE(SUCCESS(platform_thread_join(&thread)));
   stop_holding_writes(data->io);
   ASSERT_TRUE(locked);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(CACHE_WRITEBACK_PENDING, status);
   // Locking the page dirtied it again.
   ASSERT_EQUAL(CACHE_WRITEBACK_REDIRTIED,
                cache_wait_for_writeback(cc, &extent_req));
   ASSERT_EQUAL(1, cache_count_dirty(cc));

   page = test_cache_get_page(cc, addr, TRUE, PAGE_TYPE_MISC);
   ASSERT_TRUE(cache_try_claim(cc, &page));
   cache_lock(cc, &page);
   rc = cache_writeback_extent(cc, addr, PAGE_TYPE_MISC, &extent_req);
   cache_unlock(cc, &page);
   cache_unclaim(cc, &page);
   cache_unget(cc, &page);
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_BUSY));
   ASSERT_TRUE(
      SUCCESS(cache_writeback_extent(cc, addr, PAGE_TYPE_MISC, &extent_req)));
   ASSERT_EQUAL(CACHE_WRITEBACK_COMPLETE,
                cache_wait_for_writeback(cc, &extent_req));
   ASSERT_EQUAL(0, cache_count_dirty(cc));
   cache_assert_free(cc);
}

#if SPLINTER_DEBUG
/*
 * Writeback extends a write to the neighbors of a dirty page. It looks up a
 * neighbor's cache entry and then claims that entry, and in between, the
 * neighbor can be evicted and another page can take the entry. These tests
 * force that. Writeback must skip the neighbor, and leave the other page alone.
 */
typedef enum neighbor_fate {
   NEIGHBOR_REPLACED, // evicted, and `other` has its entry
   NEIGHBOR_MOVED,    // as above, but then read back into another entry
   NEIGHBOR_REMOVED,  // evicted, and its entry is free
} neighbor_fate;

typedef struct neighbor_race {
   cache           *cc;
   platform_heap_id hid;
   neighbor_fate    fate;
   uint64           neighbor;
   uint64           other;
   uint32           entry_number; // of the neighbor, before the race
   page_handle      guards[62];
   bool32           done;
} neighbor_race;

enum { DIRTY_BYTE = 1, NEIGHBOR_BYTE, OTHER_BYTE, GUARD_BYTE };

static void
neighbor_race_alloc(cache *cc, uint64 addr, int byte, page_handle *page)
{
   cache_alloc(cc, addr, PAGE_TYPE_MISC, page);
   memset(page_handle_data(page), byte, cache_page_size(cc));
   cache_unlock(cc, page);
   cache_unclaim(cc, page);
}

static void
neighbor_race_thread(void *arg)
{
   neighbor_race *race  = arg;
   cache         *cc    = race->cc;
   clockcache    *clock = ((clockcache_disk *)cc)->cc;

   // The neighbor is the only page that can be evicted to make room.
   page_handle other;
   cache_alloc(cc, race->other, PAGE_TYPE_MISC, &other);
   platform_assert(other.page == &clock->entry[race->entry_number].page);
   memset(page_handle_data(&other), OTHER_BYTE, cache_page_size(cc));
   if (race->fate == NEIGHBOR_MOVED) {
      cache_unget(cc, &race->guards[0]);
      page_handle neighbor =
         test_cache_get_page(cc, race->neighbor, TRUE, PAGE_TYPE_MISC);
      cache_unget(cc, &neighbor);
   }
   cache_unlock(cc, &other);
   cache_unclaim(cc, &other);
   cache_unget(cc, &other);
   if (race->fate == NEIGHBOR_REMOVED) {
      platform_assert(
         allocator_dec_ref(cache_get_allocator(cc), race->other, PAGE_TYPE_MISC)
         == AL_NO_REFS);
      cache_extent_discard(cc, race->other, PAGE_TYPE_MISC);
   }
}

static void
neighbor_race_run(clockcache *clock, uint64 addr, uint32 entry, void *arg)
{
   neighbor_race *race = arg;
   if (addr != race->neighbor || race->done) {
      return;
   }
   race->done         = TRUE;
   race->entry_number = entry;
   platform_thread thread;
   platform_assert_status_ok(platform_thread_create(
      &thread, FALSE, neighbor_race_thread, race, race->hid));
   platform_assert_status_ok(platform_thread_join(&thread));
}

static void
assert_on_disk(cache *cc, uint64 addr, int byte)
{
   buffer_handle buffer;
   uint64        page_size = cache_page_size(cc);
   ASSERT_TRUE(SUCCESS(platform_buffer_init(&buffer, page_size)));
   uint8 *bytes = platform_buffer_getaddr(&buffer);
   ASSERT_TRUE(
      SUCCESS(io_read(cache_get_io_handle(cc), bytes, page_size, addr)));
   for (uint64 i = 0; i < page_size; i++) {
      ASSERT_EQUAL(byte, bytes[i], "addr %lu byte %lu", addr, i);
   }
   ASSERT_TRUE(SUCCESS(platform_buffer_deinit(&buffer)));
}

/* Page 1 of an extent is dirty, and page `neighbor` of it is clean. */
static void
test_neighbor_race(struct CTEST_IMPL_DATA_SNAME(writeback_set) * data,
                   bool32        checkpoint,
                   uint64        neighbor,
                   neighbor_fate fate)
{
   const uint64      page_size = data->io_cfg.page_size;
   allocator        *al        = (allocator *)&data->al;
   clockcache_config cfg;
   clockcache_config_init(
      &cfg, page_size, data->io_cfg.extent_size, 64 * page_size, NULL);
   one_disk_cache small;
   ASSERT_TRUE(SUCCESS(one_disk_cache_init(&small,
                                           &cfg,
                                           data->io,
                                           al,
                                           "neighbor",
                                           data->hid,
                                           platform_get_module_id())));
   cache        *cc   = &small.disk.super;
   neighbor_race race = {.cc = cc, .hid = data->hid, .fate = fate};
   uint64        extent;
   ASSERT_TRUE(SUCCESS(allocator_alloc(al, &extent, PAGE_TYPE_MISC)));
   ASSERT_TRUE(SUCCESS(allocator_alloc(al, &race.other, PAGE_TYPE_MISC)));
   race.neighbor = extent + neighbor * page_size;

   // Fill the cache, with references to every page but the two of interest.
   page_handle page;
   neighbor_race_alloc(cc, race.neighbor, NEIGHBOR_BYTE, &page);
   cache_unget(cc, &page);
   uint64 base = 0;
   for (uint64 i = 0; i < ARRAY_SIZE(race.guards); i++) {
      uint64 offset = i % cfg.pages_per_extent;
      if (offset == 0) {
         ASSERT_TRUE(SUCCESS(allocator_alloc(al, &base, PAGE_TYPE_MISC)));
      }
      neighbor_race_alloc(
         cc, base + offset * page_size, GUARD_BYTE, &race.guards[i]);
   }
   cache_flush(cc);
   neighbor_race_alloc(cc, extent + page_size, DIRTY_BYTE, &page);
   cache_unget(cc, &page);
   ASSERT_EQUAL(1, cache_count_dirty(cc));

   small.clock.before_writeback_claim_arg = &race;
   small.clock.before_writeback_claim     = neighbor_race_run;
   if (checkpoint) {
      ASSERT_TRUE(SUCCESS(cache_writeback_dirty(cc)));
   } else {
      cache_writeback_request req;
      ASSERT_TRUE(
         SUCCESS(cache_writeback_extent(cc, extent, PAGE_TYPE_MISC, &req)));
      ASSERT_EQUAL(CACHE_WRITEBACK_COMPLETE,
                   cache_wait_for_writeback(cc, &req));
   }
   small.clock.before_writeback_claim = NULL;
   ASSERT_TRUE(race.done);

   // If anything issued a write of `other`, let it finish, so that it shows.
   io_wait_all(data->io);
   ASSERT_EQUAL(fate == NEIGHBOR_REMOVED ? 0 : 1, cache_count_dirty(cc));

   // A page stuck in writeback would still be dirty after this.
   cache_flush(cc);
   ASSERT_EQUAL(0, cache_count_dirty(cc));
   assert_on_disk(cc, extent + page_size, DIRTY_BYTE);
   assert_on_disk(cc, race.neighbor, NEIGHBOR_BYTE);
   if (fate != NEIGHBOR_REMOVED) {
      assert_on_disk(cc, race.other, OTHER_BYTE);
   }

   for (uint64 i = fate == NEIGHBOR_MOVED; i < ARRAY_SIZE(race.guards); i++) {
      cache_unget(cc, &race.guards[i]);
   }
   cache_assert_free(cc);
   one_disk_cache_deinit(&small);
}

CTEST2(writeback_set, test_checkpoint_previous_page_replaced)
{
   test_neighbor_race(data, TRUE, 0, NEIGHBOR_REPLACED);
}

CTEST2(writeback_set, test_checkpoint_next_page_replaced)
{
   test_neighbor_race(data, TRUE, 2, NEIGHBOR_REPLACED);
}

CTEST2(writeback_set, test_checkpoint_next_page_moved)
{
   test_neighbor_race(data, TRUE, 2, NEIGHBOR_MOVED);
}

CTEST2(writeback_set, test_extent_page_replaced)
{
   test_neighbor_race(data, FALSE, 2, NEIGHBOR_REPLACED);
}

CTEST2(writeback_set, test_extent_page_moved)
{
   test_neighbor_race(data, FALSE, 2, NEIGHBOR_MOVED);
}

CTEST2(writeback_set, test_extent_page_removed)
{
   test_neighbor_race(data, FALSE, 2, NEIGHBOR_REMOVED);
}
#endif

/* More live references than the former uint16 stripe could represent. Every
 * acquisition has its own receipt so this also checks balanced release. */
CTEST2(writeback_set, test_read_stripe_exceeds_uint16)
{
   cache       *cc    = (cache *)&data->cc;
   uint64       addr  = alloc_and_dirty_extent(&data->cc, &data->al);
   uint64       count = (uint64)UINT16_MAX + 2;
   page_handle *pages = TYPED_ARRAY_ZALLOC(data->hid, pages, count);
   ASSERT_NOT_NULL(pages);
   for (uint64 i = 0; i < count; i++) {
      ASSERT_TRUE(
         SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &pages[i])));
   }
   ASSERT_EQUAL_U(count, cache_get_read_ref(cc, &pages[0]));
   for (uint64 i = 1; i < count; i++) {
      cache_unget(cc, &pages[i]);
   }
   ASSERT_EQUAL_U(1, cache_get_read_ref(cc, &pages[0]));
   cache_unget(cc, &pages[0]);
   platform_free(data->hid, pages);
   cache_assert_free(cc);
}

/* Each cache entry has counters of its own, and all are in the arrays. */
CTEST2(writeback_set, test_entries_do_not_share_ref_counts)
{
   clockcache *cc   = &data->cc.clock;
   bool32     *used = TYPED_ARRAY_ZALLOC(data->hid, used, cc->rc_stride);
   ASSERT_NOT_NULL(used);
   for (uint32 entry = 0; entry < cc->cfg->page_capacity; entry++) {
      uint64 rc_number = clockcache_get_ref_internal(cc, entry);
      ASSERT_TRUE(rc_number < cc->rc_stride);
      ASSERT_FALSE(used[rc_number]);
      used[rc_number] = TRUE;
   }
   platform_free(data->hid, used);
}

/* Pins are shared independently of reader stripes and must not wrap at 256. */
CTEST2(writeback_set, test_pin_count_exceeds_uint8)
{
   cache      *cc   = (cache *)&data->cc;
   uint64      addr = alloc_and_dirty_extent(&data->cc, &data->al);
   page_handle page;
   ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &page)));
   ASSERT_TRUE(cache_try_claim(cc, &page));
   cache_lock(cc, &page);
   uint64 entry     = (clockcache_entry *)page.page - data->cc.clock.entry;
   uint64 rc_number = clockcache_get_ref_internal(&data->cc.clock, entry);
   uint64 count     = (uint64)UINT8_MAX + 2;
   for (uint64 i = 0; i < count; i++) {
      cache_pin(cc, &page);
   }
   ASSERT_EQUAL_U(
      count,
      __atomic_load_n(&data->cc.clock.pincount[rc_number], __ATOMIC_SEQ_CST));
   for (uint64 i = 1; i < count; i++) {
      cache_unpin(cc, &page);
   }
   ASSERT_EQUAL_U(
      1,
      __atomic_load_n(&data->cc.clock.pincount[rc_number], __ATOMIC_SEQ_CST));
   cache_unpin(cc, &page);
   ASSERT_EQUAL_U(
      0,
      __atomic_load_n(&data->cc.clock.pincount[rc_number], __ATOMIC_SEQ_CST));

   // Also exercise the last valid pin without allocating billions of handles.
   volatile uint32 *pins = &data->cc.clock.pincount[rc_number];
   __atomic_store_n(pins, INT32_MAX - 1, __ATOMIC_SEQ_CST);
   cache_pin(cc, &page);
   ASSERT_EQUAL_U(INT32_MAX, __atomic_load_n(pins, __ATOMIC_SEQ_CST));
   cache_unpin(cc, &page);
   ASSERT_EQUAL_U(INT32_MAX - 1, __atomic_load_n(pins, __ATOMIC_SEQ_CST));
   __atomic_store_n(pins, 0, __ATOMIC_SEQ_CST);
   cache_unlock(cc, &page);
   cache_unclaim(cc, &page);
   cache_unget(cc, &page);
   cache_assert_free(cc);
}

/* Seed the stripes so one more get reaches the last valid count. Restore
 * the original reference before releasing the page. */
CTEST2(writeback_set, test_read_ref_total_exceeds_uint32)
{
   cache      *cc   = (cache *)&data->cc;
   uint64      addr = alloc_and_dirty_extent(&data->cc, &data->al);
   page_handle page;
   ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &page)));
   uint64 entry     = (clockcache_entry *)page.page - data->cc.clock.entry;
   uint64 rc_number = clockcache_get_ref_internal(&data->cc.clock, entry);
   uint64 expected  = (uint64)MAX_READ_REFCOUNT * CC_RC_WIDTH;
   for (uint32 stripe = 0; stripe < CC_RC_WIDTH; stripe++) {
      __atomic_store_n(
         &data->cc.clock
             .refcount[stripe * data->cc.clock.rc_stride + rc_number],
         MAX_READ_REFCOUNT - (stripe == page.read_ref_stripe),
         __ATOMIC_SEQ_CST);
   }
   ASSERT_EQUAL_U(expected - 1, cache_get_read_ref(cc, &page));
   page_handle last;
   ASSERT_TRUE(SUCCESS(cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, &last)));
   ASSERT_EQUAL_U(expected, cache_get_read_ref(cc, &page));
   cache_unget(cc, &last);
   ASSERT_EQUAL_U(expected - 1, cache_get_read_ref(cc, &page));
   for (uint32 stripe = 0; stripe < CC_RC_WIDTH; stripe++) {
      __atomic_store_n(
         &data->cc.clock
             .refcount[stripe * data->cc.clock.rc_stride + rc_number],
         stripe == page.read_ref_stripe,
         __ATOMIC_SEQ_CST);
   }
   cache_unget(cc, &page);
   cache_assert_free(cc);
}
