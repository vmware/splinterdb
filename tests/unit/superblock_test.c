// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * superblock_test.c --
 *
 *  Unit tests for the unified superblock (src/superblock.c): fresh format
 *  state, durable publish + re-mount round-trip, the A/B generation selection,
 *  and torn-write fallback (a corrupted newest slot must leave the previous
 *  generation intact and mountable).
 * -----------------------------------------------------------------------------
 */
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.
#include "platform.h"
#include "config.h" // Reqd for definition of master_config{}
#include "allocator.h"
#include "superblock.h"
#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"

CTEST_DATA(superblock)
{
   platform_heap_id hid;
   io_config        io_cfg;
   io_handle       *ioh;
   allocator_config allocator_cfg;
};

CTEST_SETUP(superblock)
{
   ASSERT_EQUAL(0, platform_register_thread());

   bool use_shmem = config_parse_use_shmem(Ctest_argc, (char **)Ctest_argv);

   platform_status rc = platform_heap_create(
      platform_get_module_id(), (256 * MiB), use_shmem, &data->hid);
   platform_assert_status_ok(rc);

   master_config master_cfg;
   config_set_defaults(&master_cfg);

   io_config_init(&data->io_cfg,
                  master_cfg.page_size,
                  master_cfg.extent_size,
                  master_cfg.io_flags,
                  master_cfg.io_perms,
                  master_cfg.io_async_queue_depth,
                  master_cfg.io_filename);

   data->ioh = io_handle_create(&data->io_cfg, data->hid);
   ASSERT_TRUE(data->ioh != NULL, "Failed to create IO handle\n");

   allocator_config_init(
      &data->allocator_cfg, &data->io_cfg, master_cfg.allocator_capacity);
}

CTEST_TEARDOWN(superblock)
{
   io_handle_destroy(data->ioh);
   platform_heap_destroy(&data->hid);
   platform_deregister_thread();
}

#define TEST_EXTENT_ADDR(extent_no)                                            \
   ((uint64)(extent_no) * IO_DEFAULT_EXTENT_SIZE)

/* Zero one raw superblock slot (page) and make the corruption durable. */
static void
superblock_test_corrupt_slot(io_handle *io, uint64 page_size, uint64 slot)
{
   buffer_handle   buffer;
   platform_status rc = platform_buffer_init(&buffer, page_size);
   platform_assert_status_ok(rc);

   void *page = platform_buffer_getaddr(&buffer);
   memset(page, 0, page_size);
   rc = io_write(io, page, page_size, slot * page_size);
   platform_assert_status_ok(rc);
   rc = io_durable_barrier(io);
   platform_assert_status_ok(rc);

   ASSERT_TRUE(SUCCESS(platform_buffer_deinit(&buffer)));
}

typedef struct superblock_read_fault {
   io_handle    *io;
   const io_ops *saved_ops;
   io_ops        fault_ops;
   uint64        page_size;
   uint64        fail_slot_mask;
} superblock_read_fault;

static superblock_read_fault *active_superblock_read_fault;

static platform_status
superblock_fault_read(io_handle *io, void *buf, uint64 bytes, uint64 addr)
{
   superblock_read_fault *fault = active_superblock_read_fault;
   platform_assert(fault != NULL && fault->io == io);

   if (bytes == fault->page_size && addr % fault->page_size == 0) {
      uint64 slot = addr / fault->page_size;
      if (slot < SUPERBLOCK_NUM_SLOTS
          && (fault->fail_slot_mask & (1UL << slot)) != 0)
      {
         return STATUS_IO_ERROR;
      }
   }
   return fault->saved_ops->read(io, buf, bytes, addr);
}

static void
superblock_read_fault_install(superblock_read_fault *fault,
                              io_handle             *io,
                              uint64                 page_size,
                              uint64                 fail_slot_mask)
{
   platform_assert(active_superblock_read_fault == NULL);

   fault->io                    = io;
   fault->saved_ops             = io->ops;
   fault->fault_ops             = *io->ops;
   fault->fault_ops.read        = superblock_fault_read;
   fault->page_size             = page_size;
   fault->fail_slot_mask        = fail_slot_mask;
   active_superblock_read_fault = fault;
   io->ops                      = &fault->fault_ops;
}

static void
superblock_read_fault_uninstall(superblock_read_fault *fault)
{
   platform_assert(active_superblock_read_fault == fault);
   fault->io->ops               = fault->saved_ops;
   active_superblock_read_fault = NULL;
}

/*
 * A freshly formatted superblock has an empty tree table and invalid (rebuild)
 * allocation state, and a subsequent mount reads that back.
 */
CTEST2(superblock, test_format_sets_fresh_state)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));

   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_FALSE(superblock_allocation_state_valid(&ctx));
   superblock_tree_record rec;
   superblock_get_tree_record(&ctx, &rec);
   ASSERT_EQUAL(0, rec.root_addr); // empty tree
   ASSERT_EQUAL(0,
                rec.first_unincorporated_generation); // replay from the start
   superblock_context_deinit(&ctx);

   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_FALSE(superblock_allocation_state_valid(&ctx));
   superblock_get_tree_record(&ctx, &rec);
   ASSERT_EQUAL(0, rec.root_addr);
   superblock_context_deinit(&ctx);
}

CTEST2(superblock, test_rejects_other_experiment_formats)
{
   const uint64       versions[] = {7, 0x8006, 0x8007};
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   for (uint64 i = 0; i < ARRAY_SIZE(versions); i++) {
      rc = superblock_format(&ctx, &data->allocator_cfg);
      ASSERT_TRUE(SUCCESS(rc));
      ASSERT_EQUAL(SUPERBLOCK_FORMAT_VERSION, ctx.image->format_version);
      ctx.image->format_version = versions[i];
      // Publish both slots with a valid checksum for the incompatible format.
      rc = superblock_make_durable(&ctx);
      ASSERT_TRUE(SUCCESS(rc));
      rc = superblock_make_durable(&ctx);
      ASSERT_TRUE(SUCCESS(rc));
      rc = superblock_mount(&ctx, &data->allocator_cfg);
      ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_INVALID_STATE));
      superblock image;
      rc = superblock_read_bootstrap(data->io_cfg.filename, &image);
      ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_INVALID_STATE));
   }
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);
}

/*
 * A durable tree snapshot and a subsequent durable allocator snapshot (the
 * clean-unmount Part A / Part B sequence) survive a deinit + re-mount: the
 * newest generation wins.
 */
CTEST2(superblock, test_snapshot_persists_state)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));

   superblock_log_head live = {
      .head = {.addr           = TEST_EXTENT_ADDR(6),
               .meta_addr      = TEST_EXTENT_ADDR(8),
               .format_version = SHARD_LOG_FORMAT_VERSION,
               .nonce          = {.low = 0x11}}};
   superblock_log_cut(&ctx, live);
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(4), 0);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_FALSE(
      superblock_allocation_state_valid(&ctx)); // snapshot invalidated

   /* Clean unmount publishes a root with no recovery logs before the map. */
   superblock_discard_logs(&ctx);
   superblock_snapshot_allocator(&ctx, TEST_EXTENT_ADDR(1));
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_TRUE(superblock_allocation_state_valid(&ctx));
   ASSERT_EQUAL(TEST_EXTENT_ADDR(1), superblock_allocation_state_addr(&ctx));

   superblock_tree_record got;
   superblock_get_tree_record(&ctx, &got);
   ASSERT_EQUAL(TEST_EXTENT_ADDR(4), got.root_addr);
   ASSERT_TRUE(SUPERBLOCK_NO_LOG(got.live_log));
   ASSERT_TRUE(SUPERBLOCK_NO_LOG(got.sealed_log));
   superblock_context_deinit(&ctx);
}

/*
 * Steady, begin-checkpoint, and complete-checkpoint tree-record states.  L1
 * covers generations 0..5 and is cut at 5, so L2 takes over at 6.
 */
static const superblock_log_head TEST_LOG_L1 = {
   .head             = {.addr           = TEST_EXTENT_ADDR(6),
                        .meta_addr      = TEST_EXTENT_ADDR(8),
                        .format_version = SHARD_LOG_FORMAT_VERSION,
                        .nonce          = {.low = 0x11}},
   .start_generation = 0};
static const superblock_log_head TEST_LOG_L2 = {
   .head             = {.addr           = TEST_EXTENT_ADDR(10),
                        .meta_addr      = TEST_EXTENT_ADDR(12),
                        .format_version = SHARD_LOG_FORMAT_VERSION,
                        .nonce          = {.low = 0x22}},
   .start_generation = 6};

/*
 * Walk the two-log checkpoint state machine through the superblock and confirm
 * each published state reads back: steady {root R0, live L1, no sealed} ->
 * begin {root R0, sealed L1, live L2} -> complete {root R1, live L2, no
 * sealed}.
 */
CTEST2(superblock, test_two_log_checkpoint_transitions)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));

   // Steady: root R0, live L1, no sealed log.
   superblock_log_cut(&ctx, TEST_LOG_L1);
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(4), 5);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));

   // Begin: cut the log -- L1 becomes sealed, L2 becomes live.
   superblock_log_cut(&ctx, TEST_LOG_L2);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));

   superblock_tree_record got;
   superblock_get_tree_record(&ctx, &got);
   ASSERT_EQUAL(TEST_LOG_L1.head.meta_addr, got.sealed_log.head.meta_addr);
   ASSERT_EQUAL(TEST_LOG_L2.head.meta_addr, got.live_log.head.meta_addr);

   // Complete: advance the root past L1's coverage (first unincorporated 9 >=
   // L2's start 6), so the sealed log is dropped and L2 carries forward.
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(5), 9);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   // A fresh mount reads the completed state.
   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_get_tree_record(&ctx, &got);
   ASSERT_EQUAL(TEST_EXTENT_ADDR(5), got.root_addr);
   ASSERT_EQUAL(9, got.first_unincorporated_generation);
   ASSERT_EQUAL(TEST_LOG_L2.head.meta_addr, got.live_log.head.meta_addr);
   ASSERT_TRUE(SUPERBLOCK_NO_LOG(got.sealed_log));
   superblock_context_deinit(&ctx);
}

/*
 * A tree snapshot published while a sealed log is only partly incorporated must
 * keep that sealed log: dropping it would strand the generations it still
 * holds.
 *
 * This is the case a durability checkpoint hits when it commits a root that is
 * newer than the sealed log's start but older than its end.  L1 is sealed
 * covering generations 0..5 (L2 starts at 6); a root whose first unincorporated
 * generation is 5 has not yet folded in generation 5, so L1 must survive.  Once
 * a later root reaches 6, L1 is dropped.
 */
CTEST2(superblock, test_snapshot_preserves_unincorporated_sealed_log)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));

   // Get to a checkpoint mid-flight: install L1, then cut to L2, which moves L1
   // into the sealed slot.
   superblock_log_cut(&ctx, TEST_LOG_L1);
   superblock_log_cut(&ctx, TEST_LOG_L2);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_tree_record mid;
   superblock_get_tree_record(&ctx, &mid);
   ASSERT_EQUAL(TEST_LOG_L1.head.meta_addr, mid.sealed_log.head.meta_addr);
   ASSERT_EQUAL(TEST_LOG_L2.head.meta_addr, mid.live_log.head.meta_addr);

   // Commit a root that stops short of L1's last generation: L1 must be kept.
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(4), 5);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));

   superblock_tree_record got;
   superblock_get_tree_record(&ctx, &got);
   ASSERT_EQUAL(TEST_EXTENT_ADDR(4), got.root_addr);
   ASSERT_EQUAL(TEST_LOG_L2.head.meta_addr, got.live_log.head.meta_addr);
   ASSERT_EQUAL(TEST_LOG_L1.head.meta_addr, got.sealed_log.head.meta_addr);
   ASSERT_EQUAL(TEST_LOG_L1.start_generation, got.sealed_log.start_generation);

   // Now a root that covers all of L1's generations: it is dropped.
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(5), 6);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_get_tree_record(&ctx, &got);
   ASSERT_TRUE(SUPERBLOCK_NO_LOG(got.sealed_log));

   superblock_context_deinit(&ctx);
}

/*
 * A torn begin-checkpoint publish must leave the previous (steady) generation
 * intact: mount falls back to {root R0, live L1, no sealed}, which recovery can
 * replay -- never to a half-written checkpoint.
 */
CTEST2(superblock, test_two_log_checkpoint_torn_begin)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg); // slot0=gen1, slot1=gen2
   ASSERT_TRUE(SUCCESS(rc));

   // Make the steady state durable into BOTH slots (gen3->slot0, gen4->slot1),
   // so the fallback below is unambiguously the steady state, not the empty
   // format one.
   superblock_log_cut(&ctx, TEST_LOG_L1);
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(4), 5);
   rc = superblock_make_durable(&ctx); // gen3 -> slot0
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_make_durable(&ctx); // gen4 -> slot1
   ASSERT_TRUE(SUCCESS(rc));

   // Begin checkpoint: cut the log; this make_durable (gen5) targets slot0.
   superblock_log_cut(&ctx, TEST_LOG_L2);
   rc = superblock_make_durable(&ctx); // gen5 -> slot0
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   // Tear the begin publish (newest slot, slot0/gen5).
   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 0);

   // Mount falls back to slot1 (gen4) = steady: live L1, no sealed.
   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_tree_record got;
   superblock_get_tree_record(&ctx, &got);
   ASSERT_EQUAL(TEST_EXTENT_ADDR(4), got.root_addr);
   ASSERT_EQUAL(TEST_LOG_L1.head.meta_addr, got.live_log.head.meta_addr);
   ASSERT_TRUE(SUPERBLOCK_NO_LOG(got.sealed_log));
   superblock_context_deinit(&ctx);
}

/*
 * The core torn-write guarantee: format writes gen 1 to slot 0 and gen 2 to
 * slot 1, so the next publish targets slot 0 (gen 3) and carries the new tree
 * record.  Corrupting that newest slot must leave slot 1 (gen 2, which predates
 * the record) intact, and mount must fall back to it.
 */
CTEST2(superblock, test_torn_write_falls_back_to_older_generation)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));

   // After format the image is gen 2 in slot 1, so this make_durable targets
   // slot 0.  Snapshot a nonempty root with no live log.
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(4), 0);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   // Simulate a torn write of the newest slot (slot 0, gen 3).
   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 0);

   // Mount must still succeed, falling back to slot 1 (gen 2), which carries
   // the format's empty tree (root_addr 0), not the published root -- proving
   // the older generation was left intact by the torn write.
   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));

   superblock_tree_record got;
   superblock_get_tree_record(&ctx, &got);
   ASSERT_EQUAL(0, got.root_addr);
   superblock_context_deinit(&ctx);
}

/* Generation zero is newer than UINT64_MAX after the serial number wraps. */
CTEST2(superblock, test_generation_wrap_selects_newest_slot)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));

   /* Arrange two final, adjacent generations: UINT64_MAX in slot 0 and zero
    * in slot 1. The intermediate generation assignment is test setup only. */
   ctx.image->generation = UINT64_MAX - 1;
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(4), 0);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(UINT64_MAX, ctx.image->generation);

   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(8), 0);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(0, ctx.image->generation);
   superblock_context_deinit(&ctx);

   /* Bootstrap readers and mounted readers must make the same choice. */
   superblock image;
   rc = superblock_read_bootstrap(data->io_cfg.filename, &image);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(0, image.generation);
   ASSERT_EQUAL(TEST_EXTENT_ADDR(8), image.tree.root_addr);

   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(0, ctx.image->generation);
   superblock_tree_record got;
   superblock_get_tree_record(&ctx, &got);
   ASSERT_EQUAL(TEST_EXTENT_ADDR(8), got.root_addr);

   /* Publishing continues normally on the other side of the wrap. */
   superblock_snapshot_tree(&ctx, TEST_EXTENT_ADDR(12), 0);
   rc = superblock_make_durable(&ctx);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(1, ctx.image->generation);
   superblock_context_deinit(&ctx);
}

/* Both slots corrupt => no valid superblock. */
CTEST2(superblock, test_both_slots_corrupt_is_not_found)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 0);
   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 1);

   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   ASSERT_FALSE(SUCCESS(rc));
   superblock_context_deinit(&ctx);
}

/*
 * Checksums authenticate bytes, not their meaning.  Full mount must reject
 * checksummed metadata that cannot have been produced by the allocator and
 * two-log checkpoint protocol.
 */
CTEST2(superblock, test_mount_rejects_invalid_metadata)
{
   enum {
      INVALID_MAP_ADDRESS,
      CLEAN_STATE_WITH_LOG,
      MISALIGNED_ROOT,
      INCOMPLETE_LOG_HEAD,
      SEALED_LOG_WITHOUT_LIVE_LOG,
      NUM_INVALID_CASES,
   };

   for (uint64 test_case = 0; test_case < NUM_INVALID_CASES; test_case++) {
      superblock_context ctx;
      platform_status    rc = superblock_context_init(
         &ctx, data->ioh, &data->allocator_cfg, data->hid);
      ASSERT_TRUE(SUCCESS(rc));
      rc = superblock_format(&ctx, &data->allocator_cfg);
      ASSERT_TRUE(SUCCESS(rc));

      superblock_log_head valid_log = {
         .head = {.addr           = TEST_EXTENT_ADDR(6),
                  .meta_addr      = TEST_EXTENT_ADDR(8),
                  .format_version = SHARD_LOG_FORMAT_VERSION,
                  .nonce          = {.low = 1}}};
      switch (test_case) {
         case INVALID_MAP_ADDRESS:
            ctx.image->allocation_state_addr = TEST_EXTENT_ADDR(2);
            break;
         case CLEAN_STATE_WITH_LOG:
            ctx.image->tree.live_log         = valid_log;
            ctx.image->allocation_state_addr = TEST_EXTENT_ADDR(1);
            break;
         case MISALIGNED_ROOT:
            ctx.image->tree.root_addr = data->io_cfg.page_size;
            break;
         case INCOMPLETE_LOG_HEAD:
            ctx.image->tree.live_log.head.addr = TEST_EXTENT_ADDR(6);
            break;
         case SEALED_LOG_WITHOUT_LIVE_LOG:
            ctx.image->tree.sealed_log = valid_log;
            break;
         default:
            platform_assert(FALSE);
      }

      /* Replace both physical slots with independently checksummed copies. */
      rc = superblock_make_durable(&ctx);
      ASSERT_TRUE(SUCCESS(rc));
      rc = superblock_make_durable(&ctx);
      ASSERT_TRUE(SUCCESS(rc));
      superblock_context_deinit(&ctx);

      rc = superblock_context_init(
         &ctx, data->ioh, &data->allocator_cfg, data->hid);
      ASSERT_TRUE(SUCCESS(rc));
      rc = superblock_mount(&ctx, &data->allocator_cfg);
      ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_NOT_FOUND),
                  "invalid metadata case %lu mounted: %s",
                  test_case,
                  platform_status_to_string(rc));
      superblock_context_deinit(&ctx);
   }
}

/* A read failure in either A/B slot must not hide the valid peer slot. */
CTEST2(superblock, test_slot_read_error_falls_back_to_peer)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   for (uint64 failed_slot = 0; failed_slot < SUPERBLOCK_NUM_SLOTS;
        failed_slot++)
   {
      rc = superblock_context_init(
         &ctx, data->ioh, &data->allocator_cfg, data->hid);
      ASSERT_TRUE(SUCCESS(rc));

      superblock_read_fault fault = {0};
      superblock_read_fault_install(
         &fault, data->ioh, data->io_cfg.page_size, 1UL << failed_slot);
      rc = superblock_mount(&ctx, &data->allocator_cfg);
      superblock_read_fault_uninstall(&fault);

      ASSERT_TRUE(SUCCESS(rc));
      ASSERT_EQUAL(failed_slot == 0 ? 2 : 1, ctx.image->generation);
      superblock_context_deinit(&ctx);
   }
}

/* If neither slot can be read, preserve and return the I/O failure. */
CTEST2(superblock, test_both_slot_read_errors_are_reported)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_read_fault fault = {0};
   superblock_read_fault_install(
      &fault, data->ioh, data->io_cfg.page_size, (1UL << 2) - 1);
   rc = superblock_mount(&ctx, &data->allocator_cfg);
   superblock_read_fault_uninstall(&fault);

   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_IO_ERROR));
   superblock_context_deinit(&ctx);
}

/*
 * The bootstrap geometry read validates complete records, falls back from a
 * corrupt slot, and rejects the device when neither slot is valid.
 */
CTEST2(superblock, test_read_geometry)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   disk_geometry geom;
   rc = superblock_read_geometry(data->io_cfg.filename, &geom);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(data->allocator_cfg.capacity, geom.disk_size);
   ASSERT_EQUAL(data->io_cfg.page_size, geom.page_size);
   ASSERT_EQUAL(data->io_cfg.extent_size, geom.extent_size);

   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 0);
   rc = superblock_read_geometry(data->io_cfg.filename, &geom);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(data->allocator_cfg.capacity, geom.disk_size);

   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 1);
   rc = superblock_read_geometry(data->io_cfg.filename, &geom);
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_NOT_FOUND));
}

/* Inspection must use the allocation state from the newest valid record. */
CTEST2(superblock, test_read_bootstrap_allocation_state)
{
   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &data->allocator_cfg, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &data->allocator_cfg);
   ASSERT_TRUE(SUCCESS(rc));

   superblock_snapshot_allocator(&ctx, data->io_cfg.extent_size);
   rc = superblock_make_durable(&ctx); // slot 0, generation 3
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   superblock image;
   rc = superblock_read_bootstrap(data->io_cfg.filename, &image);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(3, image.generation);
   ASSERT_EQUAL(data->io_cfg.extent_size, image.allocation_state_addr);
   ASSERT_EQUAL(data->allocator_cfg.capacity, image.geometry.disk_size);

   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 0);
   rc = superblock_read_bootstrap(data->io_cfg.filename, &image);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL(2, image.generation);
   ASSERT_EQUAL(0, image.allocation_state_addr);

   superblock_test_corrupt_slot(data->ioh, data->io_cfg.page_size, 1);
   rc = superblock_read_bootstrap(data->io_cfg.filename, &image);
   ASSERT_FALSE(SUCCESS(rc));
}

/* A checksummed geometry still cannot make the allocator use more memory for
 * reference counts than the caller's trusted cache budget. */
CTEST2(superblock, test_bootstrap_geometry_metadata_budget)
{
   allocator_config oversized;
   allocator_config_init(&oversized, &data->io_cfg, 32 * TiB);

   superblock_context ctx;
   platform_status    rc =
      superblock_context_init(&ctx, data->ioh, &oversized, data->hid);
   ASSERT_TRUE(SUCCESS(rc));
   rc = superblock_format(&ctx, &oversized);
   ASSERT_TRUE(SUCCESS(rc));
   superblock_context_deinit(&ctx);

   data_config dcfg;
   default_data_config_init(&dcfg);
   splinterdb_env        env;
   splinterdb_env_config env_cfg = {.cache_size = 64 * MiB};
   ASSERT_EQUAL(0, splinterdb_env_init(&env, &env_cfg));
   splinterdb_config cfg = {
      .filename          = data->io_cfg.filename,
      .memtable_capacity = 8 * MiB,
      .data_cfg          = &dcfg,
   };
   splinterdb *kvs = NULL;
   ASSERT_EQUAL(STATUS_LIMIT_EXCEEDED.r, splinterdb_open(&env, &cfg, &kvs));
   ASSERT_TRUE(kvs == NULL);
   ASSERT_EQUAL(0, splinterdb_env_deinit(&env));
}

/* A checksummed newer version is not permission to roll back to its peer. */
CTEST2(superblock, test_unknown_structure_version_rejected)
{
   for (uint64 component = 0; component < 4; component++) {
      superblock_context ctx;
      platform_status    rc = superblock_context_init(
         &ctx, data->ioh, &data->allocator_cfg, data->hid);
      ASSERT_TRUE(SUCCESS(rc));
      ASSERT_TRUE(SUCCESS(superblock_format(&ctx, &data->allocator_cfg)));
      if (component == 0) {
         ctx.image->trunk_format_version++;
      } else if (component == 1) {
         ctx.image->allocator_format_version++;
      } else if (component == 2) {
         superblock_log_cut(&ctx, TEST_LOG_L1);
         ctx.image->tree.live_log.head.format_version++;
      } else {
         superblock_log_cut(&ctx, TEST_LOG_L1);
         superblock_log_cut(&ctx, TEST_LOG_L2);
         ctx.image->tree.sealed_log.head.format_version++;
      }
      ASSERT_TRUE(SUCCESS(superblock_make_durable(&ctx)));
      superblock image;
      ASSERT_TRUE(
         STATUS_IS_EQ(superblock_read_bootstrap(data->io_cfg.filename, &image),
                      STATUS_INVALID_STATE));
      ASSERT_TRUE(STATUS_IS_EQ(superblock_mount(&ctx, &data->allocator_cfg),
                               STATUS_INVALID_STATE));
      superblock_context_deinit(&ctx);
   }
}

CTEST2(superblock, test_unsupported_superblock_version_rejected)
{
   uint64 versions[] = {SUPERBLOCK_FORMAT_VERSION - 1,
                        SUPERBLOCK_FORMAT_VERSION + 1};
   for (uint64 i = 0; i < ARRAY_SIZE(versions); i++) {
      superblock_context ctx;
      ASSERT_TRUE(SUCCESS(superblock_context_init(
         &ctx, data->ioh, &data->allocator_cfg, data->hid)));
      ASSERT_TRUE(SUCCESS(superblock_format(&ctx, &data->allocator_cfg)));
      ctx.image->format_version = versions[i];
      ASSERT_TRUE(SUCCESS(superblock_make_durable(&ctx)));
      superblock image;
      /* A valid older peer must not hide an unsupported newest record. */
      ASSERT_TRUE(
         STATUS_IS_EQ(superblock_read_bootstrap(data->io_cfg.filename, &image),
                      STATUS_INVALID_STATE));
      ASSERT_TRUE(STATUS_IS_EQ(superblock_mount(&ctx, &data->allocator_cfg),
                               STATUS_INVALID_STATE));
      ASSERT_TRUE(SUCCESS(superblock_make_durable(&ctx)));
      ASSERT_TRUE(
         STATUS_IS_EQ(superblock_read_bootstrap(data->io_cfg.filename, &image),
                      STATUS_INVALID_STATE));
      /* Reformat replaces both slots, including the unsupported old peer. */
      ASSERT_TRUE(SUCCESS(superblock_format(&ctx, &data->allocator_cfg)));
      ASSERT_TRUE(
         SUCCESS(superblock_read_bootstrap(data->io_cfg.filename, &image)));
      ASSERT_TRUE(SUCCESS(superblock_mount(&ctx, &data->allocator_cfg)));
      superblock_context_deinit(&ctx);
   }
}
