// Copyright 2022-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * limitations_test.c --
 *
 * Exercises SplinterDB configuration interfaces with unsupported parameters
 * and confirm that we are not able to sneak-through. This would, otherwise,
 * lead to configuring Splinter instance with parameters that are either
 * unworkable, or currently unsupported.
 * -----------------------------------------------------------------------------
 */
#include "clockcache.h"
#include "data_internal.h"
#include "memtable.h"
#include "rc_allocator.h"
#include "task.h"
#include "functional/test.h"
#include "splinterdb/splinterdb.h"
#include "splinterdb/default_data_config.h"
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.
#include "platform_threads.h"
#include "platform_units.h"

static void
create_default_cfg(splinterdb_config *out_cfg, data_config *default_data_cfg);

static int
limitations_merge_tuples(const data_config *cfg,
                         slice              key,
                         message            old_message,
                         merge_accumulator *new_message)
{
   (void)cfg;
   (void)key;
   (void)old_message;
   (void)new_message;
   return 0;
}

/*
 * Global data declaration macro:
 */
CTEST_DATA(limitations)
{
   // Declare head handles for io, allocator, cache and splinter allocation.
   platform_heap_id hid;

   // Config structs required, as per splinter_test() setup work.
   system_config *system_cfg;

   rc_allocator al;

   // Following get setup pointing to allocated memory
   io_handle             *io;
   clockcache            *clock_cache;
   task_system           *tasks;
   test_message_generator gen;

   // Test execution related configuration
   test_exec_config test_exec_cfg;
   bool             use_shmem;

   // For the tests which create databases
   splinterdb_env_config env_cfg;
   splinterdb_env        env;
};

/*
 * Setup heap memory to be used later to test Splinter configuration.
 * splinter_test().
 */
CTEST_SETUP(limitations)
{
   ASSERT_EQUAL(0, platform_register_thread());
   // All test cases in this test usually deal with error handling
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);

   uint64 heap_capacity = (512 * MiB);

   data->use_shmem = config_parse_use_shmem(Ctest_argc, (char **)Ctest_argv);
   // Create a heap for io, allocator, cache and splinter
   platform_status rc = platform_heap_create(
      platform_get_module_id(), heap_capacity, data->use_shmem, &data->hid);
   platform_assert_status_ok(rc);

   data->env_cfg = (splinterdb_env_config){
      .cache_size = 256 * Mega,
      .use_shmem  = data->use_shmem,
   };
   ASSERT_EQUAL(0, splinterdb_env_init(&data->env, &data->env_cfg));
}

/*
 * Tear down memory allocated for various sub-systems. Shutdown Splinter.
 */
CTEST_TEARDOWN(limitations)
{
   ASSERT_EQUAL(0, splinterdb_env_deinit(&data->env));
   platform_heap_destroy(&data->hid);
   platform_deregister_thread();
}

/*
 * **************************************************************************
 * Basic test case to verify that an attempt to go through lower-level
 * Splinter sub-system initializtion routines will correctly trap invalid
 * page- / extent-size parameters.
 * **************************************************************************
 */
CTEST2(limitations, test_io_init_invalid_page_size)
{
   platform_status rc;
   uint64          num_tables = 1;

   // Allocate memory for global config structures
   data->system_cfg =
      TYPED_ARRAY_MALLOC(data->hid, data->system_cfg, num_tables);

   ZERO_STRUCT(data->test_exec_cfg);

   rc = test_parse_args_n(data->system_cfg,
                          &data->test_exec_cfg,
                          NULL,
                          &data->gen,
                          num_tables,
                          Ctest_argc, // argc/argv globals setup by CTests
                          (char **)Ctest_argv);
   platform_assert_status_ok(rc);

   // Hard-fix the configured default page-size to an illegal value
   uint64 page_size_configured = data->system_cfg->io_cfg.page_size;
   ASSERT_EQUAL(page_size_configured, 4096);

   data->system_cfg->io_cfg.page_size = 2048;

   // This should fail.
   data->io = io_handle_create(&data->system_cfg->io_cfg, data->hid);
   ASSERT_TRUE(data->io == NULL);

   // This should fail.
   data->system_cfg->io_cfg.page_size = (page_size_configured * 2);
   data->io = io_handle_create(&data->system_cfg->io_cfg, data->hid);
   ASSERT_TRUE(data->io == NULL);

   // Restore, and now set extent-size to invalid value
   data->system_cfg->io_cfg.page_size = page_size_configured;

   // This should succeed, finally!.
   data->io = io_handle_create(&data->system_cfg->io_cfg, data->hid);
   ASSERT_TRUE(data->io != NULL);

   // Release resources acquired in this test case.
   io_handle_destroy(data->io);

   if (data->system_cfg) {
      platform_free(data->hid, data->system_cfg);
   }
}

/*
 * Test case to verify that we fail to initialize the IO sub-system with
 * an invalid extent-size. Page-size is left as configured, and we diddle
 * with extent size to verify error handling.
 */
CTEST2(limitations, test_io_init_invalid_extent_size)
{
   platform_status rc;
   uint64          num_tables = 1;

   // Allocate memory for global config structures
   data->system_cfg =
      TYPED_ARRAY_MALLOC(data->hid, data->system_cfg, num_tables);

   ZERO_STRUCT(data->test_exec_cfg);

   rc = test_parse_args_n(data->system_cfg,
                          &data->test_exec_cfg,
                          NULL,
                          &data->gen,
                          num_tables,
                          Ctest_argc, // argc/argv globals setup by CTests
                          (char **)Ctest_argv);
   platform_assert_status_ok(rc);

   uint64 pages_per_extent = (data->system_cfg->io_cfg.extent_size
                              / data->system_cfg->io_cfg.page_size);
   ASSERT_EQUAL(MAX_PAGES_PER_EXTENT,
                pages_per_extent,
                "pages_per_extent=%lu != MAX_PAGES_PER_EXTENT=%lu ",
                pages_per_extent,
                MAX_PAGES_PER_EXTENT);

   uint64 extent_size_configured = data->system_cfg->io_cfg.extent_size;

   // This should fail.
   data->system_cfg->io_cfg.extent_size = data->system_cfg->io_cfg.page_size;
   data->io = io_handle_create(&data->system_cfg->io_cfg, data->hid);
   ASSERT_TRUE(data->io == NULL);

   // Halving the # of pages/extent. This should fail.
   data->system_cfg->io_cfg.extent_size =
      (data->system_cfg->io_cfg.page_size * pages_per_extent) / 2;
   data->io = io_handle_create(&data->system_cfg->io_cfg, data->hid);
   ASSERT_TRUE(data->io == NULL);

   // Doubling the # of pages/extent. This should fail.
   data->system_cfg->io_cfg.extent_size =
      (data->system_cfg->io_cfg.page_size * pages_per_extent * 2);
   data->io = io_handle_create(&data->system_cfg->io_cfg, data->hid);
   ASSERT_TRUE(data->io == NULL);

   data->system_cfg->io_cfg.extent_size = extent_size_configured;

   // This should succeed, finally!.
   data->io = io_handle_create(&data->system_cfg->io_cfg, data->hid);
   ASSERT_TRUE(data->io != NULL);
   io_handle_destroy(data->io);

   if (data->system_cfg) {
      platform_free(data->hid, data->system_cfg);
   }
}

/*
 * Test creating SplinterDB with an invalid task system configuration.
 */
CTEST2(limitations, test_splinterdb_create_invalid_task_system_config)
{
   splinterdb       *kvsb = NULL;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   // Cannot use up all possible threads for just bg-threads.
   cfg.num_normal_bg_threads   = (MAX_THREADS - 1);
   cfg.num_memtable_bg_threads = 1;

   int rc = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.num_normal_bg_threads = UINT64_MAX;
   rc                        = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.num_memtable_bg_threads = UINT64_MAX;
   rc                          = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);
}

/* Checks that an environment cannot be initialized with this configuration. */
static void
check_invalid_env_config(const splinterdb_env_config *cfg)
{
   splinterdb_env env;
   ASSERT_EQUAL(EINVAL, splinterdb_env_init(&env, cfg));
}

CTEST2(limitations, test_env_invalid_cache_size)
{
   const uint64 bad_sizes[] = {
      0,
      data->env_cfg.cache_size + 1,
      65 * TEST_CONFIG_DEFAULT_PAGE_SIZE,
      (UINT64_C(1) << 32) * TEST_CONFIG_DEFAULT_PAGE_SIZE,
   };
   for (uint64 i = 0; i < ARRAY_SIZE(bad_sizes); i++) {
      splinterdb_env_config cfg = data->env_cfg;
      cfg.cache_size            = bad_sizes[i];
      check_invalid_env_config(&cfg);
   }
}

CTEST2(limitations, test_splinterdb_create_invalid_fanout)
{
   splinterdb       *kvsb = NULL;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   cfg.fanout = 1;
   int rc     = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.fanout = (UINT64_C(1) << 32) + 1;
   rc         = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.fanout = trunk_max_fanout(TEST_CONFIG_DEFAULT_PAGE_SIZE) + 1;
   rc         = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   /* The format-derived bound itself remains valid. */
   create_default_cfg(&cfg, &default_data_cfg);
   cfg.fanout = trunk_max_fanout(TEST_CONFIG_DEFAULT_PAGE_SIZE);
   rc         = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_EQUAL(0, rc);
   ASSERT_EQUAL(0, splinterdb_close(&kvsb, FALSE));
}

/* Uses an environment whose cache has this size instead of the current one. */
static void
set_cache_size(struct CTEST_IMPL_DATA_SNAME(limitations) * data,
               uint64 cache_size)
{
   ASSERT_EQUAL(0, splinterdb_env_deinit(&data->env));
   data->env_cfg.cache_size = cache_size;
   ASSERT_EQUAL(0, splinterdb_env_init(&data->env, &data->env_cfg));
}

CTEST2(limitations, test_cache_must_fit_all_pinned_memtables)
{
   splinterdb       *db = NULL;
   splinterdb_config cfg;
   data_config       dcfg;
   default_data_config_init(&dcfg);
   create_default_cfg(&cfg, &dcfg);

   // Four default memtables have a combined physical budget of 192 MiB.
   set_cache_size(data, 192 * MiB - 64 * TEST_CONFIG_DEFAULT_PAGE_SIZE);
   ASSERT_EQUAL(EINVAL, splinterdb_create(&data->env, &cfg, &db));
   ASSERT_NULL(db);
   set_cache_size(data, 192 * MiB);
   ASSERT_EQUAL(0, splinterdb_create(&data->env, &cfg, &db));
   ASSERT_EQUAL(0, splinterdb_close(&db, FALSE));

   // Each slot needs its own final partial extent.
   cfg.memtable_capacity = 1 * MiB + 1;
   set_cache_size(data, 8 * MiB + 2 * TEST_CONFIG_DEFAULT_EXTENT_SIZE);
   ASSERT_EQUAL(EINVAL, splinterdb_open(&data->env, &cfg, &db));
   ASSERT_NULL(db);
   set_cache_size(data, 8 * MiB + 4 * TEST_CONFIG_DEFAULT_EXTENT_SIZE);
   ASSERT_EQUAL(0, splinterdb_open(&data->env, &cfg, &db));
   ASSERT_EQUAL(0, splinterdb_close(&db, FALSE));
}

CTEST2(limitations, test_splinterdb_create_invalid_memtable_capacity)
{
   splinterdb       *kvsb = NULL;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);
   cfg.memtable_capacity = UINT64_MAX / MEMTABLE_SPACE_OVERHEAD_FACTOR + 1;
   ASSERT_EQUAL(STATUS_BAD_PARAM.r, splinterdb_create(&data->env, &cfg, &kvsb));
   cfg.memtable_capacity--;
   ASSERT_EQUAL(STATUS_BAD_PARAM.r, splinterdb_create(&data->env, &cfg, &kvsb));
}

CTEST2(limitations, test_memtable_capacity_must_allow_first_insert)
{
   splinterdb       *db = NULL;
   splinterdb_config cfg;
   data_config       dcfg;
   default_data_config_init(&dcfg);
   create_default_cfg(&cfg, &dcfg);

   // An empty tree already uses 11 extents. One more byte rounds the
   // physical limit up to 12 extents and admits the first insertion.
   cfg.memtable_capacity =
      11 * TEST_CONFIG_DEFAULT_EXTENT_SIZE / MEMTABLE_SPACE_OVERHEAD_FACTOR;
   ASSERT_EQUAL(STATUS_BAD_PARAM.r, splinterdb_create(&data->env, &cfg, &db));
   ASSERT_NULL(db);
   cfg.memtable_capacity++;
   ASSERT_EQUAL(0, splinterdb_create(&data->env, &cfg, &db));
   ASSERT_EQUAL(0,
                splinterdb_insert(
                   db, slice_create(1, "k"), message_create(1, "v"), NULL));
   ASSERT_EQUAL(0, splinterdb_close(&db, FALSE));
}

CTEST2(limitations, test_splinterdb_create_invalid_data_callbacks)
{
   splinterdb       *kvsb = NULL;
   splinterdb_config cfg;
   data_config       valid;
   data_config       invalid;

   default_data_config_init(&valid);

   invalid             = valid;
   invalid.key_compare = NULL;
   create_default_cfg(&cfg, &invalid);
   ASSERT_NOT_EQUAL(0, splinterdb_create(&data->env, &cfg, &kvsb));

   invalid          = valid;
   invalid.key_hash = NULL;
   create_default_cfg(&cfg, &invalid);
   ASSERT_NOT_EQUAL(0, splinterdb_create(&data->env, &cfg, &kvsb));

   invalid               = valid;
   invalid.key_to_string = NULL;
   create_default_cfg(&cfg, &invalid);
   ASSERT_NOT_EQUAL(0, splinterdb_create(&data->env, &cfg, &kvsb));

   invalid                   = valid;
   invalid.message_to_string = NULL;
   create_default_cfg(&cfg, &invalid);
   ASSERT_NOT_EQUAL(0, splinterdb_create(&data->env, &cfg, &kvsb));

   invalid              = valid;
   invalid.merge_tuples = limitations_merge_tuples;
   create_default_cfg(&cfg, &invalid);
   ASSERT_NOT_EQUAL(0, splinterdb_create(&data->env, &cfg, &kvsb));

   invalid                    = valid;
   invalid.merge_tuples       = NULL;
   invalid.merge_tuples_final = NULL;

   merge_accumulator accumulator;
   message           update =
      message_create_internal(MESSAGE_TYPE_UPDATE, NULL, slice_create(1, "u"));
   ASSERT_TRUE(merge_accumulator_init_from_message(
      &accumulator, PROCESS_PRIVATE_HEAP_ID, update));
   key     tuple_key = key_create_from_slice(FALSE, slice_create(1, "k"));
   message old_message =
      message_create_internal(MESSAGE_TYPE_INSERT, NULL, slice_create(1, "v"));
   ASSERT_NOT_EQUAL(
      0, data_merge_tuples(&invalid, tuple_key, old_message, &accumulator));
   ASSERT_NOT_EQUAL(0,
                    data_merge_tuples_final(&invalid, tuple_key, &accumulator));
   merge_accumulator_deinit(&accumulator);

   create_default_cfg(&cfg, &invalid);
   ASSERT_EQUAL(0, splinterdb_create(&data->env, &cfg, &kvsb));
   ASSERT_EQUAL(STATUS_BAD_PARAM.r,
                splinterdb_update(
                   kvsb, slice_create(1, "k"), message_create(1, "v"), NULL));
   ASSERT_EQUAL(0, splinterdb_close(&kvsb, FALSE));
}

CTEST2(limitations, test_allocation_exhaustion_returns_error)
{
   splinterdb       *kvsb = NULL;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);
   cfg.disk_size = 4 * MiB;

   /* This fills part of the memtable ring before a later mini-allocator
    * reservation fails.  Repeating it also exercises the complete unwind. */
   for (uint64 attempt = 0; attempt < 2; attempt++) {
      int rc = splinterdb_create(&data->env, &cfg, &kvsb);
      ASSERT_EQUAL(STATUS_NO_SPACE.r, rc);
      ASSERT_NULL(kvsb);
   }
}

CTEST2(limitations, test_runtime_allocation_exhaustion_returns_error)
{
   splinterdb *kvsb = NULL;
   data_config default_data_cfg;

   default_data_config_init(&default_data_cfg);
   const uint64 disk_sizes[] = {
      8 * MiB,  /* branch packing runs out of extents */
      15 * MiB, /* recycling an incorporated memtable runs out */
   };

   for (uint64 size_no = 0; size_no < ARRAY_SIZE(disk_sizes); size_no++) {
      splinterdb_config cfg;
      create_default_cfg(&cfg, &default_data_cfg);
      cfg.disk_size         = disk_sizes[size_no];
      cfg.memtable_capacity = 1 * MiB;
      ASSERT_EQUAL(0, splinterdb_create(&data->env, &cfg, &kvsb));

      char key[32];
      char value[1024];
      memset(value, 'v', sizeof(value));
      int rc = 0;
      for (uint64 i = 0; i < 10000 && rc == 0; i++) {
         int key_len = snprintf(key, sizeof(key), "%020lu", i);
         ASSERT_TRUE(0 < key_len && (uint64)key_len < sizeof(key));
         rc = splinterdb_insert(kvsb,
                                slice_create((uint64)key_len, key),
                                message_create(sizeof(value), value),
                                NULL);
      }
      ASSERT_EQUAL(STATUS_NO_SPACE.r, rc);

      /* The forced close may report that an unlogged in-memory memtable was
       * not preserved, but it must release the handle without an assertion or
       * stall. */
      (void)splinterdb_close(&kvsb, TRUE);
      ASSERT_NULL(kvsb);
   }
}

/*
 * Filter widths are public uint64 values, while the routing-filter format uses
 * uint32 fields. Reject invalid values before narrowing them or using the
 * index width as a shift count.
 */
CTEST2(limitations, test_splinterdb_create_invalid_filter_config)
{
   splinterdb       *kvsb;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   cfg.filter_hash_size = 33;
   int rc               = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.filter_log_index_size = 32;
   rc                        = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.filter_hash_size      = 8;
   cfg.filter_log_index_size = 9;
   rc                        = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.filter_hash_size = (UINT64_C(1) << 32) + 26;
   rc                   = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.filter_log_index_size = (UINT64_C(1) << 32) + 9;
   rc                        = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);
}

CTEST2(limitations, test_env_invalid_page_size)
{
   const uint64 bad_sizes[] = {
      2 * KiB, 2 * TEST_CONFIG_DEFAULT_PAGE_SIZE, 3000};
   for (uint64 i = 0; i < ARRAY_SIZE(bad_sizes); i++) {
      splinterdb_env_config cfg = data->env_cfg;
      cfg.page_size             = bad_sizes[i];
      check_invalid_env_config(&cfg);
   }
}

CTEST2(limitations, test_env_invalid_extent_size)
{
   const uint64 bad_sizes[] = {TEST_CONFIG_DEFAULT_EXTENT_SIZE / 2,
                               TEST_CONFIG_DEFAULT_EXTENT_SIZE * 2};
   for (uint64 i = 0; i < ARRAY_SIZE(bad_sizes); i++) {
      splinterdb_env_config cfg = data->env_cfg;
      cfg.extent_size           = bad_sizes[i];
      check_invalid_env_config(&cfg);
   }
}

CTEST2(limitations, test_env_invalid_shmem_size)
{
   splinterdb_env_config cfg = data->env_cfg;
   cfg.use_shmem             = FALSE;
   cfg.shmem_size            = 64 * MiB;
   check_invalid_env_config(&cfg);

   // The cache needs more than this.
   cfg.use_shmem  = TRUE;
   cfg.shmem_size = 64 * KiB;
   splinterdb_env env;
   ASSERT_EQUAL(ENOMEM, splinterdb_env_init(&env, &cfg));
}

/*
 * Negative test-case to verify that we are properly detecting an
 * insufficient disk-size. (This was discovered while building C-sample
 * programs; basically a user-error.)
 */
CTEST2(limitations, test_create_zero_disk_size)
{
   splinterdb       *kvsb;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   // Hard-fix this, to see if an error is raised.
   cfg.disk_size = 0;

   int rc = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);
}

CTEST2(limitations, test_create_zero_extent_capacity)
{
   splinterdb       *kvsb;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   // Hard-fix this to some non-zero value, to see if an error is raised.
   cfg.disk_size = 256; // bytes

   int rc = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);
}

CTEST2(limitations, test_disk_size_not_integral_multiple_of_page_size)
{
   splinterdb       *kvsb;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   // Hard-fix this to some non-integral multiple of configured page-size.
   // Will trip an internal check that validates that disk-capacity specified
   // can be carved up into exact # of pages.
   cfg.disk_size = (TEST_CONFIG_DEFAULT_PAGE_SIZE * 100)
                   + (TEST_CONFIG_DEFAULT_PAGE_SIZE / 2);

   int rc = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);
}

CTEST2(limitations, test_disk_size_not_integral_multiple_of_extents)
{
   splinterdb       *kvsb;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   // Hard-fix this to some non-integral multiple of configured extent-size.
   // Will trip an internal check that validates that disk-capacity specified
   // can be carved up into exact # of extents. Configure the disk-size so
   // that it _is_ a multiple of page-size, thereby, moving past the checks
   // verified by test_disk_size_not_integral_multiple_of_page_size() case.
   cfg.disk_size =
      (TEST_CONFIG_DEFAULT_EXTENT_SIZE * 100) + TEST_CONFIG_DEFAULT_PAGE_SIZE;

   int rc = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);
}

/*
 * Check that errors on file-opening are returned, not asserted.
 * Previously, a user error, e.g. bad file permissions, would
 * just crash the program.
 */
CTEST2(limitations, test_file_error_returns)
{
   splinterdb       *kvsb;
   splinterdb_config cfg;
   data_config       default_data_cfg;

   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);

   cfg.filename = "/dev/null/this-file-cannot-possibly-be-opened";

   // this will fail, but shouldn't crash!
   int rc = splinterdb_create(&data->env, &cfg, &kvsb);
   ASSERT_NOT_EQUAL(0, rc);
   // if we've made it this far, at least the application can report
   // the error and recover!
}

CTEST2(limitations, test_oversized_paths_return_bad_param)
{
   splinterdb       *kvsb = NULL;
   splinterdb_config cfg;
   data_config       default_data_cfg;
   char              oversized_path[MAX_STRING_LENGTH + 1];

   memset(oversized_path, 'x', sizeof(oversized_path) - 1);
   oversized_path[sizeof(oversized_path) - 1] = '\0';
   default_data_config_init(&default_data_cfg);

   create_default_cfg(&cfg, &default_data_cfg);
   cfg.filename = oversized_path;
   ASSERT_EQUAL(STATUS_BAD_PARAM.r, splinterdb_create(&data->env, &cfg, &kvsb));
   ASSERT_NULL(kvsb);
}

/*
 * Helper routine to create a valid Splinter configuration.
 */
static void
create_default_cfg(splinterdb_config *out_cfg, data_config *default_data_cfg)
{
   *out_cfg = (splinterdb_config){.filename  = TEST_CONFIG_DEFAULT_IO_FILENAME,
                                  .disk_size = 127 * Mega,
                                  .data_cfg  = default_data_cfg};
}
