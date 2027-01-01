// Copyright 2021-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * splinterdb_forked_child_test.c --
 *
 * This test exercises several cases to 'simulate' running SplinterDB in a
 * multi-process environment. Some 'parent' main() process will instantiate
 * a Splinter instance, and one or more forked-child processes will run
 * Splinter APIs. We use this test to validate that a Splinter instance
 * configured to run using shared-memory will work correctly for basic
 * functional usages in this multi-process configuration.
 * -----------------------------------------------------------------------------
 */
#include <signal.h>
#include <stdlib.h>
#include <sys/prctl.h>
#include <sys/wait.h>

#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"
#include "config.h"
#include "splinterdb_tests_private.h"
#include "stats.h"
#include "test_common.h"
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.

// Some constants to drive KV-inserts
#define TEST_KEY_SIZE   30
#define TEST_VALUE_SIZE 256

// By default, we test with 2 forked processes in most test case
#define TEST_NUM_FORKED_PROCS 2

// Function Prototypes
static void
create_default_cfg(splinterdb_config *out_cfg, data_config *default_data_cfg);

static int
init_shared_env(splinterdb_env *env, uint64 cache_size);

static void
do_many_inserts(splinterdb *kvsb, uint64 num_inserts);

static void
insert_number(splinterdb *kvsb, uint64 number);

static void
check_numbers(splinterdb *kvsb, uint64 count);

static void
safe_wait();

static void
child_exit(int status) __attribute__((noreturn));

/*
 * Global data declaration macro:
 * Each test-case is designed to be self-contained, so we do not have any
 * global SplinterDB-related data structure declarations.
 */
CTEST_DATA(splinterdb_forked_child)
{
   master_config master_cfg;
   uint64        num_inserts;      // per main() process or per thread
   uint64        num_forked_procs; // Passed down using --num-processes
   bool          am_parent;
};

// Optional setup function for suite, called before every test in suite
CTEST_SETUP(splinterdb_forked_child)
{
   data->am_parent = TRUE;

   ZERO_STRUCT(data->master_cfg);
   config_set_defaults(&data->master_cfg);

   // Expected args to parse --num-inserts, --verbose-progress.
   platform_status rc =
      config_parse(&data->master_cfg, 1, Ctest_argc, (char **)Ctest_argv);
   ASSERT_TRUE(SUCCESS(rc));

   data->num_inserts =
      (data->master_cfg.num_inserts ? data->master_cfg.num_inserts
                                    : (2 * MILLION));

   if ((data->num_inserts % MILLION) != 0) {
      platform_error_log("Test expects --num-inserts parameter to be an"
                         " integral multiple of a million.\n");
      ASSERT_EQUAL(0, (data->num_inserts % MILLION));
      return;
   }
   data->num_forked_procs = data->master_cfg.num_processes;
   if (!data->num_forked_procs) {
      data->num_forked_procs = TEST_NUM_FORKED_PROCS;
   }
}

// Optional teardown function for suite, called after every test in suite
CTEST_TEARDOWN(splinterdb_forked_child) {}

// With STATS_STRIPES=1 both processes update the same counters and histogram.
CTEST2(splinterdb_forked_child, stats_survive_child_exit)
{
   data_config config;
   default_data_config_init(&config);
   splinterdb_config cfg;
   create_default_cfg(&cfg, &config);
   cfg.use_stats = TRUE;
   splinterdb_env env;
   ASSERT_EQUAL(0, init_shared_env(&env, 64 * Mega));
   splinterdb *db;
   ASSERT_EQUAL(0, splinterdb_create(&env, &cfg, &db));

   enum { NUM_CHILDREN = 2, NUM_INSERTS = 1024 };
   for (uint64 i = 0; i < NUM_CHILDREN; i++) {
      pid_t pid = fork();
      ASSERT_TRUE(pid >= 0);
      if (pid == 0) {
         platform_assert(platform_register_thread() == 0);
         slice key = slice_create(sizeof(i), &i);
         for (uint64 n = 0; n < NUM_INSERTS; n++) {
            int rc =
               splinterdb_insert(db, key, message_create(sizeof(n), &n), NULL);
            platform_assert(rc == 0);
         }
         int rc = splinterdb_close(&db, FALSE);
         platform_assert(rc == 0 && db == NULL);
         rc = splinterdb_env_deinit(&env);
         platform_assert(rc == 0);
         platform_deregister_thread();
         child_exit(0);
      }
   }
   for (uint64 i = 0; i < NUM_CHILDREN; i++) {
      safe_wait();
   }

   const core_handle *core    = splinterdb_get_trunk_handle(db);
   uint64             inserts = 0, samples = 0;
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      const core_stats *stats = &core->stats[i];
      inserts += stats->insertions;
      samples += histogram_count(stats->insert_latency_histo);
   }
   ASSERT_EQUAL_U(NUM_CHILDREN * NUM_INSERTS, inserts);
   ASSERT_EQUAL_U(inserts, samples);
   ASSERT_EQUAL(0, splinterdb_close(&db, FALSE));
   ASSERT_EQUAL(0, splinterdb_env_deinit(&env));
}

/*
 * ------------------------------------------------------------------------------
 * Elementary test case to validate data structures and various handles as seen
 * from the child process. Establish that the child sees the same ptr-handles as
 * seen by the parent, and that all of them are correctly allocated from shared
 * memory.
 * ------------------------------------------------------------------------------
 */
CTEST2(splinterdb_forked_child, test_data_structures_handles)
{
   data_config  default_data_cfg;
   data_config *splinter_data_cfgp = &default_data_cfg;

   // Setup global data_config for Splinter's use.
   memset(splinter_data_cfgp, 0, sizeof(*splinter_data_cfgp));
   default_data_config_init(splinter_data_cfgp);

   splinterdb_config splinterdb_cfg;

   // Configure SplinterDB Instance
   memset(&splinterdb_cfg, 0, sizeof(splinterdb_cfg));

   create_default_cfg(&splinterdb_cfg, splinter_data_cfgp);

   splinterdb_env env;
   ASSERT_EQUAL(0, init_shared_env(&env, 64 * Mega));

   splinterdb *spl_handle; // To a running SplinterDB instance
   int         rc = splinterdb_create(&env, &splinterdb_cfg, &spl_handle);
   ASSERT_EQUAL(0, rc);

   int pid = platform_get_os_pid();

   // Parent / main() process is always at tid==0.
   ASSERT_EQUAL(0, platform_get_tid());

   platform_default_log(
      "Thread-ID=%lu, Parent OS-pid=%d\n", platform_get_tid(), pid);
   pid = fork();

   if (pid < 0) {
      platform_error_log("fork() of child process failed: pid=%d\n", pid);
      return;
   } else if (pid == 0) {
      platform_assert(platform_register_thread() == 0);

      // After registering w/Splinter, child process' tid will change. This
      // also checks that no earlier test case leaked a tid.
      platform_assert(platform_get_tid() == 1,
                      "Child has tid=%lu, expected 1",
                      platform_get_tid());

      // After deregistering w/Splinter, child process is back to invalid value
      platform_deregister_thread();
      platform_assert(platform_get_tid() == INVALID_TID,
                      "Child still has tid=%lu after deregistering",
                      platform_get_tid());
   }

   // Only the parent closes SplinterDB here
   if (pid) {

      safe_wait();

      // We would get assertions tripping from BTree iterator code here,
      // if the fix in platform_buffer_create_mmap() to use MAP_SHARED
      // was not in-place.
      ASSERT_EQUAL(0, splinterdb_close(&spl_handle, FALSE));
      ASSERT_EQUAL(0, splinterdb_env_deinit(&env));
   } else {
      // Child should not attempt to run the rest of the tests
      child_exit(0);
   }
}

/*
 * ------------------------------------------------------------------------------
 * Test case to try and repro a bug seen when we do just one insert from a
 * child process and then close SplinterDB from the parent process. During
 * shutdown we try to flush contents of BTree page while unmounting the
 * trunk, and run into an assertion that num_tuples found by BTree iterator
 * is expected to be "> 0", but we found not tuples.
 *
 * The issue here is (was) that we need to setup mmap()-based shared structures,
 * e.g. the buffer cache, using MAP_SHARED, so that the child process(es) "see"
 * the same buffer cache, in mmap'ed-memory, as the parent process would see.
 * ------------------------------------------------------------------------------
 */
CTEST2(splinterdb_forked_child, test_one_insert_then_close_bug)
{
   data_config  default_data_cfg;
   data_config *splinter_data_cfgp = &default_data_cfg;

   // Setup global data_config for Splinter's use.
   memset(splinter_data_cfgp, 0, sizeof(*splinter_data_cfgp));
   default_data_config_init(splinter_data_cfgp);

   splinterdb_config splinterdb_cfg;

   // Configure SplinterDB Instance
   memset(&splinterdb_cfg, 0, sizeof(splinterdb_cfg));

   create_default_cfg(&splinterdb_cfg, splinter_data_cfgp);

   splinterdb_env env;
   ASSERT_EQUAL(0, init_shared_env(&env, 64 * Mega));

   splinterdb *spl_handle; // To a running SplinterDB instance
   int         rc = splinterdb_create(&env, &splinterdb_cfg, &spl_handle);
   ASSERT_EQUAL(0, rc);

   int pid = platform_get_os_pid();

   platform_default_log(
      "Parent OS-pid=%d, ThreadID=%lu\n", pid, platform_get_tid());
   pid = fork();

   if (pid < 0) {
      platform_error_log("fork() of child process failed: pid=%d\n", pid);
      return;
   } else if (pid == 0) {
      // Perform some inserts through child process
      platform_assert(platform_register_thread() == 0);

      platform_default_log("OS-pid=%d, ThreadID=%lu: "
                           "Child execution started ...\n",
                           platform_get_os_pid(),
                           platform_get_tid());

      char   key_data[30];
      size_t key_len;

      // Basic insert of new key should succeed.
      key_len   = snprintf(key_data, sizeof(key_data), "%d", 1);
      slice key = slice_create(key_len, key_data);

      static char *to_insert_data = "some-value";
      size_t       to_insert_len  = strlen(to_insert_data);
      slice        to_insert      = slice_create(to_insert_len, to_insert_data);

      rc = splinterdb_insert(
         spl_handle, key, message_from_slice(to_insert), NULL);
      platform_assert(rc == 0, "Child insert failed: rc=%d", rc);

      key_len = snprintf(key_data, sizeof(key_data), "%d", 2);
      key     = slice_create(key_len, key_data);
      rc      = splinterdb_insert(
         spl_handle, key, message_from_slice(to_insert), NULL);
      platform_assert(rc == 0, "Child insert failed: rc=%d", rc);
   }

   // Only the parent closes SplinterDB here
   if (pid) {
      platform_default_log("OS-pid=%d, ThreadID=%lu: "
                           "Waiting for child pid=%d to complete ...\n",
                           platform_get_os_pid(),
                           platform_get_tid(),
                           pid);

      safe_wait();

      platform_default_log("OS-pid=%d, ThreadID=%lu: "
                           "Child execution wait() completed."
                           " Resuming parent ...\n",
                           platform_get_os_pid(),
                           platform_get_tid());

      // We would get assertions tripping from BTree iterator code here,
      // if the fix in platform_buffer_create_mmap() to use MAP_SHARED
      // was not in-place.
      ASSERT_EQUAL(0, splinterdb_close(&spl_handle, FALSE));
      ASSERT_EQUAL(0, splinterdb_env_deinit(&env));
   } else {
      platform_deregister_thread();
      // child should not attempt to run the rest of the tests
      child_exit(0);
   }
}

/*
 * ------------------------------------------------------------------------------
 * Test case to perform large #s of inserts in child process, enough to trigger
 * IO. Test case ensures that all IOs performed by child process are drained and
 * completed before child deregisters from Splinter. Otherwise, we will end up
 * with hard-errors when the IO completion routine uses the IO-context for the
 * parent process rather than that of the child.
 *
 * This test case actually demonstrates couple of things:
 *
 *  1. Test that a registered process can do IOs and process completion -before-
 *     it deregisters.
 *     If there are any pending async-IOs issued by a process waiting to be
 *     completed, we can verify that invoking this completion -before- the
 *     process deregisters itself from Splinter will work correctly. We use
 *     splinterdb_cache_flush() as a testing hook, to trigger a cache-flush
 *     which will go down the path of calling io_wait_all(). A registered
 *     process can do IOs and process IO completion -before- it deregisters.
 *     An attempt to deregister with outstanding pending IOs will trigger an
 *     assert.
 *
 *  2. Test that after deregistration, a process cannot issue any IOs. The
 *     IO-context state is reset to that of the parent thread, so we will end
 *     up with hard errors from IO-system calls. (We only test this indirectly.)
 *
 *     If there are any pending async-IOs issued by a process waiting to be
 *     completed, these need to be completed before the process deregisters
 *     itself from Splinter. We need the fix on Splinter-side to ensure that
 *     all pending async-IOs from this process are taken to completion.
 * ------------------------------------------------------------------------------
 */
CTEST2(splinterdb_forked_child,
       test_completion_of_outstanding_async_IOs_from_process_bug)
{
   data_config  default_data_cfg;
   data_config *splinter_data_cfgp = &default_data_cfg;

   // Setup global data_config for Splinter's use.
   memset(splinter_data_cfgp, 0, sizeof(*splinter_data_cfgp));
   default_data_config_init(splinter_data_cfgp);

   splinterdb_config splinterdb_cfg;

   // Configure SplinterDB Instance
   memset(&splinterdb_cfg, 0, sizeof(splinterdb_cfg));

   create_default_cfg(&splinterdb_cfg, splinter_data_cfgp);

   splinterdb_env env;
   ASSERT_EQUAL(0, init_shared_env(&env, 64 * Mega));

   splinterdb *spl_handle; // To a running SplinterDB instance
   int         rc = splinterdb_create(&env, &splinterdb_cfg, &spl_handle);
   ASSERT_EQUAL(0, rc);

   int pid = platform_get_os_pid();

   platform_default_log(
      "Parent OS-pid=%d, ThreadID=%lu\n", pid, platform_get_tid());
   pid = fork();

   if (pid < 0) {
      platform_error_log("fork() of child process failed: pid=%d\n", pid);
      return;
   } else if (pid == 0) {
      // Perform some inserts through child process
      platform_assert(platform_register_thread() == 0);

      platform_default_log(
         "OS-pid=%d, ThreadID=%lu: "
         "Child execution started: Test cache-flush before deregister ...\n",
         platform_get_os_pid(),
         platform_get_tid());

      do_many_inserts(spl_handle, data->num_inserts);

      // This combination of calls tests scenario (1)
      splinterdb_cache_flush(spl_handle);
      platform_deregister_thread();

      // Repeat the insert exercise: Perform some inserts through child process
      platform_assert(platform_register_thread() == 0);

      platform_default_log(
         "OS-pid=%d, ThreadID=%lu, Test cache-flush after deregister:\n",
         platform_get_os_pid(),
         platform_get_tid());

      do_many_inserts(spl_handle, data->num_inserts);

      // This combination of calls tests scenario (2)
      // As part of deregistering a thread, all pending IOs are completed
      // and the IO-context handle for this thread is reset.
      platform_deregister_thread();

      // **** DEAD CODE WARNING ****
      // You -cannot- enable this call. A thread is supposed to have
      // completely drained all its pending IOs, and it cannot do
      // any more IOs (which is what the flush below will try to do.)
      // splinterdb_cache_flush(spl_handle);

      // child should not attempt to run the rest of the tests
      child_exit(0);
   }

   // Only parent gets here
   platform_default_log("OS-pid=%d, ThreadID=%lu: "
                        "Waiting for child pid=%d to complete ...\n",
                        platform_get_os_pid(),
                        platform_get_tid(),
                        pid);

   safe_wait();

   platform_default_log("OS-pid=%d, ThreadID=%lu: "
                        "Child execution wait() completed."
                        " Resuming parent ...\n",
                        platform_get_os_pid(),
                        platform_get_tid());
   ASSERT_EQUAL(0, splinterdb_close(&spl_handle, FALSE));
   ASSERT_EQUAL(0, splinterdb_env_deinit(&env));
}

/*
 * ------------------------------------------------------------------------------
 * Test case to fire-up multiple child processes, each doing concurrent inserts.
 * This test simulates the usage of multiple clients connected to a DB-server
 * where each connection is a forked child process. We verify the stability of
 * this concurrent insert workload to establish a baseline for performance
 * measurements (elsewhere). This test case verifies that the per-process/thread
 * IO-context rework works reliably for multiple child processes performing IO
 * concurrently.
 * ------------------------------------------------------------------------------
 */
CTEST2(splinterdb_forked_child, test_multiple_forked_process_doing_IOs)
{
   data_config  default_data_cfg;
   data_config *splinter_data_cfgp = &default_data_cfg;

   // Setup global data_config for Splinter's use.
   memset(splinter_data_cfgp, 0, sizeof(*splinter_data_cfgp));
   default_data_config_init(splinter_data_cfgp);

   splinterdb_config splinterdb_cfg;

   // Configure SplinterDB Instance
   memset(&splinterdb_cfg, 0, sizeof(splinterdb_cfg));

   create_default_cfg(&splinterdb_cfg, splinter_data_cfgp);

   // We want larger cache as multiple child processes will be
   // hammering at it with large #s of inserts.
   splinterdb_env env;
   ASSERT_EQUAL(0, init_shared_env(&env, 1 * Giga));

   splinterdb *spl_handle; // To a running SplinterDB instance
   int         rc = splinterdb_create(&env, &splinterdb_cfg, &spl_handle);
   ASSERT_EQUAL(0, rc);

   int pid = platform_get_os_pid();

   platform_default_log(
      "Parent OS-pid=%d, ThreadID=%lu, fork %lu child processes.\n",
      pid,
      platform_get_tid(),
      data->num_forked_procs);

   bool wait_for_gdb = data->master_cfg.wait_for_gdb;

   // Fork n-concurrently executing child processes.
   for (int fctr = 0; data->am_parent && fctr < data->num_forked_procs; fctr++)
   {
      pid = fork();

      if (pid < 0) {
         platform_error_log("fork() of child process failed: pid=%d\n", pid);
         return;
      } else if (pid == 0) {

         // This is now executing as a child process.
         data->am_parent = FALSE;

         // If another child fails, this one might wait forever for a lock that
         // it held. So end this one when the parent reports that and aborts.
         int prc = prctl(PR_SET_PDEATHSIG, SIGKILL);
         platform_assert(prc == 0, "prctl() failed: %s", strerror(errno));

         if (wait_for_gdb) {
            trace_wait_for_gdb();
         }

         // Perform some inserts through child process
         platform_assert(platform_register_thread() == 0);

         platform_default_log(
            "OS-pid=%d, ThreadID=%lu:"
            "Child execution started: Perform %lu (%d million) inserts ..."
            " Test cache-flush before deregister ...\n",
            platform_get_os_pid(),
            platform_get_tid(),
            data->num_inserts,
            (int)(data->num_inserts / MILLION));

         do_many_inserts(spl_handle, data->num_inserts);

         /*
          * **** DEAD CODE WARNING! ****
          * Although this block is similar to what's being done in
          * test_completion_of_outstanding_async_IOs ... test case,
          * we -cannot- issue this call below. As concurrent processes
          * are executing the cache will never be in a fully clean
          * state.
          *
          *   splinterdb_cache_flush(spl_handle);
          */
         platform_deregister_thread();
         // child should not attempt to run the rest of the tests
         child_exit(0);
      }
   }

   // Only the parent closes SplinterDB here
   if (data->am_parent && pid) {
      platform_default_log("OS-pid=%d, ThreadID=%lu: "
                           "Waiting for child pid=%d to complete ...\n",
                           platform_get_os_pid(),
                           platform_get_tid(),
                           pid);

      // Wait for -ALL- children to finish, but in any order. If one fails, the
      // others might never finish, and we must still report the failure.
      for (int fctr = 0; fctr < data->num_forked_procs; fctr++) {
         safe_wait();
      }

      platform_default_log("OS-pid=%d, ThreadID=%lu: "
                           "Child execution wait() completed."
                           " Resuming parent ...\n",
                           platform_get_os_pid(),
                           platform_get_tid());

      ASSERT_EQUAL(0, splinterdb_close(&spl_handle, FALSE));
      ASSERT_EQUAL(0, splinterdb_env_deinit(&env));
   }
}

/*
 * ------------------------------------------------------------------------------
 * A child may open another database in an environment of its own, next to the
 * one which it shares with its parent, and then fork to share both with a child
 * of its own.
 * ------------------------------------------------------------------------------
 */
CTEST2(splinterdb_forked_child, test_child_opens_and_shares_another_database)
{
   splinterdb_env    env, child_env;
   data_config       default_data_cfg;
   splinterdb_config cfg, child_cfg;
   splinterdb       *kvsb, *child_kvsb;
   default_data_config_init(&default_data_cfg);
   create_default_cfg(&cfg, &default_data_cfg);
   create_default_cfg(&child_cfg, &default_data_cfg);
   child_cfg.filename = TEST_CONFIG_DEFAULT_IO_FILENAME ".child";

   ASSERT_EQUAL(0, init_shared_env(&env, 64 * Mega));
   ASSERT_EQUAL(0, splinterdb_create(&env, &cfg, &kvsb));
   insert_number(kvsb, 0);

   pid_t child = fork();
   ASSERT_TRUE(child >= 0);
   if (child == 0) {
      check_numbers(kvsb, 1);
      insert_number(kvsb, 1);
      int rc = init_shared_env(&child_env, 64 * Mega);
      platform_assert(rc == 0, "splinterdb_env_init() failed: rc=%d", rc);
      rc = splinterdb_create(&child_env, &child_cfg, &child_kvsb);
      platform_assert(rc == 0, "splinterdb_create() failed: rc=%d", rc);
      insert_number(child_kvsb, 0);
      insert_number(child_kvsb, 1);

      pid_t grandchild = fork();
      platform_assert(grandchild >= 0);
      if (grandchild == 0) {
         check_numbers(kvsb, 2);
         check_numbers(child_kvsb, 2);
         insert_number(kvsb, 2);
         insert_number(child_kvsb, 2);
         platform_deregister_thread();
         child_exit(0);
      }
      safe_wait();
      check_numbers(kvsb, 3);
      check_numbers(child_kvsb, 3);
      rc = splinterdb_close(&child_kvsb, FALSE);
      platform_assert(rc == 0, "splinterdb_close() failed: rc=%d", rc);
      rc = splinterdb_env_deinit(&child_env);
      platform_assert(rc == 0, "splinterdb_env_deinit() failed: rc=%d", rc);
      insert_number(kvsb, 3);
      platform_deregister_thread();
      child_exit(0);
   }
   safe_wait();
   check_numbers(kvsb, 4);
   ASSERT_EQUAL(0, splinterdb_close(&kvsb, FALSE));
   ASSERT_EQUAL(0, splinterdb_env_deinit(&env));

   ASSERT_EQUAL(0, init_shared_env(&env, 64 * Mega));
   ASSERT_EQUAL(0, splinterdb_open(&env, &child_cfg, &child_kvsb));
   check_numbers(child_kvsb, 3);
   ASSERT_EQUAL(0, splinterdb_close(&child_kvsb, FALSE));
   ASSERT_EQUAL(0, splinterdb_env_deinit(&env));
   ASSERT_EQUAL(0, unlink(child_cfg.filename));
}

/*
 * ------------------------------------------------------------------------------
 * Helper functions.
 * ------------------------------------------------------------------------------
 */
static void
create_default_cfg(splinterdb_config *out_cfg, data_config *default_data_cfg)
{
   *out_cfg = (splinterdb_config){.filename = TEST_CONFIG_DEFAULT_IO_FILENAME,
                                  .memtable_capacity = 8 * Mega,
                                  .disk_size         = 10 * Giga,
                                  .data_cfg          = default_data_cfg};
}

// By default, all test cases in this file need to run with shared memory
// configured. Cache is sized small as most test cases want to exercise
// heavy IOs, which will happen more easily with smaller caches.
static int
init_shared_env(splinterdb_env *env, uint64 cache_size)
{
   splinterdb_env_config cfg = {.cache_size = cache_size, .use_shmem = TRUE};
   return splinterdb_env_init(env, &cfg);
}

/*
 * do_many_inserts() - Driver which will perform large #s of inserts, enough to
 * cause an IO. All inserts are sequential.
 */
static void
do_many_inserts(splinterdb *kvsb, uint64 num_inserts)
{
   char key_data[TEST_KEY_SIZE];
   char val_data[TEST_VALUE_SIZE];

   uint64 start_key = 0;

   uint64 start_time = platform_get_timestamp();

   threadid thread_idx = platform_get_tid();

   // Test is written to insert multiples of millions per thread.
   platform_assert((num_inserts % MILLION) == 0);

   platform_default_log("%s()::%d:Thread-%-lu inserts %lu (%lu million)"
                        ", sequential key, sequential value, "
                        "KV-pairs starting from %lu ...\n",
                        __func__,
                        __LINE__,
                        thread_idx,
                        num_inserts,
                        (num_inserts / MILLION),
                        start_key);

   uint64 ictr = 0;
   uint64 jctr = 0;

   bool verbose_progress = TRUE;
   memset(val_data, 'V', sizeof(val_data));
   uint64 val_len = sizeof(val_data);

   for (ictr = 0; ictr < (num_inserts / MILLION); ictr++) {
      for (jctr = 0; jctr < MILLION; jctr++) {

         uint64 id = (start_key + (ictr * MILLION) + jctr);

         // Generate sequential key data
         snprintf(key_data, sizeof(key_data), "%lu", id);
         uint64 key_len = strlen(key_data);

         slice key = slice_create(key_len, key_data);
         slice val = slice_create(val_len, val_data);

         int rc = splinterdb_insert(kvsb, key, message_from_slice(val), NULL);
         platform_assert(rc == 0, "Insert of key %lu failed: rc=%d", id, rc);
      }
      if (verbose_progress) {
         platform_default_log(
            "%s()::%d:Thread-%lu Inserted %lu million KV-pairs ...\n",
            __func__,
            __LINE__,
            thread_idx,
            (ictr + 1));
      }
   }
   // A short run can finish in less than one second.
   double elapsed_s = (double)platform_timestamp_elapsed(start_time) / BILLION;
   platform_default_log("%s()::%d:Thread-%lu Inserted %lu million KV-pairs in "
                        "%.3f s, %.0f rows/s\n",
                        __func__,
                        __LINE__,
                        thread_idx,
                        ictr, // outer-loop ends at #-of-Millions inserted
                        elapsed_s,
                        elapsed_s > 0 ? num_inserts / elapsed_s : 0.0);
}

static void
insert_number(splinterdb *kvsb, uint64 number)
{
   slice bytes = slice_create(sizeof(number), &number);
   int   rc = splinterdb_insert(kvsb, bytes, message_from_slice(bytes), NULL);
   platform_assert(rc == 0, "Insert of %lu failed: rc=%d", number, rc);
}

/* Checks that insert_number() has inserted exactly the numbers below count. */
static void
check_numbers(splinterdb *kvsb, uint64 count)
{
   splinterdb_lookup_result result;
   splinterdb_lookup_result_init(kvsb, &result);
   for (uint64 number = 0; number <= count; number++) {
      slice bytes = slice_create(sizeof(number), &number);
      int   rc    = splinterdb_lookup(kvsb, bytes, &result);
      platform_assert(rc == 0, "Lookup of %lu failed: rc=%d", number, rc);
      platform_assert(splinterdb_lookup_found(&result) == (number < count),
                      "Lookup of %lu, expected only those below %lu",
                      number,
                      count);
      if (number < count) {
         slice value;
         rc = splinterdb_lookup_result_value(&result, &value);
         platform_assert(rc == 0, "No value for %lu: rc=%d", number, rc);
         platform_assert(slice_length(value) == sizeof(number)
                         && memcmp(slice_data(value), &number, sizeof(number))
                               == 0);
      }
   }
   splinterdb_lookup_result_deinit(&result);
}

static void
safe_wait()
{
   int wstatus;
   int wr = wait(&wstatus);
   platform_assert(wr != -1, "wait failure: %s", strerror(errno));
   platform_assert(WIFEXITED(wstatus),
                   "Child terminated abnormally: SIGNAL=%d",
                   WIFSIGNALED(wstatus) ? WTERMSIG(wstatus) : 0);
   platform_assert(WEXITSTATUS(wstatus) == 0);
}

/*
 * End a forked child without running exit handlers: it has a copy of the
 * parent's heap, and LeakSanitizer would report what only the parent can free.
 *
 * Checks in a child must use platform_assert(). A failed ASSERT_*() would jump
 * into the child's copy of the test loop, and go on with the next test case.
 */
static void
child_exit(int status)
{
   fflush(NULL);
   _exit(status);
}
