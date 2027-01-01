// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * splinterdb_process_exit_test.c --
 *
 * Test what survives when a process exits without closing SplinterDB, and that
 * other processes do not notice.
 *
 * The table of thread IDs is shared with all forked children once a process has
 * created it, and a child that exits without closing SplinterDB leaves its IDs
 * allocated there. So the parent must not use SplinterDB here: then each child
 * creates a table of its own. Test cases which do use it in the parent belong
 * in another program, as the compiler may reorder the cases in this one.
 *
 * Checks in a child must use platform_assert(). A failed ASSERT_*() would jump
 * into the child's copy of the test loop, and go on with the next test case.
 * -----------------------------------------------------------------------------
 */
#include <fcntl.h>
#include <stdlib.h>
#include <sys/wait.h>

#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"
#include "config.h"
#include "laio.h"
#include "splinterdb_tests_private.h"
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.

enum { LARGE_LOG_NUM_KEYS = 70 * 1000, LARGE_LOG_VALUE_SIZE = 1000 };

static void
init_env(splinterdb_env *env, const splinterdb_env_config *cfg)
{
   int rc = splinterdb_env_init(env, cfg);
   platform_assert(rc == 0, "splinterdb_env_init() failed: rc=%d", rc);
}

static void
deinit_env(splinterdb_env *env)
{
   int rc = splinterdb_env_deinit(env);
   platform_assert(rc == 0, "splinterdb_env_deinit() failed: rc=%d", rc);
}

static void
fill_log(splinterdb_env *env, const splinterdb_config *cfg)
{
   splinterdb *db;
   int         rc = splinterdb_create(env, cfg, &db);
   platform_assert(rc == 0, "splinterdb_create() failed: rc=%d", rc);
   for (uint64 i = 0; i < LARGE_LOG_NUM_KEYS; i++) {
      char value[LARGE_LOG_VALUE_SIZE];
      memset(value, i % 251, sizeof(value));
      rc = splinterdb_insert(db,
                             slice_create(sizeof(i), &i),
                             message_create(sizeof(value), value),
                             NULL);
      platform_assert(rc == 0, "Insert of key %lu failed: rc=%d", i, rc);
   }
   rc = splinterdb_durable_barrier(db, SPLINTERDB_NOTIFICATION_BLOCKING);
   platform_assert(rc == 0, "splinterdb_durable_barrier() failed: rc=%d", rc);
}

static void
replay_log(splinterdb_env *env, const splinterdb_config *cfg)
{
   splinterdb *db;
   int         rc = splinterdb_open(env, cfg, &db);
   platform_assert(rc == 0, "splinterdb_open() failed: rc=%d", rc);
   splinterdb_lookup_result result;
   splinterdb_lookup_result_init(db, &result);
   for (uint64 i = 0; i < LARGE_LOG_NUM_KEYS; i++) {
      char value[LARGE_LOG_VALUE_SIZE];
      memset(value, i % 251, sizeof(value));
      rc = splinterdb_lookup(db, slice_create(sizeof(i), &i), &result);
      platform_assert(rc == 0, "Lookup of key %lu failed: rc=%d", i, rc);
      platform_assert(splinterdb_lookup_found(&result), "Key %lu not found", i);
      slice actual;
      rc = splinterdb_lookup_result_value(&result, &actual);
      platform_assert(rc == 0, "No value for key %lu: rc=%d", i, rc);
      platform_assert(slice_length(actual) == sizeof(value)
                         && memcmp(slice_data(actual), value, sizeof(value))
                               == 0,
                      "Key %lu has a wrong value",
                      i);
   }
   splinterdb_lookup_result_deinit(&result);
   rc = splinterdb_close(&db, FALSE);
   platform_assert(rc == 0, "splinterdb_close() failed: rc=%d", rc);
   deinit_env(env);
}

/* The log is larger than all of the shared memory. */
CTEST(splinterdb_process_exit, large_log_in_shared_memory_survives_process_exit)
{
   data_config dcfg;
   default_data_config_init(&dcfg);
   const splinterdb_env_config env_cfg = {
      .cache_size = 256 * Mega,
      .use_shmem  = TRUE,
      .shmem_size = 64 * Mega,
   };
   const splinterdb_config cfg = {
      .filename                  = TEST_CONFIG_DEFAULT_IO_FILENAME,
      .disk_size                 = 1 * Giga,
      .data_cfg                  = &dcfg,
      .use_log                   = TRUE,
      .checkpoint_log_size_bytes = UINT64_MAX,
   };
   void (*steps[])(splinterdb_env *, const splinterdb_config *) = {fill_log,
                                                                   replay_log};
   for (uint64 i = 0; i < ARRAY_SIZE(steps); i++) {
      pid_t child = fork();
      ASSERT_TRUE(child >= 0);
      if (child == 0) {
         splinterdb_env env;
         init_env(&env, &env_cfg);
         steps[i](&env, &cfg);
         _exit(0);
      }
      int status;
      ASSERT_EQUAL(child, waitpid(child, &status, 0));
      ASSERT_TRUE(WIFEXITED(status));
      ASSERT_EQUAL(0, WEXITSTATUS(status));
   }
}

/* The first child never closes, checkpoints, or explicitly makes the log
 * durable. Only the configured automatic threshold can make these records
 * replayable. A second child replays and checks them. */
CTEST(splinterdb_process_exit, automatic_log_barriers_survive_process_exit)
{
   data_config dcfg;
   default_data_config_init(&dcfg);
   const splinterdb_env_config env_cfg = {.cache_size = 256 * Mega};
   for (unsigned variant = 0; variant < 3; variant++) {
      splinterdb_config cfg = {
         .filename                   = TEST_CONFIG_DEFAULT_IO_FILENAME,
         .disk_size                  = 4 * Giga,
         .data_cfg                   = &dcfg,
         .use_log                    = TRUE,
         .num_normal_bg_threads      = 1,
         .queue_scale_percent        = UINT64_MAX,
         .log_group_size_pages       = variant ? 0 : 1,
         .blob_max_descriptor_size   = variant == 2 ? 128 : 0,
         .checkpoint_log_size_bytes  = UINT64_MAX,
         .checkpoint_log_grace_bytes = UINT64_MAX,
      };
      const uint64 count = variant ? 4 : 32;
      /* Both blob cases cross the default 1024-page threshold per insert.
       * The final case exceeds a 128-byte descriptor's direct extent array,
       * so automatic durability must include blob pointer pages as well. */
      const uint64 value_sizes[] = {128, 1024 * 4096 + 1, 8 * Mega + 1};
      const uint64 value_size    = value_sizes[variant];
      char        *value         = malloc(value_size);
      ASSERT_NOT_NULL(value);
      pid_t child = fork();
      ASSERT_TRUE(child >= 0);
      if (child == 0) {
         cfg.io_flags = O_RDWR | O_CREAT | O_TRUNC;
         splinterdb_env env;
         init_env(&env, &env_cfg);
         splinterdb *db;
         int         rc = splinterdb_create(&env, &cfg, &db);
         platform_assert(rc == 0, "splinterdb_create() failed: rc=%d", rc);
         for (uint64 i = 0; i < count; i++) {
            memset(value, i + 1, value_size);
            rc = splinterdb_insert(db,
                                   slice_create(sizeof(i), &i),
                                   message_create(value_size, value),
                                   NULL);
            platform_assert(rc == 0, "Insert of key %lu failed: rc=%d", i, rc);
         }
         /* Wait only for already-enqueued work, without cutting a new group
          * or performing a checkpoint. An arbitrary crash before completion
          * is deliberately permitted to lose the queued suffix. */
         platform_status st = task_perform_until_quiescent(
            (task_system *)splinterdb_get_task_system_handle(db));
         platform_assert_status_ok(st);
         _exit(0);
      }
      int status;
      ASSERT_EQUAL(child, waitpid(child, &status, 0));
      ASSERT_TRUE(WIFEXITED(status));
      ASSERT_EQUAL(0, WEXITSTATUS(status));

      child = fork();
      ASSERT_TRUE(child >= 0);
      if (child == 0) {
         splinterdb_env env;
         init_env(&env, &env_cfg);
         splinterdb *db;
         int         rc = splinterdb_open(&env, &cfg, &db);
         platform_assert(rc == 0, "splinterdb_open() failed: rc=%d", rc);
         splinterdb_lookup_result result;
         splinterdb_lookup_result_init(db, &result);
         for (uint64 i = 0; i < count; i++) {
            rc = splinterdb_lookup(db, slice_create(sizeof(i), &i), &result);
            platform_assert(rc == 0, "Lookup of key %lu failed: rc=%d", i, rc);
            platform_assert(
               splinterdb_lookup_found(&result), "Key %lu not found", i);
            slice actual;
            rc = splinterdb_lookup_result_value(&result, &actual);
            platform_assert(rc == 0, "No value for key %lu: rc=%d", i, rc);
            platform_assert(slice_length(actual) == value_size,
                            "Value of key %lu has length %lu, expected %lu",
                            i,
                            slice_length(actual),
                            value_size);
            memset(value, i + 1, value_size);
            platform_assert(memcmp(value, slice_data(actual), value_size) == 0,
                            "Key %lu has a wrong value",
                            i);
         }
         splinterdb_lookup_result_deinit(&result);
         rc = splinterdb_close(&db, FALSE);
         platform_assert(rc == 0, "splinterdb_close() failed: rc=%d", rc);
         deinit_env(&env);
         _exit(0);
      }
      ASSERT_EQUAL(child, waitpid(child, &status, 0));
      ASSERT_TRUE(WIFEXITED(status));
      ASSERT_EQUAL(0, WEXITSTATUS(status));
      free(value);
   }
}

typedef struct test_database {
   splinterdb_env    env;
   data_config       data_cfg;
   splinterdb_config cfg;
   splinterdb       *kvs;
} test_database;

static void
create_database(test_database *db, const char *filename, bool32 use_shmem)
{
   const splinterdb_env_config env_cfg = {
      .cache_size = 64 * Mega,
      .use_shmem  = use_shmem,
   };
   init_env(&db->env, &env_cfg);
   default_data_config_init(&db->data_cfg);
   db->cfg = (splinterdb_config){
      .filename          = filename,
      .memtable_capacity = 8 * Mega,
      .disk_size         = 1 * Giga,
      .data_cfg          = &db->data_cfg,
   };
   int rc = splinterdb_create(&db->env, &db->cfg, &db->kvs);
   platform_assert(rc == 0, "splinterdb_create() failed: rc=%d", rc);

   // Make a checkpoint, for which this process sets up a context for I/O.
   slice name = slice_create(strlen(filename), filename);
   rc = splinterdb_insert(db->kvs, name, message_from_slice(name), NULL);
   platform_assert(rc == 0, "splinterdb_insert() failed: rc=%d", rc);
   rc = splinterdb_durable_barrier(db->kvs, SPLINTERDB_NOTIFICATION_BLOCKING);
   platform_assert(rc == 0, "splinterdb_durable_barrier() failed: rc=%d", rc);
   const laio_handle *io =
      (const laio_handle *)splinterdb_get_io_handle(db->kvs);
   platform_assert(io->ctx[platform_linux_get_pid()].state
                   == PROCESS_CONTEXT_STATE_INITIALIZED);
}

static void
close_database(test_database *db)
{
   int rc = splinterdb_close(&db->kvs, FALSE);
   platform_assert(rc == 0, "splinterdb_close() failed: rc=%d", rc);
   deinit_env(&db->env);
   platform_deregister_thread();
}

static void
wait_for_success(pid_t pid)
{
   int status;
   platform_assert(waitpid(pid, &status, 0) == pid);
   platform_assert(WIFEXITED(status) && WEXITSTATUS(status) == 0,
                   "child failed with status 0x%x",
                   status);
}

/*
 * A process uses its database and deregisters while another has one of its own,
 * which it opened after the fork.
 */
static void
use_database_next_to_another(bool32 use_shmem, bool32 other_process_dies)
{
   const char   *my_file    = TEST_CONFIG_DEFAULT_IO_FILENAME;
   const char   *other_file = TEST_CONFIG_DEFAULT_IO_FILENAME ".other";
   test_database db;
   int           is_open[2];
   int           may_close[2];
   char          c = 0;
   platform_assert(pipe(is_open) == 0 && pipe(may_close) == 0);

   // Create the table of thread IDs, so that both processes share it.
   create_database(&db, my_file, use_shmem);
   close_database(&db);

   pid_t pid = fork();
   platform_assert(pid >= 0);
   if (pid == 0) {
      alarm(60);
      create_database(&db, other_file, use_shmem);
      platform_assert(write(is_open[1], &c, 1) == 1);
      if (!other_process_dies) {
         platform_assert(read(may_close[0], &c, 1) == 1);
         close_database(&db);
      }
      _exit(0);
   }

   platform_assert(read(is_open[0], &c, 1) == 1);
   if (other_process_dies) {
      wait_for_success(pid);
   }
   for (uint64 i = 0; i < 2; i++) {
      create_database(&db, my_file, use_shmem);
      close_database(&db);
   }
   if (!other_process_dies) {
      platform_assert(write(may_close[1], &c, 1) == 1);
      wait_for_success(pid);
   }
   unlink(other_file);
}

static void
test_two_processes(bool32 other_process_dies)
{
   for (bool32 use_shmem = FALSE; use_shmem <= TRUE; use_shmem++) {
      pid_t pid = fork();
      ASSERT_TRUE(pid >= 0);
      if (pid == 0) {
         alarm(60);
         use_database_next_to_another(use_shmem, other_process_dies);
         _exit(0);
      }
      int status;
      ASSERT_EQUAL(pid, waitpid(pid, &status, 0));
      ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0,
                  "use_shmem=%d failed with status 0x%x",
                  use_shmem,
                  status);
   }
}

CTEST(splinterdb_process_exit, live_process_with_its_own_database)
{
   test_two_processes(FALSE);
}

CTEST(splinterdb_process_exit, dead_process_with_its_own_database)
{
   test_two_processes(TRUE);
}
