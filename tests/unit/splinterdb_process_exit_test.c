// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * splinterdb_process_exit_test.c --
 *
 * Test what survives when a process exits without closing SplinterDB.
 *
 * The table of thread IDs and process-exit callbacks is shared with all forked
 * children once a process has created it. A child that exits without closing
 * SplinterDB leaves its IDs allocated there, and a callback that points into
 * its own heap. After that, other processes that share the table can hang when
 * they deregister.
 *
 * So the parent must not use SplinterDB here: then each child creates a table
 * of its own. Test cases which do use it in the parent belong in another
 * program, as the compiler may reorder the cases in this one.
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
#include "splinterdb_tests_private.h"
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.

/* The first child never closes, checkpoints, or explicitly makes the log
 * durable. Only the configured automatic threshold can make these records
 * replayable. A second child replays and checks them. */
CTEST(splinterdb_process_exit, automatic_log_barriers_survive_process_exit)
{
   data_config dcfg;
   default_data_config_init(&dcfg);
   for (unsigned variant = 0; variant < 3; variant++) {
      splinterdb_config cfg = {
         .filename                   = TEST_CONFIG_DEFAULT_IO_FILENAME,
         .cache_size                 = 256 * Mega,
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
         splinterdb *db;
         int         rc = splinterdb_create(&cfg, &db);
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
         splinterdb *db;
         int         rc = splinterdb_open(&cfg, &db);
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
         _exit(0);
      }
      ASSERT_EQUAL(child, waitpid(child, &status, 0));
      ASSERT_TRUE(WIFEXITED(status));
      ASSERT_EQUAL(0, WEXITSTATUS(status));
      free(value);
   }
}
