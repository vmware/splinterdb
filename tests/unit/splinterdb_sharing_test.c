// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * splinterdb_sharing_test.c --
 *
 * Test databases which several processes share, and which they close in any
 * order. Some of the processes end without closing them.
 *
 * The test program itself does not use SplinterDB. Each test case runs in a
 * child, which creates a table of thread IDs of its own. So it does not matter
 * what an earlier test case has left in another one.
 *
 * Checks must use platform_assert(). A failed ASSERT_*() would jump into the
 * child's copy of the test loop, and go on with the next test case.
 *
 * A child that has used SplinterDB ends with exit(), because _exit() would not
 * give back its thread ID.
 * -----------------------------------------------------------------------------
 */
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/wait.h>

#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"
#include "config.h"
#include "laio.h"
#include "platform_io.h"
#include "platform_sharers.h"
#include "splinterdb_tests_private.h"
#include "superblock.h"
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.

/*
 * LeakSanitizer does not search shared memory for pointers. So it would report
 * private memory of a database when a process calls exit() without closing it.
 */
const char *
__lsan_default_options(void);

const char *
__lsan_default_options(void)
{
   return "detect_leaks=0";
}

/****************************************
 * Processes
 ****************************************/

/* Like fork(), but a child that waits forever fails. */
static pid_t
start_process(void)
{
   fflush(NULL);
   pid_t pid = fork();
   platform_assert(0 <= pid, "fork() failed: %s", strerror(errno));
   if (pid == 0) {
      alarm(100);
   }
   return pid;
}

static int
wait_for_end(pid_t pid)
{
   int   status;
   pid_t ended = waitpid(pid, &status, 0);
   platform_assert(0 < ended && (pid == -1 || ended == pid));
   return status;
}

static void
wait_for_success(pid_t pid)
{
   int status = wait_for_end(pid);
   platform_assert(WIFEXITED(status) && WEXITSTATUS(status) == 0,
                   "child failed with status 0x%x",
                   status);
}

static void
wait_for_kill(pid_t pid)
{
   int status = wait_for_end(pid);
   platform_assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL,
                   "child ended with status 0x%x",
                   status);
}

/* Runs a test case. */
static void
run_in_child(void (*body)(void))
{
   pid_t pid = start_process();
   if (pid == 0) {
      body();
      exit(0);
   }
   int status = wait_for_end(pid);
   ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0,
               "the test case failed with status 0x%x",
               status);
}

/* Something that one process waits for until another one has done it. */
typedef struct event {
   int fds[2];
} event;

static event
create_event(void)
{
   event e;
   int   rc = pipe(e.fds);
   platform_assert(rc == 0, "pipe() failed: %s", strerror(errno));
   return e;
}

static void
notify(event e)
{
   char c = 0;
   platform_assert(write(e.fds[1], &c, 1) == 1);
}

static void
wait_for_event(event e)
{
   char c;
   platform_assert(read(e.fds[0], &c, 1) == 1);
}

static void *
map_shared(size_t length)
{
   void *addr = mmap(
      NULL, length, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
   platform_assert(addr != MAP_FAILED, "mmap() failed: %s", strerror(errno));
   return addr;
}

/****************************************
 * Databases
 ****************************************/

typedef struct database {
   data_config       data_cfg;
   splinterdb_config cfg;
   splinterdb       *kvs;
   uint64            id; // part of all values
   // If this is NULL, the database gets an environment of its own while it is
   // open.
   splinterdb_env *shared_env;
   splinterdb_env  own_env;
   bool32          own_env_is_private;
} database;

static void
init_database(database *db, uint64 num_bg_threads)
{
   ZERO_CONTENTS(db);
   default_data_config_init(&db->data_cfg);
   db->cfg = (splinterdb_config){
      .filename                = TEST_CONFIG_DEFAULT_IO_FILENAME,
      .memtable_capacity       = 2 * Mega,
      .disk_size               = 1 * Giga,
      .use_log                 = TRUE,
      .num_memtable_bg_threads = num_bg_threads,
      .num_normal_bg_threads   = num_bg_threads,
      .data_cfg                = &db->data_cfg,
   };
}

/* Another one, which can be open at the same time */
static void
init_second_database(database *db, uint64 num_bg_threads)
{
   init_database(db, num_bg_threads);
   db->cfg.filename = TEST_CONFIG_DEFAULT_IO_FILENAME ".second";
   db->id           = 1;
}

static int
try_init_env(splinterdb_env *env, bool32 use_shmem)
{
   splinterdb_env_config cfg = {
      .cache_size = 64 * Mega,
      .use_shmem  = use_shmem,
   };
   return splinterdb_env_init(env, &cfg);
}

static void
init_env(splinterdb_env *env, bool32 use_shmem)
{
   int rc = try_init_env(env, use_shmem);
   platform_assert(rc == 0, "splinterdb_env_init() failed: rc=%d", rc);
}

static void
deinit_env(splinterdb_env *env)
{
   int rc = splinterdb_env_deinit(env);
   platform_assert(rc == 0, "splinterdb_env_deinit() failed: rc=%d", rc);
}

/* Returns the environment in which to open the database. */
static splinterdb_env *
get_env(database *db)
{
   if (db->shared_env != NULL) {
      return db->shared_env;
   }
   init_env(&db->own_env, !db->own_env_is_private);
   return &db->own_env;
}

static void
create_database(database *db)
{
   int rc = splinterdb_create(get_env(db), &db->cfg, &db->kvs);
   platform_assert(rc == 0, "splinterdb_create() failed: rc=%d", rc);
}

static void
open_database(database *db)
{
   int rc = splinterdb_open(get_env(db), &db->cfg, &db->kvs);
   platform_assert(rc == 0, "splinterdb_open() failed: rc=%d", rc);
}

/* This process has closed the database. */
static void
release_env(database *db)
{
   if (db->shared_env == NULL) {
      deinit_env(&db->own_env);
   }
}

static void
close_database(database *db)
{
   int rc = splinterdb_close(&db->kvs, FALSE);
   platform_assert(rc == 0, "splinterdb_close() failed: rc=%d", rc);
   platform_assert(db->kvs == NULL);
   release_env(db);
}

/* 2000 of these fill a memtable. */
typedef struct number_value {
   uint64 number[128];
} number_value;

static number_value
make_value(const database *db, uint64 number)
{
   number_value value;
   for (uint64 i = 0; i < ARRAY_SIZE(value.number); i++) {
      value.number[i] = number;
   }
   value.number[0] = db->id;
   return value;
}

/* Inserts the numbers from first up to but not including end. */
static void
insert_numbers(database *db, uint64 first, uint64 end)
{
   for (uint64 number = first; number < end; number++) {
      number_value value = make_value(db, number);
      int          rc    = splinterdb_insert(db->kvs,
                                 slice_create(sizeof(number), &number),
                                 message_create(sizeof(value), &value),
                                 NULL);
      platform_assert(rc == 0, "Insert of %lu failed: rc=%d", number, rc);
   }
}

static void
check_value(const database *db, uint64 number, slice actual)
{
   number_value expected = make_value(db, number);
   platform_assert(slice_length(actual) == sizeof(expected)
                      && memcmp(slice_data(actual), &expected, sizeof(expected))
                            == 0,
                   "%lu has a wrong value",
                   number);
}

static void
lookup_number(database *db, splinterdb_lookup_result *result, uint64 number)
{
   int rc =
      splinterdb_lookup(db->kvs, slice_create(sizeof(number), &number), result);
   platform_assert(rc == 0, "Lookup of %lu failed: rc=%d", number, rc);
   platform_assert(splinterdb_lookup_found(result), "%lu not found", number);
   slice value;
   rc = splinterdb_lookup_result_value(result, &value);
   platform_assert(rc == 0, "No value for %lu: rc=%d", number, rc);
   check_value(db, number, value);
}

/* Checks that exactly the numbers below end are in the database. */
static void
check_numbers(database *db, uint64 end)
{
   splinterdb_lookup_result result;
   splinterdb_lookup_result_init(db->kvs, &result);
   for (uint64 number = 0; number < end; number++) {
      lookup_number(db, &result, number);
   }
   splinterdb_lookup_result_deinit(&result);

   uint64               count = 0;
   splinterdb_iterator *it;
   int                  rc = splinterdb_iterator_init(db->kvs, &it);
   platform_assert(rc == 0, "splinterdb_iterator_init() failed: rc=%d", rc);
   while (splinterdb_iterator_valid(it)) {
      count++;
      splinterdb_iterator_next(it);
   }
   rc = splinterdb_iterator_status(it);
   platform_assert(rc == 0, "The scan failed: rc=%d", rc);
   platform_assert(count == end, "Found %lu, expected %lu", count, end);
   splinterdb_iterator_deinit(it);
}

/* Destroys the log, so that the next open cannot replay it. */
static void
destroy_log(const char *filename, const superblock_tree_record *rec)
{
   static const char zeros[IO_DEFAULT_EXTENT_SIZE];
   platform_assert(SUPERBLOCK_NO_LOG(rec->sealed_log));
   int fd = open(filename, O_WRONLY);
   platform_assert(0 <= fd, "open() failed: %s", strerror(errno));
   ssize_t written = pwrite(fd, zeros, sizeof(zeros), rec->live_log.head.addr);
   platform_assert(written == sizeof(zeros));
   close(fd);
}

/*
 * Checks a database which no process uses any more. If they have all closed it,
 * then the superblock names the map of the allocated space. Otherwise, the next
 * open must recover. But the last one that closed it has left a checkpoint, so
 * nothing is lost without the log.
 */
static void
check_closed_database(database *db, uint64 end, bool32 all_have_closed)
{
   superblock      image;
   platform_status status = superblock_read_bootstrap(db->cfg.filename, &image);
   platform_assert_status_ok(status);
   platform_assert((image.allocation_state_addr != 0) == all_have_closed,
                   "allocation_state_addr=%lu, all_have_closed=%d",
                   image.allocation_state_addr,
                   all_have_closed);
   if (db->cfg.use_log && !all_have_closed) {
      destroy_log(db->cfg.filename, &image.tree);
   }

   open_database(db);
   check_numbers(db, end);
   close_database(db);
}

/*
 * Finish all tasks and all I/O. After that, the process can end without holding
 * up the others, whether it closes the database or not.
 */
static void
become_idle(database *db)
{
   int rc =
      splinterdb_durable_barrier(db->kvs, SPLINTERDB_NOTIFICATION_BLOCKING);
   platform_assert(rc == 0, "splinterdb_durable_barrier() failed: rc=%d", rc);
   platform_status status = task_perform_until_quiescent(
      (task_system *)splinterdb_get_task_system_handle(db->kvs));
   platform_assert_status_ok(status);
   io_wait_all((io_handle *)splinterdb_get_io_handle(db->kvs));
}

/****************************************
 * Test cases
 ****************************************/

/* The process that opened the database also runs its background threads. */
static void
close_in_opener_first(uint64 num_bg_threads, bool32 use_log)
{
   database db;
   init_database(&db, num_bg_threads);
   db.cfg.use_log = use_log;
   create_database(&db);
   event closed = create_event();

   pid_t child = start_process();
   if (child == 0) {
      wait_for_event(closed);
      check_numbers(&db, 5000);
      insert_numbers(&db, 5000, 15000);
      check_numbers(&db, 15000);
      close_database(&db);
      exit(0);
   }
   insert_numbers(&db, 0, 5000);
   close_database(&db);
   notify(closed);
   wait_for_success(child);
   check_closed_database(&db, 15000, TRUE);
}

static void
close_in_opener_first_with_background_threads(void)
{
   close_in_opener_first(2, TRUE);
}

static void
close_in_opener_first_without_background_threads(void)
{
   close_in_opener_first(0, TRUE);
}

static void
close_in_opener_first_without_log(void)
{
   close_in_opener_first(1, FALSE);
}

CTEST(splinterdb_sharing, test_opener_closes_first)
{
   run_in_child(close_in_opener_first_with_background_threads);
   run_in_child(close_in_opener_first_without_background_threads);
   run_in_child(close_in_opener_first_without_log);
}

typedef struct detach_probe {
   cache_ops        ops;
   const cache_ops *original;
   splinterdb      *kvs;
   event            checkpoint;
   event            registered;
} detach_probe;

// The initial WAL barrier does not write back the cache. Intercept the first
// checkpoint writeback, when the opener has already decided to detach.
MIGHT_WAIT static platform_status
register_child_during_checkpoint(cache *cc)
{
   const detach_probe *probe = (const detach_probe *)cc->ops;
   cc->ops                   = probe->original;
   // No other user has registered yet. Check exclusion without relying on
   // the timing of the child's reset relative to the rest of the checkpoint.
   platform_assert(splinterdb_stats_have_readers(probe->kvs));
   notify(probe->checkpoint);
   wait_for_event(probe->registered);
   return cache_writeback_dirty(cc);
}

static void
reset_during_detach(void)
{
   database db;
   init_database(&db, 0);
   db.cfg.use_stats = TRUE;
   create_database(&db);
   insert_numbers(&db, 0, 100);
   cache       *cc     = (cache *)splinterdb_get_cache_handle(db.kvs);
   detach_probe probe  = {.ops        = *cc->ops,
                          .original   = cc->ops,
                          .kvs        = db.kvs,
                          .checkpoint = create_event(),
                          .registered = create_event()};
   event        closed = create_event();
   pid_t        child  = start_process();
   if (child == 0) {
      wait_for_event(probe.checkpoint);
      platform_assert(platform_register_thread() == 0);
      notify(probe.registered);
      splinterdb_stats_reset(db.kvs);
      wait_for_event(closed);
      const core_handle *core = splinterdb_get_trunk_handle(db.kvs);
      for (uint64 i = 0; i < STATS_STRIPES; i++) {
         const core_stats *stats = &core->stats[i];
         platform_assert(stats->checkpoints_completed == 0);
         platform_assert(stats->insertions == 0);
         platform_assert(histogram_count(stats->insert_latency_histo) == 0);
      }
      check_numbers(&db, 100);
      close_database(&db);
      exit(0);
   }
   probe.ops.writeback_dirty = register_child_during_checkpoint;
   cc->ops                   = &probe.ops;
   close_database(&db);
   notify(closed);
   wait_for_success(child);
   check_closed_database(&db, 100, TRUE);
}

CTEST(splinterdb_sharing, test_reset_during_detach)
{
   run_in_child(reset_during_detach);
}

/* Exactly one process must find that it is the last. */
static void
close_in_all_at_once(void)
{
   enum { NUM_CHILDREN = 7, NUM_NUMBERS = 1000 };

   pthread_barrier_t    *barrier = map_shared(sizeof(*barrier));
   pthread_barrierattr_t attr;
   int                   rc = pthread_barrierattr_init(&attr);
   platform_assert(rc == 0);
   rc = pthread_barrierattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
   platform_assert(rc == 0);
   rc = pthread_barrier_init(barrier, &attr, NUM_CHILDREN + 1);
   platform_assert(rc == 0);

   for (uint64 round = 0; round < 10; round++) {
      database db;
      init_database(&db, round % 2);
      create_database(&db);
      for (uint64 i = 0; i < NUM_CHILDREN; i++) {
         if (start_process() == 0) {
            insert_numbers(&db, i * NUM_NUMBERS, (i + 1) * NUM_NUMBERS);
            pthread_barrier_wait(barrier);
            close_database(&db);
            exit(0);
         }
      }
      pthread_barrier_wait(barrier);
      close_database(&db);
      for (uint64 i = 0; i < NUM_CHILDREN; i++) {
         wait_for_success(-1);
      }
      check_closed_database(&db, NUM_CHILDREN * NUM_NUMBERS, TRUE);
   }
}

CTEST(splinterdb_sharing, test_all_close_at_once)
{
   run_in_child(close_in_all_at_once);
}

static platform_status
fail_durable_barrier(io_handle *UNUSED_PARAM(io))
{
   return STATUS_IO_ERROR;
}

/* An error leaves the database open, and it does not hold up anybody. */
static void
close_without_durability(void)
{
   database db;
   init_database(&db, 0);
   create_database(&db);
   // This is in shared memory, but what it points to is not.
   io_handle    *io          = (io_handle *)splinterdb_get_io_handle(db.kvs);
   const io_ops *ops         = io->ops;
   io_ops        failing_ops = *ops;

   failing_ops.durable_barrier = fail_durable_barrier;

   pid_t child = start_process();
   if (child == 0) {
      insert_numbers(&db, 0, 1000);
      io->ops = &failing_ops;
      int rc  = splinterdb_close(&db.kvs, FALSE);
      platform_assert(rc == EIO && db.kvs != NULL, "rc=%d", rc);
      io->ops = ops;
      insert_numbers(&db, 1000, 2000);
      close_database(&db);
      exit(0);
   }
   wait_for_success(child);
   insert_numbers(&db, 2000, 3000);
   io->ops = &failing_ops;
   int rc  = splinterdb_close(&db.kvs, FALSE);
   platform_assert(rc == EIO && db.kvs != NULL, "rc=%d", rc);
   io->ops = ops;
   insert_numbers(&db, 3000, 4000);
   close_database(&db);
   check_closed_database(&db, 4000, TRUE);

   // With force, it is closed all the same.
   create_database(&db);
   io    = (io_handle *)splinterdb_get_io_handle(db.kvs);
   child = start_process();
   if (child == 0) {
      insert_numbers(&db, 0, 1000);
      io->ops = &failing_ops;
      rc      = splinterdb_close(&db.kvs, TRUE);
      platform_assert(rc == EIO && db.kvs == NULL, "rc=%d", rc);
      release_env(&db);
      exit(0);
   }
   wait_for_success(child);
   io->ops = ops;
   check_numbers(&db, 1000);
   close_database(&db);
   check_closed_database(&db, 1000, TRUE);
}

CTEST(splinterdb_sharing, test_close_fails_without_durability)
{
   run_in_child(close_without_durability);
}

static void
close_one_of_two_databases(void)
{
   database first, second;
   init_database(&first, 1);
   init_second_database(&second, 1);
   create_database(&first);
   create_database(&second);
   event closed_first = create_event(), closed_second = create_event();

   pid_t child = start_process();
   if (child == 0) {
      insert_numbers(&first, 0, 3000);
      close_database(&first);
      notify(closed_first);
      wait_for_event(closed_second);
      check_numbers(&second, 3000);
      insert_numbers(&second, 3000, 6000);
      close_database(&second);
      exit(0);
   }
   insert_numbers(&second, 0, 3000);
   close_database(&second);
   notify(closed_second);
   wait_for_event(closed_first);
   check_numbers(&first, 3000);
   insert_numbers(&first, 3000, 6000);
   close_database(&first);
   wait_for_success(child);
   check_closed_database(&first, 6000, TRUE);
   check_closed_database(&second, 6000, TRUE);
   unlink(second.cfg.filename);
}

CTEST(splinterdb_sharing, test_close_one_of_two_databases)
{
   run_in_child(close_one_of_two_databases);
}

/* A process shares with its children what it has opened and what it has
 * inherited, but nothing that is in private memory. */
static void
close_in_grandchild_last(void)
{
   database first, second;
   init_database(&first, 1);
   init_second_database(&second, 1);
   create_database(&first);
   event closed = create_event();

   pid_t child = start_process();
   if (child == 0) {
      database own;
      init_database(&own, 1);
      own.cfg.filename       = TEST_CONFIG_DEFAULT_IO_FILENAME ".own";
      own.own_env_is_private = TRUE;
      create_database(&own);
      create_database(&second);
      insert_numbers(&own, 0, 1000);
      insert_numbers(&second, 0, 1000);
      check_numbers(&own, 1000);
      close_database(&own);
      unlink(own.cfg.filename);

      pid_t grandchild = start_process();
      if (grandchild == 0) {
         wait_for_event(closed);
         wait_for_event(closed);
         check_numbers(&first, 2000);
         check_numbers(&second, 2000);
         insert_numbers(&first, 2000, 8000);
         insert_numbers(&second, 2000, 8000);
         close_database(&second);
         close_database(&first);
         exit(0);
      }
      insert_numbers(&first, 1000, 2000);
      insert_numbers(&second, 1000, 2000);
      close_database(&first);
      close_database(&second);
      notify(closed);
      wait_for_success(grandchild);
      exit(0);
   }
   insert_numbers(&first, 0, 1000);
   close_database(&first);
   notify(closed);
   wait_for_success(child);
   check_closed_database(&first, 8000, TRUE);
   check_closed_database(&second, 8000, TRUE);
   unlink(second.cfg.filename);
}

CTEST(splinterdb_sharing, test_grandchild_closes_last)
{
   run_in_child(close_in_grandchild_last);
}

static void
exit_in_many_children(void)
{
   // If they kept their thread IDs, there would not be enough. Each fills a
   // page of the log, so that it exits while it still writes that.
   enum { NUM_CHILDREN = 2 * MAX_THREADS, NUM_NUMBERS = 4 };

   database db;
   init_database(&db, 1);
   create_database(&db);
   for (uint64 i = 0; i < NUM_CHILDREN; i++) {
      pid_t child = start_process();
      if (child == 0) {
         insert_numbers(&db, i * NUM_NUMBERS, (i + 1) * NUM_NUMBERS);
         exit(0);
      }
      wait_for_success(child);
   }
   // They have not left any I/O which this would wait for.
   become_idle(&db);
   check_numbers(&db, NUM_CHILDREN * NUM_NUMBERS);
   close_database(&db);
   check_closed_database(&db, NUM_CHILDREN * NUM_NUMBERS, FALSE);
}

CTEST(splinterdb_sharing, test_children_exit_without_closing)
{
   run_in_child(exit_in_many_children);
}

/* The process that opened the database ends, and takes the background threads
 * with it. */
static void
end_opener_first(bool32 is_killed)
{
   // When a process ends, its children become ours.
   int rc = prctl(PR_SET_CHILD_SUBREAPER, 1);
   platform_assert(rc == 0, "prctl() failed: %s", strerror(errno));
   event opener_ended = create_event();

   database db;
   init_database(&db, 2);
   pid_t opener = start_process();
   if (opener == 0) {
      create_database(&db);
      insert_numbers(&db, 0, 1000);
      if (start_process() == 0) {
         // The end of the opener closes the last other copy of this.
         close(opener_ended.fds[1]);
         char c;
         platform_assert(read(opener_ended.fds[0], &c, 1) == 0);
         check_numbers(&db, 5000);
         insert_numbers(&db, 5000, 15000);
         check_numbers(&db, 15000);
         close_database(&db);
         exit(0);
      }
      insert_numbers(&db, 1000, 5000);
      if (is_killed) {
         become_idle(&db);
         raise(SIGKILL);
      }
      // The background threads may be in the middle of something.
      exit(0);
   }
   close(opener_ended.fds[1]);
   if (is_killed) {
      wait_for_kill(opener);
   } else {
      wait_for_success(opener);
   }
   wait_for_success(-1);
   check_closed_database(&db, 15000, FALSE);
}

static void
exit_in_opener_first(void)
{
   end_opener_first(FALSE);
}

static void
kill_opener_first(void)
{
   end_opener_first(TRUE);
}

CTEST(splinterdb_sharing, test_opener_exits_first)
{
   run_in_child(exit_in_opener_first);
}

CTEST(splinterdb_sharing, test_idle_opener_is_killed)
{
   run_in_child(kill_opener_first);
}

static void
kill_idle_child(void)
{
   database db;
   init_database(&db, 1);
   create_database(&db);
   insert_numbers(&db, 0, 3000);
   event is_idle = create_event();

   pid_t child = start_process();
   if (child == 0) {
      insert_numbers(&db, 3000, 6000);
      // Nobody will ever release what these hold.
      splinterdb_iterator *it;
      int                  rc = splinterdb_iterator_init(db.kvs, &it);
      platform_assert(rc == 0, "splinterdb_iterator_init() failed: rc=%d", rc);
      message blob;
      rc = splinterdb_blob_create(db.kvs, slice_create(sizeof(db), &db), &blob);
      platform_assert(rc == 0, "splinterdb_blob_create() failed: rc=%d", rc);
      become_idle(&db);
      // Pretend that it was still reading ahead. Nobody else needs that.
      laio_handle *io = (laio_handle *)splinterdb_get_io_handle(db.kvs);
      io->ctx[platform_linux_get_pid()].io_count++;
      notify(is_idle);
      pause();
      _exit(1);
   }
   wait_for_event(is_idle);
   kill(child, SIGKILL);
   wait_for_kill(child);
   check_numbers(&db, 6000);
   insert_numbers(&db, 6000, 15000);
   check_numbers(&db, 15000);
   close_database(&db);
   check_closed_database(&db, 15000, FALSE);
}

CTEST(splinterdb_sharing, test_idle_child_is_killed)
{
   run_in_child(kill_idle_child);
}

static key_compare_fn default_compare;
static bool32         stop_in_compare = FALSE;
static event          stopped;

static int
compare_or_stop(const data_config *cfg, user_key key1, user_key key2)
{
   if (stop_in_compare) {
      notify(stopped);
      while (TRUE) {
         pause();
      }
   }
   return default_compare(cfg, key1, key2);
}

static void
kill_child_during_lookup(void)
{
   database db;
   init_database(&db, 1);
   default_compare         = db.data_cfg.key_compare;
   db.data_cfg.key_compare = compare_or_stop;
   // Otherwise, SplinterDB would not call it.
   db.data_cfg.key_compare_is_lexical = FALSE;
   // Then a durable barrier leaves the memtable empty. So the lookup does not
   // stop there, where it holds a lock.
   db.cfg.use_log = FALSE;
   create_database(&db);
   insert_numbers(&db, 0, 3000);
   become_idle(&db);
   stopped = create_event();

   pid_t child = start_process();
   if (child == 0) {
      stop_in_compare                 = TRUE;
      uint64                   number = 0;
      splinterdb_lookup_result result;
      splinterdb_lookup_result_init(db.kvs, &result);
      int rc = splinterdb_lookup(
         db.kvs, slice_create(sizeof(number), &number), &result);
      platform_assert(FALSE, "splinterdb_lookup() returned %d", rc);
   }
   wait_for_event(stopped);
   // Meanwhile, replace the root of the tree which the child is reading.
   insert_numbers(&db, 3000, 9000);
   kill(child, SIGKILL);
   wait_for_kill(child);
   insert_numbers(&db, 9000, 15000);
   check_numbers(&db, 15000);
   close_database(&db);
   check_closed_database(&db, 15000, FALSE);
}

CTEST(splinterdb_sharing, test_child_is_killed_during_lookup)
{
   run_in_child(kill_child_during_lookup);
}

enum { NUM_WORKERS = 4 };

/* This is in shared memory. */
typedef struct worker {
   pid_t  pid;
   uint64 num_started;  // How many inserts it has started,
   uint64 num_inserted; // how many of them have returned,
   uint64 num_durable;  // and how many must not get lost.
   bool32 is_closing;
} worker;

/* The i-th number that a worker inserts. */
static uint64
worker_number(uint64 worker_no, uint64 i)
{
   return worker_no << 32 | i;
}

/* A scan must find the first at_least[i] numbers of each worker i. */
static void
scan_numbers_of_workers(database     *db,
                        const worker *workers,
                        const uint64  at_least[NUM_WORKERS])
{
   uint64               count[NUM_WORKERS] = {0};
   splinterdb_iterator *it;
   int                  rc = splinterdb_iterator_init(db->kvs, &it);
   platform_assert(rc == 0, "splinterdb_iterator_init() failed: rc=%d", rc);
   for (; splinterdb_iterator_valid(it); splinterdb_iterator_next(it)) {
      slice  key, value;
      uint64 number;
      splinterdb_iterator_get_current(it, &key, &value);
      platform_assert(slice_length(key) == sizeof(number));
      memcpy(&number, slice_data(key), sizeof(number));
      check_value(db, number, value);
      uint64 worker_no = number >> 32;
      uint64 i         = number & UINT32_MAX;
      platform_assert(worker_no < NUM_WORKERS
                         && i < workers[worker_no].num_started,
                      "%lx was not inserted",
                      number);
      if (i < at_least[worker_no]) {
         count[worker_no]++;
      }
   }
   rc = splinterdb_iterator_status(it);
   platform_assert(rc == 0, "The scan failed: rc=%d", rc);
   for (uint64 i = 0; i < NUM_WORKERS; i++) {
      platform_assert(count[i] == at_least[i],
                      "Found %lu of worker %lu, expected %lu",
                      count[i],
                      i,
                      at_least[i]);
   }
   splinterdb_iterator_deinit(it);
}

/* Uses the database in all ways for a while, and closes it. */
static void
work(database *db, worker *workers, uint64 my_no, unsigned int seed)
{
   worker                  *me    = &workers[my_no];
   timestamp                start = platform_get_timestamp();
   splinterdb_lookup_result result;
   splinterdb_lookup_result_init(db->kvs, &result);
   while (platform_timestamp_elapsed(start) < USEC_TO_NSEC(300 * 1000)) {
      for (int n = rand_r(&seed) % 300; 0 < n; n--) {
         uint64 number = worker_number(my_no, me->num_started);
         me->num_started++;
         insert_numbers(db, number, number + 1);
         __atomic_store_n(
            &me->num_inserted, me->num_inserted + 1, __ATOMIC_RELEASE);
      }

      if (rand_r(&seed) % 3 == 0) {
         int rc = splinterdb_durable_barrier(db->kvs,
                                             SPLINTERDB_NOTIFICATION_BLOCKING);
         platform_assert(
            rc == 0, "splinterdb_durable_barrier() failed: rc=%d", rc);
         me->num_durable = me->num_inserted;
      }

      for (int n = rand_r(&seed) % 200; 0 < n; n--) {
         uint64 worker_no = rand_r(&seed) % NUM_WORKERS;
         uint64 num_inserted =
            __atomic_load_n(&workers[worker_no].num_inserted, __ATOMIC_ACQUIRE);
         if (num_inserted != 0) {
            lookup_number(
               db,
               &result,
               worker_number(worker_no, rand_r(&seed) % num_inserted));
         }
      }

      if (rand_r(&seed) % 5 == 0) {
         uint64 at_least[NUM_WORKERS];
         for (uint64 i = 0; i < NUM_WORKERS; i++) {
            at_least[i] =
               __atomic_load_n(&workers[i].num_inserted, __ATOMIC_ACQUIRE);
         }
         scan_numbers_of_workers(db, workers, at_least);
      }
   }
   splinterdb_lookup_result_deinit(&result);
   __atomic_store_n(&me->is_closing, TRUE, __ATOMIC_RELEASE);
   close_database(db);
   me->num_durable = me->num_inserted;
}

static unsigned int kill_seed;

/* The others may have to wait forever, but nobody ever sees wrong data. */
static void
kill_worker_at_any_moment(void)
{
   // When a process ends, its children become ours.
   int rc = prctl(PR_SET_CHILD_SUBREAPER, 1);
   platform_assert(rc == 0, "prctl() failed: %s", strerror(errno));
   unsigned int seed    = kill_seed;
   worker      *workers = map_shared(NUM_WORKERS * sizeof(*workers));
   event        started = create_event();

   database db;
   init_database(&db, rand_r(&seed) % 3);
   pid_t opener = start_process();
   if (opener == 0) {
      create_database(&db);
      for (uint64 i = 1; i < NUM_WORKERS; i++) {
         pid_t pid = start_process();
         if (pid == 0) {
            work(&db, workers, i, seed + i);
            exit(0);
         }
         workers[i].pid = pid;
      }
      notify(started);
      work(&db, workers, 0, seed);
      exit(0);
   }
   workers[0].pid = opener;
   wait_for_event(started);
   worker *victim = &workers[rand_r(&seed) % NUM_WORKERS];
   usleep(rand_r(&seed) % (300 * 1000));
   kill(victim->pid, SIGKILL);

   // Whoever closes the database from now on makes these durable, too.
   uint64 num_inserted =
      __atomic_load_n(&victim->num_inserted, __ATOMIC_ACQUIRE);
   bool32 gets_closed = FALSE;
   for (uint64 i = 0; i < NUM_WORKERS; i++) {
      if (&workers[i] != victim
          && !__atomic_load_n(&workers[i].is_closing, __ATOMIC_ACQUIRE))
      {
         gets_closed = TRUE;
      }
   }

   timestamp killed      = platform_get_timestamp();
   uint64    num_running = NUM_WORKERS;
   bool32    has_failed  = FALSE;
   while (0 < num_running
          && platform_timestamp_elapsed(killed) < SEC_TO_NSEC(1))
   {
      int   status;
      pid_t pid = waitpid(-1, &status, WNOHANG);
      if (pid == 0) {
         usleep(1000);
         continue;
      }
      platform_assert(0 < pid, "waitpid() failed: %s", strerror(errno));
      num_running--;
      bool32 was_killed = WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
      if (status != 0 && !(pid == victim->pid && was_killed)) {
         has_failed = TRUE;
      }
      for (uint64 i = 0; i < NUM_WORKERS; i++) {
         if (workers[i].pid == pid) {
            workers[i].pid = 0;
         }
      }
   }
   bool32 all_have_ended = num_running == 0;
   for (uint64 i = 0; i < NUM_WORKERS; i++) {
      if (workers[i].pid != 0) {
         kill(workers[i].pid, SIGKILL);
      }
   }
   for (; 0 < num_running; num_running--) {
      wait_for_end(-1);
   }
   platform_assert(!has_failed);

   uint64 at_least[NUM_WORKERS];
   for (uint64 i = 0; i < NUM_WORKERS; i++) {
      at_least[i] = workers[i].num_durable;
   }
   if (all_have_ended && gets_closed && victim->num_durable < num_inserted) {
      at_least[victim - workers] = num_inserted;
   }
   for (uint64 i = 0; i < 2; i++) {
      open_database(&db);
      scan_numbers_of_workers(&db, workers, at_least);
      close_database(&db);
   }
}

CTEST(splinterdb_sharing, test_worker_is_killed_at_any_moment)
{
   for (kill_seed = 0; kill_seed < 12; kill_seed++) {
      run_in_child(kill_worker_at_any_moment);
   }
}

/* A child that has the database open keeps it open, but only if it has used it
 * does it have to close it. */
static void
fork_child_that_does_not_use_database(void)
{
   database db;
   init_database(&db, 1);
   create_database(&db);
   insert_numbers(&db, 0, 1000);
   pid_t child = start_process();
   if (child == 0) {
      _exit(0);
   }
   wait_for_success(child);
   close_database(&db);
   check_closed_database(&db, 1000, TRUE);

   create_database(&db);
   insert_numbers(&db, 0, 1000);
   child = start_process();
   if (child == 0) {
      pause();
      _exit(1);
   }
   // This leaves the rest to the child, which does not do it.
   close_database(&db);
   kill(child, SIGKILL);
   wait_for_kill(child);
   check_closed_database(&db, 1000, FALSE);
}

CTEST(splinterdb_sharing, test_child_does_not_use_database)
{
   run_in_child(fork_child_that_does_not_use_database);
}

static void
keep_blob_in_child(bool32 force)
{
   database db;
   init_database(&db, 1);
   create_database(&db);
   event created = create_event(), closed = create_event();

   pid_t child = start_process();
   if (child == 0) {
      uint64       number = 0;
      number_value value  = make_value(&db, number);
      message      blob;
      int          rc = splinterdb_blob_create(
         db.kvs, slice_create(sizeof(value), &value), &blob);
      platform_assert(rc == 0, "splinterdb_blob_create() failed: rc=%d", rc);
      notify(created);
      wait_for_event(closed);
      rc = splinterdb_close(&db.kvs, FALSE);
      platform_assert(rc == EBUSY, "splinterdb_close() returned %d", rc);
      rc = splinterdb_insert(
         db.kvs, slice_create(sizeof(number), &number), blob, NULL);
      platform_assert(rc == 0, "splinterdb_insert() failed: rc=%d", rc);
      if (force) {
         rc = splinterdb_close(&db.kvs, TRUE);
         platform_assert(rc == 0 && db.kvs == NULL);
         release_env(&db);
      } else {
         splinterdb_blob_release(&blob);
         close_database(&db);
      }
      exit(0);
   }
   wait_for_event(created);
   // The blob does not keep this process from closing the database.
   close_database(&db);
   notify(closed);
   wait_for_success(child);
   check_closed_database(&db, 1, TRUE);
}

static void
release_blob_in_child(void)
{
   keep_blob_in_child(FALSE);
}

static void
force_close_with_blob_in_child(void)
{
   keep_blob_in_child(TRUE);
}

CTEST(splinterdb_sharing, test_blob_belongs_to_its_process)
{
   run_in_child(release_blob_in_child);
   run_in_child(force_close_with_blob_in_child);
}

/* Checks that this process cannot use SplinterDB. */
static void
check_not_supported(database *db)
{
   platform_assert(platform_register_thread() == -1);

   uint64       number = 0;
   number_value value  = make_value(db, number);
   int          rc     = splinterdb_insert(db->kvs,
                              slice_create(sizeof(number), &number),
                              message_create(sizeof(value), &value),
                              NULL);
   platform_assert(rc == ENOTSUP, "splinterdb_insert() returned %d", rc);

   splinterdb *kvs = db->kvs;
   for (bool32 force = FALSE; force <= TRUE; force++) {
      rc = splinterdb_close(&db->kvs, force);
      platform_assert(rc == ENOTSUP, "splinterdb_close() returned %d", rc);
      platform_assert(db->kvs == kvs);
   }

   database other;
   init_database(&other, 0);
   other.cfg.filename = TEST_CONFIG_DEFAULT_IO_FILENAME ".other";
   rc = splinterdb_create(db->shared_env, &other.cfg, &other.kvs);
   platform_assert(rc == ENOTSUP, "splinterdb_create() returned %d", rc);
}

/* A child cannot use an environment in private memory, nor have another one. */
static void
check_env_not_supported(splinterdb_env *env)
{
   int rc = splinterdb_env_deinit(env);
   platform_assert(rc == ENOTSUP, "splinterdb_env_deinit() returned %d", rc);
   for (bool32 use_shmem = FALSE; use_shmem <= TRUE; use_shmem++) {
      splinterdb_env other;
      rc = try_init_env(&other, use_shmem);
      platform_assert(rc == ENOTSUP, "splinterdb_env_init() returned %d", rc);
   }
}

static void
fork_with_private_env(void)
{
   splinterdb_env env;
   database       db;
   init_env(&env, FALSE);
   init_database(&db, 1);
   db.shared_env = &env;
   create_database(&db);
   insert_numbers(&db, 0, 1000);

   pid_t child = start_process();
   if (child == 0) {
      check_not_supported(&db);
      check_env_not_supported(&env);
      pid_t grandchild = start_process();
      if (grandchild == 0) {
         check_not_supported(&db);
         check_env_not_supported(&env);
         exit(0);
      }
      wait_for_success(grandchild);
      execl("/bin/true", "true", NULL);
      platform_assert(FALSE, "execl() failed: %s", strerror(errno));
   }
   wait_for_success(child);
   insert_numbers(&db, 1000, 2000);
   check_numbers(&db, 2000);
   close_database(&db);

   // It does not matter that no database is open now.
   child = start_process();
   if (child == 0) {
      check_env_not_supported(&env);
      exit(0);
   }
   wait_for_success(child);
   open_database(&db);
   check_numbers(&db, 2000);
   close_database(&db);
   deinit_env(&env);

   // Now there is nothing that a child could not use.
   child = start_process();
   if (child == 0) {
      init_env(&env, FALSE);
      check_closed_database(&db, 2000, TRUE);
      deinit_env(&env);
      exit(0);
   }
   wait_for_success(child);
}

CTEST(splinterdb_sharing, test_fork_with_private_env)
{
   run_in_child(fork_with_private_env);
}

static void
count_sharers(void)
{
   platform_sharers *sharers = map_shared(sizeof(*sharers));
   int               rc      = platform_register_thread();
   platform_assert(rc == 0);
   platform_status status = platform_sharers_init(sharers);
   platform_assert_status_ok(status);
   platform_assert(!platform_sharers_have_others(sharers));

   // A child is a sharer from the start.
   pid_t child = start_process();
   if (child == 0) {
      pause();
      _exit(1);
   }
   platform_assert(platform_sharers_have_others(sharers));
   kill(child, SIGKILL);
   wait_for_kill(child);
   platform_assert(!platform_sharers_have_others(sharers));

   // It stops being one when it calls exec(), which closes the pipe.
   int fds[2];
   rc = pipe2(fds, O_CLOEXEC);
   platform_assert(rc == 0, "pipe2() failed: %s", strerror(errno));
   child = start_process();
   if (child == 0) {
      execl("/bin/sleep", "sleep", "100", NULL);
      platform_assert(FALSE, "execl() failed: %s", strerror(errno));
   }
   close(fds[1]);
   char c;
   platform_assert(read(fds[0], &c, 1) == 0);
   platform_assert(!platform_sharers_have_others(sharers));
   kill(child, SIGKILL);
   wait_for_kill(child);

   // The others can go on when one ends while it holds the lock.
   child = start_process();
   if (child == 0) {
      platform_sharers_lock(sharers);
      _exit(0);
   }
   wait_for_success(child);
   for (uint64 i = 0; i < 2; i++) {
      platform_sharers_lock(sharers);
      platform_assert(!platform_sharers_have_others(sharers));
      platform_sharers_unlock(sharers);
   }

   // None of these has registered a thread, so they have not done any harm.
   platform_assert(!platform_sharers_have_other_users(sharers));

   event left = create_event();
   child      = start_process();
   if (child == 0) {
      platform_assert(platform_register_thread() == 0);
      platform_sharers_lock(sharers);
      platform_assert(platform_sharers_have_others(sharers));
      platform_sharers_leave(sharers);
      notify(left);
      pause();
      _exit(1);
   }
   wait_for_event(left);
   platform_sharers_lock(sharers);
   platform_assert(!platform_sharers_have_others(sharers));
   platform_sharers_unlock(sharers);
   platform_assert(!platform_sharers_have_other_users(sharers));
   kill(child, SIGKILL);
   wait_for_kill(child);

   child = start_process();
   if (child == 0) {
      platform_assert(platform_register_thread() == 0);
      platform_deregister_thread();
      _exit(0);
   }
   wait_for_success(child);
   platform_assert(!platform_sharers_have_others(sharers));
   platform_assert(platform_sharers_have_other_users(sharers));

   platform_sharers_deinit(sharers);
   platform_deregister_thread();
}

CTEST(splinterdb_sharing, test_platform_sharers)
{
   run_in_child(count_sharers);
}

/****************************************
 * Databases in one environment
 ****************************************/

/* Tries to open the database in env, or in an environment of its own. */
static void
check_cannot_open(database *db, splinterdb_env *env, int expected)
{
   database other   = *db;
   other.shared_env = env;
   splinterdb *kvs  = NULL;
   int         rc   = splinterdb_open(get_env(&other), &db->cfg, &kvs);
   platform_assert(rc == expected && kvs == NULL, "rc=%d", rc);
   release_env(&other);
   rc = splinterdb_create(get_env(&other), &db->cfg, &kvs);
   platform_assert(rc == expected && kvs == NULL, "rc=%d", rc);
   release_env(&other);
}

/* Like check_closed_database(), but it does not see what is in the cache. */
static void
check_database_on_disk(database *db, uint64 end, bool32 all_have_closed)
{
   db->shared_env = NULL;
   check_closed_database(db, end, all_have_closed);
}

/*
 * The databases are larger than the cache. So while a process works with one of
 * them, it has to write back pages of the other one, even if it has already
 * closed that.
 */
static void
close_databases_in_env(void)
{
   splinterdb_env env;
   database       first, second;
   init_env(&env, TRUE);
   init_database(&first, 1);
   init_second_database(&second, 0);
   first.shared_env  = &env;
   second.shared_env = &env;
   create_database(&first);
   create_database(&second);
   insert_numbers(&first, 0, 1000);
   insert_numbers(&second, 0, 1000);
   event closed_first = create_event(), closed_second = create_event();

   pid_t child = start_process();
   if (child == 0) {
      insert_numbers(&first, 1000, 2000);
      close_database(&first);
      notify(closed_first);
      wait_for_event(closed_second);
      insert_numbers(&second, 2000, 40000);
      check_numbers(&second, 40000);
      // Each process counts only the databases which it has open itself.
      int rc = splinterdb_env_deinit(&env);
      platform_assert(rc == EBUSY, "rc=%d", rc);
      close_database(&second);
      deinit_env(&env);
      exit(0);
   }
   insert_numbers(&second, 1000, 2000);
   close_database(&second);
   notify(closed_second);
   wait_for_event(closed_first);
   insert_numbers(&first, 2000, 40000);
   check_numbers(&first, 40000);
   int rc = splinterdb_env_deinit(&env);
   platform_assert(rc == EBUSY, "rc=%d", rc);
   close_database(&first);
   deinit_env(&env);
   wait_for_success(child);
   check_database_on_disk(&first, 40000, TRUE);
   check_database_on_disk(&second, 40000, TRUE);
   unlink(second.cfg.filename);
}

CTEST(splinterdb_sharing, test_close_databases_in_env)
{
   run_in_child(close_databases_in_env);
}

/* No process can add a database to an environment after a fork. */
static void
open_database_after_fork(void)
{
   splinterdb_env env;
   database       first, second;
   init_env(&env, TRUE);
   init_database(&first, 1);
   init_second_database(&second, 1);
   first.shared_env  = &env;
   second.shared_env = &env;
   create_database(&second);
   insert_numbers(&second, 0, 1000);
   close_database(&second);
   create_database(&first);
   event checked = create_event();

   pid_t child = start_process();
   if (child == 0) {
      wait_for_event(checked);
      check_cannot_open(&second, &env, ENOTSUP);
      insert_numbers(&first, 0, 1000);
      close_database(&first);
      deinit_env(&env);
      // The child can have a new one, too, even at the same address.
      init_env(&env, TRUE);
      open_database(&second);
      insert_numbers(&second, 1000, 2000);
      close_database(&second);
      deinit_env(&env);
      exit(0);
   }
   check_cannot_open(&second, &env, ENOTSUP);
   notify(checked); // Now the child can open it.
   wait_for_success(child);
   check_cannot_open(&second, &env, ENOTSUP);
   insert_numbers(&first, 1000, 2000);
   check_numbers(&first, 2000);
   close_database(&first);
   check_cannot_open(&first, &env, ENOTSUP);
   deinit_env(&env);

   init_env(&env, TRUE);
   open_database(&first);
   open_database(&second);
   check_numbers(&first, 2000);
   check_numbers(&second, 2000);
   close_database(&first);
   close_database(&second);
   deinit_env(&env);
   unlink(second.cfg.filename);
}

CTEST(splinterdb_sharing, test_open_database_after_fork)
{
   run_in_child(open_database_after_fork);
}

/*
 * When a process ends without closing a database, its pages stay in the cache,
 * and others write them back at some time. So nobody can open the database
 * before they have deinitialized the environment.
 */
static void
kill_child_with_env(void)
{
   splinterdb_env env;
   database       first, second;
   init_env(&env, TRUE);
   init_database(&first, 1);
   init_second_database(&second, 1);
   first.shared_env  = &env;
   second.shared_env = &env;
   create_database(&first);
   create_database(&second);
   event is_idle = create_event();

   pid_t child = start_process();
   if (child == 0) {
      insert_numbers(&first, 0, 5000);
      insert_numbers(&second, 0, 5000);
      become_idle(&first);
      become_idle(&second);
      notify(is_idle);
      pause();
      _exit(1);
   }
   wait_for_event(is_idle);
   kill(child, SIGKILL);
   wait_for_kill(child);

   insert_numbers(&first, 5000, 8000);
   close_database(&first);
   check_cannot_open(&first, NULL, EBUSY);
   insert_numbers(&second, 5000, 40000);
   check_numbers(&second, 40000);
   close_database(&second);
   check_cannot_open(&first, NULL, EBUSY);
   check_cannot_open(&second, NULL, EBUSY);
   deinit_env(&env);
   check_database_on_disk(&first, 8000, FALSE);
   check_database_on_disk(&second, 40000, FALSE);
   unlink(second.cfg.filename);
}

CTEST(splinterdb_sharing, test_child_with_env_is_killed)
{
   run_in_child(kill_child_with_env);
}

/* A program which a process executes does not keep its databases busy. */
static void
execute_program(void)
{
   // When a process ends, its children become ours.
   int rc = prctl(PR_SET_CHILD_SUBREAPER, 1);
   platform_assert(rc == 0, "prctl() failed: %s", strerror(errno));
   event  executed = create_event();
   pid_t *program  = map_shared(sizeof(*program));
   rc              = fcntl(executed.fds[1], F_SETFD, FD_CLOEXEC);
   platform_assert(rc == 0, "fcntl() failed: %s", strerror(errno));

   database db;
   init_database(&db, 1);
   pid_t opener = start_process();
   if (opener == 0) {
      create_database(&db);
      insert_numbers(&db, 0, 3000);
      become_idle(&db);
      pid_t pid = start_process();
      if (pid == 0) {
         execl("/bin/sleep", "sleep", "100", NULL);
         platform_assert(FALSE, "execl() failed: %s", strerror(errno));
      }
      *program = pid;
      raise(SIGKILL);
   }
   wait_for_kill(opener);
   close(executed.fds[1]);
   char c;
   platform_assert(read(executed.fds[0], &c, 1) == 0);
   open_database(&db);
   check_numbers(&db, 3000);
   close_database(&db);
   kill(*program, SIGKILL);
   wait_for_kill(*program);
}

CTEST(splinterdb_sharing, test_program_does_not_keep_database)
{
   run_in_child(execute_program);
}
