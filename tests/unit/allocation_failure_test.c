// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * Checks what happens when the library cannot allocate memory.
 *
 * A run updates and reads a small database through the public API, opens a
 * copy of its file as after a crash, and closes and reopens the database.
 * Meanwhile allocations fail: in run N only the Nth one, except in the test
 * with random failures. Whatever that breaks:
 *
 *  - Nothing crashes, hangs or leaks memory.
 *  - An operation which fails says so, and an update which fails has no effect.
 *  - An operation which succeeds returns the right data.
 *  - No update is lost which the API promises to keep.
 *
 * Every run is a process of its own, so a crash ends only that run. Failed
 * runs are reported together with their output (only the first ones, unless
 * the environment has VERBOSE=3). VERBOSE=7 shows every run, and thus which
 * allocations fail.
 *
 * This needs a build with BUILD_MEMORY_FAULT_INJECTION=1. To repeat only run
 * N, pass --fault-alloc-range N 1.
 */

#include <endian.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"
#include "platform_hash.h"
#include "platform_threads.h"
#include "config.h"
#include "unit_tests.h"
#include "util.h"
#include "ctest.h"

#if PLATFORM_MEMORY_FAULT_INJECTION
#   define CTEST_MEMORY_FAULT CTEST2
#else
#   define CTEST_MEMORY_FAULT CTEST2_SKIP
#endif

#define NUM_KEYS     2048
#define MAX_STEPS    4000
#define MAX_KEY_SIZE 5000
#define BUCKET_SIZE  16
#define MAX_CHILDREN 32
#define MAX_REPORTS  20

// A memtable flush gives up when it has run out of memory this many times.
#define NUM_FLUSH_ATTEMPTS 11

// A run takes about a second. If it takes this long, it hangs.
#define RUN_TIMEOUT_SECONDS 300

/*
 * A value starts with the number of the last update that contributed to it,
 * and how many updates that were. The rest of the value depends on these two.
 */
typedef struct value_id {
   uint32 last; // Updates are numbered from 1. 0 means that there is no value.
   uint32 count;
} value_id;

typedef struct update {
   uint32       key;
   message_type type;
} update;

typedef struct database {
   splinterdb *kvsb;

   // What the database should contain, and the updates which led to that.
   value_id values[NUM_KEYS];
   update   updates[MAX_STEPS];
   uint32   num_updates;

   // A crash or a failed close may lose the updates after these.
   uint32 num_safe;
} database;

static uint64
num_failed_allocations(void)
{
   return platform_memory_fault_get_counters().failure_count;
}

/*
 * Tells whether an operation which changes nothing has failed. It should then
 * be tried again: one failed allocation can make only one of them fail.
 */
static bool32
read_failed(int rc)
{
   static uint64 num_failed_reads = 0;
   if (rc == 0) {
      return FALSE;
   }
   num_failed_reads++;
   platform_assert(num_failed_reads <= num_failed_allocations(),
                   "failed without a reason: %s",
                   strerror(rc));
   return TRUE;
}

/*
 * Checks the result of an operation which changes the database. One failed
 * allocation can make only one of them fail, unless there are so many that a
 * memtable flush gives up. Then all later updates fail.
 */
static void
check_write_status(int rc)
{
   static uint64 num_failed_writes = 0;
   if (rc == 0) {
      return;
   }
   num_failed_writes++;
   platform_assert(num_failed_writes <= num_failed_allocations()
                      || NUM_FLUSH_ATTEMPTS <= num_failed_allocations(),
                   "failed without a reason: %s",
                   strerror(rc));
}

/* ---- Keys and values ---- */

/* Keys sort by their number. A few are larger than a page. */
static slice
make_key(uint32 number, char buffer[MAX_KEY_SIZE])
{
   uint64 length = number % 128 == 0 ? MAX_KEY_SIZE : 24;
   uint32 prefix = htobe32(number);
   memset(buffer, 'k', length);
   memcpy(buffer, &prefix, sizeof(prefix));
   return slice_create(length, buffer);
}

static uint32
parse_key(slice key)
{
   uint32 prefix;
   platform_assert(slice_length(key) >= sizeof(prefix));
   memcpy(&prefix, slice_data(key), sizeof(prefix));
   uint32 number = be32toh(prefix);
   platform_assert(number < NUM_KEYS);
   char expected[MAX_KEY_SIZE];
   platform_assert(slice_lex_cmp(key, make_key(number, expected)) == 0);
   return number;
}

/* The keys of a bucket have the same hash value, so that a scan can filter. */
static uint32
hash_key(const data_config *cfg, user_key key, uint32 seed)
{
   uint32 bucket = parse_key(key.key) / BUCKET_SIZE;
   return platform_hash32(&bucket, sizeof(bucket), seed);
}

static bool
key_is_in_bucket(void *bucket, slice key)
{
   return parse_key(key) / BUCKET_SIZE == *(uint32 *)bucket;
}

/* A few values are stored as blobs. */
static uint64
value_length(value_id id)
{
   uint64 length = id.last % 64 == 0 ? 50000 : id.last * 37 % 1300;
   return sizeof(id) + length + 8 * MIN(id.count, 16);
}

static void
fill_value(void *data, value_id id)
{
   memset(data, id.last, value_length(id));
   memcpy(data, &id, sizeof(id));
}

static value_id
parse_value(slice value)
{
   value_id     id;
   const uint8 *data = slice_data(value);
   platform_assert(slice_length(value) >= sizeof(id));
   memcpy(&id, data, sizeof(id));
   platform_assert(slice_length(value) == value_length(id));
   for (uint64 i = sizeof(id); i < slice_length(value); i++) {
      platform_assert(data[i] == (uint8)id.last);
   }
   return id;
}

static bool32
same_value(value_id a, value_id b)
{
   return a.last == b.last && a.count == b.count;
}

static value_id
updated_value(value_id old, message_type type, uint32 update_number)
{
   switch (type) {
      case MESSAGE_TYPE_INSERT:
         return (value_id){.last = update_number, .count = 1};
      case MESSAGE_TYPE_UPDATE:
         return (value_id){.last = update_number, .count = old.count + 1};
      default:
         return (value_id){0};
   }
}

static int
merge_values(const data_config *cfg,
             slice              key,
             message            old_message,
             merge_accumulator *new_message)
{
   value_id old = parse_value(message_slice(old_message));
   value_id new = parse_value(merge_accumulator_to_slice(new_message));
   new.count += old.count;
   if (!merge_accumulator_resize(new_message, value_length(new))) {
      return ENOMEM;
   }
   fill_value(merge_accumulator_data(new_message), new);
   merge_accumulator_set_class(new_message, message_class(old_message));
   return 0;
}

static int
merge_values_final(const data_config *cfg,
                   slice              key,
                   merge_accumulator *oldest_message)
{
   merge_accumulator_set_class(oldest_message, MESSAGE_TYPE_INSERT);
   return 0;
}

/* ---- Operations on the database ---- */

static value_id
parse_lookup_result(const splinterdb_lookup_result *result)
{
   if (!splinterdb_lookup_found(result)) {
      return (value_id){0};
   }
   slice value;
   int   rc;
   do {
      rc = splinterdb_lookup_result_value(result, &value);
   } while (read_failed(rc));
   return parse_value(value);
}

static value_id
lookup(database *db, uint32 key_number)
{
   char                     buffer[MAX_KEY_SIZE];
   slice                    key = make_key(key_number, buffer);
   splinterdb_lookup_result result;
   splinterdb_lookup_result_init(db->kvsb, &result);
   int rc;
   do {
      rc = splinterdb_lookup(db->kvsb, key, &result);
   } while (read_failed(rc));
   value_id found = parse_lookup_result(&result);
   splinterdb_lookup_result_deinit(&result);
   return found;
}

static void
scan(database                               *db,
     const splinterdb_iterator_init_options *options,
     value_id                                found[NUM_KEYS])
{
   bool32 backward = options->start_position.backward;
   int    rc;
   do {
      memset(found, 0, NUM_KEYS * sizeof(found[0]));
      splinterdb_iterator *it;
      rc = splinterdb_iterator_init_full(db->kvsb, &it, options);
      if (rc != 0) {
         continue;
      }
      int64 previous = backward ? NUM_KEYS : -1;
      while (splinterdb_iterator_valid(it)) {
         slice key, value;
         splinterdb_iterator_get_current(it, &key, &value);
         int64 number = parse_key(key);
         platform_assert(backward ? number < previous : previous < number);
         previous = number;
         if (!slice_is_null(value)) {
            found[number] = parse_value(value);
         }
         if (backward) {
            splinterdb_iterator_prev(it);
         } else {
            splinterdb_iterator_next(it);
         }
      }
      rc = splinterdb_iterator_status(it);
      splinterdb_iterator_deinit(it);
   } while (read_failed(rc));
}

static void
check_contents(database *db)
{
   value_id                         found[NUM_KEYS];
   splinterdb_iterator_init_options options = {.struct_size = sizeof(options)};
   options.start_position.backward          = db->num_updates % 2;
   scan(db, &options, found);
   for (uint32 key = 0; key < NUM_KEYS; key++) {
      platform_assert(same_value(found[key], db->values[key]));
      if (key % 8 == 0) {
         platform_assert(same_value(lookup(db, key), db->values[key]));
      }
   }

   // Find only the keys of one bucket.
   uint32 bucket = db->num_updates % (NUM_KEYS / BUCKET_SIZE);
   char   buffer[MAX_KEY_SIZE];
   slice  first_key           = make_key(bucket * BUCKET_SIZE, buffer);
   options.lower_limit        = splinterdb_greater_than_or_equal(first_key);
   options.predicate          = key_is_in_bucket;
   options.predicate_context  = &bucket;
   options.routing_filter_key = first_key;
   scan(db, &options, found);
   for (uint32 key = 0; key < NUM_KEYS; key++) {
      value_id expected =
         key / BUCKET_SIZE == bucket ? db->values[key] : (value_id){0};
      platform_assert(same_value(found[key], expected));
   }
}

/* An update which fails must not have any effect. */
static void
do_update(database *db, uint32 key_number, message_type type)
{
   uint32   update_number = db->num_updates + 1;
   value_id old           = db->values[key_number];
   value_id new           = updated_value(old, type, update_number);
   value_id delta         = {.last = update_number, .count = 1};

   char  buffer[MAX_KEY_SIZE];
   slice key   = make_key(key_number, buffer);
   void *value = malloc(value_length(delta));
   platform_assert(value != NULL);
   fill_value(value, delta);
   message msg = message_create(value_length(delta), value);

   // Half of the blobs are created first.
   int     rc;
   message blob = {0};
   if (update_number % 128 == 0) {
      do {
         rc = splinterdb_blob_create(db->kvsb, message_slice(msg), &blob);
      } while (read_failed(rc));
      msg = blob;
   }

   // Some updates also ask for the previous value.
   splinterdb_lookup_result  result;
   splinterdb_lookup_result *old_result = NULL;
   if (update_number % 4 == 0) {
      splinterdb_lookup_result_init(db->kvsb, &result);
      old_result = &result;
   }

   // Getting the previous value might need another attempt.
   do {
      if (type == MESSAGE_TYPE_INSERT) {
         rc = splinterdb_insert(db->kvsb, key, msg, old_result);
      } else if (type == MESSAGE_TYPE_UPDATE) {
         rc = splinterdb_update(db->kvsb, key, msg, old_result);
      } else {
         rc = splinterdb_delete(db->kvsb, key, old_result);
      }
   } while (rc == EAGAIN && old_result != NULL);
   splinterdb_blob_release(&blob);
   free(value);

   if (rc == 0) {
      if (old_result != NULL) {
         platform_assert(same_value(parse_lookup_result(old_result), old));
      }
      db->updates[db->num_updates] = (update){.key = key_number, .type = type};
      db->num_updates++;
      db->values[key_number] = new;
   } else {
      check_write_status(rc);
      platform_assert(same_value(lookup(db, key_number), old));
   }
   if (old_result != NULL) {
      splinterdb_lookup_result_deinit(old_result);
   }
}

static void
make_durable(database *db, bool32 async)
{
   int rc;
   if (async) {
      splinterdb_notification done;
      splinterdb_notification_init_polling(&done, NULL);
      rc = splinterdb_durable_barrier(db->kvsb, &done);
      if (rc == 0) {
         rc = splinterdb_notification_wait(db->kvsb, &done);
         platform_assert(splinterdb_notification_poll(&done, NULL));
      }
      splinterdb_notification_deinit(&done);
   } else {
      rc = splinterdb_durable_barrier(db->kvsb, NULL);
   }
   check_write_status(rc);
   if (rc == 0) {
      db->num_safe = db->num_updates;
   }
}

static void
create_or_open(database                *db,
               splinterdb_env          *env,
               const splinterdb_config *cfg,
               bool32                   create)
{
   int rc;
   do {
      db->kvsb = NULL;
      rc       = create ? splinterdb_create(env, cfg, &db->kvsb)
                        : splinterdb_open(env, cfg, &db->kvsb);
   } while (read_failed(rc));
}

/*
 * Opens the database, and checks that it contains the first N updates, where
 * N is at least num_safe.
 */
static void
reopen(database *db, splinterdb_env *env, const splinterdb_config *cfg)
{
   create_or_open(db, env, cfg, FALSE);

   value_id                         found[NUM_KEYS];
   splinterdb_iterator_init_options options = {.struct_size = sizeof(options)};
   scan(db, &options, found);

   memset(db->values, 0, sizeof(db->values));
   uint32 num_wrong = 0;
   for (uint32 key = 0; key < NUM_KEYS; key++) {
      num_wrong += !same_value(found[key], db->values[key]);
   }
   uint32 n = 0;
   while (n < db->num_safe || num_wrong != 0) {
      platform_assert(n < db->num_updates,
                      "found neither all %u updates nor the first %u or more",
                      db->num_updates,
                      db->num_safe);
      update    u     = db->updates[n];
      value_id *value = &db->values[u.key];
      n++;
      num_wrong -= !same_value(found[u.key], *value);
      *value = updated_value(*value, u.type, n);
      num_wrong += !same_value(found[u.key], *value);
   }
   db->num_updates = n;
   check_contents(db);
}

static void
close_database(database *db)
{
   int rc = splinterdb_close(&db->kvsb, FALSE);
   if (rc != 0) {
      // The database must still be open and usable.
      check_write_status(rc);
      check_contents(db);
      rc = splinterdb_close(&db->kvsb, FALSE);
   }
   if (rc != 0) {
      rc = splinterdb_close(&db->kvsb, TRUE);
   }
   platform_assert(db->kvsb == NULL);
   if (rc == 0) {
      db->num_safe = db->num_updates;
   }
}

/* ---- One run ---- */

static void
copy_file(const char *from, const char *to)
{
   int in  = open(from, O_RDONLY);
   int out = open(to, O_WRONLY | O_CREAT | O_TRUNC, 0644);
   platform_assert(in >= 0 && out >= 0);
   struct stat info;
   int         rc = fstat(in, &info);
   platform_assert(rc == 0);
   rc = ftruncate(out, info.st_size);
   platform_assert(rc == 0);

   // Skip the holes: most of the file has never been written.
   static char buffer[1024 * 1024];
   off_t       start = 0;
   while ((start = lseek(in, start, SEEK_DATA)) >= 0) {
      off_t end = lseek(in, start, SEEK_HOLE);
      while (start < end) {
         ssize_t size = MIN(end - start, sizeof(buffer));
         ssize_t done = pread(in, buffer, size, start);
         platform_assert(done == size);
         done = pwrite(out, buffer, size, start);
         platform_assert(done == size);
         start += size;
      }
   }
   close(in);
   close(out);
}

static void
do_steps(database *db, uint32 num_steps, uint64 *random)
{
   for (uint32 step = 1; step <= num_steps; step++) {
      *random    = *random * 6364136223846793005 + 1442695040888963407;
      uint32 key = (*random >> 32) % NUM_KEYS;
      switch ((*random >> 48) % 16) {
         case 0:
         case 1:
            do_update(db, key, MESSAGE_TYPE_DELETE);
            break;
         case 2:
         case 3:
         case 4:
            do_update(db, key, MESSAGE_TYPE_UPDATE);
            break;
         case 5:
            platform_assert(same_value(lookup(db, key), db->values[key]));
            break;
         default:
            do_update(db, key, MESSAGE_TYPE_INSERT);
      }
      if (step == num_steps / 4 || step == num_steps * 3 / 4) {
         make_durable(db, step == num_steps / 4);
      }
      if (step == num_steps / 2) {
         check_write_status(
            splinterdb_optimize(db->kvsb, .full_leaf_compactions = TRUE));
         check_contents(db);
      }
   }
}

static void
run(const splinterdb_env_config *env_cfg,
    const splinterdb_config     *cfg,
    uint32                       num_steps)
{
   static database db;
   static database crashed;
   uint64          random = 1;

   splinterdb_env env;
   int            rc;
   do {
      rc = splinterdb_env_init(&env, env_cfg);
   } while (read_failed(rc));

   create_or_open(&db, &env, cfg, TRUE);
   do_steps(&db, num_steps / 4, &random);
   do_steps(&db, num_steps / 4, &random);

   // With background threads, a copy does not show the file at one moment.
   bool32            can_copy = cfg->num_normal_bg_threads == 0;
   char              crashed_filename[256];
   splinterdb_config crashed_cfg = *cfg;
   snprintf(
      crashed_filename, sizeof(crashed_filename), "%s.crashed", cfg->filename);
   crashed_cfg.filename = crashed_filename;
   if (can_copy) {
      copy_file(cfg->filename, crashed_filename);
      crashed = db;
   }

   do_steps(&db, num_steps / 4, &random);
   close_database(&db);
   reopen(&db, &env, cfg);
   do_steps(&db, num_steps / 4, &random);
   close_database(&db);

   if (can_copy) {
      reopen(&crashed, &env, &crashed_cfg);
      do_steps(&crashed, num_steps / 4, &random);
      close_database(&crashed);
   }

   rc = splinterdb_env_deinit(&env);
   platform_assert(rc == 0, "splinterdb_env_deinit() failed: rc=%d", rc);
}

/* ---- All runs ---- */

CTEST_DATA(allocation_failure)
{
   data_config           data_cfg;
   splinterdb_env_config env_cfg;
   splinterdb_config     cfg;
   uint32                num_steps; // The number of updates and reads in a run.
   bool32                random_failures;

   // The runs to make, if the command line has --fault-alloc-range.
   uint64 first_run;
   uint64 num_runs;

   uint64 *num_allocations; // of the last run, shared with the runs
};

CTEST_SETUP(allocation_failure)
{
   default_data_config_init(&data->data_cfg);
   data->data_cfg.key_hash           = hash_key;
   data->data_cfg.merge_tuples       = merge_values;
   data->data_cfg.merge_tuples_final = merge_values_final;

   // Memtables are as small as possible, for many flushes and compactions.
   data->cfg = (splinterdb_config){
      .data_cfg                  = &data->data_cfg,
      .disk_size                 = 256 * Mega,
      .memtable_capacity         = 832 * Kilo,
      .fanout                    = 2,
      .checkpoint_log_size_bytes = Mega,
      .log_group_size_pages      = 64,
   };
   data->env_cfg = (splinterdb_env_config){.cache_size = 16 * Mega};
   if (config_parse_use_shmem(Ctest_argc, (char **)Ctest_argv)) {
      data->env_cfg.use_shmem  = TRUE;
      data->env_cfg.shmem_size = 128 * Mega;
   }

   data->num_steps = MAX_STEPS;

   // Parsing the options has enabled the faults, but only runs need them.
   platform_memory_fault_disable();
   platform_memory_fault_config fault;
   platform_memory_fault_config_get(&fault);
   data->first_run = fault.range_start;
   data->num_runs  = fault.range_count;

   data->num_allocations = mmap(NULL,
                                sizeof(*data->num_allocations),
                                PROT_READ | PROT_WRITE,
                                MAP_SHARED | MAP_ANONYMOUS,
                                -1,
                                0);
   ASSERT_TRUE(data->num_allocations != MAP_FAILED);
}

CTEST_TEARDOWN(allocation_failure)
{
   munmap(data->num_allocations, sizeof(*data->num_allocations));
}

typedef struct child {
   pid_t  pid;
   uint64 run;
   FILE  *output;
   char   filename[64];
} child;

static void
start_run(struct ctest_allocation_failure_data *data, child *c, uint64 run_no)
{
   static uint64 num_started = 0;
   c->run                    = run_no;
   c->output                 = tmpfile();
   ASSERT_NOT_NULL(c->output);
   snprintf(c->filename,
            sizeof(c->filename),
            "allocation_failure_test_db.%d.%lu",
            getpid(),
            num_started++);

   fflush(NULL);
   c->pid = fork();
   ASSERT_TRUE(c->pid >= 0);
   if (c->pid != 0) {
      return;
   }

   dup2(fileno(c->output), STDOUT_FILENO);
   dup2(fileno(c->output), STDERR_FILENO);
   platform_set_log_streams(stdout, stderr);
   alarm(RUN_TIMEOUT_SECONDS);

   platform_memory_fault_config fault = {
      .mode         = PLATFORM_MEMORY_FAULT_RANGE,
      .range_start  = run_no,
      .range_count  = 1,
      .max_failures = UINT64_MAX,
      .verbose      = TRUE,
   };
   if (data->random_failures) {
      fault.mode = PLATFORM_MEMORY_FAULT_RANDOM;
      fault.seed = run_no;
      // Per million: from 0.1% to 1.6% of the allocations.
      fault.random_fail_probability = 1000 << run_no % 5;
   }
   platform_memory_fault_config_set(&fault);
   platform_memory_fault_enable();
   data->cfg.filename = c->filename;
   run(&data->env_cfg, &data->cfg, data->num_steps);
   platform_memory_fault_disable();
   *data->num_allocations = platform_memory_fault_get_counters().alloc_count;

   // The address sanitizer looks for leaks now.
   platform_deregister_thread();
   exit(0);
}

/* Returns whether the run succeeded. */
static bool32
finish_run(child *c, int status, bool32 print_output)
{
   char filename[sizeof(c->filename) + 16];
   snprintf(filename, sizeof(filename), "%s.crashed", c->filename);
   unlink(filename);
   unlink(c->filename);

   if (status != 0 || Ctest_verbosity >= MSG_LEVEL_DEBUG) {
      printf("\nRun %lu ended with %s %d%s\n",
             c->run,
             WIFSIGNALED(status) ? "signal" : "exit status",
             WIFSIGNALED(status) ? WTERMSIG(status) : WEXITSTATUS(status),
             print_output ? ":" : "");
      char line[1024];
      rewind(c->output);
      while (print_output && fgets(line, sizeof(line), c->output) != NULL) {
         fputs(line, stdout);
      }
   }
   fclose(c->output);
   return status == 0;
}

/* Makes every STEPth run from FIRST to LAST, several at a time. */
static void
make_runs(struct ctest_allocation_failure_data *data,
          uint64                                first,
          uint64                                last,
          uint64                                step)
{
   child children[MAX_CHILDREN];
   // The runs spend most of their time waiting for the disk.
   uint64 max_children =
      MIN(4 * MAX(sysconf(_SC_NPROCESSORS_ONLN), 1), MAX_CHILDREN);
   uint64 num_children = 0;
   uint64 num_failed   = 0;
   uint64 next         = first;
   while (next <= last || num_children != 0) {
      if (next <= last && num_children < max_children) {
         start_run(data, &children[num_children++], next);
         next += step;
         continue;
      }
      int    status;
      pid_t  pid = wait(&status);
      uint64 i   = 0;
      while (i < num_children && children[i].pid != pid) {
         i++;
      }
      ASSERT_TRUE(i < num_children);
      bool32 print_output =
         num_failed < MAX_REPORTS || Ctest_verbosity >= MSG_LEVEL_ERRORS;
      if (!finish_run(&children[i], status, print_output)) {
         num_failed++;
      }
      children[i] = children[--num_children];
   }
   ASSERT_EQUAL(0, num_failed, "%lu runs failed", num_failed);
}

/* Fails each allocation once, or a sample of them if there are too many. */
static void
fail_each_allocation(struct ctest_allocation_failure_data *data,
                     uint64                                max_runs)
{
   uint64 first = data->first_run;
   uint64 last  = data->first_run + data->num_runs - 1;
   uint64 step  = 1;
   if (data->num_runs == 0) {
      make_runs(data, 0, 0, 1); // Nothing fails.
      first = 1;
      last  = *data->num_allocations;
      step  = last / max_runs + 1;
      printf("%lu allocations ", last);
   }
   make_runs(data, first, last, step);
}

/* This workload is small enough to fail every allocation. */
CTEST_MEMORY_FAULT(allocation_failure, test_few_updates)
{
   data->num_steps   = 160;
   data->cfg.use_log = TRUE;
   fail_each_allocation(data, UINT64_MAX);
}

CTEST_MEMORY_FAULT(allocation_failure, test_with_log)
{
   data->cfg.use_log   = TRUE;
   data->cfg.use_stats = TRUE;
   fail_each_allocation(data, 250);
}

CTEST_MEMORY_FAULT(allocation_failure, test_without_log)
{
   fail_each_allocation(data, 250);
}

CTEST_MEMORY_FAULT(allocation_failure, test_with_background_threads)
{
   data->cfg.use_log                 = TRUE;
   data->cfg.num_normal_bg_threads   = 2;
   data->cfg.num_memtable_bg_threads = 1;
   fail_each_allocation(data, 250);
}

CTEST_MEMORY_FAULT(allocation_failure, test_random_failures)
{
   data->cfg.use_log     = TRUE;
   data->random_failures = TRUE;
   if (data->num_runs == 0) {
      data->first_run = 1;
      data->num_runs  = 250;
   }
   fail_each_allocation(data, 1);
}
