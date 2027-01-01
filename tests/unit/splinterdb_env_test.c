// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * splinterdb_env_test.c --
 *
 * Tests of environments, and of databases which share one. Those in which
 * several processes share it are in splinterdb_sharing_test.c.
 *
 * All databases have the same keys, and the files fill up from the start, so
 * they also use the same addresses. Each value says which database it belongs
 * to, so the tests notice if the cache confuses them.
 * -----------------------------------------------------------------------------
 */
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"
#include "platform_io.h"
#include "platform_threads.h"
#include "clockcache.h"
#include "splinterdb_tests_private.h"
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.
#include "../functional/random.h"

/****************************************
 * Databases
 ****************************************/

typedef struct database {
   splinterdb_env   *env;
   uint64            number;
   char              filename[64];
   data_config       data_cfg;
   splinterdb_config cfg;
   splinterdb       *kvs;
   uint64            num_keys;
   uint64            round;
} database;

typedef struct test_value {
   uint64 db_number;
   uint64 key;
   uint64 round;
   uint64 filler[125];
} test_value;

/* In each round, a database gets new values for every fourth key. */
#define NUM_LOAD_ROUNDS 4

static void
init_database(database *db, splinterdb_env *env, uint64 number, uint64 num_keys)
{
   ZERO_CONTENTS(db);
   db->env      = env;
   db->number   = number;
   db->num_keys = num_keys;
   int length   = snprintf(
      db->filename, sizeof(db->filename), "splinterdb_env_test_%lu_db", number);
   platform_assert(0 < length && length < sizeof(db->filename));
   default_data_config_init(&db->data_cfg);
   db->cfg = (splinterdb_config){
      .filename          = db->filename,
      .memtable_capacity = 1 * Mega,
      .disk_size         = 1 * Giga,
      .use_log           = number % 2 == 0,
      .data_cfg          = &db->data_cfg,
   };
}

static void
create_database(database *db)
{
   int rc = splinterdb_create(db->env, &db->cfg, &db->kvs);
   platform_assert(rc == 0, "splinterdb_create() failed: rc=%d", rc);
}

static void
open_database(database *db)
{
   int rc = splinterdb_open(db->env, &db->cfg, &db->kvs);
   platform_assert(rc == 0, "splinterdb_open() failed: rc=%d", rc);
}

static void
close_database(database *db)
{
   int rc = splinterdb_close(&db->kvs, FALSE);
   platform_assert(rc == 0, "splinterdb_close() failed: rc=%d", rc);
   platform_assert(db->kvs == NULL);
}

static void
write_round(database *db, uint64 round)
{
   for (uint64 key = round % NUM_LOAD_ROUNDS; key < db->num_keys;
        key += NUM_LOAD_ROUNDS)
   {
      test_value value = {.db_number = db->number, .key = key, .round = round};
      int        rc    = splinterdb_insert(db->kvs,
                                 slice_create(sizeof(key), &key),
                                 message_create(sizeof(value), &value),
                                 NULL);
      platform_assert(rc == 0, "splinterdb_insert() failed: rc=%d", rc);
   }
   db->round = round;
}

static void
load_database(database *db)
{
   for (uint64 round = 0; round < NUM_LOAD_ROUNDS; round++) {
      write_round(db, round);
   }
}

static void
check_value(const database *db, uint64 key, slice actual)
{
   const test_value *value = slice_data(actual);
   uint64            round = db->round - (db->round - key) % NUM_LOAD_ROUNDS;
   platform_assert(slice_length(actual) == sizeof(*value)
                      && value->db_number == db->number && value->key == key
                      && value->round == round,
                   "database %lu, key %lu: found database %lu, key %lu, round "
                   "%lu instead of %lu",
                   db->number,
                   key,
                   value->db_number,
                   value->key,
                   value->round,
                   round);
}

static void
check_random_keys(database *db, random_state *rs, uint64 num_lookups)
{
   splinterdb_lookup_result result;
   splinterdb_lookup_result_init(db->kvs, &result);
   for (uint64 i = 0; i < num_lookups; i++) {
      uint64 key = random_next_uint64(rs) % db->num_keys;
      int    rc =
         splinterdb_lookup(db->kvs, slice_create(sizeof(key), &key), &result);
      platform_assert(rc == 0, "splinterdb_lookup() failed: rc=%d", rc);
      platform_assert(splinterdb_lookup_found(&result));
      slice value;
      rc = splinterdb_lookup_result_value(&result, &value);
      platform_assert(rc == 0, "no value: rc=%d", rc);
      check_value(db, key, value);
   }
   splinterdb_lookup_result_deinit(&result);
}

static void
check_all_keys(database *db)
{
   uint64               count = 0;
   splinterdb_iterator *it;
   int                  rc = splinterdb_iterator_init(db->kvs, &it);
   platform_assert(rc == 0, "splinterdb_iterator_init() failed: rc=%d", rc);
   for (; splinterdb_iterator_valid(it); splinterdb_iterator_next(it)) {
      slice  key_slice, value;
      uint64 key;
      splinterdb_iterator_get_current(it, &key_slice, &value);
      platform_assert(slice_length(key_slice) == sizeof(key));
      memcpy(&key, slice_data(key_slice), sizeof(key));
      platform_assert(key < db->num_keys);
      check_value(db, key, value);
      count++;
   }
   rc = splinterdb_iterator_status(it);
   platform_assert(rc == 0, "the scan failed: rc=%d", rc);
   platform_assert(
      count == db->num_keys, "found %lu keys of %lu", count, db->num_keys);
   splinterdb_iterator_deinit(it);
}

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

/* Checks what is on the disk, not what is in the cache of an environment. */
static void
check_closed_database(database *db)
{
   splinterdb_env        env;
   splinterdb_env_config cfg = {.cache_size = 64 * Mega};
   init_env(&env, &cfg);
   db->env = &env;
   open_database(db);
   check_all_keys(db);
   close_database(db);
   deinit_env(&env);
}

/****************************************
 * Test cases
 ****************************************/

CTEST_DATA(splinterdb_env)
{
   splinterdb_env_config cfg;
   splinterdb_env        env;
};

CTEST_SETUP(splinterdb_env)
{
   ASSERT_EQUAL(0, platform_register_thread());
   data->cfg = (splinterdb_env_config){.cache_size = 64 * Mega};
}

CTEST_TEARDOWN(splinterdb_env)
{
   set_log_streams_for_tests(MSG_LEVEL_INFO);
   platform_deregister_thread();
}

/* Uses a database, and also closes it and opens it again at times. */
static void
use_database(void *arg)
{
   enum { NUM_ROUNDS = 6 };
   database    *db = arg;
   random_state rs;
   random_init(&rs, 42, db->number);
   load_database(db);
   for (uint64 i = 0; i < NUM_ROUNDS; i++) {
      write_round(db, db->round + 1);
      check_random_keys(db, &rs, 2000);
      if ((i + db->number) % 3 == 0) {
         close_database(db);
         open_database(db);
      }
      check_all_keys(db);
   }
   close_database(db);
}

/* Together, the databases are larger than the cache. */
static void use_databases_at_once(struct CTEST_IMPL_DATA_SNAME(splinterdb_env)
                                  * data)
{
   enum { NUM_DATABASES = 4 };
   init_env(&data->env, &data->cfg);
   database        db[NUM_DATABASES];
   platform_thread thread[NUM_DATABASES];
   for (uint64 i = 0; i < NUM_DATABASES; i++) {
      init_database(&db[i], &data->env, i, 12000);
      db[i].cfg.num_memtable_bg_threads = i / 2;
      db[i].cfg.num_normal_bg_threads   = i / 2;
      create_database(&db[i]);
   }
   // One more is in another environment.
   splinterdb_env        other_env;
   splinterdb_env_config other_cfg = {.cache_size = 64 * Mega};
   init_env(&other_env, &other_cfg);
   database other;
   init_database(&other, &other_env, NUM_DATABASES, 1000);
   create_database(&other);
   load_database(&other);

   for (uint64 i = 0; i < NUM_DATABASES; i++) {
      platform_status rc = platform_thread_create(
         &thread[i], FALSE, use_database, &db[i], PROCESS_PRIVATE_HEAP_ID);
      ASSERT_TRUE(SUCCESS(rc));
   }
   // Meanwhile, open and close another one all the time.
   database small;
   init_database(&small, &data->env, NUM_DATABASES + 1, 500);
   create_database(&small);
   load_database(&small);
   for (uint64 i = 0; i < 20; i++) {
      close_database(&small);
      open_database(&small);
      check_all_keys(&small);
      write_round(&small, small.round + 1);
   }
   close_database(&small);

   for (uint64 i = 0; i < NUM_DATABASES; i++) {
      ASSERT_TRUE(SUCCESS(platform_thread_join(&thread[i])));
   }
   deinit_env(&data->env);
   check_all_keys(&other);
   close_database(&other);
   deinit_env(&other_env);

   for (uint64 i = 0; i < NUM_DATABASES; i++) {
      check_closed_database(&db[i]);
      unlink(db[i].filename);
   }
   check_closed_database(&small);
   unlink(small.filename);
   unlink(other.filename);
}

CTEST2(splinterdb_env, test_databases_share_env)
{
   use_databases_at_once(data);
}

CTEST2(splinterdb_env, test_databases_share_env_in_shared_memory)
{
   data->cfg.use_shmem = TRUE;
   use_databases_at_once(data);
}

/* The cache can hold the memtables of all its databases at once. */
CTEST2(splinterdb_env, test_memtables_must_fit)
{
   enum { MAX_DATABASES = 10 };
   init_env(&data->env, &data->cfg);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   database db[MAX_DATABASES];
   for (uint64 i = 0; i < MAX_DATABASES; i++) {
      init_database(&db[i], &data->env, i, 100);
      db[i].cfg.memtable_capacity = 2 * Mega;
   }

   // Alone, this one does not fit.
   db[0].cfg.memtable_capacity = 16 * Mega;
   ASSERT_EQUAL(EINVAL, splinterdb_create(&data->env, &db[0].cfg, &db[0].kvs));
   db[0].cfg.memtable_capacity = 2 * Mega;

   uint64 count = 0;
   int    rc;
   while ((rc = splinterdb_create(&data->env, &db[count].cfg, &db[count].kvs))
          == 0)
   {
      load_database(&db[count]);
      count++;
      ASSERT_TRUE(count < MAX_DATABASES);
   }
   ASSERT_EQUAL(ENOSPC, rc);
   ASSERT_TRUE(2 < count);

   // There is room for another one if it has smaller memtables, or as soon as
   // one has been closed.
   for (uint64 i = 0; i < 2 * MAX_DATABASES; i++) {
      database *closed = &db[i % count];
      database *opened = &db[count];
      close_database(closed);
      create_database(opened);
      load_database(opened);
      ASSERT_EQUAL(ENOSPC,
                   splinterdb_open(&data->env, &closed->cfg, &closed->kvs));
      close_database(opened);
      open_database(closed);
   }
   for (uint64 i = 0; i < count; i++) {
      check_all_keys(&db[i]);
      close_database(&db[i]);
   }
   deinit_env(&data->env);
   for (uint64 i = 0; i <= count; i++) {
      check_closed_database(&db[i]);
      unlink(db[i].filename);
   }
}

CTEST2(splinterdb_env, test_config_has_defaults)
{
   for (bool32 use_shmem = FALSE; use_shmem <= TRUE; use_shmem++) {
      splinterdb_env_config cfg = {
         .cache_size = 64 * Mega,
         .use_shmem  = use_shmem,
      };
      init_env(&data->env, &cfg);
      // The library does not need this any more.
      memset(&cfg, 0xff, sizeof(cfg));
      const splinterdb_env_config *actual =
         splinterdb_env_get_config(&data->env);
      ASSERT_EQUAL(64 * Mega, actual->cache_size);
      ASSERT_EQUAL(IO_DEFAULT_PAGE_SIZE, actual->page_size);
      ASSERT_EQUAL(IO_DEFAULT_EXTENT_SIZE, actual->extent_size);
      ASSERT_EQUAL(use_shmem, actual->use_shmem);
      ASSERT_EQUAL(use_shmem ? 512 * Mega : 0, actual->shmem_size);
      deinit_env(&data->env);
   }

   data->cfg.page_size   = IO_DEFAULT_PAGE_SIZE;
   data->cfg.extent_size = IO_DEFAULT_EXTENT_SIZE;
   data->cfg.use_shmem   = TRUE;
   data->cfg.shmem_size  = 128 * Mega;
   init_env(&data->env, &data->cfg);
   ASSERT_EQUAL(128 * Mega, splinterdb_env_get_config(&data->env)->shmem_size);
   deinit_env(&data->env);
}

/* An environment which is not initialized, or not any more, or somewhere else
 * than it was, gives an error. */
CTEST2(splinterdb_env, test_env_must_be_initialized)
{
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   splinterdb_env *env = &data->env;
   database        db;
   init_database(&db, env, 0, 1000);

   ZERO_CONTENTS(env);
   ASSERT_EQUAL(EINVAL, splinterdb_env_deinit(env));
   ASSERT_EQUAL(EINVAL, splinterdb_env_deinit(NULL));
   ASSERT_EQUAL(EINVAL, splinterdb_create(env, &db.cfg, &db.kvs));
   ASSERT_EQUAL(EINVAL, splinterdb_create(NULL, &db.cfg, &db.kvs));
   ASSERT_NULL(db.kvs);

   init_env(env, &data->cfg);
   splinterdb_env copy = *env;
   ASSERT_EQUAL(EINVAL, splinterdb_create(&copy, &db.cfg, &db.kvs));
   ASSERT_EQUAL(EINVAL, splinterdb_open(&copy, &db.cfg, &db.kvs));
   ASSERT_NULL(db.kvs);
   ASSERT_EQUAL(EINVAL, splinterdb_env_deinit(&copy));
   create_database(&db);
   close_database(&db);
   deinit_env(env);

   ASSERT_EQUAL(EINVAL, splinterdb_env_deinit(env));
   ASSERT_EQUAL(EINVAL, splinterdb_open(env, &db.cfg, &db.kvs));
   ASSERT_NULL(db.kvs);

   // If it could not be initialized, it is not.
   data->cfg.cache_size = 1;
   ASSERT_EQUAL(EINVAL, splinterdb_env_init(env, &data->cfg));
   ASSERT_EQUAL(EINVAL, splinterdb_env_deinit(env));
   ASSERT_EQUAL(EINVAL, splinterdb_open(env, &db.cfg, &db.kvs));
   unlink(db.filename);
}

CTEST2(splinterdb_env, test_open_databases_keep_env)
{
   splinterdb_env *env = &data->env;
   database        first, second;
   for (uint64 round = 0; round < 2; round++) {
      data->cfg.use_shmem = round == 1;
      init_env(env, &data->cfg);
      init_database(&first, env, 0, 1000);
      init_database(&second, env, 1, 1000);
      ASSERT_EQUAL(0, splinterdb_env_deinit(env));
      init_env(env, &data->cfg);
      create_database(&first);
      create_database(&second);
      load_database(&first);
      load_database(&second);

      ASSERT_EQUAL(EBUSY, splinterdb_env_deinit(env));
      check_all_keys(&first);
      close_database(&first);
      ASSERT_EQUAL(EBUSY, splinterdb_env_deinit(env));
      check_all_keys(&second);

      // What could not be opened does not count.
      set_log_streams_for_tests(MSG_LEVEL_ERRORS);
      database missing;
      init_database(&missing, env, 2, 1000);
      ASSERT_EQUAL(ENOENT, splinterdb_open(env, &missing.cfg, &missing.kvs));
      missing.cfg.disk_size = 1;
      ASSERT_EQUAL(EINVAL, splinterdb_create(env, &missing.cfg, &missing.kvs));
      set_log_streams_for_tests(MSG_LEVEL_INFO);
      unlink(missing.filename);

      close_database(&second);
      deinit_env(env);
      check_closed_database(&first);
      check_closed_database(&second);
   }
   unlink(first.filename);
   unlink(second.filename);
}

/* Returns how many pages the cache has read for the database, and how many it
 * has found. */
static uint64
count_cache_lookups(database *db)
{
   const clockcache_disk *disk =
      (const clockcache_disk *)splinterdb_get_cache_handle(db->kvs);
   uint64 count = 0;
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      for (page_type type = PAGE_TYPE_FIRST; type < NUM_PAGE_TYPES; type++) {
         count += disk->stats[i].cache_hits[type];
         count += disk->stats[i].cache_misses[type];
      }
   }
   return count;
}

/* Each database says whether it wants statistics, also of the cache. */
CTEST2(splinterdb_env, test_cache_statistics_of_each_database)
{
   init_env(&data->env, &data->cfg);
   database with_stats, without_stats;
   init_database(&with_stats, &data->env, 0, 1000);
   init_database(&without_stats, &data->env, 1, 1000);
   with_stats.cfg.use_stats = TRUE;
   create_database(&without_stats);
   create_database(&with_stats);
   load_database(&without_stats);
   load_database(&with_stats);
   check_all_keys(&without_stats);
   uint64 before = count_cache_lookups(&with_stats);
   ASSERT_TRUE(before > 0);

   // The other one does not add to them.
   check_all_keys(&without_stats);
   ASSERT_EQUAL(before, count_cache_lookups(&with_stats));
   ASSERT_EQUAL(0, count_cache_lookups(&without_stats));
   check_all_keys(&with_stats);
   ASSERT_TRUE(before < count_cache_lookups(&with_stats));

   close_database(&with_stats);
   close_database(&without_stats);
   deinit_env(&data->env);
   unlink(with_stats.filename);
   unlink(without_stats.filename);
}

/*
 * While a database is in an environment which processes can share, nobody can
 * open it again, because these can write back its pages at any time.
 */
CTEST2(splinterdb_env, test_database_is_locked)
{
   data->cfg.use_shmem = TRUE;
   init_env(&data->env, &data->cfg);
   splinterdb_env        other_env;
   splinterdb_env_config other_cfg = {.cache_size = 64 * Mega};
   init_env(&other_env, &other_cfg);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   database db;
   init_database(&db, &data->env, 0, 1000);
   create_database(&db);
   load_database(&db);

   database again     = db;
   again.cfg.data_cfg = &again.data_cfg;
   again.cfg.filename = again.filename;
   ASSERT_EQUAL(EBUSY, splinterdb_open(&data->env, &again.cfg, &again.kvs));
   ASSERT_EQUAL(EBUSY, splinterdb_open(&other_env, &again.cfg, &again.kvs));
   ASSERT_EQUAL(EBUSY, splinterdb_create(&other_env, &again.cfg, &again.kvs));
   check_all_keys(&db);

   // The file is free as soon as the database has been closed.
   close_database(&db);
   again.env = &other_env;
   open_database(&again);
   check_all_keys(&again);
   close_database(&again);
   open_database(&db);
   check_all_keys(&db);
   close_database(&db);
   deinit_env(&data->env);
   deinit_env(&other_env);
   unlink(db.filename);
}

/* Copies the first bytes of a file to another one. */
static void
copy_file(const char *from, const char *to, uint64 num_bytes)
{
   static char buffer[1 * Mega];
   int         in  = open(from, O_RDONLY);
   int         out = open(to, O_WRONLY | O_CREAT | O_TRUNC, 0600);
   platform_assert(0 <= in && 0 <= out, "open() failed: %s", strerror(errno));
   while (0 < num_bytes) {
      ssize_t num_read = read(in, buffer, MIN(num_bytes, sizeof(buffer)));
      platform_assert(0 < num_read, "read() failed: %s", strerror(errno));
      platform_assert(write(out, buffer, num_read) == num_read);
      num_bytes -= num_read;
   }
   close(in);
   close(out);
}

/*
 * Opening a database fails after its disk has been mounted. This must not leave
 * anything in the cache.
 */
CTEST2(splinterdb_env, test_failed_opens)
{
   init_env(&data->env, &data->cfg);
   database db, other;
   init_database(&db, &data->env, 0, 5000);
   init_database(&other, &data->env, 1, 5000);
   create_database(&other);
   load_database(&other);
   create_database(&db);
   load_database(&db);
   close_database(&db);

   // The superblock is there, but not the reference counts of the extents.
   database copy     = db;
   copy.cfg.filename = "splinterdb_env_test_copy_db";
   copy.cfg.data_cfg = &copy.data_cfg;
   copy_file(db.filename, copy.cfg.filename, IO_DEFAULT_EXTENT_SIZE);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   for (uint64 i = 0; i < 20; i++) {
      // Each of them could pin an eighth of the cache.
      ASSERT_EQUAL(EIO, splinterdb_open(&data->env, &copy.cfg, &copy.kvs));
      ASSERT_NULL(copy.kvs);
   }

   struct stat st;
   ASSERT_EQUAL(0, stat(db.filename, &st));
   copy_file(db.filename, copy.cfg.filename, st.st_size);
   open_database(&copy);
   check_all_keys(&copy);
   check_all_keys(&other);
   close_database(&copy);
   close_database(&other);
   deinit_env(&data->env);
   unlink(db.filename);
   unlink(other.filename);
   unlink(copy.cfg.filename);
}
