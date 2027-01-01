// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * splinterdb_cache_test.c --
 *
 * Tests of databases which share a cache. Those in which several processes
 * share it are in splinterdb_sharing_test.c.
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
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.
#include "../functional/random.h"

/****************************************
 * Databases
 ****************************************/

typedef struct database {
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
init_database(database *db, uint64 number, uint64 num_keys)
{
   ZERO_CONTENTS(db);
   db->number   = number;
   db->num_keys = num_keys;
   int length   = snprintf(db->filename,
                         sizeof(db->filename),
                         "splinterdb_cache_test_%lu_db",
                         number);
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
   int rc = splinterdb_create(&db->cfg, &db->kvs);
   platform_assert(rc == 0, "splinterdb_create() failed: rc=%d", rc);
}

static void
open_database(database *db)
{
   int rc = splinterdb_open(&db->cfg, &db->kvs);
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

/* Checks what is on the disk, not what is in the shared cache. */
static void
check_closed_database(database *db)
{
   db->cfg.cache      = NULL;
   db->cfg.cache_size = 64 * Mega;
   open_database(db);
   check_all_keys(db);
   close_database(db);
}

/****************************************
 * Test cases
 ****************************************/

CTEST_DATA(splinterdb_cache)
{
   splinterdb_cache_config cfg;
   splinterdb_cache       *cache;
};

CTEST_SETUP(splinterdb_cache)
{
   ASSERT_EQUAL(0, platform_register_thread());
   data->cfg = (splinterdb_cache_config){
      .cache_size = 64 * Mega,
      .use_stats  = TRUE,
   };
}

CTEST_TEARDOWN(splinterdb_cache)
{
   set_log_streams_for_tests(MSG_LEVEL_INFO);
   platform_deregister_thread();
}

static void create_cache(struct CTEST_IMPL_DATA_SNAME(splinterdb_cache) * data)
{
   ASSERT_EQUAL(0, splinterdb_cache_create(&data->cfg, &data->cache));
}

static void destroy_cache(struct CTEST_IMPL_DATA_SNAME(splinterdb_cache) * data)
{
   ASSERT_EQUAL(0, splinterdb_cache_destroy(&data->cache));
   ASSERT_NULL(data->cache);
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
static void use_databases_at_once(struct CTEST_IMPL_DATA_SNAME(splinterdb_cache)
                                  * data)
{
   enum { NUM_DATABASES = 4 };
   create_cache(data);
   database        db[NUM_DATABASES];
   platform_thread thread[NUM_DATABASES];
   for (uint64 i = 0; i < NUM_DATABASES; i++) {
      init_database(&db[i], i, 12000);
      db[i].cfg.cache                   = data->cache;
      db[i].cfg.use_shmem               = data->cfg.use_shmem && i != 0;
      db[i].cfg.num_memtable_bg_threads = i / 2;
      db[i].cfg.num_normal_bg_threads   = i / 2;
      create_database(&db[i]);
   }
   // One more has a cache of its own.
   database other;
   init_database(&other, NUM_DATABASES, 1000);
   other.cfg.cache_size = 64 * Mega;
   create_database(&other);
   load_database(&other);

   for (uint64 i = 0; i < NUM_DATABASES; i++) {
      platform_status rc = platform_thread_create(
         &thread[i], FALSE, use_database, &db[i], PROCESS_PRIVATE_HEAP_ID);
      ASSERT_TRUE(SUCCESS(rc));
   }
   // Meanwhile, open and close another one all the time.
   database small;
   init_database(&small, NUM_DATABASES + 1, 500);
   small.cfg.cache     = data->cache;
   small.cfg.use_shmem = data->cfg.use_shmem;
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
   destroy_cache(data);
   check_all_keys(&other);
   close_database(&other);

   for (uint64 i = 0; i < NUM_DATABASES; i++) {
      check_closed_database(&db[i]);
      unlink(db[i].filename);
   }
   check_closed_database(&small);
   unlink(small.filename);
   unlink(other.filename);
}

CTEST2(splinterdb_cache, test_databases_share_cache)
{
   use_databases_at_once(data);
}

CTEST2(splinterdb_cache, test_databases_share_cache_in_shared_memory)
{
   data->cfg.use_shmem = TRUE;
   use_databases_at_once(data);
}

/* The cache can hold the memtables of all its databases at once. */
CTEST2(splinterdb_cache, test_memtables_must_fit)
{
   enum { MAX_DATABASES = 10 };
   create_cache(data);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   database db[MAX_DATABASES];
   for (uint64 i = 0; i < MAX_DATABASES; i++) {
      init_database(&db[i], i, 100);
      db[i].cfg.cache             = data->cache;
      db[i].cfg.memtable_capacity = 2 * Mega;
   }

   // Alone, this one does not fit.
   db[0].cfg.memtable_capacity = 16 * Mega;
   ASSERT_EQUAL(EINVAL, splinterdb_create(&db[0].cfg, &db[0].kvs));
   db[0].cfg.memtable_capacity = 2 * Mega;

   uint64 count = 0;
   int    rc;
   while ((rc = splinterdb_create(&db[count].cfg, &db[count].kvs)) == 0) {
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
      ASSERT_EQUAL(ENOSPC, splinterdb_open(&closed->cfg, &closed->kvs));
      close_database(opened);
      open_database(closed);
   }
   for (uint64 i = 0; i < count; i++) {
      check_all_keys(&db[i]);
      close_database(&db[i]);
   }
   destroy_cache(data);
   for (uint64 i = 0; i <= count; i++) {
      check_closed_database(&db[i]);
      unlink(db[i].filename);
   }
}

CTEST2(splinterdb_cache, test_invalid_cache_config)
{
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   char long_name[2 * MAX_STRING_LENGTH];
   memset(long_name, 'x', sizeof(long_name) - 1);
   long_name[sizeof(long_name) - 1] = '\0';

   splinterdb_cache_config bad[6];
   for (uint64 i = 0; i < ARRAY_SIZE(bad); i++) {
      bad[i] = data->cfg;
   }
   bad[0].cache_size = 0;
   bad[1].cache_size += 1;
   bad[2].cache_size += IO_DEFAULT_PAGE_SIZE;
   bad[3].page_size     = 3000;
   bad[4].extent_size   = IO_DEFAULT_PAGE_SIZE / 2;
   bad[5].cache_logfile = long_name;
   for (uint64 i = 0; i < ARRAY_SIZE(bad); i++) {
      ASSERT_EQUAL(
         EINVAL, splinterdb_cache_create(&bad[i], &data->cache), "%lu", i);
      ASSERT_NULL(data->cache);
   }

   data->cfg.page_size   = IO_DEFAULT_PAGE_SIZE;
   data->cfg.extent_size = IO_DEFAULT_EXTENT_SIZE;
   create_cache(data);
   destroy_cache(data);
}

CTEST2(splinterdb_cache, test_open_databases_keep_cache)
{
   create_cache(data);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   splinterdb_cache *cache = data->cache;
   database          db;
   init_database(&db, 0, 1000);
   db.cfg.cache = cache;

   // The cache must be in shared memory if the database is.
   db.cfg.use_shmem = TRUE;
   ASSERT_EQUAL(EINVAL, splinterdb_create(&db.cfg, &db.kvs));
   db.cfg.use_shmem = FALSE;

   // The size of the shared cache counts.
   db.cfg.cache_size = 1;
   create_database(&db);
   ASSERT_EQUAL(data->cfg.cache_size,
                splinterdb_get_config(db.kvs)->cache_size);
   ASSERT_TRUE(splinterdb_get_config(db.kvs)->cache == cache);
   load_database(&db);

   ASSERT_EQUAL(EBUSY, splinterdb_cache_destroy(&data->cache));
   ASSERT_TRUE(data->cache == cache);
   check_all_keys(&db);
   close_database(&db);
   destroy_cache(data);
   check_closed_database(&db);
   unlink(db.filename);
}

/*
 * While a database is in a cache which processes can share, nobody can open it
 * again, because these can write back its pages at any time.
 */
CTEST2(splinterdb_cache, test_database_is_locked)
{
   data->cfg.use_shmem = TRUE;
   create_cache(data);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   database db;
   init_database(&db, 0, 1000);
   db.cfg.cache     = data->cache;
   db.cfg.use_shmem = TRUE;
   create_database(&db);
   load_database(&db);

   database again     = db;
   again.cfg.data_cfg = &again.data_cfg;
   again.cfg.filename = again.filename;
   ASSERT_EQUAL(EBUSY, splinterdb_open(&again.cfg, &again.kvs));
   again.cfg.cache      = NULL;
   again.cfg.cache_size = 64 * Mega;
   ASSERT_EQUAL(EBUSY, splinterdb_open(&again.cfg, &again.kvs));
   ASSERT_EQUAL(EBUSY, splinterdb_create(&again.cfg, &again.kvs));
   check_all_keys(&db);

   // The file is free as soon as the database has been closed.
   close_database(&db);
   open_database(&again);
   check_all_keys(&again);
   close_database(&again);
   open_database(&db);
   check_all_keys(&db);
   close_database(&db);
   destroy_cache(data);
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
CTEST2(splinterdb_cache, test_failed_opens)
{
   create_cache(data);
   database db, other;
   init_database(&db, 0, 5000);
   init_database(&other, 1, 5000);
   db.cfg.cache    = data->cache;
   other.cfg.cache = data->cache;
   create_database(&other);
   load_database(&other);
   create_database(&db);
   load_database(&db);
   close_database(&db);

   // The superblock is there, but not the reference counts of the extents.
   database copy     = db;
   copy.cfg.filename = "splinterdb_cache_test_copy_db";
   copy.cfg.data_cfg = &copy.data_cfg;
   copy_file(db.filename, copy.cfg.filename, IO_DEFAULT_EXTENT_SIZE);
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);
   for (uint64 i = 0; i < 20; i++) {
      // Each of them could pin an eighth of the cache.
      ASSERT_EQUAL(EIO, splinterdb_open(&copy.cfg, &copy.kvs));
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
   destroy_cache(data);
   unlink(db.filename);
   unlink(other.filename);
   unlink(copy.cfg.filename);
}
