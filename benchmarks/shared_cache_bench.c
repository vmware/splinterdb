// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * shared_cache_bench.c --
 *
 *     Compares databases which share a cache with databases which have one
 *     each. In both cases, the caches have the same size together.
 *
 *     usage: shared_cache_bench [OPTION...] PHASE...
 *
 *     A phase is OPERATION:KEYS:PERCENT, such as read:uniform:90.
 *       OPERATION  read or write (which overwrites)
 *       KEYS       uniform or zipf
 *       PERCENT    how much of the work goes to the first database. The others
 *                  get equal parts of the rest. "even" means that all databases
 *                  get equal parts.
 *     The phase reopen closes and opens each database, one after the other.
 *
 *     Each phase appends a row to the file given with --csv. All columns but
 *     the last three are the same as on the command line.
 */

#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <inttypes.h>
#include <math.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"

#define MAX_DATABASES 64
#define MAX_THREADS   64
#define KEY_SIZE      24
#define VALUE_SIZE    100

static struct {
   const char *dir, *csv, *tag;
   bool        separate, create;
   uint64_t    num_databases, num_keys, cache_mib, memtable_mib, num_threads;
   uint64_t    rep;
   double      secs, warmup_secs;
} opt = {
   .dir           = ".",
   .tag           = "",
   .num_databases = 2,
   .num_keys      = 1000000,
   .cache_mib     = 1024,
   .memtable_mib  = 24,
   .num_threads   = 4,
   .secs          = 2,
   .warmup_secs   = 1,
};

static data_config    data_cfg;
static splinterdb_env env[MAX_DATABASES]; // if they are shared, only the first
static splinterdb    *database[MAX_DATABASES];

static void
check(int rc, const char *what)
{
   if (rc != 0) {
      fprintf(stderr, "%s failed: %s\n", what, strerror(rc));
      exit(1);
   }
}

static double
now(void)
{
   struct timespec ts;
   clock_gettime(CLOCK_MONOTONIC, &ts);
   return ts.tv_sec + ts.tv_nsec / 1e9;
}

/****************************************
 * Keys
 ****************************************/

/* The finalizer of splitmix64. No two numbers have the same result. */
static uint64_t
mix(uint64_t x)
{
   x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9;
   x = (x ^ (x >> 27)) * 0x94d049bb133111eb;
   return x ^ (x >> 31);
}

static uint64_t
next_random(uint64_t *state)
{
   *state += 0x9e3779b97f4a7c15;
   return mix(*state);
}

static double
next_unit(uint64_t *state)
{
   return (next_random(state) >> 11) * 0x1p-53;
}

/* The same Zipf distribution as in YCSB. The key 0 is the most frequent one. */
typedef struct {
   double theta, zeta_n, zeta_2, alpha, eta;
} zipf_distribution;

static zipf_distribution zipf;

static void
zipf_init(uint64_t n)
{
   zipf.theta = 0.99;
   for (uint64_t i = 1; i <= n; i++) {
      zipf.zeta_n += pow(i, -zipf.theta);
   }
   zipf.zeta_2 = 1 + pow(0.5, zipf.theta);
   zipf.alpha  = 1 / (1 - zipf.theta);
   zipf.eta =
      (1 - pow(2.0 / n, 1 - zipf.theta)) / (1 - zipf.zeta_2 / zipf.zeta_n);
}

static uint64_t
zipf_next(uint64_t n, uint64_t *state)
{
   double u = next_unit(state);
   if (u * zipf.zeta_n < 1) {
      return 0;
   }
   if (u * zipf.zeta_n < zipf.zeta_2) {
      return 1;
   }
   uint64_t i = n * pow(zipf.eta * u - zipf.eta + 1, zipf.alpha);
   return i < n ? i : n - 1;
}

/* The order of the keys in the database is random. */
static void
make_key(uint64_t number, char key[KEY_SIZE])
{
   uint64_t mixed = __builtin_bswap64(mix(number));
   memcpy(key, &mixed, sizeof(mixed));
   memcpy(key + 8, &number, sizeof(number));
   memset(key + 16, 'k', KEY_SIZE - 16);
}

static void
insert(uint64_t db, uint64_t number, uint64_t version)
{
   char key[KEY_SIZE], value[VALUE_SIZE];
   make_key(number, key);
   memset(value, 'v', sizeof(value));
   memcpy(value, &number, sizeof(number));
   memcpy(value + 8, &db, sizeof(db));
   memcpy(value + 16, &version, sizeof(version));
   check(splinterdb_insert(database[db],
                           slice_create(sizeof(key), key),
                           message_create(sizeof(value), value),
                           NULL),
         "splinterdb_insert");
}

static void
lookup(splinterdb_lookup_result *result, uint64_t db, uint64_t number)
{
   char key[KEY_SIZE];
   make_key(number, key);
   check(
      splinterdb_lookup(database[db], slice_create(sizeof(key), key), result),
      "splinterdb_lookup");
   slice    value;
   uint64_t found[2] = {UINT64_MAX, UINT64_MAX};
   if (splinterdb_lookup_found(result)) {
      check(splinterdb_lookup_result_value(result, &value),
            "splinterdb_lookup_result_value");
      memcpy(found, slice_data(value), sizeof(found));
   }
   if (found[0] != number || found[1] != db) {
      fprintf(
         stderr, "database %" PRIu64 " lacks key %" PRIu64 "\n", db, number);
      exit(1);
   }
}

/****************************************
 * Databases
 ****************************************/

static void
init_env(splinterdb_env *new_env, uint64_t cache_size)
{
   splinterdb_env_config cfg = {.cache_size = cache_size};
   check(splinterdb_env_init(new_env, &cfg), "splinterdb_env_init");
}

static void
deinit_env(splinterdb_env *old_env)
{
   check(splinterdb_env_deinit(old_env), "splinterdb_env_deinit");
}

static void
open_database(uint64_t i, bool create)
{
   char filename[1000];
   snprintf(
      filename, sizeof(filename), "%s/shared_cache_bench_%lu.db", opt.dir, i);
   splinterdb_config cfg = {
      .filename                = filename,
      .disk_size               = (64 + (opt.num_keys >> 20) * 2) << 30,
      .data_cfg                = &data_cfg,
      .io_flags                = O_RDWR | O_CREAT | O_DIRECT,
      .io_perms                = 0600,
      .memtable_capacity       = opt.memtable_mib << 20,
      .num_memtable_bg_threads = 1,
      .num_normal_bg_threads   = 2,
      .queue_scale_percent     = 100,
   };
   if (create) {
      unlink(filename);
   }
   if (opt.separate) {
      init_env(&env[i], (opt.cache_mib << 20) / opt.num_databases);
   }
   check((create ? splinterdb_create : splinterdb_open)(
            &env[opt.separate ? i : 0], &cfg, &database[i]),
         "opening a database");
}

static void
close_database(uint64_t i)
{
   check(splinterdb_close(&database[i], false), "splinterdb_close");
   if (opt.separate) {
      deinit_env(&env[i]);
   }
}

/****************************************
 * Phases
 ****************************************/

typedef struct {
   bool     is_write, is_zipf, is_even;
   uint64_t percent;
} phase;

typedef enum { WARMUP, MEASURE, STOP } state_type;

typedef struct {
   pthread_t         thread;
   const phase      *phase;
   _Atomic uint64_t *state;
   uint64_t          seed;
   uint64_t          count; // of operations while we measured
} worker;

static void *
work(void *arg)
{
   worker      *w   = arg;
   const phase *ph  = w->phase;
   uint64_t     rng = mix(w->seed), state;

   splinterdb_lookup_result results[MAX_DATABASES];
   for (uint64_t i = 0; i < opt.num_databases; i++) {
      splinterdb_lookup_result_init(database[i], &results[i]);
   }
   while ((state = atomic_load_explicit(w->state, memory_order_relaxed))
          != STOP)
   {
      uint64_t db = 0;
      if (ph->is_even) {
         db = next_random(&rng) % opt.num_databases;
      } else if (ph->percent <= next_random(&rng) % 100) {
         db = 1 + next_random(&rng) % (opt.num_databases - 1);
      }
      uint64_t number = ph->is_zipf ? zipf_next(opt.num_keys, &rng)
                                    : next_random(&rng) % opt.num_keys;
      if (ph->is_write) {
         insert(db, number, rng);
      } else {
         lookup(&results[db], db, number);
      }
      w->count += state == MEASURE;
   }
   for (uint64_t i = 0; i < opt.num_databases; i++) {
      splinterdb_lookup_result_deinit(&results[i]);
   }
   return NULL;
}

static void *
load(void *arg)
{
   worker *w = arg;
   for (uint64_t i = w->seed; i < opt.num_keys; i += opt.num_threads) {
      for (uint64_t db = 0; db < opt.num_databases; db++) {
         insert(db, i, 0);
      }
   }
   return NULL;
}

static uint64_t
bytes_read(void)
{
   char     name[64];
   uint64_t value, result = 0;
   FILE    *f = fopen("/proc/self/io", "r");
   while (f != NULL && fscanf(f, "%63s %" SCNu64, name, &value) == 2) {
      if (strcmp(name, "read_bytes:") == 0) {
         result = value;
      }
   }
   if (f != NULL) {
      fclose(f);
   }
   return result;
}

static void
sleep_for(double secs)
{
   struct timespec ts = {.tv_sec = secs, .tv_nsec = (secs - floor(secs)) * 1e9};
   nanosleep(&ts, NULL);
}

static void
report(const char *name, double value, double reads_per_op, double ms)
{
   const char *mode = opt.separate ? "separate" : "shared";
   printf("%-9s %2lu x %lu keys, %lu MiB, %lu threads, %-22s %12.0f/s %8.3f "
          "reads/op %10.3f ms\n",
          mode,
          opt.num_databases,
          opt.num_keys,
          opt.cache_mib,
          opt.num_threads,
          name,
          value,
          reads_per_op,
          ms);
   fflush(stdout);
   if (opt.csv == NULL) {
      return;
   }
   FILE *f = fopen(opt.csv, "a");
   if (f == NULL) {
      check(errno, "opening the CSV file");
   }
   if (ftell(f) == 0) {
      fprintf(f,
              "tag,mode,databases,keys,cache_mib,threads,rep,phase,ops_s,"
              "reads_op,ms\n");
   }
   fprintf(f,
           "%s,%s,%lu,%lu,%lu,%lu,%lu,%s,%.1f,%.5f,%.4f\n",
           opt.tag,
           mode,
           opt.num_databases,
           opt.num_keys,
           opt.cache_mib,
           opt.num_threads,
           opt.rep,
           name,
           value,
           reads_per_op,
           ms);
   fclose(f);
}

static void
run_phase(const char *name)
{
   char  operation[16], keys[16], share[16];
   phase ph;
   if (strcmp(name, "reopen") == 0) {
      double close_secs = 0, open_secs = 0;
      for (uint64_t i = 0; i < opt.num_databases; i++) {
         double start = now();
         close_database(i);
         double closed = now();
         open_database(i, false);
         close_secs += closed - start;
         open_secs += now() - closed;
      }
      report("close", 0, 0, 1e3 * close_secs / opt.num_databases);
      report("open", 0, 0, 1e3 * open_secs / opt.num_databases);
      return;
   }
   bool is_valid =
      sscanf(name, "%15[a-z]:%15[a-z]:%15s", operation, keys, share) == 3;
   ph.is_even = is_valid && strcmp(share, "even") == 0;
   ph.percent = is_valid ? strtoull(share, NULL, 10) : 0;
   if (!is_valid
       || (opt.num_databases == 1 && !ph.is_even && ph.percent != 100))
   {
      fprintf(stderr, "invalid phase %s\n", name);
      exit(1);
   }
   ph.is_write = strcmp(operation, "write") == 0;
   ph.is_zipf  = strcmp(keys, "zipf") == 0;

   static worker    workers[MAX_THREADS];
   _Atomic uint64_t state = WARMUP;
   for (uint64_t i = 0; i < opt.num_threads; i++) {
      workers[i] = (worker){
         .phase = &ph, .state = &state, .seed = 1000 * opt.rep + i + 1};
      check(pthread_create(&workers[i].thread, NULL, work, &workers[i]),
            "pthread_create");
   }
   sleep_for(opt.warmup_secs);
   uint64_t read_before = bytes_read();
   double   start       = now();
   state                = MEASURE;
   sleep_for(opt.secs);
   state          = STOP;
   double   secs  = now() - start;
   uint64_t read  = bytes_read() - read_before;
   uint64_t count = 0;
   for (uint64_t i = 0; i < opt.num_threads; i++) {
      check(pthread_join(workers[i].thread, NULL), "pthread_join");
      count += workers[i].count;
   }
   report(name, count / secs, read / 4096.0 / count, 0);
}

int
main(int argc, char **argv)
{
   static const struct option options[] = {
      {"dir", required_argument, NULL, 'd'},
      {"csv", required_argument, NULL, 'o'},
      {"tag", required_argument, NULL, 'g'},
      {"databases", required_argument, NULL, 'n'},
      {"keys", required_argument, NULL, 'k'},
      {"cache-mib", required_argument, NULL, 'm'},
      {"memtable-mib", required_argument, NULL, 'b'},
      {"threads", required_argument, NULL, 't'},
      {"rep", required_argument, NULL, 'r'},
      {"secs", required_argument, NULL, 's'},
      {"warmup", required_argument, NULL, 'w'},
      {"separate", no_argument, NULL, 'p'},
      {"create", no_argument, NULL, 'c'},
      {NULL, 0, NULL, 0},
   };
   int c;
   while ((c = getopt_long(argc, argv, "", options, NULL)) != -1) {
      switch (c) {
         case 'd':
            opt.dir = optarg;
            break;
         case 'o':
            opt.csv = optarg;
            break;
         case 'g':
            opt.tag = optarg;
            break;
         case 'n':
            opt.num_databases = strtoull(optarg, NULL, 0);
            break;
         case 'k':
            opt.num_keys = strtoull(optarg, NULL, 0);
            break;
         case 'm':
            opt.cache_mib = strtoull(optarg, NULL, 0);
            break;
         case 'b':
            opt.memtable_mib = strtoull(optarg, NULL, 0);
            break;
         case 't':
            opt.num_threads = strtoull(optarg, NULL, 0);
            break;
         case 'r':
            opt.rep = strtoull(optarg, NULL, 0);
            break;
         case 's':
            opt.secs = strtod(optarg, NULL);
            break;
         case 'w':
            opt.warmup_secs = strtod(optarg, NULL);
            break;
         case 'p':
            opt.separate = true;
            break;
         case 'c':
            opt.create = true;
            break;
         default:
            return 1;
      }
   }
   if (opt.num_databases == 0 || MAX_DATABASES < opt.num_databases
       || opt.num_threads == 0 || MAX_THREADS < opt.num_threads)
   {
      fprintf(stderr, "too many databases or threads, or none\n");
      return 1;
   }

   default_data_config_init(&data_cfg);
   zipf_init(opt.num_keys);
   if (!opt.separate) {
      init_env(&env[0], opt.cache_mib << 20);
   }
   for (uint64_t i = 0; i < opt.num_databases; i++) {
      open_database(i, opt.create);
   }
   if (opt.create) {
      static worker loaders[MAX_THREADS];
      double        start = now();
      for (uint64_t i = 0; i < opt.num_threads; i++) {
         loaders[i].seed = i;
         check(pthread_create(&loaders[i].thread, NULL, load, &loaders[i]),
               "pthread_create");
      }
      for (uint64_t i = 0; i < opt.num_threads; i++) {
         check(pthread_join(loaders[i].thread, NULL), "pthread_join");
      }
      report("load", opt.num_databases * opt.num_keys / (now() - start), 0, 0);
   }
   for (int i = optind; i < argc; i++) {
      run_phase(argv[i]);
   }
   for (uint64_t i = 0; i < opt.num_databases; i++) {
      close_database(i);
   }
   if (!opt.separate) {
      deinit_env(&env[0]);
   }
   return 0;
}
