// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0
// Untimed checks for insert_benchmark's 16-byte keys/values and closed-loop
// IDs.
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "splinterdb/default_data_config.h"
#include "splinterdb/splinterdb.h"

static uint64_t
mix(uint64_t x)
{
   x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
   x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
   return x ^ (x >> 31);
}

static uint64_t
unmix(uint64_t x)
{
   x ^= (x >> 31) ^ (x >> 62);
   x *= UINT64_C(0x319642b2d24d8ec3);
   x ^= (x >> 27) ^ (x >> 54);
   x *= UINT64_C(0x96de1b173f119089);
   return x ^ (x >> 30) ^ (x >> 60);
}

static void
make_key(uint64_t seed, uint64_t id, unsigned char key[16])
{
   uint64_t x = mix(id + seed);
   for (unsigned i = 0; i < 16; i++) {
      key[i] = x >> (56 - 8 * (i % 8));
   }
}

static bool
value_ok(slice value)
{
   const unsigned char *p = slice_data(value);
   if (slice_length(value) != 16) {
      return false;
   }
   for (unsigned i = 0; i < 16; i++) {
      if (p[i] != 'v') {
         return false;
      }
   }
   return true;
}

int
main(int argc, char **argv)
{
   if (argc < 9) {
      fprintf(stderr,
              "usage: verify_insert DB CACHE_MIB DISK_GIB SEED THREADS LOG "
              "FULL COUNT...\n");
      return 2;
   }
   uint64_t threads = strtoull(argv[5], NULL, 10);
   if (threads == 0 || threads > (uint64_t)argc || argc != 8 + threads) {
      return 2;
   }
   uint64_t *counts = calloc(threads, sizeof(*counts));
   uint64_t *seen   = calloc(threads, sizeof(*seen));
   if (counts == NULL || seen == NULL) {
      return 2;
   }
   uint64_t total = 0;
   for (uint64_t i = 0; i < threads; i++) {
      counts[i] = strtoull(argv[8 + i], NULL, 10);
      total += counts[i];
   }
   uint64_t    seed = strtoull(argv[4], NULL, 10);
   data_config dc;
   default_data_config_init(&dc);
   splinterdb_config cfg = {
      .filename                  = argv[1],
      .disk_size                 = strtoull(argv[3], NULL, 10) << 30,
      .data_cfg                  = &dc,
      .io_flags                  = O_RDWR,
      .use_log                   = atoi(argv[6]),
      .num_memtable_bg_threads   = 1,
      .num_normal_bg_threads     = 4,
      .memtable_capacity         = 24 << 20,
      .checkpoint_log_size_bytes = UINT64_MAX,
   };
   uint64_t    cache_size = strtoull(argv[2], NULL, 10) << 20;
   splinterdb *db         = NULL;
   // Versions which do not have environments are checked with this, too.
#ifdef SPLINTERDB_ENV_BUFSIZE
   splinterdb_env        env;
   splinterdb_env_config env_cfg = {.cache_size = cache_size};
   int                   rc      = splinterdb_env_init(&env, &env_cfg);
   if (rc == 0) {
      rc = splinterdb_open(&env, &cfg, &db);
   }
#else
   cfg.cache_size = cache_size;
   int rc         = splinterdb_open(&cfg, &db);
#endif
   if (rc != 0) {
      fprintf(stderr, "open failed: %d\n", rc);
      return 1;
   }
   splinterdb_lookup_result result;
   splinterdb_lookup_result_init(db, &result);
   uint64_t checked = 0;
   for (uint64_t worker = 0; worker < threads; worker++) {
      for (uint64_t sample = 0; sample < 1027; sample++) {
         bool     expected = counts[worker] != 0 && sample != 1026;
         uint64_t offset   = counts[worker];
         if (expected) {
            offset = sample == 0 ? 0
                     : sample == 1
                        ? counts[worker] - 1
                        : mix(sample + worker * 1009) % counts[worker];
         }
         unsigned char key[16];
         make_key(seed, offset * threads + worker, key);
         rc = splinterdb_lookup(db, slice_create(sizeof(key), key), &result);
         bool  found = splinterdb_lookup_found(&result);
         slice value = NULL_SLICE;
         if (rc == 0 && found) {
            rc = splinterdb_lookup_result_value(&result, &value);
         }
         if (rc != 0 || found != expected || (found && !value_ok(value))) {
            fprintf(stderr,
                    "lookup mismatch worker=%" PRIu64 " offset=%" PRIu64
                    " rc=%d found=%d expected=%d\n",
                    worker,
                    offset,
                    rc,
                    found,
                    expected);
            return 1;
         }
         checked++;
      }
   }
   splinterdb_lookup_result_deinit(&result);
   uint64_t scanned = 0;
   if (atoi(argv[7])) {
      splinterdb_iterator *it = NULL;
      rc                      = splinterdb_iterator_init(db, &it);
      if (rc != 0) {
         return 1;
      }
      unsigned char previous[16];
      while (splinterdb_iterator_valid(it)) {
         slice key, value;
         splinterdb_iterator_get_current(it, &key, &value);
         const unsigned char *bytes = slice_data(key);
         if (slice_length(key) != 16 || memcmp(bytes, bytes + 8, 8)
             || !value_ok(value)
             || (scanned && memcmp(previous, bytes, 16) >= 0))
         {
            fprintf(stderr, "scan key/value/order mismatch\n");
            return 1;
         }
         memcpy(previous, bytes, 16);
         uint64_t encoded = 0;
         for (unsigned i = 0; i < 8; i++) {
            encoded = (encoded << 8) | bytes[i];
         }
         uint64_t id     = unmix(encoded) - seed;
         uint64_t worker = id % threads;
         if (id / threads >= counts[worker]) {
            fprintf(stderr, "unexpected id=%" PRIu64 "\n", id);
            return 1;
         }
         seen[worker]++;
         scanned++;
         splinterdb_iterator_next(it);
      }
      rc = splinterdb_iterator_status(it);
      splinterdb_iterator_deinit(it);
      if (rc != 0 || scanned != total) {
         fprintf(stderr,
                 "scan status=%d actual=%" PRIu64 " expected=%" PRIu64 "\n",
                 rc,
                 scanned,
                 total);
         return 1;
      }
      for (uint64_t i = 0; i < threads; i++) {
         if (seen[i] != counts[i]) {
            return 1;
         }
      }
   }
   rc = splinterdb_close(&db, false);
#ifdef SPLINTERDB_ENV_BUFSIZE
   if (rc == 0) {
      rc = splinterdb_env_deinit(&env);
   }
#endif
   printf("{\"ok\":%s,\"expected_records\":%" PRIu64
          ",\"sample_checks\":%" PRIu64 ",\"full_scan_records\":%" PRIu64 "}\n",
          rc == 0 ? "true" : "false",
          total,
          checked,
          scanned);
   free(counts);
   free(seen);
   return rc == 0 ? 0 : 1;
}
