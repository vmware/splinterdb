// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * cache_get_bench.c --
 *
 *     Measures the CPU cost of finding resident pages in the cache, and of
 *     adding and removing pages. It does no I/O while it measures.
 *
 *     The same source builds against versions of the cache with different maps
 *     from disk addresses to cache entries, and against those which can hold
 *     the pages of only one disk.
 *
 *     The cache is filled with hot pages, which the benchmark reads, and cold
 *     pages, which only occupy space. --layout says where the pages are on
 *     disk:
 *
 *     dense    all in one contiguous region
 *     extents  whole extents, scattered over the disk
 *     pages    single pages, scattered over the disk
 *
 *     Modes:
 *
 *     chain     each page holds the address of the next one to read
 *     handover  as chain, but get the next page before releasing this one,
 *               like a descent of a tree
 *     random    the addresses are known in advance
 *     scan      hot pages in address order
 *     mutate    discard an extent of cold pages and allocate them again
 */

#ifndef _GNU_SOURCE
#   define _GNU_SOURCE
#endif
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <linux/perf_event.h>
#include <pthread.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include "clockcache.h"
#include "rc_allocator.h"
#include "platform_threads.h"

#define PAGE_BYTES       4096ULL
#define EXTENT_BYTES     (128 * 1024ULL)
#define PAGES_PER_EXTENT (EXTENT_BYTES / PAGE_BYTES)
#define MAX_CPUS         64

/*
 *-----------------------------------------------------------------------------
 * Performance counters
 *-----------------------------------------------------------------------------
 */

static const struct {
   const char *name;
   uint64      config;
} counter_defs[] = {
   // These codes are the same on Skylake and on Alder Lake's P-cores
   {"cycles", 0x003c},
   {"instructions", 0x00c0},
   {"branch_misses", 0x00c5},
   {"l1_misses", 0x08d1},
   {"l2_misses", 0x10d1},
   {"l3_misses", 0x20d1},
};
#define NUM_COUNTERS (sizeof(counter_defs) / sizeof(counter_defs[0]))

static int core_pmu_type = PERF_TYPE_RAW;

static void
find_core_pmu(void)
{
   FILE *f = fopen("/sys/bus/event_source/devices/cpu_core/type", "r");
   if (f != NULL) {
      if (fscanf(f, "%d", &core_pmu_type) != 1) {
         core_pmu_type = PERF_TYPE_RAW;
      }
      fclose(f);
   }
}

static int
open_counters(void)
{
   int leader = -1;
   for (uint64 i = 0; i < NUM_COUNTERS; i++) {
      struct perf_event_attr attr = {
         .type           = core_pmu_type,
         .size           = sizeof(attr),
         .config         = counter_defs[i].config,
         .read_format    = PERF_FORMAT_GROUP,
         .disabled       = leader == -1,
         .exclude_kernel = 1,
         .exclude_hv     = 1,
      };
      int fd = syscall(SYS_perf_event_open, &attr, 0, -1, leader, 0);
      if (fd < 0) {
         static bool32 warned = FALSE;
         if (!warned) {
            warned = TRUE;
            fprintf(stderr,
                    "no performance counters: perf_event_open(%s): %s\n",
                    counter_defs[i].name,
                    strerror(errno));
         }
         return -1;
      }
      if (leader == -1) {
         leader = fd;
      }
   }
   return leader;
}

/*
 *-----------------------------------------------------------------------------
 * A cache for one disk
 *-----------------------------------------------------------------------------
 */

#ifdef CC_MAX_DISKS

typedef struct {
   clockcache_disk disk; // first, so that one can cast this to cache
   clockcache      clock;
} bench_cache;

static platform_status
bench_cache_init(bench_cache       *cc,
                 clockcache_config *cfg,
                 uint64             capacity,
                 io_config         *io_cfg,
                 io_handle         *io,
                 allocator         *al,
                 platform_heap_id   hid)
{
   clockcache_config_init(
      cfg, io_cfg->page_size, io_cfg->extent_size, capacity, NULL, FALSE);
   platform_status rc = clockcache_init(
      &cc->clock, cfg, "cache_get_bench", hid, platform_get_module_id());
   return SUCCESS(rc)
             ? clockcache_mount(&cc->disk, &cc->clock, io, al, capacity)
             : rc;
}

/* Not declared in clockcache.h */
void
clockcache_try_page_discard(clockcache_disk *disk,
                            uint64           key,
                            bool32           is_unmounting);

static void
discard_page(bench_cache *cc, uint64 addr)
{
   clockcache_try_page_discard(
      &cc->disk, cc->disk.key_base | (addr / CACHE_KEY_UNIT), FALSE);
}

#else // A cache holds the pages of only one disk.

typedef struct {
   clockcache clock;
} bench_cache;

static platform_status
bench_cache_init(bench_cache       *cc,
                 clockcache_config *cfg,
                 uint64             capacity,
                 io_config         *io_cfg,
                 io_handle         *io,
                 allocator         *al,
                 platform_heap_id   hid)
{
   clockcache_config_init(cfg, io_cfg, capacity, NULL, FALSE);
   return clockcache_init(&cc->clock,
                          cfg,
                          io,
                          al,
                          "cache_get_bench",
                          hid,
                          platform_get_module_id());
}

/* Not declared in clockcache.h */
void
clockcache_try_page_discard(clockcache *cc, uint64 addr);

static void
discard_page(bench_cache *cc, uint64 addr)
{
   clockcache_try_page_discard(&cc->clock, addr);
}

#endif

/*
 *-----------------------------------------------------------------------------
 * Setup
 *-----------------------------------------------------------------------------
 */

typedef enum { DENSE, EXTENTS, PAGES } layout_type;
typedef enum { CHAIN, HANDOVER, RANDOM, SCAN, MUTATE, NUM_MODES } mode_type;
static const char *layout_names[] = {"dense", "extents", "pages"};
static const char *mode_names[]   = {"chain",
                                     "handover",
                                     "random",
                                     "scan",
                                     "mutate"};

typedef struct {
   const char *file;
   const char *label;
   uint64      cache_mib;
   uint64      disk_ratio;
   layout_type layout;
   uint64      hot_percent;
   uint64      fill_percent;
   uint64      churn_percent; // of the pages
   uint64      modes;         // bitmap
   uint64      ops;
   uint64      reps;
   uint64      seed;
   uint32      num_threads[16];
   uint32      num_thread_counts;
   uint32      cpus[MAX_CPUS];
   uint32      num_cpus;
} options;

typedef struct {
   options           opt;
   bench_cache       cc;
   rc_allocator      al;
   uint64           *hot; // addresses, in the order of the chain
   uint64           *sorted_hot;
   uint64            num_hot;
   uint64           *cold_extents;
   uint64            num_cold_extents;
   pthread_barrier_t barrier;
   mode_type         mode;
   uint32            threads;
} benchmark;

static uint64
nanos(void)
{
   struct timespec ts;
   clock_gettime(CLOCK_MONOTONIC, &ts);
   return (uint64)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static void
check(platform_status rc, const char *what)
{
   if (!SUCCESS(rc)) {
      fprintf(stderr, "%s: %s\n", what, platform_status_to_string(rc));
      exit(1);
   }
}

static uint64
next_random(uint64 *state)
{
   uint64 x = (*state += 0x9e3779b97f4a7c15ULL);
   x        = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
   x        = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
   return x ^ (x >> 31);
}

static void
shuffle(uint64 *array, uint64 num, uint64 *rng)
{
   for (uint64 i = num; i > 1; i--) {
      uint64 j     = next_random(rng) % i;
      uint64 saved = array[i - 1];
      array[i - 1] = array[j];
      array[j]     = saved;
   }
}

static int
compare_uint64(const void *a, const void *b)
{
   uint64 x = *(const uint64 *)a, y = *(const uint64 *)b;
   return x < y ? -1 : x > y;
}

/* The page is pinned, so it stays until it is discarded. */
static void
make_page(cache *cc, uint64 addr)
{
   page_handle page;
   cache_alloc(cc, addr, PAGE_TYPE_MISC, &page);
   memset(page_handle_data(&page), 0, PAGE_BYTES);
   cache_pin(cc, &page);
   cache_unlock(cc, &page);
   cache_unclaim(cc, &page);
   cache_unget(cc, &page);
}

/*
 * Fill the cache, and then replace every page several times on average. That
 * matters because the place which the map finds for a page depends on what else
 * is in the cache at that moment.
 */
static void
setup_pages(benchmark *b)
{
   const options *opt       = &b->opt;
   uint64         capacity  = b->cc.clock.cfg->page_capacity;
   uint64         rng       = opt->seed;
   uint64         num_pages = capacity * opt->fill_percent / 100;
   // Leave a few batches free.
   num_pages = MIN(num_pages, capacity - 1024);
   num_pages = num_pages / PAGES_PER_EXTENT * PAGES_PER_EXTENT;

   uint64 num_extents   = num_pages / PAGES_PER_EXTENT;
   uint64 num_allocated = opt->layout == DENSE
                             ? num_extents
                             : b->al.cfg->extent_capacity * 95 / 100;
   if (num_allocated < num_extents) {
      fprintf(stderr, "the disk is too small\n");
      exit(1);
   }

   // A unit is what comes and goes together. The first ones are resident.
   uint64  unit_pages   = opt->layout == PAGES ? 1 : PAGES_PER_EXTENT;
   uint64  num_units    = num_allocated * PAGES_PER_EXTENT / unit_pages;
   uint64  num_resident = num_pages / unit_pages;
   uint64 *units        = calloc(num_units, sizeof(uint64));
   for (uint64 i = 0; i < num_allocated; i++) {
      uint64 extent;
      check(allocator_alloc((allocator *)&b->al, &extent, PAGE_TYPE_MISC),
            "allocator_alloc");
      for (uint64 j = 0; j < num_units / num_allocated; j++) {
         units[i * (num_units / num_allocated) + j] = extent + j * PAGE_BYTES;
      }
   }
   shuffle(units, num_units, &rng);
   for (uint64 i = 0; i < num_resident; i++) {
      for (uint64 p = 0; p < unit_pages; p++) {
         make_page((cache *)&b->cc, units[i] + p * PAGE_BYTES);
      }
   }
   for (uint64 n = 0; n < num_resident * opt->churn_percent / 100; n++) {
      uint64 i = next_random(&rng) % num_resident;
      for (uint64 p = 0; p < unit_pages; p++) {
         discard_page(&b->cc, units[i] + p * PAGE_BYTES);
      }
      if (num_units > num_resident) {
         uint64 j =
            num_resident + next_random(&rng) % (num_units - num_resident);
         uint64 saved = units[i];
         units[i]     = units[j];
         units[j]     = saved;
      }
      for (uint64 p = 0; p < unit_pages; p++) {
         make_page((cache *)&b->cc, units[i] + p * PAGE_BYTES);
      }
   }

   // Choose the hot pages, and link them in random order.
   shuffle(units, num_resident, &rng);
   uint64 num_hot  = num_resident * opt->hot_percent / 100;
   b->num_hot      = num_hot * unit_pages;
   b->hot          = calloc(b->num_hot, sizeof(uint64));
   b->sorted_hot   = calloc(b->num_hot, sizeof(uint64));
   b->cold_extents = units + num_hot;
   if (unit_pages == PAGES_PER_EXTENT) {
      b->num_cold_extents = num_resident - num_hot;
   }
   for (uint64 i = 0; i < b->num_hot; i++) {
      b->hot[i] = units[i / unit_pages] + i % unit_pages * PAGE_BYTES;
   }
   memcpy(b->sorted_hot, b->hot, b->num_hot * sizeof(uint64));
   qsort(b->sorted_hot, b->num_hot, sizeof(uint64), compare_uint64);
   shuffle(b->hot, b->num_hot, &rng);
   for (uint64 i = 0; i < b->num_hot; i++) {
      page_handle page;
      check(cache_get((cache *)&b->cc, b->hot[i], TRUE, PAGE_TYPE_MISC, &page),
            "cache_get");
      *(uint64 *)page_handle_data(&page) = b->hot[(i + 1) % b->num_hot];
      cache_unget((cache *)&b->cc, &page);
   }
   cache_flush((cache *)&b->cc);
}

/*
 *-----------------------------------------------------------------------------
 * Measurement
 *-----------------------------------------------------------------------------
 */

typedef struct {
   benchmark *b;
   uint32     index;
   uint64     ops;
   uint64     start_ns;
   uint64     end_ns;
   uint64     checksum;
   uint64     counters[NUM_COUNTERS];
} worker;

static inline uint64
get_and_read(cache *cc, uint64 addr, page_handle *page)
{
   platform_status rc = cache_get(cc, addr, TRUE, PAGE_TYPE_MISC, page);
   if (UNLIKELY(!SUCCESS(rc))) {
      check(rc, "cache_get");
   }
   return *(const uint64 *)page_handle_data(page);
}

static uint64
run_chain(benchmark *b, uint64 start, uint64 ops)
{
   cache *cc   = (cache *)&b->cc;
   uint64 addr = b->hot[start % b->num_hot];
   for (uint64 i = 0; i < ops; i++) {
      page_handle page;
      addr = get_and_read(cc, addr, &page);
      cache_unget(cc, &page);
   }
   return addr;
}

static uint64
run_handover(benchmark *b, uint64 start, uint64 ops)
{
   cache      *cc = (cache *)&b->cc;
   page_handle pages[2];
   uint64      addr = get_and_read(cc, b->hot[start % b->num_hot], &pages[1]);
   for (uint64 i = 0; i < ops; i++) {
      addr = get_and_read(cc, addr, &pages[i % 2]);
      cache_unget(cc, &pages[(i + 1) % 2]);
   }
   cache_unget(cc, &pages[(ops + 1) % 2]);
   return addr;
}

static uint64
run_array(benchmark *b, const uint64 *addrs, uint64 start, uint64 ops)
{
   cache *cc  = (cache *)&b->cc;
   uint64 sum = 0;
   uint64 n   = start % b->num_hot;
   for (uint64 i = 0; i < ops; i++) {
      page_handle page;
      sum += get_and_read(cc, addrs[n], &page);
      cache_unget(cc, &page);
      n = n + 1 == b->num_hot ? 0 : n + 1;
   }
   return sum;
}

static uint64
run_mutate(benchmark *b, uint32 thread, uint64 ops)
{
   cache     *cc  = (cache *)&b->cc;
   allocator *al  = (allocator *)&b->al;
   uint64     rng = b->opt.seed + 1000 + thread;
   // Each thread has its own extents.
   uint64 num   = b->num_cold_extents / b->threads;
   uint64 first = num * thread;
   uint64 done  = 0;
   while (done < ops) {
      uint64 *extent = &b->cold_extents[first + next_random(&rng) % num];
      uint64  addr   = *extent;
      platform_assert(allocator_dec_ref(al, addr, PAGE_TYPE_MISC)
                      == AL_NO_REFS);
      cache_extent_discard(cc, addr, PAGE_TYPE_MISC);
      platform_assert(allocator_dec_ref(al, addr, PAGE_TYPE_MISC) == AL_FREE);
      check(allocator_alloc(al, &addr, PAGE_TYPE_MISC), "allocator_alloc");
      *extent = addr;
      for (uint64 p = 0; p < PAGES_PER_EXTENT; p++) {
         page_handle page;
         cache_alloc(cc, addr + p * PAGE_BYTES, PAGE_TYPE_MISC, &page);
         *(uint64 *)page_handle_data(&page) = addr;
         cache_pin(cc, &page);
         cache_unlock(cc, &page);
         cache_unclaim(cc, &page);
         cache_unget(cc, &page);
      }
      done += PAGES_PER_EXTENT;
   }
   return done;
}

static void *
run_worker(void *arg)
{
   worker    *w = arg;
   benchmark *b = w->b;
   cpu_set_t  cpus;
   CPU_ZERO(&cpus);
   CPU_SET(b->opt.cpus[w->index % b->opt.num_cpus], &cpus);
   platform_assert(pthread_setaffinity_np(pthread_self(), sizeof(cpus), &cpus)
                   == 0);
   platform_assert(platform_register_thread() == 0);
   int    counters = open_counters();
   uint64 start    = w->index * (b->num_hot / b->threads);
   uint64 warmup   = MIN(w->ops / 4, 2 * b->num_hot / b->threads);

   for (uint32 phase = 0; phase < 2; phase++) {
      uint64 ops = phase == 0 ? warmup : w->ops;
      pthread_barrier_wait(&b->barrier);
      if (phase == 1) {
         w->start_ns = nanos();
         if (counters >= 0) {
            ioctl(counters, PERF_EVENT_IOC_RESET, PERF_IOC_FLAG_GROUP);
            ioctl(counters, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP);
         }
      }
      switch (b->mode) {
         case CHAIN:
            w->checksum += run_chain(b, start, ops);
            break;
         case HANDOVER:
            w->checksum += run_handover(b, start, ops);
            break;
         case RANDOM:
            w->checksum += run_array(b, b->hot, start, ops);
            break;
         case SCAN:
            w->checksum += run_array(b, b->sorted_hot, start, ops);
            break;
         case MUTATE:
            w->checksum += run_mutate(b, w->index, ops);
            break;
         default:
            platform_assert(0);
      }
   }
   if (counters >= 0) {
      ioctl(counters, PERF_EVENT_IOC_DISABLE, PERF_IOC_FLAG_GROUP);
   }
   w->end_ns = nanos();
   if (counters >= 0) {
      struct {
         uint64 num;
         uint64 values[NUM_COUNTERS];
      } sample;
      platform_assert(read(counters, &sample, sizeof(sample))
                      == sizeof(sample));
      memcpy(w->counters, sample.values, sizeof(w->counters));
      close(counters);
   }
   platform_deregister_thread();
   return NULL;
}

static void
run_phase(benchmark *b, uint64 rep)
{
   worker    workers[MAX_CPUS] = {0};
   pthread_t threads[MAX_CPUS];
   uint64    ops = b->opt.ops;
   if (b->mode == MUTATE) {
      ops /= 4;
   }
   pthread_barrier_init(&b->barrier, NULL, b->threads);
   for (uint32 i = 0; i < b->threads; i++) {
      workers[i] = (worker){.b = b, .index = i, .ops = ops};
      platform_assert(pthread_create(&threads[i], NULL, run_worker, &workers[i])
                      == 0);
   }
   uint64 start = UINT64_MAX, end = 0, counters[NUM_COUNTERS] = {0};
   for (uint32 i = 0; i < b->threads; i++) {
      pthread_join(threads[i], NULL);
      start = MIN(start, workers[i].start_ns);
      end   = MAX(end, workers[i].end_ns);
      for (uint64 c = 0; c < NUM_COUNTERS; c++) {
         counters[c] += workers[i].counters[c];
      }
   }
   pthread_barrier_destroy(&b->barrier);
   uint64 total = ops * b->threads;
   printf("%s,%lu,%lu,%s,%lu,%s,%u,%lu,%.3f",
          b->opt.label,
          b->opt.cache_mib,
          b->opt.disk_ratio,
          layout_names[b->opt.layout],
          b->opt.hot_percent,
          mode_names[b->mode],
          b->threads,
          rep,
          (double)(end - start) / ops);
   for (uint64 c = 0; c < NUM_COUNTERS; c++) {
      printf(",%.4f", (double)counters[c] / total);
   }
   printf("\n");
   fflush(stdout);
}

static uint32
parse_list(char *arg, uint32 *list, uint32 max)
{
   uint32 num  = 0;
   char  *save = NULL;
   for (char *token = strtok_r(arg, ",", &save); token != NULL && num < max;
        token       = strtok_r(NULL, ",", &save))
   {
      list[num++] = strtoul(token, NULL, 10);
   }
   return num;
}

static uint64
parse_name(const char *arg, const char **names, uint64 num_names)
{
   for (uint64 i = 0; i < num_names; i++) {
      if (strcmp(arg, names[i]) == 0) {
         return i;
      }
   }
   fprintf(stderr, "unknown name %s\n", arg);
   exit(2);
}

static void
parse_options(options *opt, int argc, char **argv)
{
   *opt                                      = (options){.label             = "?",
                                                         .cache_mib         = 64,
                                                         .disk_ratio        = 16,
                                                         .layout            = EXTENTS,
                                                         .hot_percent       = 50,
                                                         .fill_percent      = 95,
                                                         .churn_percent     = 300,
                                                         .modes             = (1 << NUM_MODES) - 1,
                                                         .ops               = 4000000,
                                                         .reps              = 3,
                                                         .seed              = 42,
                                                         .num_threads       = {1},
                                                         .num_thread_counts = 1,
                                                         .cpus              = {2},
                                                         .num_cpus          = 1};
   static const struct option long_options[] = {
      {"file", required_argument, NULL, 'f'},
      {"label", required_argument, NULL, 'n'},
      {"cache-mib", required_argument, NULL, 'c'},
      {"disk-ratio", required_argument, NULL, 'd'},
      {"layout", required_argument, NULL, 'l'},
      {"hot", required_argument, NULL, 'h'},
      {"fill", required_argument, NULL, 'F'},
      {"churn", required_argument, NULL, 'u'},
      {"modes", required_argument, NULL, 'm'},
      {"ops", required_argument, NULL, 'o'},
      {"reps", required_argument, NULL, 'r'},
      {"seed", required_argument, NULL, 's'},
      {"threads", required_argument, NULL, 't'},
      {"cpus", required_argument, NULL, 'C'},
      {0},
   };
   int c;
   while ((c = getopt_long(argc, argv, "", long_options, NULL)) != -1) {
      switch (c) {
         case 'f':
            opt->file = optarg;
            break;
         case 'n':
            opt->label = optarg;
            break;
         case 'c':
            opt->cache_mib = strtoul(optarg, NULL, 10);
            break;
         case 'd':
            opt->disk_ratio = strtoul(optarg, NULL, 10);
            break;
         case 'l':
            opt->layout = parse_name(optarg, layout_names, 3);
            break;
         case 'h':
            opt->hot_percent = strtoul(optarg, NULL, 10);
            break;
         case 'F':
            opt->fill_percent = strtoul(optarg, NULL, 10);
            break;
         case 'u':
            opt->churn_percent = strtoul(optarg, NULL, 10);
            break;
         case 'm':
         {
            char *save = NULL;
            opt->modes = 0;
            for (char *token = strtok_r(optarg, ",", &save); token != NULL;
                 token       = strtok_r(NULL, ",", &save))
            {
               opt->modes |= 1ULL << parse_name(token, mode_names, NUM_MODES);
            }
            break;
         }
         case 'o':
            opt->ops = strtoul(optarg, NULL, 10);
            break;
         case 'r':
            opt->reps = strtoul(optarg, NULL, 10);
            break;
         case 's':
            opt->seed = strtoul(optarg, NULL, 10);
            break;
         case 't':
            opt->num_thread_counts = parse_list(optarg, opt->num_threads, 16);
            break;
         case 'C':
            opt->num_cpus = parse_list(optarg, opt->cpus, MAX_CPUS);
            break;
         default:
            exit(2);
      }
   }
   if (opt->file == NULL || optind != argc) {
      fprintf(stderr, "--file is required\n");
      exit(2);
   }
}

int
main(int argc, char **argv)
{
   static benchmark b;
   parse_options(&b.opt, argc, argv);
   find_core_pmu();
   platform_assert(platform_register_thread() == 0);

   platform_heap_id hid;
   check(platform_heap_create(platform_get_module_id(), 512 * MiB, FALSE, &hid),
         "platform_heap_create");
   io_config io_cfg;
   io_config_init(&io_cfg,
                  PAGE_BYTES,
                  EXTENT_BYTES,
                  O_RDWR | O_CREAT | O_TRUNC,
                  0600,
                  256,
                  b.opt.file);
   io_handle *io = io_handle_create(&io_cfg, hid);
   platform_assert(io != NULL);
   allocator_config al_cfg;
   allocator_config_init(
      &al_cfg, &io_cfg, b.opt.cache_mib * MiB * b.opt.disk_ratio);
   check(rc_allocator_init(&b.al, &al_cfg, io, hid, platform_get_module_id()),
         "rc_allocator_init");
   clockcache_config cfg;
   check(bench_cache_init(&b.cc,
                          &cfg,
                          b.opt.cache_mib * MiB,
                          &io_cfg,
                          io,
                          (allocator *)&b.al,
                          hid),
         "bench_cache_init");
   setup_pages(&b);

   // Mutating changes where pages are, so do that last.
   for (uint32 pass = 0; pass < 2; pass++) {
      for (uint64 rep = 0; rep < b.opt.reps; rep++) {
         for (uint32 t = 0; t < b.opt.num_thread_counts; t++) {
            for (uint32 m = 0; m < NUM_MODES; m++) {
               if (!(b.opt.modes & (1ULL << m)) || (m == MUTATE) != (pass == 1)
                   || (m == MUTATE && b.opt.layout == PAGES))
               {
                  continue;
               }
               b.mode    = m;
               b.threads = b.opt.num_threads[t];
               run_phase(&b, rep);
            }
         }
      }
   }
   // The process is about to exit, so do not bother to clean up.
   platform_deregister_thread();
   unlink(b.opt.file);
   return 0;
}
