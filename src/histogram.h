// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * histogram.h --
 *
 *     This file contains the interface for histogram data collection.
 */


#pragma once

#include "splinterdb/public_platform.h"
#include "platform_heap.h"
#include "platform_assert.h"
#include "stats.h"

typedef struct histogram {
   unsigned int  num_buckets;
   const long   *bucket_limits;
   long          min, max, total;
   unsigned long num; // no. of elements
   unsigned long count[];
} histogram;

histogram *
histogram_create(platform_heap_id   heap_id,
                 uint32             num_buckets,
                 const int64 *const bucket_limits);

void
histogram_destroy(platform_heap_id heap_id, histogram *histo);

// Only during initialization or with all users quiescent.
void
histogram_reset(histogram *histo);

void
histogram_print(histogram           *histo,
                const char          *name,
                platform_log_handle *log_handle);

static inline void
histogram_insert(histogram *histo, int64 datum)
{
   platform_assert(0 < histo->num_buckets);

   uint32 lo = 0;
   uint32 hi = histo->num_buckets - 1;

   /* bucket_limits has one entry for every bucket except the final overflow
    * bucket. Find the first limit greater than or equal to datum. */
   while (lo < hi) {
      uint32 mid = lo + (hi - lo) / 2;

      if (datum > histo->bucket_limits[mid]) {
         lo = mid + 1;
      } else {
         hi = mid;
      }
   }
   platform_assert(lo < histo->num_buckets);
   stats_add(&histo->count[lo], 1);
   // The initial extrema allow concurrent first samples to compete normally.
   int64 min = __atomic_load_n(&histo->min, __ATOMIC_RELAXED);
   while (
      datum < min
      && !__atomic_compare_exchange_n(
         &histo->min, &min, datum, TRUE, __ATOMIC_RELAXED, __ATOMIC_RELAXED))
   {
      // A failed exchange refreshes min.
   }
   int64 max = __atomic_load_n(&histo->max, __ATOMIC_RELAXED);
   while (
      datum > max
      && !__atomic_compare_exchange_n(
         &histo->max, &max, datum, TRUE, __ATOMIC_RELAXED, __ATOMIC_RELAXED))
   {
      // A failed exchange refreshes max.
   }
   __atomic_fetch_add(&histo->total, datum, __ATOMIC_RELAXED);
   // Publish both extrema before a snapshot sees a nonempty histogram.
   __atomic_fetch_add(&histo->num, 1, __ATOMIC_RELEASE);
}

// Merge a live stripe into a private report. Updates can overlap the scan.
static inline void
histogram_merge_in(histogram *dest_histo, const histogram *src_histo)
{
   uint32 i;
   uint64 num = __atomic_load_n(&src_histo->num, __ATOMIC_ACQUIRE);
   if (num == 0) {
      return;
   }

   platform_assert(dest_histo->num_buckets == src_histo->num_buckets);
   for (i = 0; i < dest_histo->num_buckets - 1; i++) {
      platform_assert(dest_histo->bucket_limits[i]
                      == src_histo->bucket_limits[i]);
   }
   int64 min       = __atomic_load_n(&src_histo->min, __ATOMIC_RELAXED);
   int64 max       = __atomic_load_n(&src_histo->max, __ATOMIC_RELAXED);
   dest_histo->min = MIN(dest_histo->min, min);
   dest_histo->max = MAX(dest_histo->max, max);
   dest_histo->total += __atomic_load_n(&src_histo->total, __ATOMIC_RELAXED);
   dest_histo->num += num;

   for (i = 0; i < dest_histo->num_buckets; i++) {
      dest_histo->count[i] += stats_load(&src_histo->count[i]);
   }
}
