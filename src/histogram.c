// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * histogram.c --
 *
 *     This file contains the implementation for histogram data collection.
 */

#include "histogram.h"
#include "platform_typed_alloc.h"
#include "platform_log.h"
#include "poison.h"

histogram *
histogram_create(platform_heap_id   heap_id,
                 uint32             num_buckets,
                 const int64 *const bucket_limits)
{
   histogram *hh;
   hh = TYPED_MANUAL_MALLOC(
      heap_id, hh, sizeof(*hh) + num_buckets * sizeof(hh->count[0]));
   if (!hh) {
      platform_error_log("histogram_create: failed to allocate histogram "
                         "with %u buckets\n",
                         num_buckets);
      return NULL;
   }
   hh->num_buckets   = num_buckets;
   hh->bucket_limits = bucket_limits;
   histogram_reset(hh);

   return hh;
}

void
histogram_reset(histogram *histo)
{
   histo->total = 0;
   histo->min   = INT64_MAX;
   histo->max   = INT64_MIN;
   memset(histo->count, 0, histo->num_buckets * sizeof(histo->count[0]));
}

void
histogram_destroy(platform_heap_id heap_id, histogram *histo)
{
   if (histo == NULL) {
      return;
   }
   platform_free(heap_id, histo);
}

void
histogram_print(histogram           *histo,
                const char          *name,
                platform_log_handle *log_handle)
{
   uint64 samples = histogram_count(histo);
   if (samples == 0) {
      return;
   }

   int64 min   = __atomic_load_n(&histo->min, __ATOMIC_RELAXED);
   int64 max   = __atomic_load_n(&histo->max, __ATOMIC_RELAXED);
   int64 total = __atomic_load_n(&histo->total, __ATOMIC_RELAXED);
   platform_log(log_handle, "%s\n", name);
   platform_log(log_handle, "min: %ld\n", min);
   platform_log(log_handle, "max: %ld\n", max);
   platform_log(log_handle, "mean: %ld\n", total / (int64)samples);
   platform_log(log_handle, "count: %lu\n", samples);
   for (uint32 i = 0; i < histo->num_buckets; i++) {
      uint64 count = __atomic_load_n(&histo->count[i], __ATOMIC_RELAXED);
      if (histo->num_buckets == 1) {
         platform_log(log_handle, "%-12lu  all\n", count);
      } else if (i == histo->num_buckets - 1) {
         platform_log(log_handle,
                      "%-12lu  > %12ld\n",
                      count,
                      histo->bucket_limits[i - 1]);
      } else {
         platform_log(
            log_handle, "%-12lu <= %12ld\n", count, histo->bucket_limits[i]);
      }
   }
   platform_log(log_handle, "\n");
}
