// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "splinterdb/public_platform.h"

/*
 * Statistics belong to the subsystem and survive thread exit. The number
 * of stripes only controls memory use and contention. Even callers with
 * distinct IDs can update the same stripe, including across processes.
 * Live reports are best-effort snapshots. Only reset with writers quiescent.
 */
#ifndef STATS_STRIPES
#   define STATS_STRIPES 64
#endif
_Static_assert(STATS_STRIPES > 0, "need at least one statistics stripe");

static inline uint64
stats_stripe(threadid tid)
{
   return tid % STATS_STRIPES;
}

static inline uint64
stats_load(const uint64 *counter)
{
   return __atomic_load_n(counter, __ATOMIC_RELAXED);
}

static inline void
stats_add(uint64 *counter, uint64 amount)
{
   __atomic_fetch_add(counter, amount, __ATOMIC_RELAXED);
}

static inline void
stats_max(uint64 *counter, uint64 value)
{
   uint64 old = stats_load(counter);
   while (old < value
          && !__atomic_compare_exchange_n(
             counter, &old, value, TRUE, __ATOMIC_RELAXED, __ATOMIC_RELAXED))
   {
      // A failed exchange refreshes old.
   }
}
