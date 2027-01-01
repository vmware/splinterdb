// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "splinterdb/public_platform.h"
#include "platform_units.h"
#include "platform_util.h"

/*
 * Pace the start of each new group. A cut spends the whole burst allowance,
 * even for an explicit barrier after a single record. Inserts already admitted
 * may overshoot. The ring checks capacity separately before every cut.
 *
 * With the default 1024 slots, keep half the ring in reserve at the soft
 * budget. Starting to delay inserts at 128 pending groups lets short bursts
 * overlap device I/O. See benchmarks/striped_counters/WAL_RING.md.
 */
#ifndef WAL_PACER_BUDGET
#   define WAL_PACER_BUDGET 512
#endif
_Static_assert(WAL_PACER_BUDGET > 0,
               "WAL pacing needs a positive group budget");

#define WAL_PACER_HISTORY_GROUPS UINT64_C(8)
#define WAL_PACER_MAX_DELAY_NS   USEC_TO_NSEC(100000)

/*
 * Initially zero. The cut winner records the start of each busy period.
 * Only the durability driver estimates the service time. Inserts just sample
 * these fields. A mixed snapshot can affect a delay, never ring ownership.
 */
typedef struct wal_pacer {
   uint64 busy_since_ns;
   uint64 service_ns; // smoothed busy nanoseconds per durable group
   uint64 last_cut_ns;
} wal_pacer;

// Below one quarter of the budget, the rate would exceed 3x service.
// Keep this path free of clock reads and per-insert accounting.
static inline bool32
wal_pacer_active(uint64 closed, uint64 durable, uint64 budget)
{
   return closed > durable && closed - durable >= (budget + 3) / 4;
}

// Called just before the successor becomes visible to writers.
static inline void
wal_pacer_cut(wal_pacer *p,
              uint64     closed,
              uint64     durable,
              uint64     budget,
              uint64     now)
{
   if (closed == durable + 1) {
      __atomic_store_n(&p->busy_since_ns, now, __ATOMIC_RELAXED);
   }
   if (wal_pacer_active(closed, durable, budget)) {
      __atomic_store_n(&p->last_cut_ns, now, __ATOMIC_RELAXED);
   }
}

static inline uint64
wal_pacer_busy_ns(const wal_pacer *p, uint64 now)
{
   uint64 start = __atomic_load_n(&p->busy_since_ns, __ATOMIC_RELAXED);
   return now - MIN(now, start);
}

// Called under the durability lock before publishing a newly durable prefix.
// A single device barrier may serve many groups. Charge its elapsed time once.
static inline void
wal_pacer_durable(wal_pacer *p, uint64 previous, uint64 target, uint64 now)
{
   uint64      prior  = __atomic_load_n(&p->service_ns, __ATOMIC_RELAXED);
   uint64      weight = prior ? WAL_PACER_HISTORY_GROUPS : 0;
   uint64      groups = target - previous;
   __uint128_t total  = (__uint128_t)prior * weight + wal_pacer_busy_ns(p, now);
   uint64      mean   = total / (weight + groups);
   __atomic_store_n(&p->service_ns, MAX(mean, UINT64_C(1)), __ATOMIC_RELAXED);
   __atomic_store_n(&p->busy_since_ns, now, __ATOMIC_RELAXED);
}

/*
 * For backlog Q and budget B, admit C * (B - Q) / Q groups per second.
 * Invert that rate to get the minimum interval after the last cut. Include
 * the unfinished service interval so a stalled device reduces the estimate
 * even before the next completion. Bound the delay from the cut, including
 * during warmup or beyond the soft budget, so repeated checks must eventually
 * admit a probe if both frontiers stop moving.
 */
static inline uint64
wal_pacer_delay(const wal_pacer *p,
                uint64           closed,
                uint64           durable,
                uint64           budget,
                uint64           now)
{
   if (!wal_pacer_active(closed, durable, budget)) {
      return 0;
   }

   uint64 cut      = __atomic_load_n(&p->last_cut_ns, __ATOMIC_RELAXED);
   uint64 elapsed  = now - MIN(now, cut);
   uint64 pending  = closed - durable;
   uint64 interval = WAL_PACER_MAX_DELAY_NS;
   if (pending < budget) {
      __uint128_t service = __atomic_load_n(&p->service_ns, __ATOMIC_RELAXED);
      service += wal_pacer_busy_ns(p, now) / WAL_PACER_HISTORY_GROUPS;
      __uint128_t spacing = service * pending / (budget - pending);
      interval            = MIN(spacing, WAL_PACER_MAX_DELAY_NS);
   }
   return interval - MIN(elapsed, interval);
}
