// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "splinterdb/public_platform.h"
#include "platform_threads.h"
#include "wait.h"

/*
 *-----------------------------------------------------------------------------
 * Batch Read/Write Locks
 *
 * These are generic distributed reader/writer locks with an intermediate claim
 * state. These offer similar semantics to the locks in the clockcache, but in
 * these locks read locks cannot be held with write locks.
 *
 * These locks are allocated in batches of PLATFORM_CACHELINE_SIZE / 2, so that
 * the write lock and claim bits, as well as the distributed read counters, can
 * be colocated across the batch.
 *-----------------------------------------------------------------------------
 */

/* Stripe count controls reader contention, not the number of participants.
 * It is fixed for a lock's lifetime; builds may tune it for the hardware. */
#ifndef BATCH_RWLOCK_READER_STRIPES
#   define BATCH_RWLOCK_READER_STRIPES 32
#endif

#define BATCH_RWLOCK_LOCKS_PER_BATCH (PLATFORM_CACHELINE_SIZE / 2)

_Static_assert(BATCH_RWLOCK_READER_STRIPES > 0,
               "batch locks need at least one reader stripe");

// Distributed Batch RW Lock
typedef struct {
   volatile uint8 lock;
   volatile uint8 claim;
} batch_claimlock;

typedef struct batch_rwlock batch_rwlock;

struct batch_rwlock {
   batch_claimlock write_lock[BATCH_RWLOCK_LOCKS_PER_BATCH];
   /* Each stripe starts on its own cache line. Threads sharing a stripe
    * contribute to an aggregate count; no row belongs to one thread. */
   volatile uint64 read_counter[BATCH_RWLOCK_READER_STRIPES]
                               [BATCH_RWLOCK_LOCKS_PER_BATCH];
#if SPLINTER_DEBUG
   /* Configure only while the lock is quiescent. Used to force the reader
    * increment versus writer admission race in deterministic tests. */
   void (*after_read_increment)(batch_rwlock *, uint64 lock_idx, void *);
   void *after_read_increment_arg;
#endif
} PLATFORM_CACHELINE_ALIGNED;

_Static_assert(sizeof(((batch_rwlock *)0)->read_counter[0])
                     % PLATFORM_CACHELINE_SIZE
                  == 0,
               "reader stripes must not share cache lines");
_Static_assert(offsetof(batch_rwlock, read_counter) == PLATFORM_CACHELINE_SIZE,
               "reader stripes must start on a cache-line boundary");


/*
 * The state machine for a thread interacting with a batch_rwlock is:
 *
 *             get                   claim                lock
 * unlocked <-------> read-locked <----------> claimed <--------> write-locked
 *            unget                 unclaim              unlock
 *
 * Note that try_claim() may fail, in which case the state of the lock
 * is unchanged, i.e. the caller still holds a read lock.
 *
 * A successful claim removes that read reference. The claim may transfer to
 * another thread, which can lock it and then unclaim or fully unlock it.
 * Unclaim creates a new read reference in the receiving thread's stripe.
 */


void
batch_rwlock_init(batch_rwlock *lock);

void
batch_rwlock_deinit(batch_rwlock *lock);

/* no lock -> shared lock. A live shared reference must be released on the
 * same thread (and hence stripe) that acquired it. */
MIGHT_WAIT void
batch_rwlock_get(batch_rwlock *lock, uint64 lock_idx);

/* shared lock -> no lock */
void
batch_rwlock_unget(batch_rwlock *lock, uint64 lock_idx);

/*
 * shared-lock -> claim (may fail)
 *
 * Callers still hold a shared lock after a failed claim attempt.
 * Callers _must_ release their shared lock after a failed claim attempt.
 */
__attribute__((warn_unused_result)) bool32
batch_rwlock_try_claim(batch_rwlock *lock, uint64 lock_idx);

/* shared-lock -> claim, BUT(!) may temporarily release the shared-lock in the
 * process. */
MIGHT_WAIT void
batch_rwlock_claim_loop(batch_rwlock *lock, uint64 lock_idx);

/* claim -> shared lock */
void
batch_rwlock_unclaim(batch_rwlock *lock, uint64 lock_idx);

/* claim -> exclusive lock */
MIGHT_WAIT void
batch_rwlock_lock(batch_rwlock *lock, uint64 lock_idx);

/* exclusive lock -> claim */
void
batch_rwlock_unlock(batch_rwlock *lock, uint64 lock_idx);

/* exclusive-lock -> unlocked */
void
batch_rwlock_full_unlock(batch_rwlock *lock, uint64 lock_idx);
