// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "batch_rwlock.h"
#include "wait.h"
#include "poison.h"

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

/* A holder may be suspended while it holds a lock, so we must yield to it. */
#define BATCH_RWLOCK_WAITER YIELD_WAITER_WITH_BACKOFF(1, 4096)

static inline uint64
batch_rwlock_reader_stripe(void)
{
   return platform_get_tid() % BATCH_RWLOCK_READER_STRIPES;
}

/* Do not publish a wrapped counter, even transiently: a writer could mistake
 * it for a drained stripe. Counter exhaustion is a programming/resource
 * limit, not a limit on registered threads. */
static inline void
batch_rwlock_reader_inc(volatile uint64 *counter)
{
   uint64 old = __atomic_load_n(counter, __ATOMIC_RELAXED);
   do {
      platform_assert(old < UINT64_MAX, "batch reader counter overflow");
   } while (!__atomic_compare_exchange_n(
      counter, &old, old + 1, FALSE, __ATOMIC_SEQ_CST, __ATOMIC_RELAXED));
}

static inline void
batch_rwlock_reader_dec(volatile uint64 *counter)
{
   debug_only uint64 old = __atomic_fetch_sub(counter, 1, __ATOMIC_SEQ_CST);
   debug_assert(old > 0, "batch reader counter underflow");
}

void
batch_rwlock_init(batch_rwlock *lock)
{
   ZERO_CONTENTS(lock);
}

void
batch_rwlock_deinit(batch_rwlock *lock)
{
   ZERO_CONTENTS(lock);
}

/*
 *-----------------------------------------------------------------------------
 * lock/unlock
 *
 * Drains and blocks all gets (read locks)
 *
 * Caller must hold a claim
 * Caller cannot hold a get (read lock)
 *-----------------------------------------------------------------------------
 */

void
batch_rwlock_lock(batch_rwlock *lock, uint64 lock_idx)
{
   might_yield();
   platform_assert(
      __atomic_load_n(&lock->write_lock[lock_idx].claim, __ATOMIC_SEQ_CST));
   debug_only uint8 was_locked =
      __sync_lock_test_and_set(&lock->write_lock[lock_idx].lock, 1);
   debug_assert(!was_locked,
                "batch_rwlock_lock: Attempt to lock a locked page.\n");

   for (uint64 i = 0; i < BATCH_RWLOCK_READER_STRIPES; i++) {
      yield_waiter waiter = BATCH_RWLOCK_WAITER;
      while (__atomic_load_n(&lock->read_counter[i][lock_idx], __ATOMIC_SEQ_CST)
             != 0)
      {
         yield_wait(&waiter);
      }
   }
}

void
batch_rwlock_unlock(batch_rwlock *lock, uint64 lock_idx)
{
   __sync_lock_release(&lock->write_lock[lock_idx].lock);
}

void
batch_rwlock_full_unlock(batch_rwlock *lock, uint64 lock_idx)
{
   batch_rwlock_unlock(lock, lock_idx);
   batch_rwlock_unclaim(lock, lock_idx);
   batch_rwlock_unget(lock, lock_idx);
}

/*
 *-----------------------------------------------------------------------------
 * try_claim/claim/unlock
 *
 * A claim blocks all other claimants (and therefore all other writelocks,
 * because writelocks are required to hold a claim during the writelock).
 *
 * Must hold a get (read lock)
 * try_claim returns whether the claim succeeded
 *-----------------------------------------------------------------------------
 */

bool32
batch_rwlock_try_claim(batch_rwlock *lock, uint64 lock_idx)
{
   uint64 stripe = batch_rwlock_reader_stripe();
   debug_assert(
      __atomic_load_n(&lock->read_counter[stripe][lock_idx], __ATOMIC_SEQ_CST));
   if (__sync_lock_test_and_set(&lock->write_lock[lock_idx].claim, 1)) {
      return FALSE;
   }
   batch_rwlock_reader_dec(&lock->read_counter[stripe][lock_idx]);
   return TRUE;
}

void
batch_rwlock_claim_loop(batch_rwlock *lock, uint64 lock_idx)
{
   yield_waiter waiter = BATCH_RWLOCK_WAITER;
   while (!batch_rwlock_try_claim(lock, lock_idx)) {
      batch_rwlock_unget(lock, lock_idx);
      yield_wait(&waiter);
      batch_rwlock_get(lock, lock_idx);
   }
}

void
batch_rwlock_unclaim(batch_rwlock *lock, uint64 lock_idx)
{
   uint64 stripe = batch_rwlock_reader_stripe();
   batch_rwlock_reader_inc(&lock->read_counter[stripe][lock_idx]);
   __sync_lock_release(&lock->write_lock[lock_idx].claim);
}

/*
 *-----------------------------------------------------------------------------
 * get/unget
 *
 * Acquire a read lock
 *-----------------------------------------------------------------------------
 */

/* Out of line so that uncontended readers do not pay for setting up a wait. */
MIGHT_WAIT static __attribute__((noinline)) void
batch_rwlock_wait_for_writer(batch_rwlock *lock, uint64 lock_idx)
{
   yield_waiter waiter = BATCH_RWLOCK_WAITER;
   while (__atomic_load_n(&lock->write_lock[lock_idx].lock, __ATOMIC_SEQ_CST)) {
      yield_wait(&waiter);
   }
}

void
batch_rwlock_get(batch_rwlock *lock, uint64 lock_idx)
{
   might_yield();
   uint64 stripe = batch_rwlock_reader_stripe();
   while (1) {
      if (__atomic_load_n(&lock->write_lock[lock_idx].lock, __ATOMIC_SEQ_CST)) {
         batch_rwlock_wait_for_writer(lock, lock_idx);
      }
      batch_rwlock_reader_inc(&lock->read_counter[stripe][lock_idx]);
#if SPLINTER_DEBUG
      if (lock->after_read_increment != NULL) {
         lock->after_read_increment(
            lock, lock_idx, lock->after_read_increment_arg);
      }
#endif
      if (!__atomic_load_n(&lock->write_lock[lock_idx].lock, __ATOMIC_SEQ_CST))
      {
         return;
      }
      batch_rwlock_reader_dec(&lock->read_counter[stripe][lock_idx]);
   }
   platform_assert(0);
}

void
batch_rwlock_unget(batch_rwlock *lock, uint64 lock_idx)
{
   uint64 stripe = batch_rwlock_reader_stripe();
   batch_rwlock_reader_dec(&lock->read_counter[stripe][lock_idx]);
}
