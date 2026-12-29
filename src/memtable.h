// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * memtable.h --
 *
 *     This file contains the interface for the splinter memtable.
 */

#pragma once

#include "platform_mutex.h"
#include "platform_status.h"
#include "task.h"
#include "cache.h"
#include "btree.h"
#include "batch_rwlock.h"

#define MAX_MEMTABLES                  128
#define MEMTABLE_SPACE_OVERHEAD_FACTOR (2)

typedef enum memtable_state {
   MEMTABLE_STATE_INVALID = 0,
   MEMTABLE_STATE_READY, // if it's the correct one, go ahead and insert
   MEMTABLE_STATE_FINALIZED,
   MEMTABLE_STATE_COMPACTED,
   MEMTABLE_STATE_COMPACTING,
   MEMTABLE_STATE_INCORPORATION_ASSIGNED,
   MEMTABLE_STATE_INCORPORATION_FAILED,
   MEMTABLE_STATE_INCORPORATING,
   MEMTABLE_STATE_INCORPORATED,
   NUM_MEMTABLE_STATES,
} memtable_state;

typedef struct memtable {
   volatile memtable_state state;
   uint64                  generation;
   uint64                  root_addr;
   mini_allocator          mini;
   btree_config           *cfg;
   platform_status         incorporation_status;
} PLATFORM_CACHELINE_ALIGNED memtable;

__attribute__((warn_unused_result)) static inline bool32
memtable_try_transition(memtable      *mt,
                        memtable_state old_state,
                        memtable_state new_state)
{
   switch (old_state) {
      case MEMTABLE_STATE_READY:
         debug_assert(new_state == MEMTABLE_STATE_FINALIZED);
         break;
      case MEMTABLE_STATE_FINALIZED:
         debug_assert(new_state == MEMTABLE_STATE_COMPACTING);
         break;
      case MEMTABLE_STATE_COMPACTING:
         debug_assert(new_state == MEMTABLE_STATE_COMPACTED
                      || new_state == MEMTABLE_STATE_INCORPORATION_FAILED);
         break;
      case MEMTABLE_STATE_COMPACTED:
         // A compacted memtable can transition to ASSIGNED when it goes
         // through the normal path where the compacting thread incorporates it
         // or it can transition straight to INCORPORATING if it is finishes
         // before the prior memtable and is incorporated by that thread.
         debug_assert(new_state == MEMTABLE_STATE_INCORPORATION_ASSIGNED);
         break;
      case MEMTABLE_STATE_INCORPORATION_ASSIGNED:
         // This occurs after the lookup lock has been acquired in
         // incorporate_memtable
         debug_assert(new_state == MEMTABLE_STATE_INCORPORATING
                      || new_state == MEMTABLE_STATE_INCORPORATION_FAILED);
         break;
      case MEMTABLE_STATE_INCORPORATION_FAILED:
         debug_assert(0);
         break;
      case MEMTABLE_STATE_INCORPORATING:
         // This transition happens when incorporation has completed
         debug_assert(new_state == MEMTABLE_STATE_INCORPORATED);
         break;
      case MEMTABLE_STATE_INCORPORATED:
         debug_assert(new_state == MEMTABLE_STATE_READY
                      || new_state == MEMTABLE_STATE_INCORPORATION_FAILED);
         break;
      default:
         debug_assert(0);
   }

   memtable_state actual_old_state =
      __sync_val_compare_and_swap(&mt->state, old_state, new_state);
   if (actual_old_state != old_state) {
      switch (old_state) {
         case MEMTABLE_STATE_COMPACTED:
            debug_assert(actual_old_state
                         != MEMTABLE_STATE_INCORPORATION_ASSIGNED);
            debug_assert(actual_old_state
                         != MEMTABLE_STATE_INCORPORATION_FAILED);
            debug_assert(actual_old_state != MEMTABLE_STATE_INCORPORATING);
            break;
         default:
            platform_assert(0);
      }
   }
   return actual_old_state == old_state;
}

static inline void
memtable_transition(memtable      *mt,
                    memtable_state old_state,
                    memtable_state new_state)
{
   bool32 success = memtable_try_transition(mt, old_state, new_state);
   platform_assert(success);
}

static inline memtable_state
memtable_get_state(const memtable *mt)
{
   return __atomic_load_n(&mt->state, __ATOMIC_ACQUIRE);
}

typedef void (*process_fn)(void *arg, uint64 generation);

/*
 * Called with inserts excluded to decide whether a requested forced rotation
 * is still needed.  The callback must remain I/O-free, must not acquire a
 * memtable lock, and must not mutate the memtable context; lock-free inspection
 * such as memtable_generation() is permitted.  It is an observation-only
 * predicate: it must not claim or otherwise mutate higher-level state, because
 * a later ring-readiness check can still prevent the requested rotation.
 */
typedef bool32 (*memtable_rotation_predicate_fn)(void *arg);

typedef struct memtable_config {
   uint64        max_extents_per_memtable;
   uint64        max_memtables;
   btree_config *btree_cfg;
} memtable_config;

typedef struct memtable_context {
   cache            *cc;
   memtable_config   cfg;
   task_system      *ts;
   platform_heap_id *hid;

   /*
    * Optional callback invoked inside the rotation critical section (insert
    * lock held exclusively), after a memtable is finalized and the generation
    * is advanced, before the lock is released.  A checkpoint uses this to swap
    * in a new live log with the guarantee that no insert can be mid-log_write.
    * Receives process_ctxt and the just-finalized generation.  NULL disables.
    */
   CALL_MIGHT_WAIT process_fn rotate;
   /* Process a rotated memtable _outside the critical section of the rotation.
    */
   CALL_MIGHT_WAIT process_fn process;
   void                      *process_ctxt;


   // batch distributed read/write locks protect the generation and
   // generation_retired counters
   batch_rwlock rwlock;

   // Protected by the MEMTABLE_INSERT_LOCK_IDX'th lock of rwlock. Can read
   // without lock. Must get read lock to freeze and write lock to modify.
   volatile uint64 generation;

   // Protected by incorporation_mutex. Must hold to read or modify.
   platform_mutex  incorporation_mutex;
   volatile uint64 generation_to_incorporate;

   // Protected by the MEMTABLE_LOOKUP_LOCK_IDX'th lock of rwlock. Can read
   // without lock. Must get read lock to freeze and write lock to modify.
   volatile uint64 generation_retired;

   // Advisory snapshot; concurrent readers and writers use atomic accesses.
   bool32 is_empty;

   // Effectively thread local, no locking at all:
   uint64 btree_scratch_sz;
   char  *btree_scratches;

   memtable mt[MAX_MEMTABLES];
} memtable_context;

MIGHT_WAIT platform_status
memtable_maybe_rotate_and_begin_insert(memtable_context *ctxt,
                                       uint64           *generation);

/*
 * Pin the current insert generation without excluding other inserts.  This is
 * useful for operations which need the same lifetime protection as an insert
 * but do not themselves select or mutate a memtable.  Pair with
 * memtable_end_insert().
 */
MIGHT_WAIT ENTERS_LOCK_SECTION void
memtable_begin_insert(memtable_context *ctxt);

LEAVES_LOCK_SECTION void
memtable_end_insert(memtable_context *ctxt);

MIGHT_WAIT void
memtable_begin_lookup(memtable_context *ctxt);

void
memtable_end_lookup(memtable_context *ctxt);

MIGHT_WAIT void
memtable_block_lookups(memtable_context *ctxt);

void
memtable_unblock_lookups(memtable_context *ctxt);

MIGHT_WAIT platform_status
memtable_root_inc_ref(memtable_context *ctxt, uint64 root_addr);

MIGHT_WAIT bool32
memtable_root_dec_ref(memtable_context *ctxt, uint64 root_addr);

MIGHT_WAIT platform_status
memtable_insert(memtable_context     *ctxt,
                memtable             *mt,
                platform_heap_id      heap_id,
                key                   tuple_key,
                message               msg,
                btree_insert_results *results);

MIGHT_WAIT platform_status
memtable_recycle(memtable_context *ctxt, memtable *mt);

void
memtable_mark_incorporation_failed(memtable *mt, platform_status status);

const char *
memtable_state_string(memtable_state state);

/*
 * Conditionally rotate the current memtable, regardless of fullness.
 *
 * This function first excludes inserts and invokes predicate(arg).  If the
 * predicate returns FALSE, no memtable state is changed and the function
 * returns STATUS_OK, leaving generation_out unchanged.  This revalidation
 * prevents a stale higher-level request from causing a second rotation after a
 * natural rotation already satisfied it.
 *
 * If the predicate returns TRUE, the function next checks whether the following
 * memtable-ring slot is ready.  It returns STATUS_BUSY without changing the
 * context if work on that slot is still in progress, or propagates the slot's
 * recorded failure if incorporation failed.  Because this check can fail after
 * predicate returns TRUE, the predicate must not claim state.
 *
 * Once the ring slot is ready, this performs the same sequence as a natural
 * (fullness-triggered) rotation: finalize the memtable, advance the generation,
 * invoke the rotate callback under insert exclusion, then -- once inserts are
 * unblocked -- invoke the process callback to dispatch the rotated memtable.
 * If it rotates, the finalized generation is written to generation_out when
 * non-NULL.
 */
MIGHT_WAIT platform_status
memtable_force_rotation_if(memtable_context              *ctxt,
                           memtable_rotation_predicate_fn predicate,
                           void                          *predicate_arg,
                           uint64                        *generation_out);

/*
 * Rotate the current memtable now, regardless of fullness.  Performs the same
 * sequence as the natural (fullness-triggered) rotation: finalize the memtable,
 * advance the generation, invoke the rotate callback under insert exclusion,
 * then -- once inserts are unblocked -- invoke the process callback to dispatch
 * the rotated memtable.
 *
 * Returns STATUS_BUSY without changing the context if work on the next
 * memtable-ring slot is still in progress, or propagates that slot's recorded
 * failure if incorporation failed.  This is the same readiness condition that
 * prevents a natural rotation from overtaking incorporation.  On success,
 * writes the finalized generation to generation_out when non-NULL.
 *
 * This is the unconditional wrapper around memtable_force_rotation_if().
 * Callers therefore need do nothing further after success: whatever the rotate
 * callback started (e.g. core's checkpoint log cut) is resolved by the process
 * callback, just as it is for a natural rotation.
 */
MIGHT_WAIT platform_status
memtable_force_rotation(memtable_context *ctxt, uint64 *generation_out);

MIGHT_WAIT platform_status
memtable_init(memtable *mt, cache *cc, memtable_config *cfg, uint64 generation);

MIGHT_WAIT void
memtable_deinit(cache *cc, memtable *mt);

MIGHT_WAIT platform_status
memtable_context_init(memtable_context *ctxt,
                      platform_heap_id  hid,
                      cache            *cc,
                      memtable_config  *cfg,
                      process_fn        rotate,
                      process_fn        process,
                      void             *process_ctxt);

/*
 * Initialize the reusable memtable ring at first_generation.  Recovery passes
 * the checkpoint's incorporated generation plus one; the trunk is understood
 * to have incorporated all earlier generations.  In particular, slot
 * first_generation % max_memtables is the active memtable and the other slots
 * represent the following logical generations.  first_generation == 0 is the
 * fresh-database case and has no incorporated generation.  A caller must not
 * wrap a checkpoint generation of UINT64_MAX into zero.
 */
MIGHT_WAIT platform_status
memtable_context_init_at_generation(memtable_context *ctxt,
                                    platform_heap_id  hid,
                                    cache            *cc,
                                    memtable_config  *cfg,
                                    process_fn        rotate,
                                    process_fn        process,
                                    void             *process_ctxt,
                                    uint64            first_generation);

MIGHT_WAIT void
memtable_context_deinit(memtable_context *ctxt);

platform_status
memtable_config_init(memtable_config *cfg,
                     btree_config    *btree_cfg,
                     uint64           max_memtables,
                     uint64           memtable_capacity);

static inline uint64
memtable_root_addr(memtable *mt)
{
   return mt->root_addr;
}

static inline uint64
memtable_generation(memtable_context *ctxt)
{
   return __atomic_load_n(&ctxt->generation, __ATOMIC_ACQUIRE);
}

static inline uint64
memtable_generation_to_incorporate(memtable_context *ctxt)
{
   return ctxt->generation_to_incorporate;
}

static inline uint64
memtable_generation_retired(memtable_context *ctxt)
{
   return __atomic_load_n(&ctxt->generation_retired, __ATOMIC_ACQUIRE);
}

/*
 * Must hold write lock on insert_lock
 */
static inline void
memtable_increment_generation(memtable_context *ctxt)
{
   // Only we can write this, but others can read it without the lock.
   __atomic_store_n(&ctxt->generation, ctxt->generation + 1, __ATOMIC_RELEASE);
}

/*
 * Must hold write lock on insert_lock
 */
static inline void
memtable_increment_to_generation_to_incorporate(memtable_context *ctxt,
                                                uint64            generation)
{
   platform_assert(ctxt->generation_to_incorporate + 1 == generation);
   // protected by mutex, so don't need atomics
   ctxt->generation_to_incorporate++;
}

/*
 * Must hold write lock on lookup_lock
 */
static inline void
memtable_increment_to_generation_retired(memtable_context *ctxt,
                                         uint64            generation)
{
   platform_assert(ctxt->generation_retired + 1 == generation);
   // Only we can write this, but others can read it without the lock.
   __atomic_store_n(&ctxt->generation_retired, generation, __ATOMIC_RELEASE);
}

MIGHT_WAIT ENTERS_LOCK_SECTION static inline void
memtable_lock_incorporation_lock(memtable_context *ctxt)
{
   platform_mutex_lock(&ctxt->incorporation_mutex);
}

LEAVES_LOCK_SECTION static inline void
memtable_unlock_incorporation_lock(memtable_context *ctxt)
{
   platform_mutex_unlock(&ctxt->incorporation_mutex);
}

MIGHT_WAIT static inline void
memtable_zap(cache *cc, memtable *mt)
{
   btree_dec_ref(cc, mt->cfg, mt->root_addr, PAGE_TYPE_MEMTABLE);
}

static inline bool32
memtable_ok_to_lookup(memtable *mt)
{
   memtable_state state = memtable_get_state(mt);
   return state != MEMTABLE_STATE_INCORPORATING
          && state != MEMTABLE_STATE_INCORPORATED;
}

static inline bool32
memtable_ok_to_lookup_compacted(memtable *mt)
{
   memtable_state state = memtable_get_state(mt);
   return state == MEMTABLE_STATE_COMPACTED
          || state == MEMTABLE_STATE_INCORPORATION_ASSIGNED;
}

bool32
memtable_is_empty(memtable_context *mt_ctxt);

/* Fullness counts allocated and attached extents, including shared storage. */
bool32
memtable_is_full(const memtable_config *cfg, memtable *mt);

MIGHT_WAIT __attribute__((warn_unused_result)) static inline bool32
memtable_verify(cache *cc, memtable *mt)
{
   return btree_verify_tree(cc, mt->cfg, mt->root_addr, PAGE_TYPE_MEMTABLE);
}

MIGHT_WAIT static inline void
memtable_print(platform_log_handle *log_handle, cache *cc, memtable *mt)
{
   btree_print_memtable_tree(log_handle, cc, mt->cfg, mt->root_addr);
}

MIGHT_WAIT static inline void
memtable_print_stats(platform_log_handle *log_handle, cache *cc, memtable *mt)
{
   btree_print_tree_stats(
      log_handle, cc, mt->cfg, mt->root_addr, PAGE_TYPE_MEMTABLE);
}
