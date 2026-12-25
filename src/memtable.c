// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 *-----------------------------------------------------------------------------
 * memtable.c --
 *
 *     This file contains the implementation for the splinter memtable.
 *-----------------------------------------------------------------------------
 */

#include "memtable.h"
#include "wait.h"

#include "poison.h"

#define MEMTABLE_INSERT_LOCK_IDX 0
#define MEMTABLE_LOOKUP_LOCK_IDX 1

const char *
memtable_state_string(memtable_state state)
{
   switch (state) {
      case MEMTABLE_STATE_INVALID:
         return "INVALID";
      case MEMTABLE_STATE_READY:
         return "READY";
      case MEMTABLE_STATE_FINALIZED:
         return "FINALIZED";
      case MEMTABLE_STATE_COMPACTED:
         return "COMPACTED";
      case MEMTABLE_STATE_COMPACTING:
         return "COMPACTING";
      case MEMTABLE_STATE_INCORPORATION_ASSIGNED:
         return "INCORPORATION_ASSIGNED";
      case MEMTABLE_STATE_INCORPORATION_FAILED:
         return "INCORPORATION_FAILED";
      case MEMTABLE_STATE_INCORPORATING:
         return "INCORPORATING";
      case MEMTABLE_STATE_INCORPORATED:
         return "INCORPORATED";
      default:
         return "UNKNOWN";
   }
}

bool32
memtable_is_full(const memtable_config *cfg, memtable *mt)
{
   return cfg->max_extents_per_memtable <= mini_num_extents(&mt->mini);
}

bool32
memtable_is_empty(memtable_context *ctxt)
{
   return __atomic_load_n(&ctxt->is_empty, __ATOMIC_RELAXED);
}

static inline void
memtable_mark_empty(memtable_context *ctxt)
{
   __atomic_store_n(&ctxt->is_empty, TRUE, __ATOMIC_RELAXED);
}

static inline void
memtable_mark_nonempty(memtable_context *ctxt)
{
   if (UNLIKELY(__atomic_load_n(&ctxt->is_empty, __ATOMIC_RELAXED))) {
      __atomic_store_n(&ctxt->is_empty, FALSE, __ATOMIC_RELAXED);
   }
}

MIGHT_WAIT static inline void
memtable_process(memtable_context *ctxt, uint64 generation)
{
   ctxt->process(ctxt->process_ctxt, generation);
}

void
memtable_begin_insert(memtable_context *ctxt)
{
   batch_rwlock_get(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   wait_note_acquired(WAIT_RESOURCE_INSERT_LOCK);
}

void
memtable_end_insert(memtable_context *ctxt)
{
   batch_rwlock_unget(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   wait_note_released(WAIT_RESOURCE_INSERT_LOCK);
}

/*
 * Exclude all inserts, including one that has already acquired its shared
 * insert lock, so the caller can safely mutate generation state.  Used by
 * memtable_force_rotation(); the normal rotation path instead upgrades its own
 * insert lock via memtable_try_begin_insert_rotation().  Pair with
 * memtable_unblock_inserts().
 */
MIGHT_WAIT ENTERS_LOCK_SECTION static void
memtable_block_inserts(memtable_context *ctxt)
{
   batch_rwlock_get(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   batch_rwlock_claim_loop(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   batch_rwlock_lock(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   wait_note_acquired(WAIT_RESOURCE_INSERT_LOCK);
}

LEAVES_LOCK_SECTION static void
memtable_unblock_inserts(memtable_context *ctxt)
{
   batch_rwlock_full_unlock(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   wait_note_released(WAIT_RESOURCE_INSERT_LOCK);
}

MIGHT_WAIT static inline bool32
memtable_try_begin_insert_rotation(memtable_context *ctxt)
{
   if (!batch_rwlock_try_claim(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX)) {
      return FALSE;
   }
   batch_rwlock_lock(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   return TRUE;
}

static inline void
memtable_end_insert_rotation(memtable_context *ctxt)
{
   batch_rwlock_unlock(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
   batch_rwlock_unclaim(&ctxt->rwlock, MEMTABLE_INSERT_LOCK_IDX);
}

/*
 * A rotation may advance to the next generation only once its ring slot has
 * been recycled.  Both natural and forced rotations test this while inserts
 * are excluded from changing the active generation.
 */
static inline platform_status
memtable_next_generation_status(memtable_context *ctxt,
                                uint64            current_generation)
{
   uint64         next_generation = current_generation + 1;
   uint64         next_mt_no      = next_generation % ctxt->cfg.max_memtables;
   memtable      *next_mt         = &ctxt->mt[next_mt_no];
   memtable_state next_state      = memtable_get_state(next_mt);

   if (next_state == MEMTABLE_STATE_READY) {
      return STATUS_OK;
   }
   if (next_state == MEMTABLE_STATE_INCORPORATION_FAILED) {
      platform_assert(!SUCCESS(next_mt->incorporation_status));
      return next_mt->incorporation_status;
   }
   return STATUS_BUSY;
}

void
memtable_begin_lookup(memtable_context *ctxt)
{
   batch_rwlock_get(&ctxt->rwlock, MEMTABLE_LOOKUP_LOCK_IDX);
}

void
memtable_end_lookup(memtable_context *ctxt)
{
   batch_rwlock_unget(&ctxt->rwlock, MEMTABLE_LOOKUP_LOCK_IDX);
}

void
memtable_block_lookups(memtable_context *ctxt)
{
   batch_rwlock_get(&ctxt->rwlock, MEMTABLE_LOOKUP_LOCK_IDX);
   batch_rwlock_claim_loop(&ctxt->rwlock, MEMTABLE_LOOKUP_LOCK_IDX);
   batch_rwlock_lock(&ctxt->rwlock, MEMTABLE_LOOKUP_LOCK_IDX);
}

void
memtable_unblock_lookups(memtable_context *ctxt)
{
   batch_rwlock_full_unlock(&ctxt->rwlock, MEMTABLE_LOOKUP_LOCK_IDX);
}


/* These wait for another inserter to rotate the memtable. */
#define MEMTABLE_WAITER YIELD_WAITER_WITH_BACKOFF(100, 3200)

platform_status
memtable_maybe_rotate_and_begin_insert(memtable_context *ctxt,
                                       uint64           *generation)
{
   yield_waiter waiter = MEMTABLE_WAITER;
   while (TRUE) {
      memtable_begin_insert(ctxt);
      uint64    current_generation = ctxt->generation;
      uint64    current_mt_no = current_generation % ctxt->cfg.max_memtables;
      memtable *current_mt    = &ctxt->mt[current_mt_no];
      if (memtable_get_state(current_mt) != MEMTABLE_STATE_READY) {
         // The next memtable is not ready yet, back off and wait.
         memtable_end_insert(ctxt);
         yield_wait(&waiter);
         continue;
      }
      waiter = MEMTABLE_WAITER;

      if (memtable_is_full(&ctxt->cfg, current_mt)) {
         // If the current memtable is full, try to retire it

         platform_status rotation_rc =
            memtable_next_generation_status(ctxt, current_generation);
         if (!SUCCESS(rotation_rc)) {
            memtable_end_insert(ctxt);
            return rotation_rc;
         }

         if (memtable_try_begin_insert_rotation(ctxt)) {
            // We successfully got the lock, so we do the finalization
            memtable_transition(
               current_mt, MEMTABLE_STATE_READY, MEMTABLE_STATE_FINALIZED);

            // Safe to increment non-atomically because we have a lock on
            // the insert lock
            ctxt->generation++;
            platform_assert(ctxt->generation - ctxt->generation_retired
                               <= ctxt->cfg.max_memtables,
                            "ctxt->generation: %lu, "
                            "ctxt->generation_retired: %lu, "
                            "current_generation: %lu\n",
                            ctxt->generation,
                            ctxt->generation_retired,
                            current_generation);
            platform_assert(current_generation + 1 == ctxt->generation,
                            "ctxt->generation: %lu, "
                            "ctxt->generation_retired: %lu, "
                            "current_generation: %lu\n",
                            ctxt->generation,
                            ctxt->generation_retired,
                            current_generation);

            memtable_mark_empty(ctxt);
            /*
             * Still holding the insert lock exclusively: all in-flight inserts
             * (and their log writes) have drained and none can start.  This is
             * the one safe point to swap the checkpoint's live log.
             */
            if (ctxt->rotate != NULL) {
               ctxt->rotate(ctxt->process_ctxt, current_generation);
            }
            memtable_end_insert_rotation(ctxt);
            memtable_end_insert(ctxt);
            memtable_process(ctxt, current_generation);
         } else {
            memtable_end_insert(ctxt);
            yield_wait(&waiter);
         }
         continue;
      }
      *generation = current_generation;
      return STATUS_OK;
   }
}

static inline void
memtable_add_tuple(memtable_context *ctxt)
{
   memtable_mark_nonempty(ctxt);
}

static btree_scratch *
get_btree_scratch(memtable_context *ctxt, uint64 tid)
{
   return (btree_scratch *)(ctxt->btree_scratches
                            + tid * ctxt->btree_scratch_sz);
}

platform_status
memtable_root_inc_ref(memtable_context *ctxt, uint64 root_addr)
{
   return btree_inc_ref(ctxt->cc, ctxt->cfg.btree_cfg, root_addr);
}

bool32
memtable_root_dec_ref(memtable_context *ctxt, uint64 root_addr)
{
   return btree_dec_ref(
      ctxt->cc, ctxt->cfg.btree_cfg, root_addr, PAGE_TYPE_MEMTABLE);
}

platform_status
memtable_insert(memtable_context     *ctxt,
                memtable             *mt,
                platform_heap_id      heap_id,
                key                   tuple_key,
                message               msg,
                btree_insert_results *results)
{
   const threadid tid = platform_get_tid();

   btree_scratch  *scratch = get_btree_scratch(ctxt, tid);
   platform_status rc      = btree_insert(ctxt->cc,
                                     ctxt->cfg.btree_cfg,
                                     heap_id,
                                     scratch,
                                     mt->root_addr,
                                     &mt->mini,
                                     tuple_key,
                                     msg,
                                     results);
   if (!SUCCESS(rc)) {
      return rc;
   }

   memtable_add_tuple(ctxt);

   return rc;
}

platform_status
memtable_recycle(memtable_context *ctxt, memtable *mt)
{
   cache *cc = ctxt->cc;

   platform_assert(memtable_get_state(mt) == MEMTABLE_STATE_INCORPORATED);
   /*
    * Reuse the slot independently of the old tree's lifetime. The old root's
    * mini allocator is protected by its own refcount and may be GCed by this
    * dec-ref or by a later lookup result / iterator release.
    */
   mini_allocator  new_mini;
   uint64          new_root_addr;
   platform_status rc =
      btree_create(cc, mt->cfg, &new_mini, PAGE_TYPE_MEMTABLE, &new_root_addr);
   if (!SUCCESS(rc)) {
      return rc;
   }
   uint64 old_root_addr = mt->root_addr;
   mt->root_addr        = new_root_addr;
   mt->mini             = new_mini;
   memtable_lock_incorporation_lock(ctxt);
   mt->generation += ctxt->cfg.max_memtables;
   memtable_unlock_incorporation_lock(ctxt);
   mt->incorporation_status = STATUS_OK;
   memtable_transition(mt, MEMTABLE_STATE_INCORPORATED, MEMTABLE_STATE_READY);
   memtable_root_dec_ref(ctxt, old_root_addr);
   return STATUS_OK;
}

void
memtable_mark_incorporation_failed(memtable *mt, platform_status status)
{
   platform_assert(!SUCCESS(status));
   mt->incorporation_status = status;
   memtable_state state     = memtable_get_state(mt);
   platform_assert(state == MEMTABLE_STATE_COMPACTING
                   || state == MEMTABLE_STATE_INCORPORATION_ASSIGNED
                   || state == MEMTABLE_STATE_INCORPORATED);
   memtable_transition(mt, state, MEMTABLE_STATE_INCORPORATION_FAILED);
}

platform_status
memtable_force_rotation_if(memtable_context              *ctxt,
                           memtable_rotation_predicate_fn predicate,
                           void                          *predicate_arg,
                           uint64                        *generation_out)
{
   platform_assert(predicate != NULL);

   memtable_block_inserts(ctxt);

   /*
    * Revalidate before the ring-readiness check so a stale request is a clean
    * no-op even when the next ring slot is busy.  The predicate is observation-
    * only: a later readiness failure must leave its higher-level state pending.
    */
   if (!predicate(predicate_arg)) {
      memtable_unblock_inserts(ctxt);
      return STATUS_OK;
   }

   uint64          generation = ctxt->generation;
   platform_status rc = memtable_next_generation_status(ctxt, generation);
   if (!SUCCESS(rc)) {
      memtable_unblock_inserts(ctxt);
      return rc;
   }

   uint64    mt_no = generation % ctxt->cfg.max_memtables;
   memtable *mt    = &ctxt->mt[mt_no];
   memtable_transition(mt, MEMTABLE_STATE_READY, MEMTABLE_STATE_FINALIZED);
   uint64 current_generation = ctxt->generation++;
   platform_assert(ctxt->generation - ctxt->generation_retired
                   <= ctxt->cfg.max_memtables);
   memtable_mark_empty(ctxt);

   /*
    * Inserts are still excluded, exactly as in the natural (fullness-triggered)
    * rotation: all in-flight inserts (and their log writes) have drained and
    * none can start.  See memtable_maybe_rotate_and_begin_insert() for why this
    * is the one safe point to swap the checkpoint's live log.
    */
   if (ctxt->rotate != NULL) {
      ctxt->rotate(ctxt->process_ctxt, current_generation);
   }

   memtable_unblock_inserts(ctxt);

   // Dispatch the rotated memtable, outside the critical section, exactly as
   // the natural rotation path does.
   memtable_process(ctxt, current_generation);

   if (generation_out != NULL) {
      *generation_out = current_generation;
   }
   return STATUS_OK;
}

static bool32
memtable_rotation_always_requested(void *arg)
{
   (void)arg;
   return TRUE;
}

platform_status
memtable_force_rotation(memtable_context *ctxt, uint64 *generation_out)
{
   return memtable_force_rotation_if(
      ctxt, memtable_rotation_always_requested, NULL, generation_out);
}

platform_status
memtable_init(memtable *mt, cache *cc, memtable_config *cfg, uint64 generation)
{
   ZERO_CONTENTS(mt);
   mt->cfg = cfg->btree_cfg;
   platform_status rc =
      btree_create(cc, mt->cfg, &mt->mini, PAGE_TYPE_MEMTABLE, &mt->root_addr);
   if (!SUCCESS(rc)) {
      return rc;
   }
   mt->state                = MEMTABLE_STATE_READY;
   mt->incorporation_status = STATUS_OK;
   platform_assert(generation < UINT64_MAX);
   mt->generation = generation;
   return STATUS_OK;
}

static bool32
memtable_mini_needs_release(memtable *mt)
{
   switch (memtable_get_state(mt)) {
      case MEMTABLE_STATE_READY:
      case MEMTABLE_STATE_FINALIZED:
         return TRUE;
      case MEMTABLE_STATE_COMPACTING:
      case MEMTABLE_STATE_COMPACTED:
      case MEMTABLE_STATE_INCORPORATION_ASSIGNED:
      case MEMTABLE_STATE_INCORPORATION_FAILED:
      case MEMTABLE_STATE_INCORPORATING:
      case MEMTABLE_STATE_INCORPORATED:
         return FALSE;
      case MEMTABLE_STATE_INVALID:
      default:
         platform_assert(0);
         return FALSE;
   }
}

void
memtable_deinit(cache *cc, memtable *mt)
{
   if (memtable_mini_needs_release(mt)) {
      mini_release(&mt->mini);
   }
   debug_only bool32 freed =
      btree_dec_ref(cc, mt->cfg, mt->root_addr, PAGE_TYPE_MEMTABLE);
   debug_assert(freed);
}

platform_status
memtable_context_init_at_generation(memtable_context *ctxt,
                                    platform_heap_id  hid,
                                    cache            *cc,
                                    memtable_config  *cfg,
                                    process_fn        rotate,
                                    process_fn        process,
                                    void             *process_ctxt,
                                    uint64            first_generation)
{
   platform_status rc;
   ZERO_CONTENTS(ctxt);
   ctxt->cc  = cc;
   ctxt->cfg = *cfg;
   ctxt->hid = hid;

   if (cfg->max_memtables == 0 || MAX_MEMTABLES < cfg->max_memtables) {
      platform_error_log("Configured number of memtables (%lu) must be "
                         "between 1 and %d\n",
                         cfg->max_memtables,
                         MAX_MEMTABLES);
      return STATUS_BAD_PARAM;
   }

   if (first_generation > (uint64)-1 - cfg->max_memtables) {
      platform_error_log("First memtable generation (%lu) leaves too little "
                         "space for %lu memtable slots\n",
                         first_generation,
                         cfg->max_memtables);
      return STATUS_BAD_PARAM;
   }

   rc = platform_mutex_init(
      &ctxt->incorporation_mutex, platform_get_module_id(), hid);
   if (!SUCCESS(rc)) {
      return rc;
   }

   ctxt->btree_scratch_sz = btree_scratch_size(cfg->btree_cfg);
   ctxt->btree_scratches  = TYPED_MANUAL_ZALLOC(
      hid, ctxt->btree_scratches, ctxt->btree_scratch_sz * MAX_THREADS);
   if (ctxt->btree_scratches == NULL) {
      platform_mutex_destroy(&ctxt->incorporation_mutex);
      return STATUS_NO_MEMORY;
   }

   batch_rwlock_init(&ctxt->rwlock);

   uint64 generation_offset = 0;
   for (; generation_offset < cfg->max_memtables; generation_offset++) {
      uint64 generation = first_generation + generation_offset;
      uint64 mt_no      = generation % cfg->max_memtables;
      rc                = memtable_init(&ctxt->mt[mt_no], cc, cfg, generation);
      if (!SUCCESS(rc)) {
         for (uint64 initialized_offset = 0;
              initialized_offset < generation_offset;
              initialized_offset++)
         {
            uint64 initialized_generation =
               first_generation + initialized_offset;
            uint64 initialized_mt_no =
               initialized_generation % cfg->max_memtables;
            memtable_deinit(cc, &ctxt->mt[initialized_mt_no]);
         }
         batch_rwlock_deinit(&ctxt->rwlock);
         platform_free(hid, ctxt->btree_scratches);
         ctxt->btree_scratches = NULL;
         platform_mutex_destroy(&ctxt->incorporation_mutex);
         return rc;
      }
   }

   ctxt->generation                = first_generation;
   ctxt->generation_to_incorporate = first_generation;
   /*
    * A fresh database has no incorporated generation. The UINT64_MAX
    * sentinel preserves the existing unsigned generation-ring arithmetic.
    * Otherwise, the checkpoint has incorporated every generation before
    * first_generation.
    */
   ctxt->generation_retired =
      first_generation == 0 ? (uint64)-1 : first_generation - 1;

   memtable_mark_empty(ctxt);

   ctxt->rotate       = rotate;
   ctxt->process      = process;
   ctxt->process_ctxt = process_ctxt;

   return STATUS_OK;
}

platform_status
memtable_context_init(memtable_context *ctxt,
                      platform_heap_id  hid,
                      cache            *cc,
                      memtable_config  *cfg,
                      process_fn        rotate,
                      process_fn        process,
                      void             *process_ctxt)
{
   return memtable_context_init_at_generation(
      ctxt, hid, cc, cfg, rotate, process, process_ctxt, 0);
}

void
memtable_context_deinit(memtable_context *ctxt)
{
   cache *cc = ctxt->cc;
   for (uint64 mt_no = 0; mt_no < ctxt->cfg.max_memtables; mt_no++) {
      memtable_deinit(cc, &ctxt->mt[mt_no]);
   }

   platform_mutex_destroy(&ctxt->incorporation_mutex);
   batch_rwlock_deinit(&ctxt->rwlock);

   platform_free(ctxt->hid, ctxt->btree_scratches);
}

platform_status
memtable_config_init(memtable_config *cfg,
                     btree_config    *btree_cfg,
                     uint64           max_memtables,
                     uint64           memtable_capacity)
{
   ZERO_CONTENTS(cfg);
   platform_assert(max_memtables <= MAX_MEMTABLES);
   if (memtable_capacity == 0
       || memtable_capacity > UINT64_MAX / MEMTABLE_SPACE_OVERHEAD_FACTOR)
   {
      return STATUS_BAD_PARAM;
   }
   cfg->btree_cfg     = btree_cfg;
   cfg->max_memtables = max_memtables;
   uint64 physical_capacity =
      MEMTABLE_SPACE_OVERHEAD_FACTOR * memtable_capacity;
   uint64 extent_size = cache_config_extent_size(btree_cfg->cache_cfg);
   cfg->max_extents_per_memtable =
      physical_capacity / extent_size + (physical_capacity % extent_size != 0);

   // mini_init_with_types counts the root/metadata extent and one reserved
   // extent per batch. A tree already full at creation would rotate forever.
   if (cfg->max_extents_per_memtable <= 1 + BTREE_NUM_MINI_BATCHES) {
      platform_error_log("Memtable capacity must exceed %lu bytes for this "
                         "extent size.\n",
                         (1 + BTREE_NUM_MINI_BATCHES) * extent_size
                            / MEMTABLE_SPACE_OVERHEAD_FACTOR);
      return STATUS_BAD_PARAM;
   }
   return STATUS_OK;
}
