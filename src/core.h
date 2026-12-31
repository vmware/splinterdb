// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * core.h --
 *
 *     This file contains the interface for SplinterDB.
 */

#pragma once

#include "splinterdb/data.h"
#include "memtable.h"
#include "log.h"
#include "trunk.h"
#include "histogram.h"
#include "superblock.h"

/*
 * Upper-bound on most number of branches that we can find our lookup-key in.
 * (Used in the range iterator context.) A convenience limit, used mostly to
 * size statically defined arrays.
 */
#define CORE_RANGE_ITOR_MAX_BRANCHES 256


/*
 *----------------------------------------------------------------------
 * Splinter Configuration structure
 *----------------------------------------------------------------------
 */
// Default range-scan prefetch budget (total extent read-ahead kept in flight),
// ~1 MiB == 8 extents at the default 128 KiB extent size.
#define CORE_DEFAULT_PREFETCH_BUDGET (1024UL * 1024)

typedef struct core_config {
   cache_config *cache_cfg;

   // parameters
   uint64 queue_scale_percent; // Governs when inserters perform bg tasks.  See
                               // task.h

   // Soft byte budget for range-scan extent read-ahead, divided across the
   // branches being merged. Roughly the storage's bandwidth-delay product;
   // raise it for higher-latency devices.
   uint64 prefetch_budget;

   bool32          use_stats; // stats
   memtable_config mt_cfg;
   btree_config   *btree_cfg;
   data_config    *data_cfg;
   bool32          use_log;
   log_config     *log_cfg;
   /*
    * Automatic-checkpoint policy: arm a checkpoint once the live log reaches
    * this many bytes.  The next natural memtable rotation cuts the log; if none
    * arrives within checkpoint_log_grace_bytes, continued log growth forces
    * one.  0 disables automatic checkpoints, leaving durability and log
    * reclamation entirely to explicit core_checkpoint() calls.  The public API
    * resolves its zero default to the cache size before initializing core.
    *
    * Sizing the trigger by log bytes rather than by memtable generations
    * matters because the two are independent: a workload that repeatedly
    * overwrites the same keys updates the memtable in place, so it may never
    * fill a memtable or advance a generation, while every write still appends
    * to the log.  A generation-based trigger would never fire and the log would
    * grow without bound.
    */
   uint64 checkpoint_log_size_bytes;
   /*
    * Additional live-log bytes allowed after an automatic checkpoint is armed
    * while waiting for a natural memtable rotation.  At this internal layer, 0
    * means no grace and UINT64_MAX disables the forced-rotation backstop; the
    * public API resolves its zero default to twice the memtable capacity.
    */
   uint64        checkpoint_log_grace_bytes;
   trunk_config *trunk_node_cfg;

   // verbose logging
   bool32               verbose_logging_enabled;
   platform_log_handle *log_handle;
} core_config;

typedef struct core_stats {
   uint64 insertions;
   uint64 updates;
   uint64 deletions;

   histogram *insert_latency_histo;
   histogram *update_latency_histo;
   histogram *delete_latency_histo;

   uint64 memtable_flushes;
   uint64 memtable_flush_time_ns;
   uint64 memtable_flush_time_max_ns;
   uint64 memtable_flush_wait_time_ns;
   uint64 memtable_flush_root_full;
   uint64 memtable_failed_flushes;

   uint64 root_compactions;
   uint64 root_compaction_pack_time_ns;
   uint64 root_compaction_tuples;
   uint64 root_compaction_max_tuples;
   uint64 root_compaction_time_ns;
   uint64 root_compaction_time_max_ns;

   uint64 discarded_deletes;

   /*
    * Checkpoints that ran to completion -- meaning the durable root advanced
    * and the retired log's space came back.  Counted here for reporting only;
    * the authoritative count the checkpoint machinery waits on is
    * core_checkpoint_state.completions, which must stay monotonic and so is not
    * affected by core_reset_stats().
    */
   uint64 checkpoints_completed;

   uint64 lookups_found;
   uint64 lookups_not_found;
} PLATFORM_CACHELINE_ALIGNED core_stats;

// splinter refers to btrees as branches
typedef struct core_branch {
   uint64 root_addr; // root address of point btree
} core_branch;

typedef struct core_handle core_handle;

/*
 * Incorporation-driven checkpoint (two-log protocol) state machine.
 *
 *   IDLE          no checkpoint in progress.
 *   PENDING       the next live log is pre-created; the next memtable rotation
 *                 will swap it in under the insert lock.
 *   SEALING       the rotation swapped the new live log in; the old log must be
 *                 sealed if needed and the cut still needs publication.
 *   PUBLISHING    a thread has claimed that work and is sealing the old log and
 *                 publishing the cut.  Distinct from INCORPORATING because the
 *                 two differ in exactly the way completion cares about: only
 *                 once the cut is published may the sealed log's extents be
 *                 freed, and a concurrent checkpoint advance would otherwise
 *                 be free to complete mid-publish and release extents the
 *                 superblock still names as live.  It is also where a failed
 *                 seal returns from: the phase goes back to SEALING, leaving
 *                 the checkpoint exactly as the rotation left it, to be
 *                 retried by a later advance call.
 *   INCORPORATING the old log is sealed and the cut is published; waiting for
 *                 its generations to be incorporated into the trunk root.
 *   COMPLETING    the completion publish (advance root, clear sealed slot) is
 *                 in flight.
 *
 * The only transition that touches the shared spl->log pointer (PENDING ->
 * SEALING) runs inside the memtable rotation critical section, where the insert
 * lock is held exclusively; every log writer holds that lock shared from its
 * group reservation through its reserved write, so no writer can still use,
 * or newly enter, the old log once it is swapped out.  All live transitions
 * and observations enter through the event-specific checkpoint functions in
 * core.c.  The state lock is only ever held for brief, I/O-free updates.
 */
typedef enum core_checkpoint_phase {
   CORE_CHECKPOINT_IDLE = 0,
   CORE_CHECKPOINT_PENDING,
   CORE_CHECKPOINT_SEALING,
   CORE_CHECKPOINT_PUBLISHING,
   CORE_CHECKPOINT_INCORPORATING,
   CORE_CHECKPOINT_COMPLETING,
} core_checkpoint_phase;

typedef struct core_checkpoint_state {
   core_checkpoint_phase phase;
   log_handle           *pending_log; // next live log, pre-created (PENDING)
   /* Monotonic identity of each installed PENDING checkpoint. */
   uint64 pending_epoch;
   /*
    * Automatic PENDING checkpoints force a rotation once the current live log
    * reaches this size.  UINT64_MAX means the pending checkpoint was requested
    * explicitly, or automatic forced rotation is disabled.  The value is
    * recorded when PENDING is installed so every concurrent observer uses the
    * same grace interval.
    */
   uint64 force_at_log_size;
   // Old live log awaiting seal (SEALING), or being sealed (PUBLISHING).  Kept
   // across a failed attempt so the retry has something to resume.
   log_handle *log_to_seal;
   log_head    sealed_head; // identity of the sealed log (reclaim)
   // First generation the new live log receives, recorded in the superblock as
   // its coverage start.  The retiring log's start needs no tracking: the
   // superblock already holds it and carries it into the sealed slot.
   uint64 live_start_generation;
   uint64 cut_generation; // complete once retired >= this
   /*
    * Log cuts durably published so far.  A durability barrier that observes
    * SEALING/PUBLISHING waits for the next value; unlike `completions`, this
    * advances as soon as the superblock names both sides of the cut and does
    * not wait for incorporation or log reclamation.
    */
   uint64 publications;
   /*
    * Checkpoints completed so far.  Bumped only after the completion has freed
    * the retired log, so it is the one observable meaning "that checkpoint's
    * space is back" -- every superblock-visible signal is necessarily written
    * before the free, since the superblock must stop naming a log before its
    * extents are released.  A checkpoint REQUEST hands out `completions + 1`
    * as a ticket so a caller can wait for its own checkpoint rather than
    * merely for "none in flight."
    */
   uint64 completions;
} core_checkpoint_state;

typedef struct core_memtable_args {
   core_handle *spl;
   uint64       generation;
   task         tsk;
} core_memtable_args;

typedef struct core_compacted_memtable {
   core_branch        branch;
   timestamp          wait_start;
   core_memtable_args mt_args;
} core_compacted_memtable;

struct core_handle {
   core_config      cfg;
   platform_heap_id heap_id;

   allocator_root_id id;

   allocator       *al;
   cache           *cc;
   task_system     *ts;
   log_handle      *log;
   trunk_context    trunk_context;
   memtable_context mt_ctxt;

   /*
    * Durable instance metadata.  core owns the in-memory superblock context
    * (allocated at mkfs/mount, torn down at unmount/destroy): it borrows the
    * geometry, reads its tree record, and publishes root advances plus
    * allocation-state transitions.  For now the instance holds a single tree;
    * when multi-tree support lands this ownership hoists to an instance level
    * that per-tree cores borrow.
    */
   /* Serializes snapshot cuts and superblock publication. */
   platform_mutex     superblock_lock;
   superblock_context superblock;

   /*
    * TRUE while the live allocator map may conservatively overcount extents --
    * for example, after incomplete reference cleanup or after retaining the
    * root of an indeterminate superblock publication.  The map remains safe for
    * ordinary allocation/refcount operations, but publishing it would make the
    * leak permanent.  A complete recovery walk clears the bit; until then a
    * clean shutdown leaves allocation_state invalid so the next mount rebuilds
    * the map.  A newly initialized map or one loaded from trusted durable state
    * starts clear.
    *
    * This is per-core while an instance owns exactly one tree.  It must move
    * with allocator/superblock ownership if that changes.
    */
   bool32 allocator_map_needs_rebuild;

   /*
    * Incorporation-driven checkpoint state.  checkpoint_state_lock guards the
    * fields of `checkpoint` (and is held while `log` is swapped); it is only
    * ever held for brief, I/O-free updates (never across a barrier), so taking
    * it inside the memtable rotation critical section cannot stall inserts on
    * I/O.
    */
   platform_mutex        checkpoint_state_lock;
   core_checkpoint_state checkpoint;

   /* Held only while submitting an automatic durability barrier. */
   bool32 automatic_barrier_submitting;

   /*
    * Hint that the live log has reached checkpoint_log_size_bytes.  Set by
    * core_log_insert() -- which already holds the shared insert lock, the same
    * lock that excludes the log swap, so it can read `log` safely -- and acted
    * on by core_insert() once that lock is released.  Cleared only by
    * core_checkpoint_rotated_locked() when it cuts the log, under the insert
    * lock held exclusively, so set and clear cannot race.
    *
    * Set-only on the insert path so the common case does no store and the cache
    * line stays shared across cores.  Being merely a hint, a stale TRUE costs
    * nothing: core_maybe_cut_oversized_log() re-checks the policy against the
    * current log before acting.
    */
   bool32 log_reached_threshold;

   core_stats *stats; // STATS_STRIPES shared records when enabled

   core_compacted_memtable compacted_memtable[MAX_MEMTABLES];
};

typedef struct core_range_filter core_range_filter;

typedef struct core_range_iterator {
   iterator          super;
   core_handle      *spl;
   uint64            num_branches;
   uint64            num_memtable_branches;
   uint64            memtable_start_gen;
   uint64            memtable_end_gen;
   bool32            compacted[CORE_RANGE_ITOR_MAX_BRANCHES];
   merge_iterator   *merge_itor;
   bool32            can_prev;
   bool32            can_next;
   key_buffer        min_key;
   key_buffer        max_key;
   key_buffer        local_min_key;
   key_buffer        local_max_key;
   comparison        min_key_comparison;
   comparison        max_key_comparison;
   comparison        local_min_key_comparison;
   comparison        local_max_key_comparison;
   bool32            local_max_key_truncated;
   btree_iterator    btree_itor[CORE_RANGE_ITOR_MAX_BRANCHES];
   bool32            btree_itor_initialized[CORE_RANGE_ITOR_MAX_BRANCHES];
   trunk_branch_info branch[CORE_RANGE_ITOR_MAX_BRANCHES];

   // used for merge iterator construction
   iterator *itor[CORE_RANGE_ITOR_MAX_BRANCHES];

   // Keep the ordinary iterator fields at their original offsets.
   core_range_filter *filter;
} core_range_iterator;

/*
 *----------------------------------------------------------------------
 *
 * Splinter API
 *
 *----------------------------------------------------------------------
 */

MIGHT_HELP platform_status
core_insert(core_handle   *spl,
            key            tuple_key,
            message        data,
            lookup_result *old_result);

MIGHT_WAIT platform_status
core_optimize(core_handle                    *spl,
              key                             minkey,
              key                             maxkey,
              bool32                          full_leaf_compactions,
              struct splinterdb_notification *notification);

MIGHT_WAIT platform_status
core_lookup(core_handle *spl, key target, lookup_result *result);

static inline bool32
core_lookup_found(merge_accumulator *result)
{
   return !merge_accumulator_is_null(result);
}

// clang-format off
DEFINE_ASYNC_STATE(core_lookup_async_state, 1,
   param, core_handle *,                  spl,
   param, key,                            target,
   param, lookup_result *,                result,
   param, async_callback_fn,              callback,
   param, void *,                         callback_arg,
   local, platform_status,                __async_result,
   local, trunk_ondisk_node_handle,       root_handle,
   local, trunk_merge_lookup_async_state, trunk_node_state)
// clang-format on

MIGHT_WAIT async_status
core_lookup_async(core_lookup_async_state *state);

typedef struct core_range_iterator_init_options {
   // Range and start position. Default: the whole tree, scanned forward.
   key_lower_limit    lower_limit;
   key_upper_limit    upper_limit;
   key_start_position start_position;

   // Optional key filter, applied before message merging. A routing filter
   // key (only valid with a predicate) additionally prunes branches; see
   // splinterdb_iterator_init_options.
   splinterdb_key_predicate predicate;
   void                    *predicate_context;
   key                      routing_filter_key; // default: NULL_KEY
} core_range_iterator_init_options;

MIGHT_WAIT platform_status
core_range_iterator_init(core_handle                            *spl,
                         core_range_iterator                    *range_itor,
                         const core_range_iterator_init_options *options);
MIGHT_WAIT void
core_range_iterator_deinit(core_range_iterator *range_itor);

typedef void (*tuple_function)(key tuple_key, message value, void *arg);
MIGHT_WAIT platform_status
core_apply_to_range(core_handle   *spl,
                    key            start_key,
                    uint64         num_tuples,
                    tuple_function func,
                    void          *arg);

/* Format the disk and mount the database */
MIGHT_WAIT platform_status
core_mkfs(core_handle      *spl,
          core_config      *cfg,
          allocator        *al,
          cache            *cc,
          io_handle        *io,
          task_system      *ts,
          allocator_root_id id,
          platform_heap_id  hid);

MIGHT_HELP platform_status
core_mount(core_handle      *spl,
           core_config      *cfg,
           allocator        *al,
           cache            *cc,
           io_handle        *io,
           task_system      *ts,
           allocator_root_id id,
           platform_heap_id  hid);

/*
 * Take a checkpoint: make every modification made before this call durable in
 * the trunk root, and reclaim the space of the log it retires.  Blocks until
 * both are done.  Safe to call on a running system with concurrent inserts.
 *
 * Reclamation makes this sufficient on its own, so an application can set
 * checkpoint_log_size_bytes to 0 (no automatic checkpoints) and manage
 * durability and log space entirely through this call.
 *
 * Both halves need a memtable rotation, which insert traffic normally triggers.
 * If none occurs within rotation_timeout_ns, the rotation is forced; pass 0 to
 * force it immediately.  Beware that polling a quiescent database forces a
 * rotation per call.  See core.c for the full contract.
 */
MIGHT_HELP platform_status
core_checkpoint(core_handle *spl, uint64 rotation_timeout_ns);

/*
 * Make every update that linearized before this call recoverable after power
 * loss.  Writers run concurrently with the in-memory log-group cut, page
 * graduation, writeback, and the device barrier.
 */
MIGHT_HELP platform_status
core_durable_barrier(core_handle *spl);

/* Take the durability cut now and enqueue the slow wait. Close drains the
 * task before releasing the core. A failed launch leaves notification idle. */
MIGHT_WAIT platform_status
core_durable_barrier_async(core_handle                    *spl,
                           struct splinterdb_notification *notification);

/*
 * Unmount the database without destroying it; it can be re-opened later with
 * core_mount().
 *
 * An unmount is a sync followed by a shutdown, so it returns an error if it
 * cannot guarantee that everything inserted before the call is recoverable.
 * Records get there by one of two routes -- folded into the durable trunk root
 * by a checkpoint, or held in a durable log -- and which routes are open
 * depends on whether every memtable managed to incorporate:
 *
 *   all incorporated:  either route carries everything, so the root alone is
 *                      enough and the logs can be discarded.
 *   some unincorporated: the root will not contain those records, so only a
 *                      durable log can carry them, and it must be preserved for
 *                      replay rather than discarded.
 *
 * When neither route is available and force is FALSE, the unmount is abandoned
 * before destructive teardown: the instance remains mounted and usable, and
 * the caller can retry or investigate.  Any non-OK result has that meaning.
 *
 * With force, teardown always completes.  STATUS_OK still guarantees that all
 * acknowledged data is recoverable; a non-OK result means preservation could
 * not be guaranteed.  Whether the next mount needs log replay or an allocator
 * rebuild is deliberately not part of this return value.
 */
MIGHT_HELP platform_status
core_unmount(core_handle *spl, bool32 force);

/*
 * Unmap the database from this process. Other processes can go on using it.
 * Call core_durable_barrier() first, because they may never unmount it.
 */
void
core_detach(const core_handle *spl);

/* Unmount the database and erase it from the disk */
MIGHT_HELP void
core_destroy(core_handle *spl);

MIGHT_HELP void
core_perform_tasks(core_handle *spl);

MIGHT_WAIT void
core_print_insertion_stats(platform_log_handle *log_handle, core_handle *spl);

MIGHT_WAIT void
core_print_lookup_stats(platform_log_handle *log_handle, core_handle *spl);

void
core_reset_stats(core_handle *spl);

void
core_print_super_block(platform_log_handle *log_handle, core_handle *spl);

MIGHT_WAIT void
core_print_lookup(core_handle         *spl,
                  key                  target,
                  platform_log_handle *log_handle);
void
core_print_extent_counts(platform_log_handle *log_handle, core_handle *spl);

MIGHT_WAIT void
core_print_space_use(platform_log_handle *log_handle, core_handle *spl);

MIGHT_WAIT static inline int
core_key_compare(core_handle *spl, key key1, key key2)
{
   return btree_key_compare(spl->cfg.btree_cfg, key1, key2);
}

static inline void
core_key_to_string(core_handle *spl, key key_to_print, char str[static 128])
{
   btree_key_to_string(spl->cfg.btree_cfg, key_to_print, str);
}

MIGHT_WAIT static inline void
core_message_to_string(core_handle *spl, message msg, char str[static 128])
{
   btree_message_to_string(spl->cfg.btree_cfg, msg, str);
}

uint64
trunk_pivot_message_size();

platform_status
core_config_init(core_config         *trunk_cfg,
                 cache_config        *cache_cfg,
                 data_config         *data_cfg,
                 btree_config        *btree_cfg,
                 log_config          *log_cfg,
                 trunk_config        *trunk_node_cfg,
                 uint64               queue_scale_percent,
                 uint64               prefetch_budget,
                 bool32               use_log,
                 uint64               checkpoint_log_size_bytes,
                 uint64               checkpoint_log_grace_bytes,
                 bool32               use_stats,
                 bool32               verbose_logging,
                 platform_log_handle *log_handle);
