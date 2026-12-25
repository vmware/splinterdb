// Copyright 2023-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * trunk.h --
 *
 *     This file contains the interface of the SplinterDB trunk.
 */

#include "vector.h"
#include "cache.h"
#include "allocator.h"
#include "ondisk_ref.h"
#include "task.h"
#include "btree.h"
#include "routing_filter.h"
#include "iterator.h"
#include "merge.h"
#include "data_internal.h"
#include "batch_rwlock.h"

#define TRUNK_FORMAT_VERSION (5)

/* The superblock persists this version; the trunk owns its supported readers.
 */
static inline platform_status
trunk_validate_format_version(uint16 format_version)
{
   if (format_version != TRUNK_FORMAT_VERSION) {
      platform_error_log("Unsupported trunk format version %u; "
                         "this build requires version %u.\n",
                         format_version,
                         TRUNK_FORMAT_VERSION);
      return STATUS_INVALID_STATE;
   }
   return STATUS_OK;
}

typedef struct trunk_config {
   const data_config    *data_cfg;
   const btree_config   *btree_cfg;
   const routing_config *filter_cfg;
   uint64                incorporation_size_kv_bytes;
   uint64                target_fanout;
   uint64                branch_rough_count_height;
   uint64                prefetch_budget; // soft read-ahead bytes per merge
   bool32                use_stats;
} trunk_config;

#define TRUNK_MAX_HEIGHT             16
#define TRUNK_MAX_DISTRIBUTION_VALUE 16

typedef struct trunk_stats {
   uint64 fanout_distribution[TRUNK_MAX_DISTRIBUTION_VALUE][TRUNK_MAX_HEIGHT];
   uint64 num_inflight_bundles_distribution[TRUNK_MAX_DISTRIBUTION_VALUE]
                                           [TRUNK_MAX_HEIGHT];
   uint64 bundle_num_branches_distribution[TRUNK_MAX_DISTRIBUTION_VALUE]
                                          [TRUNK_MAX_HEIGHT];

   uint64 node_size_pages_distribution[TRUNK_MAX_DISTRIBUTION_VALUE]
                                      [TRUNK_MAX_HEIGHT];

   uint64 incorporation_footprint_distribution[TRUNK_MAX_DISTRIBUTION_VALUE];

   uint64 count_flushes[TRUNK_MAX_HEIGHT];
   uint64 flush_time_ns[TRUNK_MAX_HEIGHT];
   uint64 flush_time_max_ns[TRUNK_MAX_HEIGHT];
   uint64 full_flushes[TRUNK_MAX_HEIGHT];

   // We don't know whether a node is the root. So we can't track these stats
   // carrying around some extra information that would be useful only for
   // collecting these stats.
   // uint64 root_full_flushes;
   // uint64 root_count_flushes;
   // uint64 root_flush_time_ns;
   // uint64 root_flush_time_max_ns;
   // uint64 root_flush_wait_time_ns;

   uint64 compactions[TRUNK_MAX_HEIGHT];
   uint64 compactions_aborted[TRUNK_MAX_HEIGHT];
   uint64 compactions_discarded[TRUNK_MAX_HEIGHT];
   uint64 compactions_empty[TRUNK_MAX_HEIGHT];
   uint64 compaction_tuples[TRUNK_MAX_HEIGHT];
   uint64 compaction_max_tuples[TRUNK_MAX_HEIGHT];
   uint64 compaction_time_ns[TRUNK_MAX_HEIGHT];
   uint64 compaction_time_max_ns[TRUNK_MAX_HEIGHT];
   uint64 compaction_time_wasted_ns[TRUNK_MAX_HEIGHT];
   uint64 compaction_pack_time_ns[TRUNK_MAX_HEIGHT];

   uint64 maplet_builds[TRUNK_MAX_HEIGHT];
   uint64 maplet_builds_aborted[TRUNK_MAX_HEIGHT];
   uint64 maplet_builds_discarded[TRUNK_MAX_HEIGHT];
   uint64 maplet_build_time_ns[TRUNK_MAX_HEIGHT];
   uint64 maplet_tuples[TRUNK_MAX_HEIGHT];
   uint64 maplet_build_time_max_ns[TRUNK_MAX_HEIGHT];
   uint64 maplet_build_time_wasted_ns[TRUNK_MAX_HEIGHT];

   uint64 node_splits[TRUNK_MAX_HEIGHT];
   uint64 node_splits_nodes_created[TRUNK_MAX_HEIGHT];
   uint64 leaf_split_time_ns;
   uint64 leaf_split_time_max_ns;
   uint64 single_leaf_splits;

   // The compaction that computes these stats is donez long after the decision
   // to do a single-leaf split was made, so we can't track these stats.
   //  uint64 single_leaf_tuples;
   //  uint64 single_leaf_max_tuples;

   // These are better tracked at the level that manages the memtable/trunk
   // interaction.
   // uint64 lookups_found;
   // uint64 lookups_not_found;

   uint64 maplet_lookups[TRUNK_MAX_HEIGHT];
   uint64 maplet_false_positives[TRUNK_MAX_HEIGHT];
   uint64 branch_lookups[TRUNK_MAX_HEIGHT];

   // Not yet implemented
   // uint64 space_recs[TRUNK_MAX_HEIGHT];
   // uint64 space_rec_time_ns[TRUNK_MAX_HEIGHT];
   // uint64 space_rec_tuples_reclaimed[TRUNK_MAX_HEIGHT];
   // uint64 tuples_reclaimed[TRUNK_MAX_HEIGHT];
} PLATFORM_CACHELINE_ALIGNED trunk_stats;

#define TRUNK_PIVOT_STATE_MAP_BUCKETS 1024

typedef struct trunk_pivot_state trunk_pivot_state;

typedef struct trunk_pivot_state_map {
   uint64             num_states;
   uint64             locks[TRUNK_PIVOT_STATE_MAP_BUCKETS];
   trunk_pivot_state *buckets[TRUNK_PIVOT_STATE_MAP_BUCKETS];
} trunk_pivot_state_map;

/* An ondisk_node_ref is a pivot key plus an owned in-memory ref to the child.
 */
typedef struct trunk_ondisk_node_ref {
   ondisk_ref ref;
   key        key;
   uint8      bytes[];
} trunk_ondisk_node_ref;

typedef struct ONDISK branch_ref {
   uint64       addr;
   btree_format format;
} branch_ref;

typedef VECTOR(branch_ref) branch_ref_vector;

typedef struct bundle {
   routing_filter maplet;
   // branches[0] is the oldest branch
   branch_ref_vector branches;
} bundle;

typedef VECTOR(bundle) bundle_vector;

typedef struct trunk_pivot trunk_pivot;
typedef VECTOR(trunk_pivot *) trunk_pivot_vector;

typedef struct trunk_node {
   uint16             height;
   trunk_pivot_vector pivots;
   bundle_vector      pivot_bundles; // indexed by child
   uint64             num_old_bundles;
   // inflight_bundles[0] is the oldest bundle
   bundle_vector inflight_bundles;
} trunk_node;

typedef VECTOR(trunk_node) trunk_node_vector;

typedef struct incorporation_tasks {
   trunk_node_vector node_compactions;
} incorporation_tasks;

typedef struct pending_gc pending_gc;

typedef struct trunk_context {
   const trunk_config    *cfg;
   platform_heap_id       hid;
   cache                 *cc;
   allocator             *al;
   task_system           *ts;
   trunk_stats           *stats;
   trunk_pivot_state_map  pivot_states;
   batch_rwlock           root_lock;
   trunk_ondisk_node_ref *root;
   trunk_ondisk_node_ref *post_incorporation_root;
   trunk_ondisk_node_ref *pre_incorporation_root;
   uint64                 pending_gcs_lock;
   pending_gc            *pending_gcs;
   pending_gc            *pending_gcs_tail;
   /* Sticky first error from releasing allocator references during tree GC. */
   platform_status     allocator_cleanup_status;
   incorporation_tasks tasks;
} trunk_context;

/*
 * An owned, point-in-time reference to a COW trunk root. The reference keeps
 * the root (and therefore its reachable subtree) alive until it is either
 * released or transferred to a durable checkpoint record.
 */
typedef struct trunk_snapshot {
   uint64 root_addr;
} trunk_snapshot;

typedef struct trunk_ondisk_node_handle {
   cache      *cc;
   uint64      page_size;
   uint64      extent_size;
   page_handle header_page;
   page_handle pivot_page;
   page_handle inflight_bundle_page;
} trunk_ondisk_node_handle;

/********************************
 * Lifecycle
 ********************************/

uint64
trunk_max_fanout(uint64 page_size);

void
trunk_config_init(trunk_config         *config,
                  const data_config    *data_cfg,
                  const btree_config   *btree_cfg,
                  const routing_config *filter_cfg,
                  uint64                incorporation_size_kv_bytes,
                  uint64                target_fanout,
                  uint64                branch_rough_count_height,
                  uint64                prefetch_budget,
                  bool32                use_stats);

/*
 * Initializes context with a root of snapshot. Consumes snapshot's owned
 * reference regardless of outcome: on success the reference now lives in
 * context (released by a later trunk_context_deinit); on failure it has
 * already been discharged. Either way, the caller must not use or release
 * snapshot again. A null snapshot (root_addr == 0) starts an empty trunk with
 * no root, as for a freshly formatted table.
 */
MIGHT_WAIT platform_status
trunk_context_init(trunk_context      *context,
                   const trunk_config *cfg,
                   platform_heap_id    hid,
                   cache              *cc,
                   allocator          *al,
                   task_system        *ts,
                   trunk_snapshot      snapshot);

/*
 * Release the context and report any incomplete allocator-reference cleanup
 * observed either here or by earlier deferred tree GC.
 */
MIGHT_WAIT platform_status
trunk_context_deinit(trunk_context *context);

/* Capture an owned reference to the current COW root without reading it.
 * Failure leaves snapshot empty and does not change the root's ownership. */
MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
trunk_snapshot_create(trunk_context *context, trunk_snapshot *snapshot);

/*
 * Capture an owned reference to a root_addr that is not (or not yet) any live
 * context's root -- e.g. one just read out of a durable checkpoint record.
 * root_addr must already be referenced by the caller (its persisted refcount
 * accounts for it); this takes out an additional, independent reference. A
 * null root_addr (0) produces a null snapshot without touching the allocator.
 * Failure leaves snapshot empty and does not change the caller's ownership.
 */
MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
trunk_snapshot_create_from_addr(allocator      *al,
                                uint64          root_addr,
                                trunk_snapshot *snapshot);

/*
 * Drop an owned snapshot reference.  The snapshot is consumed even when
 * cleanup below the root cannot be completed; such an error means allocator
 * accounting may conservatively retain references and must be rebuilt before
 * it is persisted.
 */
MIGHT_WAIT platform_status
trunk_snapshot_release(trunk_context *context, trunk_snapshot *snapshot);

/*
 * Rebuild every allocator reference the tree at root_addr holds, for crash
 * recovery.  Consults no refcounts: this is what populates them, so it must run
 * between allocator_recovery_begin() and allocator_recovery_finish(), before
 * any trunk_context or snapshot exists (creating either would take a reference,
 * and there is nowhere yet to take it).  Hence the loose parameters rather than
 * a context.  A null root_addr (0) is not an error and records nothing.
 *
 * Records the one reference the durable record itself holds on the root, so a
 * caller that goes on to take a live reference
 * (trunk_snapshot_create_from_addr) ends up exactly where a clean mount's
 * loaded map would have put it.
 */
MIGHT_WAIT platform_status
trunk_recover_allocations(const trunk_config *cfg,
                          cache              *cc,
                          platform_heap_id    hid,
                          uint64              root_addr);

/********************************
 * Mutations
 ********************************/

// Build a new trunk with the branch incorporated.  The new trunk is not yet
// visible to queriers.
MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
trunk_incorporate_prepare(trunk_context *context, uint64 branch);

// Must be called iff trunk_incorporate_prepare returned SUCCESS
// This switches to the new trunk with the new branch incorporated.
// This is the only step that must be done atomically with removing the
// incorporated branch from the queue of memtables.
MIGHT_WAIT void
trunk_incorporate_commit(trunk_context *context);

// This must be called iff trunk_incorporate_prepare returned SUCCESS
// This must be called after trunk_incorporate_commit.
// This cleans up the old trunk and enqueues background rebalancing jobs.
MIGHT_WAIT void
trunk_incorporate_cleanup(trunk_context *context);

MIGHT_WAIT platform_status
trunk_optimize(trunk_context                  *context,
               key                             minkey,
               key                             maxkey,
               bool32                          full_leaf_compactions,
               struct splinterdb_notification *notification);


/********************************
 * Queries
 ********************************/

MIGHT_WAIT platform_status
trunk_init_root_handle(trunk_context            *context,
                       trunk_ondisk_node_handle *handle);

MIGHT_WAIT platform_status
trunk_get_height(trunk_context *context, uint64 *height);

void
trunk_ondisk_node_handle_deinit(trunk_ondisk_node_handle *handle);

MIGHT_WAIT platform_status
trunk_merge_lookup(trunk_context            *context,
                   trunk_ondisk_node_handle *handle,
                   key                       tgt,
                   lookup_result            *result,
                   platform_log_handle      *log);

typedef struct trunk_branch_info {
   uint64       addr;
   page_type    type;
   btree_format format;
} trunk_branch_info;

// On failure, releases every reference acquired by this call and restores
// *num_branches. Entries in the caller's original prefix are never modified.
MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
trunk_collect_branches(const trunk_context            *context,
                       const trunk_ondisk_node_handle *handle,
                       key                             tgt,
                       comparison                      start_type,
                       routing_filter_query           *filter_query,
                       uint64                          capacity,
                       uint64                         *num_branches,
                       trunk_branch_info              *branches,
                       key_buffer                     *min_key,
                       key_buffer                     *max_key);

typedef struct trunk_ondisk_pivot  trunk_ondisk_pivot;
typedef struct trunk_ondisk_bundle trunk_ondisk_bundle;

/* Node navigation and bundle lookup occupy mutually exclusive phases. Within
 * navigation, construct a child handle after all pivot/bundle page work is
 * done. Within a bundle, consume the filter result before beginning B-tree
 * lookup. */
typedef union trunk_lookup_scratch {
   struct {
      union {
         trunk_ondisk_node_handle child_handle;
         struct {
            uint64       offset;
            page_handle *page;
            uint64       pivot_num;
            uint64       min;
            uint64       max;
         };
      };
      page_get_async_state_buffer cache_get_state;
   } node;
   struct {
      uint64 found_values;
      uint64 idx;
      union {
         routing_filter_lookup_async_state filter_state;
         btree_lookup_async_state          btree_state;
      };
   } bundle;
} trunk_lookup_scratch;

// clang-format off
DEFINE_ASYNC_STATE(trunk_merge_lookup_async_state, 4,
   param, trunk_context *,            context,
   param, trunk_ondisk_node_handle *, inhandle,
   param, key,                        tgt,
   param, lookup_result *,            result,
   param, platform_log_handle *,      log,
   param, async_callback_fn,          callback,
   param, void *,                     callback_arg,
   local, platform_status,            __async_result,
   local, platform_status,            rc,
   local, trunk_ondisk_node_handle,   handle,
   local, trunk_ondisk_node_handle *, handlep,
   local, uint64,                     height,
   local, trunk_ondisk_pivot *,       pivot,
   local, uint64,                     inflight_bundle_num,
   local, trunk_ondisk_bundle *,      bndl,
   local, trunk_lookup_scratch,       work,
 )
// clang-format on

MIGHT_WAIT async_status
trunk_merge_lookup_async(trunk_merge_lookup_async_state *state);

/**********************************
 * Statistics
 **********************************/

MIGHT_WAIT void
trunk_print_insertion_stats(platform_log_handle *log_handle,
                            trunk_context       *context);

MIGHT_WAIT void
trunk_print_space_use(platform_log_handle *log_handle, trunk_context *context);

void
trunk_reset_stats(trunk_context *context);
