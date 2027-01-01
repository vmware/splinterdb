// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * trunk.c --
 *
 *     This file contains the implementation of the SplinterDB trunk.
 */

#include "trunk.h"
#include "platform.h"
#include "data_internal.h"
#include "platform_heap.h"
#include "util.h"
#include "btree.h"
#include "routing_filter.h"
#include "vector.h"
#include "merge.h"
#include "data_internal.h"
#include "task.h"
#include "notification.h"
#include "prefetch.h"
#include "platform_trace.h"
#include "wait.h"
#include "stats.h"
#include "poison.h"

static inline trunk_stats *
trunk_current_stats(trunk_context *context)
{
   return &context->stats[stats_stripe(platform_get_tid())];
}

typedef VECTOR(routing_filter) routing_filter_vector;

struct ONDISK trunk_ondisk_bundle {
   routing_filter maplet;
   uint16         num_branches;
   // branches[0] is the oldest branch
   branch_ref branches[];
};

typedef struct ONDISK trunk_pivot_stats {
   int64 num_kv_bytes;
   int64 num_tuples;
} trunk_pivot_stats;

struct trunk_pivot {
   trunk_pivot_stats prereceive_stats;
   trunk_pivot_stats stats;
   uint64            child_addr;
   // Index of the oldest bundle that is live for this pivot
   uint64 inflight_bundle_start;
   key    key;
   /* The serialized blob key is borrowed under the same source-root lifetime
    * as child/branch references. Serialization clones it before publication.
    * Its bytes follow the materialized logical key in bytes[]. */
   uint16 blob_key_length;
   uint16 blob_key_prefix_size;
   uint8  bytes[];
};

typedef VECTOR(trunk_ondisk_node_ref *) trunk_ondisk_node_ref_vector;

struct ONDISK trunk_ondisk_pivot {
   trunk_pivot_stats stats;
   uint64            child_addr;
   uint64            num_live_inflight_bundles;
   ondisk_key        key;
};

typedef struct ONDISK trunk_ondisk_node {
   uint16 height;
   uint16 num_pivots;
   // On disk, inflight bundles are ordered from newest to oldest.
   uint16 num_inflight_bundles;
   uint16 blob_key_prefix_size;
   uint32 inflight_bundles_offset;
   uint32 tail_offset;
   uint32 pivot_offsets[];
} trunk_ondisk_node;

uint64
trunk_max_fanout(uint64 page_size)
{
   if (page_size < sizeof(trunk_ondisk_node)
                      + 2 * sizeof(((trunk_ondisk_node *)0)->pivot_offsets[0]))
   {
      return 0;
   }
   return (page_size - sizeof(trunk_ondisk_node))
             / sizeof(((trunk_ondisk_node *)0)->pivot_offsets[0])
          - 1;
}

typedef enum bundle_compaction_phase {
   BUNDLE_COMPACTION_IN_PROGRESS = 0,
   // Terminal but not consumable by maplet compaction. See output.rc.
   BUNDLE_COMPACTION_ENDED     = 1,
   BUNDLE_COMPACTION_SUCCEEDED = 2
} bundle_compaction_phase;

typedef VECTOR(trunk_branch_info) trunk_branch_info_vector;

typedef struct trunk_branch_merger {
   platform_heap_id         hid;
   const trunk_config      *cfg;
   key                      min_key;
   key                      max_key;
   uint64                   height;
   trunk_branch_info_vector branches;
   merge_iterator          *merge_itor;
   iterator_vector          itors;
} trunk_branch_merger;

typedef struct bundle_compaction {
   struct bundle_compaction *next;
   task                      tsk; // bundle_comaction_task
   task_tracker             *tracker;

   // Immutable after creation.
   struct {
      trunk_pivot_state       *pivot_state;
      uint64                   num_bundles;
      trunk_pivot_stats        stats;
      trunk_branch_info_vector branches;
      merge_behavior           merge_mode;
   } input;

   // Written by bundle_compaction_task before terminal publication.
   struct {
      // For ENDED compactions, rc is the local compaction error. If the
      // compaction ended because the pivot was abandoned, rc remains STATUS_OK
      // and the pivot/maplet compaction status determines notification status.
      platform_status   rc;
      branch_ref        branch;
      trunk_pivot_stats stats;
      uint32           *fingerprints;
      uint64            time_ns;
   } output;

   // IN_PROGRESS covers both queued and actively running compaction tasks.
   //
   // bundle_compaction_task must not access a bundle_compaction after
   // transitioning it to a terminal phase, except possibly to garbage-collect
   // the pivot_state and its bundle_compactions as part of releasing the
   // pivot_state.
   //
   // When a bundle_compaction becomes both (1) SUCCEEDED, and (2) the front of
   // its pivot_state's compactions list, then we must ensure that there exists
   // a maplet compaction that will consume it. There are two ways that a
   // bundle_compaction could enter this state:
   // * It is the head of the list and bundle_compaction_task transitions it to
   //   SUCCEEDED.  In this case, bundle_compaction_task must launch the
   //   maplet compaction.
   // * It is SUCCEEDED and then maplet_compaction_task removes preceding
   //   compactions so that this one becomes the head.  In that case, the
   //   maplet_compaction_task should enqueue another maplet_compaction or
   //   perform the maplet_compaction for this bundle_compaction.
   // Thus transitions to SUCCEEDED, and mutations of the pivot_state's
   // compactions list, must both be done under the pivot_state->lock.
   bundle_compaction_phase phase;
} bundle_compaction;

typedef struct trunk_context trunk_context;

struct trunk_pivot_state {
   struct trunk_pivot_state *next;
   task                      tsk; // maplet_compaction_task
   trunk_context            *context;
   key_buffer                key;
   key_buffer                ubkey;
   uint64                    height;
   uint32                    hash_seed; // immutable seed of this pivot maplet

   uint64 refcount;

   // lock covers all fields in protected.
   platform_spinlock lock;
   struct {
      // Abandonment may occur because of tree structure changes that make these
      // compactions inapplicable to the tree, or because of a maplet compaction
      // failure that blocks all subsequent maplet compactions of this pivot,
      // which means we cannot use the results of any of the remaining
      // bundle_compactions.  (A failed bundle_compaction blocks subsequent
      // bundle_compactions, but not logically earlier bundle_compactions, so it
      // is not cause to immediately abandon the pivot_state.)
      bool32 abandoned;

      platform_status maplet_compaction_rc;
      routing_filter  maplet;
      uint64          num_branches;
      uint64          total_bundles;

      // Once a maplet_compaction_task removes some prefix of bundle_compactions
      // from this list so that the new head of the list is not in a >=
      // MIN_ENDED state, it must not touch the pivot_state again after
      // releasing lock, because the bundle_compaction_task of the new head of
      // this list could launch another maplet_compaction_task.
      bundle_compaction *bundle_compactions;
   } protected;
};

typedef enum trunk_flush_policy_type {
   TRUNK_FLUSH_POLICY_STANDARD,
   TRUNK_FLUSH_POLICY_RANGE,
} trunk_flush_policy_type;

typedef struct trunk_flush_policy {
   trunk_flush_policy_type type;
   bool32                  full_leaf_compactions;
   union {
      struct {
         key minkey;
         key maxkey;
      } range;
   } u;
} trunk_flush_policy;

struct pending_gc {
   pending_gc *next;
   uint64      addr;
   uint64      expected_height;
};

#define TRUNK_HEIGHT_UNKNOWN UINT64_MAX

/***************************************************
 * branch_ref operations
 ***************************************************/

static branch_ref
create_branch_ref(uint64 addr, btree_format format)
{
   return (branch_ref){.addr   = addr,
                       .format = addr == 0 ? (btree_format){0} : format};
}

static uint64
branch_ref_addr(branch_ref bref)
{
   return bref.addr;
}

#define NULL_BRANCH_REF ((branch_ref){.addr = 0})

static bool32
branch_is_null(branch_ref bref)
{
   return bref.addr == 0;
}

/**************************
 * routed_bundle operations
 **************************/

static void
bundle_init(bundle *bndl, platform_heap_id hid)
{
   bndl->maplet = NULL_ROUTING_FILTER;
   vector_init(&bndl->branches, hid);
}

static platform_status
bundle_init_single(bundle          *bndl,
                   platform_heap_id hid,
                   routing_filter   maplet,
                   branch_ref       branch)
{
   bndl->maplet = maplet;
   vector_init(&bndl->branches, hid);
   platform_status rc = vector_append(&bndl->branches, branch);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_append() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      vector_deinit(&bndl->branches);
   }
   return rc;
}

static platform_status
bundle_init_copy(bundle *dst, const bundle *src, platform_heap_id hid)
{
   vector_init(&dst->branches, hid);
   platform_status rc = vector_copy(&dst->branches, &src->branches);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_copy() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      vector_deinit(&dst->branches);
      return rc;
   }
   dst->maplet = src->maplet;

   return rc;
}

static void
bundle_deinit(bundle *bndl)
{
   vector_deinit(&bndl->branches);
}

static platform_status
bundle_add_branches(bundle            *bndl,
                    routing_filter     new_maplet,
                    branch_ref_vector *new_branches)
{
   platform_status rc;
   rc = vector_append_vector(&bndl->branches, new_branches);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_append_vector() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }
   bndl->maplet = new_maplet;

   return STATUS_OK;
}

static routing_filter
bundle_maplet(const bundle *bndl)
{
   return bndl->maplet;
}

static uint64
bundle_num_branches(const bundle *bndl)
{
   return vector_length(&bndl->branches);
}

static branch_ref
bundle_branch(const bundle *bndl, uint64 i)
{
   return vector_get(&bndl->branches, i);
}

static const branch_ref *
bundle_branch_array(const bundle *bndl)
{
   return vector_data(&bndl->branches);
}

static page_type
bundle_branch_type(const bundle *bndl)
{
   platform_assert(!routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER)
                   || bundle_num_branches(bndl) <= 1);
   if (routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER)
       && bundle_num_branches(bndl) == 1)
   {
      return PAGE_TYPE_BRANCH;
   } else {
      return PAGE_TYPE_BRANCH;
   }
}

debug_only static void
bundle_print(const bundle *bndl, platform_log_handle *log, int indent)
{
   platform_log(
      log, "%*sBundle(maplet: %lu, branches: ", indent, "", bndl->maplet.addr);
   for (uint64 i = 0; i < bundle_num_branches(bndl); i++) {
      platform_log(log, "%lu ", branch_ref_addr(bundle_branch_array(bndl)[i]));
   }
   platform_log(log, ")\n");
}

debug_only static void
bundle_vector_print(const bundle_vector *bv,
                    platform_log_handle *log,
                    int                  indent)
{
   platform_log(
      log, "%*s%3s %12s    %-12s\n", indent, "", "i", "maplet", "branches");
   for (uint64 i = 0; i < vector_length(bv); i++) {
      const bundle *bndl = vector_get_ptr(bv, i);
      platform_log(
         log, "%*s%3lu %12lu    ", indent, "", i, bundle_maplet(bndl).addr);
      for (uint64 j = 0; j < bundle_num_branches(bndl); j++) {
         platform_log(
            log, "%lu ", branch_ref_addr(bundle_branch_array(bndl)[j]));
      }
      platform_log(log, "\n");
   }
}

/********************
 * Pivot stats
 ********************/

static trunk_pivot_stats
trunk_pivot_stats_from_btree_pivot_stats(btree_pivot_stats stats)
{
   return (trunk_pivot_stats){.num_kv_bytes =
                                 stats.key_bytes + stats.message_bytes,
                              .num_tuples = stats.num_kvs};
}

static trunk_pivot_stats
trunk_pivot_stats_subtract(trunk_pivot_stats a, trunk_pivot_stats b)
{
   return (trunk_pivot_stats){.num_kv_bytes = a.num_kv_bytes - b.num_kv_bytes,
                              .num_tuples   = a.num_tuples - b.num_tuples};
}

static bool32
trunk_pivot_stats_are_nonnegative(trunk_pivot_stats stats)
{
   return stats.num_kv_bytes >= 0 && stats.num_tuples >= 0;
}

/* A tuple always contributes a key, so nonzero bytes with no tuples is not a
 * valid persisted state.  Apart from catching corrupt metadata early, this
 * invariant keeps leaf sizing from dividing by zero. */
static bool32
trunk_pivot_stats_are_valid(trunk_pivot_stats stats)
{
   return trunk_pivot_stats_are_nonnegative(stats)
          && (stats.num_tuples != 0 || stats.num_kv_bytes == 0);
}

/* Pivot statistics are persisted and therefore untrusted.  Check additions
 * before evaluating them so a corrupt image cannot trigger signed-overflow
 * undefined behavior while a node is being updated. */
static platform_status
trunk_pivot_stats_add(trunk_pivot_stats  a,
                      trunk_pivot_stats  b,
                      trunk_pivot_stats *result)
{
   if (!trunk_pivot_stats_are_nonnegative(a)
       || !trunk_pivot_stats_are_nonnegative(b)
       || b.num_kv_bytes > INT64_MAX - a.num_kv_bytes
       || b.num_tuples > INT64_MAX - a.num_tuples)
   {
      return STATUS_INVALID_STATE;
   }

   *result = (trunk_pivot_stats){
      .num_kv_bytes = a.num_kv_bytes + b.num_kv_bytes,
      .num_tuples   = a.num_tuples + b.num_tuples,
   };
   return STATUS_OK;
}

/******************
 * pivot operations
 ******************/

#define TRUNK_STATS_ZERO                                                       \
   ((trunk_pivot_stats){.num_kv_bytes = 0, .num_tuples = 0})

static trunk_pivot *
trunk_pivot_create_with_blob(platform_heap_id  hid,
                             key               k,
                             uint64            child_addr,
                             uint64            inflight_bundle_start,
                             trunk_pivot_stats prereceive_stats,
                             trunk_pivot_stats stats,
                             key               stored,
                             uint16            prefix_size)
{
   uint64 stored_size = stored.is_blob ? key_length(stored) : 0;
   if (key_length(k) > UINT64_MAX - stored_size) {
      return NULL;
   }
   trunk_pivot *result = TYPED_FLEXIBLE_STRUCT_ZALLOC(
      hid, result, bytes, key_length(k) + stored_size);
   if (result == NULL) {
      platform_error_log(
         "%s():%d: TYPED_FLEXIBLE_STRUCT_ZALLOC() failed", __func__, __LINE__);
      return NULL;
   }
   result->key = k;
   if (key_is_user_key(k)) {
      memcpy(result->bytes, key_data(k), key_length(k));
      result->key.user_slice = slice_create(key_length(k), result->bytes);
   }
   result->blob_key_length      = stored_size;
   result->blob_key_prefix_size = prefix_size;
   if (stored_size) {
      memcpy(result->bytes + key_length(k), key_data(stored), stored_size);
   }
   result->child_addr            = child_addr;
   result->inflight_bundle_start = inflight_bundle_start;
   platform_assert(trunk_pivot_stats_are_nonnegative(prereceive_stats));
   platform_assert(trunk_pivot_stats_are_nonnegative(stats));
   result->prereceive_stats = prereceive_stats;
   result->stats            = stats;
   return result;
}

static key
trunk_pivot_blob_key(const trunk_pivot *pivot)
{
   if (pivot->blob_key_length == 0) {
      return NULL_KEY;
   }
   key stored = key_create(
      FALSE, pivot->blob_key_length, pivot->bytes + key_length(pivot->key));
   stored.is_blob = TRUE;
   return stored;
}

static trunk_pivot *
trunk_pivot_create(platform_heap_id  hid,
                   key               k,
                   uint64            child_addr,
                   uint64            inflight_bundle_start,
                   trunk_pivot_stats prereceive_stats,
                   trunk_pivot_stats stats)
{
   return trunk_pivot_create_with_blob(hid,
                                       k,
                                       child_addr,
                                       inflight_bundle_start,
                                       prereceive_stats,
                                       stats,
                                       NULL_KEY,
                                       0);
}

static trunk_pivot *
trunk_pivot_copy(const trunk_pivot *src, platform_heap_id hid)
{
   return trunk_pivot_create_with_blob(hid,
                                       src->key,
                                       src->child_addr,
                                       src->inflight_bundle_start,
                                       src->prereceive_stats,
                                       src->stats,
                                       trunk_pivot_blob_key(src),
                                       src->blob_key_prefix_size);
}

static void
trunk_pivot_destroy(trunk_pivot *pvt, platform_heap_id hid)
{
   platform_free(hid, pvt);
}

static key
trunk_pivot_key(const trunk_pivot *pvt)
{
   return pvt->key;
}

static uint64
trunk_pivot_child_addr(const trunk_pivot *pvt)
{
   return pvt->child_addr;
}

static void
trunk_pivot_set_child_addr(trunk_pivot *pvt, uint64 new_child_addr)
{
   pvt->child_addr = new_child_addr;
}

static trunk_pivot_stats
trunk_pivot_get_stats(const trunk_pivot *pvt)
{
   return pvt->stats;
}

static uint64
trunk_pivot_inflight_bundle_start(const trunk_pivot *pvt)
{
   return pvt->inflight_bundle_start;
}

static void
trunk_pivot_set_inflight_bundle_start(trunk_pivot *pvt, uint64 start)
{
   pvt->inflight_bundle_start = start;
}

static trunk_pivot_stats
trunk_pivot_received_bundles_stats(const trunk_pivot *pvt)
{
   trunk_pivot_stats result =
      trunk_pivot_stats_subtract(pvt->stats, pvt->prereceive_stats);
   platform_assert(trunk_pivot_stats_are_nonnegative(result));
   return result;
}

static uint64
trunk_pivot_num_kv_bytes(const trunk_pivot *pvt)
{
   return pvt->stats.num_kv_bytes;
}

/*
 * When new bundles get flushed to this pivot's node, you must
 * inform the pivot of the tuple counts of the new bundles.
 */
static platform_status
trunk_pivot_add_tuple_counts(trunk_pivot      *pvt,
                             int               coefficient,
                             trunk_pivot_stats stats)
{
   if (coefficient == 1) {
      trunk_pivot_stats new_stats;
      platform_status rc = trunk_pivot_stats_add(pvt->stats, stats, &new_stats);
      if (!SUCCESS(rc)) {
         return rc;
      }
      pvt->stats = new_stats;
   } else if (coefficient == -1) {
      if (!trunk_pivot_stats_are_nonnegative(stats)
          || stats.num_tuples > pvt->stats.num_tuples
          || stats.num_kv_bytes > pvt->stats.num_kv_bytes)
      {
         return STATUS_INVALID_STATE;
      }
      pvt->stats.num_tuples -= stats.num_tuples;
      pvt->stats.num_kv_bytes -= stats.num_kv_bytes;
   } else {
      return STATUS_BAD_PARAM;
   }
   return STATUS_OK;
}

debug_only static void
trunk_pivot_print(const trunk_pivot   *pvt,
                  platform_log_handle *log,
                  const data_config   *data_cfg,
                  int                  indent)
{
   platform_log(
      log,
      "%*sPivot(pr_kvbytes: %lu pr_tuples: %lu kvbytes: %lu tuples: %lu "
      "child: %lu ifstart: %lu %s)\n",
      indent,
      "",
      pvt->prereceive_stats.num_kv_bytes,
      pvt->prereceive_stats.num_tuples,
      pvt->stats.num_kv_bytes,
      pvt->stats.num_tuples,
      pvt->child_addr,
      pvt->inflight_bundle_start,
      key_string(data_cfg, trunk_pivot_key(pvt)));
}

debug_only static void
trunk_pivot_vector_print(const trunk_pivot_vector *pivots,
                         platform_log_handle      *log,
                         const data_config        *data_cfg,
                         int                       indent)
{
   platform_log(log,
                "%*s%3s %12s %12s %12s %12s %12s %12s %-24s\n",
                indent,
                "",
                "i",
                "pr_kvbytes",
                "pr_tuples",
                "kvbytes",
                "tuples",
                "child_addr",
                "if_start",
                "key");
   for (uint64 i = 0; i < vector_length(pivots); i++) {
      trunk_pivot *pvt = vector_get(pivots, i);
      platform_log(log,
                   "%*s%3lu %12lu %12lu %12lu %12lu %12lu %12lu %-24s\n",
                   indent,
                   "",
                   i,
                   pvt->prereceive_stats.num_kv_bytes,
                   pvt->prereceive_stats.num_tuples,
                   pvt->stats.num_kv_bytes,
                   pvt->stats.num_tuples,
                   pvt->child_addr,
                   pvt->inflight_bundle_start,
                   key_string(data_cfg, trunk_pivot_key(pvt)));
   }
}

/***********************
 * basic node operations
 ***********************/

/* Steals pivots, pivot_bundles, and inflight_bundles. */
static void
trunk_node_init(trunk_node        *node,
                uint16             height,
                trunk_pivot_vector pivots,
                bundle_vector      pivot_bundles,
                uint64             num_old_bundles,
                bundle_vector      inflight_bundles)
{
   node->height           = height;
   node->pivots           = pivots;
   node->pivot_bundles    = pivot_bundles;
   node->num_old_bundles  = num_old_bundles;
   node->inflight_bundles = inflight_bundles;
}

static platform_status
trunk_node_copy_init(trunk_node       *dst,
                     const trunk_node *src,
                     platform_heap_id  hid)
{
   trunk_pivot_vector pivots;
   bundle_vector      pivot_bundles;
   bundle_vector      inflight_bundles;
   platform_status    rc;

   vector_init(&pivots, hid);
   vector_init(&pivot_bundles, hid);
   vector_init(&inflight_bundles, hid);

   rc = VECTOR_MAP_ELTS_TO_PTRS(&pivots, trunk_pivot_copy, &src->pivots, hid);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: VECTOR_MAP_ELTS_TO_PTRS() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup_vectors;
   }
   rc = VECTOR_EMPLACE_MAP_PTRS(
      &pivot_bundles, bundle_init_copy, &src->pivot_bundles, hid);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: VECTOR_EMPLACE_MAP_PTRS() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup_vectors;
   }
   rc = VECTOR_EMPLACE_MAP_PTRS(
      &inflight_bundles, bundle_init_copy, &src->inflight_bundles, hid);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: VECTOR_EMPLACE_MAP_PTRS() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup_vectors;
   }

   trunk_node_init(dst,
                   src->height,
                   pivots,
                   pivot_bundles,
                   src->num_old_bundles,
                   inflight_bundles);
   return STATUS_OK;

cleanup_vectors:
   VECTOR_APPLY_TO_ELTS(&pivots, trunk_pivot_destroy, hid);
   vector_deinit(&pivots);
   VECTOR_APPLY_TO_PTRS(&pivot_bundles, bundle_deinit);
   vector_deinit(&pivot_bundles);
   VECTOR_APPLY_TO_PTRS(&inflight_bundles, bundle_deinit);
   vector_deinit(&inflight_bundles);
   return rc;
}

static platform_status
trunk_node_init_empty_leaf(trunk_node      *node,
                           platform_heap_id hid,
                           key              lb,
                           key              ub)
{
   trunk_pivot_vector pivots;
   bundle_vector      pivot_bundles;
   bundle_vector      inflight_bundles;
   platform_status    rc;

   vector_init(&pivots, hid);
   vector_init(&pivot_bundles, hid);
   vector_init(&inflight_bundles, hid);

   rc = vector_ensure_capacity(&pivots, 2);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup_vectors;
   }

   rc = vector_ensure_capacity(&pivot_bundles, 1);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup_vectors;
   }

   trunk_pivot *lb_pivot =
      trunk_pivot_create(hid, lb, 0, 0, TRUNK_STATS_ZERO, TRUNK_STATS_ZERO);
   trunk_pivot *ub_pivot =
      trunk_pivot_create(hid, ub, 0, 0, TRUNK_STATS_ZERO, TRUNK_STATS_ZERO);
   if (lb_pivot == NULL || ub_pivot == NULL) {
      platform_error_log(
         "%s():%d: pivot_create() failed. lb_pivot=%p ub_pivot=%p",
         __func__,
         __LINE__,
         lb_pivot,
         ub_pivot);
      rc = STATUS_NO_MEMORY;
      goto cleanup_pivots;
   }
   rc = vector_append(&pivots, lb_pivot);
   platform_assert_status_ok(rc);
   rc = vector_append(&pivots, ub_pivot);
   platform_assert_status_ok(rc);

   rc = VECTOR_EMPLACE_APPEND(&pivot_bundles, bundle_init, hid);
   platform_assert_status_ok(rc);

   trunk_node_init(node, 0, pivots, pivot_bundles, 0, inflight_bundles);
   return STATUS_OK;

cleanup_pivots:
   if (lb_pivot != NULL) {
      trunk_pivot_destroy(lb_pivot, hid);
   }
   if (ub_pivot != NULL) {
      trunk_pivot_destroy(ub_pivot, hid);
   }
cleanup_vectors:
   VECTOR_APPLY_TO_ELTS(&pivots, trunk_pivot_destroy, hid);
   vector_deinit(&pivots);
   VECTOR_APPLY_TO_PTRS(&pivot_bundles, bundle_deinit);
   vector_deinit(&pivot_bundles);
   vector_deinit(&inflight_bundles);
   return rc;
}

static uint64
trunk_node_num_children(const trunk_node *node)
{
   return vector_length(&node->pivots) - 1;
}

static trunk_pivot *
trunk_node_pivot(const trunk_node *node, uint64 i)
{
   return vector_get(&node->pivots, i);
}

static key
trunk_node_pivot_key(const trunk_node *node, uint64 i)
{
   return trunk_pivot_key(vector_get(&node->pivots, i));
}

static key
trunk_node_pivot_min_key(const trunk_node *node)
{
   return trunk_pivot_key(vector_get(&node->pivots, 0));
}

debug_only static key
trunk_node_pivot_max_key(const trunk_node *node)
{
   return trunk_pivot_key(
      vector_get(&node->pivots, vector_length(&node->pivots) - 1));
}

static bundle *
trunk_node_pivot_bundle(trunk_node *node, uint64 i)
{
   return vector_get_ptr(&node->pivot_bundles, i);
}

static uint64
trunk_node_height(const trunk_node *node)
{
   return node->height;
}

static platform_status
trunk_node_validate_expected_height(const trunk_node *node,
                                    uint64            expected_height)
{
   if (expected_height != TRUNK_HEIGHT_UNKNOWN
       && trunk_node_height(node) != expected_height)
   {
      return STATUS_INVALID_STATE;
   }
   return STATUS_OK;
}

static bool32
trunk_node_is_leaf(const trunk_node *node)
{
   return node->height == 0;
}

static uint64
trunk_node_first_live_inflight_bundle(const trunk_node *node)
{
   uint64 result = UINT64_MAX;
   for (uint64 i = 0; i < vector_length(&node->pivots) - 1; i++) {
      trunk_pivot *pvt = vector_get(&node->pivots, i);
      result           = MIN(result, pvt->inflight_bundle_start);
   }
   return result;
}

static uint64
trunk_leaf_num_tuples(const trunk_node *node)
{
   trunk_pivot_stats stats =
      trunk_pivot_get_stats(vector_get(&node->pivots, 0));
   return stats.num_tuples;
}

static uint64
trunk_leaf_num_kv_bytes(const trunk_node *node)
{
   trunk_pivot_stats stats =
      trunk_pivot_get_stats(vector_get(&node->pivots, 0));
   return stats.num_kv_bytes;
}

static uint64
trunk_node_num_old_bundles(const trunk_node *node)
{
   return node->num_old_bundles;
}

static bool32
trunk_node_pivot_has_received_bundles(const trunk_node *node, uint64 i)
{
   trunk_pivot *pvt = vector_get(&node->pivots, i);
   return trunk_pivot_inflight_bundle_start(pvt) <= node->num_old_bundles
          && node->num_old_bundles < vector_length(&node->inflight_bundles);
}

void
trunk_node_print(const trunk_node    *node,
                 platform_log_handle *log,
                 const data_config   *data_cfg,
                 int                  indent)
{
   platform_log(
      log, "%*sNode height: %lu\n", indent, "", trunk_node_height(node));
   platform_log(
      log, "%*sNum old bundles: %lu\n", indent, "", node->num_old_bundles);

   platform_log(log, "%*s--------------Pivots-----------\n", indent, "");
   trunk_pivot_vector_print(&node->pivots, log, data_cfg, indent + 4);

   platform_log(log, "%*s--------------Pivot Bundles-----------\n", indent, "");
   bundle_vector_print(&node->pivot_bundles, log, indent + 4);

   platform_log(
      log, "%*s--------------Inflight Bundles-----------\n", indent, "");
   bundle_vector_print(&node->inflight_bundles, log, indent + 4);
}

debug_only static bool
trunk_node_is_well_formed_leaf(const data_config *data_cfg,
                               const trunk_node  *node)
{
   bool basics =
      node->height == 0 && vector_length(&node->pivots) == 2
      && vector_length(&node->pivot_bundles) == 1
      && node->num_old_bundles <= vector_length(&node->inflight_bundles);
   if (!basics) {
      platform_error_log("ILL-FORMED LEAF: basics failed\n");
      trunk_node_print(node, Platform_error_log_handle, data_cfg, 4);
      return FALSE;
   }

   trunk_pivot *lb    = vector_get(&node->pivots, 0);
   trunk_pivot *ub    = vector_get(&node->pivots, 1);
   key          lbkey = trunk_pivot_key(lb);
   key          ubkey = trunk_pivot_key(ub);
   bool32       ret =
      lb->child_addr == 0 && data_key_compare(data_cfg, lbkey, ubkey) < 0;
   if (!ret) {
      platform_error_log("ILL-FORMED LEAF:\n");
      trunk_node_print(node, Platform_error_log_handle, data_cfg, 4);
   }
   return ret;
}

debug_only static bool
trunk_node_is_well_formed_index(const data_config *data_cfg,
                                const trunk_node  *node)
{
   bool basics =
      0 < node->height && 1 < vector_length(&node->pivots)
      && vector_length(&node->pivot_bundles) == vector_length(&node->pivots) - 1
      && node->num_old_bundles <= vector_length(&node->inflight_bundles);
   if (!basics) {
      platform_error_log("ILL-FORMED INDEX: basics failed\n");
      trunk_node_print(node, Platform_error_log_handle, data_cfg, 4);
      return FALSE;
   }

   for (uint64 i = 0; i < trunk_node_num_children(node); i++) {
      trunk_pivot *lb    = vector_get(&node->pivots, i);
      trunk_pivot *ub    = vector_get(&node->pivots, i + 1);
      key          lbkey = trunk_pivot_key(lb);
      key          ubkey = trunk_pivot_key(ub);
      bool         valid_pivots =
         lb->child_addr != 0
         && lb->inflight_bundle_start <= vector_length(&node->inflight_bundles)
         && data_key_compare(data_cfg, lbkey, ubkey) < 0
         && trunk_pivot_stats_are_nonnegative(lb->prereceive_stats)
         && trunk_pivot_stats_are_nonnegative(lb->stats);
      if (!valid_pivots) {
         platform_error_log("ILL-FORMED INDEX: invalid pivots\n");
         trunk_node_print(node, Platform_error_log_handle, data_cfg, 4);
         return FALSE;
      }
   }

   return TRUE;
}

static void
trunk_node_deinit(trunk_node *node, const trunk_context *context)
{
   VECTOR_APPLY_TO_ELTS(
      &node->pivots, vector_apply_platform_free, PROCESS_PRIVATE_HEAP_ID);
   VECTOR_APPLY_TO_PTRS(&node->pivot_bundles, bundle_deinit);
   VECTOR_APPLY_TO_PTRS(&node->inflight_bundles, bundle_deinit);
   vector_deinit(&node->pivots);
   vector_deinit(&node->pivot_bundles);
   vector_deinit(&node->inflight_bundles);
}


/**************************************************
 * Basic accessors for ondisk bundles
 **************************************************/

static uint64
sizeof_trunk_ondisk_bundle(trunk_ondisk_bundle *odb)
{
   return sizeof(*odb) + sizeof(odb->branches[0]) * odb->num_branches;
}

static uint64
trunk_ondisk_bundle_size(uint64 num_branches)
{
   return sizeof(trunk_ondisk_bundle) + sizeof(branch_ref) * num_branches;
}

static page_type
trunk_ondisk_bundle_branch_type(const trunk_ondisk_bundle *odb)
{
   return routing_filters_equal(&odb->maplet, &NULL_ROUTING_FILTER)
                && odb->num_branches == 1
             ? PAGE_TYPE_BRANCH
             : PAGE_TYPE_BRANCH;
}

/****************************************************
 * Basic accessors for ondisk pivots
 ****************************************************/

static uint64
trunk_ondisk_pivot_size(key k)
{
   return sizeof(trunk_ondisk_pivot) + ondisk_key_required_data_capacity(k);
}

static key
trunk_ondisk_pivot_key(trunk_ondisk_pivot *odp)
{
   return ondisk_key_to_key(&odp->key);
}

/********************************************************
 * Node serialization/deserialization and refcounting.
 *
 * Page-address alignment, range, and allocation membership are enforced at
 * the cache and allocator boundaries. Read only the fixed header here;
 * variable-sized pivots and bundles are checked when an operation reaches
 * them.
 ********************************************************/

static btree_config
trunk_blob_key_config(const trunk_context            *context,
                      const trunk_ondisk_node_handle *handle)
{
   btree_config cfg = *context->cfg->btree_cfg;
   cfg.cc           = handle->cc;
   cfg.page_size    = handle->page_size;
   const trunk_ondisk_node *header =
      (const trunk_ondisk_node *)page_handle_data(&handle->header_page);
   cfg.blob_key_prefix_size = header->blob_key_prefix_size;
   return cfg;
}

static uint64
trunk_ondisk_node_metadata_size(const trunk_ondisk_node_handle *handle)
{
   const trunk_ondisk_node *header =
      (const trunk_ondisk_node *)page_handle_data(&handle->header_page);
   return header->tail_offset;
}

static platform_status
trunk_ondisk_node_read_header(trunk_ondisk_node_handle *handle)
{
   uint64 page_size   = handle->page_size;
   uint64 extent_size = handle->extent_size;
   if (page_handle_is_null(&handle->header_page)
       || page_size < sizeof(trunk_ondisk_node))
   {
      return STATUS_INVALID_STATE;
   }

   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   uint64 max_pivots =
      (page_size - sizeof(*header)) / sizeof(header->pivot_offsets[0]);
   if (header->height >= TRUNK_MAX_HEIGHT || header->num_pivots < 2
       || max_pivots < header->num_pivots
       || (header->height == 0 && header->num_pivots != 2)
       || header->tail_offset < page_size || header->tail_offset > extent_size
       || header->tail_offset % page_size != 0
       || header->blob_key_prefix_size > MAX_INLINE_KEY_SIZE(page_size)
       || extent_size / sizeof(trunk_ondisk_bundle)
             < header->num_inflight_bundles)
   {
      return STATUS_INVALID_STATE;
   }
   return STATUS_OK;
}

/*
 * The root may establish the tree height, but every child reached through an
 * on-disk pivot must be exactly one level below its parent.  Without this
 * topology check, a corrupt image can turn otherwise well-formed nodes into a
 * cycle and make query, recovery, or garbage-collection walks unbounded.
 */
static platform_status
trunk_ondisk_node_check_expected_height(const trunk_ondisk_node_handle *handle,
                                        uint64 expected_height)
{
   const trunk_ondisk_node *header =
      (const trunk_ondisk_node *)page_handle_data(&handle->header_page);
   if (expected_height != TRUNK_HEIGHT_UNKNOWN
       && header->height != expected_height)
   {
      return STATUS_INVALID_STATE;
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_handle_init(trunk_ondisk_node_handle *handle,
                              cache                    *cc,
                              uint64                    addr)
{
   handle->cc                   = cc;
   handle->page_size            = cache_page_size(cc);
   handle->extent_size          = cache_extent_size(cc);
   handle->header_page          = (page_handle){0};
   handle->pivot_page           = (page_handle){0};
   handle->inflight_bundle_page = (page_handle){0};
   platform_status rc =
      cache_get(cc, addr, TRUE, PAGE_TYPE_TRUNK, &handle->header_page);
   if (!SUCCESS(rc)) {
      return rc;
   }
   rc = trunk_ondisk_node_read_header(handle);
   if (!SUCCESS(rc)) {
      cache_unget(cc, &handle->header_page);
      handle->header_page = (page_handle){0};
      return rc;
   }
   return STATUS_OK;
}

/*
 * IN Parameters:
 * - state->context: the trunk_node_context
 * - state->pivot->child_addr: the address of the node
 *
 * OUT Parameters:
 * - state->work.node.child_handle: the ondisk_node_handle
 * - state->rc: the return code
 */
MIGHT_WAIT static async_status
trunk_ondisk_node_handle_init_async(trunk_merge_lookup_async_state *state,
                                    uint64                          depth)
{
   async_begin(state, depth);

   state->work.node.child_handle.cc = state->context->cc;
   state->work.node.child_handle.page_size =
      cache_page_size(state->context->cc);
   state->work.node.child_handle.extent_size =
      cache_extent_size(state->context->cc);
   state->work.node.child_handle.header_page          = (page_handle){0};
   state->work.node.child_handle.pivot_page           = (page_handle){0};
   state->work.node.child_handle.inflight_bundle_page = (page_handle){0};
   async_await_call(state,
                    cache_get_async,
                    &state->work.node.cache_get_state,
                    state->context->cc,
                    state->pivot->child_addr,
                    PAGE_TYPE_TRUNK,
                    state->callback,
                    state->callback_arg);
   state->rc =
      cache_get_async_state_result(&state->work.node.cache_get_state,
                                   &state->work.node.child_handle.header_page);
   if (!SUCCESS(state->rc)) {
      async_return(state);
   }
   state->rc = trunk_ondisk_node_read_header(&state->work.node.child_handle);
   if (!SUCCESS(state->rc)) {
      cache_unget(state->context->cc,
                  &state->work.node.child_handle.header_page);
      state->work.node.child_handle.header_page = (page_handle){0};
      async_return(state);
   }
   state->rc = state->height == 0
                  ? STATUS_INVALID_STATE
                  : trunk_ondisk_node_check_expected_height(
                       &state->work.node.child_handle, state->height - 1);
   if (!SUCCESS(state->rc)) {
      cache_unget(state->context->cc,
                  &state->work.node.child_handle.header_page);
      state->work.node.child_handle.header_page = (page_handle){0};
      async_return(state);
   }
   async_return(state);
}


void
trunk_ondisk_node_handle_deinit(trunk_ondisk_node_handle *handle)
{
   if (!page_handle_is_null(&handle->pivot_page)
       && !page_handle_same_page(&handle->pivot_page, &handle->header_page))
   {
      cache_unget(handle->cc, &handle->pivot_page);
   }
   if (!page_handle_is_null(&handle->inflight_bundle_page)
       && !page_handle_same_page(&handle->inflight_bundle_page,
                                 &handle->header_page))
   {
      cache_unget(handle->cc, &handle->inflight_bundle_page);
   }
   if (!page_handle_is_null(&handle->header_page)) {
      cache_unget(handle->cc, &handle->header_page);
   }
   handle->header_page          = (page_handle){0};
   handle->pivot_page           = (page_handle){0};
   handle->inflight_bundle_page = (page_handle){0};
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_handle_clone(trunk_ondisk_node_handle       *dst,
                               const trunk_ondisk_node_handle *src)
{
   dst->cc          = src->cc;
   dst->page_size   = src->page_size;
   dst->extent_size = src->extent_size;
   if (page_handle_is_null(&src->header_page)) {
      dst->header_page          = (page_handle){0};
      dst->pivot_page           = (page_handle){0};
      dst->inflight_bundle_page = (page_handle){0};
      return STATUS_OK;
   }

   platform_status rc = cache_get(src->cc,
                                  page_handle_addr(&src->header_page),
                                  TRUE,
                                  PAGE_TYPE_TRUNK,
                                  &dst->header_page);
   if (!SUCCESS(rc)) {
      return rc;
   }
   /* The immutable source page was validated when its handle was initialized.
    */
   dst->pivot_page           = (page_handle){0};
   dst->inflight_bundle_page = (page_handle){0};
   return STATUS_OK;
}

static uint64
content_page_offset(const trunk_ondisk_node_handle *handle,
                    const page_handle              *page)
{
   return page_handle_addr(page) - page_handle_addr(&handle->header_page);
}

static bool32
offset_is_in_content_page(const trunk_ondisk_node_handle *handle,
                          const page_handle              *page,
                          uint32                          offset)
{
   uint64 page_size = handle->page_size;
   return !page_handle_is_null(page)
          && content_page_offset(handle, page) <= offset
          && offset < content_page_offset(handle, page) + page_size;
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_handle_setup_content_page(trunk_ondisk_node_handle *handle,
                                            uint64                    offset,
                                            page_handle              *page)
{
   uint64 page_size = handle->page_size;
   if (trunk_ondisk_node_metadata_size(handle) <= offset) {
      return STATUS_INVALID_STATE;
   }

   if (offset_is_in_content_page(handle, page, offset)) {
      return STATUS_OK;
   }

   if (!page_handle_is_null(page)
       && !page_handle_same_page(page, &handle->header_page))
   {
      cache_unget(handle->cc, page);
      *page = (page_handle){0};
   }

   if (offset < page_size) {
      *page = handle->header_page;
      return STATUS_OK;
   } else {
      uint64 addr = page_handle_addr(&handle->header_page) + offset;
      addr -= (addr % page_size);
      return cache_get(handle->cc, addr, TRUE, PAGE_TYPE_TRUNK, page);
   }
}

/*
 * IN Parameters:
 * - state->handlep: the ondisk_node_handle
 * - state->work.node.offset: the offset of the page to get
 *
 * IN/OUT Parameters:
 * - state->work.node.page: Pointer to the page pointer in the handle to set up.
 *
 * OUT Parameters:
 * - state->rc: the return code
 *
 * LOCAL Variables:
 * - state->work.node.cache_get_state: the state of the cache_get() operation
 */
MIGHT_WAIT static async_status
trunk_ondisk_node_handle_setup_content_page_async(
   trunk_merge_lookup_async_state *state,
   uint64                          depth)
{
   async_begin(state, depth);

   uint64 page_size = state->handlep->page_size;

   if (trunk_ondisk_node_metadata_size(state->handlep)
       <= state->work.node.offset)
   {
      state->rc = STATUS_INVALID_STATE;
      async_return(state);
   }

   if (offset_is_in_content_page(
          state->handlep, state->work.node.page, state->work.node.offset))
   {
      state->rc = STATUS_OK;
      async_return(state);
   }

   if (!page_handle_is_null(state->work.node.page)
       && !page_handle_same_page(state->work.node.page,
                                 &state->handlep->header_page))
   {
      cache_unget(state->handlep->cc, state->work.node.page);
      *state->work.node.page = (page_handle){0};
   }

   if (state->work.node.offset < page_size) {
      *state->work.node.page = state->handlep->header_page;
      state->rc              = STATUS_OK;
      async_return(state);
   } else {
      uint64 addr = page_handle_addr(&state->handlep->header_page)
                    + state->work.node.offset;
      addr -= (addr % page_size);
      async_await_call(state,
                       cache_get_async,
                       &state->work.node.cache_get_state,
                       state->handlep->cc,
                       addr,
                       PAGE_TYPE_TRUNK,
                       state->callback,
                       state->callback_arg);
      state->rc = cache_get_async_state_result(
         &state->work.node.cache_get_state, state->work.node.page);
      if (!SUCCESS(state->rc)) {
         async_return(state);
      }
      state->rc = STATUS_OK;
      async_return(state);
   }
}

static uint64
trunk_ondisk_node_height(trunk_ondisk_node_handle *handle)
{
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   return header->height;
}

static uint64
trunk_ondisk_node_num_pivots(trunk_ondisk_node_handle *handle)
{
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   return header->num_pivots;
}

static platform_status
trunk_ondisk_node_read_pivot_offset(trunk_ondisk_node_handle *handle,
                                    uint64                    pivot_num,
                                    uint64                   *offset_out)
{
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   if (header->num_pivots <= pivot_num) {
      return STATUS_INVALID_STATE;
   }

   uint64 table_end =
      sizeof(*header)
      + (uint64)header->num_pivots * sizeof(header->pivot_offsets[0]);
   uint64 offset    = header->pivot_offsets[pivot_num];
   uint64 page_size = handle->page_size;
   if (offset < table_end || trunk_ondisk_node_metadata_size(handle) <= offset
       || page_size - (offset % page_size) < sizeof(trunk_ondisk_pivot))
   {
      return STATUS_INVALID_STATE;
   }
   *offset_out = offset;
   return STATUS_OK;
}

static bool32
trunk_ondisk_key_readable(const trunk_ondisk_node_handle *handle,
                          const ondisk_key               *key)
{
   if ((key->flags & ~ONDISK_KEY_IS_BLOB) != 0
       || sizeof_ondisk_key_data(key) > MAX_INLINE_KEY_SIZE(handle->page_size))
   {
      return FALSE;
   }
   if (key->flags & ONDISK_KEY_IS_BLOB) {
      if (key->length == ONDISK_KEY_NEGATIVE_INFINITY
          || key->length == ONDISK_KEY_POSITIVE_INFINITY)
      {
         return FALSE;
      }
      const trunk_ondisk_node *header =
         (const trunk_ondisk_node *)page_handle_data(&handle->header_page);
      return key->length >= header->blob_key_prefix_size + sizeof(blob);
   }
   return TRUE;
}

/* A node extent mixes metadata and tail pages, but no physical page has
 * both types. Reject references across that boundary before entering cache. */
static platform_status
trunk_validate_blob_pivot(const trunk_ondisk_node_handle *handle,
                          const ondisk_key               *stored)
{
   if (!(stored->flags & ONDISK_KEY_IS_BLOB)) {
      return STATUS_OK;
   }
   const trunk_ondisk_node *header =
      (const trunk_ondisk_node *)page_handle_data(&handle->header_page);
   uint64          prefix = header->blob_key_prefix_size;
   btree_config    cfg    = {.cc                   = handle->cc,
                             .page_size            = handle->page_size,
                             .blob_key_prefix_size = prefix};
   platform_status rc     = btree_key_validate(&cfg, ondisk_key_to_key(stored));
   if (!SUCCESS(rc)) {
      return rc;
   }
   parsed_blob parsed;
   rc = blob_parse_descriptor(
      handle->cc,
      slice_create(stored->length - prefix, stored->bytes + prefix),
      &parsed);
   if (!SUCCESS(rc)) {
      return rc;
   }
   uint64 node_addr = page_handle_addr(&handle->header_page);
   for (uint64 i = 0; i < parsed.num_extents; i++) {
      if (blob_get_ref(handle->cc, &parsed, i).addr == node_addr) {
         return STATUS_INVALID_STATE;
      }
   }
   for (uint64 i = 0; i < ARRAY_SIZE(parsed.leftovers); i++) {
      uint64 addr = parsed.leftovers[i].addr;
      if (parsed.leftovers[i].length != 0 && addr >= node_addr
          && addr - node_addr < header->tail_offset)
      {
         return STATUS_INVALID_STATE;
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_read_pivot_key(trunk_ondisk_node_handle *handle,
                                 uint64                    pivot_num,
                                 trunk_ondisk_pivot      **out)
{
   *out = NULL;
   uint64          offset;
   platform_status rc =
      trunk_ondisk_node_read_pivot_offset(handle, pivot_num, &offset);
   if (!SUCCESS(rc)) {
      return rc;
   }
   rc = trunk_ondisk_node_handle_setup_content_page(
      handle, offset, &handle->pivot_page);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: ondisk_node_handle_setup_content_page() "
                         "failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }
   uint64 page_offset =
      offset - content_page_offset(handle, &handle->pivot_page);
   uint64 page_size = handle->page_size;
   if (page_size - page_offset < sizeof(trunk_ondisk_pivot)) {
      return STATUS_INVALID_STATE;
   }
   trunk_ondisk_pivot *pivot =
      (trunk_ondisk_pivot *)(page_handle_data(&handle->pivot_page)
                             + page_offset);
   if (!trunk_ondisk_key_readable(handle, &pivot->key)
       || sizeof_ondisk_key_data(&pivot->key)
             > page_size - page_offset - sizeof(*pivot))
   {
      return STATUS_INVALID_STATE;
   }
   rc = trunk_validate_blob_pivot(handle, &pivot->key);
   if (!SUCCESS(rc)) {
      return rc;
   }
   *out = pivot;
   return STATUS_OK;
}

static platform_status
trunk_ondisk_node_read_pivot_fields(trunk_ondisk_node_handle *handle,
                                    uint64                    pivot_num,
                                    trunk_ondisk_pivot       *pivot)
{
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   if (header->num_inflight_bundles < pivot->num_live_inflight_bundles
       || !trunk_pivot_stats_are_valid(pivot->stats))
   {
      return STATUS_INVALID_STATE;
   }
   if (pivot_num + 1 < header->num_pivots) {
      if ((header->height == 0) != (pivot->child_addr == 0)) {
         return STATUS_INVALID_STATE;
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_read_pivot(trunk_ondisk_node_handle *handle,
                             uint64                    pivot_num,
                             trunk_ondisk_pivot      **pivot)
{
   platform_status rc =
      trunk_ondisk_node_read_pivot_key(handle, pivot_num, pivot);
   if (!SUCCESS(rc)) {
      return rc;
   }
   return trunk_ondisk_node_read_pivot_fields(handle, pivot_num, *pivot);
}

/*
 * IN Parameters:
 * - state->handlep: the ondisk_node_handle
 * - state->work.node.pivot_num: the pivot number to get
 *
 * OUT Parameters:
 * - state->pivot: the pivot
 * - state->rc: the return code
 *
 * LOCAL Variables:
 * - state->work.node.offset: the offset of the pivot
 * - state->work.node.page: Pointer to the page pointer in the handle to set up.
 * - state->work.node.cache_get_state: the state of the cache_get() operation
 */
MIGHT_WAIT static async_status
trunk_ondisk_node_read_pivot_key_async(trunk_merge_lookup_async_state *state,
                                       uint64                          depth)
{
   async_begin(state, depth);

   state->rc = trunk_ondisk_node_read_pivot_offset(
      state->handlep, state->work.node.pivot_num, &state->work.node.offset);
   if (!SUCCESS(state->rc)) {
      state->pivot = NULL;
      async_return(state);
   }
   state->work.node.page = &state->handlep->pivot_page;
   async_await_subroutine(state,
                          trunk_ondisk_node_handle_setup_content_page_async);
   if (!SUCCESS(state->rc)) {
      platform_error_log("%s():%d: ondisk_node_handle_setup_content_page() "
                         "failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(state->rc));
      state->pivot = NULL;
      async_return(state);
   }
   state->pivot =
      (trunk_ondisk_pivot *)(page_handle_data(&state->handlep->pivot_page)
                             + state->work.node.offset
                             - content_page_offset(
                                state->handlep, &state->handlep->pivot_page));
   uint64 page_offset =
      state->work.node.offset
      - content_page_offset(state->handlep, &state->handlep->pivot_page);
   uint64 page_size = state->handlep->page_size;
   if (page_size - page_offset < sizeof(*state->pivot)
       || !trunk_ondisk_key_readable(state->handlep, &state->pivot->key)
       || sizeof_ondisk_key_data(&state->pivot->key)
             > page_size - page_offset - sizeof(*state->pivot))
   {
      state->pivot = NULL;
      state->rc    = STATUS_INVALID_STATE;
      async_return(state);
   }
   state->rc = trunk_validate_blob_pivot(state->handlep, &state->pivot->key);
   if (!SUCCESS(state->rc)) {
      state->pivot = NULL;
   }
   async_return(state);
}

MIGHT_WAIT static platform_status
trunk_compare_stored_key(const trunk_context            *context,
                         const trunk_ondisk_node_handle *handle,
                         key                             query,
                         key                             stored,
                         int                            *cmp)
{
   if (!stored.is_blob) {
      *cmp = data_key_compare(context->cfg->data_cfg, query, stored);
      return STATUS_OK;
   }
   btree_config cfg = trunk_blob_key_config(context, handle);
   return btree_key_compare_checked(&cfg, query, stored, cmp);
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_get_pivot_key(const trunk_context      *context,
                                trunk_ondisk_node_handle *handle,
                                uint64                    pivot_num,
                                key_buffer               *k)
{
   trunk_ondisk_pivot *odp;
   platform_status     rc =
      trunk_ondisk_node_read_pivot_key(handle, pivot_num, &odp);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "%s():%d: ondisk_node_get_pivot() failed", __func__, __LINE__);
      return rc;
   }
   key stored = ondisk_key_to_key(&odp->key);
   if (!stored.is_blob) {
      return key_buffer_copy_key(k, stored);
   }
   btree_config cfg = trunk_blob_key_config(context, handle);
   return btree_key_materialize(&cfg, stored, k);
}

static bool32
trunk_ondisk_bundle_readable(trunk_ondisk_bundle *bundle,
                             uint64               bytes_available,
                             bool32               allow_empty);

static trunk_ondisk_bundle *
trunk_ondisk_node_read_pivot_bundle(trunk_ondisk_node_handle *handle,
                                    trunk_ondisk_pivot       *pivot);

MIGHT_WAIT static platform_status
trunk_ondisk_node_get_pivot_bundle(trunk_ondisk_node_handle *handle,
                                   uint64                    pivot_num,
                                   trunk_ondisk_bundle     **bundle)
{
   *bundle = NULL;
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   if (pivot_num + 1 >= header->num_pivots) {
      return STATUS_INVALID_STATE;
   }
   trunk_ondisk_pivot *pivot;
   platform_status rc = trunk_ondisk_node_read_pivot(handle, pivot_num, &pivot);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "%s():%d: ondisk_node_get_pivot() failed", __func__, __LINE__);
      return rc;
   }
   *bundle = trunk_ondisk_node_read_pivot_bundle(handle, pivot);
   return *bundle == NULL ? STATUS_INVALID_STATE : STATUS_OK;
}

static bool32
trunk_ondisk_bundle_readable(trunk_ondisk_bundle *bundle,
                             uint64               bytes_available,
                             bool32               allow_empty)
{
   if (bytes_available < sizeof(*bundle)
       || (!allow_empty && bundle->num_branches == 0)
       || bundle->num_branches > MAX_FILTERS
       || (uint64)bundle->num_branches * sizeof(bundle->branches[0])
             > bytes_available - sizeof(*bundle))
   {
      return FALSE;
   }
   if (!routing_filter_descriptor_is_valid(&bundle->maplet)) {
      return FALSE;
   }
   return TRUE;
}

static trunk_ondisk_bundle *
trunk_ondisk_node_read_pivot_bundle(trunk_ondisk_node_handle *handle,
                                    trunk_ondisk_pivot       *pivot)
{
   if (handle == NULL || page_handle_is_null(&handle->pivot_page)
       || pivot == NULL)
   {
      return NULL;
   }

   uint64    page_size  = handle->page_size;
   uintptr_t page_start = (uintptr_t)page_handle_data(&handle->pivot_page);
   uintptr_t pivot_addr = (uintptr_t)pivot;
   if (pivot_addr < page_start || pivot_addr - page_start > page_size
       || page_size - (pivot_addr - page_start) < sizeof(*pivot)
       || !trunk_ondisk_key_readable(handle, &pivot->key))
   {
      return NULL;
   }

   uint64 page_offset = pivot_addr - page_start;
   uint64 key_size    = sizeof_ondisk_key_data(&pivot->key);
   if (key_size > page_size - page_offset - sizeof(*pivot)) {
      return NULL;
   }
   uint64               bundle_offset = page_offset + sizeof(*pivot) + key_size;
   trunk_ondisk_bundle *bundle =
      (trunk_ondisk_bundle *)(page_handle_data(&handle->pivot_page)
                              + bundle_offset);
   return trunk_ondisk_bundle_readable(bundle, page_size - bundle_offset, TRUE)
             ? bundle
             : NULL;
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_bundle_at_offset(trunk_ondisk_node_handle *handle,
                                   uint64                    offset,
                                   trunk_ondisk_bundle     **out)
{
   *out               = NULL;
   uint64 page_size   = handle->page_size;
   uint64 extent_size = trunk_ondisk_node_metadata_size(handle);
   if (extent_size <= offset) {
      return STATUS_INVALID_STATE;
   }

   /* If there's not enough room for a bundle header, skip to the next
    * page. */
   if (page_size - (offset % page_size) < sizeof(trunk_ondisk_bundle)) {
      offset += page_size - (offset % page_size);
      if (extent_size <= offset) {
         return STATUS_INVALID_STATE;
      }
   }

   platform_status rc = trunk_ondisk_node_handle_setup_content_page(
      handle, offset, &handle->inflight_bundle_page);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: ondisk_node_handle_setup_content_page() "
                         "failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }
   trunk_ondisk_bundle *result =
      (trunk_ondisk_bundle *)(page_handle_data(&handle->inflight_bundle_page)
                              + offset
                              - content_page_offset(
                                 handle, &handle->inflight_bundle_page));

   uint64 page_offset =
      offset - content_page_offset(handle, &handle->inflight_bundle_page);
   if (page_size - page_offset < sizeof(*result)) {
      return STATUS_INVALID_STATE;
   }

   /* If there wasn't enough room for this bundle on this page, then we would
    * have zeroed the remaining bytes and put the bundle on the next page. */
   if (result->num_branches == 0) {
      offset += page_size - (offset % page_size);
      if (extent_size <= offset) {
         return STATUS_INVALID_STATE;
      }
      rc = trunk_ondisk_node_handle_setup_content_page(
         handle, offset, &handle->inflight_bundle_page);
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: ondisk_node_handle_setup_content_page() "
                            "failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         return rc;
      }
      result =
         (trunk_ondisk_bundle *)(page_handle_data(&handle->inflight_bundle_page)
                                 + offset
                                 - content_page_offset(
                                    handle, &handle->inflight_bundle_page));
      page_offset =
         offset - content_page_offset(handle, &handle->inflight_bundle_page);
   }
   if (!trunk_ondisk_bundle_readable(result, page_size - page_offset, FALSE)) {
      return STATUS_INVALID_STATE;
   }
   *out = result;
   return STATUS_OK;
}

/*
 * IN Parameters:
 * - state->handlep: the ondisk_node_handle
 * - state->work.node.offset: the offset of the bundle
 *
 * OUT Parameters:
 * - state->bndl: the bundle
 * - state->rc: the return code
 *
 * LOCAL Variables:
 * - state->work.node.page: Pointer to the page pointer in the handle to set up.
 * - state->work.node.cache_get_state: the state of the cache_get() operation
 */
MIGHT_WAIT static async_status
trunk_ondisk_node_bundle_at_offset_async(trunk_merge_lookup_async_state *state,
                                         uint64                          depth)
{
   uint64 page_size   = state->handlep->page_size;
   uint64 extent_size = trunk_ondisk_node_metadata_size(state->handlep);

   async_begin(state, depth);

   if (extent_size <= state->work.node.offset) {
      state->bndl = NULL;
      state->rc   = STATUS_INVALID_STATE;
      async_return(state);
   }

   /* If there's not enough room for a bundle header, skip to the next
    * page. */
   if (page_size - (state->work.node.offset % page_size)
       < sizeof(trunk_ondisk_bundle))
   {
      state->work.node.offset +=
         page_size - (state->work.node.offset % page_size);
      if (extent_size <= state->work.node.offset) {
         state->bndl = NULL;
         state->rc   = STATUS_INVALID_STATE;
         async_return(state);
      }
   }

   state->work.node.page = &state->handlep->inflight_bundle_page;
   async_await_subroutine(state,
                          trunk_ondisk_node_handle_setup_content_page_async);
   if (!SUCCESS(state->rc)) {
      platform_error_log("%s():%d: ondisk_node_handle_setup_content_page() "
                         "failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(state->rc));
      state->bndl = NULL;
      async_return(state);
   }
   state->bndl =
      (trunk_ondisk_bundle *)(page_handle_data(
                                 &state->handlep->inflight_bundle_page)
                              + state->work.node.offset
                              - content_page_offset(
                                 state->handlep,
                                 &state->handlep->inflight_bundle_page));
   uint64 page_offset =
      state->work.node.offset
      - content_page_offset(state->handlep,
                            &state->handlep->inflight_bundle_page);
   if (page_size - page_offset < sizeof(*state->bndl)) {
      state->bndl = NULL;
      state->rc   = STATUS_INVALID_STATE;
      async_return(state);
   }

   /* If there wasn't enough room for this bundle on this page, then we would
    * have zeroed the remaining bytes and put the bundle on the next page. */
   if (state->bndl->num_branches == 0) {
      state->work.node.offset +=
         page_size - (state->work.node.offset % page_size);
      if (extent_size <= state->work.node.offset) {
         state->bndl = NULL;
         state->rc   = STATUS_INVALID_STATE;
         async_return(state);
      }
      state->work.node.page = &state->handlep->inflight_bundle_page;
      async_await_subroutine(state,
                             trunk_ondisk_node_handle_setup_content_page_async);
      if (!SUCCESS(state->rc)) {
         platform_error_log("%s():%d: ondisk_node_handle_setup_content_page() "
                            "failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(state->rc));
         state->bndl = NULL;
         async_return(state);
      }
      state->bndl =
         (trunk_ondisk_bundle *)(page_handle_data(
                                    &state->handlep->inflight_bundle_page)
                                 + state->work.node.offset
                                 - content_page_offset(
                                    state->handlep,
                                    &state->handlep->inflight_bundle_page));
      page_offset = state->work.node.offset
                    - content_page_offset(
                       state->handlep, &state->handlep->inflight_bundle_page);
   }
   if (!trunk_ondisk_bundle_readable(
          state->bndl, page_size - page_offset, FALSE))
   {
      state->bndl = NULL;
      state->rc   = STATUS_INVALID_STATE;
      async_return(state);
   }
   state->rc = STATUS_OK;
   async_return(state);
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_get_first_inflight_bundle(trunk_ondisk_node_handle *handle,
                                            trunk_ondisk_bundle     **bndl)
{
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   if (header->num_inflight_bundles == 0) {
      *bndl = NULL;
      return header->inflight_bundles_offset == 0 ? STATUS_OK
                                                  : STATUS_INVALID_STATE;
   }
   uint64 offset = header->inflight_bundles_offset;
   uint64 table_end =
      sizeof(*header)
      + (uint64)header->num_pivots * sizeof(header->pivot_offsets[0]);
   if (offset < table_end || trunk_ondisk_node_metadata_size(handle) <= offset
       || offset <= header->pivot_offsets[header->num_pivots - 1])
   {
      *bndl = NULL;
      return STATUS_INVALID_STATE;
   }
   return trunk_ondisk_node_bundle_at_offset(handle, offset, bndl);
}

/*
 * IN Parameters:
 * - state->handlep: the ondisk_node_handle
 *
 * OUT Parameters:
 * - state->bndl: the bundle
 * - state->rc: the return code
 *
 * LOCAL Variables:
 * - state->work.node.offset: the offset of the bundle
 * - state->work.node.page: Pointer to the page pointer in the handle to set up.
 * - state->work.node.cache_get_state: the state of the cache_get() operation
 */
MIGHT_WAIT static async_status
trunk_ondisk_node_get_first_inflight_bundle_async(
   trunk_merge_lookup_async_state *state,
   uint64                          depth)
{
   async_begin(state, depth);

   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&state->handlep->header_page);
   if (header->num_inflight_bundles == 0) {
      state->bndl = NULL;
      state->rc   = header->inflight_bundles_offset == 0 ? STATUS_OK
                                                         : STATUS_INVALID_STATE;
      async_return(state);
   }
   state->work.node.offset = header->inflight_bundles_offset;
   uint64 table_end =
      sizeof(*header)
      + (uint64)header->num_pivots * sizeof(header->pivot_offsets[0]);
   if (state->work.node.offset < table_end
       || trunk_ondisk_node_metadata_size(state->handlep)
             <= state->work.node.offset
       || state->work.node.offset
             <= header->pivot_offsets[header->num_pivots - 1])
   {
      state->bndl = NULL;
      state->rc   = STATUS_INVALID_STATE;
      async_return(state);
   }
   async_await_subroutine(state, trunk_ondisk_node_bundle_at_offset_async);
   async_return(state);
}


MIGHT_WAIT static platform_status
trunk_ondisk_node_get_next_inflight_bundle(trunk_ondisk_node_handle *handle,
                                           trunk_ondisk_bundle      *bundle,
                                           trunk_ondisk_bundle     **next)
{
   uint64 offset = ((char *)bundle)
                   - page_handle_data(&handle->inflight_bundle_page)
                   + content_page_offset(handle, &handle->inflight_bundle_page)
                   + sizeof_trunk_ondisk_bundle(bundle);
   return trunk_ondisk_node_bundle_at_offset(handle, offset, next);
}

/*
 * IN Parameters:
 * - state->handlep: the ondisk_node_handle
 *
 * IN/OUT Parameters:
 * - state->bndl: the bundle
 *
 * OUT Parameters:
 * - state->rc: the return code
 *
 * LOCAL Variables:
 * - state->work.node.offset: the offset of the bundle
 * - state->work.node.page: Pointer to the page pointer in the handle to set up.
 * - state->work.node.cache_get_state: the state of the cache_get() operation
 */
MIGHT_WAIT static async_status
trunk_ondisk_node_get_next_inflight_bundle_async(
   trunk_merge_lookup_async_state *state,
   uint64                          depth)
{
   async_begin(state, depth);
   state->work.node.offset =
      ((char *)state->bndl)
      - page_handle_data(&state->handlep->inflight_bundle_page)
      + content_page_offset(state->handlep,
                            &state->handlep->inflight_bundle_page)
      + sizeof_trunk_ondisk_bundle(state->bndl);
   async_await_subroutine(state, trunk_ondisk_node_bundle_at_offset_async);
   async_return(state);
}

MIGHT_WAIT static platform_status
trunk_pivot_deserialize(const trunk_context      *context,
                        bool32                    materialize,
                        platform_heap_id          hid,
                        trunk_ondisk_node_handle *handle,
                        uint64                    i,
                        trunk_pivot             **pivot)
{
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle->header_page);
   *pivot = NULL;
   trunk_ondisk_pivot *odp;
   platform_status     rc = trunk_ondisk_node_read_pivot(handle, i, &odp);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "%s():%d: ondisk_node_get_pivot() failed", __func__, __LINE__);
      return rc;
   }
   uint64 inflight_bundle_start;
   if (i < header->num_pivots - 1) {
      inflight_bundle_start =
         header->num_inflight_bundles - odp->num_live_inflight_bundles;
   } else {
      inflight_bundle_start = 0;
   }
   key stored = trunk_ondisk_pivot_key(odp);
   DECLARE_AUTO_KEY_BUFFER(logical, hid);
   key k = stored;
   if (stored.is_blob) {
      btree_config cfg = trunk_blob_key_config(context, handle);
      rc               = btree_key_validate(&cfg, stored);
      if (SUCCESS(rc) && materialize) {
         rc = btree_key_materialize(&cfg, stored, &logical);
         k  = key_buffer_key(&logical);
      }
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   *pivot = trunk_pivot_create_with_blob(hid,
                                         k,
                                         odp->child_addr,
                                         inflight_bundle_start,
                                         odp->stats,
                                         odp->stats,
                                         stored,
                                         header->blob_key_prefix_size);
   return *pivot == NULL ? STATUS_NO_MEMORY : STATUS_OK;
}

static platform_status
bundle_deserialize(bundle *bndl, platform_heap_id hid, trunk_ondisk_bundle *odb)
{
   bundle_init(bndl, hid);
   platform_status rc =
      vector_ensure_capacity(&bndl->branches, odb->num_branches);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      bundle_deinit(bndl);
      return rc;
   }

   bndl->maplet = odb->maplet;

   for (uint64 i = 0; i < odb->num_branches; i++) {
      rc = btree_validate_root(odb->branches[i].addr,
                               odb->branches[i].format,
                               trunk_ondisk_bundle_branch_type(odb));
      if (!SUCCESS(rc)) {
         bundle_deinit(bndl);
         return rc;
      }
      rc = vector_append(&bndl->branches, odb->branches[i]);
      platform_assert_status_ok(rc);
   }

   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_node_deserialize_internal(const trunk_context *context,
                                uint64               addr,
                                trunk_node          *result,
                                bool32               materialize)
{
   platform_status          rc;
   trunk_ondisk_node_handle handle;

   rc = trunk_ondisk_node_handle_init(&handle, context->cc, addr);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: ondisk_node_handle_init() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }
   trunk_ondisk_node *header =
      (trunk_ondisk_node *)page_handle_data(&handle.header_page);

   trunk_pivot_vector pivots;
   bundle_vector      inflight_bundles;
   bundle_vector      pivot_bundles;
   vector_init(&pivots, PROCESS_PRIVATE_HEAP_ID);
   vector_init(&inflight_bundles, PROCESS_PRIVATE_HEAP_ID);
   vector_init(&pivot_bundles, PROCESS_PRIVATE_HEAP_ID);

   rc = vector_ensure_capacity(&pivots, header->num_pivots);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup;
   }
   rc = vector_ensure_capacity(&pivot_bundles, header->num_pivots - 1);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup;
   }
   rc = vector_ensure_capacity(&inflight_bundles, header->num_inflight_bundles);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup;
   }

   for (uint64 i = 0; i < header->num_pivots; i++) {
      trunk_pivot *imp;
      rc = trunk_pivot_deserialize(
         context, materialize, PROCESS_PRIVATE_HEAP_ID, &handle, i, &imp);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "%s():%d: pivot_deserialize() failed", __func__, __LINE__);
         goto cleanup;
      }
      rc = vector_append(&pivots, imp);
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: vector_append() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         trunk_pivot_destroy(imp, PROCESS_PRIVATE_HEAP_ID);
         goto cleanup;
      }
   }

   for (uint64 i = 0; i < header->num_pivots - 1; i++) {
      trunk_ondisk_bundle *odb;
      rc = trunk_ondisk_node_get_pivot_bundle(&handle, i, &odb);
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: ondisk_node_get_pivot_bundle() failed",
                            __func__,
                            __LINE__);
         goto cleanup;
      }
      rc = VECTOR_EMPLACE_APPEND(
         &pivot_bundles, bundle_deserialize, PROCESS_PRIVATE_HEAP_ID, odb);
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: VECTOR_EMPLACE_APPEND() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         goto cleanup;
      }
   }

   if (0 < header->num_inflight_bundles) {
      trunk_ondisk_bundle *odb = NULL;
      rc = trunk_ondisk_node_get_first_inflight_bundle(&handle, &odb);
      if (!SUCCESS(rc)) {
         goto cleanup;
      }
      for (uint64 i = 0; i < header->num_inflight_bundles; i++) {
         if (odb == NULL) {
            platform_error_log(
               "%s():%d: ondisk_node_get_first_inflight_bundle() failed",
               __func__,
               __LINE__);
            rc = STATUS_IO_ERROR;
            goto cleanup;
         }
         rc = VECTOR_EMPLACE_APPEND(&inflight_bundles,
                                    bundle_deserialize,
                                    PROCESS_PRIVATE_HEAP_ID,
                                    odb);
         if (!SUCCESS(rc)) {
            platform_error_log("%s():%d: VECTOR_EMPLACE_APPEND() failed: %s",
                               __func__,
                               __LINE__,
                               platform_status_to_string(rc));
            goto cleanup;
         }
         if (i + 1 < header->num_inflight_bundles) {
            rc = trunk_ondisk_node_get_next_inflight_bundle(&handle, odb, &odb);
            if (!SUCCESS(rc)) {
               goto cleanup;
            }
         }
      }
   }

   uint64 height          = header->height;
   uint64 num_old_bundles = header->num_inflight_bundles;
   trunk_ondisk_node_handle_deinit(&handle);

   vector_reverse(&inflight_bundles);

   trunk_node_init(
      result, height, pivots, pivot_bundles, num_old_bundles, inflight_bundles);

   bool32 encoded = FALSE;
   if (!materialize) {
      for (uint64 i = 0; i < vector_length(&result->pivots); i++) {
         encoded |= trunk_pivot_key(vector_get(&result->pivots, i)).is_blob;
      }
   }
   bool32 well_formed =
      encoded
      || (trunk_node_is_leaf(result)
             ? trunk_node_is_well_formed_leaf(context->cfg->data_cfg, result)
             : trunk_node_is_well_formed_index(context->cfg->data_cfg, result));
   if (!well_formed) {
      trunk_node_deinit(result, context);
      return STATUS_INVALID_STATE;
   }

   return STATUS_OK;

cleanup:
   VECTOR_APPLY_TO_ELTS(&pivots, trunk_pivot_destroy, PROCESS_PRIVATE_HEAP_ID);
   VECTOR_APPLY_TO_PTRS(&pivot_bundles, bundle_deinit);
   VECTOR_APPLY_TO_PTRS(&inflight_bundles, bundle_deinit);
   vector_deinit(&pivots);
   vector_deinit(&pivot_bundles);
   vector_deinit(&inflight_bundles);
   trunk_ondisk_node_handle_deinit(&handle);
   return rc;
}

MIGHT_WAIT static platform_status
trunk_node_deserialize(const trunk_context *context,
                       uint64               addr,
                       trunk_node          *result)
{
   return trunk_node_deserialize_internal(context, addr, result, TRUE);
}

MIGHT_WAIT static platform_status
bundle_inc_all_branch_refs(const trunk_context *context, bundle *bndl)
{
   for (uint64 i = 0; i < vector_length(&bndl->branches); i++) {
      branch_ref      bref = vector_get(&bndl->branches, i);
      platform_status rc   = btree_inc_ref(
         context->cc, context->cfg->btree_cfg, branch_ref_addr(bref));
      if (!SUCCESS(rc)) {
         // The remaining entries are borrowed; release only our acquired
         // prefix.
         for (uint64 j = 0; j < i; j++) {
            btree_dec_ref(context->cc,
                          context->cfg->btree_cfg,
                          branch_ref_addr(vector_get(&bndl->branches, j)),
                          bundle_branch_type(bndl));
         }
         return rc;
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static void
bundle_dec_all_branch_refs(const trunk_context *context, bundle *bndl)
{
   page_type type = bundle_branch_type(bndl);
   for (uint64 i = 0; i < vector_length(&bndl->branches); i++) {
      branch_ref bref = vector_get(&bndl->branches, i);
      btree_dec_ref(
         context->cc, context->cfg->btree_cfg, branch_ref_addr(bref), type);
   }
}

MIGHT_WAIT static platform_status
bundle_inc_all_refs(trunk_context *context, bundle *bndl)
{
   bool32 has_maplet =
      !routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER);
   if (!has_maplet) {
      platform_assert(vector_length(&bndl->branches) <= 1);
   } else {
      platform_status rc = routing_filter_inc_ref(context->cc, &bndl->maplet);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   platform_status rc = bundle_inc_all_branch_refs(context, bndl);
   if (!SUCCESS(rc) && has_maplet) {
      routing_filter_dec_ref(context->cc, &bndl->maplet);
   }
   return rc;
}

MIGHT_WAIT static void
bundle_dec_all_refs(trunk_context *context, bundle *bndl)
{
   if (routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER)) {
      platform_assert(vector_length(&bndl->branches) <= 1);
   } else {
      routing_filter_dec_ref(context->cc, &bndl->maplet);
   }
   bundle_dec_all_branch_refs(context, bndl);
}

// static void
// trunk_ondisk_node_wait_for_readers(trunk_context *context, uint64 addr)
// {
//    page_handle *page    = cache_get(context->cc, addr, TRUE,
//    PAGE_TYPE_TRUNK); bool32       success = cache_try_claim(context->cc,
//    page); platform_assert(success); cache_lock(context->cc, page);
//    cache_unlock(context->cc, page);
//    cache_unclaim(context->cc, page);
//    cache_unget(context->cc, page);
// }

/* Each serialized node owns its blob roots and its tail extents. Tails in the
 * node's own extent need no additional reference; overflow extents are owned
 * once per node, even when several pivots use them. */
typedef VECTOR(uint64) trunk_tail_extent_vector;

MIGHT_WAIT static platform_status
trunk_node_blob_references(const trunk_context *context,
                           trunk_node          *node,
                           uint64               node_addr,
                           bool32               recover)
{
   trunk_tail_extent_vector tails;
   vector_init(&tails, PROCESS_PRIVATE_HEAP_ID);
   platform_status rc          = STATUS_OK;
   uint64          extent_size = cache_extent_size(context->cc);
   for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
      trunk_pivot *pvt    = vector_get(&node->pivots, i);
      key          stored = trunk_pivot_blob_key(pvt);
      if (!stored.is_blob) {
         continue;
      }
      uint64      prefix     = pvt->blob_key_prefix_size;
      slice       descriptor = slice_create(key_length(stored) - prefix,
                                      (const char *)key_data(stored) + prefix);
      parsed_blob parsed;
      rc = blob_parse_descriptor(context->cc, descriptor, &parsed);
      if (!SUCCESS(rc)) {
         goto out;
      }
      for (uint64 j = 0; j < ARRAY_SIZE(parsed.leftovers); j++) {
         if (parsed.leftovers[j].length == 0) {
            continue;
         }
         uint64 addr = parsed.leftovers[j].addr / extent_size * extent_size;
         if (addr == node_addr) {
            continue;
         }
         bool32 seen = FALSE;
         for (uint64 k = 0; k < vector_length(&tails); k++) {
            seen |= addr == vector_get(&tails, k);
         }
         if (!seen) {
            rc = vector_append(&tails, addr);
            if (!SUCCESS(rc)) {
               goto out;
            }
         }
      }
   }
   for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
      trunk_pivot *pvt    = vector_get(&node->pivots, i);
      key          stored = trunk_pivot_blob_key(pvt);
      if (!stored.is_blob) {
         continue;
      }
      uint64          prefix     = pvt->blob_key_prefix_size;
      slice           descriptor = slice_create(key_length(stored) - prefix,
                                      (const char *)key_data(stored) + prefix);
      parsed_blob     parsed;
      platform_status parse_rc =
         blob_parse_descriptor(context->cc, descriptor, &parsed);
      platform_assert_status_ok(parse_rc);
      for (uint64 j = 0; j < parsed.num_extents; j++) {
         blob_ref        ref    = blob_get_ref(context->cc, &parsed, j);
         platform_status ref_rc = recover ? blob_ref_recover(context->cc, ref)
                                          : blob_ref_release(context->cc, ref);
         if (SUCCESS(rc)) {
            rc = ref_rc;
         }
         if (recover && !SUCCESS(rc)) {
            goto out;
         }
      }
   }
   for (uint64 i = 0; i < vector_length(&tails); i++) {
      uint64          addr    = vector_get(&tails, i);
      platform_status tail_rc = STATUS_OK;
      if (recover) {
         tail_rc = allocator_recovery_record_reference(
            context->al, addr, PAGE_TYPE_BLOB);
      } else {
         refcount ref = allocator_dec_ref(context->al, addr, PAGE_TYPE_BLOB);
         if (ref == AL_NO_REFS) {
            cache_extent_discard(context->cc, addr, PAGE_TYPE_BLOB);
            ref = allocator_dec_ref(context->al, addr, PAGE_TYPE_BLOB);
            platform_assert(ref == AL_FREE);
         }
      }
      if (SUCCESS(rc)) {
         rc = tail_rc;
      }
      if (recover && !SUCCESS(rc)) {
         goto out;
      }
   }
out:
   vector_deinit(&tails);
   return rc;
}

MIGHT_WAIT static platform_status
trunk_node_materialize_keys(const trunk_context *context, trunk_node *node)
{
   for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
      trunk_pivot *pvt = vector_get(&node->pivots, i);
      if (!pvt->key.is_blob) {
         continue;
      }
      btree_config cfg         = *context->cfg->btree_cfg;
      cfg.cc                   = context->cc;
      cfg.blob_key_prefix_size = pvt->blob_key_prefix_size;
      DECLARE_AUTO_KEY_BUFFER(logical, PROCESS_PRIVATE_HEAP_ID);
      platform_status rc = btree_key_materialize(&cfg, pvt->key, &logical);
      if (!SUCCESS(rc)) {
         return rc;
      }
      trunk_pivot *replacement =
         trunk_pivot_create_with_blob(PROCESS_PRIVATE_HEAP_ID,
                                      key_buffer_key(&logical),
                                      pvt->child_addr,
                                      pvt->inflight_bundle_start,
                                      pvt->prereceive_stats,
                                      pvt->stats,
                                      trunk_pivot_blob_key(pvt),
                                      pvt->blob_key_prefix_size);
      if (replacement == NULL) {
         return STATUS_NO_MEMORY;
      }
      *vector_get_ptr(&node->pivots, i) = replacement;
      trunk_pivot_destroy(pvt, PROCESS_PRIVATE_HEAP_ID);
   }
   bool32 valid =
      trunk_node_is_leaf(node)
         ? trunk_node_is_well_formed_leaf(context->cfg->data_cfg, node)
         : trunk_node_is_well_formed_index(context->cfg->data_cfg, node);
   return valid ? STATUS_OK : STATUS_INVALID_STATE;
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_dec_ref(trunk_context *context, uint64 addr);

MIGHT_WAIT static platform_status
trunk_ondisk_node_dec_ref_at_height(trunk_context *context,
                                    uint64         addr,
                                    uint64         expected_height);

/* Prerequisite: addr must be in the AL_NO_REFS state. */
MIGHT_WAIT static platform_status
trunk_ondisk_node_gc(trunk_context *context,
                     uint64         addr,
                     uint64         expected_height)
{
   trunk_node      node;
   platform_status rc =
      trunk_node_deserialize_internal(context, addr, &node, FALSE);
   if (SUCCESS(rc)) {
      rc = trunk_node_validate_expected_height(&node, expected_height);
      bool32 topology_valid = SUCCESS(rc);

      /*
       * Validate every edge before dropping any child reference.  This avoids
       * partially following a corrupt graph and, in particular, rejects a
       * self-cycle before decrementing the node that is already being freed.
       */
      if (topology_valid && !trunk_node_is_leaf(&node)) {
         for (uint64 i = 0; i < vector_length(&node.pivots) - 1; i++) {
            trunk_pivot             *pvt = vector_get(&node.pivots, i);
            trunk_ondisk_node_handle child_handle;
            rc = trunk_ondisk_node_handle_init(
               &child_handle, context->cc, pvt->child_addr);
            if (!SUCCESS(rc)) {
               break;
            }
            rc = trunk_ondisk_node_check_expected_height(
               &child_handle, trunk_node_height(&node) - 1);
            trunk_ondisk_node_handle_deinit(&child_handle);
            if (!SUCCESS(rc)) {
               break;
            }
         }
         topology_valid = SUCCESS(rc);
      }
      if (topology_valid && !trunk_node_is_leaf(&node)) {
         for (uint64 i = 0; i < vector_length(&node.pivots) - 1; i++) {
            trunk_pivot    *pvt      = vector_get(&node.pivots, i);
            platform_status child_rc = trunk_ondisk_node_dec_ref_at_height(
               context, pvt->child_addr, trunk_node_height(&node) - 1);
            if (SUCCESS(rc) && !SUCCESS(child_rc)) {
               rc = child_rc;
            }
         }
      }
      if (topology_valid) {
         for (uint64 i = 0; i < vector_length(&node.pivot_bundles); i++) {
            bundle *bndl = vector_get_ptr(&node.pivot_bundles, i);
            bundle_dec_all_refs(context, bndl);
         }
         for (uint64 i = 0; i < vector_length(&node.inflight_bundles); i++) {
            bundle *bndl = vector_get_ptr(&node.inflight_bundles, i);
            bundle_dec_all_refs(context, bndl);
         }
      }
      if (topology_valid) {
         platform_status blob_rc =
            trunk_node_blob_references(context, &node, addr, FALSE);
         if (SUCCESS(rc)) {
            rc = blob_rc;
         }
      }
      trunk_node_deinit(&node, context);
   } else {
      platform_error_log("%s():%d: node_deserialize() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
   }
   cache_extent_discard(context->cc, addr, PAGE_TYPE_TRUNK);
   allocator_dec_ref(context->al, addr, PAGE_TYPE_TRUNK);
   return rc;
}

MIGHT_WAIT static void
pending_gcs_lock(trunk_context *context)
{
   might_yield();
   yield_waiter waiter = YIELD_WAITER_WITH_BACKOFF(0, 0);
   while (__sync_lock_test_and_set(&context->pending_gcs_lock, 1)) {
      yield_wait(&waiter);
   }
}

static void
pending_gcs_unlock(trunk_context *context)
{
   __sync_lock_release(&context->pending_gcs_lock);
}

static void
trunk_record_allocator_cleanup_error(trunk_context *context, platform_status rc)
{
   if (!SUCCESS(rc)) {
      (void)__sync_bool_compare_and_swap(
         &context->allocator_cleanup_status.r, STATUS_OK.r, rc.r);
   }
}

static platform_status
trunk_ondisk_node_dec_ref_at_height(trunk_context *context,
                                    uint64         addr,
                                    uint64         expected_height)
{
   refcount ref = allocator_dec_ref(context->al, addr, PAGE_TYPE_TRUNK);
   if (ref == AL_NO_REFS) {
      if (cache_in_use(context->cc, addr)) {
         pending_gc *pgc = TYPED_MALLOC(context->hid, pgc);
         if (pgc == NULL) {
            platform_error_log("%s():%d: TYPED_MALLOC() failed.  We're gonna "
                               "leak some disk space.",
                               __func__,
                               __LINE__);
            return STATUS_NO_MEMORY;
         }
         pgc->addr            = addr;
         pgc->expected_height = expected_height;
         pgc->next            = NULL;

         pending_gcs_lock(context);
         if (context->pending_gcs_tail == NULL) {
            context->pending_gcs      = pgc;
            context->pending_gcs_tail = pgc;
         } else {
            context->pending_gcs_tail->next = pgc;
            context->pending_gcs_tail       = pgc;
         }
         pending_gcs_unlock(context);

      } else {
         return trunk_ondisk_node_gc(context, addr, expected_height);
      }
   }
   return STATUS_OK;
}

static platform_status
trunk_ondisk_node_dec_ref(trunk_context *context, uint64 addr)
{
   return trunk_ondisk_node_dec_ref_at_height(
      context, addr, TRUNK_HEIGHT_UNKNOWN);
}

MIGHT_WAIT static platform_status
trunk_addr_inc_ref(allocator *al, uint64 addr)
{
   return allocator_inc_ref(al, addr, NULL);
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_inc_ref(trunk_context *context, uint64 addr)
{
   return trunk_addr_inc_ref(context->al, addr);
}

MIGHT_WAIT static platform_status
trunk_node_inc_all_refs(trunk_context *context, trunk_node *node)
{
   platform_status rc             = STATUS_OK;
   uint64          children       = 0;
   uint64          pivots         = 0;
   uint64          inflight_start = trunk_node_first_live_inflight_bundle(node);
   uint64          inflight       = inflight_start;
   if (!trunk_node_is_leaf(node)) {
      for (; children < vector_length(&node->pivots) - 1; children++) {
         trunk_pivot *pvt = vector_get(&node->pivots, children);
         rc               = trunk_ondisk_node_inc_ref(context, pvt->child_addr);
         if (!SUCCESS(rc)) {
            goto rollback;
         }
      }
   }
   for (; pivots < vector_length(&node->pivot_bundles); pivots++) {
      rc = bundle_inc_all_refs(context,
                               vector_get_ptr(&node->pivot_bundles, pivots));
      if (!SUCCESS(rc)) {
         goto rollback;
      }
   }
   for (; inflight < vector_length(&node->inflight_bundles); inflight++) {
      rc = bundle_inc_all_refs(
         context, vector_get_ptr(&node->inflight_bundles, inflight));
      if (!SUCCESS(rc)) {
         goto rollback;
      }
   }
   return STATUS_OK;

rollback:
   // A failed bundle has already unwound its own acquisitions. No reference
   // at or beyond these cursors belongs to this attempted node serialization.
   for (uint64 i = inflight_start; i < inflight; i++) {
      bundle_dec_all_refs(context, vector_get_ptr(&node->inflight_bundles, i));
   }
   for (uint64 i = 0; i < pivots; i++) {
      bundle_dec_all_refs(context, vector_get_ptr(&node->pivot_bundles, i));
   }
   for (uint64 i = 0; i < children; i++) {
      trunk_pivot    *pvt = vector_get(&node->pivots, i);
      platform_status cleanup_rc =
         trunk_ondisk_node_dec_ref(context, pvt->child_addr);
      trunk_record_allocator_cleanup_error(context, cleanup_rc);
   }
   return rc;
}

/*
 * -----------------------------------------------------------------------------
 * Crash-recovery allocator-reference rebuild.
 *
 * Reconstruct every allocator reference the tree at a durable root holds,
 * without consulting the refcount map -- the map is what this is rebuilding,
 * and before allocator_recovery_begin() it does not even exist.
 *
 * Two constraints shape the walk.
 *
 * The first is that reading a node requires having already recorded a reference
 * to it.  cache_get() insists a page belong to an allocated extent, and to a
 * map under construction an extent counts as allocated only once something has
 * recorded a reference to it.  So each node records all of its children before
 * descending into any of them.
 *
 * The second is that the map doubles as the set of things already visited,
 * which is what makes a separate visited set unnecessary.  A zero refcount
 * means nothing has reached an item yet and its interior still has to be
 * enumerated; a nonzero one means something already did that, and all a further
 * reference adds is multiplicity.  Sharing is routine here -- a flush hands one
 * branch to every child it pushes down to.
 * -----------------------------------------------------------------------------
 */

/*
 * The references one bundle holds: its maplet, and each of its branches.
 * Mirrors bundle_inc_all_refs(), including its rule that a null maplet is not a
 * reference to anything.
 */
MIGHT_WAIT static platform_status
trunk_recover_bundle_refs(const trunk_context *context, bundle *bndl)
{
   if (!routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER)) {
      platform_status rc =
         routing_filter_recover_allocations(context->cc, &bndl->maplet);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }

   page_type type = bundle_branch_type(bndl);
   for (uint64 i = 0; i < vector_length(&bndl->branches); i++) {
      branch_ref      bref = vector_get(&bndl->branches, i);
      platform_status rc   = btree_recover_allocations(context->cc,
                                                     context->cfg->btree_cfg,
                                                     branch_ref_addr(bref),
                                                     bref.format,
                                                     type);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_recover_node_refs(const trunk_context *context,
                        uint64               addr,
                        uint64               expected_height);

/*
 * The references the subtree rooted at addr holds.  A reference for addr itself
 * must already have been recorded -- see the section comment -- which is why
 * the caller records it and each level records its children.
 */
static platform_status
trunk_recover_node_refs(const trunk_context *context,
                        uint64               addr,
                        uint64               expected_height)
{
   trunk_node      node;
   platform_status rc =
      trunk_node_deserialize_internal(context, addr, &node, FALSE);
   if (!SUCCESS(rc)) {
      platform_error_log("trunk_recover_node_refs: cannot read node %lu: %s\n",
                         addr,
                         platform_status_to_string(rc));
      return rc;
   }
   rc = trunk_node_validate_expected_height(&node, expected_height);
   if (!SUCCESS(rc)) {
      trunk_node_deinit(&node, context);
      return rc;
   }

   rc = trunk_node_blob_references(context, &node, addr, TRUE);
   if (SUCCESS(rc)) {
      rc = trunk_node_materialize_keys(context, &node);
   }
   if (!SUCCESS(rc)) {
      trunk_node_deinit(&node, context);
      return rc;
   }

   uint64 num_children =
      trunk_node_is_leaf(&node) ? 0 : vector_length(&node.pivots) - 1;

   for (uint64 i = 0; i < num_children && SUCCESS(rc); i++) {
      trunk_pivot *pvt = vector_get(&node.pivots, i);
      /*
       * Sampled before recording, because recording is what makes a child look
       * visited.  Only the reference that discovers a child descends into it:
       * going down twice would count everything beneath it twice, and a node
       * holds one reference to its branches however many parents it has.
       */
      bool32 unvisited =
         allocator_get_refcount(context->al, pvt->child_addr) == AL_FREE;
      rc = allocator_recovery_record_reference(
         context->al, pvt->child_addr, PAGE_TYPE_TRUNK);
      if (SUCCESS(rc)) {
         /* Legal now, and only now, to read the referenced child. */
         trunk_ondisk_node_handle child_handle;
         rc = trunk_ondisk_node_handle_init(
            &child_handle, context->cc, pvt->child_addr);
         if (SUCCESS(rc)) {
            rc = trunk_ondisk_node_check_expected_height(
               &child_handle, trunk_node_height(&node) - 1);
            trunk_ondisk_node_handle_deinit(&child_handle);
         }
      }
      if (SUCCESS(rc) && unvisited) {
         rc = trunk_recover_node_refs(
            context, pvt->child_addr, trunk_node_height(&node) - 1);
      }
   }

   uint64 num_pivot_bundles = vector_length(&node.pivot_bundles);
   for (uint64 i = 0; i < num_pivot_bundles && SUCCESS(rc); i++) {
      rc = trunk_recover_bundle_refs(context,
                                     vector_get_ptr(&node.pivot_bundles, i));
   }
   /*
    * From 0, not from trunk_node_first_live_inflight_bundle(): serialization
    * writes only the live bundles, so every bundle a node read back from disk
    * holds is one it references.  trunk_ondisk_node_gc() drops them the same
    * way.
    */
   for (uint64 i = 0; i < vector_length(&node.inflight_bundles) && SUCCESS(rc);
        i++)
   {
      rc = trunk_recover_bundle_refs(context,
                                     vector_get_ptr(&node.inflight_bundles, i));
   }

   trunk_node_deinit(&node, context);
   return rc;
}

platform_status
trunk_recover_allocations(const trunk_config *cfg,
                          cache              *cc,
                          platform_heap_id    hid,
                          uint64              root_addr)
{
   if (root_addr == 0) {
      return STATUS_OK; // nothing has ever been incorporated
   }

   /*
    * Taken from the cache rather than accepted as a parameter: the branch and
    * filter walks reach the allocator through the cache (mini_recover_
    * references()), so accepting a second one would just create something for
    * them to disagree with.
    */
   allocator *al = cache_get_allocator(cc);

   /*
    * Just enough context for the read path: deserialization needs the cache,
    * and the walk needs the btree config to turn a branch address into a
    * metadata head.  A real trunk_context cannot exist yet -- building one
    * takes a reference on the root, and there is no map yet to take it in.
    */
   trunk_context context = {
      .cfg = cfg,
      .cc  = cc,
      .al  = al,
      .hid = hid,
   };

   // The reference the durable record itself holds on the root.
   platform_status rc =
      allocator_recovery_record_reference(al, root_addr, PAGE_TYPE_TRUNK);
   if (!SUCCESS(rc)) {
      platform_error_log("trunk_recover_allocations: cannot record the root "
                         "%lu: %s\n",
                         root_addr,
                         platform_status_to_string(rc));
      return rc;
   }
   return trunk_recover_node_refs(&context, root_addr, TRUNK_HEIGHT_UNKNOWN);
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_ref_inc(const ondisk_ref *ref)
{
   trunk_context *context = (trunk_context *)ref->arg;
   debug_assert(ref->type == PAGE_TYPE_TRUNK);
   return trunk_ondisk_node_inc_ref(context, ref->addr);
}

MIGHT_WAIT static void
trunk_ondisk_node_ref_dec(const ondisk_ref *ref)
{
   trunk_context *context = (trunk_context *)ref->arg;
   debug_assert(ref->type == PAGE_TYPE_TRUNK);
   platform_status rc = trunk_ondisk_node_dec_ref(context, ref->addr);
   trunk_record_allocator_cleanup_error(context, rc);
}

MIGHT_WAIT static platform_status
trunk_ondisk_node_ref_create(trunk_context          *context,
                             key                     k,
                             uint64                  child_addr,
                             bool32                  adopt,
                             trunk_ondisk_node_ref **out)
{
   *out                       = NULL;
   platform_heap_id       hid = context->hid;
   trunk_ondisk_node_ref *result =
      TYPED_FLEXIBLE_STRUCT_ZALLOC(hid, result, bytes, key_length(k));
   if (result == NULL) {
      platform_error_log(
         "%s():%d: TYPED_FLEXIBLE_STRUCT_ZALLOC() failed", __func__, __LINE__);
      return STATUS_NO_MEMORY;
   }
   if (adopt) {
      ondisk_ref_init_adopt(&result->ref,
                            context->cc,
                            child_addr,
                            PAGE_TYPE_TRUNK,
                            context,
                            trunk_ondisk_node_ref_inc,
                            trunk_ondisk_node_ref_dec);
   } else {
      platform_status rc = ondisk_ref_init(&result->ref,
                                           context->cc,
                                           child_addr,
                                           PAGE_TYPE_TRUNK,
                                           context,
                                           trunk_ondisk_node_ref_inc,
                                           trunk_ondisk_node_ref_dec);
      if (!SUCCESS(rc)) {
         // Initialization did not acquire ownership. Never deinit this wrapper.
         platform_free(hid, result);
         return rc;
      }
   }
   result->key = k;
   if (key_is_user_key(k)) {
      memcpy(result->bytes, key_data(k), key_length(k));
      result->key.user_slice = slice_create(key_length(k), result->bytes);
   }
   *out = result;
   return STATUS_OK;
}

MIGHT_WAIT static void
trunk_ondisk_node_ref_destroy(trunk_ondisk_node_ref *odnref,
                              trunk_context         *context,
                              platform_heap_id       hid)
{
   debug_assert(ondisk_ref_is_null(&odnref->ref) || odnref->ref.arg == context);
   ondisk_ref_deinit(&odnref->ref);
   platform_free(hid, odnref);
}

static trunk_pivot *
trunk_pivot_create_from_ondisk_node_ref(trunk_ondisk_node_ref *odnref,
                                        platform_heap_id       hid)
{
   return trunk_pivot_create(hid,
                             odnref->key,
                             odnref->ref.addr,
                             0,
                             TRUNK_STATS_ZERO,
                             TRUNK_STATS_ZERO);
}

static uint64
bundle_ondisk_size(bundle *bndl)
{
   return trunk_ondisk_bundle_size(vector_length(&bndl->branches));
}

static void
pivot_serialize(trunk_context      *context,
                trunk_node         *node,
                uint64              pivot_num,
                key                 stored,
                trunk_ondisk_pivot *dest)
{
   trunk_pivot *pvt = vector_get(&node->pivots, pivot_num);
   platform_assert(trunk_pivot_stats_are_nonnegative(pvt->stats));
   dest->stats      = pvt->stats;
   dest->child_addr = pvt->child_addr;
   if (pivot_num < vector_length(&node->pivots) - 1) {
      dest->num_live_inflight_bundles =
         vector_length(&node->inflight_bundles) - pvt->inflight_bundle_start;
   } else {
      dest->num_live_inflight_bundles = 0;
   }
   copy_key_to_ondisk_key(&dest->key, stored);
}

static void
bundle_serialize(bundle *bndl, trunk_ondisk_bundle *dest)
{
   dest->maplet       = bndl->maplet;
   dest->num_branches = vector_length(&bndl->branches);
   for (uint64 i = 0; i < dest->num_branches; i++) {
      dest->branches[i] = vector_get(&bndl->branches, i);
   }
}

MIGHT_WAIT static platform_status
trunk_node_serialize_maybe_setup_next_page(cache        *cc,
                                           uint64        required_space,
                                           page_handle  *header_page,
                                           page_handle **current_page,
                                           page_handle  *current_storage,
                                           uint64       *page_offset)
{
   uint64 page_size   = cache_page_size(cc);
   uint64 extent_size = cache_extent_size(cc);

   if (page_size < required_space) {
      platform_error_log(
         "%s():%d: required_space too large", __func__, __LINE__);
      return STATUS_LIMIT_EXCEEDED;
   }

   if (page_size < *page_offset + required_space) {
      uint64 addr = page_handle_addr(*current_page) + page_size;
      if (extent_size <= addr - page_handle_addr(header_page)) {
         platform_error_log(
            "%s():%d: extent_size too small", __func__, __LINE__);
         return STATUS_LIMIT_EXCEEDED;
      }
      memset(page_handle_data(*current_page) + *page_offset,
             0,
             page_size - *page_offset);
      if (*current_page != header_page) {
         cache_unlock(cc, *current_page);
         cache_unclaim(cc, *current_page);
         cache_unget(cc, *current_page);
      }
      *current_page = cache_alloc(cc, addr, PAGE_TYPE_TRUNK, current_storage);
      if (*current_page == NULL) {
         platform_error_log(
            "%s():%d: cache_alloc() failed", __func__, __LINE__);
         return STATUS_NO_MEMORY;
      }
      *page_offset = 0;
   }

   return STATUS_OK;
}

// For debugging
static uint64 max_pivots                   = 0;
static uint64 max_inflight_bundles         = 0;
static uint64 max_inflight_bundle_branches = 0;
static uint64 max_inflight_branches        = 0;
static uint64 max_pivot_bundle_branches    = 0;

debug_only static bool32
record_and_report_max(const char *name, uint64 value, uint64 *max)
{
   if (value > *max) {
      *max = value;
      platform_error_log("%s: %lu\n", name, value);
      return TRUE;
   }
   return FALSE;
}

MIGHT_WAIT debug_only static void
print_pivot_states_for_node(trunk_context *context, trunk_node *node);

MIGHT_WAIT debug_only static void
trunk_node_record_and_report_maxes(trunk_context *context, trunk_node *node)
{
   bool32 big = FALSE;

   big |= record_and_report_max(
      "max_pivots", vector_length(&node->pivots), &max_pivots);

   uint64 inflight_start = trunk_node_first_live_inflight_bundle(node);
   big |= record_and_report_max("max_inflight_bundles",
                                vector_length(&node->inflight_bundles)
                                   - inflight_start,
                                &max_inflight_bundles);

   uint64 inflight_branches = 0;
   for (int i = inflight_start; i < vector_length(&node->inflight_bundles); i++)
   {
      bundle *bndl = vector_get_ptr(&node->inflight_bundles, i);
      big |= record_and_report_max("max_inflight_bundle_branches",
                                   vector_length(&bndl->branches),
                                   &max_inflight_bundle_branches);
      inflight_branches += vector_length(&bndl->branches);
   }
   big |= record_and_report_max(
      "max_inflight_branches", inflight_branches, &max_inflight_branches);

   for (uint64 i = 0; i < vector_length(&node->pivot_bundles); i++) {
      bundle *bndl = vector_get_ptr(&node->pivot_bundles, i);
      big |= record_and_report_max("max_pivot_bundle_branches",
                                   vector_length(&bndl->branches),
                                   &max_pivot_bundle_branches);
   }

   if (big) {
      trunk_node_print(
         node, Platform_error_log_handle, context->cfg->data_cfg, 4);
      print_pivot_states_for_node(context, node);
   }
}

typedef struct trunk_blob_tails {
   trunk_context           *context;
   uint64                   next_addr;
   uint64                   limit;
   trunk_tail_extent_vector overflow;
} trunk_blob_tails;

MIGHT_WAIT static platform_status
trunk_blob_allocate_tail(void  *arg,
                         uint64 bytes,
                         uint64 alignment,
                         uint64 boundary,
                         uint64 addrs[2])
{
   trunk_blob_tails *tails       = arg;
   cache            *cc          = tails->context->cc;
   uint64            extent_size = cache_extent_size(cc);
   uint64            page_size   = cache_page_size(cc);
   platform_assert(bytes <= extent_size);
   addrs[0] = addrs[1] = 0;
   alignment           = MAX(alignment, 1);
   uint64 addr         = ROUNDUP(tails->next_addr, alignment);
   if (boundary && addr % boundary + bytes > boundary) {
      addr = tails->limit;
   }
   uint64 remaining = bytes;
   for (uint64 fragment = 0; remaining != 0; fragment++) {
      platform_assert(fragment < 2);
      if (addr >= tails->limit) {
         platform_status rc = vector_ensure_capacity(
            &tails->overflow, vector_length(&tails->overflow) + 1);
         if (!SUCCESS(rc)) {
            return rc;
         }
         rc = allocator_alloc(tails->context->al, &addr, PAGE_TYPE_BLOB);
         if (!SUCCESS(rc)) {
            return rc;
         }
         rc = vector_append(&tails->overflow, addr);
         platform_assert_status_ok(rc);
         tails->limit = addr + extent_size;
      }
      uint64 count    = MIN(remaining, tails->limit - addr);
      addrs[fragment] = addr;
      for (uint64 page_addr = ROUNDUP(addr, page_size);
           page_addr < addr + count;
           page_addr += page_size)
      {
         page_handle  storage;
         page_handle *page =
            cache_alloc(cc, page_addr, PAGE_TYPE_BLOB, &storage);
         if (page == NULL) {
            return STATUS_NO_MEMORY;
         }
         memset(page_handle_data(page), 0, page_size);
         cache_unlock(cc, page);
         cache_unclaim(cc, page);
         cache_unget(cc, page);
      }
      addr += count;
      remaining -= count;
   }
   tails->next_addr = addr;
   return STATUS_OK;
}

static blob_build_config
trunk_blob_build_config(const trunk_context *context)
{
   return (blob_build_config){
      .alignment = context->cfg->btree_cfg->blob_cfg.alignment,
      .blob_max_descriptor_size =
         context->cfg->btree_cfg->blob_cfg.blob_max_descriptor_size,
   };
}

static platform_status
trunk_pivot_storage_capacity(const trunk_context *context,
                             trunk_pivot         *pivot,
                             uint64              *size)
{
   *size = key_length(pivot->key);
   if (*size <= MAX_INLINE_KEY_SIZE(cache_page_size(context->cc))) {
      return STATUS_OK;
   }
   blob_build_config cfg = trunk_blob_build_config(context);
   platform_status   rc  = blob_descriptor_size_bound(
      &cfg, cache_extent_size(context->cc), *size, size);
   if (SUCCESS(rc)) {
      *size += btree_config_format(context->cfg->btree_cfg).key_prefix_size;
      if (*size > MAX_INLINE_KEY_SIZE(cache_page_size(context->cc))) {
         rc = STATUS_LIMIT_EXCEEDED;
      }
   }
   return rc;
}

static platform_status
trunk_layout_add(uint64  page_size,
                 uint64  extent_size,
                 uint64  bytes,
                 uint64 *offset)
{
   if (bytes > page_size) {
      return STATUS_LIMIT_EXCEEDED;
   }
   if (*offset % page_size + bytes > page_size) {
      *offset = ROUNDUP(*offset, page_size);
   }
   if (*offset > extent_size || bytes > extent_size - *offset) {
      return STATUS_LIMIT_EXCEEDED;
   }
   *offset += bytes;
   return STATUS_OK;
}

/* Reserve a bound on each descriptor's size: splitting a tail across an
 * extent boundary can add an address. Any slack stays in the node body. */
static platform_status
trunk_node_layout(const trunk_context *context,
                  trunk_node          *node,
                  uint64              *size,
                  bool32              *has_blobs)
{
   uint64 page_size   = cache_page_size(context->cc);
   uint64 extent_size = cache_extent_size(context->cc);
   *size =
      sizeof(trunk_ondisk_node) + vector_length(&node->pivots) * sizeof(uint32);
   *has_blobs = FALSE;
   for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
      trunk_pivot *pivot = vector_get(&node->pivots, i);
      *has_blobs |= key_length(pivot->key) > MAX_INLINE_KEY_SIZE(page_size);
      uint64          capacity;
      platform_status rc =
         trunk_pivot_storage_capacity(context, pivot, &capacity);
      if (!SUCCESS(rc)) {
         return rc;
      }
      uint64 bytes = sizeof(trunk_ondisk_pivot) + capacity;
      if (i + 1 < vector_length(&node->pivots)) {
         bytes += bundle_ondisk_size(vector_get_ptr(&node->pivot_bundles, i));
      }
      rc = trunk_layout_add(page_size, extent_size, bytes, size);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   int64 first = trunk_node_first_live_inflight_bundle(node);
   for (int64 i = vector_length(&node->inflight_bundles) - 1; i >= first; i--) {
      uint64 bytes =
         bundle_ondisk_size(vector_get_ptr(&node->inflight_bundles, i));
      platform_status rc =
         trunk_layout_add(page_size, extent_size, bytes, size);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_encode_blob_pivot(trunk_context    *context,
                        trunk_blob_tails *tails,
                        trunk_pivot      *pivot,
                        key_buffer       *result)
{
   blob_build_config    cfg            = trunk_blob_build_config(context);
   blob_tail_allocator  tail_allocator = {trunk_blob_allocate_tail, tails};
   auto_writable_buffer descriptor;
   writable_buffer_init(&descriptor, context->hid);
   key             source = trunk_pivot_blob_key(pivot);
   platform_status rc;
   if (source.is_blob) {
      uint64 p                 = pivot->blob_key_prefix_size;
      slice  source_descriptor = slice_create(
         key_length(source) - p, (const char *)key_data(source) + p);
      rc = blob_clone(
         &cfg, context->cc, &tail_allocator, source_descriptor, &descriptor);
   } else {
      rc = blob_build(&cfg,
                      context->cc,
                      &tail_allocator,
                      key_slice(pivot->key),
                      &descriptor);
   }
   if (!SUCCESS(rc)) {
      return rc;
   }
   uint64 prefix = btree_config_format(context->cfg->btree_cfg).key_prefix_size;
   uint64 size   = prefix + writable_buffer_length(&descriptor);
   rc            = key_buffer_resize(result, size);
   if (!SUCCESS(rc)) {
      platform_status release_rc =
         blob_release_refs(context->cc, writable_buffer_to_slice(&descriptor));
      trunk_record_allocator_cleanup_error(context, release_rc);
      return rc;
   }
   memcpy(key_buffer_data(result), key_data(pivot->key), prefix);
   memcpy((char *)key_buffer_data(result) + prefix,
          writable_buffer_data(&descriptor),
          writable_buffer_length(&descriptor));
   result->is_blob = TRUE;
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_node_serialize(trunk_context          *context,
                     trunk_node             *node,
                     trunk_ondisk_node_ref **out)
{
   *out = NULL;
   platform_status        rc;
   uint64                 header_addr = 0;
   page_handle            header_storage, current_storage;
   page_handle           *header_page  = NULL;
   page_handle           *current_page = NULL;
   trunk_ondisk_node_ref *result       = NULL;
   key_buffer            *blob_keys    = NULL;
   uint64                 node_bytes;
   bool32                 has_blobs;
   trunk_blob_tails       tails = {.context = context};
   vector_init(&tails.overflow, context->hid);

   if (trunk_node_num_children(node)
       > trunk_max_fanout(cache_page_size(context->cc)))
   {
      platform_error_log("%s():%d: node fanout exceeds on-disk header "
                         "capacity",
                         __func__,
                         __LINE__);
      return STATUS_LIMIT_EXCEEDED;
   }

   // if (node_height(node) == 0) {
   //    node_print(node, Platform_error_log_handle, context->cfg->data_cfg, 4);
   // }

   // node_record_and_report_maxes(context, node);

   if (context->stats) {
      uint64 fanout = vector_length(&node->pivots) - 2;
      if (TRUNK_MAX_DISTRIBUTION_VALUE <= fanout) {
         fanout = TRUNK_MAX_DISTRIBUTION_VALUE - 1;
      }
      trunk_stats *stats = trunk_current_stats(context);
      stats_add(&stats->fanout_distribution[fanout][node->height], 1);

      uint64 ifbundles = vector_length(&node->inflight_bundles)
                         - trunk_node_first_live_inflight_bundle(node);
      if (TRUNK_MAX_DISTRIBUTION_VALUE <= ifbundles) {
         ifbundles = TRUNK_MAX_DISTRIBUTION_VALUE - 1;
      }
      stats_add(
         &stats->num_inflight_bundles_distribution[ifbundles][node->height], 1);
   }

   if (trunk_node_is_leaf(node)) {
      debug_assert(
         trunk_node_is_well_formed_leaf(context->cfg->data_cfg, node));
   } else {
      debug_assert(
         trunk_node_is_well_formed_index(context->cfg->data_cfg, node));
   }

   rc = trunk_node_layout(context, node, &node_bytes, &has_blobs);
   if (!SUCCESS(rc)) {
      goto cleanup;
   }
   if (has_blobs) {
      blob_keys = TYPED_ARRAY_ZALLOC(
         context->hid, blob_keys, vector_length(&node->pivots));
      if (blob_keys == NULL) {
         rc = STATUS_NO_MEMORY;
         goto cleanup;
      }
      for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
         key_buffer_init(&blob_keys[i], context->hid);
      }
   }
   rc = allocator_alloc(context->al, &header_addr, PAGE_TYPE_TRUNK);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: allocator_alloc() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup;
   }

   tails.next_addr =
      header_addr + ROUNDUP(node_bytes, cache_page_size(context->cc));
   tails.limit = header_addr + cache_extent_size(context->cc);
   if (has_blobs) {
      for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
         trunk_pivot *pivot = vector_get(&node->pivots, i);
         if (key_length(pivot->key)
             > MAX_INLINE_KEY_SIZE(cache_page_size(context->cc)))
         {
            rc = trunk_encode_blob_pivot(context, &tails, pivot, &blob_keys[i]);
            if (!SUCCESS(rc)) {
               goto cleanup;
            }
         }
      }
   }
   header_page =
      cache_alloc(context->cc, header_addr, PAGE_TYPE_TRUNK, &header_storage);
   if (header_page == NULL) {
      platform_error_log("%s():%d: cache_alloc() failed", __func__, __LINE__);
      rc = STATUS_NO_MEMORY;
      goto cleanup;
   }

   int64 min_inflight_bundle_start =
      trunk_node_first_live_inflight_bundle(node);

   trunk_ondisk_node *odnode =
      (trunk_ondisk_node *)page_handle_data(header_page);
   odnode->blob_key_prefix_size =
      btree_config_format(context->cfg->btree_cfg).key_prefix_size;
   odnode->tail_offset = ROUNDUP(node_bytes, cache_page_size(context->cc));
   odnode->height      = node->height;
   odnode->num_pivots  = vector_length(&node->pivots);
   odnode->num_inflight_bundles =
      vector_length(&node->inflight_bundles) - min_inflight_bundle_start;

   current_page = header_page;
   uint64 page_offset =
      sizeof(*odnode) + sizeof(odnode->pivot_offsets[0]) * odnode->num_pivots;

   for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
      trunk_pivot *pivot  = vector_get(&node->pivots, i);
      key          stored = blob_keys != NULL && blob_keys[i].is_blob
                               ? key_buffer_key(&blob_keys[i])
                               : pivot->key;
      uint64       capacity;
      rc = trunk_pivot_storage_capacity(context, pivot, &capacity);
      platform_assert_status_ok(rc);
      uint64 pivot_size     = trunk_ondisk_pivot_size(stored);
      uint64 required_space = sizeof(trunk_ondisk_pivot) + capacity;
      uint64 padding        = required_space - pivot_size;

      bundle *pivot_bundle;
      uint64  bundle_size;
      if (i < vector_length(&node->pivots) - 1) {
         pivot_bundle = vector_get_ptr(&node->pivot_bundles, i);
         bundle_size  = bundle_ondisk_size(pivot_bundle);
         required_space += bundle_size;

         if (context->stats) {
            uint64 bundle_size = vector_length(&pivot_bundle->branches);
            if (TRUNK_MAX_DISTRIBUTION_VALUE <= bundle_size) {
               bundle_size = TRUNK_MAX_DISTRIBUTION_VALUE - 1;
            }
            trunk_stats *stats = trunk_current_stats(context);
            stats_add(&stats->bundle_num_branches_distribution[bundle_size]
                                                              [node->height],
                      1);
         }
      }

      rc = trunk_node_serialize_maybe_setup_next_page(context->cc,
                                                      required_space,
                                                      header_page,
                                                      &current_page,
                                                      &current_storage,
                                                      &page_offset);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "%s():%d: node_serialize_maybe_setup_next_page() failed: %s",
            __func__,
            __LINE__,
            platform_status_to_string(rc));
         goto cleanup;
      }

      odnode->pivot_offsets[i] =
         page_handle_addr(current_page) - header_addr + page_offset;
      pivot_serialize(
         context,
         node,
         i,
         stored,
         (trunk_ondisk_pivot *)(page_handle_data(current_page) + page_offset));
      page_offset += pivot_size;
      if (i < vector_length(&node->pivots) - 1) {
         bundle_serialize(pivot_bundle,
                          (trunk_ondisk_bundle *)(page_handle_data(current_page)
                                                  + page_offset));
         page_offset += bundle_size;
      }
      memset(page_handle_data(current_page) + page_offset, 0, padding);
      page_offset += padding;
   }

   odnode->inflight_bundles_offset = 0;

   for (int64 i = vector_length(&node->inflight_bundles) - 1;
        i >= min_inflight_bundle_start;
        i--)
   {
      bundle *bndl        = vector_get_ptr(&node->inflight_bundles, i);
      uint64  bundle_size = bundle_ondisk_size(bndl);

      rc = trunk_node_serialize_maybe_setup_next_page(context->cc,
                                                      bundle_size,
                                                      header_page,
                                                      &current_page,
                                                      &current_storage,
                                                      &page_offset);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "%s():%d: node_serialize_maybe_setup_next_page() failed: %s",
            __func__,
            __LINE__,
            platform_status_to_string(rc));
         goto cleanup;
      }

      if (i == vector_length(&node->inflight_bundles) - 1) {
         odnode->inflight_bundles_offset =
            page_handle_addr(current_page) - header_addr + page_offset;
      }
      bundle_serialize(
         bndl,
         (trunk_ondisk_bundle *)(page_handle_data(current_page) + page_offset));
      page_offset += bundle_size;
   }

   rc = trunk_ondisk_node_ref_create(
      context, trunk_node_pivot_key(node, 0), header_addr, TRUE, &result);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "%s():%d: ondisk_node_ref_create() failed", __func__, __LINE__);
      goto cleanup;
   }

   // Blob clones already own their references. Acquire the child and branch
   // references before publication; this helper unwinds its acquired prefix
   // on failure, and cleanup below releases the blobs and tail storage.
   rc = trunk_node_inc_all_refs(context, node);
   if (!SUCCESS(rc)) {
      goto cleanup;
   }
   // No fallible work remains, and result now owns a fully referenced node.

   if (context->stats) {
      uint64 num_pages = 1
                         + (page_handle_addr(current_page) - header_addr)
                              / cache_page_size(context->cc);
      if (TRUNK_MAX_DISTRIBUTION_VALUE <= num_pages) {
         num_pages = TRUNK_MAX_DISTRIBUTION_VALUE - 1;
      }
      trunk_stats *stats = trunk_current_stats(context);
      stats_add(&stats->node_size_pages_distribution[num_pages][node->height],
                1);
   }

   if (current_page != header_page) {
      cache_unlock(context->cc, current_page);
      cache_unclaim(context->cc, current_page);
      cache_unget(context->cc, current_page);
   }

   cache_unlock(context->cc, header_page);
   cache_unclaim(context->cc, header_page);
   cache_unget(context->cc, header_page);

   *out = result;
   if (blob_keys != NULL) {
      for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
         key_buffer_deinit(&blob_keys[i]);
      }
      platform_free(context->hid, blob_keys);
   }
   vector_deinit(&tails.overflow);
   return STATUS_OK;

cleanup:
   if (result != NULL) {
      // The provisional wrapper was never published. Its outgoing references
      // were not acquired, so destroy only the wrapper, not its described tree.
      platform_free(context->hid, result);
   }
   if (current_page != NULL && current_page != header_page) {
      cache_unlock(context->cc, current_page);
      cache_unclaim(context->cc, current_page);
      cache_unget(context->cc, current_page);
   }
   if (header_page != NULL) {
      cache_unlock(context->cc, header_page);
      cache_unclaim(context->cc, header_page);
      cache_unget(context->cc, header_page);
   }
   if (blob_keys != NULL) {
      for (uint64 i = 0; i < vector_length(&node->pivots); i++) {
         if (blob_keys[i].is_blob) {
            uint64 prefix =
               btree_config_format(context->cfg->btree_cfg).key_prefix_size;
            slice descriptor =
               slice_create(key_buffer_length(&blob_keys[i]) - prefix,
                            (char *)key_buffer_data(&blob_keys[i]) + prefix);
            platform_status release_rc =
               blob_release_refs(context->cc, descriptor);
            trunk_record_allocator_cleanup_error(context, release_rc);
         }
         key_buffer_deinit(&blob_keys[i]);
      }
      platform_free(context->hid, blob_keys);
   }
   for (uint64 i = 0; i < vector_length(&tails.overflow); i++) {
      uint64   addr = vector_get(&tails.overflow, i);
      refcount ref  = allocator_dec_ref(context->al, addr, PAGE_TYPE_BLOB);
      platform_assert(ref == AL_NO_REFS);
      cache_extent_discard(context->cc, addr, PAGE_TYPE_BLOB);
      ref = allocator_dec_ref(context->al, addr, PAGE_TYPE_BLOB);
      platform_assert(ref == AL_FREE);
   }
   vector_deinit(&tails.overflow);
   if (header_addr != 0) {
      // The unpublished extent may be only partially serialized. Discard it
      // directly, without traversing references we have not acquired.
      refcount ref =
         allocator_dec_ref(context->al, header_addr, PAGE_TYPE_TRUNK);
      platform_assert(ref == AL_NO_REFS);
      cache_extent_discard(context->cc, header_addr, PAGE_TYPE_TRUNK);
      ref = allocator_dec_ref(context->al, header_addr, PAGE_TYPE_TRUNK);
      platform_assert(ref == AL_FREE);
   }
   return rc;
}

MIGHT_WAIT static platform_status
serialize_nodes(trunk_context                *context,
                trunk_node_vector            *nodes,
                trunk_ondisk_node_ref_vector *result)
{
   platform_status rc;

   rc = vector_ensure_capacity(result, vector_length(nodes));
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto finish;
   }
   for (uint64 i = 0; i < vector_length(nodes); i++) {
      trunk_ondisk_node_ref *odnref = NULL;
      rc = trunk_node_serialize(context, vector_get_ptr(nodes, i), &odnref);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "%s():%d: node_serialize() failed", __func__, __LINE__);
         goto finish;
      }
      rc = vector_append(result, odnref);
      platform_assert_status_ok(rc);
   }

finish:
   if (!SUCCESS(rc)) {
      VECTOR_APPLY_TO_ELTS(
         result, trunk_ondisk_node_ref_destroy, context, context->hid);
      vector_truncate(result, 0);
   }

   return rc;
}

/*********************************************
 * branch_merger operations
 * (used in both leaf splits and compactions)
 *********************************************/

static void
trunk_branch_merger_init(trunk_branch_merger *merger,
                         platform_heap_id     hid,
                         const trunk_config  *cfg,
                         key                  min_key,
                         key                  max_key,
                         uint64               height)
{
   platform_assert(cfg != NULL);
   platform_assert(cfg->data_cfg != NULL);
   platform_assert(cfg->btree_cfg != NULL);
   platform_assert(cfg->btree_cfg->cache_cfg != NULL);

   merger->hid        = hid;
   merger->cfg        = cfg;
   merger->min_key    = min_key;
   merger->max_key    = max_key;
   merger->height     = height;
   merger->merge_itor = NULL;
   vector_init(&merger->branches, hid);
   vector_init(&merger->itors, hid);
}

static platform_status
trunk_branch_merger_add_branch(trunk_branch_merger *merger,
                               uint64               addr,
                               btree_format         format,
                               page_type            type)
{
   platform_assert(merger != NULL);
   platform_assert(addr != 0);
   platform_assert(PAGE_TYPE_FIRST <= type && type < NUM_PAGE_TYPES);

   trunk_branch_info branch = {addr, type, format};
   platform_status   rc     = vector_append(&merger->branches, branch);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_append() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
   }
   return rc;
}


static platform_status
trunk_branch_merger_add_branches(trunk_branch_merger     *merger,
                                 uint64                   num_branches,
                                 const trunk_branch_info *branches)
{
   platform_assert(merger != NULL);
   platform_assert(branches != NULL || num_branches == 0);

   platform_status rc = vector_ensure_capacity(
      &merger->branches, vector_length(&merger->branches) + num_branches);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }

   for (uint64 i = 0; i < num_branches; i++) {
      rc = trunk_branch_merger_add_branch(
         merger, branches[i].addr, branches[i].format, branches[i].type);
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: btree_merger_add_branch() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         return rc;
      }
   }
   return STATUS_OK;
}

static platform_status
trunk_branch_merger_add_bundle(trunk_branch_merger *merger,
                               const bundle        *routed)
{
   platform_assert(merger != NULL);
   platform_assert(routed != NULL);

   platform_status rc = vector_ensure_capacity(
      &merger->branches,
      vector_length(&merger->branches) + bundle_num_branches(routed));
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }

   for (uint64 i = 0; i < bundle_num_branches(routed); i++) {
      branch_ref bref = vector_get(&routed->branches, i);
      rc              = trunk_branch_merger_add_branch(merger,
                                          branch_ref_addr(bref),
                                          bref.format,
                                          bundle_branch_type(routed));
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: btree_merger_add_branch() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         return rc;
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
trunk_branch_merger_build_merge_itor(trunk_branch_merger *merger,
                                     cache               *cc,
                                     merge_behavior       merge_mode)
{
   platform_assert(merger != NULL);
   platform_assert(cc != NULL);
   platform_assert(merger->merge_itor == NULL);

   // A compaction/leaf-split merge reads each input branch end to end, so give
   // the branches a soft share of the read-ahead budget.
   uint64 num_branches = vector_length(&merger->branches);
   uint64 extent_size =
      cache_config_extent_size(merger->cfg->btree_cfg->cache_cfg);
   uint32 lookahead = prefetch_budget_to_extent_lookahead(
      extent_size, merger->cfg->prefetch_budget, num_branches);
   if (lookahead == 0) {
      lookahead = 1;
   }

   platform_status rc = vector_ensure_capacity(&merger->itors, num_branches);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }

   /*
    * Rough-count scans normally stop at an internal level. A small branch can
    * have a root below that level, though. Use one common reachable height for
    * every input so the merge iterator never mixes leaf messages with pivot
    * data, and so no iterator interprets a leaf using the index-page layout.
    */
   if (merger->height > 0) {
      for (uint64 i = 0; i < num_branches; i++) {
         trunk_branch_info branch = vector_get(&merger->branches, i);
         uint32            root_height;
         rc = btree_get_root_height(cc,
                                    merger->cfg->btree_cfg,
                                    branch.addr,
                                    branch.format,
                                    branch.type,
                                    &root_height);
         if (!SUCCESS(rc)) {
            platform_error_log("%s():%d: btree_get_root_height() failed: %s",
                               __func__,
                               __LINE__,
                               platform_status_to_string(rc));
            return rc;
         }
         if (root_height < merger->height) {
            merger->height = root_height;
         }
      }
   }

   for (uint64 i = 0; i < num_branches; i++) {
      trunk_branch_info branch = vector_get(&merger->branches, i);
      btree_iterator   *itor   = TYPED_MALLOC(merger->hid, itor);
      if (itor == NULL) {
         platform_error_log(
            "%s():%d: platform_malloc() failed", __func__, __LINE__);
         return STATUS_NO_MEMORY;
      }
      rc = btree_iterator_init(
         cc,
         merger->cfg->btree_cfg,
         itor,
         branch.addr,
         branch.format,
         branch.type,
         &(const btree_iterator_init_options){
            .lower_limit        = key_greater_than_or_equal(merger->min_key),
            .upper_limit        = key_less_than(merger->max_key),
            .start_position     = key_start_at_or_after(merger->min_key),
            .height             = merger->height,
            .prefetch_lookahead = lookahead});
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: btree_iterator_init() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         platform_free(merger->hid, itor);
         return rc;
      }

      rc = vector_append(&merger->itors, (iterator *)itor);
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: vector_append() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         btree_iterator_deinit(itor);
         platform_free(merger->hid, itor);
         return rc;
      }
   }

   return merge_iterator_create(merger->hid,
                                merger->cfg->data_cfg,
                                num_branches,
                                vector_data(&merger->itors),
                                merge_mode,
                                TRUE,
                                &merger->merge_itor);
}

static void
trunk_branch_merger_deinit(trunk_branch_merger *merger)
{
   if (merger->merge_itor != NULL) {
      merge_iterator_destroy(merger->hid, &merger->merge_itor);
   }

   for (uint64 i = 0; i < vector_length(&merger->itors); i++) {
      btree_iterator *itor = (btree_iterator *)vector_get(&merger->itors, i);
      btree_iterator_deinit(itor);
      platform_free(merger->hid, itor);
   }
   vector_deinit(&merger->itors);
   vector_deinit(&merger->branches);
}

/*************************
 * concurrency in accessing the root
 ************************/

MIGHT_WAIT static void
trunk_read_begin(trunk_context *context)
{
   batch_rwlock_get(&context->root_lock, 0);
}

static void
trunk_read_end(trunk_context *context)
{
   batch_rwlock_unget(&context->root_lock, 0);
}

/*
 * Capture the root address and acquire its allocator reference while the root
 * lock prevents COW publication from dropping the live reference. This is
 * deliberately metadata-only: checkpointing must not fault the root page just
 * to take a snapshot.
 */
platform_status
trunk_snapshot_create(trunk_context *context, trunk_snapshot *snapshot)
{
   snapshot->root_addr = 0;
   platform_status rc  = STATUS_OK;

   trunk_read_begin(context);
   if (context->root != NULL) {
      rc = trunk_addr_inc_ref(context->al, context->root->ref.addr);
      if (SUCCESS(rc)) {
         snapshot->root_addr = context->root->ref.addr;
      }
   }
   trunk_read_end(context);

   return rc;
}

platform_status
trunk_snapshot_create_from_addr(allocator      *al,
                                uint64          root_addr,
                                trunk_snapshot *snapshot)
{
   snapshot->root_addr = 0;
   if (root_addr != 0) {
      platform_status rc = trunk_addr_inc_ref(al, root_addr);
      if (!SUCCESS(rc)) {
         return rc;
      }
      snapshot->root_addr = root_addr;
   }
   return STATUS_OK;
}

platform_status
trunk_snapshot_release(trunk_context *context, trunk_snapshot *snapshot)
{
   if (snapshot->root_addr == 0) {
      return STATUS_OK;
   }

   /*
    * Perform the single decrement the snapshot's reference is owed against
    * `context` itself.  It must not be routed through a temporary context: if
    * the root is still cache_in_use (a concurrent reader holds it), the
    * decrement defers the node's destruction onto context->pending_gcs, and
    * only a context that outlives this call will ever drain that list.
    */
   uint64 root_addr    = snapshot->root_addr;
   snapshot->root_addr = 0;
   return trunk_ondisk_node_dec_ref(context, root_addr);
}

platform_status
trunk_init_root_handle(trunk_context *context, trunk_ondisk_node_handle *handle)
{
   platform_status rc;
   trunk_read_begin(context);
   if (context->root == NULL) {
      handle->cc                   = context->cc;
      handle->page_size            = cache_page_size(context->cc);
      handle->extent_size          = cache_extent_size(context->cc);
      handle->header_page          = (page_handle){0};
      handle->pivot_page           = (page_handle){0};
      handle->inflight_bundle_page = (page_handle){0};
      rc                           = STATUS_OK;
   } else {
      rc = trunk_ondisk_node_handle_init(
         handle, context->cc, context->root->ref.addr);
   }
   trunk_read_end(context);
   return rc;
}

platform_status
trunk_get_height(trunk_context *context, uint64 *height)
{
   trunk_ondisk_node_handle handle;
   platform_status          rc = trunk_init_root_handle(context, &handle);
   if (!SUCCESS(rc)) {
      return rc;
   }

   *height = (page_handle_is_null(&handle.header_page))
                ? 0
                : trunk_ondisk_node_height(&handle);
   trunk_ondisk_node_handle_deinit(&handle);

   return STATUS_OK;
}

uint64
trunk_ondisk_node_handle_addr(const trunk_ondisk_node_handle *handle)
{
   return page_handle_is_null(&handle->header_page)
             ? 0
             : page_handle_addr(&handle->header_page);
}

MIGHT_WAIT void
trunk_modification_begin(trunk_context *context)
{
   batch_rwlock_get(&context->root_lock, 0);
   batch_rwlock_claim_loop(&context->root_lock, 0);
}

MIGHT_WAIT static void
trunk_set_root(trunk_context *context, trunk_ondisk_node_ref *new_root_ref)
{
   trunk_ondisk_node_ref *old_root_ref;
   batch_rwlock_lock(&context->root_lock, 0);
   old_root_ref  = context->root;
   context->root = new_root_ref;
   batch_rwlock_unlock(&context->root_lock, 0);
   if (old_root_ref != NULL) {
      trunk_ondisk_node_ref_destroy(old_root_ref, context, context->hid);
   }
}

MIGHT_WAIT static void
perform_pending_gcs(trunk_context *context)
{
   while (TRUE) {
      pending_gcs_lock(context);
      pending_gc *pgc = context->pending_gcs;
      if (pgc == NULL || cache_in_use(context->cc, pgc->addr)) {
         pending_gcs_unlock(context);
         return;
      }
      context->pending_gcs = pgc->next;
      if (context->pending_gcs == NULL) {
         context->pending_gcs_tail = NULL;
      }
      pending_gcs_unlock(context);

      // Reclaim outside the list lock: dropping a child's last reference can
      // enqueue another deferred GC, including while cache eviction pins it.
      platform_status rc =
         trunk_ondisk_node_gc(context, pgc->addr, pgc->expected_height);
      trunk_record_allocator_cleanup_error(context, rc);
      platform_free(context->hid, pgc);
   }
}

MIGHT_WAIT void
trunk_modification_end(trunk_context *context)
{
   batch_rwlock_unclaim(&context->root_lock, 0);
   batch_rwlock_unget(&context->root_lock, 0);
   perform_pending_gcs(context);
}

/*************************
 * generic code to apply changes to nodes in the tree.
 ************************/

typedef platform_status(trunk_apply_changes_fn)(trunk_context *context,
                                                uint64         addr,
                                                trunk_node    *node,
                                                void          *arg);

MIGHT_WAIT static platform_status
trunk_apply_changes_internal(trunk_context          *context,
                             uint64                  addr,
                             key                     minkey,
                             key                     maxkey,
                             uint64                  height,
                             uint64                  expected_height,
                             trunk_apply_changes_fn *func,
                             void                   *arg,
                             trunk_ondisk_node_ref **result)
{
   *result = NULL;
   platform_status rc;

   trunk_node node;
   rc = trunk_node_deserialize(context, addr, &node);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: node_deserialize() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }
   rc = trunk_node_validate_expected_height(&node, expected_height);
   if (SUCCESS(rc) && trunk_node_height(&node) < height) {
      rc = STATUS_INVALID_STATE;
   }
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: invalid node height", __func__, __LINE__);
      trunk_node_deinit(&node, context);
      return rc;
   }

   trunk_ondisk_node_ref_vector new_child_refs;
   vector_init(&new_child_refs, PROCESS_PRIVATE_HEAP_ID);

   if (trunk_node_height(&node) == height) {
      rc = func(context, addr, &node, arg);
   } else {
      rc = vector_ensure_capacity(&new_child_refs,
                                  trunk_node_num_children(&node));
      if (SUCCESS(rc)) {
         for (uint64 i = 0; i < trunk_node_num_children(&node); i++) {
            trunk_pivot *child_pivot  = trunk_node_pivot(&node, i);
            key          child_minkey = trunk_pivot_key(child_pivot);
            key          child_maxkey = trunk_node_pivot_key(&node, i + 1);
            if (data_key_compare(context->cfg->data_cfg, child_minkey, maxkey)
                   < 0
                && data_key_compare(
                      context->cfg->data_cfg, minkey, child_maxkey)
                      < 0)
            {
               uint64 child_addr = trunk_pivot_child_addr(child_pivot);
               trunk_ondisk_node_ref *new_child_ref;
               rc = trunk_apply_changes_internal(context,
                                                 child_addr,
                                                 minkey,
                                                 maxkey,
                                                 height,
                                                 trunk_node_height(&node) - 1,
                                                 func,
                                                 arg,
                                                 &new_child_ref);
               if (!SUCCESS(rc)) {
                  platform_error_log("%s():%d: apply_changes_internal() failed",
                                     __func__,
                                     __LINE__);
                  break;
               }
               rc = vector_append(&new_child_refs, new_child_ref);
               platform_assert_status_ok(rc);

               trunk_pivot_set_child_addr(child_pivot, new_child_ref->ref.addr);
            }
         }
      }
   }

   if (SUCCESS(rc)) {
      rc = trunk_node_serialize(context, &node, result);
   }

   trunk_node_deinit(&node, context);
   VECTOR_APPLY_TO_ELTS(
      &new_child_refs, trunk_ondisk_node_ref_destroy, context, context->hid);
   vector_deinit(&new_child_refs);

   return rc;
}

MIGHT_WAIT static platform_status
trunk_apply_changes(trunk_context          *context,
                    key                     minkey,
                    key                     maxkey,
                    uint64                  height,
                    trunk_apply_changes_fn *func,
                    void                   *arg)
{
   trunk_ondisk_node_ref *new_root_ref;
   platform_status        rc = trunk_apply_changes_internal(context,
                                                     context->root->ref.addr,
                                                     minkey,
                                                     maxkey,
                                                     height,
                                                     TRUNK_HEIGHT_UNKNOWN,
                                                     func,
                                                     arg,
                                                     &new_root_ref);
   if (SUCCESS(rc)) {
      trunk_set_root(context, new_root_ref);
   } else {
      platform_error_log(
         "%s():%d: apply_changes_internal() failed", __func__, __LINE__);
   }
   return rc;
}

/*******************************************************************************
 * pivot state tracking
 ******************************************************************************/

uint64 bc_incs = 0;
uint64 bc_decs = 0;

static bool32
bundle_compaction_terminal(const bundle_compaction *compaction)
{
   return compaction->phase != BUNDLE_COMPACTION_IN_PROGRESS;
}

static bool32
bundle_compaction_succeeded(const bundle_compaction *compaction)
{
   return compaction->phase == BUNDLE_COMPACTION_SUCCEEDED;
}

static bool32
bundle_compaction_consumable(const bundle_compaction *compaction)
{
   return bundle_compaction_succeeded(compaction);
}

static platform_status
bundle_compaction_notify_status(const bundle_compaction *compaction,
                                platform_status          maplet_compaction_rc)
{
   return !SUCCESS(compaction->output.rc) ? compaction->output.rc
                                          : maplet_compaction_rc;
}

static void
bundle_compaction_publish_terminal(bundle_compaction      *compaction,
                                   bundle_compaction_phase phase,
                                   platform_status         rc)
{
   platform_assert(phase == BUNDLE_COMPACTION_ENDED
                   || phase == BUNDLE_COMPACTION_SUCCEEDED);

   compaction->output.rc = rc;
   platform_assert(__sync_bool_compare_and_swap(
      &compaction->phase, BUNDLE_COMPACTION_IN_PROGRESS, phase));
}

static void
bundle_compaction_print_table_header(platform_log_handle *log, int indent)
{
   platform_log(log,
                "%*s%10s %12s %12s %5s %12s %12s %12s %18s %s\n",
                indent,
                "",
                "nbundles",
                "in_tuples",
                "in_kvbytes",
                "phase",
                "out_branch",
                "out_tuples",
                "out_kvbytes",
                "fprints",
                "in_branches");
}
static void
bundle_compaction_print_table_entry(const bundle_compaction *bc,
                                    platform_log_handle     *log,
                                    int                      indent)
{
   platform_log(log,
                "%*s%10lu %12lu %12lu %5d %12lu %12lu %12lu %18p ",
                indent,
                "",
                bc->input.num_bundles,
                bc->input.stats.num_tuples,
                bc->input.stats.num_kv_bytes,
                bc->phase,
                branch_ref_addr(bc->output.branch),
                bc->output.stats.num_tuples,
                bc->output.stats.num_kv_bytes,
                bc->output.fingerprints);
   for (uint64 i = 0; i < vector_length(&bc->input.branches); i++) {
      platform_log(log, "%lu ", vector_get(&bc->input.branches, i).addr);
   }
   platform_log(log, "\n");
}

MIGHT_WAIT static void
bundle_compaction_destroy(bundle_compaction *compaction,
                          trunk_context     *context,
                          platform_status    maplet_compaction_rc,
                          task_tracker_list *completed)
{
   // platform_default_log("bundle_compaction_destroy: %p\n", compaction);
   // bundle_compaction_print_table_header(Platform_default_log_handle, 4);
   // bundle_compaction_print_table_entry(
   //    compaction, Platform_default_log_handle, 4);
   platform_assert(bundle_compaction_terminal(compaction));

   for (uint64 i = 0; i < vector_length(&compaction->input.branches); i++) {
      trunk_branch_info bi = vector_get(&compaction->input.branches, i);
      btree_dec_ref(context->cc, context->cfg->btree_cfg, bi.addr, bi.type);
      __sync_fetch_and_add(&bc_decs, 1);
   }
   vector_deinit(&compaction->input.branches);

   if (compaction->output.fingerprints) {
      platform_free(context->hid, compaction->output.fingerprints);
   }

   if (!branch_is_null(compaction->output.branch)) {
      btree_dec_ref(context->cc,
                    context->cfg->btree_cfg,
                    branch_ref_addr(compaction->output.branch),
                    PAGE_TYPE_BRANCH);
   }

   if (compaction->tracker != NULL) {
      task_tracker_done(
         compaction->tracker,
         bundle_compaction_notify_status(compaction, maplet_compaction_rc),
         completed);
   }

   platform_free(context->hid, compaction);
}

ENTERS_SPIN_SECTION static void
trunk_pivot_state_lock(trunk_pivot_state *state)
{
   platform_spin_lock(&state->lock);
}

LEAVES_SPIN_SECTION static void
trunk_pivot_state_unlock(trunk_pivot_state *state)
{
   platform_spin_unlock(&state->lock);
}

typedef struct pivot_state_compaction_create_info {
   bool32 first_compaction_for_empty_leaf;
   int64  num_old_bundles;
} pivot_state_compaction_create_info;

typedef struct maplet_compaction_snapshot {
   bool32             abandoned;
   bundle_compaction *first;
   bundle_compaction *last;
   routing_filter     base_maplet;
   uint64             base_num_branches;
} maplet_compaction_snapshot;

typedef struct maplet_compaction_finish_result {
   platform_status    rc;
   bool32             must_abandon;
   bool32             enqueue_followup;
   bundle_compaction *completed_bcs;
} maplet_compaction_finish_result;

typedef struct trunk_pivot_state_detached_protected {
   routing_filter     maplet;
   platform_status    maplet_compaction_rc;
   bundle_compaction *bundle_compactions;
} trunk_pivot_state_detached_protected;

/* Caller must hold state->lock. */
static bundle_compaction *
bundle_compactions_extract_through_locked(trunk_pivot_state *state,
                                          bundle_compaction *last)
{
   platform_assert(last != NULL);
   platform_assert(state->protected.bundle_compactions != NULL);

   bundle_compaction *result = state->protected.bundle_compactions;
   bundle_compaction *bc     = result;
   while (TRUE) {
      platform_assert(bc != NULL);
      state->protected.total_bundles -= bc->input.num_bundles;
      if (bc == last) {
         break;
      }
      bc = bc->next;
   }

   state->protected.bundle_compactions = last->next;
   last->next                          = NULL;

   return result;
}

MIGHT_SPIN static pivot_state_compaction_create_info
trunk_pivot_state_get_compaction_create_info(trunk_pivot_state *state,
                                             bool32             is_leaf,
                                             const bundle      *pivot_bundle)
{
   trunk_pivot_state_lock(state);
   pivot_state_compaction_create_info result = {
      .first_compaction_for_empty_leaf =
         is_leaf && state->protected.bundle_compactions == NULL
         && bundle_num_branches(pivot_bundle) == 0,
      .num_old_bundles = state->protected.total_bundles,
   };
   trunk_pivot_state_unlock(state);

   return result;
}

MIGHT_SPIN static void
trunk_pivot_state_mark_abandoned(trunk_pivot_state *state,
                                 platform_status    maplet_compaction_rc)
{
   trunk_pivot_state_lock(state);
   state->protected.abandoned            = TRUE;
   state->protected.maplet_compaction_rc = maplet_compaction_rc;
   trunk_pivot_state_unlock(state);
}

MIGHT_SPIN static void
trunk_pivot_state_assert_abandoned(trunk_pivot_state *state)
{
   trunk_pivot_state_lock(state);
   platform_assert(state->protected.abandoned == TRUE);
   trunk_pivot_state_unlock(state);
}

MIGHT_SPIN static trunk_pivot_state_detached_protected
trunk_pivot_state_detach_protected(trunk_pivot_state *state)
{
   trunk_pivot_state_detached_protected result;

   trunk_pivot_state_lock(state);
   result.maplet               = state->protected.maplet;
   result.maplet_compaction_rc = state->protected.maplet_compaction_rc;
   result.bundle_compactions   = state->protected.bundle_compactions;

   state->protected.maplet             = NULL_ROUTING_FILTER;
   state->protected.bundle_compactions = NULL;
   state->protected.total_bundles      = 0;
   trunk_pivot_state_unlock(state);

   return result;
}

MIGHT_WAIT static void
trunk_pivot_state_destroy_detached_protected(
   trunk_pivot_state                    *state,
   trunk_pivot_state_detached_protected *detached,
   task_tracker_list                    *completed)
{
   trunk_context *context = state->context;

   routing_filter_dec_ref(context->cc, &detached->maplet);
   bundle_compaction *bc = detached->bundle_compactions;
   while (bc != NULL) {
      if (context->stats && bundle_compaction_succeeded(bc)) {
         // Any completed bundle compactions still hanging off of this state
         // were never applied.
         trunk_stats *stats = trunk_current_stats(context);
         stats_add(&stats->compactions_discarded[state->height], 1);
         stats_add(&stats->compaction_time_wasted_ns[state->height],
                   bc->output.time_ns);
      }
      bundle_compaction *next = bc->next;
      bundle_compaction_destroy(
         bc, state->context, detached->maplet_compaction_rc, completed);
      bc = next;
   }
}

MIGHT_WAIT static void
trunk_pivot_state_deinit_protected(trunk_pivot_state *state,
                                   task_tracker_list *completed)
{
   trunk_pivot_state_detached_protected detached =
      trunk_pivot_state_detach_protected(state);
   trunk_pivot_state_destroy_detached_protected(state, &detached, completed);
}

MIGHT_SPIN static bool32
trunk_pivot_state_abort_bundle_compaction_if_abandoned(
   trunk_pivot_state *state,
   bundle_compaction *compaction)
{
   bool32         result  = FALSE;
   trunk_context *context = state->context;

   trunk_pivot_state_lock(state);
   if (state->protected.abandoned) {
      if (context->stats) {
         trunk_stats *stats = trunk_current_stats(context);
         stats_add(&stats->compactions_aborted[state->height], 1);
      }

      bundle_compaction_publish_terminal(
         compaction, BUNDLE_COMPACTION_ENDED, STATUS_OK);
      result = TRUE;
   }
   trunk_pivot_state_unlock(state);

   return result;
}

MIGHT_SPIN static bool32
trunk_pivot_state_finish_bundle_compaction(trunk_pivot_state *state,
                                           bundle_compaction *compaction,
                                           platform_status    rc)
{
   bool32 must_enqueue_maplet_compaction = FALSE;

   trunk_pivot_state_lock(state);
   if (state->protected.abandoned) {
      bundle_compaction_publish_terminal(
         compaction, BUNDLE_COMPACTION_ENDED, STATUS_OK);
   } else {
      if (SUCCESS(rc)) {
         bool32 is_head = state->protected.bundle_compactions == compaction;
         bundle_compaction_publish_terminal(
            compaction, BUNDLE_COMPACTION_SUCCEEDED, rc);
         must_enqueue_maplet_compaction = is_head;
      } else {
         bundle_compaction_publish_terminal(
            compaction, BUNDLE_COMPACTION_ENDED, rc);
      }
   }
   trunk_pivot_state_unlock(state);

   return must_enqueue_maplet_compaction;
}

MIGHT_SPIN static void
trunk_pivot_state_append_compaction(trunk_pivot_state *state,
                                    bundle_compaction *compaction)
{
   platform_assert(compaction != NULL);
   platform_assert(0 < vector_length(&compaction->input.branches));

   trunk_pivot_state_lock(state);
   if (state->protected.bundle_compactions == NULL) {
      state->protected.bundle_compactions = compaction;
   } else {
      bundle_compaction *last = state->protected.bundle_compactions;
      while (last->next != NULL) {
         last = last->next;
      }
      last->next = compaction;
   }
   state->protected.total_bundles += compaction->input.num_bundles;
   trunk_pivot_state_unlock(state);
}

MIGHT_WAIT static platform_status
trunk_pivot_state_prepare_maplet_compaction(
   trunk_pivot_state          *state,
   routing_filter             *new_maplet,
   bool32                     *new_maplet_owned,
   maplet_compaction_snapshot *snapshot)
{
   maplet_compaction_snapshot result;
   trunk_context             *context = state->context;

   ZERO_STRUCT(result);

   trunk_pivot_state_lock(state);
   if (state->protected.abandoned) {
      result.abandoned = TRUE;
      if (context->stats) {
         uint64 aborted = 0;
         for (bundle_compaction *bc = state->protected.bundle_compactions;
              bc != NULL;
              bc = bc->next)
         {
            aborted++;
         }
         trunk_stats *stats = trunk_current_stats(context);
         stats_add(&stats->maplet_builds_aborted[state->height], aborted);
      }
      trunk_pivot_state_unlock(state);
      *snapshot = result;
      return STATUS_OK;
   }

   result.first = state->protected.bundle_compactions;
   for (bundle_compaction *bc = result.first;
        bc != NULL && bundle_compaction_consumable(bc);
        bc = bc->next)
   {
      result.last = bc;
   }

   platform_assert(result.last != NULL);

   result.base_maplet       = state->protected.maplet;
   result.base_num_branches = state->protected.num_branches;
   trunk_pivot_state_unlock(state);

   // Taking a reference can wait for a mutex. Do not do that under the spin
   // lock. The state may be abandoned meanwhile, but it keeps its reference to
   // this maplet until it is destroyed, and our task's reference to the state
   // prevents that. Only a maplet compaction commit replaces the maplet, and we
   // are the only maplet compaction of this state.
   platform_status rc =
      routing_filter_inc_ref(context->cc, &result.base_maplet);
   if (SUCCESS(rc)) {
      *new_maplet       = result.base_maplet;
      *new_maplet_owned = TRUE;
      *snapshot         = result;
   }

   return rc;
}

MIGHT_SPIN static uint64
trunk_pivot_state_count_compactions(trunk_pivot_state *state)
{
   uint64 result = 0;

   trunk_pivot_state_lock(state);
   for (bundle_compaction *bc = state->protected.bundle_compactions; bc != NULL;
        bc                    = bc->next)
   {
      result++;
   }
   trunk_pivot_state_unlock(state);

   return result;
}

MIGHT_WAIT static platform_status
trunk_pivot_state_init_protected(trunk_pivot_state *state,
                                 trunk_context     *context,
                                 const bundle      *pivot_bundle)
{
   platform_status rc =
      routing_filter_inc_ref(context->cc, &pivot_bundle->maplet);
   if (!SUCCESS(rc)) {
      return rc;
   }
   trunk_pivot_state_lock(state);
   state->protected.maplet_compaction_rc = STATUS_OK;
   state->protected.maplet               = pivot_bundle->maplet;
   state->hash_seed                      = pivot_bundle->maplet.addr == 0
                                              ? context->cfg->filter_cfg->seed
                                              : pivot_bundle->maplet.hash_seed;
   state->protected.num_branches         = bundle_num_branches(pivot_bundle);
   trunk_pivot_state_unlock(state);
   return STATUS_OK;
}

MIGHT_SPIN debug_only static void
trunk_pivot_state_print_protected(trunk_pivot_state   *state,
                                  platform_log_handle *log,
                                  int                  indent)
{
   trunk_pivot_state_lock(state);
   platform_log(
      log, "%*smaplet: %lu\n", indent, "", state->protected.maplet.addr);
   platform_log(
      log, "%*snum_branches: %lu\n", indent, "", state->protected.num_branches);
   bundle_compaction_print_table_header(log, indent + 4);
   for (bundle_compaction *bc = state->protected.bundle_compactions; bc != NULL;
        bc                    = bc->next)
   {
      bundle_compaction_print_table_entry(bc, log, indent + 4);
   }
   trunk_pivot_state_unlock(state);
}

MIGHT_WAIT static platform_status
bundle_compaction_create(trunk_context      *context,
                         trunk_node         *node,
                         uint64              pivot_num,
                         trunk_pivot_state  *state,
                         task_tracker       *tracker,
                         bundle_compaction **out)
{
   *out = NULL;
   platform_status rc;
   trunk_pivot    *pvt      = trunk_node_pivot(node, pivot_num);
   bundle         *pvt_bndl = vector_get_ptr(&node->pivot_bundles, pivot_num);

   bundle_compaction *result = TYPED_ZALLOC(context->hid, result);
   if (result == NULL) {
      platform_error_log(
         "%s():%d: platform_malloc() failed", __func__, __LINE__);
      return STATUS_NO_MEMORY;
   }
   result->input.pivot_state = state;
   result->phase             = BUNDLE_COMPACTION_IN_PROGRESS;
   result->input.stats       = trunk_pivot_received_bundles_stats(pvt);

   pivot_state_compaction_create_info create_info =
      trunk_pivot_state_get_compaction_create_info(
         state, trunk_node_is_leaf(node), pvt_bndl);

   if (create_info.first_compaction_for_empty_leaf) {
      result->input.merge_mode = MERGE_FULL;
   } else {
      result->input.merge_mode = MERGE_INTERMEDIATE;
   }

   vector_init(&result->input.branches, context->hid);
   uint64 first_new_bundle =
      trunk_pivot_inflight_bundle_start(pvt) + create_info.num_old_bundles;
   platform_assert(first_new_bundle <= node->num_old_bundles);

   for (int64 i = first_new_bundle; i < vector_length(&node->inflight_bundles);
        i++)
   {
      bundle *bndl = vector_get_ptr(&node->inflight_bundles, i);
      rc           = vector_ensure_capacity(&result->input.branches,
                                  vector_length(&result->input.branches)
                                     + vector_length(&bndl->branches));
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: vector_ensure_capacity() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         bundle_compaction_publish_terminal(
            result, BUNDLE_COMPACTION_ENDED, rc);
         bundle_compaction_destroy(result, context, STATUS_OK, NULL);
         return rc;
      }
      for (int64 j = 0; j < bundle_num_branches(bndl); j++) {
         branch_ref bref = vector_get(&bndl->branches, j);
         rc              = btree_inc_ref(
            context->cc, context->cfg->btree_cfg, branch_ref_addr(bref));
         if (!SUCCESS(rc)) {
            bundle_compaction_publish_terminal(
               result, BUNDLE_COMPACTION_ENDED, rc);
            // Only appended entries own a reference and are destroyed here.
            bundle_compaction_destroy(result, context, STATUS_OK, NULL);
            return rc;
         }
         page_type         type = bundle_branch_type(bndl);
         trunk_branch_info bi   = {bref.addr, type, bref.format};
         rc                     = vector_append(&result->input.branches, bi);
         platform_assert_status_ok(rc);
         __sync_fetch_and_add(&bc_incs, 1);
      }
   }
   result->input.num_bundles =
      vector_length(&node->inflight_bundles) - first_new_bundle;

   platform_assert(0 < result->input.num_bundles);

   result->tracker = tracker;

   *out = result;
   return STATUS_OK;
}

static uint64
trunk_pivot_state_map_hash(const data_config *data_cfg,
                           key                lbkey,
                           uint64             height)
{
   uint64 hash = data_key_hash(data_cfg, lbkey, 271828);
   hash ^= height;
   return hash % TRUNK_PIVOT_STATE_MAP_BUCKETS;
}

typedef uint64 pivot_state_map_lock;

MIGHT_WAIT static void
trunk_pivot_state_map_aquire_lock(pivot_state_map_lock  *lock,
                                  trunk_context         *context,
                                  trunk_pivot_state_map *map,
                                  key                    pivot_key,
                                  uint64                 height)
{
   *lock =
      trunk_pivot_state_map_hash(context->cfg->data_cfg, pivot_key, height);
   might_yield();
   yield_waiter waiter = YIELD_WAITER;
   while (__sync_lock_test_and_set(&map->locks[*lock], 1)) {
      yield_wait(&waiter);
   }
}

static void
trunk_pivot_state_map_release_lock(pivot_state_map_lock  *lock,
                                   trunk_pivot_state_map *map)
{
   __sync_lock_release(&map->locks[*lock]);
}

static void
trunk_pivot_state_incref(trunk_pivot_state *state)
{
   __sync_fetch_and_add(&state->refcount, 1);
}

static uint64
trunk_pivot_state_decref(trunk_pivot_state *state)
{
   uint64 oldrc = __sync_fetch_and_add(&state->refcount, -1);
   platform_assert(0 < oldrc);
   return oldrc - 1;
}

MIGHT_SPIN debug_only static void
trunk_pivot_state_print(trunk_pivot_state   *state,
                        platform_log_handle *log,
                        const data_config   *data_cfg,
                        int                  indent)
{
   platform_log(log, "%*sheight: %lu\n", indent, "", state->height);
   platform_log(log,
                "%*skey: %s\n",
                indent,
                "",
                key_string(data_cfg, key_buffer_key(&state->key)));
   platform_log(log,
                "%*subkey: %s\n",
                indent,
                "",
                key_string(data_cfg, key_buffer_key(&state->ubkey)));
   trunk_pivot_state_print_protected(state, log, indent);
}

MIGHT_SPIN debug_only static void
trunk_pivot_state_map_print(trunk_pivot_state_map *map,
                            platform_log_handle   *log,
                            const data_config     *data_cfg)
{
   platform_log(log, "pivot_state_map: %lu states\n", map->num_states);
   for (uint64 i = 0; i < TRUNK_PIVOT_STATE_MAP_BUCKETS; i++) {
      trunk_pivot_state *state = map->buckets[i];
      while (state != NULL) {
         trunk_pivot_state_print(state, log, data_cfg, 0);
         state = state->next;
      }
   }
}

static uint64 pivot_state_destructions = 0;

MIGHT_WAIT static void
trunk_pivot_state_destroy(trunk_pivot_state *state,
                          task_tracker_list *completed)
{
   platform_assert(state->refcount == 0);
   // platform_default_log("pivot_state_destroy: %p\n", state);
   // pivot_compaction_state_print(
   //    state, Platform_default_log_handle, state->context->cfg->data_cfg, 4);
   key_buffer_deinit(&state->key);
   key_buffer_deinit(&state->ubkey);
   trunk_pivot_state_deinit_protected(state, completed);
   platform_spinlock_destroy(&state->lock);
   platform_free(state->context->hid, state);
   __sync_fetch_and_add(&pivot_state_destructions, 1);
}

static void
trunk_pivot_state_map_init(trunk_pivot_state_map *map)
{
   ZERO_CONTENTS(map);
}

static void
trunk_pivot_state_map_deinit(trunk_pivot_state_map *map)
{
   ZERO_CONTENTS(map);
}

static trunk_pivot_state *
trunk_pivot_state_map_get_entry(trunk_context              *context,
                                trunk_pivot_state_map      *map,
                                const pivot_state_map_lock *lock,
                                key                         pivot_key,
                                uint64                      height)
{
   trunk_pivot_state *result = NULL;
   for (trunk_pivot_state *state = map->buckets[*lock]; state != NULL;
        state                    = state->next)
   {
      if (data_key_compare(
             context->cfg->data_cfg, key_buffer_key(&state->key), pivot_key)
             == 0
          && state->height == height)
      {
         result = state;
         break;
      }
   }
   return result;
}

static uint64 pivot_state_creations = 0;

MIGHT_WAIT static platform_status
trunk_pivot_state_map_create_entry(trunk_context              *context,
                                   trunk_pivot_state_map      *map,
                                   const pivot_state_map_lock *lock,
                                   key                         pivot_key,
                                   key                         ubkey,
                                   uint64                      height,
                                   const bundle               *pivot_bundle,
                                   trunk_pivot_state         **out)
{
   *out                     = NULL;
   trunk_pivot_state *state = TYPED_ZALLOC(context->hid, state);
   if (state == NULL) {
      platform_error_log(
         "%s():%d: platform_malloc() failed", __func__, __LINE__);
      return STATUS_NO_MEMORY;
   }

   state->refcount = 1;

   platform_status rc =
      key_buffer_init_from_key(&state->key, context->hid, pivot_key);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: key_buffer_init_from_key() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      platform_free(context->hid, state);
      return rc;
   }
   rc = key_buffer_init_from_key(&state->ubkey, context->hid, ubkey);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: key_buffer_init_from_key() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      key_buffer_deinit(&state->key);
      platform_free(context->hid, state);
      return rc;
   }
   state->context = context;
   state->height  = height;
   rc             = platform_spinlock_init(&state->lock);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: platform_spinlock_init() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      key_buffer_deinit(&state->ubkey);
      key_buffer_deinit(&state->key);
      platform_free(context->hid, state);
      return rc;
   }
   rc = trunk_pivot_state_init_protected(state, context, pivot_bundle);
   if (!SUCCESS(rc)) {
      platform_spinlock_destroy(&state->lock);
      key_buffer_deinit(&state->ubkey);
      key_buffer_deinit(&state->key);
      platform_free(context->hid, state);
      return rc;
   }

   state->next         = map->buckets[*lock];
   map->buckets[*lock] = state;
   __sync_fetch_and_add(&map->num_states, 1);
   __sync_fetch_and_add(&pivot_state_creations, 1);

   *out = state;
   return STATUS_OK;
}

static void
trunk_pivot_state_map_remove(trunk_pivot_state_map *map,
                             pivot_state_map_lock  *lock,
                             trunk_pivot_state     *tgt)
{
   trunk_pivot_state *prev = NULL;
   for (trunk_pivot_state *state = map->buckets[*lock]; state != NULL;
        prev = state, state = state->next)
   {
      if (state == tgt) {
         if (prev == NULL) {
            map->buckets[*lock] = state->next;
         } else {
            prev->next = state->next;
         }
         __sync_fetch_and_sub(&map->num_states, 1);
         break;
      }
   }
}

MIGHT_WAIT static platform_status
trunk_pivot_state_map_get_or_create_entry(trunk_context         *context,
                                          trunk_pivot_state_map *map,
                                          key                    pivot_key,
                                          key                    ubkey,
                                          uint64                 height,
                                          const bundle          *pivot_bundle,
                                          trunk_pivot_state    **out)
{
   *out                    = NULL;
   platform_status      rc = STATUS_OK;
   pivot_state_map_lock lock;
   trunk_pivot_state_map_aquire_lock(&lock, context, map, pivot_key, height);
   trunk_pivot_state *state =
      trunk_pivot_state_map_get_entry(context, map, &lock, pivot_key, height);
   if (state == NULL) {
      rc = trunk_pivot_state_map_create_entry(
         context, map, &lock, pivot_key, ubkey, height, pivot_bundle, &state);
   } else {
      trunk_pivot_state_incref(state);
   }
   trunk_pivot_state_map_release_lock(&lock, map);
   if (SUCCESS(rc)) {
      *out = state;
   }
   return rc;
}

MIGHT_WAIT static void
trunk_pivot_state_map_release_entry(trunk_context         *context,
                                    trunk_pivot_state_map *map,
                                    trunk_pivot_state     *state,
                                    task_tracker_list     *completed)
{
   trunk_pivot_state   *destroy_state = NULL;
   pivot_state_map_lock lock;
   trunk_pivot_state_map_aquire_lock(
      &lock, context, map, key_buffer_key(&state->key), state->height);
   if (0 == trunk_pivot_state_decref(state)) {
      trunk_pivot_state_map_remove(map, &lock, state);
      destroy_state = state;
   }
   trunk_pivot_state_map_release_lock(&lock, map);

   if (destroy_state != NULL) {
      trunk_pivot_state_destroy(destroy_state, completed);
   }
}

MIGHT_WAIT static bool32
trunk_pivot_state_map_abandon_pivot(trunk_context *context,
                                    key            k,
                                    uint64         height)
{
   bool32               result = FALSE;
   pivot_state_map_lock lock;
   trunk_pivot_state_map_aquire_lock(
      &lock, context, &context->pivot_states, k, height);
   trunk_pivot_state *pivot_state = trunk_pivot_state_map_get_entry(
      context, &context->pivot_states, &lock, k, height);
   if (pivot_state) {
      trunk_pivot_state_mark_abandoned(pivot_state, STATUS_OK);
      trunk_pivot_state_map_remove(&context->pivot_states, &lock, pivot_state);
      result = TRUE;
   }
   trunk_pivot_state_map_release_lock(&lock, &context->pivot_states);
   return result;
}

MIGHT_WAIT static bool32
trunk_pivot_state_map_abandon_entry(trunk_context     *context,
                                    trunk_pivot_state *pivot_state,
                                    platform_status    maplet_compaction_rc)
{
   bool32               result = FALSE;
   pivot_state_map_lock lock;
   trunk_pivot_state_map_aquire_lock(&lock,
                                     context,
                                     &context->pivot_states,
                                     key_buffer_key(&pivot_state->key),
                                     pivot_state->height);
   trunk_pivot_state *state =
      trunk_pivot_state_map_get_entry(context,
                                      &context->pivot_states,
                                      &lock,
                                      key_buffer_key(&pivot_state->key),
                                      pivot_state->height);
   if (state == pivot_state) {
      trunk_pivot_state_mark_abandoned(pivot_state, maplet_compaction_rc);
      trunk_pivot_state_map_remove(&context->pivot_states, &lock, pivot_state);
      result = TRUE;
   } else {
      trunk_pivot_state_assert_abandoned(pivot_state);
   }
   trunk_pivot_state_map_release_lock(&lock, &context->pivot_states);
   return result;
}

debug_only static void
print_pivot_states_for_node(trunk_context *context, trunk_node *node)
{
   uint64 height = trunk_node_height(node);
   for (int i = 0; i < trunk_node_num_children(node); i++) {
      key                  k = trunk_node_pivot_key(node, i);
      pivot_state_map_lock lock;
      trunk_pivot_state_map_aquire_lock(
         &lock, context, &context->pivot_states, k, height);
      trunk_pivot_state *state = trunk_pivot_state_map_get_entry(
         context, &context->pivot_states, &lock, k, height);
      if (state != NULL) {
         trunk_pivot_state_incref(state);
      }
      trunk_pivot_state_map_release_lock(&lock, &context->pivot_states);
      if (state != NULL) {
         trunk_pivot_state_print(
            state, Platform_error_log_handle, context->cfg->data_cfg, 4);
      } else {
         platform_error_log("    No pivot compaction state for pivot %d\n", i);
      }
      if (state != NULL) {
         trunk_pivot_state_decref(state);
      }
   }
}


/*********************************************
 * maplet compaction
 *********************************************/

typedef struct maplet_compaction_apply_args {
   trunk_pivot_state *state;
   uint64             num_input_bundles;
   routing_filter     base_maplet;
   routing_filter     new_maplet;
   trunk_branch_info  oldest_input_branch;
   branch_ref_vector  branches;
   // Merge callbacks may enlarge messages. Keep both nonnegative totals so
   // applying a compaction can increase bytes without relaxing stats checks.
   trunk_pivot_stats input_stats;
   trunk_pivot_stats output_stats;
   // Outputs
   bool32 found_match;
} maplet_compaction_apply_args;

static bool32
pivot_matches_compaction(const trunk_context                *context,
                         trunk_node                         *target,
                         uint64                              pivot_num,
                         const maplet_compaction_apply_args *args)
{
   trunk_pivot *pvt        = trunk_node_pivot(target, pivot_num);
   bundle      *pivot_bndl = trunk_node_pivot_bundle(target, pivot_num);

   platform_assert(0 < args->num_input_bundles);

   uint64 ifs = trunk_pivot_inflight_bundle_start(pvt);
   if (vector_length(&target->inflight_bundles) < ifs + args->num_input_bundles)
   {
      return FALSE;
   }

   bundle    *ifbndl = vector_get_ptr(&target->inflight_bundles, ifs);
   branch_ref oldest_pivot_inflight_branch = bundle_branch(ifbndl, 0);

   bool32 result =
      data_key_compare(context->cfg->data_cfg,
                       key_buffer_key(&args->state->key),
                       trunk_pivot_key(pvt))
         == 0
      && data_key_compare(context->cfg->data_cfg,
                          key_buffer_key(&args->state->ubkey),
                          trunk_node_pivot_key(target, pivot_num + 1))
            == 0
      && routing_filters_equal(&pivot_bndl->maplet, &args->base_maplet)
      && oldest_pivot_inflight_branch.addr == args->oldest_input_branch.addr;
   return result;
}

static platform_status
trunk_apply_changes_maplet_compaction(trunk_context *context,
                                      uint64         addr,
                                      trunk_node    *target,
                                      void          *arg)
{
   platform_status               rc;
   maplet_compaction_apply_args *args = (maplet_compaction_apply_args *)arg;

   for (uint64 i = 0; i < trunk_node_num_children(target); i++) {
      if (trunk_node_is_leaf(target)) {
         debug_assert(
            trunk_node_is_well_formed_leaf(context->cfg->data_cfg, target));
      } else {
         debug_assert(
            trunk_node_is_well_formed_index(context->cfg->data_cfg, target));
      }

      if (pivot_matches_compaction(context, target, i, args)) {
         bundle *bndl = trunk_node_pivot_bundle(target, i);
         rc = bundle_add_branches(bndl, args->new_maplet, &args->branches);
         if (!SUCCESS(rc)) {
            platform_error_log("apply_changes_maplet_compaction: "
                               "bundle_add_branches failed: %d\n",
                               rc.r);
            return rc;
         }
         trunk_pivot *pvt = trunk_node_pivot(target, i);
         trunk_pivot_set_inflight_bundle_start(
            pvt,
            trunk_pivot_inflight_bundle_start(pvt) + args->num_input_bundles);
         rc = trunk_pivot_add_tuple_counts(pvt, -1, args->input_stats);
         if (SUCCESS(rc)) {
            rc = trunk_pivot_add_tuple_counts(pvt, 1, args->output_stats);
         }
         if (!SUCCESS(rc)) {
            platform_error_log("apply_changes_maplet_compaction: invalid "
                               "pivot statistics: %d\n",
                               rc.r);
            return rc;
         }
         args->found_match = TRUE;
         break;
      }
   }

   if (trunk_node_is_leaf(target)) {
      debug_assert(
         trunk_node_is_well_formed_leaf(context->cfg->data_cfg, target));
   } else {
      debug_assert(
         trunk_node_is_well_formed_index(context->cfg->data_cfg, target));
   }


   return STATUS_OK;
}

MIGHT_SPIN static bool32
trunk_pivot_state_validate_maplet_compaction(
   trunk_pivot_state                *state,
   const maplet_compaction_snapshot *snapshot)
{
   bool32 result = TRUE;

   trunk_pivot_state_lock(state);
   if (state->protected.abandoned) {
      result = FALSE;
   } else {
      platform_assert(state->protected.bundle_compactions == snapshot->first);
      platform_assert(routing_filters_equal(&state->protected.maplet,
                                            &snapshot->base_maplet));
   }
   trunk_pivot_state_unlock(state);

   return result;
}

MIGHT_WAIT static maplet_compaction_finish_result
trunk_pivot_state_commit_maplet_compaction(
   trunk_pivot_state                *state,
   const maplet_compaction_snapshot *snapshot,
   maplet_compaction_apply_args     *apply_args,
   routing_filter                   *new_maplet,
   bool32                           *new_maplet_owned)
{
   maplet_compaction_finish_result result     = {.rc = STATUS_OK};
   routing_filter                  old_maplet = NULL_ROUTING_FILTER;

   trunk_pivot_state_lock(state);
   platform_assert(!state->protected.abandoned);
   platform_assert(state->protected.bundle_compactions == snapshot->first);
   platform_assert(
      routing_filters_equal(&state->protected.maplet, &snapshot->base_maplet));

   if (new_maplet->addr != state->protected.maplet.addr) {
      old_maplet              = state->protected.maplet;
      state->protected.maplet = *new_maplet;
      *new_maplet_owned       = FALSE;
   }
   state->protected.num_branches += vector_length(&apply_args->branches);

   result.completed_bcs =
      bundle_compactions_extract_through_locked(state, snapshot->last);

   if (state->protected.bundle_compactions
       && bundle_compaction_consumable(state->protected.bundle_compactions))
   {
      result.enqueue_followup = TRUE;
   }
   trunk_pivot_state_unlock(state);

   // Dropping the last reference reads the filter's metadata and discards its
   // pages, so it can wait for I/O. Do not do that under the spin lock.
   routing_filter_dec_ref(state->context->cc, &old_maplet);

   return result;
}

MIGHT_WAIT static maplet_compaction_finish_result
trunk_pivot_state_apply_maplet_compaction(
   trunk_pivot_state                *state,
   const maplet_compaction_snapshot *snapshot,
   maplet_compaction_apply_args     *apply_args,
   routing_filter                   *new_maplet,
   bool32                           *new_maplet_owned)
{
   maplet_compaction_finish_result result  = {.rc = STATUS_OK};
   trunk_context                  *context = state->context;

   if (!trunk_pivot_state_validate_maplet_compaction(state, snapshot)) {
      return result;
   }

   result.rc = trunk_apply_changes(context,
                                   key_buffer_key(&state->key),
                                   key_buffer_key(&state->ubkey),
                                   state->height,
                                   trunk_apply_changes_maplet_compaction,
                                   apply_args);

   if (!SUCCESS(result.rc)) {
      platform_error_log("maplet_compaction_task: apply_changes failed: %d\n",
                         result.rc.r);
      result.must_abandon = TRUE;
   } else if (!apply_args->found_match) {
      platform_assert(FALSE,
                      "Failed to find matching pivot after validating "
                      "maplet compaction state\n");
      result.rc           = STATUS_INVALID_STATE;
      result.must_abandon = TRUE;
   } else {
      result = trunk_pivot_state_commit_maplet_compaction(
         state, snapshot, apply_args, new_maplet, new_maplet_owned);
   }

   return result;
}

MIGHT_WAIT static void
bundle_compactions_destroy(bundle_compaction *completed_bcs,
                           trunk_context     *context,
                           task_tracker_list *completed)
{
   while (completed_bcs != NULL) {
      bundle_compaction *next = completed_bcs->next;
      bundle_compaction_destroy(completed_bcs, context, STATUS_OK, completed);
      completed_bcs = next;
   }
}

MIGHT_WAIT static void
enqueue_maplet_compaction(trunk_pivot_state *args);

MIGHT_WAIT static void
maplet_compaction_task(task *arg)
{
   platform_status    rc         = STATUS_OK;
   trunk_pivot_state *state      = container_of(arg, trunk_pivot_state, tsk);
   trunk_context     *context    = state->context;
   routing_filter     new_maplet = NULL_ROUTING_FILTER;
   bool32             new_maplet_owned = FALSE;
   maplet_compaction_apply_args apply_args;
   bundle_compaction           *bc                  = NULL;
   uint64                       num_builds          = 0;
   uint64                       total_build_time_ns = 0;
   bool32                       attempted_apply     = FALSE;
   maplet_compaction_snapshot   snapshot;
   task_tracker_list            completed;

   task_tracker_list_init(&completed);

   ZERO_STRUCT(apply_args);
   apply_args.state = state;
   vector_init(&apply_args.branches, PROCESS_PRIVATE_HEAP_ID);

   rc = trunk_pivot_state_prepare_maplet_compaction(
      state, &new_maplet, &new_maplet_owned, &snapshot);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "maplet_compaction_task: retaining the base maplet failed: %s\n",
         platform_status_to_string(rc));
      goto cleanup;
   }
   if (snapshot.abandoned) {
      goto cleanup;
   }
   platform_assert(snapshot.first != NULL);
   platform_assert(0 < vector_length(&snapshot.first->input.branches));
   apply_args.base_maplet = snapshot.base_maplet;
   apply_args.oldest_input_branch =
      vector_get(&snapshot.first->input.branches, 0);

   for (bc = snapshot.first; bc != NULL; bc = bc->next) {
      if (!branch_is_null(bc->output.branch)) {
         uint64 filter_build_start;
         filter_build_start = platform_get_timestamp();

         routing_filter tmp_maplet;
         rc = routing_filter_add(context->cc,
                                 context->cfg->filter_cfg,
                                 &new_maplet,
                                 &tmp_maplet,
                                 bc->output.fingerprints,
                                 bc->output.stats.num_tuples,
                                 snapshot.base_num_branches
                                    + vector_length(&apply_args.branches));
         if (!SUCCESS(rc)) {
            platform_error_log(
               "maplet_compaction_task: routing_filter_add failed: %d\n", rc.r);
            goto cleanup;
         }
         routing_filter_dec_ref(context->cc, &new_maplet);
         new_maplet = tmp_maplet;

         rc = vector_append(&apply_args.branches, bc->output.branch);
         if (!SUCCESS(rc)) {
            platform_error_log(
               "maplet_compaction_task: vector_append failed: %d\n", rc.r);
            goto cleanup;
         }

         num_builds++;
         uint64 filter_build_time_ns =
            platform_timestamp_elapsed(filter_build_start);
         total_build_time_ns += filter_build_time_ns;
         if (context->stats) {
            trunk_stats *stats = trunk_current_stats(context);
            stats_add(&stats->maplet_builds[state->height], 1);
            stats_add(&stats->maplet_build_time_ns[state->height],
                      filter_build_time_ns);
            stats_add(&stats->maplet_tuples[state->height],
                      new_maplet.num_fingerprints);
            stats_max(&stats->maplet_build_time_max_ns[state->height],
                      filter_build_time_ns);
         }
      }

      rc = trunk_pivot_stats_add(
         apply_args.input_stats, bc->input.stats, &apply_args.input_stats);
      if (SUCCESS(rc)) {
         rc = trunk_pivot_stats_add(apply_args.output_stats,
                                    bc->output.stats,
                                    &apply_args.output_stats);
      }
      if (!SUCCESS(rc)) {
         platform_error_log("maplet_compaction_task: invalid pivot statistics: "
                            "%d\n",
                            rc.r);
         goto cleanup;
      }
      apply_args.num_input_bundles += bc->input.num_bundles;

      if (bc == snapshot.last) {
         break;
      }
   }

   platform_assert(0 < apply_args.num_input_bundles);

   apply_args.new_maplet = new_maplet;

   trunk_modification_begin(context);

   attempted_apply = TRUE;

   maplet_compaction_finish_result finish =
      trunk_pivot_state_apply_maplet_compaction(
         state, &snapshot, &apply_args, &new_maplet, &new_maplet_owned);
   rc = finish.rc;

   if (finish.must_abandon) {
      trunk_pivot_state_map_abandon_entry(context, state, rc);
   }

   trunk_modification_end(context);

   if (attempted_apply && (!SUCCESS(rc) || !apply_args.found_match)) {
      if (context->stats) {
         trunk_stats *stats = trunk_current_stats(context);
         stats_add(&stats->maplet_builds_discarded[state->height], num_builds);
         stats_add(&stats->maplet_build_time_wasted_ns[state->height],
                   total_build_time_ns);
      }
   }

   if (finish.completed_bcs != NULL) {
      bundle_compactions_destroy(finish.completed_bcs, context, &completed);
   }

   if (finish.enqueue_followup) {
      enqueue_maplet_compaction(state);
   }

cleanup:
   if (!attempted_apply && !SUCCESS(rc)) {
      trunk_pivot_state_map_abandon_entry(context, state, rc);
   }
   if (new_maplet_owned) {
      routing_filter_dec_ref(context->cc, &new_maplet);
   }
   vector_deinit(&apply_args.branches);

   trunk_pivot_state_map_release_entry(
      context, &context->pivot_states, state, &completed);
   task_tracker_notify_all(&completed);
}

static void
enqueue_maplet_compaction(trunk_pivot_state *args)
{
   trunk_pivot_state_incref(args);
   task_enqueue(args->context->ts,
                TASK_TYPE_NORMAL,
                &args->tsk,
                maplet_compaction_task,
                TRUE);
}

/************************
 * bundle compaction
 ************************/

MIGHT_WAIT static platform_status
compute_input_stats(trunk_context            *context,
                    trunk_branch_info_vector *branches,
                    key                       lb,
                    key                       ub,
                    trunk_pivot_stats        *input_stats)
{
   *input_stats = TRUNK_STATS_ZERO;
   for (uint64 i = 0; i < vector_length(branches); i++) {
      trunk_branch_info bi = vector_get(branches, i);
      btree_pivot_stats btree_stats;
      platform_status   rc = btree_count_in_range(context->cc,
                                                context->cfg->btree_cfg,
                                                bi.addr,
                                                bi.format,
                                                lb,
                                                ub,
                                                &btree_stats);
      if (!SUCCESS(rc)) {
         return rc;
      }
      trunk_pivot_stats stats =
         trunk_pivot_stats_from_btree_pivot_stats(btree_stats);
      rc = trunk_pivot_stats_add(*input_stats, stats, input_stats);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   return STATUS_OK;
}


MIGHT_WAIT static void
bundle_compaction_task(task *arg)
{
   platform_status    rc;
   bundle_compaction *bc      = container_of(arg, bundle_compaction, tsk);
   trunk_pivot_state *state   = bc->input.pivot_state;
   trunk_context     *context = state->context;
   task_tracker_list  completed;

   task_tracker_list_init(&completed);

   if (context->stats) {
      stats_add(&trunk_current_stats(context)->compactions[state->height], 1);
   }

   if (trunk_pivot_state_abort_bundle_compaction_if_abandoned(state, bc)) {
      bc = NULL; // Cannot touch bc after switching to terminal state

      trunk_pivot_state_map_release_entry(
         context, &context->pivot_states, state, &completed);

      // Notify after releasing all locks
      task_tracker_notify_all(&completed);

      return;
   }

   uint64 compaction_start = platform_get_timestamp();

   platform_assert(0 < vector_length(&bc->input.branches));

   trunk_branch_merger merger;
   trunk_branch_merger_init(&merger,
                            PROCESS_PRIVATE_HEAP_ID,
                            context->cfg,
                            key_buffer_key(&state->key),
                            key_buffer_key(&state->ubkey),
                            0);
   rc = trunk_branch_merger_add_branches(&merger,
                                         vector_length(&bc->input.branches),
                                         vector_data(&bc->input.branches));
   if (!SUCCESS(rc)) {
      platform_error_log(
         "branch_merger_add_branches failed for state: %p bc: %p: %s\n",
         state,
         bc,
         platform_status_to_string(rc));
      goto cleanup_branch_merger;
   }

   rc = compute_input_stats(context,
                            &bc->input.branches,
                            key_buffer_key(&state->key),
                            key_buffer_key(&state->ubkey),
                            &bc->input.stats);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "compute_input_stats failed for state: %p bc: %p: %s\n",
         state,
         bc,
         platform_status_to_string(rc));
      goto cleanup_branch_merger;
   }

   rc = trunk_branch_merger_build_merge_itor(
      &merger, context->cc, bc->input.merge_mode);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "branch_merger_build_merge_itor failed for state: %p bc: %p: %s\n",
         state,
         bc,
         platform_status_to_string(rc));
      goto cleanup_branch_merger;
   }

   btree_pack_req pack_req;
   rc = btree_pack_req_init(&pack_req,
                            context->cc,
                            context->cfg->btree_cfg,
                            &merger.merge_itor->super,
                            bc->input.stats.num_tuples,
                            context->hid,
                            .seed                 = state->hash_seed,
                            .collect_fingerprints = TRUE);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "btree_pack_req_init failed for state: %p bc: %p: %s\n",
         state,
         bc,
         platform_status_to_string(rc));
      goto cleanup_branch_merger;
   }

   uint64 pack_start = platform_get_timestamp();
   rc                = btree_pack(&pack_req);
   if (!SUCCESS(rc)) {
      platform_error_log("btree_pack failed for state: %p bc: %p: %s\n",
                         state,
                         bc,
                         platform_status_to_string(rc));
      goto cleanup_pack_req;
   }
   if (context->stats) {
      trunk_stats *stats = trunk_current_stats(context);
      stats_add(&stats->compaction_pack_time_ns[state->height],
                platform_timestamp_elapsed(pack_start));
   }

   bc->output.branch = create_branch_ref(pack_req.root_addr, pack_req.format);
   bc->output.stats  = (trunk_pivot_stats){
       .num_tuples   = pack_req.num_tuples,
       .num_kv_bytes = pack_req.key_bytes + pack_req.message_bytes};
   // trunk_pivot_stats_subtract(bc->input.stats, bc->output.stats);
   bc->output.fingerprints  = pack_req.fingerprint_arr;
   pack_req.fingerprint_arr = NULL;

   if (context->stats) {
      trunk_stats *stats = trunk_current_stats(context);
      stats_add(&stats->compaction_tuples[state->height], pack_req.num_tuples);
      stats_max(&stats->compaction_max_tuples[state->height],
                pack_req.num_tuples);
      bc->output.time_ns = platform_timestamp_elapsed(compaction_start);
      stats_add(&stats->compaction_time_ns[state->height], bc->output.time_ns);
      stats_max(&stats->compaction_time_max_ns[state->height],
                bc->output.time_ns);
   }

cleanup_pack_req:
   btree_pack_req_deinit(&pack_req, context->hid);
cleanup_branch_merger:
   trunk_branch_merger_deinit(&merger);

   bool32 must_enqueue_maplet_compaction =
      trunk_pivot_state_finish_bundle_compaction(state, bc, rc);
   bc = NULL; // Cannot touch bc after switching to terminal state

   if (must_enqueue_maplet_compaction) {
      enqueue_maplet_compaction(state);
   }

   trunk_pivot_state_map_release_entry(
      context, &context->pivot_states, state, &completed);
   task_tracker_notify_all(&completed);
}

MIGHT_WAIT static platform_status
enqueue_bundle_compaction(trunk_context     *context,
                          trunk_node        *node,
                          task_tracker      *tracker,
                          task_tracker_list *completed)
{
   uint64          height       = trunk_node_height(node);
   uint64          num_children = trunk_node_num_children(node);
   platform_status result       = STATUS_OK;

   for (uint64 pivot_num = 0; pivot_num < num_children; pivot_num++) {
      if (trunk_node_pivot_has_received_bundles(node, pivot_num)) {
         platform_status rc        = STATUS_OK;
         key             pivot_key = trunk_node_pivot_key(node, pivot_num);
         key             ubkey     = trunk_node_pivot_key(node, pivot_num + 1);
         bundle *pivot_bundle      = trunk_node_pivot_bundle(node, pivot_num);
         trunk_pivot_state *state  = NULL;
         bundle_compaction *bc     = NULL;

         rc = trunk_pivot_state_map_get_or_create_entry(context,
                                                        &context->pivot_states,
                                                        pivot_key,
                                                        ubkey,
                                                        height,
                                                        pivot_bundle,
                                                        &state);
         if (!SUCCESS(rc)) {
            platform_error_log("enqueue_bundle_compaction: "
                               "pivot_state_map_get_or_create failed\n");
            goto next;
         }

         rc = bundle_compaction_create(
            context, node, pivot_num, state, tracker, &bc);
         if (!SUCCESS(rc)) {
            platform_error_log("enqueue_bundle_compaction: "
                               "bundle_compaction_create failed\n");
            goto next;
         }
         if (tracker != NULL) {
            task_tracker_add(tracker);
         }

         trunk_pivot_state_incref(state);

         trunk_pivot_state_append_compaction(state, bc);

         // The task takes the extra pivot reference and any tracker reference.
         task_enqueue(context->ts,
                      TASK_TYPE_NORMAL,
                      &bc->tsk,
                      bundle_compaction_task,
                      FALSE);

      next:
         if (!SUCCESS(rc) && SUCCESS(result)) {
            result = rc;
         }
         if (state != NULL) {
            // undoes trunk_pivot_state_map_get_or_create
            trunk_pivot_state_map_release_entry(
               context, &context->pivot_states, state, completed);
            state = NULL; // cannot touch state after release
         }
      }
   }

   return result;
}

static void
incorporation_tasks_init(incorporation_tasks *itasks, platform_heap_id hid)
{
   vector_init(&itasks->node_compactions, hid);
}

static void
incorporation_tasks_deinit(incorporation_tasks *itasks, trunk_context *context)
{
   VECTOR_APPLY_TO_PTRS(&itasks->node_compactions, trunk_node_deinit, context);
   vector_deinit(&itasks->node_compactions);
}

MIGHT_WAIT static platform_status
incorporation_tasks_execute(incorporation_tasks *itasks,
                            trunk_context       *context,
                            task_tracker        *tracker,
                            task_tracker_list   *completed)
{
   platform_status result = STATUS_OK;

   for (uint64 i = 0; i < vector_length(&itasks->node_compactions); i++) {
      trunk_node     *node = vector_get_ptr(&itasks->node_compactions, i);
      platform_status rc =
         enqueue_bundle_compaction(context, node, tracker, completed);
      if (!SUCCESS(rc)) {
         platform_error_log("incorporation_tasks_execute: "
                            "enqueue_bundle_compaction failed: %d\n",
                            rc.r);
         if (SUCCESS(result)) {
            result = rc;
         }
      }
   }

   return result;
}

MIGHT_WAIT static platform_status
serialize_nodes_and_save_contingent_compactions(
   trunk_context                *context,
   trunk_node_vector            *nodes,
   trunk_ondisk_node_ref_vector *result,
   incorporation_tasks          *itasks)
{
   platform_status rc;

   rc = serialize_nodes(context, nodes, result);
   if (!SUCCESS(rc)) {
      platform_error_log("serialize_nodes_and_save_contingent_compactions: "
                         "serialize_nodes failed: %d\n",
                         rc.r);
      return rc;
   }

   rc = vector_append_vector(&itasks->node_compactions, nodes);
   if (!SUCCESS(rc)) {
      VECTOR_APPLY_TO_ELTS(
         result, trunk_ondisk_node_ref_destroy, context, context->hid);
      vector_truncate(result, 0);
   }

   if (SUCCESS(rc)) {
      vector_truncate(nodes, 0);
   }

   return rc;
}


/************************
 * accounting maintenance
 ************************/

MIGHT_WAIT static platform_status
accumulate_branch_tuple_counts_in_range(branch_ref         bref,
                                        trunk_context     *context,
                                        key                minkey,
                                        key                maxkey,
                                        btree_pivot_stats *acc)
{
   btree_pivot_stats stats;
   platform_status   rc = btree_count_in_range(context->cc,
                                             context->cfg->btree_cfg,
                                             branch_ref_addr(bref),
                                             bref.format,
                                             minkey,
                                             maxkey,
                                             &stats);
   if (!SUCCESS(rc)) {
      return rc;
   }
   acc->num_kvs += stats.num_kvs;
   acc->key_bytes += stats.key_bytes;
   acc->message_bytes += stats.message_bytes;

   return STATUS_OK;
}

MIGHT_WAIT static platform_status
accumulate_branches_tuple_counts_in_range(const branch_ref_vector *brefs,
                                          trunk_context           *context,
                                          key                      minkey,
                                          key                      maxkey,
                                          btree_pivot_stats       *acc)
{
   return VECTOR_FAILABLE_FOR_LOOP_ELTS(brefs,
                                        0,
                                        vector_length(brefs),
                                        accumulate_branch_tuple_counts_in_range,
                                        context,
                                        minkey,
                                        maxkey,
                                        acc);
}

MIGHT_WAIT static platform_status
accumulate_inflight_bundle_tuple_counts_in_range(bundle             *bndl,
                                                 trunk_context      *context,
                                                 trunk_pivot_vector *pivots,
                                                 uint64              child_num,
                                                 btree_pivot_stats  *acc)
{
   key minkey = trunk_pivot_key(vector_get(pivots, child_num));
   key maxkey = trunk_pivot_key(vector_get(pivots, child_num + 1));

   return accumulate_branches_tuple_counts_in_range(
      &bndl->branches, context, minkey, maxkey, acc);
}

/*****************************************************
 * Receive bundles -- used in flushes and leaf splits
 *****************************************************/

MIGHT_WAIT static platform_status
trunk_node_receive_bundles(trunk_context *context,
                           trunk_node    *node,
                           bundle        *pivot_bundle,
                           bundle_vector *inflight,
                           uint64         inflight_start)
{
   platform_status rc;

   rc = vector_ensure_capacity(&node->inflight_bundles,
                               vector_length(&node->inflight_bundles)
                                  + (pivot_bundle ? 1 : 0)
                                  + vector_length(inflight));
   if (!SUCCESS(rc)) {
      platform_error_log("node_receive_bundles: vector_ensure_capacity failed: "
                         "%d\n",
                         rc.r);
      return rc;
   }

   if (pivot_bundle && 0 < bundle_num_branches(pivot_bundle)) {
      rc = VECTOR_EMPLACE_APPEND(&node->inflight_bundles,
                                 bundle_init_copy,
                                 pivot_bundle,
                                 PROCESS_PRIVATE_HEAP_ID);
      if (!SUCCESS(rc)) {
         platform_error_log("node_receive_bundles: bundle_init_copy failed: "
                            "%d\n",
                            rc.r);
         return rc;
      }
   }

   for (uint64 i = inflight_start; i < vector_length(inflight); i++) {
      bundle *bndl = vector_get_ptr(inflight, i);
      rc           = VECTOR_EMPLACE_APPEND(&node->inflight_bundles,
                                 bundle_init_copy,
                                 bndl,
                                 PROCESS_PRIVATE_HEAP_ID);
      if (!SUCCESS(rc)) {
         platform_error_log("node_receive_bundles: bundle_init_copy failed: "
                            "%d\n",
                            rc.r);
         return rc;
      }
   }

   for (uint64 i = 0; i < trunk_node_num_children(node); i++) {
      btree_pivot_stats btree_stats;
      ZERO_CONTENTS(&btree_stats);
      if (pivot_bundle) {
         rc = accumulate_inflight_bundle_tuple_counts_in_range(
            pivot_bundle, context, &node->pivots, i, &btree_stats);
         if (!SUCCESS(rc)) {
            platform_error_log(
               "node_receive_bundles: "
               "accumulate_inflight_bundle_tuple_counts_in_range "
               "failed: %d\n",
               rc.r);
            return rc;
         }
      }
      for (uint64 j = inflight_start; j < vector_length(inflight); j++) {
         bundle *bndl = vector_get_ptr(inflight, j);
         rc           = accumulate_inflight_bundle_tuple_counts_in_range(
            bndl, context, &node->pivots, i, &btree_stats);
         if (!SUCCESS(rc)) {
            platform_error_log(
               "node_receive_bundles: "
               "accumulate_inflight_bundle_tuple_counts_in_range "
               "failed: %d\n",
               rc.r);
            return rc;
         }
      }
      trunk_pivot_stats trunk_stats =
         trunk_pivot_stats_from_btree_pivot_stats(btree_stats);
      trunk_pivot *pvt = trunk_node_pivot(node, i);
      rc               = trunk_pivot_add_tuple_counts(pvt, 1, trunk_stats);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "node_receive_bundles: invalid pivot statistics: %d\n", rc.r);
         return rc;
      }
   }

   return rc;
}

/************************
 * leaf splits
 ************************/

static bool
leaf_might_need_to_split(const trunk_config *cfg,
                         uint64              routing_filter_tuple_limit,
                         trunk_node         *leaf)
{
   return routing_filter_tuple_limit < trunk_leaf_num_tuples(leaf)
          || (__uint128_t)cfg->incorporation_size_kv_bytes * cfg->target_fanout
                < trunk_leaf_num_kv_bytes(leaf);
}

MIGHT_WAIT static platform_status
leaf_estimate_unique_keys(trunk_context *context,
                          trunk_node    *leaf,
                          uint64        *estimate)
{
   platform_status rc;

   debug_assert(trunk_node_is_well_formed_leaf(context->cfg->data_cfg, leaf));

   routing_filter_vector maplets;
   vector_init(&maplets, PROCESS_PRIVATE_HEAP_ID);
   rc = vector_ensure_capacity(&maplets,
                               vector_length(&leaf->inflight_bundles) + 1);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_estimate_unique_keys: vector_ensure_capacity "
                         "failed: %d\n",
                         rc.r);
      goto cleanup;
   }

   // rc = VECTOR_MAP_PTRS(&maplets, bundle_maplet, &leaf->inflight_bundles);
   // if (!SUCCESS(rc)) {
   //    platform_error_log("leaf_estimate_unique_keys: VECTOR_MAP_PTRS failed:
   //    "
   //                       "%d\n",
   //                       rc.r);
   //    goto cleanup;
   // }

   // bundle pivot_bundle = vector_get(&leaf->pivot_bundles, 0);
   // rc                  = vector_append(&maplets,
   // bundle_maplet(&pivot_bundle)); if (!SUCCESS(rc)) {
   //    platform_error_log(
   //       "leaf_estimate_unique_keys: vector_append failed: %d\n", rc.r);
   //    goto cleanup;
   // }

   uint64 unfiltered_tuples = 0;
   uint64 num_fp            = 0;
   uint64 num_unique_fp     = 0;
   for (uint16 inflight_maplet_num = 0;
        inflight_maplet_num < vector_length(&leaf->inflight_bundles);
        inflight_maplet_num++)
   {
      bundle *bndl =
         vector_get_ptr(&leaf->inflight_bundles, inflight_maplet_num);
      routing_filter maplet = bundle_maplet(bndl);
      if (routing_filters_equal(&maplet, &NULL_ROUTING_FILTER)) {
         btree_pivot_stats stats;
         platform_assert(bundle_num_branches(bndl) <= 1);
         rc = btree_count_in_range(context->cc,
                                   context->cfg->btree_cfg,
                                   bundle_branch(bndl, 0).addr,
                                   bundle_branch(bndl, 0).format,
                                   trunk_node_pivot_min_key(leaf),
                                   trunk_node_pivot_max_key(leaf),
                                   &stats);
         if (!SUCCESS(rc)) {
            goto cleanup;
         }
         unfiltered_tuples += stats.num_kvs;
      } else {
         rc = vector_append(&maplets, maplet);
         platform_assert_status_ok(rc);
         num_fp += maplet.num_fingerprints;
         num_unique_fp += maplet.num_unique;
      }
   }

   bundle         pivot_bundle = vector_get(&leaf->pivot_bundles, 0);
   routing_filter pivot_maplet = bundle_maplet(&pivot_bundle);
   if (routing_filters_equal(&pivot_maplet, &NULL_ROUTING_FILTER)) {
      platform_assert(bundle_num_branches(&pivot_bundle) <= 1);
      if (bundle_num_branches(&pivot_bundle) == 1) {
         btree_pivot_stats stats;
         rc = btree_count_in_range(context->cc,
                                   context->cfg->btree_cfg,
                                   bundle_branch(&pivot_bundle, 0).addr,
                                   bundle_branch(&pivot_bundle, 0).format,
                                   trunk_node_pivot_min_key(leaf),
                                   trunk_node_pivot_max_key(leaf),
                                   &stats);
         if (!SUCCESS(rc)) {
            goto cleanup;
         }
         unfiltered_tuples += stats.num_kvs;
      }
   } else {
      rc = vector_append(&maplets, pivot_maplet);
      platform_assert_status_ok(rc);
   }

   *estimate = unfiltered_tuples;

   if (0 < num_fp) {
      uint32 num_globally_unique_fp;
      uint32 estimate_fingerprint_size;
      rc = routing_filter_estimate_unique_fp(context->cc,
                                             context->cfg->filter_cfg,
                                             PROCESS_PRIVATE_HEAP_ID,
                                             vector_data(&maplets),
                                             vector_length(&maplets),
                                             &num_globally_unique_fp,
                                             &estimate_fingerprint_size);
      if (!SUCCESS(rc)) {
         platform_error_log("leaf_estimate_unique_keys: "
                            "routing_filter_estimate_unique_fp failed: %d\n",
                            rc.r);
         goto cleanup;
      }

      num_globally_unique_fp = routing_filter_estimate_unique_keys_from_count(
         estimate_fingerprint_size, num_globally_unique_fp);

      /*
       * The inflight maplets cover their bundles' whole key ranges, which can
       * extend beyond this leaf (e.g. after a leaf split), so the global count
       * includes keys of other leaves. Remove those by scaling the maplets'
       * unique fingerprints by the fraction of their fingerprints outside
       * this leaf. The leaf's tuples in these bundles are its total less the
       * unfiltered tuples counted above and the pivot bundle's tuples (maplet
       * compaction adds one fingerprint per pivot bundle tuple).
       */
      uint64 num_other_tuples = unfiltered_tuples;
      if (!routing_filters_equal(&pivot_maplet, &NULL_ROUTING_FILTER)) {
         num_other_tuples += pivot_maplet.num_fingerprints;
      }
      uint64 num_tuples     = trunk_leaf_num_tuples(leaf);
      uint64 num_leaf_sb_fp = 0;
      if (num_other_tuples < num_tuples) {
         num_leaf_sb_fp = MIN(num_tuples - num_other_tuples, num_fp);
      }
      uint64 est_num_leaf_sb_unique =
         (__uint128_t)num_unique_fp * num_leaf_sb_fp / num_fp;
      uint64 est_num_non_leaf_sb_unique =
         num_unique_fp - est_num_leaf_sb_unique;

      if (est_num_non_leaf_sb_unique < num_globally_unique_fp) {
         *estimate += num_globally_unique_fp - est_num_non_leaf_sb_unique;
      }
   } else if (!routing_filters_equal(&pivot_maplet, &NULL_ROUTING_FILTER)) {
      /*
       * With only fresh, unfiltered inflight bundles, num_fp is zero even
       * though the existing pivot bundle may contain most of the leaf.  There
       * is no filtered inflight population from which to estimate overlap, so
       * use the pivot maplet's own unique-key estimate and retain the existing
       * conservative assumption that every unfiltered tuple is unique.
       */
      *estimate += routing_filter_estimate_unique_keys(&pivot_maplet);
   }

   *estimate = MIN(*estimate, trunk_leaf_num_tuples(leaf));

cleanup:
   vector_deinit(&maplets);
   return rc;
}

/* An existing pivot maplet keeps its encoding while branches are appended.
 * Respect that instance's capacity when new creation defaults are larger. */
static uint64
trunk_node_filter_limit(const trunk_context *context, const trunk_node *node)
{
   cache_config *cache_cfg = cache_get_config(context->cc);
   uint64        limit =
      routing_filter_max_fingerprints(cache_cfg, context->cfg->filter_cfg);
   for (uint64 i = 0; i < vector_length(&node->pivot_bundles); i++) {
      const routing_filter *filter =
         &vector_get_ptr(&node->pivot_bundles, i)->maplet;
      if (filter->addr != 0) {
         limit =
            MIN(limit,
                routing_filter_max_fingerprints_for_filter(cache_cfg, filter));
      }
   }
   return limit;
}

MIGHT_WAIT static platform_status
leaf_split_target_num_leaves(trunk_context *context,
                             trunk_node    *leaf,
                             uint64        *target)
{
   debug_assert(trunk_node_is_well_formed_leaf(context->cfg->data_cfg, leaf));

   uint64 rflimit = trunk_node_filter_limit(context, leaf);

   if (!leaf_might_need_to_split(context->cfg, rflimit, leaf)) {
      *target = 1;
      return STATUS_OK;
   }

   uint64 num_tuples = trunk_leaf_num_tuples(leaf);
   if (num_tuples == 0) {
      platform_error_log("leaf_split_target_num_leaves: nonzero leaf size "
                         "with no tuples\n");
      return STATUS_INVALID_STATE;
   }

   uint64          estimated_unique_keys;
   platform_status rc =
      leaf_estimate_unique_keys(context, leaf, &estimated_unique_keys);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split_target_num_leaves: "
                         "leaf_estimate_unique_keys failed: %d\n",
                         rc.r);
      return rc;
   }

   if (estimated_unique_keys > (__uint128_t)num_tuples * 19 / 20) {
      estimated_unique_keys = num_tuples;
   }
   // estimated_unique_keys <= num_tuples, so this is at most kv_bytes.
   uint64 kv_bytes = trunk_leaf_num_kv_bytes(leaf);
   uint64 estimated_unique_kv_bytes =
      (__uint128_t)estimated_unique_keys * kv_bytes / num_tuples;
   uint64 target_num_leaves = ((__uint128_t)estimated_unique_kv_bytes
                               + context->cfg->incorporation_size_kv_bytes / 2)
                              / context->cfg->incorporation_size_kv_bytes;

   uint64 min_num_leaves = num_tuples / rflimit + (num_tuples % rflimit != 0);
   if (target_num_leaves < min_num_leaves) {
      target_num_leaves = min_num_leaves;
   }

   if (target_num_leaves < 1) {
      target_num_leaves = 1;
   }

   *target = target_num_leaves;

   return STATUS_OK;
}

typedef VECTOR(key_buffer) key_buffer_vector;

MIGHT_WAIT static platform_status
leaf_split_select_pivots(trunk_context     *context,
                         trunk_node        *leaf,
                         uint64             target_num_leaves,
                         key_buffer_vector *pivots)
{
   timestamp       trace_start  = platform_trace_begin();
   uint64          trace_height = UINT64_MAX, trace_entries = 0;
   platform_status rc;
   trunk_pivot    *first   = vector_get(&leaf->pivots, 0);
   trunk_pivot    *last    = vector_get(&leaf->pivots, 1);
   key             min_key = first->key;
   key             max_key = last->key;

   trunk_branch_merger merger;
   trunk_branch_merger_init(&merger,
                            PROCESS_PRIVATE_HEAP_ID,
                            context->cfg,
                            min_key,
                            max_key,
                            context->cfg->branch_rough_count_height);

   rc = VECTOR_EMPLACE_APPEND(
      pivots, key_buffer_init_from_key, PROCESS_PRIVATE_HEAP_ID, min_key);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split_select_pivots: "
                         "VECTOR_EMPLACE_APPEND failed: %d\n",
                         rc.r);
      goto cleanup;
   }

   rc = trunk_branch_merger_add_bundle(&merger,
                                       vector_get_ptr(&leaf->pivot_bundles, 0));
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split_select_pivots: "
                         "branch_merger_add_bundle failed: %d\n",
                         rc.r);
      goto cleanup;
   }

   for (uint64 bundle_num = trunk_pivot_inflight_bundle_start(first);
        bundle_num < vector_length(&leaf->inflight_bundles);
        bundle_num++)
   {
      bundle *bndl = vector_get_ptr(&leaf->inflight_bundles, bundle_num);
      rc           = trunk_branch_merger_add_bundle(&merger, bndl);
      if (!SUCCESS(rc)) {
         platform_error_log("leaf_split_select_pivots: "
                            "branch_merger_add_bundle failed: %d\n",
                            rc.r);
         goto cleanup;
      }
   }

   rc = trunk_branch_merger_build_merge_itor(&merger, context->cc, MERGE_RAW);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split_select_pivots: "
                         "branch_merger_build_merge_itor failed: %d\n",
                         rc.r);
      goto cleanup;
   }

   uint64 rflimit             = trunk_node_filter_limit(context, leaf);
   uint64 leaf_num            = 1;
   uint64 cumulative_kv_bytes = 0;
   uint64 current_tuples      = 0;
   trace_height               = merger.height;
   while (iterator_can_next(&merger.merge_itor->super)
          && leaf_num < target_num_leaves)
   {
      key     curr_key;
      message pivot_data_message;
      trace_entries++;
      iterator_curr(&merger.merge_itor->super, &curr_key, &pivot_data_message);
      btree_pivot_stats stats;
      if (merger.height == 0) {
         stats = (btree_pivot_stats){
            .num_kvs       = 1,
            .key_bytes     = key_length(curr_key),
            .message_bytes = message_materialized_length(pivot_data_message),
         };
      } else {
         if (message_class(pivot_data_message) != MESSAGE_TYPE_PIVOT_DATA
             || message_length(pivot_data_message) != sizeof(btree_pivot_data))
         {
            rc = STATUS_INVALID_STATE;
            platform_error_log("leaf_split_select_pivots: "
                               "invalid pivot-data message");
            goto cleanup;
         }
         const btree_pivot_data *pivot_data = message_data(pivot_data_message);
         stats                              = pivot_data->stats;
      }
      uint64 new_cumulative_kv_bytes =
         cumulative_kv_bytes + stats.key_bytes + stats.message_bytes;
      uint64 new_tuples    = current_tuples + stats.num_kvs;
      uint64 next_boundary = (__uint128_t)leaf_num
                             * trunk_leaf_num_kv_bytes(leaf)
                             / target_num_leaves;
      key last_pivot =
         key_buffer_key(vector_get_ptr(pivots, vector_length(pivots) - 1));
      // MERGE_RAW may return the same key from several branches. Keep a
      // crossed threshold pending until a strictly larger pivot is available.
      if ((next_boundary <= new_cumulative_kv_bytes || rflimit < new_tuples)
          && data_key_compare(context->cfg->data_cfg, last_pivot, curr_key) < 0
          && data_key_compare(context->cfg->data_cfg, curr_key, max_key) < 0)
      {
         rc = VECTOR_EMPLACE_APPEND(pivots,
                                    key_buffer_init_from_key,
                                    PROCESS_PRIVATE_HEAP_ID,
                                    curr_key);
         if (!SUCCESS(rc)) {
            platform_error_log("leaf_split_select_pivots: "
                               "VECTOR_EMPLACE_APPEND failed: %d\n",
                               rc.r);
            goto cleanup;
         }
         leaf_num++;
         current_tuples = 0;
      }

      cumulative_kv_bytes = new_cumulative_kv_bytes;
      current_tuples += stats.num_kvs;
      rc = iterator_next(&merger.merge_itor->super);
      if (!SUCCESS(rc)) {
         platform_error_log("leaf_split_select_pivots: iterator_next failed: "
                            "%d\n",
                            rc.r);
         goto cleanup;
      }
   }

   rc = VECTOR_EMPLACE_APPEND(
      pivots, key_buffer_init_from_key, PROCESS_PRIVATE_HEAP_ID, max_key);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split_select_pivots: "
                         "VECTOR_EMPLACE_APPEND failed: %d\n",
                         rc.r);
      goto cleanup;
   }

cleanup:
   platform_trace_end("leaf_pivots", trace_start, trace_height, trace_entries);
   trunk_branch_merger_deinit(&merger);
   if (!SUCCESS(rc)) {
      for (uint64 i = 0; i < vector_length(pivots); i++) {
         key_buffer_deinit(vector_get_ptr(pivots, i));
      }
   }
   return rc;
}

MIGHT_WAIT static platform_status
leaf_split_init(trunk_node    *new_leaf,
                trunk_context *context,
                trunk_node    *leaf,
                key            min_key,
                key            max_key)
{
   platform_status rc;
   platform_assert(trunk_node_is_leaf(leaf));

   trunk_pivot *pvt = trunk_node_pivot(leaf, 0);

   rc = trunk_node_init_empty_leaf(
      new_leaf, PROCESS_PRIVATE_HEAP_ID, min_key, max_key);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split_init: node_init_empty_leaf failed: %d\n",
                         rc.r);
      return rc;
   }
   debug_assert(
      trunk_node_is_well_formed_leaf(context->cfg->data_cfg, new_leaf));

   rc = trunk_node_receive_bundles(context,
                                   new_leaf,
                                   trunk_node_pivot_bundle(leaf, 0),
                                   &leaf->inflight_bundles,
                                   trunk_pivot_inflight_bundle_start(pvt));
   if (!SUCCESS(rc)) {
      trunk_node_deinit(new_leaf, context);
   }
   return rc;
}

MIGHT_WAIT static uint64
trunk_node_pivot_eventual_num_branches(trunk_context *context,
                                       trunk_node    *node,
                                       uint64         pivot_num)
{
   uint64 num_branches = 0;

   bundle *bndl = trunk_node_pivot_bundle(node, pivot_num);
   num_branches += bundle_num_branches(bndl);

   /* Count the branches that will be added by inflight compactions. */
   pivot_state_map_lock lock;
   trunk_pivot_state_map_aquire_lock(&lock,
                                     context,
                                     &context->pivot_states,
                                     trunk_node_pivot_key(node, pivot_num),
                                     trunk_node_height(node));
   trunk_pivot_state *state =
      trunk_pivot_state_map_get_entry(context,
                                      &context->pivot_states,
                                      &lock,
                                      trunk_node_pivot_key(node, pivot_num),
                                      trunk_node_height(node));
   if (state != NULL) {
      num_branches += trunk_pivot_state_count_compactions(state);
   }
   trunk_pivot_state_map_release_lock(&lock, &context->pivot_states);

   if (trunk_node_pivot_has_received_bundles(node, pivot_num)) {
      num_branches++;
   }

   return num_branches;
}

static bool32
leaf_has_full_compaction_input(trunk_node *leaf)
{
   platform_assert(trunk_node_is_leaf(leaf));

   bundle *pivot_bundle = trunk_node_pivot_bundle(leaf, 0);
   if (0 < bundle_num_branches(pivot_bundle)) {
      return TRUE;
   }

   trunk_pivot *pvt            = trunk_node_pivot(leaf, 0);
   uint64       inflight_start = trunk_pivot_inflight_bundle_start(pvt);
   return inflight_start < vector_length(&leaf->inflight_bundles);
}

MIGHT_WAIT static platform_status
leaf_split(trunk_context     *context,
           trunk_node        *leaf,
           trunk_node_vector *new_leaves,
           bool32             force_full_compaction,
           bool32            *abandon_compactions)
{
   platform_status rc;
   uint64          target_num_leaves;
   uint64          start_time = platform_get_timestamp();

   rc = leaf_split_target_num_leaves(context, leaf, &target_num_leaves);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "leaf_split: leaf_split_target_num_leaves failed: %d\n", rc.r);
      return rc;
   }

   force_full_compaction =
      force_full_compaction && leaf_has_full_compaction_input(leaf);
   bool32 needs_branch_compaction = FALSE;
   if (target_num_leaves == 1) {
      needs_branch_compaction =
         context->cfg->target_fanout
         < trunk_node_pivot_eventual_num_branches(context, leaf, 0);
   }

   if (target_num_leaves == 1 && !force_full_compaction
       && !needs_branch_compaction)
   {
      if (context->stats) {
         stats_add(&trunk_current_stats(context)->single_leaf_splits, 1);
      }
      *abandon_compactions = FALSE;
      return VECTOR_EMPLACE_APPEND(
         new_leaves, trunk_node_copy_init, leaf, PROCESS_PRIVATE_HEAP_ID);
   }

   if (context->stats) {
      trunk_stats *stats = trunk_current_stats(context);
      if (target_num_leaves == 1 && force_full_compaction
          && !needs_branch_compaction)
      {
         stats_add(&stats->single_leaf_splits, 1);
      } else {
         stats_add(&stats->node_splits[leaf->height], 1);
         stats_add(&stats->node_splits_nodes_created[leaf->height],
                   target_num_leaves - 1);
      }
   }


   key_buffer_vector pivots;
   vector_init(&pivots, PROCESS_PRIVATE_HEAP_ID);
   rc = vector_ensure_capacity(&pivots, target_num_leaves + 1);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split: vector_ensure_capacity failed: %d\n",
                         rc.r);
      goto cleanup_pivots;
   }
   rc = leaf_split_select_pivots(context, leaf, target_num_leaves, &pivots);
   if (!SUCCESS(rc)) {
      platform_error_log("leaf_split: leaf_split_select_pivots failed: %d\n",
                         rc.r);
      goto cleanup_pivots;
   }

   for (uint64 i = 0; i < vector_length(&pivots) - 1; i++) {
      key min_key = key_buffer_key(vector_get_ptr(&pivots, i));
      key max_key = key_buffer_key(vector_get_ptr(&pivots, i + 1));
      rc          = VECTOR_EMPLACE_APPEND(
         new_leaves, leaf_split_init, context, leaf, min_key, max_key);
      if (!SUCCESS(rc)) {
         platform_error_log("leaf_split: leaf_split_init failed: %d\n", rc.r);
         goto cleanup_new_leaves;
      }
      debug_assert(trunk_node_is_well_formed_leaf(
         context->cfg->data_cfg, vector_get_ptr(new_leaves, i)));
   }

   *abandon_compactions = TRUE;

   if (context->stats) {
      uint64       elapsed_time = platform_timestamp_elapsed(start_time);
      trunk_stats *stats        = trunk_current_stats(context);
      stats_add(&stats->leaf_split_time_ns, elapsed_time);
      stats_max(&stats->leaf_split_time_max_ns, elapsed_time);
   }

cleanup_new_leaves:
   if (!SUCCESS(rc)) {
      VECTOR_APPLY_TO_PTRS(new_leaves, trunk_node_deinit, context);
      vector_truncate(new_leaves, 0);
   }

cleanup_pivots:
   VECTOR_APPLY_TO_PTRS(&pivots, key_buffer_deinit);
   vector_deinit(&pivots);
   return rc;
}

/*********************************
 * index splits
 *********************************/

static platform_status
index_init_split(trunk_node      *new_index,
                 platform_heap_id hid,
                 trunk_node      *index,
                 uint64           start_child_num,
                 uint64           end_child_num)
{
   platform_status rc;

   trunk_pivot_vector pivots;
   vector_init(&pivots, PROCESS_PRIVATE_HEAP_ID);
   rc = vector_ensure_capacity(&pivots, end_child_num - start_child_num + 1);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "index_init_split: vector_ensure_capacity failed: %d\n", rc.r);
      goto cleanup_pivots;
   }
   for (uint64 i = start_child_num; i < end_child_num + 1; i++) {
      trunk_pivot *pvt  = vector_get(&index->pivots, i);
      trunk_pivot *copy = trunk_pivot_copy(pvt, PROCESS_PRIVATE_HEAP_ID);
      if (copy == NULL) {
         platform_error_log("index_init_split: pivot_copy failed\n");
         rc = STATUS_NO_MEMORY;
         goto cleanup_pivots;
      }
      rc = vector_append(&pivots, copy);
      platform_assert_status_ok(rc);
   }

   bundle_vector pivot_bundles;
   vector_init(&pivot_bundles, PROCESS_PRIVATE_HEAP_ID);
   rc = vector_ensure_capacity(&pivot_bundles, end_child_num - start_child_num);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "index_init_split: vector_ensure_capacity failed: %d\n", rc.r);
      goto cleanup_pivot_bundles;
   }
   for (uint64 i = start_child_num; i < end_child_num; i++) {
      rc = VECTOR_EMPLACE_APPEND(&pivot_bundles,
                                 bundle_init_copy,
                                 vector_get_ptr(&index->pivot_bundles, i),
                                 PROCESS_PRIVATE_HEAP_ID);
      if (!SUCCESS(rc)) {
         platform_error_log("index_init_split: bundle_init_copy failed: %d\n",
                            rc.r);
         goto cleanup_pivot_bundles;
      }
   }

   bundle_vector inflight_bundles;
   vector_init(&inflight_bundles, PROCESS_PRIVATE_HEAP_ID);
   rc = VECTOR_EMPLACE_MAP_PTRS(&inflight_bundles,
                                bundle_init_copy,
                                &index->inflight_bundles,
                                PROCESS_PRIVATE_HEAP_ID);
   if (!SUCCESS(rc)) {
      platform_error_log("index_init_split: VECTOR_EMPLACE_MAP_PTRS failed: "
                         "%d\n",
                         rc.r);
      goto cleanup_inflight_bundles;
   }

   trunk_node_init(new_index,
                   trunk_node_height(index),
                   pivots,
                   pivot_bundles,
                   trunk_node_num_old_bundles(index),
                   inflight_bundles);

   return rc;

cleanup_inflight_bundles:
   VECTOR_APPLY_TO_PTRS(&inflight_bundles, bundle_deinit);
   vector_deinit(&inflight_bundles);
cleanup_pivot_bundles:
   VECTOR_APPLY_TO_PTRS(&pivot_bundles, bundle_deinit);
   vector_deinit(&pivot_bundles);
cleanup_pivots:
   VECTOR_APPLY_TO_ELTS(&pivots, trunk_pivot_destroy, PROCESS_PRIVATE_HEAP_ID);
   vector_deinit(&pivots);
   return rc;
}

static platform_status
index_split(trunk_context     *context,
            trunk_node        *index,
            trunk_node_vector *new_indexes)
{
   debug_assert(trunk_node_is_well_formed_index(context->cfg->data_cfg, index));
   platform_status rc = STATUS_OK;

   uint64 num_children = trunk_node_num_children(index);
   uint64 num_nodes    = num_children / context->cfg->target_fanout
                      + (num_children % context->cfg->target_fanout != 0);
   if (num_nodes == 0) {
      return STATUS_INVALID_STATE;
   }

   if (context->stats && 1 < num_nodes) {
      trunk_stats *stats = trunk_current_stats(context);
      stats_add(&stats->node_splits[index->height], 1);
      stats_add(&stats->node_splits_nodes_created[index->height],
                num_nodes - 1);
   }


   for (uint64 i = 0; i < num_nodes; i++) {
      rc = VECTOR_EMPLACE_APPEND(new_indexes,
                                 index_init_split,
                                 PROCESS_PRIVATE_HEAP_ID,
                                 index,
                                 i * num_children / num_nodes,
                                 (i + 1) * num_children / num_nodes);
      if (!SUCCESS(rc)) {
         platform_error_log("index_split: index_init_split failed: %d\n", rc.r);
         goto cleanup_new_indexes;
      }
      debug_assert(trunk_node_is_well_formed_index(
         context->cfg->data_cfg, vector_get_ptr(new_indexes, i)));
   }

cleanup_new_indexes:
   if (!SUCCESS(rc)) {
      for (uint64 i = 0; i < vector_length(new_indexes); i++) {
         trunk_node_deinit(vector_get_ptr(new_indexes, i), context);
      }
      vector_truncate(new_indexes, 0);
   }

   return rc;
}

/***********************************
 * flushing
 ***********************************/

// Counts for all databases in the process.
static uint64 abandoned_leaf_compactions = 0;

static const trunk_flush_policy TRUNK_FLUSH_POLICY_DEFAULT = {
   .type                  = TRUNK_FLUSH_POLICY_STANDARD,
   .full_leaf_compactions = FALSE,
};

static const trunk_flush_policy *
trunk_flush_policy_or_default(const trunk_flush_policy *policy)
{
   return policy == NULL ? &TRUNK_FLUSH_POLICY_DEFAULT : policy;
}

static bool32
trunk_ranges_intersect(const trunk_context *context,
                       key                  min1,
                       key                  max1,
                       key                  min2,
                       key                  max2)
{
   return data_key_compare(context->cfg->data_cfg, min1, max2) < 0
          && data_key_compare(context->cfg->data_cfg, min2, max1) < 0;
}

static bool32
trunk_flush_range_policy_intersects_child(const trunk_context      *context,
                                          const trunk_flush_policy *policy,
                                          const trunk_node         *index,
                                          uint64                    pivot_num)
{
   platform_assert(policy->type == TRUNK_FLUSH_POLICY_RANGE);

   key child_minkey = trunk_node_pivot_key(index, pivot_num);
   key child_maxkey = trunk_node_pivot_key(index, pivot_num + 1);

   return trunk_ranges_intersect(context,
                                 child_minkey,
                                 child_maxkey,
                                 policy->u.range.minkey,
                                 policy->u.range.maxkey);
}

static bool32
trunk_flush_range_policy_intersects_node(const trunk_context      *context,
                                         const trunk_flush_policy *policy,
                                         const trunk_node         *node)
{
   platform_assert(policy->type == TRUNK_FLUSH_POLICY_RANGE);

   key node_minkey = trunk_node_pivot_key(node, 0);
   key node_maxkey = trunk_node_pivot_key(node, trunk_node_num_children(node));

   return trunk_ranges_intersect(context,
                                 node_minkey,
                                 node_maxkey,
                                 policy->u.range.minkey,
                                 policy->u.range.maxkey);
}

MIGHT_WAIT static bool32
trunk_flush_policy_should_flush_to_child(trunk_context            *context,
                                         const trunk_flush_policy *policy,
                                         trunk_node               *index,
                                         uint64                    pivot_num,
                                         uint64                    rflimit)
{
   policy = trunk_flush_policy_or_default(policy);

   switch (policy->type) {
      case TRUNK_FLUSH_POLICY_STANDARD:
      {
         trunk_pivot *pvt = trunk_node_pivot(index, pivot_num);
         return context->cfg->target_fanout
                   < trunk_node_pivot_eventual_num_branches(
                      context, index, pivot_num)
                || rflimit < pvt->stats.num_tuples;
      }

      case TRUNK_FLUSH_POLICY_RANGE:
         return trunk_flush_range_policy_intersects_child(
            context, policy, index, pivot_num);

      default:
         platform_assert(0);
         return FALSE;
   }
}

static bool32
trunk_flush_policy_forces_full_leaf_compaction(trunk_context *context,
                                               const trunk_flush_policy *policy,
                                               trunk_node               *leaf)
{
   policy = trunk_flush_policy_or_default(policy);

   if (!policy->full_leaf_compactions) {
      return FALSE;
   }

   if (policy->type != TRUNK_FLUSH_POLICY_RANGE) {
      return FALSE;
   }

   return trunk_flush_range_policy_intersects_node(context, policy, leaf);
}

MIGHT_WAIT static platform_status
restore_balance_leaf(trunk_context                *context,
                     trunk_node                   *leaf,
                     trunk_ondisk_node_ref_vector *new_leaf_refs,
                     incorporation_tasks          *itasks,
                     const trunk_flush_policy     *policy)
{
   trunk_node_vector new_nodes;
   vector_init(&new_nodes, PROCESS_PRIVATE_HEAP_ID);

   bool32 abandon_compactions = FALSE;
   bool32 force_full_compaction =
      trunk_flush_policy_forces_full_leaf_compaction(context, policy, leaf);
   platform_status rc = leaf_split(
      context, leaf, &new_nodes, force_full_compaction, &abandon_compactions);
   if (!SUCCESS(rc)) {
      platform_error_log("restore_balance_leaf: leaf_split failed: %d\n", rc.r);
      goto cleanup_new_nodes;
   }

   if (abandon_compactions) {
      trunk_pivot_state_map_abandon_pivot(
         context, trunk_node_pivot_min_key(leaf), trunk_node_height(leaf));
      __sync_fetch_and_add(&abandoned_leaf_compactions, 1);
   }

   rc = serialize_nodes_and_save_contingent_compactions(
      context, &new_nodes, new_leaf_refs, itasks);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: serialize_nodes() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      goto cleanup_new_nodes;
   }


   vector_deinit(&new_nodes);

   return rc;

cleanup_new_nodes:
   VECTOR_APPLY_TO_PTRS(&new_nodes, trunk_node_deinit, context);
   vector_deinit(&new_nodes);
   return rc;
}

static platform_status
bundle_vector_init_empty(bundle_vector   *new_bundles,
                         uint64           num_bundles,
                         platform_heap_id hid)
{
   vector_init(new_bundles, hid);
   platform_status rc = vector_ensure_capacity(new_bundles, num_bundles);
   if (!SUCCESS(rc)) {
      platform_error_log("bundle_vector_init_empty: vector_ensure_capacity "
                         "failed: %d\n",
                         rc.r);
      vector_deinit(new_bundles);
      return rc;
   }
   for (uint64 j = 0; j < num_bundles; j++) {
      rc = VECTOR_EMPLACE_APPEND(new_bundles, bundle_init, hid);
      platform_assert_status_ok(rc);
   }

   return STATUS_OK;
}

MIGHT_WAIT static platform_status
flush_then_compact(trunk_context                *context,
                   trunk_node                   *node,
                   bundle                       *routed,
                   bundle_vector                *inflight,
                   uint64                        inflight_start,
                   trunk_ondisk_node_ref_vector *new_node_refs,
                   incorporation_tasks          *itasks,
                   const trunk_flush_policy     *policy);

MIGHT_WAIT static platform_status
flush_to_one_child(trunk_context                *context,
                   trunk_node                   *index,
                   uint64                        pivot_num,
                   trunk_ondisk_node_ref_vector *new_childrefs_accumulator,
                   incorporation_tasks          *itasks,
                   const trunk_flush_policy     *policy,
                   uint64                       *num_new_children)
{
   platform_status rc = STATUS_OK;

   // Check whether we need to flush to this child
   trunk_pivot *pvt = trunk_node_pivot(index, pivot_num);

   // Start a timer
   uint64 flush_start;
   if (context->stats) {
      flush_start = platform_get_timestamp();
   }

   // Load the child
   trunk_node child;
   rc = trunk_node_deserialize(context, trunk_pivot_child_addr(pvt), &child);
   if (!SUCCESS(rc)) {
      platform_error_log("flush_to_one_child: node_deserialize failed: %d\n",
                         rc.r);
      return rc;
   }
   rc = trunk_node_height(index) == 0
           ? STATUS_INVALID_STATE
           : trunk_node_validate_expected_height(&child,
                                                 trunk_node_height(index) - 1);
   if (!SUCCESS(rc)) {
      trunk_node_deinit(&child, context);
      return rc;
   }

   // Perform the flush, getting back the new children
   trunk_ondisk_node_ref_vector new_childrefs;
   vector_init(&new_childrefs, PROCESS_PRIVATE_HEAP_ID);
   rc = flush_then_compact(context,
                           &child,
                           trunk_node_pivot_bundle(index, pivot_num),
                           &index->inflight_bundles,
                           trunk_pivot_inflight_bundle_start(pvt),
                           &new_childrefs,
                           itasks,
                           policy);
   trunk_node_deinit(&child, context);
   if (!SUCCESS(rc)) {
      platform_error_log("flush_to_one_child: flush_then_compact failed: %d\n",
                         rc.r);
      goto cleanup_new_childrefs;
   }

   // Construct our new pivots for the new children
   trunk_pivot_vector new_pivots;
   vector_init(&new_pivots, PROCESS_PRIVATE_HEAP_ID);
   rc = VECTOR_MAP_ELTS_TO_PTRS(&new_pivots,
                                trunk_pivot_create_from_ondisk_node_ref,
                                &new_childrefs,
                                PROCESS_PRIVATE_HEAP_ID);
   if (!SUCCESS(rc)) {
      platform_error_log("flush_to_one_child: VECTOR_MAP_ELTS_TO_PTRS failed: "
                         "%d\n",
                         rc.r);
      goto cleanup_new_pivots;
   }
   for (uint64 j = 0; j < vector_length(&new_pivots); j++) {
      trunk_pivot *new_pivot = vector_get(&new_pivots, j);
      trunk_pivot_set_inflight_bundle_start(
         new_pivot, vector_length(&index->inflight_bundles));
   }
   if (num_new_children != NULL) {
      *num_new_children = vector_length(&new_pivots);
   }

   // Construct the new empty pivot bundles for the new children
   bundle_vector new_pivot_bundles;
   rc = bundle_vector_init_empty(
      &new_pivot_bundles, vector_length(&new_pivots), PROCESS_PRIVATE_HEAP_ID);
   if (!SUCCESS(rc)) {
      platform_error_log("flush_to_one_child: bundle_vector_init_empty failed: "
                         "%d\n",
                         rc.r);
      goto cleanup_new_pivots;
   }

   // Reserve room in the node for the new pivots and pivot bundles
   rc = vector_ensure_capacity(&index->pivots,
                               vector_length(&index->pivots)
                                  + vector_length(&new_pivots) - 1);
   if (!SUCCESS(rc)) {
      platform_error_log("flush_to_one_child: vector_ensure_capacity failed: "
                         "%d\n",
                         rc.r);
      goto cleanup_new_pivot_bundles;
   }
   // Reget this since the pointer may have
   // changed due to the vector_ensure_capacity
   pvt = trunk_node_pivot(index, pivot_num);
   rc  = vector_ensure_capacity(&index->pivot_bundles,
                               vector_length(&index->pivot_bundles)
                                  + vector_length(&new_pivot_bundles) - 1);
   if (!SUCCESS(rc)) {
      platform_error_log("flush_to_one_child: vector_ensure_capacity failed: "
                         "%d\n",
                         rc.r);
      goto cleanup_new_pivot_bundles;
   }

   rc = vector_append_vector(new_childrefs_accumulator, &new_childrefs);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "flush_to_one_child: vector_append_vector failed: %d\n", rc.r);
      goto cleanup_new_pivot_bundles;
   }

   // We are guaranteed to succeed from here on out, so we can start modifying
   // the index in place.

   // Abandon the enqueued compactions now, before we destroy pvt.
   trunk_pivot_state_map_abandon_pivot(
      context, trunk_pivot_key(pvt), trunk_node_height(index));

   // Replace the old pivot and pivot bundles with the new ones
   trunk_pivot_destroy(pvt, PROCESS_PRIVATE_HEAP_ID);
   rc = vector_replace(
      &index->pivots, pivot_num, 1, &new_pivots, 0, vector_length(&new_pivots));
   platform_assert_status_ok(rc);
   bundle_deinit(trunk_node_pivot_bundle(index, pivot_num));
   rc = vector_replace(&index->pivot_bundles,
                       pivot_num,
                       1,
                       &new_pivot_bundles,
                       0,
                       vector_length(&new_pivot_bundles));
   platform_assert_status_ok(rc);

   if (context->stats) {
      uint64       flush_time = platform_timestamp_elapsed(flush_start);
      uint64       height     = trunk_node_height(index);
      trunk_stats *stats      = trunk_current_stats(context);
      stats_add(&stats->count_flushes[height], 1);
      stats_add(&stats->flush_time_ns[height], flush_time);
      stats_max(&stats->flush_time_max_ns[height], flush_time);
   }

cleanup_new_pivot_bundles:
   vector_deinit(&new_pivot_bundles);
cleanup_new_pivots:
   if (!SUCCESS(rc)) {
      VECTOR_APPLY_TO_ELTS(
         &new_pivots, trunk_pivot_destroy, PROCESS_PRIVATE_HEAP_ID);
   }
   vector_deinit(&new_pivots);
cleanup_new_childrefs:
   if (!SUCCESS(rc)) {
      VECTOR_APPLY_TO_ELTS(
         &new_childrefs, trunk_ondisk_node_ref_destroy, context, context->hid);
   }
   vector_deinit(&new_childrefs);
   return rc;
}

MIGHT_WAIT static platform_status
restore_balance_index(trunk_context                *context,
                      trunk_node                   *index,
                      trunk_ondisk_node_ref_vector *new_index_refs,
                      incorporation_tasks          *itasks,
                      const trunk_flush_policy     *policy)
{
   platform_status rc;
   uint64          rflimit = trunk_node_filter_limit(context, index);

   policy = trunk_flush_policy_or_default(policy);

   debug_assert(trunk_node_is_well_formed_index(context->cfg->data_cfg, index));

   trunk_ondisk_node_ref_vector all_new_childrefs;
   vector_init(&all_new_childrefs, PROCESS_PRIVATE_HEAP_ID);

   uint64 fullest_child    = 0;
   uint64 fullest_kv_bytes = 0;
   for (uint64 i = 0; i < trunk_node_num_children(index);) {
      if (trunk_flush_policy_should_flush_to_child(
             context, policy, index, i, rflimit))
      {
         uint64 num_new_children;
         rc = flush_to_one_child(context,
                                 index,
                                 i,
                                 &all_new_childrefs,
                                 itasks,
                                 policy,
                                 &num_new_children);
         if (!SUCCESS(rc)) {
            platform_error_log("%s():%d: flush_to_one_child() failed: %s",
                               __func__,
                               __LINE__,
                               platform_status_to_string(rc));
            goto cleanup_all_new_children;
         }

         if (policy->type == TRUNK_FLUSH_POLICY_STANDARD && context->stats) {
            trunk_stats *stats = trunk_current_stats(context);
            stats_add(&stats->full_flushes[trunk_node_height(index)], 1);
         }

         i += num_new_children;
      } else if (policy->type == TRUNK_FLUSH_POLICY_STANDARD) {
         trunk_pivot *pvt = trunk_node_pivot(index, i);
         if (fullest_kv_bytes < trunk_pivot_num_kv_bytes(pvt)) {
            fullest_child    = i;
            fullest_kv_bytes = trunk_pivot_num_kv_bytes(pvt);
         }
         i++;
      } else {
         i++;
      }
   }

   if (policy->type == TRUNK_FLUSH_POLICY_STANDARD
       && context->cfg->incorporation_size_kv_bytes < fullest_kv_bytes)
   {
      rc = flush_to_one_child(context,
                              index,
                              fullest_child,
                              &all_new_childrefs,
                              itasks,
                              policy,
                              NULL);
      if (!SUCCESS(rc)) {
         platform_error_log("%s():%d: flush_to_one_child() failed: %s",
                            __func__,
                            __LINE__,
                            platform_status_to_string(rc));
         goto cleanup_all_new_children;
      }
   }

   trunk_node_vector new_nodes;
   vector_init(&new_nodes, PROCESS_PRIVATE_HEAP_ID);
   rc = index_split(context, index, &new_nodes);
   if (!SUCCESS(rc)) {
      platform_error_log("restore_balance_index: index_split failed: %d\n",
                         rc.r);
      goto cleanup_new_nodes;
   }

   rc = serialize_nodes_and_save_contingent_compactions(
      context, &new_nodes, new_index_refs, itasks);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "%s():%d: serialize_nodes_and_save_contingent_compactions() failed: "
         "%s",
         __func__,
         __LINE__,
         platform_status_to_string(rc));
      goto cleanup_new_nodes;
   }

cleanup_new_nodes:
   if (!SUCCESS(rc)) {
      VECTOR_APPLY_TO_PTRS(&new_nodes, trunk_node_deinit, context);
   }
   vector_deinit(&new_nodes);

cleanup_all_new_children:
   VECTOR_APPLY_TO_ELTS(
      &all_new_childrefs, trunk_ondisk_node_ref_destroy, context, context->hid);
   vector_deinit(&all_new_childrefs);
   return rc;
}

/*
 * Flush the routed bundle and inflight bundles inflight[inflight_start...]
 * to the given node.
 *
 * child_num is the child number of the node addr within its parent.
 *
 * flush_then_compact may choose to split the node.  The resulting
 * node/nodes are returned in new_nodes.
 */
static platform_status
flush_then_compact(trunk_context                *context,
                   trunk_node                   *node,
                   bundle                       *routed,
                   bundle_vector                *inflight,
                   uint64                        inflight_start,
                   trunk_ondisk_node_ref_vector *new_node_refs,
                   incorporation_tasks          *itasks,
                   const trunk_flush_policy     *policy)
{
   platform_status rc;

   policy = trunk_flush_policy_or_default(policy);

   // Add the bundles to the node
   rc = trunk_node_receive_bundles(
      context, node, routed, inflight, inflight_start);
   if (!SUCCESS(rc)) {
      platform_error_log("%s():%d: node_receive_bundles() failed: %s",
                         __func__,
                         __LINE__,
                         platform_status_to_string(rc));
      return rc;
   }
   if (trunk_node_is_leaf(node)) {
      debug_assert(
         trunk_node_is_well_formed_leaf(context->cfg->data_cfg, node));
   } else {
      debug_assert(
         trunk_node_is_well_formed_index(context->cfg->data_cfg, node));
   }

   // Perform any needed recursive flushes and node splits
   if (trunk_node_is_leaf(node)) {
      rc = restore_balance_leaf(context, node, new_node_refs, itasks, policy);
   } else {
      rc = restore_balance_index(context, node, new_node_refs, itasks, policy);
   }

   return rc;
}

MIGHT_WAIT static platform_status
build_new_roots(trunk_context                *context,
                uint64                        height, // height of current root
                trunk_ondisk_node_ref_vector *node_refs)
{
   platform_status rc;

   debug_assert(1 < vector_length(node_refs));
   if (height >= TRUNK_MAX_HEIGHT - 1) {
      platform_error_log("build_new_roots: cannot grow root above maximum "
                         "height %u\n",
                         TRUNK_MAX_HEIGHT - 1);
      return STATUS_LIMIT_EXCEEDED;
   }

   // Create the pivots vector for the new root
   trunk_pivot_vector pivots;
   vector_init(&pivots, PROCESS_PRIVATE_HEAP_ID);
   rc = vector_ensure_capacity(&pivots, vector_length(node_refs) + 1);
   if (!SUCCESS(rc)) {
      platform_error_log("build_new_roots: vector_ensure_capacity failed: %d\n",
                         rc.r);
      goto cleanup_pivots;
   }
   rc = VECTOR_MAP_ELTS_TO_PTRS(&pivots,
                                trunk_pivot_create_from_ondisk_node_ref,
                                node_refs,
                                PROCESS_PRIVATE_HEAP_ID);
   if (!SUCCESS(rc)) {
      platform_error_log("build_new_roots: VECTOR_MAP_ELTS_TO_PTRS failed: "
                         "%d\n",
                         rc.r);
      goto cleanup_pivots;
   }
   trunk_pivot *ub_pivot = trunk_pivot_create(PROCESS_PRIVATE_HEAP_ID,
                                              POSITIVE_INFINITY_KEY,
                                              0,
                                              0,
                                              TRUNK_STATS_ZERO,
                                              TRUNK_STATS_ZERO);
   if (ub_pivot == NULL) {
      platform_error_log("build_new_roots: pivot_create failed\n");
      rc = STATUS_NO_MEMORY;
      goto cleanup_pivots;
   }
   rc = vector_append(&pivots, ub_pivot);
   platform_assert_status_ok(rc);

   // Build a new vector of empty pivot bundles.
   bundle_vector pivot_bundles;
   rc = bundle_vector_init_empty(
      &pivot_bundles, vector_length(&pivots) - 1, PROCESS_PRIVATE_HEAP_ID);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "build_new_roots: bundle_vector_init_empty failed: %d\n", rc.r);
      goto cleanup_pivots;
   }

   // Build a new empty inflight bundle vector
   bundle_vector inflight;
   vector_init(&inflight, PROCESS_PRIVATE_HEAP_ID);

   // Build the new root
   trunk_node new_root;
   trunk_node_init(&new_root, height + 1, pivots, pivot_bundles, 0, inflight);
   debug_assert(
      trunk_node_is_well_formed_index(context->cfg->data_cfg, &new_root));

   // At this point, all our resources that we've allocated have been put
   // into the new root.

   trunk_node_vector new_nodes;
   vector_init(&new_nodes, PROCESS_PRIVATE_HEAP_ID);
   rc = index_split(context, &new_root, &new_nodes);
   trunk_node_deinit(&new_root, context);
   if (!SUCCESS(rc)) {
      platform_error_log("build_new_roots: index_split failed: %d\n", rc.r);
      VECTOR_APPLY_TO_PTRS(&new_nodes, trunk_node_deinit, context);
      vector_deinit(&new_nodes);
      return rc;
   }

   trunk_ondisk_node_ref_vector new_ondisk_node_refs;
   vector_init(&new_ondisk_node_refs, PROCESS_PRIVATE_HEAP_ID);
   rc = serialize_nodes(context, &new_nodes, &new_ondisk_node_refs);
   VECTOR_APPLY_TO_PTRS(&new_nodes, trunk_node_deinit, context);
   vector_deinit(&new_nodes);
   if (!SUCCESS(rc)) {
      platform_error_log("build_new_roots: serialize_nodes_and_enqueue_bundle_"
                         "compactions failed: %d\n",
                         rc.r);
      goto cleanup_new_ondisk_node_refs;
   }

   VECTOR_APPLY_TO_ELTS(
      node_refs, trunk_ondisk_node_ref_destroy, context, context->hid);
   rc = vector_copy(node_refs, &new_ondisk_node_refs);
   platform_assert_status_ok(rc);
   vector_deinit(&new_ondisk_node_refs);
   return STATUS_OK;

cleanup_new_ondisk_node_refs:
   VECTOR_APPLY_TO_ELTS(&new_ondisk_node_refs,
                        trunk_ondisk_node_ref_destroy,
                        context,
                        context->hid);
   vector_deinit(&new_ondisk_node_refs);
   return rc;
cleanup_pivots:
   VECTOR_APPLY_TO_ELTS(&pivots, trunk_pivot_destroy, PROCESS_PRIVATE_HEAP_ID);
   vector_deinit(&pivots);

   return rc;
}

MIGHT_WAIT platform_status
trunk_flush_prepare(trunk_context            *context,
                    uint64                    branch_addr,
                    const trunk_flush_policy *policy)
{
   platform_status rc;
   uint64          height = 0;

   policy = trunk_flush_policy_or_default(policy);

   trunk_modification_begin(context);

   incorporation_tasks_init(&context->tasks, context->hid);

   bundle_vector inflight;
   vector_init(&inflight, PROCESS_PRIVATE_HEAP_ID);

   trunk_ondisk_node_ref_vector new_node_refs;
   vector_init(&new_node_refs, PROCESS_PRIVATE_HEAP_ID);

   if (branch_addr != 0) {
      branch_ref branch = create_branch_ref(
         branch_addr, btree_config_format(context->cfg->btree_cfg));

      // Construct a vector of inflight bundles with one singleton bundle for
      // the new branch.
      rc = VECTOR_EMPLACE_APPEND(&inflight,
                                 bundle_init_single,
                                 PROCESS_PRIVATE_HEAP_ID,
                                 NULL_ROUTING_FILTER,
                                 branch);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "%s: VECTOR_EMPLACE_APPEND failed: %d\n", __func__, rc.r);
         goto cleanup_vectors;
      }
   }

   // Read the old root.
   trunk_node root;
   if (context->root != NULL) {
      rc = trunk_node_deserialize(context, context->root->ref.addr, &root);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "%s: node_deserialize failed: %d\n", __func__, rc.r);
         goto cleanup_vectors;
      }
   } else if (branch_addr != 0) {
      // If there is no root, create an empty one.
      rc = trunk_node_init_empty_leaf(&root,
                                      PROCESS_PRIVATE_HEAP_ID,
                                      NEGATIVE_INFINITY_KEY,
                                      POSITIVE_INFINITY_KEY);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "%s: node_init_empty_leaf failed: %d\n", __func__, rc.r);
         goto cleanup_vectors;
      }
      debug_assert(
         trunk_node_is_well_formed_leaf(context->cfg->data_cfg, &root));
   } else {
      rc = STATUS_OK;
      goto finish;
   }

   height = trunk_node_height(&root);

   // "flush" the new bundle to the root, then do any rebalancing needed.
   rc = flush_then_compact(context,
                           &root,
                           NULL,
                           &inflight,
                           0,
                           &new_node_refs,
                           &context->tasks,
                           policy);
   trunk_node_deinit(&root, context);
   if (!SUCCESS(rc)) {
      platform_error_log("%s: flush_then_compact failed: %d\n", __func__, rc.r);
      goto cleanup_vectors;
   }

   // Build new roots, possibly splitting them, until we get down to a single
   // root with fanout that is within spec.
   while (1 < vector_length(&new_node_refs)) {
      rc = build_new_roots(context, height, &new_node_refs);
      if (!SUCCESS(rc)) {
         platform_error_log("%s: build_new_roots failed: %d\n", __func__, rc.r);
         goto cleanup_vectors;
      }
      height++;
   }

   platform_assert(context->post_incorporation_root == NULL);
   if (0 < vector_length(&new_node_refs)) {
      context->post_incorporation_root = vector_get(&new_node_refs, 0);
   }

   if (context->stats) {
      uint64 footprint = vector_length(&context->tasks.node_compactions);
      if (TRUNK_MAX_DISTRIBUTION_VALUE <= footprint) {
         footprint = TRUNK_MAX_DISTRIBUTION_VALUE - 1;
      }
      trunk_stats *stats = trunk_current_stats(context);
      stats_add(&stats->incorporation_footprint_distribution[footprint], 1);
   }

finish:
cleanup_vectors:
   if (!SUCCESS(rc)) {
      VECTOR_APPLY_TO_ELTS(
         &new_node_refs, trunk_ondisk_node_ref_destroy, context, context->hid);
      incorporation_tasks_deinit(&context->tasks, context);
      trunk_modification_end(context);
   }
   vector_deinit(&new_node_refs);
   VECTOR_APPLY_TO_PTRS(&inflight, bundle_deinit);
   vector_deinit(&inflight);

   return rc;
}

MIGHT_WAIT void
trunk_flush_commit(trunk_context *context)
{
   batch_rwlock_lock(&context->root_lock, 0);
   platform_assert(context->pre_incorporation_root == NULL);
   context->pre_incorporation_root  = context->root;
   context->root                    = context->post_incorporation_root;
   context->post_incorporation_root = NULL;
   batch_rwlock_unlock(&context->root_lock, 0);
}

MIGHT_WAIT void
trunk_flush_cleanup(trunk_context *context, task_tracker *tracker)
{
   platform_status   rc;
   task_tracker_list completed;

   task_tracker_list_init(&completed);

   if (context->pre_incorporation_root != NULL) {
      trunk_ondisk_node_ref_destroy(
         context->pre_incorporation_root, context, context->hid);
      context->pre_incorporation_root = NULL;
   }
   rc = incorporation_tasks_execute(
      &context->tasks, context, tracker, &completed);
   incorporation_tasks_deinit(&context->tasks, context);
   trunk_modification_end(context);
   if (tracker != NULL) {
      task_tracker_done(tracker, rc, &completed);
   }
   task_tracker_notify_all(&completed);
}

platform_status
trunk_incorporate_prepare(trunk_context *context, uint64 branch_addr)
{
   platform_assert(branch_addr != 0);

   return trunk_flush_prepare(
      context, branch_addr, &TRUNK_FLUSH_POLICY_DEFAULT);
}

void
trunk_incorporate_commit(trunk_context *context)
{
   trunk_flush_commit(context);
}

void
trunk_incorporate_cleanup(trunk_context *context)
{
   trunk_flush_cleanup(context, NULL);
}

typedef struct trunk_flush_tracker {
   task_tracker             tracker;
   splinterdb_notification *notification;
   platform_heap_id         hid;
} trunk_flush_tracker;

MIGHT_WAIT static void
trunk_flush_tracker_done(task_tracker *tracker)
{
   trunk_flush_tracker *flush_tracker =
      (trunk_flush_tracker *)tracker->user_data;
   platform_status status = tracker->failed ? tracker->status : STATUS_OK;

   splinterdb_notification_complete(flush_tracker->notification, status);
   platform_free(flush_tracker->hid, flush_tracker);
}

platform_status
trunk_optimize(trunk_context           *context,
               key                      minkey,
               key                      maxkey,
               bool32                   full_leaf_compactions,
               splinterdb_notification *notification)
{
   if (key_is_null(minkey) || key_is_null(maxkey)) {
      return STATUS_BAD_PARAM;
   }

   int cmp = data_key_compare(context->cfg->data_cfg, minkey, maxkey);
   if (cmp > 0) {
      return STATUS_BAD_PARAM;
   }
   if (cmp == 0) {
      splinterdb_notification_complete(notification, STATUS_OK);
      return STATUS_OK;
   }

   trunk_flush_tracker *flush_tracker = NULL;
   task_tracker        *tracker       = NULL;
   if (notification != NULL) {
      flush_tracker = TYPED_MALLOC(context->hid, flush_tracker);
      if (flush_tracker == NULL) {
         return STATUS_NO_MEMORY;
      }
      flush_tracker->notification = notification;
      flush_tracker->hid          = context->hid;
      tracker                     = &flush_tracker->tracker;
      task_tracker_init(tracker, trunk_flush_tracker_done, flush_tracker);
   }

   trunk_flush_policy policy = {
      .type                  = TRUNK_FLUSH_POLICY_RANGE,
      .full_leaf_compactions = full_leaf_compactions,
      .u.range =
         {
            .minkey = minkey,
            .maxkey = maxkey,
         },
   };

   platform_status rc = trunk_flush_prepare(context, 0, &policy);
   if (!SUCCESS(rc)) {
      if (flush_tracker != NULL) {
         platform_free(context->hid, flush_tracker);
      }
      return rc;
   }

   trunk_flush_commit(context);
   trunk_flush_cleanup(context, tracker);

   return STATUS_OK;
}

/***********************************
 * Point queries
 ***********************************/

MIGHT_WAIT static platform_status
trunk_ondisk_node_find_pivot(const trunk_context      *context,
                             trunk_ondisk_node_handle *handle,
                             key                       tgt,
                             comparison                cmp,
                             trunk_ondisk_pivot      **pivot)
{
   uint64 num_pivots = trunk_ondisk_node_num_pivots(handle);
   uint64 min        = 0;
   uint64 max        = num_pivots - 1;

   // invariant: pivot[min] <= tgt < pivot[max]
   int                 last_cmp;
   trunk_ondisk_pivot *min_pivot = NULL;
   while (min + 1 < max) {
      uint64              mid = (min + max) / 2;
      trunk_ondisk_pivot *mid_pivot;
      platform_status     rc =
         trunk_ondisk_node_read_pivot_key(handle, mid, &mid_pivot);
      if (!SUCCESS(rc)) {
         platform_error_log("ondisk_node_find_pivot: "
                            "ondisk_node_get_pivot failed\n");
         return rc;
      }
      key mid_key = trunk_ondisk_pivot_key(mid_pivot);
      int cmp;
      rc = trunk_compare_stored_key(context, handle, tgt, mid_key, &cmp);
      if (!SUCCESS(rc)) {
         return rc;
      }
      if (cmp < 0) {
         max = mid;
      } else {
         min       = mid;
         min_pivot = mid_pivot;
         last_cmp  = cmp;
      }
   }
   /* 0 < min means we executed the loop at least once.
      last_cmp == 0 means we found an exact match at pivot[mid], and we then
      assigned mid to min, which means that pivot[min] == tgt.
   */
   if (0 < min && last_cmp == 0 && cmp == less_than) {
      min--;
      platform_status rc =
         trunk_ondisk_node_read_pivot_key(handle, min, &min_pivot);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }

   /* A later probe can replace pivot_page and invalidate min_pivot. If the
    * winning pivot is still on the pinned page, reconstruct its pointer from
    * the already-validated offset rather than validating it a second time. */
   if (min_pivot != NULL) {
      trunk_ondisk_node *header =
         (trunk_ondisk_node *)page_handle_data(&handle->header_page);
      uint64 offset = header->pivot_offsets[min];
      if (offset_is_in_content_page(handle, &handle->pivot_page, offset)) {
         min_pivot =
            (trunk_ondisk_pivot *)(page_handle_data(&handle->pivot_page)
                                   + offset
                                   - content_page_offset(handle,
                                                         &handle->pivot_page));
         if (!SUCCESS(
                trunk_ondisk_node_read_pivot_fields(handle, min, min_pivot)))
         {
            *pivot = NULL;
            return STATUS_INVALID_STATE;
         }
         *pivot = min_pivot;
         return STATUS_OK;
      }
   }

   return trunk_ondisk_node_read_pivot(handle, min, pivot);
}

/*
 * IN Parameters:
 * state->context: the trunk node context
 * state->handlep: the ondisk node handle
 * state->tgt: the target key
 *
 * OUT Parameters:
 * state->pivot: the pivot found
 * state->rc: the return code
 *
 * LOCAL Variables:
 * state->work.node.min: the minimum pivot index
 * state->work.node.max: the maximum pivot index
 * state->work.node.pivot_num: the pivot number
 * state->work.node.offset: the offset
 * state->work.node.page: the page
 * state->work.node.cache_get_state: the cache get state
 */
MIGHT_WAIT static async_status
trunk_ondisk_node_find_pivot_async(trunk_merge_lookup_async_state *state,
                                   uint64                          depth)
{
   async_begin(state, depth);

   state->work.node.min = 0;
   state->work.node.max = trunk_ondisk_node_num_pivots(state->handlep) - 1;

   // invariant: pivot[min] <= tgt < pivot[max]
   while (state->work.node.min + 1 < state->work.node.max) {
      state->work.node.pivot_num =
         (state->work.node.min + state->work.node.max) / 2;
      async_await_subroutine(state, trunk_ondisk_node_read_pivot_key_async);
      if (!SUCCESS(state->rc)) {
         platform_error_log("ondisk_node_find_pivot_async: "
                            "ondisk_node_get_pivot_async failed: %d\n",
                            state->rc.r);
         async_return(state);
      }
      key mid_key = trunk_ondisk_pivot_key(state->pivot);
      int cmp;
      /* As in the B-tree, the uncommon blob comparison currently performs
       * synchronous reads. All failures propagate through the async result. */
      state->rc = trunk_compare_stored_key(
         state->context, state->handlep, state->tgt, mid_key, &cmp);
      if (!SUCCESS(state->rc)) {
         async_return(state);
      }
      if (cmp < 0) {
         state->work.node.max = state->work.node.pivot_num;
      } else {
         state->work.node.min = state->work.node.pivot_num;
      }
   }
   /* As in the synchronous path, reload the winner so state->pivot cannot
    * outlive the content page that supplied it. */
   state->work.node.pivot_num = state->work.node.min;
   async_await_subroutine(state, trunk_ondisk_node_read_pivot_key_async);
   if (!SUCCESS(state->rc)) {
      async_return(state);
   }
   state->rc = trunk_ondisk_node_read_pivot_fields(
      state->handlep, state->work.node.pivot_num, state->pivot);
   if (!SUCCESS(state->rc)) {
      state->pivot = NULL;
      async_return(state);
   }
   state->rc = STATUS_OK;
   async_return(state);
}

static platform_status
trunk_ondisk_bundle_validate_found_values(const trunk_ondisk_bundle *bndl,
                                          uint64 found_values)
{
   if (bndl == NULL || bndl->num_branches > MAX_FILTERS) {
      return STATUS_INVALID_STATE;
   }
   uint64 branch_mask =
      bndl->num_branches == 0 ? 0 : (1ULL << bndl->num_branches) - 1;
   return (found_values & ~branch_mask) == 0 ? STATUS_OK : STATUS_INVALID_STATE;
}

MIGHT_WAIT static platform_status
trunk_ondisk_bundle_merge_lookup(trunk_context       *context,
                                 uint64               height,
                                 trunk_ondisk_bundle *bndl,
                                 key                  tgt,
                                 lookup_result       *result,
                                 platform_log_handle *log)
{
   uint64 found_values;

   platform_status rc;

   if (bndl == NULL || bndl->num_branches > MAX_FILTERS) {
      return STATUS_INVALID_STATE;
   }

   if (routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER)) {
      if (bndl->num_branches > 1) {
         return STATUS_INVALID_STATE;
      }
      found_values = bndl->num_branches == 1 ? 1 : 0;
   } else {
      rc = routing_filter_lookup(context->cc,
                                 context->cfg->filter_cfg,
                                 &bndl->maplet,
                                 tgt,
                                 &found_values);
      if (!SUCCESS(rc)) {
         platform_error_log("ondisk_bundle_merge_lookup: "
                            "routing_filter_lookup failed: %d\n",
                            rc.r);
         return rc;
      }

      if (found_values != 0 && !lookup_result_note_filter_hit(result)
          && log == NULL)
      {
         // Do this before bumping the maplet_lookups stats, since we are
         // not going to do the btree lookups necessary to update the
         // corresponding false-positive counts.
         return STATUS_OK;
      }

      if (context->stats) {
         stats_add(&trunk_current_stats(context)->maplet_lookups[height], 1);
      }
   }

   rc = trunk_ondisk_bundle_validate_found_values(bndl, found_values);
   if (!SUCCESS(rc)) {
      return rc;
   }


   if (log) {
      platform_log(log, "maplet: %lu\n", bndl->maplet.addr);
      platform_log(log, "found_values: %lu\n", found_values);
      found_values = (1ULL << bndl->num_branches) - 1;
   }

   for (uint64 idx =
           routing_filter_get_next_value(found_values, ROUTING_NOT_FOUND);
        idx != ROUTING_NOT_FOUND;
        idx = routing_filter_get_next_value(found_values, idx))
   {
      bool32 branch_found;

      rc = btree_lookup_and_merge(context->cc,
                                  context->cfg->btree_cfg,
                                  branch_ref_addr(bndl->branches[idx]),
                                  bndl->branches[idx].format,
                                  trunk_ondisk_bundle_branch_type(bndl),
                                  &tgt,
                                  result,
                                  &branch_found);
      if (!SUCCESS(rc)) {
         platform_error_log("ondisk_bundle_merge_lookup: "
                            "btree_lookup_and_merge failed: %d\n",
                            rc.r);
         return rc;
      }

      if (context->stats) {
         trunk_stats *stats = trunk_current_stats(context);
         stats_add(&stats->branch_lookups[height], 1);
         if (!branch_found) {
            stats_add(&stats->maplet_false_positives[height], 1);
         }
      }

      if (!log && !lookup_result_should_continue(result)) {
         return STATUS_OK;
      }

      if (log) {
         lookup_result temp_result;
         lookup_result_init(&temp_result,
                            context->cfg->data_cfg,
                            SPLINTERDB_LOOKUP_VALUE,
                            0,
                            NULL);
         rc = btree_lookup_and_merge(context->cc,
                                     context->cfg->btree_cfg,
                                     branch_ref_addr(bndl->branches[idx]),
                                     bndl->branches[idx].format,
                                     trunk_ondisk_bundle_branch_type(bndl),
                                     &tgt,
                                     &temp_result,
                                     &branch_found);
         if (!SUCCESS(rc)) {
            lookup_result_deinit(&temp_result);
            platform_error_log("ondisk_bundle_merge_lookup: diagnostic "
                               "btree_lookup_and_merge failed: %d\n",
                               rc.r);
            return rc;
         }
         platform_log(log,
                      "branch: %lu found: %u\n",
                      branch_ref_addr(bndl->branches[idx]),
                      branch_found);
         if (branch_found) {
            message msg = merge_accumulator_to_message(
               lookup_result_accumulator(&temp_result));
            platform_log(log,
                         "key: %s msg: %s\n",
                         key_string(context->cfg->data_cfg, tgt),
                         message_string(context->cfg->data_cfg, msg));
         }
         lookup_result_deinit(&temp_result);
      }
   }

   return STATUS_OK;
}

MIGHT_WAIT static async_status
trunk_ondisk_bundle_merge_lookup_async(trunk_merge_lookup_async_state *state,
                                       uint64                          depth)
{
   async_begin(state, depth);

   if (state->bndl == NULL || state->bndl->num_branches > MAX_FILTERS) {
      state->rc = STATUS_INVALID_STATE;
      async_return(state);
   }

   if (routing_filters_equal(&state->bndl->maplet, &NULL_ROUTING_FILTER)) {
      if (state->bndl->num_branches > 1) {
         state->rc = STATUS_INVALID_STATE;
         async_return(state);
      }
      state->work.bundle.found_values = state->bndl->num_branches == 1 ? 1 : 0;
   } else {
      async_await_call(state,
                       routing_filter_lookup_async,
                       &state->work.bundle.filter_state,
                       state->context->cc,
                       state->context->cfg->filter_cfg,
                       state->bndl->maplet,
                       state->tgt,
                       &state->work.bundle.found_values,
                       state->callback,
                       state->callback_arg);
      state->rc = async_result(&state->work.bundle.filter_state);
      if (!SUCCESS(state->rc)) {
         platform_error_log("ondisk_bundle_merge_lookup_async: "
                            "routing_filter_lookup_async failed: %d\n",
                            state->rc.r);
         async_return(state);
      }

      if (state->work.bundle.found_values != 0
          && !lookup_result_note_filter_hit(state->result)
          && state->log == NULL)
      {
         async_return(state);
      }

      if (state->context->stats) {
         trunk_stats *stats = trunk_current_stats(state->context);
         stats_add(&stats->maplet_lookups[state->height], 1);
      }
   }

   state->rc = trunk_ondisk_bundle_validate_found_values(
      state->bndl, state->work.bundle.found_values);
   if (!SUCCESS(state->rc)) {
      async_return(state);
   }

   if (state->log) {
      platform_log(state->log, "maplet: %lu\n", state->bndl->maplet.addr);
      platform_log(
         state->log, "found_values: %lu\n", state->work.bundle.found_values);
      state->work.bundle.found_values = (1ULL << state->bndl->num_branches) - 1;
   }

   for (state->work.bundle.idx = routing_filter_get_next_value(
           state->work.bundle.found_values, ROUTING_NOT_FOUND);
        state->work.bundle.idx != ROUTING_NOT_FOUND;
        state->work.bundle.idx = routing_filter_get_next_value(
           state->work.bundle.found_values, state->work.bundle.idx))
   {
      async_await_call(
         state,
         btree_lookup_and_merge_async,
         &state->work.bundle.btree_state,
         state->context->cc,
         state->context->cfg->btree_cfg,
         branch_ref_addr(state->bndl->branches[state->work.bundle.idx]),
         state->bndl->branches[state->work.bundle.idx].format,
         trunk_ondisk_bundle_branch_type(state->bndl),
         state->tgt,
         state->result,
         state->callback,
         state->callback_arg);
      state->rc = async_result(&state->work.bundle.btree_state);
      if (!SUCCESS(state->rc)) {
         platform_error_log("ondisk_bundle_merge_lookup_async: "
                            "btree_lookup_and_merge_async failed: %d\n",
                            state->rc.r);
         async_return(state);
      }

      if (state->context->stats) {
         trunk_stats *stats = trunk_current_stats(state->context);
         stats_add(&stats->branch_lookups[state->height], 1);
         if (key_is_null(state->work.bundle.btree_state.work.found_key)) {
            stats_add(&stats->maplet_false_positives[state->height], 1);
         }
      }

      if (!state->log && !lookup_result_should_continue(state->result)) {
         async_return(state);
      }

      if (state->log) {
         lookup_result temp_result;
         lookup_result_init(&temp_result,
                            state->context->cfg->data_cfg,
                            SPLINTERDB_LOOKUP_VALUE,
                            0,
                            NULL);
         // Not bothering to make the logging paths async
         platform_status rc = btree_lookup_and_merge(
            state->context->cc,
            state->context->cfg->btree_cfg,
            branch_ref_addr(state->bndl->branches[state->work.bundle.idx]),
            state->bndl->branches[state->work.bundle.idx].format,
            trunk_ondisk_bundle_branch_type(state->bndl),
            &state->tgt,
            &temp_result,
            NULL);
         if (!SUCCESS(rc)) {
            lookup_result_deinit(&temp_result);
            state->rc = rc;
            platform_error_log("ondisk_bundle_merge_lookup_async: diagnostic "
                               "btree_lookup_and_merge failed: %d\n",
                               rc.r);
            async_return(state);
         }
         bool32 found = lookup_result_found(&temp_result);
         platform_log(
            state->log,
            "branch: %lu found: %u\n",
            branch_ref_addr(state->bndl->branches[state->work.bundle.idx]),
            found);
         if (found) {
            message msg = merge_accumulator_to_message(
               lookup_result_accumulator(&temp_result));
            platform_log(state->log,
                         "key: %s msg: %s\n",
                         key_string(state->context->cfg->data_cfg, state->tgt),
                         message_string(state->context->cfg->data_cfg, msg));
         }
         lookup_result_deinit(&temp_result);
      }
   }

   async_return(state);
}

platform_status
trunk_merge_lookup(trunk_context            *context,
                   trunk_ondisk_node_handle *inhandle,
                   key                       tgt,
                   lookup_result            *result,
                   platform_log_handle      *log)
{
   platform_status rc = STATUS_OK;

   trunk_ondisk_node_handle  handle;
   trunk_ondisk_node_handle *handlep;
   handlep = inhandle;

   while (handlep && !page_handle_is_null(&handlep->header_page)) {
      uint64 height = trunk_ondisk_node_height(handlep);

      if (log) {
         trunk_node node;
         rc = trunk_node_deserialize(
            context, page_handle_addr(&handlep->header_page), &node);
         if (!SUCCESS(rc)) {
            platform_error_log("trunk_merge_lookup: "
                               "node_deserialize failed: %d\n",
                               rc.r);
            goto cleanup;
         }
         platform_log(
            log, "addr: %lu\n", page_handle_addr(&handlep->header_page));
         trunk_node_print(&node, log, context->cfg->data_cfg, 0);
         trunk_node_deinit(&node, context);
      }

      trunk_ondisk_pivot *pivot;
      rc = trunk_ondisk_node_find_pivot(
         context, handlep, tgt, less_than_or_equal, &pivot);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "trunk_merge_lookup: ondisk_node_find_pivot failed: "
            "%d\n",
            rc.r);
         goto cleanup;
      }

      if (log) {
         platform_log(log,
                      "pivot: %s\n",
                      (pivot->key.flags & ONDISK_KEY_IS_BLOB)
                         ? "<blob pivot>"
                         : key_string(context->cfg->data_cfg,
                                      trunk_ondisk_pivot_key(pivot)));
      }

      // Search the inflight bundles
      trunk_ondisk_bundle *bndl;
      rc = trunk_ondisk_node_get_first_inflight_bundle(handlep, &bndl);
      if (!SUCCESS(rc)) {
         platform_error_log("trunk_merge_lookup: "
                            "ondisk_node_get_first_inflight_bundle failed\n");
         goto cleanup;
      }
      for (uint64 i = 0; i < pivot->num_live_inflight_bundles; i++) {
         rc = trunk_ondisk_bundle_merge_lookup(
            context, height, bndl, tgt, result, log);
         if (!SUCCESS(rc)) {
            platform_error_log("trunk_merge_lookup: "
                               "ondisk_bundle_merge_lookup failed: %d\n",
                               rc.r);
            goto cleanup;
         }
         if (!log && !lookup_result_should_continue(result)) {
            goto cleanup;
         }
         if (i < pivot->num_live_inflight_bundles - 1) {
            rc =
               trunk_ondisk_node_get_next_inflight_bundle(handlep, bndl, &bndl);
            if (!SUCCESS(rc)) {
               goto cleanup;
            }
         }
      }

      // Search the pivot bundle
      bndl = trunk_ondisk_node_read_pivot_bundle(handlep, pivot);
      if (bndl == NULL) {
         rc = STATUS_INVALID_STATE;
         goto cleanup;
      }
      rc = trunk_ondisk_bundle_merge_lookup(
         context, height, bndl, tgt, result, log);
      if (!SUCCESS(rc)) {
         platform_error_log("trunk_merge_lookup: "
                            "ondisk_bundle_merge_lookup failed: %d\n",
                            rc.r);
         goto cleanup;
      }
      if (!log && !lookup_result_should_continue(result)) {
         goto cleanup;
      }

      // Search the child
      if (pivot->child_addr != 0) {
         trunk_ondisk_node_handle child_handle;
         rc = trunk_ondisk_node_handle_init(
            &child_handle, context->cc, pivot->child_addr);
         if (!SUCCESS(rc)) {
            platform_error_log("trunk_merge_lookup: "
                               "ondisk_node_handle_init failed: %d\n",
                               rc.r);
            goto cleanup;
         }
         rc = height == 0 ? STATUS_INVALID_STATE
                          : trunk_ondisk_node_check_expected_height(
                               &child_handle, height - 1);
         if (!SUCCESS(rc)) {
            trunk_ondisk_node_handle_deinit(&child_handle);
            goto cleanup;
         }
         if (handlep != inhandle) {
            trunk_ondisk_node_handle_deinit(handlep);
         }
         handle  = child_handle;
         handlep = &handle;
      } else {
         if (handlep != inhandle) {
            trunk_ondisk_node_handle_deinit(handlep);
         }
         handlep = NULL;
      }
   }

cleanup:
   if (handlep && handlep != inhandle) {
      trunk_ondisk_node_handle_deinit(handlep);
   }
   return rc;
}

async_status
trunk_merge_lookup_async(trunk_merge_lookup_async_state *state)
{
   async_begin(state, 0);

   state->rc      = STATUS_OK;
   state->handlep = state->inhandle;

   while (state->handlep && !page_handle_is_null(&state->handlep->header_page))
   {
      state->height = trunk_ondisk_node_height(state->handlep);

      if (state->log) {
         // Sorry, but we're not going to perform the logging asynchronously.
         trunk_node node;
         state->rc = trunk_node_deserialize(
            state->context,
            page_handle_addr(&state->handlep->header_page),
            &node);
         if (!SUCCESS(state->rc)) {
            platform_error_log("trunk_merge_lookup_async: "
                               "node_deserialize failed: %d\n",
                               state->rc.r);
            goto cleanup;
         }
         platform_log(state->log,
                      "addr: %lu\n",
                      page_handle_addr(&state->handlep->header_page));
         trunk_node_print(&node, state->log, state->context->cfg->data_cfg, 0);
         trunk_node_deinit(&node, state->context);
      }

      async_await_subroutine(state, trunk_ondisk_node_find_pivot_async);
      if (!SUCCESS(state->rc)) {
         platform_error_log(
            "trunk_merge_lookup_async: ondisk_node_find_pivot_async failed: "
            "%d\n",
            state->rc.r);
         goto cleanup;
      }

      if (state->log) {
         platform_log(state->log,
                      "pivot_num: %lu pivot: %s\n",
                      state->work.node.min,
                      (state->pivot->key.flags & ONDISK_KEY_IS_BLOB)
                         ? "<blob pivot>"
                         : key_string(state->context->cfg->data_cfg,
                                      trunk_ondisk_pivot_key(state->pivot)));
      }

      // Search the inflight bundles
      async_await_subroutine(state,
                             trunk_ondisk_node_get_first_inflight_bundle_async);
      if (!SUCCESS(state->rc)) {
         platform_error_log(
            "trunk_merge_lookup_async: "
            "ondisk_node_get_first_inflight_bundle_async failed\n");
         goto cleanup;
      }

      for (state->inflight_bundle_num = 0;
           state->inflight_bundle_num < state->pivot->num_live_inflight_bundles;
           state->inflight_bundle_num++)
      {
         async_await_subroutine(state, trunk_ondisk_bundle_merge_lookup_async);
         if (!SUCCESS(state->rc)) {
            platform_error_log("trunk_merge_lookup_async: "
                               "ondisk_bundle_merge_lookup_async failed: %d\n",
                               state->rc.r);
            goto cleanup;
         }
         if (!lookup_result_should_continue(state->result)) {
            goto cleanup;
         }
         if (state->inflight_bundle_num
             < state->pivot->num_live_inflight_bundles - 1)
         {
            async_await_subroutine(
               state, trunk_ondisk_node_get_next_inflight_bundle_async);
            if (!SUCCESS(state->rc)) {
               platform_error_log(
                  "trunk_merge_lookup_async: "
                  "ondisk_node_get_next_inflight_bundle_async failed\n");
               goto cleanup;
            }
         }
      }

      // Search the pivot bundle
      state->bndl =
         trunk_ondisk_node_read_pivot_bundle(state->handlep, state->pivot);
      if (state->bndl == NULL) {
         state->rc = STATUS_INVALID_STATE;
         goto cleanup;
      }
      async_await_subroutine(state, trunk_ondisk_bundle_merge_lookup_async);
      if (!SUCCESS(state->rc)) {
         platform_error_log("trunk_merge_lookup_async: "
                            "ondisk_bundle_merge_lookup_async failed: %d\n",
                            state->rc.r);
         goto cleanup;
      }
      if (!lookup_result_should_continue(state->result)) {
         goto cleanup;
      }

      // Search the child
      if (state->pivot->child_addr != 0) {
         async_await_subroutine(state, trunk_ondisk_node_handle_init_async);
         if (!SUCCESS(state->rc)) {
            platform_error_log("trunk_merge_lookup_async: "
                               "ondisk_node_handle_init_async failed: %d\n",
                               state->rc.r);
            goto cleanup;
         }
         if (state->handlep != state->inhandle) {
            trunk_ondisk_node_handle_deinit(state->handlep);
         }
         state->handle  = state->work.node.child_handle;
         state->handlep = &state->handle;
      } else {
         if (state->handlep != state->inhandle) {
            trunk_ondisk_node_handle_deinit(state->handlep);
         }
         state->handlep = NULL;
      }
   }

cleanup:
   if (state->handlep && state->handlep != state->inhandle) {
      trunk_ondisk_node_handle_deinit(state->handlep);
   }
   async_return(state, state->rc);
}


MIGHT_WAIT static platform_status
trunk_collect_bundle_branches(const trunk_context  *context,
                              trunk_ondisk_bundle  *bndl,
                              routing_filter_query *filter_query,
                              uint64                capacity,
                              uint64               *num_branches,
                              trunk_branch_info    *branches)
{
   if (bndl == NULL || bndl->num_branches > MAX_FILTERS
       || *num_branches > capacity)
   {
      return STATUS_INVALID_STATE;
   }
   uint64 found_values =
      bndl->num_branches == 0 ? 0 : (1ULL << bndl->num_branches) - 1;
   if (filter_query != NULL) {
      if (routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER)) {
         if (bndl->num_branches > 1) {
            return STATUS_INVALID_STATE;
         }
      } else {
         platform_status rc =
            routing_filter_lookup_with_query(context->cc,
                                             context->cfg->filter_cfg,
                                             &bndl->maplet,
                                             filter_query,
                                             &found_values);
         if (!SUCCESS(rc)) {
            return rc;
         }
         rc = trunk_ondisk_bundle_validate_found_values(bndl, found_values);
         if (!SUCCESS(rc)) {
            return rc;
         }
      }
   }
   if ((uint64)__builtin_popcountll(found_values) > capacity - *num_branches) {
      return STATUS_LIMIT_EXCEEDED;
   }
   uint64 bundle_start = *num_branches;
   for (int64 i = bndl->num_branches - 1; 0 <= i; i--) {
      if (!routing_filter_is_value_found(found_values, i)) {
         continue;
      }
      platform_status rc =
         btree_validate_root(bndl->branches[i].addr,
                             bndl->branches[i].format,
                             trunk_ondisk_bundle_branch_type(bndl));
      if (!SUCCESS(rc)) {
         /* References are acquired only after all selected roots validate. */
         for (uint64 j = bundle_start; j < *num_branches; j++) {
            ZERO_STRUCT(branches[j]);
         }
         *num_branches = bundle_start;
         return rc;
      }
      branches[*num_branches].addr   = branch_ref_addr(bndl->branches[i]);
      branches[*num_branches].format = bndl->branches[i].format;
      branches[*num_branches].type   = trunk_ondisk_bundle_branch_type(bndl);
      (*num_branches)++;
   }
   for (uint64 i = bundle_start; i < *num_branches; i++) {
      platform_status rc =
         btree_inc_ref(context->cc, context->cfg->btree_cfg, branches[i].addr);
      if (!SUCCESS(rc)) {
         for (uint64 j = bundle_start; j < i; j++) {
            btree_dec_ref(context->cc,
                          context->cfg->btree_cfg,
                          branches[j].addr,
                          branches[j].type);
         }
         for (uint64 j = bundle_start; j < *num_branches; j++) {
            ZERO_STRUCT(branches[j]);
         }
         *num_branches = bundle_start;
         return rc;
      }
   }
   return STATUS_OK;
}

platform_status
trunk_collect_branches(const trunk_context            *context,
                       const trunk_ondisk_node_handle *inhandle,
                       key                             tgt,
                       comparison                      start_type,
                       routing_filter_query           *filter_query,
                       uint64                          capacity,
                       uint64                         *num_branches,
                       trunk_branch_info              *branches,
                       key_buffer                     *min_key,
                       key_buffer                     *max_key)
{
   platform_status rc                    = STATUS_OK;
   uint64          original_num_branches = *num_branches;

   rc = key_buffer_copy_key(min_key, NEGATIVE_INFINITY_KEY);
   platform_assert_status_ok(rc);
   rc = key_buffer_copy_key(max_key, POSITIVE_INFINITY_KEY);
   platform_assert_status_ok(rc);

   trunk_ondisk_node_handle handle;
   rc = trunk_ondisk_node_handle_clone(&handle, inhandle);
   if (!SUCCESS(rc)) {
      platform_error_log("trunk_collect_branches: "
                         "trunk_ondisk_node_handle_clone failed: %d\n",
                         rc.r);
      return rc;
   }

   while (!page_handle_is_null(&handle.header_page)) {
      uint64              height = trunk_ondisk_node_height(&handle);
      trunk_ondisk_pivot *pivot;
      if (start_type != less_than) {
         rc = trunk_ondisk_node_find_pivot(
            context, &handle, tgt, less_than_or_equal, &pivot);
      } else {
         rc = trunk_ondisk_node_find_pivot(
            context, &handle, tgt, less_than, &pivot);
      }
      if (!SUCCESS(rc)) {
         platform_error_log("trunk_collect_branches: "
                            "ondisk_node_find_pivot failed: %d\n",
                            rc.r);
         goto cleanup;
      }

      uint64 child_addr;
      uint64 num_inflight_bundles;
      child_addr           = pivot->child_addr;
      num_inflight_bundles = pivot->num_live_inflight_bundles;

      // Add branches from the inflight bundles
      trunk_ondisk_bundle *bndl;
      rc = trunk_ondisk_node_get_first_inflight_bundle(&handle, &bndl);
      if (!SUCCESS(rc)) {
         platform_error_log("trunk_collect_branches: "
                            "ondisk_node_get_first_inflight_bundle failed\n");
         goto cleanup;
      }
      for (uint64 i = 0; i < num_inflight_bundles; i++) {
         rc = trunk_collect_bundle_branches(
            context, bndl, filter_query, capacity, num_branches, branches);
         if (!SUCCESS(rc)) {
            platform_error_log("trunk_collect_branches: "
                               "trunk_collect_bundle_branches failed: %d\n",
                               rc.r);
            goto cleanup;
         }


         if (i < num_inflight_bundles - 1) {
            rc =
               trunk_ondisk_node_get_next_inflight_bundle(&handle, bndl, &bndl);
            if (!SUCCESS(rc)) {
               goto cleanup;
            }
         }
      }

      // Add branches from the pivot bundle
      bndl = trunk_ondisk_node_read_pivot_bundle(&handle, pivot);
      if (bndl == NULL) {
         rc = STATUS_INVALID_STATE;
         goto cleanup;
      }
      rc = trunk_collect_bundle_branches(
         context, bndl, filter_query, capacity, num_branches, branches);
      if (!SUCCESS(rc)) {
         platform_error_log("trunk_collect_branches: "
                            "trunk_collect_bundle_branches failed: %d\n",
                            rc.r);
         goto cleanup;
      }


      // Proceed to the child
      if (child_addr != 0) {
         trunk_ondisk_node_handle child_handle;
         rc = trunk_ondisk_node_handle_init(
            &child_handle, context->cc, child_addr);
         if (!SUCCESS(rc)) {
            platform_error_log("trunk_collect_branches: "
                               "ondisk_node_handle_init failed: %d\n",
                               rc.r);
            goto cleanup;
         }
         rc = height == 0 ? STATUS_INVALID_STATE
                          : trunk_ondisk_node_check_expected_height(
                               &child_handle, height - 1);
         if (!SUCCESS(rc)) {
            trunk_ondisk_node_handle_deinit(&child_handle);
            goto cleanup;
         }
         trunk_ondisk_node_handle_deinit(&handle);
         handle = child_handle;
      } else {
         debug_assert(trunk_ondisk_node_num_pivots(&handle) == 2);
         rc = trunk_ondisk_node_get_pivot_key(context, &handle, 0, min_key);
         if (!SUCCESS(rc)) {
            platform_error_log("trunk_collect_branches: "
                               "ondisk_node_get_pivot_key failed: %d\n",
                               rc.r);
            goto cleanup;
         }
         rc = trunk_ondisk_node_get_pivot_key(context, &handle, 1, max_key);
         if (!SUCCESS(rc)) {
            platform_error_log("trunk_collect_branches: "
                               "ondisk_node_get_pivot_key failed: %d\n",
                               rc.r);
            goto cleanup;
         }
         trunk_ondisk_node_handle_deinit(&handle);
      }
   }

cleanup:
   if (!page_handle_is_null(&handle.header_page)) {
      trunk_ondisk_node_handle_deinit(&handle);
   }
   if (!SUCCESS(rc)) {
      for (uint64 i = original_num_branches; i < *num_branches; i++) {
         btree_dec_ref(context->cc,
                       context->cfg->btree_cfg,
                       branches[i].addr,
                       branches[i].type);
         ZERO_STRUCT(branches[i]);
      }
      *num_branches = original_num_branches;
   }

   return rc;
}

/************************************
 * Lifecycle
 ************************************/

void
trunk_config_init(trunk_config         *config,
                  const data_config    *data_cfg,
                  const btree_config   *btree_cfg,
                  const routing_config *filter_cfg,
                  uint64                incorporation_size_kv_bytes,
                  uint64                target_fanout,
                  uint64                branch_rough_count_height,
                  uint64                prefetch_budget,
                  bool32                use_stats)
{
   config->data_cfg                    = data_cfg;
   config->btree_cfg                   = btree_cfg;
   config->filter_cfg                  = filter_cfg;
   config->incorporation_size_kv_bytes = incorporation_size_kv_bytes;
   config->target_fanout               = target_fanout;
   config->branch_rough_count_height   = branch_rough_count_height;
   config->prefetch_budget             = prefetch_budget;
   config->use_stats                   = use_stats;
}


platform_status
trunk_context_init(trunk_context      *context,
                   const trunk_config *cfg,
                   platform_heap_id    hid,
                   cache              *cc,
                   allocator          *al,
                   task_system        *ts,
                   trunk_snapshot      snapshot)
{
   memset(context, 0, sizeof(trunk_context));

   context->cfg = cfg;
   context->hid = hid;
   context->cc  = cc;
   context->al  = al;
   context->ts  = ts;

   if (snapshot.root_addr != 0) {
      // Adopt: snapshot already carries an owned reference (from
      // trunk_snapshot_create or trunk_snapshot_create_from_addr), so this
      // does not take a new one; it just gives that reference a home.
      platform_status rc = trunk_ondisk_node_ref_create(context,
                                                        NEGATIVE_INFINITY_KEY,
                                                        snapshot.root_addr,
                                                        TRUE /* adopt */,
                                                        &context->root);
      if (!SUCCESS(rc)) {
         platform_error_log("trunk_node_context_init: "
                            "ondisk_node_ref_create failed\n");
         // The reference was never actually adopted (creation failed before
         // that could happen), but the caller has already relinquished it.
         // Discharge it here so this function always consumes its snapshot,
         // regardless of outcome.
         platform_status cleanup_rc =
            trunk_ondisk_node_dec_ref(context, snapshot.root_addr);
         trunk_record_allocator_cleanup_error(context, cleanup_rc);
         return rc;
      }
   }

   context->stats = NULL;
   if (cfg->use_stats) {
      context->stats = TYPED_ARRAY_ZALLOC(hid, context->stats, STATS_STRIPES);
      if (context->stats == NULL) {
         platform_error_log("trunk_node_context_init: "
                            "TYPED_ARRAY_ZALLOC failed\n");
         if (context->root != NULL) {
            trunk_ondisk_node_ref_destroy(context->root, context, hid);
            context->root = NULL;
         }
         return STATUS_NO_MEMORY;
      }
   }

   trunk_pivot_state_map_init(&context->pivot_states);
   batch_rwlock_init(&context->root_lock);

   return STATUS_OK;
}

platform_status
trunk_context_deinit(trunk_context *context)
{
   platform_assert(context->pivot_states.num_states == 0);
   if (context->root != NULL) {
      trunk_ondisk_node_ref_destroy(context->root, context, context->hid);
   }
   perform_pending_gcs(context);
   yield_waiter waiter = YIELD_WAITER;
   while (context->pending_gcs != NULL) {
      // Another database in the cache holds the page while it tries to evict
      // it.
      yield_wait(&waiter);
      perform_pending_gcs(context);
   }
   trunk_pivot_state_map_deinit(&context->pivot_states);
   batch_rwlock_deinit(&context->root_lock);
   if (context->stats) {
      platform_free(context->hid, context->stats);
   }
   return context->allocator_cleanup_status;
}

/************************************
 * Stats
 ************************************/

static void
trunk_stats_accumulate(trunk_stats *dst, const trunk_stats *src)
{
   STATS_FIELD_ADD(dst, src, fanout_distribution);
   STATS_FIELD_ADD(dst, src, num_inflight_bundles_distribution);
   STATS_FIELD_ADD(dst, src, bundle_num_branches_distribution);
   STATS_FIELD_ADD(dst, src, node_size_pages_distribution);

   STATS_FIELD_ADD(dst, src, incorporation_footprint_distribution);

   STATS_FIELD_ADD(dst, src, count_flushes);
   STATS_FIELD_ADD(dst, src, flush_time_ns);
   STATS_FIELD_MAX(dst, src, flush_time_max_ns);
   STATS_FIELD_ADD(dst, src, full_flushes);

   STATS_FIELD_ADD(dst, src, compactions);
   STATS_FIELD_ADD(dst, src, compactions_aborted);
   STATS_FIELD_ADD(dst, src, compactions_discarded);
   STATS_FIELD_ADD(dst, src, compactions_empty);
   STATS_FIELD_ADD(dst, src, compaction_tuples);
   STATS_FIELD_MAX(dst, src, compaction_max_tuples);
   STATS_FIELD_ADD(dst, src, compaction_time_ns);
   STATS_FIELD_MAX(dst, src, compaction_time_max_ns);
   STATS_FIELD_ADD(dst, src, compaction_time_wasted_ns);
   STATS_FIELD_ADD(dst, src, compaction_pack_time_ns);

   STATS_FIELD_ADD(dst, src, maplet_builds);
   STATS_FIELD_ADD(dst, src, maplet_builds_aborted);
   STATS_FIELD_ADD(dst, src, maplet_builds_discarded);
   STATS_FIELD_ADD(dst, src, maplet_build_time_ns);
   STATS_FIELD_ADD(dst, src, maplet_tuples);
   STATS_FIELD_MAX(dst, src, maplet_build_time_max_ns);
   STATS_FIELD_ADD(dst, src, maplet_build_time_wasted_ns);

   STATS_FIELD_ADD(dst, src, node_splits);
   STATS_FIELD_ADD(dst, src, node_splits_nodes_created);
   STATS_FIELD_ADD(dst, src, leaf_split_time_ns);
   STATS_FIELD_MAX(dst, src, leaf_split_time_max_ns);

   STATS_FIELD_ADD(dst, src, single_leaf_splits);

   STATS_FIELD_ADD(dst, src, maplet_lookups);
   STATS_FIELD_ADD(dst, src, maplet_false_positives);
   STATS_FIELD_ADD(dst, src, branch_lookups);
}

#define DISTRIBUTION_COLUMNS(dist, rows)                                       \
   COLUMN("0", ((uint64 *)dist) + 0 * rows),                                   \
      COLUMN("1", ((uint64 *)dist) + 1 * rows),                                \
      COLUMN("2", ((uint64 *)dist) + 2 * rows),                                \
      COLUMN("3", ((uint64 *)dist) + 3 * rows),                                \
      COLUMN("4", ((uint64 *)dist) + 4 * rows),                                \
      COLUMN("5", ((uint64 *)dist) + 5 * rows),                                \
      COLUMN("6", ((uint64 *)dist) + 6 * rows),                                \
      COLUMN("7", ((uint64 *)dist) + 7 * rows),                                \
      COLUMN("8", ((uint64 *)dist) + 8 * rows),                                \
      COLUMN("9", ((uint64 *)dist) + 9 * rows),                                \
      COLUMN("10", ((uint64 *)dist) + 10 * rows),                              \
      COLUMN("11", ((uint64 *)dist) + 11 * rows),                              \
      COLUMN("12", ((uint64 *)dist) + 12 * rows),                              \
      COLUMN("13", ((uint64 *)dist) + 13 * rows),                              \
      COLUMN("14", ((uint64 *)dist) + 14 * rows),                              \
      COLUMN(">= 15", ((uint64 *)dist) + 15 * rows)

static void
distribution_sum_avg(uint64       rows,
                     uint64       sum[],
                     fraction     avg[],
                     const uint64 distribution[])
{
   for (uint64 i = 0; i < rows; i++) {
      uint64 count    = 0;
      uint64 sumcount = 0;
      for (uint64 j = 0; j < TRUNK_MAX_DISTRIBUTION_VALUE; j++) {
         count += distribution[i + j * rows];
         sumcount += j * distribution[i + j * rows];
      }
      sum[i] = count;
      avg[i] = fraction_init_or_zero(sumcount, count);
   }
}

void
trunk_print_insertion_stats(platform_log_handle *log_handle,
                            trunk_context       *context)
{
   const uint64 height_array[TRUNK_MAX_HEIGHT] = {
      0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};

   if (!context->stats) {
      platform_log(log_handle, "Statistics are not enabled\n");
      return;
   }

   trunk_ondisk_node_handle root_handle;
   platform_status          rc = trunk_init_root_handle(context, &root_handle);
   if (!SUCCESS(rc)) {
      platform_error_log("trunk_print_insertion_stats: "
                         "trunk_init_root_handle failed: %d\n",
                         rc.r);
      return;
   }
   if (page_handle_is_null(&root_handle.header_page)) {
      platform_log(log_handle, "No root node\n");
      trunk_ondisk_node_handle_deinit(&root_handle);
      return;
   }

   uint64 height = trunk_ondisk_node_height(&root_handle);
   trunk_ondisk_node_handle_deinit(&root_handle);

   // Merge all the stats
   trunk_stats global_stats = {0};
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      trunk_stats_accumulate(&global_stats, &context->stats[i]);
   }

   //
   // Overall shape
   //
   platform_log(log_handle, "Height: %lu\n", height);
   uint64   total[TRUNK_MAX_HEIGHT];
   fraction avg[TRUNK_MAX_HEIGHT];

   // Fanout
   distribution_sum_avg(
      TRUNK_MAX_HEIGHT, total, avg, &global_stats.fanout_distribution[0][0]);
   column fanout_columns[] = {
      COLUMN("height", height_array),
      COLUMN("total", total),
      COLUMN("avg", avg),
      DISTRIBUTION_COLUMNS(global_stats.fanout_distribution, TRUNK_MAX_HEIGHT),
   };
   platform_log(log_handle, "Fanout distribution\n");
   print_column_table(
      log_handle, ARRAY_SIZE(fanout_columns), fanout_columns, height + 1);

   // Inflight bundles
   distribution_sum_avg(TRUNK_MAX_HEIGHT,
                        total,
                        avg,
                        &global_stats.num_inflight_bundles_distribution[0][0]);
   column inflight_columns[] = {
      COLUMN("height", height_array),
      COLUMN("total", total),
      COLUMN("avg", avg),
      DISTRIBUTION_COLUMNS(global_stats.num_inflight_bundles_distribution,
                           TRUNK_MAX_HEIGHT),
   };
   platform_log(log_handle, "Inflight bundles distribution\n");
   print_column_table(
      log_handle, ARRAY_SIZE(inflight_columns), inflight_columns, height + 1);

   // Bundle size
   distribution_sum_avg(TRUNK_MAX_HEIGHT,
                        total,
                        avg,
                        &global_stats.bundle_num_branches_distribution[0][0]);
   column bundle_columns[] = {
      COLUMN("height", height_array),
      COLUMN("total", total),
      COLUMN("avg", avg),
      DISTRIBUTION_COLUMNS(global_stats.bundle_num_branches_distribution,
                           TRUNK_MAX_HEIGHT),
   };
   platform_log(log_handle, "Bundle size distribution\n");
   print_column_table(
      log_handle, ARRAY_SIZE(bundle_columns), bundle_columns, height + 1);

   // Node size
   distribution_sum_avg(TRUNK_MAX_HEIGHT,
                        total,
                        avg,
                        &global_stats.node_size_pages_distribution[0][0]);
   column node_columns[] = {
      COLUMN("height", height_array),
      COLUMN("total", total),
      COLUMN("avg", avg),
      DISTRIBUTION_COLUMNS(global_stats.node_size_pages_distribution,
                           TRUNK_MAX_HEIGHT),
   };
   platform_log(log_handle, "Node size distribution\n");
   print_column_table(
      log_handle, ARRAY_SIZE(node_columns), node_columns, height + 1);

   //
   // Mutations
   //

   // Incorporations
   uint64   total_incorporations;
   fraction average_incorporation_footprint;
   distribution_sum_avg(1,
                        &total_incorporations,
                        &average_incorporation_footprint,
                        global_stats.incorporation_footprint_distribution);
   column incorporation_columns[] = {
      COLUMN("total incorporations", &total_incorporations),
      COLUMN("average footprint", &average_incorporation_footprint),
      DISTRIBUTION_COLUMNS(global_stats.incorporation_footprint_distribution,
                           1),
   };
   platform_log(log_handle, "Incorporation footprint distribution\n");
   print_column_table(
      log_handle, ARRAY_SIZE(incorporation_columns), incorporation_columns, 1);

   // Flushes
   fraction avg_flush_time_ns[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   avg_flush_time_ns,
                   global_stats.flush_time_ns,
                   global_stats.count_flushes);
   column flush_columns[] = {
      COLUMN("height", height_array),
      COLUMN("count", global_stats.count_flushes),
      COLUMN("avg time (ns)", avg_flush_time_ns),
      COLUMN("max time (ns)", global_stats.flush_time_max_ns),
      COLUMN("full flushes", global_stats.full_flushes),
   };
   platform_log(log_handle, "Flushes\n");
   print_column_table(
      log_handle, ARRAY_SIZE(flush_columns), flush_columns, height + 1);

   // Compactions
   fraction avg_compaction_time_ns[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   avg_compaction_time_ns,
                   global_stats.compaction_time_ns,
                   global_stats.compactions);
   uint64 setup_time_ns[TRUNK_MAX_HEIGHT];
   // A live snapshot can see pack time before the total is recorded.
   arrays_subtract_saturating(TRUNK_MAX_HEIGHT,
                              setup_time_ns,
                              global_stats.compaction_time_ns,
                              global_stats.compaction_pack_time_ns);
   fraction avg_setup_time_ns[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   avg_setup_time_ns,
                   setup_time_ns,
                   global_stats.compactions);
   fraction avg_pack_time_per_tuple_ns[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   avg_pack_time_per_tuple_ns,
                   global_stats.compaction_pack_time_ns,
                   global_stats.compaction_tuples);
   fraction avg_tuples[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   avg_tuples,
                   global_stats.compaction_tuples,
                   global_stats.compactions);
   fraction fraction_wasted_compaction_time[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   fraction_wasted_compaction_time,
                   global_stats.compaction_time_wasted_ns,
                   global_stats.compaction_time_ns);
   column compaction_columns[] = {
      COLUMN("height", height_array),
      COLUMN("num compactions", global_stats.compactions),
      COLUMN("avg setup time (ns)", avg_setup_time_ns),
      COLUMN("avg pack time / tuple (ns)", avg_pack_time_per_tuple_ns),
      COLUMN("avg tuples", avg_tuples),
      COLUMN("max tuples", global_stats.compaction_max_tuples),
      COLUMN("max time (ns)", global_stats.compaction_time_max_ns),
      COLUMN("empty", global_stats.compactions_empty),
      COLUMN("aborted", global_stats.compactions_aborted),
      COLUMN("discarded", global_stats.compactions_discarded),
      COLUMN("fraction wasted time", fraction_wasted_compaction_time),
   };
   platform_log(log_handle, "Compactions\n");
   print_column_table(log_handle,
                      ARRAY_SIZE(compaction_columns),
                      compaction_columns,
                      height + 1);

   // Maplets
   fraction avg_maplet_build_time_per_tuple_ns[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   avg_maplet_build_time_per_tuple_ns,
                   global_stats.maplet_build_time_ns,
                   global_stats.maplet_tuples);
   fraction fraction_wasted_maplet_time[TRUNK_MAX_HEIGHT];
   arrays_fraction(TRUNK_MAX_HEIGHT,
                   fraction_wasted_maplet_time,
                   global_stats.maplet_build_time_wasted_ns,
                   global_stats.maplet_build_time_ns);
   column maplet_columns[] = {
      COLUMN("height", height_array),
      COLUMN("num maplets", global_stats.maplet_builds),
      COLUMN("avg time / tuple (ns)", avg_maplet_build_time_per_tuple_ns),
      COLUMN("max time (ns)", global_stats.maplet_build_time_max_ns),
      COLUMN("aborted", global_stats.maplet_builds_aborted),
      COLUMN("discarded", global_stats.maplet_builds_discarded),
      COLUMN("fraction wasted time", fraction_wasted_maplet_time),
   };
   platform_log(log_handle, "Maplets\n");
   print_column_table(
      log_handle, ARRAY_SIZE(maplet_columns), maplet_columns, height + 1);

   // Splits
   column split_columns[] = {
      COLUMN("num splits", global_stats.node_splits),
      COLUMN("num nodes created", global_stats.node_splits_nodes_created),
   };
   platform_log(log_handle, "Splits\n");
   print_column_table(
      log_handle, ARRAY_SIZE(split_columns), split_columns, height + 1);
   // Leaf splits
   fraction avg_leaf_split_time_ns = fraction_init_or_zero(
      global_stats.leaf_split_time_ns, global_stats.node_splits[0]);
   column leaf_split_columns[] = {
      COLUMN("avg time (ns)", &avg_leaf_split_time_ns),
      COLUMN("max time (ns)", &global_stats.leaf_split_time_max_ns),
      COLUMN("single leaf splits", &global_stats.single_leaf_splits),
   };
   platform_log(log_handle, "Leaf splits\n");
   print_column_table(
      log_handle, ARRAY_SIZE(leaf_split_columns), leaf_split_columns, 1);

   //
   // Lookups
   //
   column lookup_columns[] = {
      COLUMN("height", height_array),
      COLUMN("maplet lookups", global_stats.maplet_lookups),
      COLUMN("maplet false positives", global_stats.maplet_false_positives),
      COLUMN("branch lookups", global_stats.branch_lookups),
   };
   platform_log(log_handle, "Lookups\n");
   print_column_table(
      log_handle, ARRAY_SIZE(lookup_columns), lookup_columns, height + 1);
}

/************************************
 * Node traversal
 ************************************/

typedef platform_status (*node_visitor)(trunk_context *context,
                                        trunk_node    *node,
                                        void          *arg);

MIGHT_WAIT static platform_status
visit_nodes_internal(trunk_context *context,
                     trunk_node    *node,
                     node_visitor   visitor,
                     void          *arg)
{
   platform_status rc;

   rc = visitor(context, node, arg);
   if (!SUCCESS(rc)) {
      platform_error_log("visit_nodes_internal: visitor failed: %d\n", rc.r);
      return rc;
   }

   if (trunk_node_is_leaf(node)) {
      // Leaf nodes have no children, so we are done
      return rc;
   }

   for (int i = 0; i < trunk_node_num_children(node); i++) {
      trunk_pivot *pivot;
      trunk_node   child;

      pivot = vector_get(&node->pivots, i);
      rc    = trunk_node_deserialize(context, pivot->child_addr, &child);
      if (!SUCCESS(rc)) {
         platform_error_log("visit_nodes_internal: "
                            "trunk_node_deserialize failed: %d\n",
                            rc.r);
         return rc;
      }
      rc = trunk_node_validate_expected_height(&child,
                                               trunk_node_height(node) - 1);
      if (!SUCCESS(rc)) {
         trunk_node_deinit(&child, context);
         return rc;
      }

      rc = visit_nodes_internal(context, &child, visitor, arg);
      trunk_node_deinit(&child, context);

      if (!SUCCESS(rc)) {
         platform_error_log("visit_nodes_internal: "
                            "visit_nodes_internal failed: %d\n",
                            rc.r);
         return rc;
      }
   }

   return rc;
}

MIGHT_WAIT static platform_status
visit_nodes(trunk_context *context,
            node_visitor   visitor,
            void          *arg,
            bool32        *found_root)
{
   trunk_ondisk_node_handle root_handle;
   platform_status          rc;

   rc = trunk_init_root_handle(context, &root_handle);
   if (!SUCCESS(rc)) {
      platform_error_log("visit_nodes: trunk_init_root_handle failed: %d\n",
                         rc.r);
      return rc;
   }
   if (page_handle_is_null(&root_handle.header_page)) {
      *found_root = FALSE;
      trunk_ondisk_node_handle_deinit(&root_handle);
      return STATUS_OK;
   }
   *found_root = TRUE;

   trunk_node node;
   rc = trunk_node_deserialize(
      context, page_handle_addr(&root_handle.header_page), &node);
   if (!SUCCESS(rc)) {
      trunk_ondisk_node_handle_deinit(&root_handle);
      platform_error_log("visit_nodes_internal: "
                         "trunk_node_deserialize failed: %d\n",
                         rc.r);
      return rc;
   }


   rc = visit_nodes_internal(context, &node, visitor, arg);
   if (!SUCCESS(rc)) {
      platform_error_log("visit_nodes: visit_nodes_internal failed: %d\n",
                         rc.r);
   }

   trunk_node_deinit(&node, context);
   trunk_ondisk_node_handle_deinit(&root_handle);
   return rc;
}

/************************************
 * Space use
 ************************************/

typedef struct space_use_stats {
   platform_status status;
   uint64          trunk_bytes[TRUNK_MAX_HEIGHT];
   uint64          maplet_bytes[TRUNK_MAX_HEIGHT];
   uint64          branch_bytes[TRUNK_MAX_HEIGHT];
} space_use_stats;

MIGHT_WAIT static void
accumulate_space_use_branch(const branch_ref bref,
                            trunk_context   *context,
                            space_use_stats *dst,
                            uint64           height)
{
   if (!SUCCESS(dst->status)) {
      return;
   }
   uint64 bytes;
   dst->status = btree_space_use_bytes(context->cc,
                                       context->cfg->btree_cfg,
                                       branch_ref_addr(bref),
                                       PAGE_TYPE_BRANCH,
                                       &bytes);
   if (SUCCESS(dst->status)) {
      dst->branch_bytes[height] += bytes;
   }
}

MIGHT_WAIT static void
accumulate_space_use_bundle(const bundle    *bndl,
                            trunk_context   *context,
                            space_use_stats *dst,
                            uint64           height)
{
   if (!SUCCESS(dst->status)) {
      return;
   }
   if (!routing_filters_equal(&bndl->maplet, &NULL_ROUTING_FILTER)) {
      uint64 bytes;
      dst->status =
         routing_filter_space_use_bytes(context->cc, &bndl->maplet, &bytes);
      if (!SUCCESS(dst->status)) {
         return;
      }
      dst->maplet_bytes[height] += bytes;
   }
   VECTOR_APPLY_TO_ELTS(
      &bndl->branches, accumulate_space_use_branch, context, dst, height);
}


MIGHT_WAIT static platform_status
accumulate_space_use_node(trunk_context *context, trunk_node *src, void *arg)
{
   space_use_stats *dst = (space_use_stats *)arg;
   if (src->height >= TRUNK_MAX_HEIGHT) {
      platform_error_log("accumulate_space_use_node: "
                         "node height exceeds max levels\n");
      return STATUS_LIMIT_EXCEEDED;
   }

   dst->trunk_bytes[src->height] += cache_extent_size(context->cc);

   VECTOR_APPLY_TO_PTRS(&src->pivot_bundles,
                        accumulate_space_use_bundle,
                        context,
                        dst,
                        src->height);
   return dst->status;
}

void
trunk_print_space_use(platform_log_handle *log_handle, trunk_context *context)
{
   /* Measure the space used by the tree */
   space_use_stats space_usage;
   memset(&space_usage, 0, sizeof(space_usage));
   platform_status rc;

   bool32 found_root;
   rc = visit_nodes(
      context, accumulate_space_use_node, &space_usage, &found_root);
   if (!SUCCESS(rc)) {
      platform_error_log("trunk_print_space_use: "
                         "visit_nodes failed: %d\n",
                         rc.r);
      return;
   }
   if (!found_root) {
      platform_log(log_handle, "Trunk space usage: none\n");
      return;
   }

   uint64 height = TRUNK_MAX_HEIGHT;
   while (height > 0 && space_usage.trunk_bytes[height - 1] == 0) {
      height--;
   }

   /* Aggregate into per-level stats */
   uint64 total_bytes_per_level[TRUNK_MAX_HEIGHT];
   memset(total_bytes_per_level, 0, sizeof(total_bytes_per_level));
   array_accumulate_add(height, total_bytes_per_level, space_usage.trunk_bytes);
   array_accumulate_add(
      height, total_bytes_per_level, space_usage.maplet_bytes);
   array_accumulate_add(
      height, total_bytes_per_level, space_usage.branch_bytes);

   /* Aggregate into per-type stats */
   uint64 total_trunk_bytes  = array_sum(height, space_usage.trunk_bytes);
   uint64 total_maplet_bytes = array_sum(height, space_usage.maplet_bytes);
   uint64 total_branch_bytes = array_sum(height, space_usage.branch_bytes);

   /* Le grand total */
   uint64 total_bytes =
      total_trunk_bytes + total_maplet_bytes + total_branch_bytes;


   platform_log(log_handle,
                "Space use: trunk %lu bytes, maplet %lu bytes, "
                "branch %lu bytes, total %lu bytes\n",
                total_trunk_bytes,
                total_maplet_bytes,
                total_branch_bytes,
                total_bytes);

   const uint64 height_array[TRUNK_MAX_HEIGHT] = {
      0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
   column space_use_columns[] = {
      COLUMN("height", height_array),
      COLUMN("trunk bytes", space_usage.trunk_bytes),
      COLUMN("maplet bytes", space_usage.maplet_bytes),
      COLUMN("branch bytes", space_usage.branch_bytes),
      COLUMN("total bytes", total_bytes_per_level),
   };
   print_column_table(
      log_handle, ARRAY_SIZE(space_use_columns), space_use_columns, height);
}

void
trunk_reset_stats(trunk_context *context)
{
   if (context->stats) {
      memset(context->stats, 0, sizeof(trunk_stats) * STATS_STRIPES);
   }
}
