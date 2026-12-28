// Copyright 2021-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * btree.h --
 *
 *     This file contains the public interfaces for dynamic b-trees/memtables.
 */

#pragma once

#include "platform_hash.h"
#include "platform_log.h"
#include "platform_typed_alloc.h"
#include "async.h"
#include "mini_blob.h"
#include "mini_allocator.h"
#include "iterator.h"
#include "lookup_result.h"
#include "util.h"
#include "wait.h"

/*
 * Max height of the BTree. This is somewhat of an arbitrary limit to size
 * the maximum storage that can be tracked by a BTree. This constant affects
 * the size of the BTree depending on the key-size, fanout etc. For default
 * 4 KiB pages, with an avg row-size of ~512 bytes, we can store roughly
 * 6-7 rows / page; round it off to 8. With max of 8 levels, that's about
 * ( 8 ** 8) * 4KiB of storage ~= 64 GiB. This is expected to be plenty big.
 *
 * This limit is also related to the batching done by the mini-allocator.
 * Finally, this is limited for convenience to allow for static allocation
 * of some nested arrays sized by this value.
 */
#define BTREE_MAX_HEIGHT (8)

/*
 * A branch pointer carries the version of the entire B-tree format and its
 * fixed blob-key prefix length. Version 4 stores contiguous counters after
 * each index key, with an entry flag selecting 32-bit or 64-bit fields.
 */
#define BTREE_BRANCH_FORMAT_VERSION   (6)
#define BTREE_DEFAULT_KEY_PREFIX_SIZE UINT64_C(256)

typedef struct ONDISK btree_format {
   uint16 version;
   uint16 key_prefix_size;
} btree_format;

#define BTREE_DEFAULT_FORMAT                                                   \
   ((btree_format){BTREE_BRANCH_FORMAT_VERSION, BTREE_DEFAULT_KEY_PREFIX_SIZE})

/*
 * Mini-allocator uses separate batches for each height of the BTree.
 * Therefore, the max # of mini-batches that the mini-allocator can track
 * is limited by the max height of the BTree.
 */
#define BTREE_NUM_MINI_BATCHES (NUM_BLOB_BATCHES + BTREE_MAX_HEIGHT)
_Static_assert(BTREE_NUM_MINI_BATCHES <= MINI_MAX_BATCHES,
               "mini allocator needs room for blob and btree batches");

/*
 * Acceptable upper-bound on amount of space to waste when deciding whether
 * to do pre-emptive splits. Pre-emptive splitting is when we may split a
 * BTree child node in anticipation that a subsequent split of a grand-child
 * node may cause this child node to have to split. Pre-emptive splitting
 * requires that we leave enough free space in each child node for at least
 * one key + one pivot data. In such cases, we are willing to 'waste' this
 * much of space on the child node when splitting it.
 *
 * In other words, this limit anticpates that a split of a grand-child node
 * may result in an insertion of a key of this size to the child node. We,
 * therefore, may pre-emptively split the child to provision for this much of
 * available space to absorb inserts from the split of a grand-child.
 *
 * (This limit is indirectly 'disk-resident' as it affects the node's layout.)
 */

/*
 * Size of messages are limited so that a single split will always enable an
 * index insertion to succeed.
 */
#define MAX_INLINE_MESSAGE_SIZE(page_size) (35 * (page_size) / 100) // Bytes

/*
 * Used in-memory to allocate scratch buffer space for BTree splits &
 * defragmentation.
 */
#define MAX_PAGE_SIZE (1ULL << 16) // Bytes

/*
 *----------------------------------------------------------------------
 * Dynamic btree --
 *
 *       Each node in the btree is initially referred to with a
 * btree_node. This object abstracts away the packing of nodes
 * into pages. Afterwards, the node can be directly manipulated via the
 * btree_hdr.
 *----------------------------------------------------------------------
 */
typedef struct btree_config {
   cache_config    *cache_cfg;
   data_config     *data_cfg;
   uint64           page_size;
   uint64           extent_size;
   mini_blob_config blob_cfg;
   uint64           blob_key_prefix_size;
   cache *cc; /* Per-operation copy: used only for stored blob keys. */
} btree_config;

static inline btree_format
btree_config_format(const btree_config *cfg)
{
   return (btree_format){
      .version = BTREE_BRANCH_FORMAT_VERSION,
      .key_prefix_size =
         cfg->data_cfg->key_compare_is_lexical ? cfg->blob_key_prefix_size : 0,
   };
}

platform_status
btree_config_validate(const btree_config *cfg);

typedef struct ONDISK btree_hdr btree_hdr;

typedef struct btree_node {
   uint64      addr;
   page_handle page;
   btree_hdr  *hdr;
} btree_node;

typedef struct {
   char scratch_node[1]; // Actual size is btree_scratch_size(cfg)
} scratch_btree_defragment_node;

typedef struct { // Note: not a union
   scratch_btree_defragment_node defragment_node;
} PLATFORM_CACHELINE_ALIGNED btree_scratch;

static inline uint64
btree_scratch_size(const btree_config *cfg)
{
   return cfg->page_size;
}

/*
 * *************************************************************************
 * BTree pivot data: Disk-resident structure
 *
 * Metadata for a pivot of an internal BTree node. Returned from an iterator
 * of height > 0 in order to track amount of data stored in sub-trees, given
 * by stuff like # of key/value pairs, # of bytes stored in the tree.
 *
 * Iterators at (height > 0) return this struct as a value for each pivot.
 * *************************************************************************
 */
/* In-memory counters are always 64-bit. The on-disk representation uses three
 * contiguous 32-bit or 64-bit fields; see btree_private.h. */
typedef struct btree_pivot_stats {
   uint64 num_kvs;
   uint64 key_bytes;
   uint64 message_bytes;
} btree_pivot_stats;

typedef struct btree_pivot_data {
   uint64            child_addr;
   btree_pivot_stats stats;
} btree_pivot_data;

/*
 * Drives extent prefetching for a btree_iterator in either direction. Reads
 * extent addresses ahead of (or behind) the iterator from the branch's
 * mini_allocator (via a mini_meta_cursor, exploiting that extents within a
 * batch are in key order) and issues cache_prefetch for them, keeping up to
 * ~depth leaf extents of IO in flight. Internal-node extents are skipped; blob
 * extents are prefetched (for height-0 scans).
 *
 * Priming is non-blocking: the cursor's meta page is fetched lazily (PRIMING
 * state) so the iterator's async init never waits on it and the first tuple is
 * not delayed. The leaf header's extent links are used for prefetching until
 * the cursor becomes ACTIVE.
 *
 * Depth ramps up (slow-start) from BTREE_PREFETCH_RAMP_MIN toward `lookahead`
 * as the scan proves long, so short scans don't waste bandwidth reading far
 * ahead. On a direction change the ramp resets so both forward and backward
 * scans get the same slow-start treatment.
 */
typedef enum btree_prefetch_state {
   BTREE_PREFETCH_DISABLED = 0, // deep prefetch inactive
   BTREE_PREFETCH_PRIMING,      // meta-page IO kicked off; not yet positioned
   BTREE_PREFETCH_ACTIVE,       // positioned; issuing deep prefetches
} btree_prefetch_state;

// Initial (and minimum) ramp-up depth; depth doubles toward `lookahead`.
#define BTREE_PREFETCH_RAMP_MIN (1)

typedef struct btree_prefetch_cursor {
   btree_prefetch_state state;
   bool32 started;          // read-ahead has started in going_forward direction
   bool32 at_end;           // prefetched through the last in-range extent
   bool32 going_forward;    // current scan direction; reset resets ramp
   uint32 lookahead;        // K: max leaf extents in flight (the cap)
   uint32 depth;            // current ramp-up depth (<= lookahead)
   uint64 leaf_batch;       // mini batch of this iterator's level
   bool32 prefetch_blobs;   // also prefetch blob extents (height 0)
   uint64 prefetched_ahead; // leaf extents prefetched, not yet consumed
   mini_meta_cursor meta_cursor;
} btree_prefetch_cursor;

/*
 * A BTree iterator:
 */
typedef struct btree_iterator {
   iterator            super;
   cache              *cc;
   const btree_config *cfg;
   btree_config        local_cfg;
   uint32              height;
   page_type           page_type;
   // Active memtable iterators copy nodes here and release page locks.
   bool32     copy_nodes;
   comparison min_key_comparison;
   key        min_key;
   comparison max_key_comparison;
   key        max_key;

   uint64     root_addr;
   btree_node curr;
   char      *node_copy;
   int64      idx;
   int64      curr_min_idx;
   // Copies: end_addr is zero until this copy terminates the range, then it is
   // curr.addr with a valid local end_idx. For non-copies, every successful
   // positioning operation prepares end_idx before returning whenever the
   // current page is end_addr.
   uint64          end_addr;
   int64           end_idx;
   bool32          end_idx_valid;
   platform_status validation_status;
   // Entry checked by the last successful positioning operation. Branch-tree
   // curr() reuses it so it does not decode the offset table again.
   const void *validated_entry;
   // Owned scratch space, allocated only after encountering a compressed leaf.
   struct btree_iterator_prefix_state *prefix_state;

   btree_prefetch_cursor prefetch;
   btree_pivot_data      pivot_data;
} btree_iterator;

typedef struct btree_pack_req {
   // inputs to the pack
   cache              *cc;
   const btree_config *cfg;
   btree_config        local_cfg;
   iterator           *itor; // the itor which is being packed
   uint64              max_tuples;
   unsigned int        seed; // seed used for calculating filter_hash
   uint32 *fingerprint_arr;  // IN/OUT: hashes of the keys in the tree

   // internal data
   uint16            height;
   btree_node        edge[BTREE_MAX_HEIGHT][MAX_PAGES_PER_EXTENT];
   btree_pivot_stats edge_stats[BTREE_MAX_HEIGHT][MAX_PAGES_PER_EXTENT];
   uint32            num_edges[BTREE_MAX_HEIGHT];
   bool32            level_has_nodes[BTREE_MAX_HEIGHT];
   uint64            next_page_no[BTREE_MAX_HEIGHT];
   merge_accumulator blob_buffer;
   key_buffer        key_blob_buffer;
   bool32            leaf_has_blob_key; // Current packing leaf only.

   mini_allocator mini;

   // output of the compaction
   btree_format format;
   uint64       root_addr;  // root address of the output tree
   uint64       num_tuples; // no. of tuples in the output tree
   uint64       key_bytes;  // total size of keys in tuples of the output tree
   uint64 message_bytes;    // total size of msgs in tuples of the output tree
} btree_pack_req;

typedef platform_status (*btree_insert_callback_fn)(void *arg);

typedef struct btree_insert_results {
   lookup_result *old_result_buffer; // optional, not owned
   uint64         leaf_generation;
   /*
    * Optional callback invoked exactly once while the final target leaf is
    * write-locked, immediately before the guaranteed logical incorporation.
    * An error abandons the insertion before its logical effect is visible.
    */
   btree_insert_callback_fn callback;
   void                    *callback_arg;
} btree_insert_results;

static inline void
btree_insert_results_init(btree_insert_results *results,
                          lookup_result        *old_result_buffer)
{
   results->old_result_buffer = old_result_buffer;
   results->leaf_generation   = 0;
   results->callback          = NULL;
   results->callback_arg      = NULL;
}

static inline void
btree_insert_results_set_callback(btree_insert_results    *results,
                                  btree_insert_callback_fn callback,
                                  void                    *callback_arg)
{
   results->callback     = callback;
   results->callback_arg = callback_arg;
}

static inline void
btree_insert_results_deinit(btree_insert_results *results)
{
   results->old_result_buffer = NULL;
   results->leaf_generation   = 0;
   results->callback          = NULL;
   results->callback_arg      = NULL;
}

MIGHT_WAIT platform_status
btree_insert(cache                *cc,        // IN
             const btree_config   *cfg,       // IN
             platform_heap_id      heap_id,   // IN
             btree_scratch        *scratch,   // IN
             uint64                root_addr, // IN
             mini_allocator       *mini,      // IN
             key                   tuple_key, // IN
             message               data,      // IN
             btree_insert_results *results);  // IN/OUT

MIGHT_WAIT platform_status
btree_create(cache              *cc,
             const btree_config *cfg,
             mini_allocator     *mini,
             page_type           type,
             uint64             *root_addr);

/* Validate persisted roots before acquiring references. Query entry points
 * also validate before reading pages. Refcount operations below require a
 * validated root or one freshly created by this module. */
platform_status
btree_validate_root(uint64 root_addr, btree_format format, page_type type);

MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
btree_inc_ref(cache *cc, const btree_config *cfg, uint64 root_addr);

MIGHT_WAIT bool32
btree_dec_ref(cache              *cc,
              const btree_config *cfg,
              uint64              root_addr,
              page_type           type);

MIGHT_WAIT platform_status
btree_get_root_height(cache              *cc,
                      const btree_config *cfg,
                      uint64              root_addr,
                      btree_format        format,
                      page_type           type,
                      uint32             *height);

/*
 * Rebuild the allocator references this branch holds after a crash.  The
 * recovery counterpart of btree_inc_ref(); see mini_recover_references().
 */
MIGHT_WAIT platform_status
btree_recover_allocations(cache              *cc,
                          const btree_config *cfg,
                          uint64              root_addr,
                          btree_format        format,
                          page_type           type);

void
btree_node_unget(cache *cc, const btree_config *cfg, btree_node *node);

MIGHT_WAIT platform_status
btree_lookup(cache         *cc,
             btree_config  *cfg,
             uint64         root_addr,
             btree_format   format,
             page_type      type,
             key            target,
             lookup_result *result);

static inline bool32
btree_found(const lookup_result *result)
{
   return lookup_result_found(result);
}

MIGHT_WAIT platform_status
btree_lookup_and_merge(cache              *cc,
                       const btree_config *cfg,
                       uint64              root_addr,
                       btree_format        format,
                       page_type           type,
                       const key          *target,
                       lookup_result      *result,
                       bool32             *local_found);

/* Traversal has consumed the cache result before the leaf tuple is decoded.
 * Keep node ownership outside this union until the tuple has been merged. */
typedef union btree_lookup_scratch {
   page_get_async_state_buffer cache_get_state;
   struct {
      key     found_key;
      message msg;
   };
} btree_lookup_scratch;

// clang-format off
DEFINE_ASYNC_STATE(btree_lookup_async_state, 3,
   param, cache *,                      cc,
   param, const btree_config *,         cfg,
   param, uint64,                       root_addr,
   param, btree_format,                 format,
   param, page_type,                    type,
   param, key,                          target,
   param, lookup_result *,              result,
   param, async_callback_fn,            callback,
   param, void *,                       callback_arg,
   local, platform_status,              __async_result,
   local, btree_config,                 local_cfg,
   local, uint16,                       stop_at_height,
   local, btree_pivot_stats *,          stats,
   local, bool32,                       get_node,
   local, btree_node,                   node,
   local, btree_node,                   child_node,
   local, uint32,                       h,
   local, btree_lookup_scratch,         work)
// clang-format on

static inline void
btree_lookup_and_merge_async_state_init(btree_lookup_async_state *state,
                                        cache                    *cc,
                                        const btree_config       *cfg,
                                        uint64                    root_addr,
                                        btree_format              format,
                                        page_type                 type,
                                        key                       target,
                                        lookup_result            *result,
                                        async_callback_fn         callback,
                                        void                     *callback_arg)
{
   btree_lookup_async_state_init(state,
                                 cc,
                                 cfg,
                                 root_addr,
                                 format,
                                 type,
                                 target,
                                 result,
                                 callback,
                                 callback_arg);
}

MIGHT_WAIT async_status
btree_lookup_and_merge_async(btree_lookup_async_state *state);

MIGHT_WAIT async_status
btree_lookup_async(btree_lookup_async_state *state);

/*
 * prefetch_lookahead is measured in leaf extents. 0 disables prefetch, 1
 * prefetches at most the next extent, and values >= 2 enable deep extent
 * prefetch.
 */
typedef struct btree_iterator_init_options {
   // Range and start position. Default: the whole tree, scanned forward.
   key_lower_limit    lower_limit;
   key_upper_limit    upper_limit;
   key_start_position start_position;
   bool32             copy_nodes;         // default: FALSE
   uint32             height;             // default: 0
   uint32             prefetch_lookahead; // default: 0 (disabled)
} btree_iterator_init_options;

MIGHT_WAIT platform_status
btree_iterator_init(cache                             *cc,
                    const btree_config                *cfg,
                    btree_iterator                    *itor,
                    uint64                             root_addr,
                    btree_format                       format,
                    page_type                          page_type,
                    const btree_iterator_init_options *options);

// clang-format off
DEFINE_ASYNC_STATE(btree_iterator_async_state, 6,
   param, cache *,                      cc,
   param, const btree_config *,         cfg,
   param, btree_iterator *,             itor,
   param, uint64,                       root_addr,
   param, btree_format,                 format,
   param, page_type,                    type,
   param, comparison,                   min_key_comparison,
   param, key,                          min_key,
   param, comparison,                   max_key_comparison,
   param, key,                          max_key,
   param, comparison,                   start_type,
   param, key,                          start_key,
   param, bool32,                       copy_nodes,
   param, uint32,                       height,
   param, uint32,                       prefetch_lookahead,
   param, async_callback_fn,            callback,
   param, void *,                       callback_arg,
   local, platform_status,              __async_result,
   local, btree_lookup_async_state,     lookup_state,
   local, page_get_async_state_buffer,  cache_get_state,
   local, btree_node,                   live_curr,
   local, key,                          target,
   local, comparison,                   position_rule,
   local, bool32,                       found,
   local, int64,                        tmp,
   local, uint64,                       curr_addr,
   local, uint64,                       last_addr,
   local, uint64,                       old_end_addr,
   local, uint64,                       next_addr,
   local, uint64,                       prev_addr,
   local, uint64,                       expected_page_no,
   local, key,                          last_key)
// clang-format on

MIGHT_WAIT async_status
btree_iterator_init_async(btree_iterator_async_state *state);

platform_status
btree_iterator_init_async_result(btree_iterator_async_state *state);

void
btree_iterator_deinit(btree_iterator *itor);

typedef struct btree_pack_req_init_options {
   unsigned int seed;                 // default: 0
   bool32       collect_fingerprints; // default: FALSE
} btree_pack_req_init_options;

// Usage: btree_pack_req_init(req, cc, cfg, itor, max_tuples, hid,
//                            .seed = seed, .collect_fingerprints = TRUE);
// The options are optional.
#define btree_pack_req_init(req, cc, cfg, itor, max_tuples, hid, ...)          \
   btree_pack_req_init_full((req),                                             \
                            (cc),                                              \
                            (cfg),                                             \
                            (itor),                                            \
                            (max_tuples),                                      \
                            (hid),                                             \
                            &(const btree_pack_req_init_options){__VA_ARGS__})

static inline platform_status
btree_pack_req_init_full(btree_pack_req                    *req,
                         cache                             *cc,
                         const btree_config                *cfg,
                         iterator                          *itor,
                         uint64                             max_tuples,
                         platform_heap_id                   hid,
                         const btree_pack_req_init_options *options)
{
   unsigned int    seed = options->seed;
   platform_status rc   = btree_config_validate(cfg);
   if (!SUCCESS(rc)) {
      return rc;
   }
   bool32 collect_fingerprints = options->collect_fingerprints;
   memset(req, 0, sizeof(*req));
   req->cc           = cc;
   req->local_cfg    = *cfg;
   req->local_cfg.cc = cc;
   req->local_cfg.blob_key_prefix_size =
      btree_config_format(cfg).key_prefix_size;
   req->cfg        = &req->local_cfg;
   req->itor       = itor;
   req->max_tuples = max_tuples;
   req->seed       = seed;
   req->format     = btree_config_format(cfg);
   merge_accumulator_init(&req->blob_buffer, hid);
   key_buffer_init(&req->key_blob_buffer, hid);
   if (collect_fingerprints && cfg->data_cfg->key_hash != NULL
       && max_tuples > 0)
   {
      req->fingerprint_arr =
         TYPED_ARRAY_ZALLOC(hid, req->fingerprint_arr, max_tuples);
      if (!req->fingerprint_arr) {
         platform_error_log("btree_pack_req_init: failed to allocate "
                            "fingerprint array for %lu tuples\n",
                            max_tuples);
         return STATUS_NO_MEMORY;
      }
   }
   return STATUS_OK;
}

static inline void
btree_pack_req_deinit(btree_pack_req *req, platform_heap_id hid)
{
   merge_accumulator_deinit(&req->blob_buffer);
   key_buffer_deinit(&req->key_blob_buffer);
   if (req->fingerprint_arr) {
      platform_free(hid, req->fingerprint_arr);
   }
}

MIGHT_WAIT platform_status
btree_pack(btree_pack_req *req);

MIGHT_WAIT platform_status
btree_count_in_range(cache              *cc,
                     const btree_config *cfg,
                     uint64              root_addr,
                     btree_format        format,
                     key                 min_key,
                     key                 max_key,
                     btree_pivot_stats  *stats);

MIGHT_WAIT platform_status
btree_count_in_range_by_iterator(cache             *cc,
                                 btree_config      *cfg,
                                 uint64             root_addr,
                                 btree_format       format,
                                 key                min_key,
                                 key                max_key,
                                 btree_pivot_stats *stats);

MIGHT_WAIT void
btree_print_memtable_tree(platform_log_handle *log_handle,
                          cache               *cc,
                          btree_config        *cfg,
                          uint64               addr);

MIGHT_WAIT void
btree_print_tree(platform_log_handle *log_handle,
                 cache               *cc,
                 btree_config        *cfg,
                 uint64               addr,
                 page_type            type);

MIGHT_WAIT void
btree_print_locked_node(platform_log_handle *log_handle,
                        const btree_config  *cfg,
                        cache               *cc,
                        uint64               addr,
                        btree_hdr           *hdr,
                        page_type            type);

MIGHT_WAIT void
btree_print_node(platform_log_handle *log_handle,
                 cache               *cc,
                 const btree_config  *cfg,
                 btree_node          *node,
                 page_type            type);

MIGHT_WAIT void
btree_print_tree_stats(platform_log_handle *log_handle,
                       cache               *cc,
                       btree_config        *cfg,
                       uint64               addr,
                       page_type            type);

MIGHT_WAIT void
btree_print_lookup(cache        *cc,
                   btree_config *cfg,
                   uint64        root_addr,
                   page_type     type,
                   key           target);

MIGHT_WAIT bool32
btree_verify_tree(cache *cc, btree_config *cfg, uint64 addr, page_type type);

uint64
btree_extent_count(cache *cc, btree_config *cfg, uint64 root_addr);

MIGHT_WAIT platform_status
btree_space_use_bytes(cache              *cc,
                      const btree_config *cfg,
                      uint64              root_addr,
                      page_type           type,
                      uint64             *bytes);

void
btree_config_init(btree_config *btree_cfg,
                  cache_config *cache_cfg,
                  data_config  *data_cfg);

platform_status
btree_key_validate(const btree_config *cfg, key k);

MIGHT_WAIT platform_status
btree_key_materialize(const btree_config *cfg, key k, key_buffer *result);

MIGHT_WAIT platform_status
btree_key_encode(const btree_config *cfg,
                 mini_allocator     *mini,
                 key                 logical,
                 key_buffer         *result);

MIGHT_WAIT platform_status
btree_blob_key_compare(const btree_config *cfg, key a, key b, int *cmp);

/* Keep ordinary comparisons in the caller; only blob keys need fallible I/O. */
MIGHT_WAIT static inline platform_status
btree_key_compare_checked(const btree_config *cfg, key a, key b, int *cmp)
{
   if (!a.is_blob && !b.is_blob) {
      *cmp = data_key_compare(cfg->data_cfg, a, b);
      return STATUS_OK;
   }
   return btree_blob_key_compare(cfg, a, b, cmp);
}

// robj: I propose making all the following functions private to
// btree.c

MIGHT_WAIT static inline int
btree_key_compare(const btree_config *cfg, key key1, key key2)
{
   int             cmp;
   platform_status rc = btree_key_compare_checked(cfg, key1, key2, &cmp);
   platform_assert_status_ok(rc);
   return cmp;
}

static inline void
btree_key_to_string(btree_config *cfg, key k, char str[static 128])
{
   return data_key_to_string(cfg->data_cfg, k, str, 128);
}

MIGHT_WAIT static inline void
btree_message_to_string(btree_config *cfg, message data, char str[static 128])
{
   return data_message_to_string(cfg->data_cfg, data, str, 128);
}
