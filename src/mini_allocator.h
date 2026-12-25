// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * mini_allocator.h --
 *
 *     This file contains the abstract interface for an allocator which
 *     allocates individual pages from extents.
 *
 *     The purpose of the mini allocator is to allocate pages from extents
 *     and to maintain a list of allocated extents for future bulk operations,
 *     such as reference counting and deallocation. A single mini allocator can
 *     manage batches with different page types; the metadata records each
 *     extent's page type so bulk operations can deallocate mixed trees/blobs.
 *     Blob roots use the same entry stream, with their pointer depth encoded
 *     alongside the page type. The blob module reclaims their descendants.
 */

#pragma once

#include "allocator.h"
#include "cache.h"
#include "blob.h"
#include "wait.h"

/*
 * Mini-allocator breaks extents into pages. The pages are fed out of separate
 * batches, so that pages from each batch are contiguous within extents. This
 * facilitates, for example, packing successive BTree leaves contiguously into
 * extents. This batch-size is somewhat of an artificial limit to manage this
 * contiguity.
 */
#define MINI_MAX_BATCHES              16
#define MINI_ALLOCATOR_FORMAT_VERSION (3)

/*
 * mini_allocator: Mini-allocator context.
 */
typedef struct mini_allocator {
   allocator      *al;
   cache          *cc;
   bool32          pinned;
   uint64          meta_head;
   volatile uint64 meta_tail;
   page_type       meta_type;
   page_type       types[MINI_MAX_BATCHES];

   // Allocation/attachment charges since initialization, including reserves.
   // Repeated attachments count separately for memtable admission accounting.
   uint64          num_extents;
   uint64          num_batches;
   volatile uint64 next_addr[MINI_MAX_BATCHES];
   uint64          saved_next_addr[MINI_MAX_BATCHES];
   uint64          next_extent[MINI_MAX_BATCHES];
   // For each batch, the meta page that holds the entry for the extent the
   // batch is currently allocating from. Lets a caller (e.g. the btree) record,
   // in each page it allocates, where that page's extent is listed in the meta
   // stream, so a prefetch cursor can start there without scanning from
   // meta_head. See mini_current_extent_meta_page().
   uint64 cur_extent_meta_page[MINI_MAX_BATCHES];
} mini_allocator;

/* A new mini allocator (meta_tail == 0) adopts the caller's fresh metadata
 * extent allocation as its first external reference. On initialization failure
 * the caller still owns that allocation and must discard/free it. Finalizing
 * with mini_release() drops unused reserves, not this external reference;
 * mini_dec_ref() consumes it once the owner is finished. */
MIGHT_WAIT platform_status
mini_init(mini_allocator *mini,
          cache          *cc,
          uint64          meta_head,
          uint64          meta_tail,
          uint64          num_batches,
          page_type       type,
          uint64         *next_addr);

MIGHT_WAIT platform_status
mini_init_with_types(mini_allocator  *mini,
                     cache           *cc,
                     uint64           meta_head,
                     uint64           meta_tail,
                     uint64           num_batches,
                     page_type        meta_type,
                     const page_type *types,
                     uint64          *next_addr);
MIGHT_WAIT void
mini_release(mini_allocator *mini);

MIGHT_WAIT platform_status
mini_alloc_bytes(mini_allocator *mini,
                 uint64          batch,
                 uint64          num_bytes,
                 uint64          alignment,
                 uint64          boundary,
                 uint64          addrs[2],
                 uint64         *next_extent);

void
mini_alloc_bytes_finish(mini_allocator *mini, uint64 batch);

MIGHT_WAIT platform_status
mini_alloc_page(mini_allocator *mini,
                uint64          batch,
                uint64         *addr,
                uint64         *next_extent);

MIGHT_WAIT platform_status
mini_alloc_extent(mini_allocator *mini,
                  uint64          batch,
                  uint64         *addr,
                  uint64         *next_extent);

MIGHT_WAIT platform_status
mini_attach_extent(mini_allocator *mini, uint64 batch, uint64 addr);

/* Transfer one already-owned blob subtree reference to this container.
 * Failure leaves ownership with the caller. Charges all referenced extents,
 * including shared descendants, without walking the subtree. The caller
 * supplies the charge from the descriptor via blob_root_num_extents(). */
MIGHT_WAIT platform_status
mini_adopt_blob_ref(mini_allocator *mini,
                    uint64          batch,
                    blob_ref        ref,
                    uint64          num_extents);

uint64
mini_next_addr(mini_allocator *mini, uint64 batch);

MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
mini_inc_ref(cache *cc, uint64 meta_head);
MIGHT_WAIT refcount
mini_dec_ref(cache *cc, uint64 meta_head, page_type type);

void
mini_block_dec_ref(cache *cc, uint64 meta_head);

void
mini_unblock_dec_ref(cache *cc, uint64 meta_head);

MIGHT_WAIT void
mini_prefetch(cache *cc, page_type type, uint64 meta_head);

/*
 * mini_recover_references --
 *
 *     Record one logical reference to this mini allocator during a crash-
 *     recovery rebuild, enumerating its extents first if nothing had reached
 *     it yet.  The recovery counterpart of mini_inc_ref().
 *
 *     The refcount map under construction doubles as the set of mini
 *     allocators already enumerated, which is what saves callers from keeping
 *     a visited set of their own: a free metadata extent means this is the
 *     first reference and the interior is still unknown, so
 *     mini_recover_allocations() runs; a referenced one means some earlier
 *     caller already enumerated it and all this adds is multiplicity.
 *     Sharing is expected -- one branch commonly lives in many trunk nodes.
 *
 *     The multiplicity it produces matches normal operation, because a logical
 *     reference is exactly one allocator reference on the extent holding the
 *     metadata head, as mini_inc_ref() shows. Enumerating the metadata head
 *     establishes AL_ONE_REF and accounts for the first holder, exactly as
 *     mini_init() adopts the caller's fresh allocation. Later holders add one
 *     reference each without enumerating the interior again.
 */
MIGHT_WAIT platform_status
mini_recover_references(cache *cc, uint64 meta_head, page_type type);

/*
 * mini_meta_cursor: a non-blocking cursor over the extent entries of a
 * finalized mini_allocator. Entries from all batches, including blob roots,
 * are interleaved in recording order; the caller can filter by batch/type.
 * Blob descendants are not separate entries. The btree iterator uses this to
 * read extent addresses ahead of or behind itself for prefetching.
 *
 * The cursor holds a read reference on the meta page it is currently reading;
 * call mini_meta_cursor_deinit() to release it. The cursor is non-blocking: it
 * reads meta pages with a non-blocking cache_get() and, on a miss, issues a
 * single-page prefetch and reports MINI_META_CURSOR_WOULD_BLOCK so the caller
 * can do other work and retry later (the meta page lands shortly).
 */
typedef struct mini_meta_cursor {
   cache      *cc;
   page_type   meta_type;
   page_handle meta_page;    // currently held meta page, or zero
   uint64      meta_addr;    // addr of meta_page, or the next page to load
   uint64      meta_page_no; // ordinal of meta_page in the metadata stream
   uint64      entry_idx;    // index of the current entry on meta_page
   uint64      num_entries;  // number of entries on meta_page
} mini_meta_cursor;

// Result of a non-blocking cursor operation.
typedef enum mini_meta_cursor_status {
   MINI_META_CURSOR_ENTRY,       // cursor is positioned on an entry
   MINI_META_CURSOR_END,         // stream exhausted
   MINI_META_CURSOR_WOULD_BLOCK, // needed meta page not resident (prefetch
                                 // issued)
   MINI_META_CURSOR_INVALID,     // malformed metadata page or chain
} mini_meta_cursor_status;

// Initialize cursor on target_extent_addr, which must be listed on meta_addr.
// Non-blocking: returns MINI_META_CURSOR_WOULD_BLOCK (and issues a prefetch for
// it) if meta_addr is not yet resident. On MINI_META_CURSOR_ENTRY, curr is
// valid. Asserts if target_extent_addr is not listed on meta_addr.
MIGHT_WAIT mini_meta_cursor_status
mini_meta_cursor_init(mini_meta_cursor *cursor,
                      cache            *cc,
                      page_type         meta_type,
                      uint64            meta_addr,
                      uint64            target_extent_addr);

void
mini_meta_cursor_deinit(mini_meta_cursor *cursor);

// Get the current extent entry, including blob roots in recording order.
// type and height are optional. Height is zero for non-blob and data extents.
// Requires a successful init, next, or prev.
void
mini_meta_cursor_curr(mini_meta_cursor *cursor,
                      uint64           *extent_addr,
                      uint64           *batch,
                      page_type        *type,
                      uint64           *height);

// Move to the next extent entry in allocation order. Non-blocking: returns
// MINI_META_CURSOR_WOULD_BLOCK (and issues a prefetch for it) if the next meta
// page is not yet resident. END and WOULD_BLOCK leave curr unchanged.
MIGHT_WAIT mini_meta_cursor_status
mini_meta_cursor_next(mini_meta_cursor *cursor);

// Move to the previous extent entry in allocation order. Non-blocking: returns
// MINI_META_CURSOR_WOULD_BLOCK (and issues a prefetch for it) if the previous
// meta page is not yet resident. END and WOULD_BLOCK leave curr unchanged.
MIGHT_WAIT mini_meta_cursor_status
mini_meta_cursor_prev(mini_meta_cursor *cursor);

/* Return total bytes allocated by the mini_allocator, including space used by
 * the mini_allocator itself.*/
MIGHT_WAIT platform_status
mini_space_use_bytes(cache    *cc,
                     uint64    meta_head,
                     page_type type,
                     uint64   *bytes);

MIGHT_WAIT void
mini_print(cache *cc, uint64 meta_head, page_type type);

static inline uint64
mini_meta_tail(mini_allocator *mini)
{
   return __atomic_load_n(&mini->meta_tail, __ATOMIC_ACQUIRE);
}

/*
 * Address of the meta page holding the extent entry for the extent that batch
 * is currently allocating from. Valid immediately after an allocation from
 * batch (e.g. mini_alloc_page), for the thread that performed it.
 */
static inline uint64
mini_current_extent_meta_page(mini_allocator *mini, uint64 batch)
{
   platform_assert(mini != NULL);
   platform_assert(batch < mini->num_batches);
   platform_assert(mini->cur_extent_meta_page[batch] != 0);

   return mini->cur_extent_meta_page[batch];
}


static inline uint64
mini_num_extents(mini_allocator *mini)
{
   return __atomic_load_n(&mini->num_extents, __ATOMIC_RELAXED);
}
