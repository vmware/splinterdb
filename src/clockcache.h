// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * clockcache.h --
 *
 *     This file contains interface for a concurrent clock cache.
 */

#pragma once

#include "platform_buffer.h"
#include "platform_spinlock.h"
#include "platform_threads.h"
#include "allocator.h"
#include "cache.h"
#include "platform_io.h"
#include "stats.h"

// #define ADDR_TRACING
#define TRACE_KEY   (UINT64_MAX - 1)
#define TRACE_ENTRY (UINT32_MAX - 1)

// #define RECORD_ACQUISITION_STACKS

/* how distributed the rw locks are */
#define CC_RC_WIDTH 4

/* Independent of the reader stripes. Any number of callers can share a
 * preferred batch, so this only controls contention and locality. */
#ifndef CC_FREE_HAND_STRIPES
#   define CC_FREE_HAND_STRIPES 64
#endif
_Static_assert(CC_FREE_HAND_STRIPES > 0, "need at least one free hand");

/*
 * Configuration struct to setup the clock cache sub-system.
 */
typedef struct clockcache_config {
   cache_config super;
   uint64       page_size;
   uint64       extent_size;
   uint64       capacity;
   bool32       use_stats;
   char         logfile[MAX_STRING_LENGTH];

   // computed
   uint64 log_page_size;
   uint32 page_capacity;
   uint64 batch_capacity;
   uint64 pages_per_extent;
   uint64 keys_per_page;
   uint64 keys_per_extent;
} clockcache_config;

typedef struct clockcache       clockcache;
typedef struct clockcache_disk  clockcache_disk;
typedef struct clockcache_entry clockcache_entry;
typedef struct async_io_state   async_io_state;

#ifdef RECORD_ACQUISITION_STACKS

// Provide a small number of backtrace history records.
#   define NUM_HISTORY_RECORDS 32

typedef struct history_record {
   uint32 status;
   uint64 refcount;
   void  *backtrace[NUM_HISTORY_RECORDS];
} history_record;
#endif // RECORD_ACQUISITION_STACKS


typedef uint32 entry_status; // Saved in clockcache_entry->status

/*
 *-----------------------------------------------------------------------------
 * clockcache_entry --
 *
 *     The meta data entry in the cache. Each entry has the underlying
 *     shared cache_page identity together with some flags.
 *-----------------------------------------------------------------------------
 */
struct clockcache_entry {
   cache_page page;
   // Accessed atomically; see clockcache_get_status() and the flag helpers.
   volatile entry_status status;
   /* Published before CC_LOADING is cleared; protected by the read reference.
    */
   platform_status read_status;
   // Generation in which this page's current dirty interval began; 0 when the
   // page is clean or free. A writeback_dirty() drains every entry whose
   // generation is at or below the cut it took (see
   // clockcache_writeback_dirty).
   // Accessed with __atomic builtins and ordered by status transitions.
   volatile uint64  dirty_generation;
   page_type        type;
   uint32           map_next; // See clockcache_map_overflow
   async_wait_queue waiters;
#ifdef RECORD_ACQUISITION_STACKS
   int            next_history_record;
   history_record history[NUM_HISTORY_RECORDS];
#endif
};

#ifndef RECORD_ACQUISITION_STACKS
_Static_assert(sizeof(clockcache_entry) == PLATFORM_CACHELINE_SIZE,
               "cache entry must fit in one cache line");
#endif

// Allocators acquire and release this flag for every slot allocation. Keep
// flags for independent batches on separate cache lines.
typedef struct {
   bool32 busy;
} PLATFORM_CACHELINE_ALIGNED clockcache_batch;

_Static_assert(sizeof(clockcache_batch) == PLATFORM_CACHELINE_SIZE,
               "clockcache_batch must occupy one cache line");

/*
 * A cache can hold the pages of several disks. A key stands for a page of one
 * of them. The upper 12 bits are the id of the disk. The others are the address
 * of the page on it, divided by CACHE_KEY_UNIT. See docs/cache-disks.md.
 *
 * No disk has the id 0, so a key never looks like an address, or has the last
 * id, which CC_UNMAPPED_KEY has.
 */
#define CC_DISK_ID_SHIFT (64 - CACHE_LOG_KEY_UNIT)
#define CC_NUM_DISK_IDS  (1U << CACHE_LOG_KEY_UNIT)
#define CC_NO_DISK_ID    0
#define CC_MAX_DISKS     (CC_NUM_DISK_IDS - 2)

/*
 * Each database has a handle like this for its disk. To its users, this is the
 * cache. The addresses which they pass to it are addresses on the disk.
 */
struct clockcache_disk {
   cache       super; // must be first
   clockcache *cc;
   uint64      key_base; // the id of the disk, in the upper bits
   allocator  *al;
   io_handle  *io;
   uint64      max_pinned_bytes;

   cache_stats stats[STATS_STRIPES];
};

/*
 * The table of disks, which is indexed by their ids.
 *
 * Threads which need a free page work with the disks of others: they write back
 * their pages, and process their completed I/O. Meanwhile, they are counted as
 * visitors, so that the disk does not go away.
 */
typedef struct clockcache_disk_slot {
   clockcache_disk *disk; // NULL unless the disk is mounted
   uint32           num_visitors;
   bool32           id_in_use; // also while the disk is being unmounted
} clockcache_disk_slot;

/*
 * The map from keys to entries. See clockcache_map.h.
 */

#define CC_MAP_LOG_EXTENT_PAGES 5
#define CC_MAP_LISTS_PER_LOCK   2

/*
 * The pages whose homes are in one cache line of the map's table, but which
 * did not fit into the table. They are in linked lists, which run through
 * clockcache_entry.map_next.
 */
typedef struct clockcache_map_overflow {
   platform_spinlock lock; // Also serializes insertions of the same page
   uint32            removals;
   uint32            first[CC_MAP_LISTS_PER_LOCK];
} clockcache_map_overflow;

typedef struct clockcache_map {
   // A lookup of a page in its home slot reads only these.
   uint32           *slot;
   clockcache_entry *entry;
   uint64            slot_mask; // num_slots - 1
   uint32            tag_mask;
   uint32            num_entries;
   uint32            top_shift; // 64 - log_num_slots

   uint32                   log_num_slots;
   uint64                   num_slots;
   clockcache_map_overflow *overflow;
   buffer_handle            slot_bh;
   buffer_handle            overflow_bh;
} clockcache_map;

/*
 *----------------------------------------------------------------------
 * clockcache -- A multi-threaded cache using a clock algorithm for eviction
 *
 *      This is not a cache in the sense of cache.h. Each clockcache_disk is.
 *
 *      cc->map maps the key of each page in the cache to an entry_number, which
 *      can be used to access the metadata and data of the page.
 *
 *      Each page in the cache has an entry cc->entry[entry_number] with:
 *         --status: flags, e.g. free, write locked, flushing, etc.
 *         --page: key and pointer to the page data
 *         --type: used for stats
 *
 *      Each page has a distributed ref count, accessed by
 *      clockcache_[get,inc,dec]_ref(cc, entry_number, tid) and stored in
 *      cc->refcount (it is striped to avoid false sharing in certain
 *      workloads)
 *         -- a read lock is obtained by speculatively incrementing the ref
 *         count before checking the write lock bit, so the ref count should
 *         generally be treated as a lower bound.
 *
 *      Each free-hand stripe remembers a preferred batch. Threads sharing
 *      the hint still lock batches while allocating, evicting or cleaning.
 *      Idle threads cannot reserve unused capacity. When a thread doesn't
 *      find a free page in its preferred batch, it obtains a pair
 *      of new batches: one to evict (from cc->evict_hand) and one to clean.
 *      The batch to clean is
 *      cc->cleaner_gap batches ahead of the current evictor head, so that
 *      cleaned pages have time to flush before eviction. Both cleaning and
 *      eviction use cc->batches[].busy to avoid conflicts and contention.
 *----------------------------------------------------------------------
 */
struct clockcache {
   clockcache_config *cfg;

   clockcache_map       map;
   buffer_handle        entry_bh;
   clockcache_entry    *entry;   // Convenience pointer for entry_bh
   buffer_handle        data_bh; // actual memory for pages
   char                *data;    // convenience pointer for bh
   platform_log_handle *logfile;
   platform_heap_id     heap_id;

#if SPLINTER_DEBUG
   // Hooks for deterministic race tests; configure only on a quiescent cache.
   // They get the address of a page, not its key.
   void (*before_candidate_ref)(clockcache *, uint64, uint32, void *);
   void *before_candidate_ref_arg;
   void (*before_prefetch_publish)(clockcache *, uint64, uint32, void *);
   void *before_prefetch_publish_arg;
   void (*after_candidate_ref_attempt)(clockcache *,
                                       uint64,
                                       uint32,
                                       bool32,
                                       void *);
   void *after_candidate_ref_attempt_arg;
   // Between looking up the entry of a page and claiming its writeback
   void (*before_writeback_claim)(clockcache *, uint64, uint32, void *);
   void *before_writeback_claim_arg;
   // Between finding that a page can be evicted and taking a reference on it
   void (*before_eviction_ref)(clockcache *, uint64, uint32, void *);
   void *before_eviction_ref_arg;
#endif

   // Distributed locks (the write bit is in the status uint32 of the entry)
   buffer_handle    rc_bh;
   volatile uint32 *refcount;  // CC_RC_WIDTH stripes of rc_stride counters
   uint64           rc_stride; // page_capacity, rounded up
   buffer_handle    pincount_bh;
   volatile uint32 *pincount; // Convenience pointer for pincount_bh

   // Clock hands and related metadata
   volatile uint32   evict_hand;
   buffer_handle     batch_bh;
   clockcache_batch *batches; // Convenience pointer for batch_bh
   uint64            cleaner_gap;

   // Monotonic generation counter. A writeback_dirty() atomically increments it
   // to take a "cut", then drains every entry stamped with a generation at or
   // below that cut.
   uint64 dirty_generation;

   /*
    * A reserve of async I/O states, so that a writeback can always be issued
    * even when the heap is exhausted -- which matters because writing pages
    * back is how memory pressure gets relieved in the first place. Drawn from
    * only when a heap allocation fails; see clockcache_io_state_acquire().
    * io_state_pool_free is a bitvector, one bit per slot, set when free.
    */
   async_io_state *io_state_pool;
   volatile uint64 io_state_pool_free;

   struct {
      uint32 batch;
   } PLATFORM_CACHELINE_ALIGNED free_hand[CC_FREE_HAND_STRIPES];

   // The lock protects these, except for what other threads read in disks[].
   platform_spinlock    disks_lock;
   uint64               max_pinned_bytes;  // of all disks together
   uint32               highest_disk_no;   // that was ever in use
   uint64               num_forks_at_init; // see clockcache_mount()
   clockcache_disk_slot disks[CC_NUM_DISK_IDS];
};

_Static_assert(CC_RC_WIDTH <= UINT64_MAX / UINT32_MAX,
               "All reader stripes must fit in a 64-bit sum");

/*
 * The index of an entry's counters in pincount, and in each stripe of refcount.
 *
 * It is the entry number with its low CC_RC_BLOCK_BITS bits rotated, which
 * keeps threads that use different pages off each other's cache lines.
 * Consecutive entries are two lines apart, because some CPUs fetch lines in
 * pairs. Entries which share a line are at least 128 entries apart.
 */
#define CC_RC_BLOCK_BITS 12
#define CC_RC_BLOCK_SIZE (1U << CC_RC_BLOCK_BITS)
#define CC_RC_SHIFT      5

_Static_assert((sizeof(uint32) << CC_RC_SHIFT) == 2 * PLATFORM_CACHELINE_SIZE,
               "Consecutive entries must be two cache lines apart");

static inline uint32
clockcache_get_ref_internal(const clockcache *cc, uint32 entry_number)
{
   debug_assert(entry_number < cc->cfg->page_capacity);
   uint32 in_block = entry_number % CC_RC_BLOCK_SIZE;
   return entry_number - in_block + (in_block << CC_RC_SHIFT) % CC_RC_BLOCK_SIZE
          + (in_block >> (CC_RC_BLOCK_BITS - CC_RC_SHIFT));
}

/*
 *-----------------------------------------------------------------------------
 * Function declarations
 *-----------------------------------------------------------------------------
 */

/*
 * Returns STATUS_BAD_PARAM if a cache cannot have this capacity.
 */
platform_status
clockcache_check_capacity(uint64 capacity, uint64 page_size);

void
clockcache_config_init(clockcache_config *cache_config,
                       uint64             page_size,
                       uint64             extent_size,
                       uint64             capacity,
                       const char        *cache_logfile,
                       uint64             use_stats);

MIGHT_WAIT platform_status
clockcache_init(clockcache        *cc,   // OUT
                clockcache_config *cfg,  // IN
                char              *name, // IN
                platform_heap_id   hid,  // IN
                platform_module_id mid); // IN

/*
 * Nobody may use the cache any more. Disks can still be mounted. Then this
 * waits for their I/O, and drops their pages, even if they are dirty. That
 * takes less time than to unmount them first.
 */
MIGHT_WAIT void
clockcache_deinit(clockcache *cc); // IN

/*
 * Returns whether other processes can have the cache, too. They can if it is in
 * shared memory, and a process which has it has forked.
 */
bool32
clockcache_was_forked(const clockcache *cc);

/*
 * Lets the cache hold the pages of a disk, and initializes the handle with
 * which to use them. Others can use the cache at the same time.
 *
 * The users of the disk must never pin more than max_pinned_bytes at a time.
 *
 * Returns STATUS_BAD_PARAM if the cache has other page or extent sizes than the
 * disk. Returns STATUS_LIMIT_EXCEEDED if too many disks are mounted, or if the
 * users of all disks together could pin more than the cache can hold.
 *
 * Several processes can share a cache in shared memory, if the handle, io, and
 * al are there too. Mount all disks before the first fork. After that, this
 * returns STATUS_NOTSUP, because the other processes do not have the file which
 * io has opened.
 */
MIGHT_SPIN platform_status
clockcache_mount(clockcache_disk *disk,    // OUT
                 clockcache      *cc,      // IN
                 io_handle       *io,      // IN
                 allocator       *al,      // IN
                 uint64           max_pinned_bytes); // IN

/*
 * Drops the pages of the disk from the cache, even if they are dirty or pinned.
 * To keep the changes, call cache_flush() first. Others can use the cache at
 * the same time.
 *
 * Nobody may use the disk any more. All references, claims and locks on its
 * pages must be released, and all asynchronous gets must have finished. After
 * this, the cache does not use the handle, io, and al any more. But io can
 * still have resources in each process that has used the cache.
 */
MIGHT_WAIT void
clockcache_unmount(clockcache_disk *disk); // IN

/*
 * Unmap the cache from this process. Other processes can go on using it. This
 * process must have finished its I/O.
 */
void
clockcache_detach(const clockcache *cc); // IN
