// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * shard_log.h --
 *
 *     This file contains the interface for a sharded write-ahead log.
 */

#pragma once

#include "log.h"
#include "platform_threads.h"
#include "platform_hash.h"
#include "cache.h"
#include "iterator.h"
#include "splinterdb/data.h"
#include "mini_blob.h"
#include "mini_allocator.h"
#include "platform_mutex.h"
#include "writeback_set.h"

#define SHARD_LOG_DEFAULT_GROUP_SIZE_PAGES UINT64_C(1024)

/* Validate the version persisted in a log head before accessing its stream. */
platform_status
shard_log_validate_format_version(uint16 format_version);

/*
 * Configuration structure to set up the sharded log sub-system.
 */
typedef struct shard_log_config {
   cache_config    *cache_cfg;
   data_config     *data_cfg;
   uint64           seed;
   uint64           group_size_pages; // UINT64_MAX disables automatic cuts
   mini_blob_config blob_cfg;
} shard_log_config;

typedef enum shard_log_close_mode {
   SHARD_LOG_CLOSE_NONE,   // an ordinary page; the group stays open
   SHARD_LOG_CLOSE_GROUP,  // last page of its group
   SHARD_LOG_CLOSE_STREAM, // last page of its group and of the stream
} shard_log_close_mode;

typedef enum shard_log_buffer_state {
   SHARD_LOG_BUFFER_OPEN,
   SHARD_LOG_BUFFER_INCACHE,
} shard_log_buffer_state;

typedef enum shard_log_group_state {
   SHARD_LOG_GROUP_OPEN,
   SHARD_LOG_GROUP_CLOSING,
   SHARD_LOG_GROUP_PACKED,
   SHARD_LOG_GROUP_TERMINATING,
   SHARD_LOG_GROUP_DURABILITY_PENDING,
} shard_log_group_state;

/*
 * Each writer leases a private staging buffer for its append. The group
 * retains the buffer, including any writeback receipts, until retirement.
 *
 * A writer appends directly to `buf`. Graduation copies the complete image
 * into a freshly allocated log page, so each page is written only once.
 */
typedef struct shard_log_buffer {
   char                  *buf;    // page-sized image under construction
   uint64                 offset; // append cursor within buf
   shard_log_buffer_state state;
   /* Held from cache_alloc() until writeback-set enrollment succeeds. */
   page_handle              incache_page;
   writeback_set            wbset;
   struct shard_log_buffer *next;
} PLATFORM_CACHELINE_ALIGNED shard_log_buffer;

/*
 * A preparation owns one writer until abort or finish. Its cached buffer is
 * valid only while the corresponding ticket is pinned. The spare is private
 * until a cut between prepare and reserve makes a new buffer necessary.
 * A blob write can also need a fresh page during prepare, before reserve.
 */
typedef struct shard_log_writer {
   struct shard_log_writer *next;
   bool32                   busy;
   threadid                 reserved_by;
   uint64                   ticket;
   shard_log_buffer        *buffer;
   shard_log_buffer        *spare;
   shard_log_buffer        *fresh;
} PLATFORM_CACHELINE_ALIGNED shard_log_writer;

typedef struct shard_log_group shard_log_group;

// Only the number of undurable groups is bounded. All writers that hash
// to a stripe may pin the same group concurrently.
#ifndef SHARD_LOG_RING_SIZE
#   define SHARD_LOG_RING_SIZE 1024
#endif
#ifndef SHARD_LOG_REF_STRIPES
#   define SHARD_LOG_REF_STRIPES 32
#endif
_Static_assert(SHARD_LOG_RING_SIZE >= 2, "need an open group and a successor");
_Static_assert(SHARD_LOG_REF_STRIPES > 0, "need a reference stripe");

/* One slot is open. Reserve one more for a blocking caller unless the
 * ring is so small that this would prevent a burst of three cuts. Start
 * pacing in the last eighth of the asynchronous capacity. */
#define SHARD_LOG_ASYNC_LIMIT                                                  \
   (SHARD_LOG_RING_SIZE - 1 - (SHARD_LOG_RING_SIZE > 4))
#define SHARD_LOG_PACE_START (SHARD_LOG_ASYNC_LIMIT - SHARD_LOG_ASYNC_LIMIT / 8)

typedef struct shard_log_ring {
   uint32           refs[SHARD_LOG_REF_STRIPES][SHARD_LOG_RING_SIZE];
   shard_log_group *groups[SHARD_LOG_RING_SIZE];
} PLATFORM_CACHELINE_ALIGNED shard_log_ring;

/* Separate the accepting ID from the contended cut claim. */
typedef struct shard_log_accepting_frontier {
   uint64 id;
} PLATFORM_CACHELINE_ALIGNED shard_log_accepting_frontier;

_Static_assert(sizeof(shard_log_accepting_frontier) == PLATFORM_CACHELINE_SIZE,
               "accepting frontier must occupy exactly one cache line");

typedef struct shard_log_install_claim {
   uint64 state;
} PLATFORM_CACHELINE_ALIGNED shard_log_install_claim;

_Static_assert(sizeof(shard_log_install_claim) == PLATFORM_CACHELINE_SIZE,
               "installation claim must occupy exactly one cache line");

/* The high bit turns the versioned installation claim into a terminal claim. */
#define SHARD_LOG_FIRST_GROUP_ID       1ULL
#define SHARD_LOG_INSTALL_TERMINAL_BIT (1ULL << 63)
#define SHARD_LOG_INSTALL_ID_MASK      (SHARD_LOG_INSTALL_TERMINAL_BIT - 1)

#if SPLINTER_DEBUG
typedef enum shard_log_test_hook_event {
   SHARD_LOG_TEST_RESERVATION_ID_LOADED,
   SHARD_LOG_TEST_RESERVATION_INCREMENTED,
   SHARD_LOG_TEST_GROUP_DRAINED,
   SHARD_LOG_TEST_BEFORE_PUBLISH,
} shard_log_test_hook_event;

typedef void (*shard_log_test_hook_fn)(void                     *arg,
                                       shard_log_test_hook_event event,
                                       uint64                    group_id);
#endif

/*
 * One independently staged and written-back durability group.  A cut closes
 * this object and immediately installs another one for new writers; the slow
 * graduation, writeback wait, and device barrier happen afterward.
 */
struct shard_log_group {
   uint64                id; // on-disk id and durability ticket once installed
   shard_log_group_state state;
   shard_log_close_mode  close;
   /* Next group-local on-disk page number, serialized by mini batch 0. */
   uint64 next_page_no;
   // Atomic estimate for automatic cuts, in staging and blob pages.
   uint64 estimated_pages;
   /* Atomic, set once by the first reservation in this incarnation. */
   bool32 ever_used;
   bool32 emergency; // Is this group from the pool of emergency groups?
   // The final page is always available, including when sealing an empty log.
   // Writers prepend their ordinary buffers to final.next while pinned.
   shard_log_buffer final;

   shard_log_group *next;
   shard_log_group *pool_next;
};

#define SHARD_LOG_NUM_EMERGENCY_GROUPS 2
#define SHARD_LOG_NUM_REUSABLE_GROUPS  2

/*
 * Sharded log context structure.
 */
typedef struct shard_log {
   log_handle        super; // handle to log I/O ops abstraction.
   cache            *cc;
   shard_log_config *cfg;
   platform_heap_id  heap_id;
   mini_allocator    mini;

   /* Immutable state, once the log is inited. */
   uint64    addr;
   uint64    meta_head;
   log_nonce nonce;

   shard_log_group *groups_head;
   /*
    * The full accepting ID publishes the initialized ring entry. The high
    * bit closes the stream without consuming another slot. A cutter first
    * claims install.state by CAS. Until it publishes accepting.id, other
    * cutters may share its ticket and writers may still join the old group.
    */
   shard_log_accepting_frontier accepting;
   shard_log_install_claim      install;
   shard_log_ring               ring;
#if SPLINTER_DEBUG
   /* Optional deterministic scheduling hook for state-machine tests. */
   shard_log_test_hook_fn test_hook;
   void                  *test_hook_arg;
#endif

   shard_log_group *emergency_pool;
   // Append-only lists. A busy stripe can always add a writer.
   shard_log_writer *writers[SHARD_LOG_REF_STRIPES];
   /* Protects both pools and reusable_pool_count. */
   platform_mutex   group_pool_lock;
   shard_log_group *reusable_pool;
   uint64           reusable_pool_count;

   /* Monotonically published group frontiers. */
   uint64 graduated_ticket;
   uint64 durable_ticket;

   // One owner ref plus one per ticket, including full-ring pins.
   uint64 handle_refs;
   // Highest group to cross the automatic durability threshold.
   uint64 automatic_target;
   /* Atomic diagnostic: the owner has consumed its handle reference. */
#if SPLINTER_DEBUG
   bool32 owner_released;
#endif
   /* Stream-wide: set once after the first record is staged. */
   bool32 has_records;
   /*
    * graduate_lock serializes group state transitions and protects groups_head
    * against durable-prefix detachment. durability_lock serializes durable
    * publication and reclamation. This preserves physical group order while
    * allowing later groups to stage records and issue their writebacks while
    * an earlier group waits at the device. The durability lock spans the
    * device barrier. The graduation lock is dropped before waiting for pins.
    */
   platform_mutex graduate_lock;
   platform_mutex durability_lock;

   /*
    * Extents the mini-allocator held once the stream was initialized -- its
    * fixed per-stream overhead (a metadata extent plus one per batch).
    * shard_log_get_size() subtracts it so a fresh stream reports zero bytes
    * appended.
    */
   uint64 initial_extents;
} shard_log;

/* For the cut owner or tests taking an advisory snapshot. The
 * caller must separately exclude retirement before dereferencing the result. */
static inline shard_log_group *
shard_log_accepting_group(shard_log *log)
{
   uint64 id = __atomic_load_n(&log->accepting.id, __ATOMIC_SEQ_CST);
   if (id & SHARD_LOG_INSTALL_TERMINAL_BIT) {
      return NULL;
   }
   return __atomic_load_n(&log->ring.groups[id % SHARD_LOG_RING_SIZE],
                          __ATOMIC_ACQUIRE);
}

typedef struct log_entry log_entry;

/*
 * Flag bit stolen from the top of shard_log_hdr::pages_in_group, marking the
 * final group of a sealed stream.
 *
 * Without it, a stream that lost a whole trailing group is indistinguishable
 * from one that simply ended: every group present is intact and contiguous, so
 * nothing on disk says more was supposed to follow.  Replaying up to that point
 * and then moving on to the next log would skip the missing records.
 */
#define SHARD_LOG_END_OF_STREAM       (1u << 31)
#define SHARD_LOG_PAGES_IN_GROUP_MASK (SHARD_LOG_END_OF_STREAM - 1)

typedef struct shard_log_iterator {
   log_iterator      super; // IS-A log_iterator IS-A generic iterator
   platform_heap_id  heap_id;
   cache            *cc;
   shard_log_config *cfg;
   shard_log_config  read_cfg; // derived from the persisted log head
   char             *contents;
   log_entry       **entries;
   uint64            num_entries;
   uint64            pos;
   // Logical bytes for the current blob key; curr() itself cannot fail.
   writable_buffer key_buffer;
   // Whether the replayable records run all the way to an end-of-stream marker.
   bool32 stream_complete;
} shard_log_iterator;

/*
 * ---------------------------------------------------------------
 * Sharded log page header stucture: Disk-resident structure.
 * Page Type == PAGE_TYPE_LOG
 * ---------------------------------------------------------------
 */
typedef struct ONDISK shard_log_hdr {
   checksum128 checksum;
   log_nonce   nonce;
   uint64      next_extent_addr;
   /*
    * The group this page belongs to.  A group is the unit of replay: either all
    * of its pages are present and it is replayed, or it is discarded whole.
    * That is what lets recovery reconstruct a prefix of the writes rather than
    * an arbitrary subset, which contiguity of the generation tags cannot
    * establish (splits advance generations without emitting a record).
    */
   uint64 group_id;
   /* Zero-based allocation order within group_id. */
   uint32 page_no;
   /*
    * Non-zero only on the group's final page, giving its total page count, with
    * SHARD_LOG_END_OF_STREAM set when this is also the end of a sealed stream.
    * Zero on every earlier page. The final page normally carries packed data;
    * an empty group uses an empty final page.
    *
    * The group size is known only once every ordinary page has a permanent
    * address. Each group reserves a dedicated final buffer to graduate last.
    * A failed close retries frozen images without modifying or duplicating
    * them.
    */
   uint32 pages_in_group;
   uint16 num_entries;
} shard_log_hdr;

/*
 * Create a fresh sharded write-ahead log stream.  On success, returns an
 * abstract log_handle through `log_out` to be driven through the log.h
 * interface and released with log_deinit().
 */
MIGHT_WAIT platform_status
shard_log_create(cache            *cc,
                 shard_log_config *cfg,
                 platform_heap_id  hid,
                 log_handle      **log_out);

/*
 * Create an iterator over the sharded log identified by `head`, reading its
 * records at or above `first_needed_generation` in generation order. Older
 * records are already represented by the checkpoint root, so they are neither
 * returned nor have their blob checksums validated. Returns an abstract
 * log_iterator through `itor_out` to be driven through the log.h interface and
 * freed with log_iterator_deinit().
 */
MIGHT_WAIT platform_status
shard_log_iterator_create(cache            *cc,
                          shard_log_config *cfg,
                          platform_heap_id  hid,
                          log_head          head,
                          uint64            first_needed_generation,
                          log_iterator    **itor_out);

/*
 * Release a stream identified by its log_head: drop the owner's reference from
 * its metadata head. This normally frees the stream's on-disk extents. The live
 * handle owns an independent reference, and a split-phase durability ticket
 * may keep that handle alive until its matching wait, so this release is not
 * required to be the final reference. Takes no handle -- the owner has called
 * log_deinit() and retained only the head captured at creation.
 *
 * Do not use this for a stream left behind by a crash: its mini-allocator
 * metadata was not made durable.  Crash recovery rebuilds the allocator map
 * through shard_log_recover_allocations() instead.
 */
MIGHT_WAIT void
shard_log_dec_ref(cache *cc, const log_head *head);

/*
 * ---- Recovering a stream's extents ----
 *
 * A shard log's mini-allocator metadata is deliberately never made durable --
 * keeping it safe to read after a crash would cost a write per allocation, and
 * nothing in normal operation needs it.  Crash recovery therefore walks the
 * stream itself, following the next-extent links in its page headers, to
 * reconstruct the allocator references.  It queries which individual backing
 * pages are readable before issuing cache reads, so a partly written final
 * extent and backends with holes need no process-wide relaxed-read mode.
 *
 * Record one allocator reference for every extent the durable stream can still
 * reach.  Call between allocator_recovery_begin() and
 * allocator_recovery_finish().  A zero head.addr (an absent log slot) is not an
 * error and records nothing.
 * The initial extent and a wholly unreadable linked successor are still
 * recorded: both remain reachable from the durable log identity during replay,
 * so neither may be reused until the root-only rebuild drops the log.
 *
 * The metadata head is recorded first. Each stream extent is recorded before
 * any of its pages are read, then every individually valid page is scanned in
 * that same pass to recover the separate storage of each blob it names,
 * including pages in a trailing incomplete group. Replay validates those blobs
 * before it can decide that the group is incomplete, and cache reads require
 * their extents not to have been reused meanwhile. Blob recovery therefore has
 * to precede any replay allocation; the conservative suffix-only references
 * disappear in the root-only rebuild below.
 *
 * The recovered references need no matching release pass.  After replay is
 * folded into the tree, recovery publishes a root naming no logs and rebuilds
 * the allocator map again from that root.  The old streams are freed by being
 * absent from the second map.
 */
MIGHT_WAIT platform_status
shard_log_recover_allocations(cache *cc, shard_log_config *cfg, log_head head);

/* Recovery remembers the earliest needed group with incomplete blob discovery.
 * The cutoff must survive replay allocations, which can change readability of
 * missing pages. UINT64_MAX means no discovery failure. */
MIGHT_WAIT platform_status
shard_log_recover_allocations_from(cache            *cc,
                                   shard_log_config *cfg,
                                   log_head          head,
                                   uint64            first_needed_generation,
                                   uint64           *first_invalid_group);

MIGHT_WAIT platform_status
shard_log_iterator_create_recovered(cache            *cc,
                                    shard_log_config *cfg,
                                    platform_heap_id  hid,
                                    log_head          head,
                                    uint64            first_needed_generation,
                                    uint64            first_invalid_group,
                                    log_iterator    **itor_out);


void
shard_log_config_init(shard_log_config *log_cfg,
                      cache_config     *cache_cfg,
                      data_config      *data_cfg);
MIGHT_WAIT void
shard_log_print(shard_log *log);
