// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 *-----------------------------------------------------------------------------
 * shard_log.c --
 *
 *     This file contains the implementation for a sharded write-ahead log.
 *-----------------------------------------------------------------------------
 */

#include "shard_log.h"
#include "data_blob_build.h"
#include "data_internal.h"
#include "wait.h"
#include "platform_hash.h"
#include "platform_random.h"
#include "platform_typed_alloc.h"
#include "platform_assert.h"
#include "platform_threads.h"
#include "platform_sort.h"
#include "poison.h"

platform_status
shard_log_validate_format_version(uint16 format_version)
{
   if (format_version != SHARD_LOG_FORMAT_VERSION) {
      platform_error_log("Unsupported log format version %u; "
                         "this build requires version %u.\n",
                         format_version,
                         SHARD_LOG_FORMAT_VERSION);
      return STATUS_INVALID_STATE;
   }
   return STATUS_OK;
}

static const page_type shard_log_page_type_table[NUM_BLOB_BATCHES + 1] = {
   PAGE_TYPE_LOG,
   [1 ... NUM_BLOB_BATCHES] = PAGE_TYPE_BLOB,
};

MIGHT_WAIT static platform_status
shard_log_graduate_through(shard_log         *log,
                           log_durable_ticket required,
                           log_durable_ticket target);

MIGHT_WAIT static void
shard_log_destroy(shard_log *log);

#if SPLINTER_DEBUG
static inline void
shard_log_run_test_hook(shard_log                *log,
                        shard_log_test_hook_event event,
                        uint64                    group_id)
{
   if (log->test_hook != NULL) {
      log->test_hook(log->test_hook_arg, event, group_id);
   }
}
#endif

static inline uint64
shard_log_page_size(shard_log_config *cfg)
{
   return cache_config_page_size(cfg->cache_cfg);
}

static inline uint64
shard_log_pages_per_extent(shard_log_config *cfg)
{
   return cache_config_pages_per_extent(cfg->cache_cfg);
}

static inline uint64
shard_log_extent_size(shard_log_config *cfg)
{
   return cache_config_extent_size(cfg->cache_cfg);
}

static inline checksum128
shard_log_checksum(shard_log_config *cfg, page_handle *page)
{
   return platform_checksum128(
      page_handle_data(page) + 16, shard_log_page_size(cfg) - 16, cfg->seed);
}

// Ownership checks need inspect only this stripe. Published writers remain
// linked until destruction, so scans can race acquisition and release.
static bool32
shard_log_has_reservation(shard_log *log, threadid tid)
{
   shard_log_writer *writer = __atomic_load_n(
      &log->writers[tid % SHARD_LOG_REF_STRIPES], __ATOMIC_ACQUIRE);
   for (; writer != NULL; writer = writer->next) {
      if (__atomic_load_n(&writer->reserved_by, __ATOMIC_RELAXED) == tid) {
         return TRUE;
      }
   }
   return FALSE;
}

static inline uint32 *
shard_log_ref(shard_log *log, threadid tid, uint64 id)
{
   return &log->ring
              .refs[tid % SHARD_LOG_REF_STRIPES][id % SHARD_LOG_RING_SIZE];
}

static inline void
shard_log_unpin(shard_log *log, threadid tid, uint64 id)
{
   uint32 old =
      __atomic_fetch_sub(shard_log_ref(log, tid, id), 1, __ATOMIC_RELEASE);
   platform_assert(old != 0);
}

/*
 * Keep increment, recheck, cut and drain scan sequentially consistent. If
 * the second load still selects this group, the increment precedes the cut
 * and its scan. Otherwise we never touch the pointer. In particular, a
 * delayed increment may race slot reuse any number of laps later. Its undo
 * still balances it because we never reset the counters on reuse.
 */
static shard_log_group *
shard_log_publish_reservation(shard_log *log, threadid tid, uint64 *ticket_out)
{
   for (;;) {
      uint64 id = __atomic_load_n(&log->accepting.id, __ATOMIC_SEQ_CST);
      if (id & SHARD_LOG_INSTALL_TERMINAL_BIT) {
         *ticket_out = id & SHARD_LOG_INSTALL_ID_MASK;
         return NULL;
      }
      debug_code(shard_log_run_test_hook(
         log, SHARD_LOG_TEST_RESERVATION_ID_LOADED, id));
      uint32 count =
         __atomic_add_fetch(shard_log_ref(log, tid, id), 1, __ATOMIC_SEQ_CST);
      platform_assert(count <= INT32_MAX);
      debug_code(shard_log_run_test_hook(
         log, SHARD_LOG_TEST_RESERVATION_INCREMENTED, id));
      if (__atomic_load_n(&log->accepting.id, __ATOMIC_SEQ_CST) == id) {
         *ticket_out            = id;
         shard_log_group *group = __atomic_load_n(
            &log->ring.groups[id % SHARD_LOG_RING_SIZE], __ATOMIC_RELAXED);
         debug_assert(group->id == id);
         return group;
      }
      shard_log_unpin(log, tid, id);
   }
}

static inline bool32
shard_log_atomic_bool_load(const bool32 *value)
{
   return __atomic_load_n(value, __ATOMIC_SEQ_CST);
}

/* Set-only values avoid a write or locked operation after their first set. */
static inline void
shard_log_atomic_bool_set_once(bool32 *value)
{
   if (!shard_log_atomic_bool_load(value)) {
      bool32 expected = FALSE;
      (void)__atomic_compare_exchange_n(
         value, &expected, TRUE, FALSE, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST);
   }
}

/* The caller excludes deinit while taking a ticket. The owner's reference
 * guarantees that this relaxed increment cannot resurrect a dead handle. */
static inline void
shard_log_handle_ref_acquire(shard_log *log)
{
   debug_assert(!__atomic_load_n(&log->owner_released, __ATOMIC_ACQUIRE));
   uint64 old = __atomic_fetch_add(&log->handle_refs, 1, __ATOMIC_RELAXED);
   platform_assert(old != 0);
}

/* Release either the owner reference or a durability-ticket reference. */
MIGHT_WAIT static void
shard_log_handle_ref_release(shard_log *log)
{
   uint64 old = __atomic_fetch_sub(&log->handle_refs, 1, __ATOMIC_ACQ_REL);
   platform_assert(old != 0, "log handle reference consumed more than once");
   if (old == 1) {
      debug_assert(__atomic_load_n(&log->owner_released, __ATOMIC_ACQUIRE),
                   "durability ticket consumed more than once");
      shard_log_destroy(log);
   }
}

static inline log_durable_ticket
shard_log_graduated_ticket_load(const shard_log *log)
{
   return __atomic_load_n(&log->graduated_ticket, __ATOMIC_ACQUIRE);
}

static inline void
shard_log_graduated_ticket_store(shard_log *log, log_durable_ticket ticket)
{
   __atomic_store_n(&log->graduated_ticket, ticket, __ATOMIC_RELEASE);
}

static inline log_durable_ticket
shard_log_durable_ticket_load(const shard_log *log)
{
   return __atomic_load_n(&log->durable_ticket, __ATOMIC_ACQUIRE);
}

static inline void
shard_log_durable_ticket_store(shard_log *log, log_durable_ticket ticket)
{
   __atomic_store_n(&log->durable_ticket, ticket, __ATOMIC_RELEASE);
}

/* Earlier groups have already drained in ticket order. Seeing the last
 * decrement on each stripe acquires all of that stripe's staging writes. */
static bool32
shard_log_group_drained(shard_log *log, log_durable_ticket ticket)
{
   for (uint64 stripe = 0; stripe < SHARD_LOG_REF_STRIPES; stripe++) {
      uint32 *ref = &log->ring.refs[stripe][ticket % SHARD_LOG_RING_SIZE];
      if (__atomic_load_n(ref, __ATOMIC_SEQ_CST) != 0) {
         return FALSE;
      }
   }
   return TRUE;
}

MIGHT_WAIT ENTERS_LOCK_SECTION static page_handle *
shard_log_alloc(shard_log       *log,
                shard_log_group *group,
                uint64          *next_extent,
                uint32          *page_no,
                page_handle     *storage)
{
   uint64          addrs[2] = {0};
   platform_status rc       = mini_alloc_bytes(&log->mini,
                                         0,
                                         shard_log_page_size(log->cfg),
                                         shard_log_page_size(log->cfg),
                                         0,
                                         addrs,
                                         next_extent);
   if (!SUCCESS(rc)) {
      return NULL;
   }

   /*
    * mini_alloc_bytes() retains batch 0's allocation lock until finish. Use
    * that same interval through cache allocation and ordinal assignment, so
    * concurrent buffer graduation cannot number pages in a different order
    * from their permanent addresses. Consume the ordinal only after
    * cache_alloc() succeeds: a failed cache allocation leaves an unwritten
    * physical hole, and the retry must still receive the next valid page
    * number. Blob batches remain independently concurrent.
    */
   page_handle *page = cache_alloc(log->cc, addrs[0], PAGE_TYPE_LOG, storage);
   if (page != NULL) {
      platform_assert(group->next_page_no < SHARD_LOG_PAGES_IN_GROUP_MASK,
                      "group %lu is too large to terminate",
                      group->id);
      *page_no = (uint32)group->next_page_no++;
   }
   mini_alloc_bytes_finish(&log->mini, 0);

   platform_assert(addrs[1] == 0);
   return page;
}

/*
 * -------------------------------------------------------------------------
 * Header for a key/message pair stored in the sharded log: Disk-resident
 * structure. Appears on pages of page type == PAGE_TYPE_LOG
 * -------------------------------------------------------------------------
 */
struct ONDISK log_entry {
   uint64       memtable_generation;
   uint64       leaf_generation;
   ondisk_tuple tuple;
};

#define INVALID_LOG_GENERATION ((uint64) - 1)

static key
log_entry_key(log_entry *le)
{
   return ondisk_tuple_key(&le->tuple);
}

static bool32
log_entry_message_is_blob(log_entry *le)
{
   return ondisk_tuple_message_is_blob(&le->tuple);
}

static message
log_entry_message(cache *cc, log_entry *le)
{
   return ondisk_tuple_message(cc, &le->tuple);
}

static uint64
log_entry_required_capacity(key tuple_key, message msg)
{
   debug_assert(key_is_user_key(tuple_key));
   return sizeof(log_entry)
          + ondisk_tuple_required_data_capacity(tuple_key, msg);
}

static uint64
sizeof_log_entry(log_entry *le)
{
   return sizeof(log_entry) + sizeof_ondisk_tuple_data(&le->tuple);
}

static log_entry *
first_log_entry(char *page)
{
   return (log_entry *)(page + sizeof(shard_log_hdr));
}

static inline void
log_entry_set_terminal(log_entry *le)
{
   /*
    * terminal_log_entry() tests memtable_generation.  Mark both generation
    * fields invalid so the terminator cannot be confused with a record by
    * diagnostics or a future format validator.
    */
   le->leaf_generation     = INVALID_LOG_GENERATION;
   le->memtable_generation = INVALID_LOG_GENERATION;
}

typedef struct shard_log_page_sequence {
   bool32 seen;
   bool32 terminated;
   uint64 group_id;
   uint32 page_no;
} shard_log_page_sequence;

static platform_status
shard_log_validate_page_header(shard_log_config *cfg, page_handle *page)
{
   uint64 page_size = shard_log_page_size(cfg);
   if (page_size < sizeof(shard_log_hdr)) {
      return STATUS_INVALID_STATE;
   }

   shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
   if (hdr->group_id < SHARD_LOG_FIRST_GROUP_ID
       || hdr->group_id > SHARD_LOG_INSTALL_ID_MASK
       || hdr->page_no >= SHARD_LOG_PAGES_IN_GROUP_MASK)
   {
      return STATUS_INVALID_STATE;
   }

   if (hdr->pages_in_group != 0) {
      uint32 page_count = hdr->pages_in_group & SHARD_LOG_PAGES_IN_GROUP_MASK;
      if (page_count == 0 || page_count != hdr->page_no + 1) {
         return STATUS_INVALID_STATE;
      }
   }
   return STATUS_OK;
}

/*
 * Validate the order of checksum-valid pages without allocating visited state.
 * Exact mode is used by replay and diagnostics. Recovery mode permits gaps
 * left by torn or missing writes, but strict lexicographic progress still
 * makes every cycle terminate when it repeats an earlier (group, page) pair.
 */
static platform_status
shard_log_validate_page_sequence(shard_log_page_sequence *sequence,
                                 const shard_log_hdr     *hdr,
                                 uint64                   page_addr,
                                 bool32                   exact)
{
   bool32 valid;
   if (!sequence->seen) {
      valid =
         !exact
         || (hdr->group_id == SHARD_LOG_FIRST_GROUP_ID && hdr->page_no == 0);
   } else if (exact) {
      uint64 expected_group = sequence->group_id;
      uint64 expected_page  = (uint64)sequence->page_no + 1;
      if (sequence->terminated) {
         expected_group++;
         expected_page = 0;
      }
      valid = hdr->group_id == expected_group && hdr->page_no == expected_page;
   } else {
      valid = hdr->group_id > sequence->group_id
              || (hdr->group_id == sequence->group_id && !sequence->terminated
                  && hdr->page_no > sequence->page_no);
   }

   if (!valid) {
      platform_error_log("Malformed log page sequence at page %lu: "
                         "group=%lu page=%u follows group=%lu page=%u%s.\n",
                         page_addr,
                         hdr->group_id,
                         hdr->page_no,
                         sequence->group_id,
                         sequence->page_no,
                         sequence->terminated ? " (terminated)" : "");
      return STATUS_INVALID_STATE;
   }

   sequence->seen       = TRUE;
   sequence->terminated = hdr->pages_in_group != 0;
   sequence->group_id   = hdr->group_id;
   sequence->page_no    = hdr->page_no;
   return STATUS_OK;
}

/*
 * The page checksum detects accidental damage, but is not a memory-safety
 * boundary: a malformed page can carry a recomputed checksum.  Validate all
 * variable-length fields using integer offsets before constructing keys,
 * messages, or next-entry pointers from them.
 */
static platform_status
shard_log_validate_page_records(cache            *cc,
                                shard_log_config *cfg,
                                page_handle      *page)
{
   platform_status rc = shard_log_validate_page_header(cfg, page);
   if (!SUCCESS(rc)) {
      return rc;
   }

   uint64         page_size   = shard_log_page_size(cfg);
   shard_log_hdr *hdr         = (shard_log_hdr *)page_handle_data(page);
   uint64         offset      = sizeof(*hdr);
   uint64         max_entries = (page_size - offset) / sizeof(log_entry);
   if (max_entries < hdr->num_entries) {
      return STATUS_INVALID_STATE;
   }

   for (uint64 i = 0; i < hdr->num_entries; i++) {
      uint64 remaining = page_size - offset;
      if (remaining < sizeof(log_entry)) {
         return STATUS_INVALID_STATE;
      }

      log_entry    *le    = (log_entry *)(page_handle_data(page) + offset);
      ondisk_tuple *tuple = &le->tuple;
      message_type  message_class = ondisk_tuple_message_class(tuple);
      if (le->memtable_generation == INVALID_LOG_GENERATION
          || le->leaf_generation == INVALID_LOG_GENERATION
          || (tuple->key_flags & ~ONDISK_KEY_IS_BLOB) != 0
          || tuple->key_length == ONDISK_KEY_NEGATIVE_INFINITY
          || tuple->key_length == ONDISK_KEY_POSITIVE_INFINITY
          || (tuple->flags
              & ~(ONDISK_MESSAGE_TYPE_MASK | ONDISK_MESSAGE_IS_BLOB))
                != 0
          || message_class == MESSAGE_TYPE_INVALID
          || message_class > MESSAGE_TYPE_MAX_VALID_USER_TYPE)
      {
         return STATUS_INVALID_STATE;
      }

      uint64 data_size = (uint64)tuple->key_length + tuple->message_length;
      if (data_size > remaining - sizeof(log_entry)) {
         return STATUS_INVALID_STATE;
      }

      if (tuple->key_flags & ONDISK_KEY_IS_BLOB) {
         parsed_blob descriptor;
         rc = blob_parse_descriptor(
            cc, key_slice(log_entry_key(le)), &descriptor);
         if (!SUCCESS(rc)) {
            return rc;
         }
      }
      if (ondisk_tuple_message_is_blob(tuple)) {
         parsed_blob blob_descriptor;
         rc = blob_parse_descriptor(
            cc,
            message_slice(ondisk_tuple_message(cc, tuple)),
            &blob_descriptor);
         if (!SUCCESS(rc)) {
            return rc;
         }
      }
      offset += sizeof(log_entry) + data_size;
   }

   /* A terminator is present whenever the writer had room for its header. */
   if (sizeof(log_entry) <= page_size - offset) {
      log_entry *terminal = (log_entry *)(page_handle_data(page) + offset);
      if (terminal->memtable_generation != INVALID_LOG_GENERATION
          || terminal->leaf_generation != INVALID_LOG_GENERATION)
      {
         return STATUS_INVALID_STATE;
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_measure_page_records(cache            *cc,
                               shard_log_config *cfg,
                               page_handle      *page,
                               uint64            first_needed_generation,
                               uint64           *num_entries_out,
                               uint64           *contents_size_out)
{
   *num_entries_out   = 0;
   *contents_size_out = 0;
   platform_status rc = shard_log_validate_page_records(cc, cfg, page);
   if (!SUCCESS(rc)) {
      return rc;
   }

   shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
   log_entry     *le  = first_log_entry(page_handle_data(page));
   for (uint64 i = 0; i < hdr->num_entries; i++) {
      if (le->memtable_generation < first_needed_generation) {
         le = (log_entry *)((char *)le + sizeof_log_entry(le));
         continue;
      }
      key stored_key = log_entry_key(le);
      if (stored_key.is_blob) {
         rc = blob_validate(cc, key_slice(stored_key));
         if (!SUCCESS(rc)) {
            return rc;
         }
      }
      if (log_entry_message_is_blob(le)) {
         message msg = log_entry_message(cc, le);
         rc          = message_validate(msg);
         if (!SUCCESS(rc)) {
            return rc;
         }
      }

      uint64 entry_size = sizeof_log_entry(le);
      if (*num_entries_out == UINT64_MAX
          || entry_size > UINT64_MAX - *contents_size_out)
      {
         return STATUS_LIMIT_EXCEEDED;
      }
      (*num_entries_out)++;
      *contents_size_out += entry_size;
      le = (log_entry *)((char *)le + entry_size);
   }
   return STATUS_OK;
}

/* Reset a staging buffer to an empty page image. */
static void
shard_log_reset_buffer(shard_log *log, shard_log_buffer *buffer)
{
   platform_assert(page_handle_is_null(&buffer->incache_page));
   shard_log_hdr *hdr = (shard_log_hdr *)buffer->buf;
   hdr->nonce         = log->nonce;
   hdr->num_entries   = 0;
   // next_extent_addr and checksum are only knowable once a page has been
   // allocated for this image; see shard_log_graduate_buffer_internal().
   buffer->offset = sizeof(shard_log_hdr);
   buffer->state  = SHARD_LOG_BUFFER_OPEN;
}

// Each stripe is a growable list of exclusive leases. Borrowing one keeps
// its cursor and spare private across the gap from prepare to reserve, even
// when multiple writes are prepared on one thread. Only the list grows
// concurrently. Links are immutable after publication.
static shard_log_writer *
shard_log_borrow_writer(shard_log *log, threadid tid)
{
   shard_log_writer **head  = &log->writers[tid % SHARD_LOG_REF_STRIPES];
   shard_log_writer  *first = __atomic_load_n(head, __ATOMIC_ACQUIRE);
   for (shard_log_writer *w = first; w; w = w->next) {
      bool32 idle = FALSE;
      if (!__atomic_load_n(&w->busy, __ATOMIC_RELAXED)
          && __atomic_compare_exchange_n(
             &w->busy, &idle, TRUE, FALSE, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED))
      {
         return w;
      }
   }
   shard_log_writer *w = TYPED_ZALLOC(log->heap_id, w);
   if (w != NULL) {
      w->busy        = TRUE;
      w->reserved_by = INVALID_TID;
      do {
         w->next = first;
      } while (!__atomic_compare_exchange_n(
         head, &first, w, FALSE, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE));
   }
   return w;
}

static shard_log_buffer *
shard_log_buffer_alloc(shard_log *log)
{
   shard_log_buffer *buffer = TYPED_MANUAL_ZALLOC(
      log->heap_id, buffer, sizeof(*buffer) + shard_log_page_size(log->cfg));
   if (buffer != NULL) {
      buffer->buf = (char *)(buffer + 1);
      writeback_set_init(&buffer->wbset, log->cc, log->heap_id);
      shard_log_reset_buffer(log, buffer);
   }
   return buffer;
}

// While the group is open its list only grows. Once it has drained the
// closer owns the entire list, including any outstanding writebacks.
static void
shard_log_attach_buffer(shard_log_group  *group,
                        shard_log_writer *writer,
                        shard_log_buffer *buffer)
{
   shard_log_buffer **head = &group->final.next;
   buffer->next            = __atomic_load_n(head, __ATOMIC_RELAXED);
   while (!__atomic_compare_exchange_n(
      head, &buffer->next, buffer, FALSE, __ATOMIC_RELEASE, __ATOMIC_RELAXED))
   {
   }
   writer->ticket = group->id;
   writer->buffer = buffer;
}

static inline uint64
shard_log_buffer_payload_size(const shard_log_buffer *buffer)
{
   platform_assert(buffer->offset >= sizeof(shard_log_hdr));
   return buffer->offset - sizeof(shard_log_hdr);
}

/*
 * Move every staged record from src to dst. Both images remain private and
 * mutable until graduation freezes them, so copying the raw payload preserves
 * the already-packed record representation. The caller has checked capacity.
 */
static void
shard_log_merge_open_buffers(shard_log        *log,
                             shard_log_buffer *dst,
                             shard_log_buffer *src)
{
   platform_assert(dst != src);
   platform_assert(dst->state == SHARD_LOG_BUFFER_OPEN);
   platform_assert(src->state == SHARD_LOG_BUFFER_OPEN);

   uint64 src_payload = shard_log_buffer_payload_size(src);
   platform_assert(src_payload != 0);
   platform_assert(src_payload <= shard_log_page_size(log->cfg) - dst->offset);

   shard_log_hdr *dst_hdr = (shard_log_hdr *)dst->buf;
   shard_log_hdr *src_hdr = (shard_log_hdr *)src->buf;
   platform_assert(src_hdr->num_entries != 0);
   platform_assert(dst_hdr->num_entries <= UINT16_MAX - src_hdr->num_entries);

   memcpy(
      dst->buf + dst->offset, src->buf + sizeof(shard_log_hdr), src_payload);
   dst->offset += src_payload;
   dst_hdr->num_entries += src_hdr->num_entries;
   shard_log_reset_buffer(log, src);
}

// Compare page payload lengths. All buffers include the same header.
static int
shard_log_compare_buffer_size_desc(const void *lhs, const void *rhs, void *arg)
{
   const shard_log_buffer *a = *(shard_log_buffer *const *)lhs;
   const shard_log_buffer *b = *(shard_log_buffer *const *)rhs;
   return (a->offset < b->offset) - (a->offset > b->offset);
}

/*
 * A complete max tree over the remaining capacities of the bins. Only the
 * capacities are page-sized. Use full-width indices for bins and nodes.
 * Leaves are in creation order, so descending left first finds the first fit.
 */
static void
shard_log_pack_tree_set(uint16 *tree,
                        size_t  leaves,
                        size_t  bin,
                        uint16  capacity)
{
   platform_assert(bin < leaves);
   size_t node = leaves + bin;
   tree[node]  = capacity;
   while (node != 1) {
      node /= 2;
      tree[node] = MAX(tree[2 * node], tree[2 * node + 1]);
   }
}

static size_t
shard_log_pack_tree_find_first(const uint16 *tree,
                               size_t        leaves,
                               uint16        required)
{
   platform_assert(required != 0);
   if (tree[1] < required) {
      return leaves;
   }
   size_t node = 1;
   while (node < leaves) {
      node *= 2;
      if (tree[node] < required) {
         node++;
      }
   }
   return node - leaves;
}

static bool32
shard_log_can_pack(const shard_log_buffer *buffer)
{
   return buffer->state == SHARD_LOG_BUFFER_OPEN
          && shard_log_buffer_payload_size(buffer) != 0;
}

/*
 * Pack exactly once after all pins have drained. Never move an INCACHE
 * image, which already owns a permanent page number. Successful moves reset
 * the source, so ordinary graduation can just skip empty buffers.
 */
static void
shard_log_pack_open_buffers(shard_log *log, shard_log_group *group)
{
   uint64 page_size = shard_log_page_size(log->cfg);
   uint64 capacity  = page_size - sizeof(shard_log_hdr);
   platform_assert(capacity <= UINT16_MAX);

   shard_log_buffer *final = &group->final;
   platform_assert(final->state == SHARD_LOG_BUFFER_OPEN);
   platform_assert(shard_log_buffer_payload_size(final) == 0);

   size_t count = 0;
   uint64 total = 0;
   for (shard_log_buffer *b = final->next; b; b = b->next) {
      if (shard_log_can_pack(b)) {
         count++;
         total += shard_log_buffer_payload_size(b);
      }
   }

   // The sort array doubles as the bin array. One allocation also holds the
   // max tree, which needs fewer than four uint16s per nonempty buffer.
   shard_log_buffer **items  = NULL;
   size_t             leaves = 1;
   if (total > capacity
       && count <= SIZE_MAX / (sizeof(*items) + 4 * sizeof(uint16)))
   {
      while (leaves < count) {
         leaves *= 2;
      }
      items = TYPED_MANUAL_ZALLOC(PROCESS_PRIVATE_HEAP_ID,
                                  items,
                                  count * sizeof(*items)
                                     + 2 * leaves * sizeof(uint16));
   }

   if (items == NULL) {
      // Small groups need just the final page. Under memory pressure put
      // what fits there and graduate any remaining buffers individually.
      for (shard_log_buffer *b = final->next; b; b = b->next) {
         if (shard_log_can_pack(b)
             && shard_log_buffer_payload_size(b) <= page_size - final->offset)
         {
            shard_log_merge_open_buffers(log, final, b);
         }
      }
      return;
   }

   size_t n = 0;
   for (shard_log_buffer *b = final->next; b; b = b->next) {
      if (shard_log_can_pack(b)) {
         items[n++] = b;
      }
   }
   platform_assert(n == count);
   shard_log_buffer *temp;
   platform_sort_slow(items,
                      n,
                      sizeof(*items),
                      shard_log_compare_buffer_size_desc,
                      NULL,
                      &temp);

   // First fit decreasing. The first bin goes directly into the final page.
   // At iteration i, previously created bins occupy at most items[0..i-1].
   uint16 *tree = (uint16 *)(items + n);
   size_t  bins = 0;
   for (size_t i = 0; i < n; i++) {
      shard_log_buffer *src     = items[i];
      uint16            payload = (uint16)shard_log_buffer_payload_size(src);
      size_t bin = shard_log_pack_tree_find_first(tree, leaves, payload);
      if (bin == leaves) {
         bin        = bins++;
         items[bin] = bin == 0 ? final : src;
      }
      shard_log_buffer *dst = items[bin];
      if (src != dst) {
         shard_log_merge_open_buffers(log, dst, src);
      }
      shard_log_pack_tree_set(
         tree, leaves, bin, (uint16)(page_size - dst->offset));
   }
   platform_free(PROCESS_PRIVATE_HEAP_ID, items);
}

static void
shard_log_group_reset(shard_log *log, shard_log_group *group, uint64 id)
{
   group->id           = id;
   group->state        = SHARD_LOG_GROUP_OPEN;
   group->close        = SHARD_LOG_CLOSE_NONE;
   group->next_page_no = 0;
   __atomic_store_n(&group->estimated_pages, 0, __ATOMIC_RELAXED);
   group->next      = NULL;
   group->pool_next = NULL;
   __atomic_store_n(&group->ever_used, FALSE, __ATOMIC_RELAXED);
   platform_assert(group->final.next == NULL);
   writeback_set_reset(&group->final.wbset);
   shard_log_reset_buffer(log, &group->final);
}

/* Preserve all-I/O-first pipelining by calling these group helpers in passes.
 */
MIGHT_WAIT static platform_status
shard_log_group_retry_writebacks(shard_log_group *group)
{
   platform_status result = STATUS_OK;
   for (shard_log_buffer *b = &group->final; b; b = b->next) {
      platform_status rc = writeback_set_retry_incomplete(&b->wbset);
      if (SUCCESS(result) && !SUCCESS(rc)) {
         result = rc;
      }
   }
   return result;
}

MIGHT_WAIT static platform_status
shard_log_group_wait_for_writebacks(shard_log_group *group)
{
   platform_status result = STATUS_OK;
   for (shard_log_buffer *b = &group->final; b; b = b->next) {
      platform_status rc = writeback_set_wait(&b->wbset);
      if (SUCCESS(result) && !SUCCESS(rc)) {
         result = rc;
      }
   }
   return result;
}

static void
shard_log_group_reset_writebacks(shard_log_group *group)
{
   for (shard_log_buffer *b = &group->final; b; b = b->next) {
      writeback_set_reset(&b->wbset);
   }
}

static void
shard_log_buffer_deinit(shard_log *log, shard_log_buffer *buffer)
{
   if (!page_handle_is_null(&buffer->incache_page)) {
      cache_unget(log->cc, &buffer->incache_page);
   }
   writeback_set_deinit(&buffer->wbset);
}

static void
shard_log_buffer_free(shard_log *log, shard_log_buffer *buffer)
{
   if (buffer != NULL) {
      shard_log_buffer_deinit(log, buffer);
      platform_free(log->heap_id, buffer);
   }
}

// Release the group's staging memory even when the group itself is recycled.
// A writer may cache an old pointer, but only uses it under a matching pin.
static void
shard_log_release_buffers(shard_log *log, shard_log_group *group)
{
   while (group->final.next != NULL) {
      shard_log_buffer *buffer = group->final.next;
      group->final.next        = buffer->next;
      shard_log_buffer_free(log, buffer);
   }
}

static void
shard_log_group_free(shard_log *log, shard_log_group *group)
{
   shard_log_release_buffers(log, group);
   shard_log_buffer_deinit(log, &group->final);
   platform_free(log->heap_id, group);
}

static shard_log_group *
shard_log_group_malloc(shard_log *log, bool32 emergency)
{
   // Allocate the final page with the group, including emergency groups.
   shard_log_group *group = TYPED_MANUAL_ZALLOC(
      log->heap_id, group, sizeof(*group) + shard_log_page_size(log->cfg));
   if (group != NULL) {
      group->final.buf = (char *)(group + 1);
      writeback_set_init(&group->final.wbset, log->cc, log->heap_id);
      shard_log_group_reset(log, group, 0);
      group->emergency = emergency;
   }
   return group;
}

/* Return an unused candidate group to its allocation source. */
MIGHT_WAIT static void
shard_log_put_unused_group(shard_log *log, shard_log_group *group)
{
   if (group == NULL) {
      return;
   }
   shard_log_release_buffers(log, group);
   if (group->emergency) {
      platform_mutex_lock(&log->group_pool_lock);
      group->pool_next    = log->emergency_pool;
      log->emergency_pool = group;
      platform_mutex_unlock(&log->group_pool_lock);
      return;
   }

   platform_mutex_lock(&log->group_pool_lock);
   if (log->reusable_pool_count < SHARD_LOG_NUM_REUSABLE_GROUPS) {
      group->pool_next   = log->reusable_pool;
      log->reusable_pool = group;
      log->reusable_pool_count++;
      group = NULL;
   }
   platform_mutex_unlock(&log->group_pool_lock);

   if (group != NULL) {
      shard_log_group_free(log, group);
   }
}

/*
 * Reuse a recently retired ordinary group, then allocate normally. The two
 * preallocated emergency groups are consumed only when the heap cannot provide
 * a group, so normal bursts scale with device latency while low-memory progress
 * retains a bounded reserve.
 */
MIGHT_WAIT static platform_status
shard_log_allocate_group(shard_log *log, shard_log_group **group_out)
{
   platform_mutex_lock(&log->group_pool_lock);
   shard_log_group *group = log->reusable_pool;
   if (group != NULL) {
      log->reusable_pool = group->pool_next;
      group->pool_next   = NULL;
      platform_assert(log->reusable_pool_count != 0);
      log->reusable_pool_count--;
   }
   platform_mutex_unlock(&log->group_pool_lock);

   if (group != NULL) {
      shard_log_group_reset(log, group, 0);
      *group_out = group;
      return STATUS_OK;
   }

   group = shard_log_group_malloc(log, FALSE);
   if (group != NULL) {
      *group_out = group;
      return STATUS_OK;
   }

   platform_mutex_lock(&log->group_pool_lock);
   group = log->emergency_pool;
   if (group != NULL) {
      log->emergency_pool = group->pool_next;
      group->pool_next    = NULL;
   }
   platform_mutex_unlock(&log->group_pool_lock);
   if (group == NULL) {
      *group_out = NULL;
      return STATUS_NO_MEMORY;
   }
   shard_log_group_reset(log, group, 0);
   *group_out = group;
   return STATUS_OK;
}

/*
 * Turn a staged image into an on-disk log page: allocate the page,
 * copy the image in, and hand the write to the cache. A no-op if nothing has
 * been staged.
 *
 * This is the only place a log page is written, and it writes each page exactly
 * once, in full -- so there is never a partially-filled log page on disk to be
 * rewritten later.
 */
MIGHT_WAIT static platform_status
shard_log_graduate_buffer_internal(shard_log        *log,
                                   shard_log_group  *group,
                                   shard_log_buffer *buffer,
                                   bool32            final)
{
   shard_log_close_mode close     = final ? group->close : SHARD_LOG_CLOSE_NONE;
   uint64               page_size = shard_log_page_size(log->cfg);
   bool32               close_group = final;

   platform_assert(!final || close != SHARD_LOG_CLOSE_NONE);

   debug_assert(buffer->offset >= sizeof(shard_log_hdr));
   debug_assert(buffer->offset <= page_size);

   if (buffer->state == SHARD_LOG_BUFFER_OPEN) {
      /*
       * An empty buffer normally has nothing to contribute. Group termination
       * deliberately uses an otherwise empty page as an explicit commit marker.
       */
      if (buffer->offset == sizeof(shard_log_hdr) && !close_group) {
         return STATUS_OK;
      }

      uint64       next_extent;
      uint32       page_no;
      page_handle  storage;
      page_handle *page =
         shard_log_alloc(log, group, &next_extent, &page_no, &storage);
      if (page == NULL) {
         platform_error_log("shard_log_graduate_buffer: out of log space\n");
         return STATUS_NO_SPACE;
      }

      uint64 free_space = page_size - buffer->offset;
      if (sizeof(log_entry) <= free_space) {
         log_entry_set_terminal((log_entry *)(buffer->buf + buffer->offset));
      }

      shard_log_hdr *staged    = (shard_log_hdr *)buffer->buf;
      staged->next_extent_addr = next_extent;
      staged->group_id         = group->id;
      staged->page_no          = page_no;
      /*
       * The final page is allocated after every ordinary page. Its zero-based
       * ordinal therefore gives the exact group count. If writeback enrollment
       * fails, INCACHE retains the page and its ordinal for a retry.
       */
      if (close_group) {
         uint64 pages = (uint64)page_no + 1;
         platform_assert(pages == group->next_page_no);
         staged->pages_in_group =
            (uint32)pages
            | (close == SHARD_LOG_CLOSE_STREAM ? SHARD_LOG_END_OF_STREAM : 0);
      } else {
         staged->pages_in_group = 0;
      }

      memcpy(page_handle_data(page), buffer->buf, page_size);
      ((shard_log_hdr *)page_handle_data(page))->checksum =
         shard_log_checksum(log->cfg, page);

      cache_unlock(log->cc, page);
      cache_unclaim(log->cc, page);
      buffer->incache_page = *page; // retain our cache reference for retry
      buffer->state        = SHARD_LOG_BUFFER_INCACHE;
   }

   platform_assert(buffer->state == SHARD_LOG_BUFFER_INCACHE);
   platform_status rc = writeback_set_add_page(
      &buffer->wbset, &buffer->incache_page, PAGE_TYPE_LOG);
   if (!SUCCESS(rc)) {
      return rc;
   }

   cache_unget(log->cc, &buffer->incache_page);
   ZERO_CONTENTS(&buffer->incache_page);
   shard_log_reset_buffer(log, buffer);
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_graduate_ordinary_buffer(shard_log        *log,
                                   shard_log_group  *group,
                                   shard_log_buffer *buffer)
{
   return shard_log_graduate_buffer_internal(log, group, buffer, FALSE);
}

MIGHT_WAIT static platform_status
shard_log_graduate_final_buffer(shard_log *log, shard_log_group *group)
{
   platform_assert(group->state == SHARD_LOG_GROUP_TERMINATING);
   return shard_log_graduate_buffer_internal(log, group, &group->final, TRUE);
}

/*
 * Bound the encoded record before allocating either blob. Log keys carry only
 * a descriptor: generation order, not key order, determines replay order.
 */
static platform_status
shard_log_validate_reservation_entry(shard_log *log,
                                     key        tuple_key,
                                     message    msg,
                                     bool32     force_blob,
                                     bool32    *blob_key,
                                     bool32    *blob_message)
{
   if (tuple_key.is_blob || !key_is_user_key(tuple_key)) {
      return STATUS_BAD_PARAM;
   }
   uint64 key_size     = key_length(tuple_key);
   uint64 message_size = message_length(msg);
   uint64 capacity =
      shard_log_page_size(log->cfg) - sizeof(shard_log_hdr) - sizeof(log_entry);
   *blob_key = key_size > MAX_INLINE_KEY_SIZE(shard_log_page_size(log->cfg));
   if (*blob_key) {
      platform_status rc = mini_blob_descriptor_size_bound(
         &log->cfg->blob_cfg, cache_extent_size(log->cc), key_size, &key_size);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   if (key_size >= ONDISK_KEY_POSITIVE_INFINITY || key_size > capacity) {
      return STATUS_LIMIT_EXCEEDED;
   }
   *blob_message = message_is_blob(msg) || force_blob
                   || message_size > UINT16_MAX
                   || message_size > capacity - key_size;
   if (*blob_message && !message_is_blob(msg)) {
      platform_status rc =
         mini_blob_descriptor_size_bound(&log->cfg->blob_cfg,
                                         cache_extent_size(log->cc),
                                         message_size,
                                         &message_size);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   if (message_size > UINT16_MAX || message_size > capacity - key_size) {
      return STATUS_LIMIT_EXCEEDED;
   }
   return STATUS_OK;
}

typedef struct shard_log_prepared_write {
   key               tuple_key;
   message           msg;
   merge_accumulator log_blob;
   writable_buffer  *key_blob; // Allocated only for large keys.
   shard_log_writer *writer;
   uint64            entry_size;
   uint64            blob_pages;
   threadid          owner_tid;
   bool32            log_blob_inited;
   bool32            reserved;
} shard_log_prepared_write;

_Static_assert(sizeof(shard_log_prepared_write)
                  <= sizeof(((log_write_prepared *)0)->internal),
               "log_write_prepared inline storage is too small");
_Static_assert(_Alignof(log_write_prepared)
                  >= _Alignof(shard_log_prepared_write),
               "log_write_prepared inline storage is under-aligned");

static shard_log_prepared_write *
shard_log_prepared_state(log_write_prepared *prepared)
{
   return (shard_log_prepared_write *)&prepared->internal;
}

static const shard_log_prepared_write *
shard_log_prepared_state_const(const log_write_prepared *prepared)
{
   return (const shard_log_prepared_write *)&prepared->internal;
}

static void
shard_log_prepared_state_deinit(log_write_prepared *prepared)
{
   shard_log_prepared_write *state = shard_log_prepared_state(prepared);
   if (state->log_blob_inited) {
      merge_accumulator_deinit(&state->log_blob);
   }
   if (state->key_blob != NULL) {
      platform_heap_id hid = state->key_blob->heap_id;
      writable_buffer_deinit(state->key_blob);
      platform_free(hid, state->key_blob);
   }
   if (state->writer != NULL) {
      if (state->reserved) {
         __atomic_store_n(
            &state->writer->reserved_by, INVALID_TID, __ATOMIC_RELAXED);
      }
      __atomic_store_n(&state->writer->busy, FALSE, __ATOMIC_RELEASE);
   }
   ZERO_CONTENTS(state);
   prepared->log = NULL;
}

MIGHT_WAIT static platform_status
shard_log_write_prepare(log_handle         *logh,
                        key                 tuple_key,
                        message             msg,
                        bool32              force_blob,
                        log_write_prepared *prepared)
{
   shard_log                *log   = (shard_log *)logh;
   threadid                  tid   = platform_get_tid();
   shard_log_prepared_write *state = shard_log_prepared_state(prepared);

   platform_assert(!shard_log_has_reservation(log, tid),
                   "log reservations may not be nested on one thread");
   bool32          blob_key, blob_message;
   platform_status rc = shard_log_validate_reservation_entry(
      log, tuple_key, msg, force_blob, &blob_key, &blob_message);
   if (!SUCCESS(rc)) {
      return rc;
   }

   // A cut may retire this group and all its buffers before reserve.
   // Keep an initialized spare for whichever successor reserve selects.
   shard_log_writer *writer = state->writer = shard_log_borrow_writer(log, tid);
   if (writer == NULL) {
      rc = STATUS_NO_MEMORY;
      goto fail;
   }
   if (writer->spare == NULL) {
      writer->spare = shard_log_buffer_alloc(log);
      if (writer->spare == NULL) {
         rc = STATUS_NO_MEMORY;
         goto fail;
      }
   }

   // Building a blob can adopt extents that live until stream retirement.
   // Preallocate a new group's buffer before that happens, even when the
   // current buffer looks usable. The group can change during blob I/O.
   if ((blob_key || blob_message) && writer->fresh == NULL) {
      writer->fresh = shard_log_buffer_alloc(log);
      if (writer->fresh == NULL) {
         rc = STATUS_NO_MEMORY;
         goto fail;
      }
   }

   uint64 page_size = shard_log_page_size(log->cfg);
   if (blob_key) {
      state->key_blob = TYPED_MALLOC(platform_get_heap_id(), state->key_blob);
      if (state->key_blob == NULL) {
         rc = STATUS_NO_MEMORY;
         goto fail;
      }
      writable_buffer_init(state->key_blob, platform_get_heap_id());
      rc = mini_blob_build(&log->cfg->blob_cfg,
                           log->cc,
                           &log->mini,
                           key_slice(tuple_key),
                           state->key_blob);
      if (!SUCCESS(rc)) {
         goto fail;
      }
      tuple_key = key_create_from_slice(
         FALSE, writable_buffer_to_slice(state->key_blob));
      tuple_key.is_blob = TRUE;
   }

   if (blob_message) {
      merge_accumulator_init(&state->log_blob, platform_get_heap_id());
      state->log_blob_inited = TRUE;
      if (message_is_blob(msg)) {
         rc = message_clone(
            &log->cfg->blob_cfg, log->cc, &log->mini, msg, &state->log_blob);
      } else {
         rc = message_to_blob(
            &log->cfg->blob_cfg, log->cc, &log->mini, msg, &state->log_blob);
      }
      if (!SUCCESS(rc)) {
         goto fail;
      }
      msg = merge_accumulator_to_message(&state->log_blob);
   }
   uint64 entry_size = log_entry_required_capacity(tuple_key, msg);
   platform_assert(entry_size <= page_size - sizeof(shard_log_hdr));

   // Pin only while enrolling blob writes and making room. If a cut
   // intervenes later, these writebacks precede the successor's durability.
   uint64           ticket;
   shard_log_group *group = shard_log_publish_reservation(log, tid, &ticket);
   if (group == NULL) {
      rc = STATUS_INVALID_STATE;
      goto fail;
   }

   if (writer->ticket != ticket) {
      if (writer->fresh == NULL) {
         writer->fresh = shard_log_buffer_alloc(log);
      }
      if (writer->fresh == NULL) {
         shard_log_unpin(log, tid, ticket);
         rc = STATUS_NO_MEMORY;
         goto fail;
      }
      shard_log_attach_buffer(group, writer, writer->fresh);
      writer->fresh = NULL;
   }
   shard_log_buffer *buffer = writer->buffer;
   if (state->key_blob != NULL) {
      rc = blob_writeback(log->cc, key_slice(tuple_key), &buffer->wbset);
   }
   if (SUCCESS(rc) && state->log_blob_inited) {
      rc = blob_writeback(log->cc, message_slice(msg), &buffer->wbset);
   }

   if (SUCCESS(rc)
       && (buffer->state != SHARD_LOG_BUFFER_OPEN
           || page_size - buffer->offset < entry_size))
   {
      platform_assert(group->id >= SHARD_LOG_FIRST_GROUP_ID);
      rc = shard_log_graduate_through(log, group->id - 1, group->id - 1);
      if (SUCCESS(rc)) {
         rc = shard_log_graduate_ordinary_buffer(log, group, buffer);
      }
   }

   if (SUCCESS(rc)) {
      platform_assert(buffer->state == SHARD_LOG_BUFFER_OPEN);
      platform_assert(entry_size <= page_size - buffer->offset);
   }
   shard_log_unpin(log, tid, ticket);
   if (!SUCCESS(rc)) {
      goto fail;
   }

   if (message_is_blob(msg)) {
      uint64 bytes      = blob_length(message_slice(msg));
      state->blob_pages = bytes / page_size + (bytes % page_size != 0);
   }
   if (tuple_key.is_blob) {
      uint64 bytes      = blob_length(key_slice(tuple_key));
      uint64 pages      = bytes / page_size + (bytes % page_size != 0);
      state->blob_pages = pages > UINT64_MAX - state->blob_pages
                             ? UINT64_MAX
                             : state->blob_pages + pages;
   }
   state->tuple_key  = tuple_key;
   state->msg        = msg;
   state->entry_size = entry_size;
   state->owner_tid  = tid;
   prepared->log     = logh;
   return STATUS_OK;

fail:
   shard_log_prepared_state_deinit(prepared);
   return rc;
}

static message
shard_log_write_prepared_message(const log_write_prepared *prepared)
{
   return shard_log_prepared_state_const(prepared)->msg;
}

static void
shard_log_write_abort(log_write_prepared *prepared)
{
   const shard_log_prepared_write *state =
      shard_log_prepared_state_const(prepared);
   platform_assert(state->owner_tid == platform_get_tid(),
                   "prepared log writes are thread-affine");
   platform_assert(!state->reserved, "a reserved log write cannot be aborted");
   shard_log_prepared_state_deinit(prepared);
}

static platform_status
shard_log_write_reserve(log_write_prepared *prepared, log_write_token *token)
{
   shard_log                *log   = (shard_log *)prepared->log;
   shard_log_prepared_write *state = shard_log_prepared_state(prepared);
   threadid                  tid   = platform_get_tid();

   platform_assert(state->owner_tid == tid,
                   "prepared log writes are thread-affine");
   platform_assert(!state->reserved, "prepared log write was already reserved");
   platform_assert(!shard_log_has_reservation(log, tid),
                   "log reservations may not be nested on one thread");

   uint64           ticket;
   shard_log_group *group = shard_log_publish_reservation(log, tid, &ticket);
   if (group == NULL) {
      return STATUS_INVALID_STATE;
   }

   // The old buffer may already have been freed. Compare the full ticket
   // before reading the pointer, even if the group address was recycled.
   shard_log_writer *writer = state->writer;
   if (writer->ticket != ticket) {
      platform_assert(writer->spare != NULL);
      shard_log_attach_buffer(group, writer, writer->spare);
      writer->spare = NULL;
   }
   shard_log_buffer *buffer = writer->buffer;
   platform_assert(buffer->state == SHARD_LOG_BUFFER_OPEN);
   platform_assert(state->entry_size
                   <= shard_log_page_size(log->cfg) - buffer->offset);
   __atomic_store_n(&writer->reserved_by, tid, __ATOMIC_RELAXED);

   shard_log_atomic_bool_set_once(&group->ever_used);
   token->log             = prepared->log;
   token->internal        = group;
   token->prepared        = prepared;
   token->owner_tid       = tid;
   token->internal_ticket = ticket;
   token->internal_offset = buffer->offset;
   state->reserved        = TRUE;
   return STATUS_OK;
}

static void
shard_log_write_finish(log_write_token *token,
                       uint64           memtable_generation,
                       uint64           leaf_generation)
{
   debug_assert(memtable_generation != INVALID_LOG_GENERATION);
   debug_assert(leaf_generation != INVALID_LOG_GENERATION);

   platform_assert(token != NULL);
   platform_assert(token->log != NULL);
   platform_assert(token->internal != NULL);

   shard_log          *log      = (shard_log *)token->log;
   shard_log_group    *group    = token->internal;
   log_write_prepared *prepared = token->prepared;
   platform_assert(prepared != NULL);
   platform_assert(prepared->log == token->log);
   shard_log_prepared_write *state  = shard_log_prepared_state(prepared);
   threadid                  tid    = platform_get_tid();
   uint64                    ticket = token->internal_ticket;

   platform_assert(token->owner_tid == tid,
                   "log reservations must be consumed by their owner thread");
   platform_assert(state->reserved);
   platform_assert(ticket == group->id);

   platform_assert(state->writer->ticket == ticket);
   platform_assert(
      __atomic_load_n(&state->writer->reserved_by, __ATOMIC_RELAXED) == tid);
   shard_log_buffer *buffer = state->writer->buffer;
   platform_assert(buffer->state == SHARD_LOG_BUFFER_OPEN);
   platform_assert(buffer->offset == token->internal_offset);

   log_entry *cursor = (log_entry *)(buffer->buf + token->internal_offset);
   cursor->memtable_generation = memtable_generation;
   cursor->leaf_generation     = leaf_generation;
   copy_tuple_to_ondisk_tuple(&cursor->tuple, state->tuple_key, state->msg);

   ((shard_log_hdr *)buffer->buf)->num_entries++;
   buffer->offset += state->entry_size;
   debug_assert(buffer->offset <= shard_log_page_size(log->cfg));

   shard_log_atomic_bool_set_once(&log->has_records);

   if (log->cfg->group_size_pages != UINT64_MAX) {
      uint64 added =
         state->blob_pages + (token->internal_offset == sizeof(shard_log_hdr));
      if (added != 0) {
         uint64 pages =
            __atomic_load_n(&group->estimated_pages, __ATOMIC_RELAXED);
         uint64 next;
         do {
            next = added > UINT64_MAX - pages ? UINT64_MAX : pages + added;
         } while (!__atomic_compare_exchange_n(&group->estimated_pages,
                                               &pages,
                                               next,
                                               FALSE,
                                               __ATOMIC_RELAXED,
                                               __ATOMIC_RELAXED));
         if (next >= log->cfg->group_size_pages) {
            uint64 target =
               __atomic_load_n(&log->automatic_target, __ATOMIC_RELAXED);
            while (target < ticket
                   && !__atomic_compare_exchange_n(&log->automatic_target,
                                                   &target,
                                                   ticket,
                                                   FALSE,
                                                   __ATOMIC_SEQ_CST,
                                                   __ATOMIC_RELAXED))
            {
            }
         }
      }
   }

   /* Consume the preparation and token before publishing the finished entry. */
   shard_log_prepared_state_deinit(prepared);
   token->log             = NULL;
   token->internal        = NULL;
   token->prepared        = NULL;
   token->owner_tid       = INVALID_TID;
   token->internal_ticket = 0;
   token->internal_offset = 0;

   /* Publish every staging-buffer write before allowing group graduation. */
   shard_log_unpin(log, tid, ticket);
}

/* Caller holds graduate_lock or durability_lock, excluding reclamation. */
static shard_log_group *
shard_log_find_group(shard_log *log, log_durable_ticket ticket)
{
   platform_assert(ticket > shard_log_durable_ticket_load(log));
   shard_log_group *group = __atomic_load_n(
      &log->ring.groups[ticket % SHARD_LOG_RING_SIZE], __ATOMIC_RELAXED);
   platform_assert(group != NULL && group->id == ticket);
   return group;
}

/* graduate_lock is held; the returned cursor is valid until it is released. */
static shard_log_group *
shard_log_find_next_group_to_graduate(shard_log         *log,
                                      log_durable_ticket next_ticket)
{
   shard_log_group *group = shard_log_find_group(log, next_ticket);
   platform_assert(group != NULL);
   platform_assert(group->state != SHARD_LOG_GROUP_OPEN);
   return group;
}

/* The other end of each handoff below may do I/O before it finishes. */
#define SHARD_LOG_WAITER YIELD_WAITER_WITH_BACKOFF(100, 3200)

/* Wait for every operation which selected this group before its cut. */
MIGHT_WAIT static void
shard_log_wait_for_operations(shard_log *log, log_durable_ticket ticket)
{
   yield_waiter waiter = SHARD_LOG_WAITER;
   // Another waiter might already have graduated and reused this slot.
   while (shard_log_graduated_ticket_load(log) < ticket
          && !shard_log_group_drained(log, ticket))
   {
      yield_wait(&waiter);
   }
}

/*
 * A make_durable_begin() caller which loses the installation claim may return
 * before the winner has published the cut. The terminal bit puts the
 * sealed state after every possible ticket, including the last one.
 */
MIGHT_WAIT static void
shard_log_wait_for_cut(shard_log *log, log_durable_ticket ticket)
{
   yield_waiter waiter = SHARD_LOG_WAITER;
   while (__atomic_load_n(&log->accepting.id, __ATOMIC_ACQUIRE) <= ticket) {
      yield_wait(&waiter);
   }
}

/* graduate_lock must be held. */
MIGHT_WAIT static platform_status
shard_log_graduate_group(shard_log *log, shard_log_group *group)
{
   platform_assert(group->close != SHARD_LOG_CLOSE_NONE);
   if (group->state == SHARD_LOG_GROUP_CLOSING) {
      shard_log_pack_open_buffers(log, group);
      group->state = SHARD_LOG_GROUP_PACKED;
   }
   if (group->state == SHARD_LOG_GROUP_PACKED) {
      // A retry reuses the packed layout and finishes any frozen image
      // that could not be enrolled for writeback on the previous pass.
      for (shard_log_buffer *b = group->final.next; b; b = b->next) {
         platform_status rc = shard_log_graduate_ordinary_buffer(log, group, b);
         if (!SUCCESS(rc)) {
            platform_error_log("shard_log_graduate_group: failed to flush "
                               "group %lu: %s\n",
                               group->id,
                               platform_status_to_string(rc));
            return rc;
         }
      }
      group->state = SHARD_LOG_GROUP_TERMINATING;
   }

   if (group->state == SHARD_LOG_GROUP_TERMINATING) {
      platform_status rc = shard_log_graduate_final_buffer(log, group);
      if (!SUCCESS(rc)) {
         platform_error_log("shard_log_graduate_group: failed to terminate "
                            "group %lu: %s\n",
                            group->id,
                            platform_status_to_string(rc));
         return rc;
      }
      group->state = SHARD_LOG_GROUP_DURABILITY_PENDING;
   }

   platform_assert(group->state == SHARD_LOG_GROUP_DURABILITY_PENDING);
   return STATUS_OK;
}

/*
 * Allocate log pages in group-id order.  Later groups may already contain
 * private staged records, but no page of N+1 is allocated until N's terminator
 * has obtained its permanent address and writeback receipt. Beyond required,
 * stop at the first pinned group or error. The caller can sync the prefix
 * that did graduate.
 */
static platform_status
shard_log_graduate_through(shard_log         *log,
                           log_durable_ticket required,
                           log_durable_ticket target)
{
   platform_assert(required <= target);
   /* The release publication makes an already-graduated target lock-free. */
   if (target <= shard_log_graduated_ticket_load(log)) {
      return STATUS_OK;
   }

   shard_log_wait_for_cut(log, required);

   /* Another waiter may have graduated the target while its cut was pending. */
   if (target <= shard_log_graduated_ticket_load(log)) {
      return STATUS_OK;
   }

   platform_mutex_lock(&log->graduate_lock);

   platform_status    rc        = STATUS_OK;
   log_durable_ticket graduated = shard_log_graduated_ticket_load(log);
   shard_log_group   *group     = NULL;
   if (graduated < target) {
      group = shard_log_find_next_group_to_graduate(log, graduated + 1);
   }

   while (graduated < target) {
      log_durable_ticket next_ticket = graduated + 1;
      platform_assert(group != NULL);
      platform_assert(group->id == next_ticket);

      if (!shard_log_group_drained(log, next_ticket)) {
         // A later writer can depend on completion of our own ticket.
         if (next_ticket > required) {
            break;
         }
         /*
          * Do not hold graduate_lock while draining the closed group. One of
          * its reserved writers may be blocked in this function helping finish
          * its predecessor before it can graduate a full buffer and consume
          * its reservation. Closed groups cannot acquire new reservations, so
          * it is safe to drop the driver lock, wait, and re-evaluate the
          * frontier.
          */
         platform_mutex_unlock(&log->graduate_lock);
         shard_log_wait_for_operations(log, next_ticket);
         platform_mutex_lock(&log->graduate_lock);
         graduated = shard_log_graduated_ticket_load(log);
         group     = graduated < target
                        ? shard_log_find_next_group_to_graduate(log, graduated + 1)
                        : NULL;
         continue;
      }

      // A late increment must fail validation for this ID. Only operations
      // that validated before the cut can have touched the closed group.
      debug_code(shard_log_run_test_hook(
         log, SHARD_LOG_TEST_GROUP_DRAINED, next_ticket));
      rc = shard_log_graduate_group(log, group);
      if (!SUCCESS(rc)) {
         // Leave a failed optional group in place for its own waiter.
         if (next_ticket > required) {
            rc = STATUS_OK;
         }
         break;
      }

      platform_assert(shard_log_graduated_ticket_load(log) == graduated);
      shard_log_graduated_ticket_store(log, next_ticket);

      graduated = next_ticket;
      group     = group->next;
   }

   platform_mutex_unlock(&log->graduate_lock);
   return rc;
}

/*
 * Publish and remove exactly the newly durable numeric prefix.
 * durability_lock is held and the device barrier has succeeded.
 */
MIGHT_WAIT static void
shard_log_publish_durable_prefix(shard_log         *log,
                                 log_durable_ticket previous_durable,
                                 log_durable_ticket target)
{
   platform_assert(previous_durable < target);
   platform_assert(previous_durable == shard_log_durable_ticket_load(log));

   platform_mutex_lock(&log->graduate_lock);

   shard_log_group *reclaim_head = log->groups_head;
   shard_log_group *remaining    = reclaim_head;
   for (log_durable_ticket ticket = previous_durable + 1; ticket <= target;
        ticket++)
   {
      platform_assert(remaining != NULL);
      platform_assert(remaining->id == ticket);
      platform_assert(remaining->state == SHARD_LOG_GROUP_DURABILITY_PENDING);
      shard_log_group_reset_writebacks(remaining);
      remaining = remaining->next;
   }
   log->groups_head = remaining;
   shard_log_durable_ticket_store(log, target);
   platform_mutex_unlock(&log->graduate_lock);

   /* The release publication above lets coalesced waiters return while this
    * caller performs allocation housekeeping on the now-detached objects. */
   while (reclaim_head != remaining) {
      shard_log_group *group = reclaim_head;
      reclaim_head           = group->next;
      group->next            = NULL;
      shard_log_put_unused_group(log, group);
   }
}

/* Wait/writeback/barrier half shared by ticket wait and seal. */
MIGHT_WAIT static platform_status
shard_log_wait_for_ticket_to_be_durable(shard_log         *log,
                                        log_durable_ticket target,
                                        bool32             coalesce)
{
   /* Release publication makes an already-durable target lock-free. */
   if (target <= shard_log_durable_ticket_load(log)) {
      return STATUS_OK;
   }

   // Only consider cuts published when this wait started. A terminal cut
   // closes the last group without installing a successor. Our own cut may
   // still be in progress, in which case we wait for it below.
   log_durable_ticket end = target;
   if (coalesce) {
      uint64 id     = __atomic_load_n(&log->accepting.id, __ATOMIC_ACQUIRE);
      uint64 closed = (id & SHARD_LOG_INSTALL_TERMINAL_BIT)
                         ? (id & SHARD_LOG_INSTALL_ID_MASK)
                         : id - 1;
      end           = MAX(target, closed);
   }
   platform_status rc = shard_log_graduate_through(log, target, end);
   if (!SUCCESS(rc)) {
      return rc;
   }

   /* Another waiter may have completed the target while we graduated it. */
   if (target <= shard_log_durable_ticket_load(log)) {
      return STATUS_OK;
   }

   platform_mutex_lock(&log->durability_lock);

   platform_status    result  = STATUS_OK;
   log_durable_ticket durable = shard_log_durable_ticket_load(log);
   if (durable < target) {
      // The lock excludes reclamation. Freeze the range of graduated
      // groups before traversing their immutable links in both passes.
      end = MIN(end, shard_log_graduated_ticket_load(log));
      platform_assert(end >= target);
      log_durable_ticket publish_through = end;
      shard_log_group   *first = shard_log_find_group(log, durable + 1);
      platform_assert(first != NULL);
      platform_assert(first->state == SHARD_LOG_GROUP_DURABILITY_PENDING);

      /*
       * Issue every needed retry before waiting for any group, preserving the
       * same all-I/O-first pipelining as writeback_set itself. Drain the
       * entire range even on failure. Only the first failed ticket limits
       * publication, and its error matters only if we need that ticket.
       */
      shard_log_group *group = first;
      for (log_durable_ticket ticket = durable + 1; ticket <= end; ticket++) {
         platform_assert(group != NULL);
         platform_assert(group->id == ticket);
         platform_assert(group->state == SHARD_LOG_GROUP_DURABILITY_PENDING);

         platform_status retry_rc = shard_log_group_retry_writebacks(group);
         if (!SUCCESS(retry_rc) && ticket <= publish_through) {
            publish_through = ticket - 1;
            result          = retry_rc;
         }
         group = group->next;
      }

      group = first;
      for (log_durable_ticket ticket = durable + 1; ticket <= end; ticket++) {
         platform_assert(group != NULL);
         platform_assert(group->id == ticket);

         platform_status wait_rc = shard_log_group_wait_for_writebacks(group);
         if (!SUCCESS(wait_rc) && ticket <= publish_through) {
            publish_through = ticket - 1;
            result          = wait_rc;
         }
         group = group->next;
      }

      if (publish_through >= target) {
         result = cache_durable_barrier(log->cc);
         if (SUCCESS(result)) {
            shard_log_publish_durable_prefix(log, durable, publish_through);
         }
      }
   }

   platform_mutex_unlock(&log->durability_lock);
   return result;
}

static log_durable_ticket
shard_log_pin_if_full(log_handle *logh)
{
   shard_log *log = (shard_log *)logh;
   uint64     id  = __atomic_load_n(&log->accepting.id, __ATOMIC_ACQUIRE);
   if (id & SHARD_LOG_INSTALL_TERMINAL_BIT) {
      return 0;
   }

   // Count the open group too. Durability may have advanced past the
   // sampled ID while we were reading the two frontiers.
   uint64 durable = shard_log_durable_ticket_load(log);
   if (id <= durable || id - durable < SHARD_LOG_RING_SIZE) {
      return 0;
   }
   shard_log_handle_ref_acquire(log);
   return id - 1;
}

static log_durable_ticket
shard_log_pin_for_retry(log_handle *logh)
{
   shard_log *log = (shard_log *)logh;
   // A failed sync can leave the backlog above the pacing threshold
   // with no queued task to drain it. Only retry when the owner appears
   // to be alone. A racing new waiter can safely share this ticket.
   if (__atomic_load_n(&log->handle_refs, __ATOMIC_ACQUIRE) != 1) {
      return 0;
   }
   uint64 id = __atomic_load_n(&log->accepting.id, __ATOMIC_ACQUIRE);
   if ((id & SHARD_LOG_INSTALL_TERMINAL_BIT)
       || id - 1 <= shard_log_durable_ticket_load(log))
   {
      return 0;
   }
   shard_log_handle_ref_acquire(log);
   return id - 1;
}

/*
 * Finish the cut or share another installer's ticket. The caller dropped its
 * temporary pin, so look up the group again only after winning the claim.
 * The claim protects the group until publication.
 */
MIGHT_WAIT static platform_status
shard_log_cut(shard_log *log, uint64 target, log_cut_mode mode)
{
   if (__atomic_load_n(&log->install.state, __ATOMIC_SEQ_CST) != target) {
      return STATUS_OK;
   }

   // Include the open group in the ring. Its successor cannot reuse a slot
   // until the previous occupant is durable. A successful claim proves the
   // target is still current, and durable_ticket only increases.
   platform_assert(target < SHARD_LOG_INSTALL_ID_MASK);
   uint64 durable = shard_log_durable_ticket_load(log);
   if (durable >= target) {
      return STATUS_OK;
   }
   // target - durable counts pending groups *after* this cut. Check the
   // exact ticket we will claim so concurrent submitters cannot overshoot.
   uint64 limit = SHARD_LOG_RING_SIZE - 1;
   if (mode == LOG_CUT_PACED) {
      limit = SHARD_LOG_PACE_START;
   } else if (mode == LOG_CUT_ASYNC) {
      limit = SHARD_LOG_ASYNC_LIMIT;
   }
   shard_log_group *candidate = NULL;
   platform_status  rc        = target - durable > limit
                                   ? STATUS_BUSY
                                   : shard_log_allocate_group(log, &candidate);
   if (!SUCCESS(rc)) {
      // A concurrent installer has an infallible path to this ticket.
      return __atomic_load_n(&log->install.state, __ATOMIC_SEQ_CST) == target
                ? rc
                : STATUS_OK;
   }

   uint64 expected = target;
   if (!__atomic_compare_exchange_n(&log->install.state,
                                    &expected,
                                    target + 1,
                                    FALSE,
                                    __ATOMIC_SEQ_CST,
                                    __ATOMIC_SEQ_CST))
   {
      shard_log_put_unused_group(log, candidate);
      return STATUS_OK;
   }

   shard_log_group *current = shard_log_accepting_group(log);
   platform_assert(current->id == target
                   && current->state == SHARD_LOG_GROUP_OPEN);
   current->state = SHARD_LOG_GROUP_CLOSING;
   current->close = SHARD_LOG_CLOSE_GROUP;
   candidate->id  = target + 1;
   current->next  = candidate;
   __atomic_store_n(&log->ring.groups[candidate->id % SHARD_LOG_RING_SIZE],
                    candidate,
                    __ATOMIC_RELAXED);
   debug_code(shard_log_run_test_hook(
      log, SHARD_LOG_TEST_BEFORE_PUBLISH, candidate->id));
   __atomic_store_n(&log->accepting.id, candidate->id, __ATOMIC_SEQ_CST);
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_make_durable_begin(log_handle         *logh,
                             log_durable_ticket *ticket_out,
                             log_cut_mode        mode)
{
   platform_assert(ticket_out != NULL);
   *ticket_out    = 0;
   shard_log *log = (shard_log *)logh;
   threadid   tid = platform_get_tid();
   platform_assert(!shard_log_has_reservation(log, tid),
                   "a barrier cannot wait on its own reservation");

   log_durable_ticket target;
   shard_log_group *current = shard_log_publish_reservation(log, tid, &target);
   if (current != NULL) {
      bool32 used = shard_log_atomic_bool_load(&current->ever_used);
      shard_log_unpin(log, tid, target);
      if (used) {
         platform_status rc = shard_log_cut(log, target, mode);
         if (!SUCCESS(rc)) {
            return rc;
         }
      } else {
         target--;
      }
   }
   shard_log_handle_ref_acquire(log);
   *ticket_out = target;
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_make_durable_wait(log_handle        *logh,
                            log_durable_ticket ticket,
                            bool32             coalesce)
{
   shard_log      *log = (shard_log *)logh;
   platform_status rc =
      shard_log_wait_for_ticket_to_be_durable(log, ticket, coalesce);
   shard_log_handle_ref_release(log);
   return rc;
}

MIGHT_WAIT platform_status
shard_log_seal(log_handle *logh)
{
   shard_log         *log    = (shard_log *)logh;
   yield_waiter       waiter = SHARD_LOG_WAITER;
   log_durable_ticket target;
   threadid           tid = platform_get_tid();

   platform_assert(
      !shard_log_has_reservation(log, tid),
      "log_seal cannot wait on its calling thread's write reservation");

   while (TRUE) {
      shard_log_group *current =
         shard_log_publish_reservation(log, tid, &target);
      if (current == NULL) {
         break;
      }
      uint64 expected = target;
      uint64 terminal = SHARD_LOG_INSTALL_TERMINAL_BIT | target;
      if (__atomic_compare_exchange_n(&log->install.state,
                                      &expected,
                                      terminal,
                                      FALSE,
                                      __ATOMIC_SEQ_CST,
                                      __ATOMIC_SEQ_CST))
      {
         current->state = SHARD_LOG_GROUP_CLOSING;
         current->close = SHARD_LOG_CLOSE_STREAM;
         shard_log_unpin(log, tid, target);
         // Sealing needs no successor, even if the ring is full.
         __atomic_store_n(&log->accepting.id, terminal, __ATOMIC_SEQ_CST);
         break;
      }
      shard_log_unpin(log, tid, target);
      yield_wait(&waiter);
   }

   return shard_log_wait_for_ticket_to_be_durable(log, target, FALSE);
}

/* Final destruction, called by the thread which releases the last handle ref.
 */
static void
shard_log_destroy(shard_log *log)
{
   mini_release(&log->mini);

   for (size_t i = 0; i < SHARD_LOG_REF_STRIPES; i++) {
      shard_log_writer *writer = log->writers[i];
      while (writer != NULL) {
         shard_log_writer *next = writer->next;
         platform_assert(!writer->busy);
         shard_log_buffer_free(log, writer->fresh);
         shard_log_buffer_free(log, writer->spare);
         platform_free(log->heap_id, writer);
         writer = next;
      }
   }

   shard_log_group *group = log->groups_head;
   while (group != NULL) {
      shard_log_group *next = group->next;
      shard_log_group_free(log, group);
      group = next;
   }
   group = log->reusable_pool;
   while (group != NULL) {
      shard_log_group *next = group->pool_next;
      shard_log_group_free(log, group);
      group = next;
   }
   group = log->emergency_pool;
   while (group != NULL) {
      shard_log_group *next = group->pool_next;
      shard_log_group_free(log, group);
      group = next;
   }

   platform_mutex_destroy(&log->durability_lock);
   platform_mutex_destroy(&log->graduate_lock);
   platform_mutex_destroy(&log->group_pool_lock);

   /*
    * The handle's mini-allocator reference is dropped last. If the owner has
    * already released the log_head, this deallocates the stream, so all staged
    * page handles and unused reserve extents must be released first.
    */
   (void)mini_dec_ref(log->cc, log->meta_head, PAGE_TYPE_LOG);
   platform_free(log->heap_id, log);
}

MIGHT_WAIT static void
shard_log_deinit(log_handle *logh)
{
   shard_log *log = (shard_log *)logh;

   debug_code(for (uint64 i = 0; i < SHARD_LOG_RING_SIZE; i++) {
      platform_assert(shard_log_group_drained(log, i),
                      "log_deinit with an unconsumed operation");
   });
   debug_assert(
      !__atomic_exchange_n(&log->owner_released, TRUE, __ATOMIC_ACQ_REL),
      "log owner reference consumed more than once");
   shard_log_handle_ref_release(log);
}

void
shard_log_dec_ref(cache *cc, const log_head *segment)
{
   if (segment->meta_addr == 0) {
      return;
   }
   /*
    * The live handle holds an independent mini-allocator reference. A split
    * make-durable ticket keeps that handle alive, so the owner may release the
    * head while a ticket is waiting.
    */
   (void)mini_dec_ref(cc, segment->meta_addr, PAGE_TYPE_LOG);
}

static log_head
shard_log_get_head(log_handle *logh)
{
   shard_log *log = (shard_log *)logh;
   return (log_head){
      .addr           = log->addr,
      .meta_addr      = log->meta_head,
      .nonce          = log->nonce,
      .checksum_seed  = log->cfg->seed,
      .format_version = SHARD_LOG_FORMAT_VERSION,
   };
}

static bool32
shard_log_valid(shard_log_config *cfg, page_handle *page, log_nonce nonce)
{
   shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
   return log_nonce_is_equal(hdr->nonce, nonce)
          && platform_checksum_is_equal(hdr->checksum,
                                        shard_log_checksum(cfg, page));
}

static uint64
shard_log_next_extent_addr(shard_log_config *cfg, page_handle *page)
{
   shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
   return hdr->next_extent_addr;
}

/* The base address of the extent holding addr. */
static uint64
shard_log_extent_base(cache *cc, uint64 addr)
{
   return allocator_config_extent_base_addr(
      allocator_get_config(cache_get_allocator(cc)), addr);
}

/*
 * Could addr be the base address of a log extent on this device?
 *
 * next_extent_addr is read out of a page that a crash may have left holding
 * anything at all, so it is checked against the device geometry before it is
 * followed; once the walk lands on a page, its nonce and checksum are what
 * vouch for the contents.
 *
 * Deliberately not a refcount test.  Crash recovery walks a stream precisely in
 * order to rebuild the refcount map, so the walk must not consult the map it is
 * about to populate -- and before allocator_recovery_begin() there is no map to
 * consult: rc_allocator leaves it NULL until then, so asking would fault.
 */
static bool32
shard_log_valid_extent_addr(cache *cc, shard_log_config *cfg, uint64 addr)
{
   uint64 extent_size = shard_log_extent_size(cfg);
   uint64 capacity    = allocator_get_capacity(cache_get_allocator(cc));

   return addr != 0 && addr % extent_size == 0
          && addr <= capacity - extent_size;
}

/*
 * Snapshot which complete pages of an extent may be read from the backing
 * store.  Query every page rather than assuming a readable prefix: the current
 * file backend has prefix-shaped EOF, but the abstract interface also permits
 * backends with holes.
 */
MIGHT_SPIN static platform_status
shard_log_extent_readable_pages(cache            *cc,
                                shard_log_config *cfg,
                                uint64            extent_addr,
                                bool32 readable_pages[MAX_PAGES_PER_EXTENT])
{
   uint64 pages_per_extent = shard_log_pages_per_extent(cfg);
   uint64 page_size        = shard_log_page_size(cfg);
   platform_assert(pages_per_extent <= MAX_PAGES_PER_EXTENT);

   for (uint64 i = 0; i < pages_per_extent; i++) {
      uint64          page_addr = extent_addr + i * page_size;
      platform_status rc =
         cache_range_is_readable(cc, page_addr, page_size, &readable_pages[i]);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   return STATUS_OK;
}

/* Issue every safe prefetch before the caller starts waiting on cache_get(). */
MIGHT_WAIT static void
shard_log_prefetch_readable_pages(
   cache            *cc,
   shard_log_config *cfg,
   uint64            extent_addr,
   const bool32      readable_pages[MAX_PAGES_PER_EXTENT])
{
   uint64 pages_per_extent = shard_log_pages_per_extent(cfg);
   uint64 page_size        = shard_log_page_size(cfg);
   bool32 all_readable     = TRUE;

   for (uint64 i = 0; i < pages_per_extent; i++) {
      all_readable &= readable_pages[i];
   }
   if (all_readable) {
      cache_prefetch(cc, extent_addr, PAGE_TYPE_LOG);
      return;
   }

   for (uint64 i = 0; i < pages_per_extent; i++) {
      if (readable_pages[i]) {
         cache_prefetch_page(cc, extent_addr + i * page_size, PAGE_TYPE_LOG);
      }
   }
}

MIGHT_WAIT static platform_status
shard_log_recover_page_blob_allocations(cache            *cc,
                                        shard_log_config *cfg,
                                        page_handle      *page,
                                        uint64  first_needed_generation,
                                        uint64 *first_invalid_group)
{
   shard_log_hdr  *hdr = (shard_log_hdr *)page_handle_data(page);
   log_entry      *le  = first_log_entry(page_handle_data(page));
   platform_status rc  = STATUS_OK;
   for (uint64 i = 0; i < hdr->num_entries; i++) {
      if (le->memtable_generation >= first_needed_generation) {
         key    stored_key = log_entry_key(le);
         slice  descriptors[2];
         uint64 count = 0;
         if (stored_key.is_blob) {
            descriptors[count++] = key_slice(stored_key);
         }
         if (log_entry_message_is_blob(le)) {
            descriptors[count++] = message_slice(log_entry_message(cc, le));
         }
         for (uint64 j = 0; j < count; j++) {
            rc = blob_recover_allocations(cc, descriptors[j]);
            if (STATUS_IS_EQ(rc, STATUS_INVALID_STATE)
                || STATUS_IS_EQ(rc, STATUS_IO_ERROR))
            {
               *first_invalid_group = MIN(*first_invalid_group, hdr->group_id);
               rc                   = STATUS_OK;
            } else if (!SUCCESS(rc)) {
               return rc;
            }
         }
      }
      le = (log_entry *)((char *)le + sizeof_log_entry(le));
   }
   return STATUS_OK;
}

platform_status
shard_log_recover_allocations(cache *cc, shard_log_config *cfg, log_head head)
{
   uint64 first_invalid_group;
   return shard_log_recover_allocations_from(
      cc, cfg, head, 0, &first_invalid_group);
}

platform_status
shard_log_recover_allocations_from(cache            *cc,
                                   shard_log_config *cfg,
                                   log_head          head,
                                   uint64            first_needed_generation,
                                   uint64           *first_invalid_group)
{
   *first_invalid_group = UINT64_MAX;
   if (head.addr == 0) {
      return STATUS_OK; // no such log
   }
   platform_status rc = shard_log_validate_format_version(head.format_version);
   if (!SUCCESS(rc)) {
      return rc;
   }
   shard_log_config read_cfg = *cfg;
   read_cfg.seed             = head.checksum_seed;
   cfg                       = &read_cfg;

   /*
    * The metadata head sits in an extent of its own, allocated before the mini
    * allocator that owns the data extents (see shard_log_init()), so the
    * page-header chain never reaches it.  It has to be recorded on its own or
    * the extent is left looking free while the durable record still names it.
    */
   allocator *al        = cache_get_allocator(cc);
   uint64     meta_base = shard_log_extent_base(cc, head.meta_addr);
   rc = allocator_recovery_record_reference(al, meta_base, PAGE_TYPE_LOG);
   if (!SUCCESS(rc)) {
      return rc;
   }

   uint64                  extent_addr = head.addr;
   shard_log_page_sequence sequence    = {0};
   while (shard_log_valid_extent_addr(cc, cfg, extent_addr)) {
      /*
       * Record the current extent before cache_get(): the map being rebuilt
       * does not yet permit reads from it.  This also records a wholly
       * unreadable successor of an unsealed stream, protecting its unused
       * reserve until replay completes. A sealed stream's end marker stops
       * the walk before its released reserve, which may have been reused.
       */
      rc = allocator_recovery_record_reference(al, extent_addr, PAGE_TYPE_LOG);
      if (!SUCCESS(rc)) {
         return rc;
      }

      bool32 readable_pages[MAX_PAGES_PER_EXTENT];
      rc =
         shard_log_extent_readable_pages(cc, cfg, extent_addr, readable_pages);
      if (!SUCCESS(rc)) {
         return rc;
      }
      shard_log_prefetch_readable_pages(cc, cfg, extent_addr, readable_pages);

      uint64 next_extent_addr = 0;
      uint64 pages_per_extent = shard_log_pages_per_extent(cfg);
      uint64 page_size        = shard_log_page_size(cfg);
      for (uint64 i = 0; i < pages_per_extent; i++) {
         if (!readable_pages[i]) {
            continue;
         }

         uint64       page_addr = extent_addr + i * page_size;
         page_handle  page_storage;
         page_handle *page = &page_storage;
         rc = cache_get(cc, page_addr, TRUE, PAGE_TYPE_LOG, page);
         if (!SUCCESS(rc)) {
            return rc;
         }
         bool32 ends_stream = FALSE;
         if (shard_log_valid(cfg, page, head.nonce)) {
            rc = shard_log_validate_page_records(cc, cfg, page);
            if (SUCCESS(rc)) {
               shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
               rc                 = shard_log_validate_page_sequence(
                  &sequence, hdr, page_addr, FALSE);
            }
            if (SUCCESS(rc)) {
               /* The latest valid page has the newest successor link. */
               next_extent_addr = shard_log_next_extent_addr(cfg, page);
               /* Include valid pages in a trailing incomplete group. */
               rc = shard_log_recover_page_blob_allocations(
                  cc, cfg, page, first_needed_generation, first_invalid_group);
               ends_stream =
                  (((shard_log_hdr *)page_handle_data(page))->pages_in_group
                   & SHARD_LOG_END_OF_STREAM)
                  != 0;
            }
         }
         cache_unget(cc, page);
         if (!SUCCESS(rc)) {
            return rc;
         }
         if (ends_stream) {
            return STATUS_OK;
         }
      }
      extent_addr = next_extent_addr;
   }

   return STATUS_OK;
}

/*
 * Bytes appended to the stream so far.  The mini-allocator already tracks the
 * extents it has handed out across all of the stream's batches (data and blob),
 * counting each as it is reserved -- the same measure memtable_is_full() uses
 * for a memtable.  Subtracting the fixed overhead recorded at init means a
 * fresh stream reports 0, so a caller comparing against a threshold cannot be
 * tricked into rotating a stream that has had nothing written to it.
 */
static uint64
shard_log_get_size(log_handle *logh)
{
   shard_log *log = (shard_log *)logh;
   return (mini_num_extents(&log->mini) - log->initial_extents)
          * shard_log_extent_size(log->cfg);
}

static bool32
shard_log_is_empty(log_handle *logh)
{
   shard_log *log = (shard_log *)logh;
   return !shard_log_atomic_bool_load(&log->has_records);
}

/* Compare IDs instead of dereferencing the accepting group: durability may
 * reclaim a group concurrently. Delayed writers can publish an older target,
 * which must not trigger an unnecessary cut of the successor. */
static bool32
shard_log_group_size_reached(log_handle *logh)
{
   shard_log *log = (shard_log *)logh;
   uint64 target  = __atomic_load_n(&log->automatic_target, __ATOMIC_RELAXED);
   return target >= __atomic_load_n(&log->accepting.id, __ATOMIC_RELAXED);
}

static log_ops shard_log_ops = {
   .write_prepare          = shard_log_write_prepare,
   .write_prepared_message = shard_log_write_prepared_message,
   .write_abort            = shard_log_write_abort,
   .write_reserve          = shard_log_write_reserve,
   .write_finish           = shard_log_write_finish,
   .pin_if_full            = shard_log_pin_if_full,
   .pin_for_retry          = shard_log_pin_for_retry,
   .make_durable_begin     = shard_log_make_durable_begin,
   .make_durable_wait      = shard_log_make_durable_wait,
   .seal                   = shard_log_seal,
   .deinit                 = shard_log_deinit,
   .head                   = shard_log_get_head,
   .is_empty               = shard_log_is_empty,
   .group_size_reached     = shard_log_group_size_reached,
   .size                   = shard_log_get_size,
};

static void
shard_log_cleanup_failed_init(shard_log *log)
{
   if (log->groups_head != NULL) {
      shard_log_group_free(log, log->groups_head);
      log->groups_head = NULL;
   }
   while (log->emergency_pool != NULL) {
      shard_log_group *emergency = log->emergency_pool;
      log->emergency_pool        = emergency->pool_next;
      emergency->pool_next       = NULL;
      shard_log_group_free(log, emergency);
   }
   platform_mutex_destroy(&log->durability_lock);
   platform_mutex_destroy(&log->graduate_lock);
   platform_mutex_destroy(&log->group_pool_lock);
}

MIGHT_WAIT static platform_status
shard_log_init(shard_log        *log,
               cache            *cc,
               shard_log_config *cfg,
               platform_heap_id  hid)
{
   memset(log, 0, sizeof(shard_log));
   log->cc        = cc;
   log->cfg       = cfg;
   log->heap_id   = hid;
   log->super.ops = &shard_log_ops;

   platform_status rc = platform_random_bytes(&log->nonce, sizeof(log->nonce));
   if (!SUCCESS(rc)) {
      platform_error_log("shard_log_init: failed to generate log nonce: %s\n",
                         platform_status_to_string(rc));
      return rc;
   }

   rc = platform_mutex_init(&log->group_pool_lock, 0, hid);
   if (!SUCCESS(rc)) {
      return rc;
   }
   rc = platform_mutex_init(&log->graduate_lock, 0, hid);
   if (!SUCCESS(rc)) {
      platform_mutex_destroy(&log->group_pool_lock);
      return rc;
   }
   rc = platform_mutex_init(&log->durability_lock, 0, hid);
   if (!SUCCESS(rc)) {
      platform_mutex_destroy(&log->graduate_lock);
      platform_mutex_destroy(&log->group_pool_lock);
      return rc;
   }

   shard_log_group *current = shard_log_group_malloc(log, FALSE);
   if (current == NULL) {
      platform_mutex_destroy(&log->durability_lock);
      platform_mutex_destroy(&log->graduate_lock);
      platform_mutex_destroy(&log->group_pool_lock);
      return STATUS_NO_MEMORY;
   }
   current->id      = SHARD_LOG_FIRST_GROUP_ID;
   log->groups_head = current;
   log->ring.groups[current->id % SHARD_LOG_RING_SIZE] = current;
   __atomic_store_n(&log->accepting.id, current->id, __ATOMIC_RELAXED);
   __atomic_store_n(&log->install.state, current->id, __ATOMIC_RELAXED);

   for (uint64 i = 0; i < SHARD_LOG_NUM_EMERGENCY_GROUPS; i++) {
      shard_log_group *emergency = shard_log_group_malloc(log, TRUE);
      if (emergency == NULL) {
         shard_log_cleanup_failed_init(log);
         return STATUS_NO_MEMORY;
      }
      emergency->pool_next = log->emergency_pool;
      log->emergency_pool  = emergency;
   }

   allocator *al = cache_get_allocator(cc);
   rc            = allocator_alloc(al, &log->meta_head, PAGE_TYPE_LOG);
   if (!SUCCESS(rc)) {
      shard_log_cleanup_failed_init(log);
      return rc;
   }

   rc = mini_init_with_types(&log->mini,
                             cc,
                             log->meta_head,
                             0,
                             NUM_BLOB_BATCHES + 1,
                             PAGE_TYPE_LOG,
                             shard_log_page_type_table,
                             &log->addr);
   if (!SUCCESS(rc)) {
      refcount ref = allocator_dec_ref(al, log->meta_head, PAGE_TYPE_LOG);
      platform_assert(ref == AL_NO_REFS);
      cache_extent_discard(cc, log->meta_head, PAGE_TYPE_LOG);
      ref = allocator_dec_ref(al, log->meta_head, PAGE_TYPE_LOG);
      platform_assert(ref == AL_FREE);
      log->meta_head = 0;
      shard_log_cleanup_failed_init(log);
      return rc;
   }
   /*
    * mini_init's initial external reference belongs to the log_head owner.
    * Keep a second reference for the live handle, so handle_refs can extend
    * both the in-memory and allocation lifetimes without per-ticket refcount
    * traffic.
    */
   rc = mini_inc_ref(cc, log->meta_head);
   if (!SUCCESS(rc)) {
      mini_release(&log->mini);
      (void)mini_dec_ref(cc, log->meta_head, PAGE_TYPE_LOG);
      log->meta_head = 0;
      shard_log_cleanup_failed_init(log);
      return rc;
   }
   // platform_default_log("addr: %lu meta_head: %lu\n", log->addr,
   // log->meta_head);

   // Baseline for shard_log_get_size(): the stream's fixed overhead.
   log->initial_extents = mini_num_extents(&log->mini);
   __atomic_store_n(&log->handle_refs, 1, __ATOMIC_RELAXED);

   return STATUS_OK;
}

platform_status
shard_log_create(cache            *cc,
                 shard_log_config *cfg,
                 platform_heap_id  hid,
                 log_handle      **log_out)
{
   if (log_out == NULL) {
      return STATUS_BAD_PARAM;
   }
   *log_out = NULL;

   shard_log *slog = TYPED_MALLOC(hid, slog);
   if (slog == NULL) {
      platform_error_log("shard_log_create: failed to allocate shard_log\n");
      return STATUS_NO_MEMORY;
   }
   // The heap is remembered in the log so that log_deinit() can free the handle
   // and its staging buffers without the caller touching platform_free().
   platform_status rc = shard_log_init(slog, cc, cfg, hid);
   if (!SUCCESS(rc)) {
      platform_error_log("shard_log_create: shard_log_init failed: %s\n",
                         platform_status_to_string(rc));
      platform_free(hid, slog);
      return rc;
   }
   *log_out = (log_handle *)slog;
   return STATUS_OK;
}

static int
shard_log_compare(const void *p1, const void *p2, void *unused)
{
   log_entry **le1 = (log_entry **)p1;
   log_entry **le2 = (log_entry **)p2;

   if ((*le1)->memtable_generation < (*le2)->memtable_generation) {
      return -1;
   }
   if ((*le1)->memtable_generation > (*le2)->memtable_generation) {
      return 1;
   }
   if ((*le1)->leaf_generation < (*le2)->leaf_generation) {
      return -1;
   }
   if ((*le1)->leaf_generation > (*le2)->leaf_generation) {
      return 1;
   }
   return 0;
}

static void
shard_log_iterator_curr(iterator *itorh, key *curr_key, message *msg)
{
   shard_log_iterator *itor = (shard_log_iterator *)itorh;
   *curr_key                = log_entry_key(itor->entries[itor->pos]);
   if (curr_key->is_blob) {
      *curr_key = key_create_from_slice(
         FALSE, writable_buffer_to_slice(&itor->key_buffer));
   }
   *msg = log_entry_message(itor->cc, itor->entries[itor->pos]);
}

static void
shard_log_iterator_curr_generations(log_iterator *itorh,
                                    uint64       *memtable_generation,
                                    uint64       *leaf_generation)
{
   shard_log_iterator *itor = (shard_log_iterator *)itorh;
   platform_assert(itor->pos < itor->num_entries);
   *memtable_generation = itor->entries[itor->pos]->memtable_generation;
   *leaf_generation     = itor->entries[itor->pos]->leaf_generation;
}

static bool32
shard_log_iterator_can_prev(iterator *itorh)
{
   shard_log_iterator *itor = (shard_log_iterator *)itorh;
   return itor->pos >= 0;
}

static bool32
shard_log_iterator_can_next(iterator *itorh)
{
   shard_log_iterator *itor = (shard_log_iterator *)itorh;
   return itor->pos < itor->num_entries;
}

MIGHT_WAIT static platform_status
shard_log_iterator_load_key(shard_log_iterator *itor)
{
   if (itor->pos < itor->num_entries) {
      key stored_key = log_entry_key(itor->entries[itor->pos]);
      if (stored_key.is_blob) {
         return blob_materialize_full(
            itor->cc, key_slice(stored_key), &itor->key_buffer);
      }
   }
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_iterator_next(iterator *itorh)
{
   shard_log_iterator *itor = (shard_log_iterator *)itorh;
   itor->pos++;
   return shard_log_iterator_load_key(itor);
}

/*
 *-----------------------------------------------------------------------------
 * shard_log_config_init --
 *
 *      Initialize shard_log config values
 *-----------------------------------------------------------------------------
 */
void
shard_log_config_init(shard_log_config *log_cfg,
                      cache_config     *cache_cfg,
                      data_config      *data_cfg)
{
   ZERO_CONTENTS(log_cfg);
   log_cfg->cache_cfg        = cache_cfg;
   log_cfg->data_cfg         = data_cfg;
   log_cfg->seed             = HASH_SEED;
   log_cfg->group_size_pages = SHARD_LOG_DEFAULT_GROUP_SIZE_PAGES;
   log_cfg->blob_cfg         = (mini_blob_config){
              .page_batch               = 1,
              .subpage_batch            = 2,
              .alignment                = cache_config_page_size(cache_cfg),
              .blob_max_descriptor_size = BLOB_DEFAULT_MAX_DESCRIPTOR_SIZE,
   };
}

void
shard_log_print(shard_log *log)
{
   cache                  *cc               = log->cc;
   uint64                  extent_addr      = log->addr;
   shard_log_config       *cfg              = log->cfg;
   log_nonce               nonce            = log->nonce;
   data_config            *dcfg             = cfg->data_cfg;
   uint64                  pages_per_extent = shard_log_pages_per_extent(cfg);
   allocator              *al               = cache_get_allocator(cc);
   shard_log_page_sequence sequence         = {0};

   while (extent_addr != 0 && allocator_get_refcount(al, extent_addr) > 0) {
      cache_prefetch(cc, extent_addr, PAGE_TYPE_LOG);
      uint64 next_extent_addr = 0;
      for (uint64 i = 0; i < pages_per_extent; i++) {
         uint64          page_addr = extent_addr + i * shard_log_page_size(cfg);
         page_handle     page_storage;
         page_handle    *page = &page_storage;
         platform_status get_rc =
            cache_get(cc, page_addr, TRUE, PAGE_TYPE_LOG, page);
         if (!SUCCESS(get_rc)) {
            platform_error_log("cannot read log page %lu: %s\n",
                               page_addr,
                               platform_status_to_string(get_rc));
            return;
         }
         if (shard_log_valid(cfg, page, nonce)) {
            next_extent_addr   = shard_log_next_extent_addr(cfg, page);
            platform_status rc = shard_log_validate_page_records(cc, cfg, page);
            shard_log_hdr  *hdr = (shard_log_hdr *)page_handle_data(page);
            if (SUCCESS(rc)) {
               rc = shard_log_validate_page_sequence(
                  &sequence, hdr, page_addr, TRUE);
            }
            if (!SUCCESS(rc)) {
               platform_error_log("invalid log records on page %lu\n",
                                  page_addr);
               cache_unget(cc, page);
               return;
            }
            log_entry *le = first_log_entry(page_handle_data(page));
            for (uint64 entry_no = 0; entry_no < hdr->num_entries; entry_no++) {
               platform_default_log(
                  "%s -- %s%s : memtable=%lu leaf=%lu\n",
                  log_entry_key(le).is_blob
                     ? "(blob key)"
                     : key_string(dcfg, log_entry_key(le)),
                  log_entry_message_is_blob(le) ? "(blob) " : "",
                  message_string(dcfg, log_entry_message(cc, le)),
                  le->memtable_generation,
                  le->leaf_generation);
               le = (log_entry *)((char *)le + sizeof_log_entry(le));
            }
         }
         cache_unget(cc, page);
      }
      extent_addr = next_extent_addr;
   }
}

static void
shard_log_iterator_deinit(log_iterator *itorh)
{
   shard_log_iterator *itor = (shard_log_iterator *)itorh;
   platform_heap_id    hid  = itor->heap_id;
   if (itor->contents != NULL) {
      platform_free(hid, itor->contents);
   }
   if (itor->entries != NULL) {
      platform_free(hid, itor->entries);
   }
   writable_buffer_deinit(&itor->key_buffer);
   platform_free(hid, itor); // the handle, from shard_log_iterator_create()
}

static const iterator_ops shard_log_iterator_ops = {
   .curr     = shard_log_iterator_curr,
   .can_prev = shard_log_iterator_can_prev,
   .can_next = shard_log_iterator_can_next,
   .next     = shard_log_iterator_next,
   .print    = NULL,
};

/*
 * TRUE only when the accepted records run to a page marked as ending a sealed
 * stream.  FALSE for a live stream, and for one whose tail was lost -- in which
 * case the records yielded are still a valid prefix, but nothing written after
 * this stream may be replayed on top of them.
 */
static bool32
shard_log_iterator_stream_complete(log_iterator *itorh)
{
   shard_log_iterator *itor = (shard_log_iterator *)itorh;
   return itor->stream_complete;
}

static const log_iterator_ops shard_log_log_iterator_ops = {
   .curr_generations = shard_log_iterator_curr_generations,
   .deinit           = shard_log_iterator_deinit,
   .stream_complete  = shard_log_iterator_stream_complete,
};

static platform_status
shard_log_iterator_accept_group(shard_log_iterator *itor,
                                uint64              group_pages,
                                uint64              group_entries,
                                uint64              group_contents_size,
                                uint64             *num_valid_pages,
                                uint64             *contents_size)
{
   if (group_pages > UINT64_MAX - *num_valid_pages
       || group_entries > UINT64_MAX - itor->num_entries
       || group_contents_size > UINT64_MAX - *contents_size)
   {
      return STATUS_LIMIT_EXCEEDED;
   }

   uint64 new_num_entries   = itor->num_entries + group_entries;
   uint64 new_contents_size = *contents_size + group_contents_size;
   if (new_num_entries > SIZE_MAX / sizeof(*itor->entries)
       || new_contents_size > SIZE_MAX)
   {
      return STATUS_LIMIT_EXCEEDED;
   }

   *num_valid_pages += group_pages;
   itor->num_entries = new_num_entries;
   *contents_size    = new_contents_size;
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_iterator_init(cache              *cc,
                        shard_log_config   *cfg,
                        platform_heap_id    hid,
                        uint64              addr,
                        log_head            head,
                        uint64              first_needed_generation,
                        uint64              first_invalid_group,
                        shard_log_iterator *itor)
{
   page_handle     page_storage;
   page_handle    *page = &page_storage;
   uint64          i;
   uint64          pages_per_extent = shard_log_pages_per_extent(cfg);
   uint64          page_addr;
   uint64          num_valid_pages = 0;
   uint64          extent_addr;
   uint64          next_extent_addr;
   uint64          contents_size = 0;
   platform_status rc;
   bool32          readable_pages[MAX_PAGES_PER_EXTENT];

   memset(itor, 0, sizeof(shard_log_iterator));
   writable_buffer_init(&itor->key_buffer, hid);
   itor->super.super.ops = &shard_log_iterator_ops;     // generic iterator
   itor->super.ops       = &shard_log_log_iterator_ops; // log_iterator
   itor->heap_id         = hid;
   itor->cc              = cc;
   itor->read_cfg        = *cfg;
   itor->read_cfg.seed   = head.checksum_seed;
   cfg                   = &itor->read_cfg;
   itor->cfg             = cfg;
   log_nonce  nonce      = head.nonce;
   allocator *al         = cache_get_allocator(cc);

   /*
    * First pass: work out how much of the stream is replayable.
    *
    * Only whole groups may be replayed, and only an unbroken run of them from
    * the start: a group that is intact but follows a broken one cannot be
    * applied, because the records in between are missing and the result would
    * not be a prefix of anything that happened.
    *
    * A group is intact when the page count declared by its terminator matches
    * the number of its pages actually present. Later groups may already be
    * staging records, but physical graduation is serialized: a group's
    * terminator obtains its address before any page of the next group. A
    * group's pages are therefore contiguous in the traversal and the
    * replayable portion is a prefix of it. We only have to track a run at a
    * time, and count pages.
    */
   uint64 group_id = 0; // the run currently being tallied
   // On-disk ids must run 1, 2, 3, ... with no gaps.
   uint64 expect_group        = SHARD_LOG_FIRST_GROUP_ID;
   bool32 in_group            = FALSE;
   uint64 group_pages         = 0; // pages of it seen
   uint64 group_entries       = 0;
   uint64 group_contents_size = 0;
   uint64 group_declared      = 0; // pages its terminator claims, 0 if unseen
   // whether its terminator also says the stream ends here
   bool32                  group_ends_stream = FALSE;
   bool32                  broken   = FALSE; // hit a group we cannot replay
   bool32                  finished = FALSE; // accepted an end-of-stream group
   shard_log_page_sequence sequence = {0};

   /*
    * The refcount gate is what stops the walk, and it is load-bearing rather
    * than defensive: the last page of a finished stream names a next extent
    * that shard_log_deinit() then released (mini_release() drops the unused
    * per-batch reserve), so the chain outlives the extent it points at.
    * Reading there would break cache_get()'s rule that a page belong to an
    * allocated extent.
    *
    * It works during crash recovery too, even though the map is rebuilt from
    * scratch: the rebuild walk (shard_log_recover_allocations()) runs first and
    * records the stream's extents plus its still-reachable successor reserve.
    * The range bitmap below prevents reads of absent pages in that reserve (or
    * in a partial extent); nonce and checksum reject readable non-log contents.
    */
   extent_addr = addr;
   while (!broken && !finished && extent_addr != 0
          && allocator_get_refcount(al, extent_addr) > 0)
   {
      rc =
         shard_log_extent_readable_pages(cc, cfg, extent_addr, readable_pages);
      if (!SUCCESS(rc)) {
         return rc;
      }
      shard_log_prefetch_readable_pages(cc, cfg, extent_addr, readable_pages);

      next_extent_addr = 0;
      for (i = 0; i < pages_per_extent; i++) {
         page_addr = extent_addr + i * shard_log_page_size(cfg);
         if (!readable_pages[i]) {
            continue;
         }
         rc = cache_get(cc, page_addr, TRUE, PAGE_TYPE_LOG, page);
         if (!SUCCESS(rc)) {
            return rc;
         }
         if (!shard_log_valid(cfg, page, nonce)) {
            /*
             * A page that was never written, or whose write was lost.  Keep
             * scanning the extent rather than stopping here: the group this
             * page belongs to is now short of its declared count and will be
             * rejected on that basis, which is the check that matters.
             */
            cache_unget(cc, page);
            continue;
         }
         shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
         if (hdr->group_id >= first_invalid_group) {
            cache_unget(cc, page);
            broken = TRUE;
            break;
         }
         rc = shard_log_validate_page_header(cfg, page);
         if (SUCCESS(rc)) {
            rc = shard_log_validate_page_sequence(
               &sequence, hdr, page_addr, TRUE);
         }
         if (!SUCCESS(rc)) {
            cache_unget(cc, page);
            broken = TRUE;
            break;
         }

         if (in_group && hdr->group_id != group_id) {
            /* A terminated group is accepted as soon as its terminator is
             * validated below. Reaching another group while one is still open
             * therefore means the open group lost its terminator. */
            broken = TRUE;
         }
         if (broken) {
            cache_unget(cc, page);
            break;
         }
         if (!in_group) {
            /*
             * Group ids are dense, so a jump means a whole group left no trace
             * on disk -- every one of its pages was lost.  Its own count cannot
             * report that (there is nothing left to count), so the sequence has
             * to.  Replaying across such a hole would skip records and produce
             * a state that never existed.
             */
            if (hdr->group_id != expect_group) {
               platform_error_log("shard_log_iterator_init: log skips from "
                                  "group %lu to %lu; discarding the rest\n",
                                  expect_group,
                                  hdr->group_id);
               cache_unget(cc, page);
               broken = TRUE;
               break;
            }
            in_group            = TRUE;
            group_id            = hdr->group_id;
            group_pages         = 0;
            group_entries       = 0;
            group_contents_size = 0;
            group_declared      = 0;
            group_ends_stream   = FALSE;
         }

         uint64 page_entries;
         uint64 page_contents_size;
         rc = shard_log_measure_page_records(cc,
                                             cfg,
                                             page,
                                             first_needed_generation,
                                             &page_entries,
                                             &page_contents_size);
         if (!SUCCESS(rc)) {
            platform_error_log("shard_log_iterator_init: record validation "
                               "failed in group %lu at log page %lu: %s; "
                               "discarding this group and the rest\n",
                               group_id,
                               page_addr,
                               platform_status_to_string(rc));
            cache_unget(cc, page);
            if (STATUS_IS_EQ(rc, STATUS_NO_MEMORY)
                || STATUS_IS_EQ(rc, STATUS_LIMIT_EXCEEDED))
            {
               return rc;
            }
            broken = TRUE;
            break;
         }
         if (group_pages == UINT64_MAX
             || page_entries > UINT64_MAX - group_entries
             || page_contents_size > UINT64_MAX - group_contents_size)
         {
            cache_unget(cc, page);
            return STATUS_LIMIT_EXCEEDED;
         }
         group_pages++;
         group_entries += page_entries;
         group_contents_size += page_contents_size;
         if (hdr->pages_in_group != 0) {
            group_declared =
               hdr->pages_in_group & SHARD_LOG_PAGES_IN_GROUP_MASK;
            group_ends_stream =
               (hdr->pages_in_group & SHARD_LOG_END_OF_STREAM) != 0;

            /*
             * The terminator is the group's commit record. Header and exact
             * sequence validation prove that pages 0..page_no are present,
             * and record validation above proves their contents. Accept the
             * group now, before looking at any later page: a missing or corrupt
             * suffix must not erase this already-complete prefix.
             */
            platform_assert(group_pages == group_declared);
            rc = shard_log_iterator_accept_group(itor,
                                                 group_pages,
                                                 group_entries,
                                                 group_contents_size,
                                                 &num_valid_pages,
                                                 &contents_size);
            if (!SUCCESS(rc)) {
               cache_unget(cc, page);
               return rc;
            }
            expect_group          = group_id + 1;
            itor->stream_complete = group_ends_stream;
            in_group              = FALSE;
            if (group_ends_stream) {
               finished = TRUE;
            }
         }
         next_extent_addr = shard_log_next_extent_addr(cfg, page);
         cache_unget(cc, page);
         if (finished) {
            break;
         }
      }
      extent_addr = next_extent_addr;
   }
   /* Any group still open here has no validated terminator and is discarded. */

   if (contents_size != 0) {
      itor->contents = TYPED_ARRAY_MALLOC(hid, itor->contents, contents_size);
      if (itor->contents == NULL) {
         platform_error_log("shard_log_iterator_init: failed to allocate "
                            "contents buffer of %lu bytes\n",
                            contents_size);
         return STATUS_NO_MEMORY;
      }
   }
   if (itor->num_entries != 0) {
      itor->entries = TYPED_ARRAY_MALLOC(hid, itor->entries, itor->num_entries);
      if (itor->entries == NULL) {
         platform_error_log("shard_log_iterator_init: failed to allocate "
                            "entries array for %lu entries\n",
                            itor->num_entries);
         platform_free(hid, itor->contents);
         return STATUS_NO_MEMORY;
      }
   }

   /*
    * Second pass: copy the records out of the pages the first pass accepted.
    * Those are the first num_valid_pages valid pages of the traversal, since
    * the replayable portion is a prefix.
    */
   char                   *cursor          = itor->contents;
   uint64                  contents_copied = 0;
   uint64                  entry_idx       = 0;
   uint64                  pages_taken     = 0;
   shard_log_page_sequence copy_sequence   = {0};
   extent_addr                             = addr;
   while (pages_taken < num_valid_pages && extent_addr != 0
          && allocator_get_refcount(al, extent_addr) > 0)
   {
      rc =
         shard_log_extent_readable_pages(cc, cfg, extent_addr, readable_pages);
      if (!SUCCESS(rc)) {
         platform_free(hid, itor->entries);
         platform_free(hid, itor->contents);
         itor->entries  = NULL;
         itor->contents = NULL;
         return rc;
      }
      shard_log_prefetch_readable_pages(cc, cfg, extent_addr, readable_pages);

      next_extent_addr = 0;
      for (i = 0; i < pages_per_extent && pages_taken < num_valid_pages; i++) {
         page_addr = extent_addr + i * shard_log_page_size(cfg);
         if (!readable_pages[i]) {
            continue;
         }
         rc = cache_get(cc, page_addr, TRUE, PAGE_TYPE_LOG, page);
         if (!SUCCESS(rc)) {
            platform_free(hid, itor->entries);
            platform_free(hid, itor->contents);
            itor->entries  = NULL;
            itor->contents = NULL;
            return rc;
         }
         if (!shard_log_valid(cfg, page, nonce)) {
            cache_unget(cc, page);
            continue;
         }
         rc = shard_log_validate_page_records(cc, cfg, page);
         if (SUCCESS(rc)) {
            shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
            rc                 = shard_log_validate_page_sequence(
               &copy_sequence, hdr, page_addr, TRUE);
         }
         if (!SUCCESS(rc)) {
            cache_unget(cc, page);
            platform_free(hid, itor->entries);
            platform_free(hid, itor->contents);
            itor->entries  = NULL;
            itor->contents = NULL;
            return rc;
         }
         pages_taken++;
         shard_log_hdr *hdr = (shard_log_hdr *)page_handle_data(page);
         log_entry     *le  = first_log_entry(page_handle_data(page));
         for (uint64 entry_no = 0; entry_no < hdr->num_entries; entry_no++) {
            uint64 entry_size = sizeof_log_entry(le);
            if (le->memtable_generation < first_needed_generation) {
               le = (log_entry *)((char *)le + entry_size);
               continue;
            }
            platform_assert(entry_idx < itor->num_entries);
            platform_assert(entry_size <= contents_size - contents_copied);
            memmove(cursor, le, entry_size);
            itor->entries[entry_idx] = (log_entry *)cursor;
            entry_idx++;
            cursor += entry_size;
            contents_copied += entry_size;
            le = (log_entry *)((char *)le + entry_size);
         }
         next_extent_addr = shard_log_next_extent_addr(cfg, page);
         cache_unget(cc, page);
      }
      extent_addr = next_extent_addr;
   }

   debug_assert(entry_idx == itor->num_entries);
   debug_assert(contents_copied == contents_size);

   // sort by generation
   if (itor->num_entries != 0) {
      log_entry *tmp;
      platform_sort_slow(itor->entries,
                         itor->num_entries,
                         sizeof(log_entry *),
                         shard_log_compare,
                         NULL,
                         &tmp);
   }

   rc = shard_log_iterator_load_key(itor);
   if (!SUCCESS(rc)) {
      writable_buffer_deinit(&itor->key_buffer);
      platform_free(hid, itor->entries);
      platform_free(hid, itor->contents);
   }
   return rc;
}

platform_status
shard_log_iterator_create(cache            *cc,
                          shard_log_config *cfg,
                          platform_heap_id  hid,
                          log_head          head,
                          uint64            first_needed_generation,
                          log_iterator    **itor_out)
{
   return shard_log_iterator_create_recovered(
      cc, cfg, hid, head, first_needed_generation, UINT64_MAX, itor_out);
}

platform_status
shard_log_iterator_create_recovered(cache            *cc,
                                    shard_log_config *cfg,
                                    platform_heap_id  hid,
                                    log_head          head,
                                    uint64            first_needed_generation,
                                    uint64            first_invalid_group,
                                    log_iterator    **itor_out)
{
   if (itor_out == NULL) {
      return STATUS_BAD_PARAM;
   }
   *itor_out          = NULL;
   platform_status rc = shard_log_validate_format_version(head.format_version);
   if (!SUCCESS(rc)) {
      return rc;
   }

   shard_log_iterator *itor = TYPED_MALLOC(hid, itor);
   if (itor == NULL) {
      platform_error_log("shard_log_iterator_create: failed to allocate "
                         "shard_log_iterator\n");
      return STATUS_NO_MEMORY;
   }
   rc = shard_log_iterator_init(cc,
                                cfg,
                                hid,
                                head.addr,
                                head,
                                first_needed_generation,
                                first_invalid_group,
                                itor);
   if (!SUCCESS(rc)) {
      platform_error_log("shard_log_iterator_create: shard_log_iterator_init "
                         "failed: %s\n",
                         platform_status_to_string(rc));
      platform_free(hid, itor);
      return rc;
   }
   *itor_out = &itor->super;
   return STATUS_OK;
}
