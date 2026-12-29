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
shard_log_graduate_through(shard_log *log, log_durable_ticket target);

MIGHT_WAIT static platform_status
shard_log_wait_for_ticket_to_be_durable(shard_log         *log,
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

static inline shard_log_thread_data *
shard_log_get_thread_data(shard_log_group *group, threadid thr_id)
{
   return &group->thread_data[thr_id];
}

static inline shard_log_reservation_slot *
shard_log_get_reservation_slot(shard_log *log, threadid tid)
{
   platform_assert(tid < MAX_THREADS);
   return &log->reservation_slots[tid];
}

/*
 * A scanner must not miss the sequentially consistent initial publication of
 * a reservation which selected the old accepting group.  Keep these scans SC;
 * if they instead observe the later release-clear, that acquire publishes the
 * protected staging writes and per-thread counters.
 */
static inline uint64
shard_log_reservation_slot_load(shard_log *log, threadid tid)
{
   return __atomic_load_n(&shard_log_get_reservation_slot(log, tid)->ticket,
                          __ATOMIC_SEQ_CST);
}

static inline uint64
shard_log_reservation_slot_load_relaxed(shard_log *log, threadid tid)
{
   return __atomic_load_n(&shard_log_get_reservation_slot(log, tid)->ticket,
                          __ATOMIC_RELAXED);
}

/*
 * The initial hazard publication and the accepting-pointer load below form the
 * store/load half of the reservation protocol.  Keep the exchange sequentially
 * consistent; as a bonus, its returned value performs the non-nesting check
 * without a separate atomic load.
 */
static inline void
shard_log_reservation_slot_publish(shard_log *log, threadid tid, uint64 ticket)
{
   uint64 previous =
      __atomic_exchange_n(&shard_log_get_reservation_slot(log, tid)->ticket,
                          ticket,
                          __ATOMIC_SEQ_CST);
   platform_assert(previous == 0,
                   "log reservations may not be nested on one thread");
}

/* Replacing a conservative lower bound by the selected group's exact id. */
static inline void
shard_log_reservation_slot_refine(shard_log *log, threadid tid, uint64 ticket)
{
   __atomic_store_n(&shard_log_get_reservation_slot(log, tid)->ticket,
                    ticket,
                    __ATOMIC_RELAXED);
}

/* Publish all work protected by the reservation before withdrawing it. */
static inline void
shard_log_reservation_slot_clear(shard_log *log, threadid tid)
{
   __atomic_store_n(
      &shard_log_get_reservation_slot(log, tid)->ticket, 0, __ATOMIC_RELEASE);
}

/*
 * Publish a lower-bound hazard before loading the accepting pointer. The
 * accepting pointer is installed before its ticket advances, so a reader that
 * observes the newer ticket must also observe the newer pointer. A reader that
 * observes the older ticket protects either pointer until it refines its slot
 * to the selected group's exact ticket.
 */
static shard_log_group *
shard_log_publish_reservation(shard_log *log, threadid tid, uint64 *ticket_out)
{
   uint64 lower = __atomic_load_n(&log->accepting.id, __ATOMIC_SEQ_CST);
   platform_assert(lower != 0);
   debug_code(shard_log_run_test_hook(
      log, SHARD_LOG_TEST_RESERVATION_ID_LOADED, lower));
   shard_log_reservation_slot_publish(log, tid, lower);
   debug_code(shard_log_run_test_hook(
      log, SHARD_LOG_TEST_RESERVATION_LOWER_PUBLISHED, lower));

   shard_log_group *group =
      __atomic_load_n(&log->accepting.group, __ATOMIC_SEQ_CST);
   if (group == NULL) {
      shard_log_reservation_slot_clear(log, tid);
      *ticket_out = 0;
      return NULL;
   }

   uint64 ticket = group->id;
   platform_assert(ticket != 0);
   platform_assert(ticket >= lower);
   if (ticket != lower) {
      shard_log_reservation_slot_refine(log, tid, ticket);
   }
   *ticket_out = ticket;
   return group;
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

/* Begin calls are externally excluded from deinit, so the owner's reference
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

static bool32
shard_log_operations_are_after(shard_log *log, log_durable_ticket ticket)
{
   for (threadid tid = 0; tid < MAX_THREADS; tid++) {
      uint64 reserved = shard_log_reservation_slot_load(log, tid);
      if (reserved != 0 && reserved <= ticket) {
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
shard_log_reset_buffer(shard_log *log, shard_log_thread_data *thread_data)
{
   platform_assert(page_handle_is_null(&thread_data->incache_page));
   shard_log_hdr *hdr = (shard_log_hdr *)thread_data->buf;
   hdr->nonce         = log->nonce;
   hdr->num_entries   = 0;
   // next_extent_addr and checksum are only knowable once a page has been
   // allocated for this image; see shard_log_graduate_buffer_internal().
   thread_data->offset = sizeof(shard_log_hdr);
   thread_data->state  = SHARD_LOG_BUFFER_OPEN;
}

static inline uint64
shard_log_buffer_payload_size(const shard_log_thread_data *thread_data)
{
   platform_assert(thread_data->offset >= sizeof(shard_log_hdr));
   return thread_data->offset - sizeof(shard_log_hdr);
}

/*
 * Move every staged record from src to dst. Both images remain private and
 * mutable until graduation freezes them, so copying the raw payload preserves
 * the already-packed record representation. The caller has checked capacity.
 */
static void
shard_log_merge_open_buffers(shard_log             *log,
                             shard_log_thread_data *dst,
                             shard_log_thread_data *src)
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

_Static_assert(IS_POWER_OF_2(MAX_THREADS),
               "log packing tree requires a power-of-two thread count");
_Static_assert(2 * MAX_THREADS < UINT16_MAX,
               "log packing tree indices must fit in uint16");

#define SHARD_LOG_PACK_NO_BIN UINT16_MAX

typedef struct shard_log_pack_sort_ctxt {
   const uint16 *payloads;
} shard_log_pack_sort_ctxt;

static int
shard_log_compare_buffer_size_desc(const void *lhs, const void *rhs, void *arg)
{
   const uint16              lhs_i = *(const uint16 *)lhs;
   const uint16              rhs_i = *(const uint16 *)rhs;
   shard_log_pack_sort_ctxt *ctxt  = arg;

   uint16 lhs_size = ctxt->payloads[lhs_i];
   uint16 rhs_size = ctxt->payloads[rhs_i];

   if (lhs_size != rhs_size) {
      return lhs_size > rhs_size ? -1 : 1;
   }
   return (lhs_i > rhs_i) - (lhs_i < rhs_i);
}

/*
 * A complete max tree over the remaining capacities of the bins created so
 * far. Leaves begin at MAX_THREADS; leaf/bin order is creation order. A
 * left-first descent therefore finds the first bin into which an item fits.
 */
static void
shard_log_pack_tree_set(uint16 tree[2 * MAX_THREADS],
                        uint16 bin_i,
                        uint16 capacity)
{
   platform_assert(bin_i < MAX_THREADS);
   uint16 node = MAX_THREADS + bin_i;
   tree[node]  = capacity;
   while (node != 1) {
      node /= 2;
      uint16 left  = 2 * node;
      uint16 right = left + 1;
      tree[node]   = MAX(tree[left], tree[right]);
   }
}

static uint16
shard_log_pack_tree_find_first(const uint16 tree[2 * MAX_THREADS],
                               uint16       required)
{
   platform_assert(required != 0);
   if (tree[1] < required) {
      return SHARD_LOG_PACK_NO_BIN;
   }

   uint16 node = 1;
   while (node < MAX_THREADS) {
      uint16 left = 2 * node;
      node        = tree[left] >= required ? left : left + 1;
   }
   return node - MAX_THREADS;
}

/*
 * Compact the still-mutable buffers before closing a group. Thread 0 is not
 * graduated as an ordinary page: it is kept for the final page carrying the
 * group count. This makes a small group one page instead of data plus an empty
 * terminator. First Fit Decreasing gives tight page packing without a
 * quadratic placement scan: the max tree finds the first existing page with
 * sufficient capacity in logarithmic time.
 *
 * A close retry may find another thread's image INCACHE from a failed
 * writeback-set enrollment. Never inspect or alter such a frozen image.
 * Successful graduations reset their buffers to empty OPEN images, which may
 * safely be reused as destinations for records that have not yet been frozen.
 * Since a source is reset in the same step that copies its payload, retries
 * cannot duplicate records.
 */
static void
shard_log_pack_open_buffers(shard_log *log, shard_log_group *group)
{
   uint64 page_size     = shard_log_page_size(log->cfg);
   uint64 page_capacity = page_size - sizeof(shard_log_hdr);
   platform_assert(page_capacity <= UINT16_MAX);

   shard_log_thread_data *final = shard_log_get_thread_data(group, 0);
   platform_assert(final->state == SHARD_LOG_BUFFER_OPEN);

   uint16 items[MAX_THREADS];
   uint16 payloads[MAX_THREADS] = {0};
   uint16 num_items             = 0;
   uint64 total_payload         = 0;
   for (uint16 thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      if (thread_data->state == SHARD_LOG_BUFFER_OPEN) {
         uint64 payload = shard_log_buffer_payload_size(thread_data);
         if (payload != 0) {
            platform_assert(payload <= page_capacity);
            items[num_items++] = thr_i;
            payloads[thr_i]    = (uint16)payload;
            total_payload += payload;
         }
      }
   }

   /* Frequent barriers normally close a collection of small buffers. */
   if (total_payload <= page_capacity) {
      for (uint16 item_i = 0; item_i < num_items; item_i++) {
         shard_log_thread_data *src =
            shard_log_get_thread_data(group, items[item_i]);
         if (src != final) {
            shard_log_merge_open_buffers(log, final, src);
         }
      }
      return;
   }

   if (num_items != 0) {
      shard_log_pack_sort_ctxt sort_ctxt = {.payloads = payloads};
      uint16                   temp;
      platform_sort_slow(items,
                         num_items,
                         sizeof(items[0]),
                         shard_log_compare_buffer_size_desc,
                         &sort_ctxt,
                         &temp);

      uint16 bins[MAX_THREADS];
      uint16 tree[2 * MAX_THREADS] = {0};
      uint16 num_bins              = 0;

      for (uint16 item_i = 0; item_i < num_items; item_i++) {
         uint16                 src_i = items[item_i];
         shard_log_thread_data *src   = shard_log_get_thread_data(group, src_i);
         uint16                 src_payload = payloads[src_i];
         platform_assert(src->state == SHARD_LOG_BUFFER_OPEN);
         platform_assert(src_payload != 0);
         platform_assert(src_payload == shard_log_buffer_payload_size(src));

         uint16 bin_i = shard_log_pack_tree_find_first(tree, src_payload);
         if (bin_i == SHARD_LOG_PACK_NO_BIN) {
            platform_assert(num_bins < MAX_THREADS);
            bin_i       = num_bins++;
            bins[bin_i] = src_i;
            shard_log_pack_tree_set(
               tree, bin_i, (uint16)(page_capacity - src_payload));
            continue;
         }

         shard_log_thread_data *dst =
            shard_log_get_thread_data(group, bins[bin_i]);
         shard_log_merge_open_buffers(log, dst, src);
         shard_log_pack_tree_set(
            tree, bin_i, (uint16)(page_size - dst->offset));
      }

      /* The final page must reside in thread 0 regardless of FFD's ordering. */
      if (shard_log_buffer_payload_size(final) == 0) {
         platform_assert(num_bins != 0);
         shard_log_thread_data *src = shard_log_get_thread_data(group, bins[0]);
         platform_assert(src != final);
         shard_log_merge_open_buffers(log, final, src);
      }
   }

   /* If any mutable payload remains, thread 0 is the final data page. */
   bool32 have_open_payload = FALSE;
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      have_open_payload |= thread_data->state == SHARD_LOG_BUFFER_OPEN
                           && shard_log_buffer_payload_size(thread_data) != 0;
   }
   platform_assert(!have_open_payload
                   || shard_log_buffer_payload_size(final) != 0);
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
   uint64 page_size = shard_log_page_size(log->cfg);
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      platform_assert(page_handle_is_null(&thread_data->incache_page));
      thread_data->buf = group->thread_buffers + thr_i * page_size;
      writeback_set_reset(&thread_data->wbset);
      shard_log_reset_buffer(log, thread_data);
   }
}

/* Preserve all-I/O-first pipelining by calling these group helpers in passes.
 */
MIGHT_WAIT static platform_status
shard_log_group_retry_writebacks(shard_log_group *group)
{
   platform_status result = STATUS_OK;
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      platform_status rc = writeback_set_retry_incomplete(&thread_data->wbset);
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
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      platform_status rc = writeback_set_wait(&thread_data->wbset);
      if (SUCCESS(result) && !SUCCESS(rc)) {
         result = rc;
      }
   }
   return result;
}

static void
shard_log_group_reset_writebacks(shard_log_group *group)
{
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      writeback_set_reset(&thread_data->wbset);
   }
}

static void
shard_log_group_free(shard_log *log, shard_log_group *group)
{
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      if (!page_handle_is_null(&thread_data->incache_page)) {
         cache_unget(log->cc, &thread_data->incache_page);
         ZERO_CONTENTS(&thread_data->incache_page);
      }
      writeback_set_deinit(&thread_data->wbset);
   }
   platform_free(log->heap_id, group->thread_buffers);
   platform_free(log->heap_id, group->thread_data);
   platform_free(log->heap_id, group);
}

#define SHARD_LOG_MAX_RETAINED_WBSET_ENTRIES 16

/* Keep useful small vectors, but do not retain storage sized for a huge cut. */
static void
shard_log_group_trim_writeback_storage(shard_log *log, shard_log_group *group)
{
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      platform_assert(writeback_set_num_requests(&thread_data->wbset) == 0);
      if (vector_capacity(&thread_data->wbset.entries)
          > SHARD_LOG_MAX_RETAINED_WBSET_ENTRIES)
      {
         writeback_set_deinit(&thread_data->wbset);
         writeback_set_init(&thread_data->wbset, log->cc, log->heap_id);
      }
   }
}

static shard_log_group *
shard_log_group_malloc(shard_log *log, bool32 emergency)
{
   uint64 page_size = shard_log_page_size(log->cfg);

   shard_log_group *group = TYPED_MALLOC(log->heap_id, group);
   if (group == NULL) {
      return NULL;
   }
   ZERO_CONTENTS(group);

   group->thread_data =
      TYPED_ARRAY_MALLOC(log->heap_id, group->thread_data, MAX_THREADS);
   if (group->thread_data == NULL) {
      goto cleanup;
   }

   group->thread_buffers = TYPED_ARRAY_MALLOC(
      log->heap_id, group->thread_buffers, MAX_THREADS * page_size);
   if (group->thread_buffers == NULL) {
      goto cleanup;
   }

   memset(group->thread_buffers, 0, MAX_THREADS * page_size);
   for (threadid thr_i = 0; thr_i < MAX_THREADS; thr_i++) {
      shard_log_thread_data *thread_data =
         shard_log_get_thread_data(group, thr_i);
      thread_data->buf = group->thread_buffers + thr_i * page_size;
      ZERO_CONTENTS(&thread_data->incache_page);
      writeback_set_init(&thread_data->wbset, log->cc, log->heap_id);
   }
   shard_log_group_reset(log, group, 0);
   group->emergency = emergency;
   return group;

cleanup:
   if (group->thread_buffers) {
      platform_free(log->heap_id, group->thread_buffers);
   }
   if (group->thread_data) {
      platform_free(log->heap_id, group->thread_data);
   }
   platform_free(log->heap_id, group);
   return NULL;
}

/* Return an unused candidate group to its allocation source. */
MIGHT_WAIT static void
shard_log_put_unused_group(shard_log *log, shard_log_group *group)
{
   if (group == NULL) {
      return;
   }
   shard_log_group_trim_writeback_storage(log, group);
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
 * Turn a thread's staged image into an on-disk log page: allocate the page,
 * copy the image in, and hand the write to the cache. A no-op if nothing has
 * been staged.
 *
 * This is the only place a log page is written, and it writes each page exactly
 * once, in full -- so there is never a partially-filled log page on disk to be
 * rewritten later.
 */
MIGHT_WAIT static platform_status
shard_log_graduate_buffer_internal(shard_log             *log,
                                   shard_log_group       *group,
                                   shard_log_thread_data *thread_data,
                                   bool32                 final)
{
   shard_log_close_mode close     = final ? group->close : SHARD_LOG_CLOSE_NONE;
   uint64               page_size = shard_log_page_size(log->cfg);
   bool32               close_group = final;

   platform_assert(!final || close != SHARD_LOG_CLOSE_NONE);

   debug_assert(thread_data->offset >= sizeof(shard_log_hdr));
   debug_assert(thread_data->offset <= page_size);

   if (thread_data->state == SHARD_LOG_BUFFER_OPEN) {
      /*
       * An empty buffer normally has nothing to contribute. Group termination
       * deliberately uses an otherwise empty page as an explicit commit marker.
       */
      if (thread_data->offset == sizeof(shard_log_hdr) && !close_group) {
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

      uint64 free_space = page_size - thread_data->offset;
      if (sizeof(log_entry) <= free_space) {
         log_entry_set_terminal(
            (log_entry *)(thread_data->buf + thread_data->offset));
      }

      shard_log_hdr *staged    = (shard_log_hdr *)thread_data->buf;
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

      memcpy(page_handle_data(page), thread_data->buf, page_size);
      ((shard_log_hdr *)page_handle_data(page))->checksum =
         shard_log_checksum(log->cfg, page);

      cache_unlock(log->cc, page);
      cache_unclaim(log->cc, page);
      thread_data->incache_page = *page; // retain our cache reference for retry
      thread_data->state        = SHARD_LOG_BUFFER_INCACHE;
   }

   platform_assert(thread_data->state == SHARD_LOG_BUFFER_INCACHE);
   platform_status rc = writeback_set_add_page(
      &thread_data->wbset, &thread_data->incache_page, PAGE_TYPE_LOG);
   if (!SUCCESS(rc)) {
      return rc;
   }

   cache_unget(log->cc, &thread_data->incache_page);
   ZERO_CONTENTS(&thread_data->incache_page);
   shard_log_reset_buffer(log, thread_data);
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_graduate_ordinary_buffer(shard_log             *log,
                                   shard_log_group       *group,
                                   shard_log_thread_data *thread_data)
{
   return shard_log_graduate_buffer_internal(log, group, thread_data, FALSE);
}

MIGHT_WAIT static platform_status
shard_log_graduate_final_buffer(shard_log *log, shard_log_group *group)
{
   platform_assert(group->state == SHARD_LOG_GROUP_TERMINATING);
   return shard_log_graduate_buffer_internal(
      log, group, shard_log_get_thread_data(group, 0), TRUE);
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

   bool32          blob_key, blob_message;
   platform_status rc = shard_log_validate_reservation_entry(
      log, tuple_key, msg, force_blob, &blob_key, &blob_message);
   if (!SUCCESS(rc)) {
      return rc;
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

   /*
    * Pin the current group while enrolling prepared blob writes and making
    * room in this thread's staging buffer.  This is only a temporary resource
    * hazard: the ordering reservation is published later, at the caller's
    * linearization point.  If a cut selects a successor in between, that
    * successor's buffer for this thread is empty.
    */
   uint64           ticket;
   shard_log_group *group = shard_log_publish_reservation(log, tid, &ticket);
   if (group == NULL) {
      rc = STATUS_INVALID_STATE;
      goto fail;
   }

   shard_log_thread_data *thread_data = shard_log_get_thread_data(group, tid);
   if (state->key_blob != NULL) {
      rc = blob_writeback(log->cc, key_slice(tuple_key), &thread_data->wbset);
   }
   if (SUCCESS(rc) && state->log_blob_inited) {
      rc = blob_writeback(log->cc, message_slice(msg), &thread_data->wbset);
   }

   if (SUCCESS(rc)
       && (thread_data->state != SHARD_LOG_BUFFER_OPEN
           || page_size - thread_data->offset < entry_size))
   {
      platform_assert(group->id >= SHARD_LOG_FIRST_GROUP_ID);
      rc = shard_log_graduate_through(log, group->id - 1);
      if (SUCCESS(rc)) {
         rc = shard_log_graduate_ordinary_buffer(log, group, thread_data);
      }
   }

   if (SUCCESS(rc)) {
      platform_assert(thread_data->state == SHARD_LOG_BUFFER_OPEN);
      platform_assert(entry_size <= page_size - thread_data->offset);
   }
   shard_log_reservation_slot_clear(log, tid);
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

   uint64           ticket;
   shard_log_group *group = shard_log_publish_reservation(log, tid, &ticket);
   if (group == NULL) {
      return STATUS_INVALID_STATE;
   }

   shard_log_thread_data *thread_data = shard_log_get_thread_data(group, tid);
   if (thread_data->state != SHARD_LOG_BUFFER_OPEN
       || shard_log_page_size(log->cfg) - thread_data->offset
             < state->entry_size)
   {
      /*
       * The preflight group either remained current, preserving this thread's
       * space, or was replaced by a fresh group with an empty per-thread
       * buffer.  A failure here therefore indicates unsupported re-entrancy or
       * a violated staging invariant, but it is still safe to reject before
       * the caller's update becomes visible.
       */
      shard_log_reservation_slot_clear(log, tid);
      return STATUS_BUSY;
   }

   shard_log_atomic_bool_set_once(&group->ever_used);
   token->log             = prepared->log;
   token->internal        = group;
   token->prepared        = prepared;
   token->owner_tid       = tid;
   token->internal_ticket = ticket;
   token->internal_offset = thread_data->offset;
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
   platform_assert(shard_log_reservation_slot_load_relaxed(log, tid) == ticket,
                   "log write receipt does not match the active reservation");

   shard_log_thread_data *thread_data = shard_log_get_thread_data(group, tid);
   platform_assert(thread_data->state == SHARD_LOG_BUFFER_OPEN);
   platform_assert(thread_data->offset == token->internal_offset);

   log_entry *cursor = (log_entry *)(thread_data->buf + token->internal_offset);
   cursor->memtable_generation = memtable_generation;
   cursor->leaf_generation     = leaf_generation;
   copy_tuple_to_ondisk_tuple(&cursor->tuple, state->tuple_key, state->msg);

   ((shard_log_hdr *)thread_data->buf)->num_entries++;
   thread_data->offset += state->entry_size;
   debug_assert(thread_data->offset <= shard_log_page_size(log->cfg));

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
   shard_log_reservation_slot_clear(log, tid);
}

/* Caller holds graduate_lock or durability_lock, excluding reclamation. */
static shard_log_group *
shard_log_find_group(shard_log *log, log_durable_ticket ticket)
{
   platform_assert(ticket != 0);
   for (shard_log_group *group = log->groups_head; group != NULL;
        group                  = group->next)
   {
      if (group->id == ticket) {
         return group;
      }
   }
   return NULL;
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
   while (!shard_log_operations_are_after(log, ticket)) {
      yield_wait(&waiter);
   }
}

/*
 * A cutter may select a successor after its pointer is published but before
 * the preceding cutter advances accepting.id. After winning the next claim,
 * wait for that final id store before modifying the selected group. This makes
 * accepting.id the ordered publication handoff between adjacent cutters.
 */
MIGHT_WAIT static void
shard_log_wait_for_accepting_publication(shard_log       *log,
                                         shard_log_group *current)
{
   yield_waiter waiter = SHARD_LOG_WAITER;
   debug_code(bool32 hook_called = FALSE);
   while (TRUE) {
      uint64 accepting_id =
         __atomic_load_n(&log->accepting.id, __ATOMIC_ACQUIRE);
      platform_assert(accepting_id <= current->id);
      if (accepting_id == current->id) {
         platform_assert(
            __atomic_load_n(&log->accepting.group, __ATOMIC_ACQUIRE)
            == current);
         return;
      }

      debug_code(if (!hook_called) {
         shard_log_run_test_hook(
            log, SHARD_LOG_TEST_ACCEPTING_HANDOFF_WAIT, current->id);
         hook_called = TRUE;
      });
      yield_wait(&waiter);
   }
}

/*
 * A make_durable_begin() caller which loses the installation claim may return
 * before the winner has published the cut.  The accepting id advances only
 * after a normal successor is fully linked, while NULL is the final seal
 * publication. Wait for either publication without contending with cutters.
 */
MIGHT_WAIT static void
shard_log_wait_for_cut(shard_log *log, log_durable_ticket ticket)
{
   yield_waiter waiter = SHARD_LOG_WAITER;
   while (TRUE) {
      uint64 accepting_id =
         __atomic_load_n(&log->accepting.id, __ATOMIC_ACQUIRE);
      if (ticket < accepting_id) {
         return;
      }

      shard_log_group *accepting =
         __atomic_load_n(&log->accepting.group, __ATOMIC_ACQUIRE);
      if (accepting == NULL) {
         uint64 install_state =
            __atomic_load_n(&log->install.state, __ATOMIC_ACQUIRE);
         platform_assert(install_state & SHARD_LOG_INSTALL_TERMINAL_BIT);
         platform_assert(ticket <= (install_state & SHARD_LOG_INSTALL_ID_MASK));
         return;
      }

      yield_wait(&waiter);
   }
}

MIGHT_WAIT static platform_status
shard_log_graduate_group_buffer(shard_log       *log,
                                shard_log_group *group,
                                threadid         thr_i)
{
   platform_status rc = shard_log_graduate_ordinary_buffer(
      log, group, shard_log_get_thread_data(group, thr_i));
   if (!SUCCESS(rc)) {
      platform_error_log("shard_log_graduate_group: failed to flush "
                         "thread %lu in group %lu: %s\n",
                         thr_i,
                         group->id,
                         platform_status_to_string(rc));
   }
   return rc;
}

/* graduate_lock must be held. */
MIGHT_WAIT static platform_status
shard_log_graduate_group(shard_log *log, shard_log_group *group)
{
   platform_assert(group->close != SHARD_LOG_CLOSE_NONE);
   if (group->state == SHARD_LOG_GROUP_CLOSING) {
      /*
       * The final page needs thread 0's buffer. If that is INCACHE, a writer
       * filled it but could not enroll its page for writeback. So do that now.
       */
      if (shard_log_get_thread_data(group, 0)->state
          == SHARD_LOG_BUFFER_INCACHE)
      {
         platform_status rc = shard_log_graduate_group_buffer(log, group, 0);
         if (!SUCCESS(rc)) {
            return rc;
         }
      }

      /*
       * Pack only mutable images, then freeze every ordinary page before the
       * reserved final page. A retry finishes INCACHE images without repacking
       * them; thread 0 remains OPEN throughout this phase.
       */
      shard_log_pack_open_buffers(log, group);
      for (threadid thr_i = 1; thr_i < MAX_THREADS; thr_i++) {
         platform_status rc =
            shard_log_graduate_group_buffer(log, group, thr_i);
         if (!SUCCESS(rc)) {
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
 * has obtained its permanent address and writeback receipt.
 */
static platform_status
shard_log_graduate_through(shard_log *log, log_durable_ticket target)
{
   /* The release publication makes an already-graduated target lock-free. */
   if (target <= shard_log_graduated_ticket_load(log)) {
      return STATUS_OK;
   }

   shard_log_wait_for_cut(log, target);

   /* Another waiter may have graduated the target while its cut was pending. */
   if (target <= shard_log_graduated_ticket_load(log)) {
      return STATUS_OK;
   }

   platform_status rc = platform_mutex_lock(&log->graduate_lock);
   if (!SUCCESS(rc)) {
      return rc;
   }

   log_durable_ticket graduated = shard_log_graduated_ticket_load(log);
   shard_log_group   *group     = NULL;
   if (graduated < target) {
      group = shard_log_find_next_group_to_graduate(log, graduated + 1);
   }

   while (graduated < target) {
      log_durable_ticket next_ticket = graduated + 1;
      platform_assert(group != NULL);
      platform_assert(group->id == next_ticket);

      if (!shard_log_operations_are_after(log, next_ticket)) {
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
         rc = platform_mutex_lock(&log->graduate_lock);
         if (!SUCCESS(rc)) {
            return rc;
         }
         graduated = shard_log_graduated_ticket_load(log);
         group     = graduated < target
                        ? shard_log_find_next_group_to_graduate(log, graduated + 1)
                        : NULL;
         continue;
      }

      /*
       * The successful scan above is a grace period, not a stable predicate.
       * A new reservation can still publish next_ticket as its conservative
       * lower bound after its slot was scanned, but the completed cut means
       * that reservation must select a later group and refine the slot. Do not
       * rescan in shard_log_graduate_group().
       */
      debug_code(shard_log_run_test_hook(
         log, SHARD_LOG_TEST_GROUP_DRAINED, next_ticket));
      rc = shard_log_graduate_group(log, group);
      if (!SUCCESS(rc)) {
         break;
      }

      platform_assert(shard_log_graduated_ticket_load(log) == graduated);
      shard_log_graduated_ticket_store(log, next_ticket);

      graduated = next_ticket;
      group     = group->next;
   }

   platform_status unlock_rc = platform_mutex_unlock(&log->graduate_lock);
   if (SUCCESS(rc) && !SUCCESS(unlock_rc)) {
      rc = unlock_rc;
   }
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
static platform_status
shard_log_wait_for_ticket_to_be_durable(shard_log         *log,
                                        log_durable_ticket target)
{
   /* Release publication makes an already-durable target lock-free. */
   if (target <= shard_log_durable_ticket_load(log)) {
      return STATUS_OK;
   }

   platform_status rc = shard_log_graduate_through(log, target);
   if (!SUCCESS(rc)) {
      return rc;
   }

   /* Another waiter may have completed the target while we graduated it. */
   if (target <= shard_log_durable_ticket_load(log)) {
      return STATUS_OK;
   }

   rc = platform_mutex_lock(&log->durability_lock);
   if (!SUCCESS(rc)) {
      return rc;
   }

   platform_status    result  = STATUS_OK;
   log_durable_ticket durable = shard_log_durable_ticket_load(log);
   if (durable < target) {
      /*
       * durability_lock excludes reclamation, so this cursor and the immutable
       * closed-group links through target remain valid across all three passes.
       */
      shard_log_group *first = shard_log_find_group(log, durable + 1);
      platform_assert(first != NULL);
      platform_assert(first->state == SHARD_LOG_GROUP_DURABILITY_PENDING);

      /*
       * Issue every needed retry before waiting for any group, preserving the
       * same all-I/O-first pipelining as writeback_set itself.
       */
      shard_log_group *group = first;
      for (log_durable_ticket ticket = durable + 1; ticket <= target; ticket++)
      {
         platform_assert(group != NULL);
         platform_assert(group->id == ticket);
         platform_assert(group->state == SHARD_LOG_GROUP_DURABILITY_PENDING);

         platform_status retry_rc = shard_log_group_retry_writebacks(group);
         if (SUCCESS(result) && !SUCCESS(retry_rc)) {
            result = retry_rc;
         }
         group = group->next;
      }

      group = first;
      for (log_durable_ticket ticket = durable + 1; ticket <= target; ticket++)
      {
         platform_assert(group != NULL);
         platform_assert(group->id == ticket);

         platform_status wait_rc = shard_log_group_wait_for_writebacks(group);
         if (SUCCESS(result) && !SUCCESS(wait_rc)) {
            result = wait_rc;
         }
         group = group->next;
      }

      if (SUCCESS(result)) {
         result = cache_durable_barrier(log->cc);
      }

      if (SUCCESS(result)) {
         shard_log_publish_durable_prefix(log, durable, target);
      }
   }

   platform_status unlock_rc = platform_mutex_unlock(&log->durability_lock);
   if (SUCCESS(result) && !SUCCESS(unlock_rc)) {
      result = unlock_rc;
   }
   return result;
}

MIGHT_WAIT static platform_status
shard_log_make_durable_begin(log_handle *logh, log_durable_ticket *ticket_out)
{
   platform_assert(ticket_out != NULL);
   *ticket_out    = 0;
   shard_log *log = (shard_log *)logh;
   threadid   tid = platform_get_tid();

   log_durable_ticket target;
   shard_log_group *current = shard_log_publish_reservation(log, tid, &target);
   if (current == NULL) {
      uint64 install_state =
         __atomic_load_n(&log->install.state, __ATOMIC_SEQ_CST);
      platform_assert(install_state & SHARD_LOG_INSTALL_TERMINAL_BIT);
      target = install_state & SHARD_LOG_INSTALL_ID_MASK;
      platform_assert(target >= SHARD_LOG_FIRST_GROUP_ID);
      shard_log_handle_ref_acquire(log);

      *ticket_out = target;
      return STATUS_OK;
   }

   if (!shard_log_atomic_bool_load(&current->ever_used)) {
      platform_assert(target >= SHARD_LOG_FIRST_GROUP_ID);
      target--;
      shard_log_handle_ref_acquire(log);

      shard_log_reservation_slot_clear(log, tid);
      *ticket_out = target;
      return STATUS_OK;
   }

   platform_assert(target < SHARD_LOG_INSTALL_ID_MASK);
   shard_log_reservation_slot_clear(log, tid);

   /*
    * Avoid allocating a candidate when another caller has already claimed this
    * cut.  The claimant's remaining path is infallible, so this ticket can be
    * returned before that caller finishes publishing it.
    */
   uint64 install_state =
      __atomic_load_n(&log->install.state, __ATOMIC_SEQ_CST);
   shard_log_group *candidate = NULL;
   if (install_state == target) {
      /* Allocate the group before claiming the installation task, primarily to
       * avoid having to deal with failures after claiming the job. */
      platform_status rc = shard_log_allocate_group(log, &candidate);
      if (!SUCCESS(rc)) {
         /*
          * Allocation raced with another caller taking this cut.  Once the
          * install state advances, that caller's publication path is
          * infallible, so our original target remains a successful cut even
          * though we could not allocate its successor ourselves.
          */
         install_state = __atomic_load_n(&log->install.state, __ATOMIC_SEQ_CST);
         if (install_state == target) {
            return rc;
         }
      } else {
         uint64 expected_state = target;
         if (__atomic_compare_exchange_n(&log->install.state,
                                         &expected_state,
                                         target + 1,
                                         FALSE,
                                         __ATOMIC_SEQ_CST,
                                         __ATOMIC_SEQ_CST))
         {
            /*
             * Although we've already released our reservation, a successful
             * claim proves that target was never cut and current remains valid.
             * The claim makes the remaining installation path infallible. A
             * preceding cutter may still be finishing the pointer-first
             * publication by which we selected current, so wait for its id
             * handoff before changing current or publishing our successor.
             */
            shard_log_wait_for_accepting_publication(log, current);
            platform_assert(
               __atomic_load_n(&log->install.state, __ATOMIC_SEQ_CST)
               == target + 1);
            debug_assert(
               __atomic_load_n(&log->accepting.group, __ATOMIC_SEQ_CST)
               == current);
            platform_assert(current->id == target);
            platform_assert(current->state == SHARD_LOG_GROUP_OPEN);

            current->state = SHARD_LOG_GROUP_CLOSING;
            current->close = SHARD_LOG_CLOSE_GROUP;

            candidate->id = target + 1;
            current->next = candidate;

            shard_log_handle_ref_acquire(log);

            /* Pointer first, ticket last: see shard_log_publish_reservation().
             */
            __atomic_store_n(
               &log->accepting.group, candidate, __ATOMIC_SEQ_CST);
            debug_code(shard_log_run_test_hook(
               log, SHARD_LOG_TEST_SUCCESSOR_POINTER_PUBLISHED, candidate->id));
            __atomic_store_n(
               &log->accepting.id, candidate->id, __ATOMIC_SEQ_CST);

            *ticket_out = target;
            return STATUS_OK;
         }
         install_state = expected_state;
      }
   }

   /* Another installer or seal owns this target; never chase its successor. */
   platform_assert((install_state & SHARD_LOG_INSTALL_ID_MASK) >= target);
   shard_log_handle_ref_acquire(log);

   shard_log_put_unused_group(log, candidate);
   *ticket_out = target;
   return STATUS_OK;
}

MIGHT_WAIT static platform_status
shard_log_make_durable_wait(log_handle *logh, log_durable_ticket ticket)
{
   shard_log      *log = (shard_log *)logh;
   platform_status rc  = shard_log_wait_for_ticket_to_be_durable(log, ticket);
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
      shard_log_reservation_slot_load_relaxed(log, tid) == 0,
      "log_seal cannot wait on its calling thread's write reservation");

   while (TRUE) {
      shard_log_group *current =
         shard_log_publish_reservation(log, tid, &target);
      if (current == NULL) {
         uint64 install_state =
            __atomic_load_n(&log->install.state, __ATOMIC_SEQ_CST);
         platform_assert(install_state & SHARD_LOG_INSTALL_TERMINAL_BIT);
         target = install_state & SHARD_LOG_INSTALL_ID_MASK;
         platform_assert(target >= SHARD_LOG_FIRST_GROUP_ID);
         break;
      }

      platform_assert(target == current->id);
      uint64 expected_state = target;
      uint64 terminal_state = SHARD_LOG_INSTALL_TERMINAL_BIT | target;
      if (!__atomic_compare_exchange_n(&log->install.state,
                                       &expected_state,
                                       terminal_state,
                                       FALSE,
                                       __ATOMIC_SEQ_CST,
                                       __ATOMIC_SEQ_CST))
      {
         shard_log_reservation_slot_clear(log, tid);
         if (expected_state & SHARD_LOG_INSTALL_TERMINAL_BIT) {
            target = expected_state & SHARD_LOG_INSTALL_ID_MASK;
            platform_assert(target >= SHARD_LOG_FIRST_GROUP_ID);
            while (__atomic_load_n(&log->accepting.group, __ATOMIC_ACQUIRE)
                   != NULL)
            {
               yield_wait(&waiter);
            }
            break;
         }

         /* An installer owns this generation; let it publish and retry. */
         platform_assert(expected_state >= target,
                         "unexpected install state while sealing group %lu: "
                         "%lu",
                         target,
                         expected_state);
         yield_wait(&waiter);
         continue;
      }

      /* The terminal claim now protects current after its hazard is cleared. */
      shard_log_reservation_slot_clear(log, tid);
      shard_log_wait_for_accepting_publication(log, current);
      platform_assert(current->state == SHARD_LOG_GROUP_OPEN);
      current->state = SHARD_LOG_GROUP_CLOSING;
      current->close = SHARD_LOG_CLOSE_STREAM;
      target         = current->id;
      /* install.state already publishes the terminal ticket. */
      __atomic_store_n(&log->accepting.group, NULL, __ATOMIC_SEQ_CST);
      break;
   }

   return shard_log_wait_for_ticket_to_be_durable(log, target);
}

/* Final destruction, called by the thread which releases the last handle ref.
 */
static void
shard_log_destroy(shard_log *log)
{
   mini_release(&log->mini);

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

   platform_status rc = platform_mutex_destroy(&log->durability_lock);
   platform_assert_status_ok(rc);
   rc = platform_mutex_destroy(&log->graduate_lock);
   platform_assert_status_ok(rc);
   rc = platform_mutex_destroy(&log->group_pool_lock);
   platform_assert_status_ok(rc);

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

   for (threadid tid = 0; tid < MAX_THREADS; tid++) {
      platform_assert(shard_log_reservation_slot_load(log, tid) == 0,
                      "log_deinit with an unconsumed operation");
   }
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
   __atomic_store_n(&log->accepting.group, current, __ATOMIC_RELAXED);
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
