// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 *-----------------------------------------------------------------------------
 * clockcache.c --
 *
 *     This file contains the implementation for a concurrent clock cache.
 *-----------------------------------------------------------------------------
 */
#include "clockcache.h"
#include "clockcache_map.h"
#include "platform_threads.h"
#include "wait.h"
#include "platform_typed_alloc.h"
#include "platform_time.h"
#include "platform_buffer.h"
#include "allocator.h"
#include "platform_io.h"

#ifdef RECORD_ACQUISITION_STACKS
#   include "platform_backtrace.h"
#endif

#include "poison.h"

/*
 *-----------------------------------------------------------------------------
 * Constants and Fixed Parameters
 *-----------------------------------------------------------------------------
 */

// Number of entries to clean/evict/get_free in one clock batch
#define CC_ENTRIES_PER_BATCH 64

// Number of batches that the cleaner hand is ahead of the evictor hand
#define CC_CLEANER_GAP 512

// Number of batches a thread tries while looking for a free page before it
// yields, so the time between yields does not grow with the cache size
#define CC_BATCHES_BETWEEN_YIELDS 16

/*
 * How many times a thread blocked in clockcache_get_write() will re-issue a
 * failed writeback itself before falling back to waiting for the cleaner or a
 * checkpoint pass. Bounds the work -- and the I/O -- done inside a lock
 * acquisition when a device is failing persistently.
 */
#define CC_MAX_WRITEBACK_SYNC_RETRIES 8

/*
 * How long cache_evict() tries to evict a page which somebody has a reference
 * to. Threads of other databases have one only for a moment, but they can lose
 * the CPU then. Any other reference is a mistake of the caller.
 */
#define CC_MAX_EVICTION_WAIT_NS SEC_TO_NSEC(10)

/*
 *-----------------------------------------------------------------------------
 * Clockcache Operations Logging and Address Tracing
 *
 *      clockcache_log, etc. are used to write an output of cache operations to
 *      a log file for debugging purposes. If CC_LOG is set, then all output is
 *      written. If ADDR_TRACING is set, then only operations which affect
 *      entries with either entry_number TRACE_ENTRY or key TRACE_KEY are
 *      written.
 *
 *      clockcache_log_stream should be called between platform_open_log_stream
 *      and platform_close_log_stream.
 *
 *      Note: these are debug functions, so calling platform_get_tid()
 *      potentially repeatedly is ok.
 *-----------------------------------------------------------------------------
 */

void
clockcache_print(platform_log_handle *log_handle, clockcache *cc);

#ifdef ADDR_TRACING
#   define clockcache_log(key, entry, message, ...)                            \
      do {                                                                     \
         if (key == TRACE_KEY || entry == TRACE_ENTRY) {                       \
            platform_handle_log(cc->logfile,                                   \
                                "(%lu) " message,                              \
                                platform_get_tid(),                            \
                                ##__VA_ARGS__);                                \
         }                                                                     \
      } while (0)
#   define clockcache_log_stream(key, entry, message, ...)                     \
      do {                                                                     \
         if (key == TRACE_KEY || entry == TRACE_ENTRY) {                       \
            platform_log_stream(                                               \
               "(%lu) " message, platform_get_tid(), ##__VA_ARGS__);           \
         }                                                                     \
      } while (0)
#else
#   ifdef CC_LOG
#      define clockcache_log(key, entry, message, ...)                         \
         do {                                                                  \
            (void)(key);                                                       \
            platform_handle_log(cc->logfile,                                   \
                                "(%lu) " message,                              \
                                platform_get_tid(),                            \
                                ##__VA_ARGS__);                                \
         } while (0)

#      define clockcache_log_stream(key, entry, message, ...)                  \
         platform_log_stream(                                                  \
            "(%lu) " message, platform_get_tid(), ##__VA_ARGS__);
#   else
#      define clockcache_log(key, entry, message, ...)                         \
         do {                                                                  \
            (void)(key);                                                       \
            (void)(entry);                                                     \
            (void)(message);                                                   \
         } while (0)
#      define clockcache_log_stream(key, entry, message, ...)                  \
         do {                                                                  \
            (void)(key);                                                       \
            (void)(entry);                                                     \
            (void)(message);                                                   \
         } while (0)
#   endif
#endif

#if defined CC_LOG || defined ADDR_TRACING
#   define clockcache_open_log_stream() platform_open_log_stream()
#else
#   define clockcache_open_log_stream()
#endif

#if defined CC_LOG || defined ADDR_TRACING
#   define clockcache_close_log_stream() platform_close_log_stream(cc->logfile)
#else
#   define clockcache_close_log_stream()
#endif

/*
 *-----------------------------------------------------------------------------
 * clockcache_entry --
 *
 *     The meta data entry in the cache. Each entry has the underlying
 *     shared cache_page identity together with some flags.
 *-----------------------------------------------------------------------------
 */

/*
 *-----------------------------------------------------------------------------
 * Definitions for entry_status (clockcache_entry->status)
 *-----------------------------------------------------------------------------
 */
#define CC_FREE        (1u << 0) // entry is free
#define CC_ACCESSED    (1u << 1) // access bit prevents eviction for one cycle
#define CC_CLEAN       (1u << 2) // page has no new changes
#define CC_WRITEBACK   (1u << 3) // page is actively in writeback
#define CC_LOADING     (1u << 4) // page is actively being read from disk
#define CC_WRITELOCKED (1u << 5) // write lock is held
#define CC_CLAIMED     (1u << 6) // claim is held
/*
 * A writeback of this page failed. The page stays dirty and stays in
 * CC_WRITEBACK, which leaves it un-claimable (try_set_writeback needs a
 * cleanable status), un-evictable (try_evict needs CC_CLEAN) and un-writable
 * (get_write excludes pages in writeback) -- exactly the exclusions a retry
 * needs. It also pins dirty_generation, which is what keeps an outstanding
 * cache_writeback_request naming this page valid. Cleared only by a thread that
 * claims the retry.
 */
#define CC_WRITEBACK_ERROR (1u << 7)

/* Common status flag combinations */
// free entry
#define CC_FREE_STATUS (0 | CC_FREE)

// evictable unlocked page
#define CC_EVICTABLE_STATUS (0 | CC_CLEAN)

// evictable locked page
#define CC_LOCKED_EVICTABLE_STATUS (0 | CC_CLEAN | CC_CLAIMED | CC_WRITELOCKED)

// accessed, but otherwise evictable page
#define CC_ACCESSED_STATUS (0 | CC_ACCESSED | CC_CLEAN)

// newly allocated page (dirty, writelocked)
#define CC_ALLOC_STATUS (0 | CC_WRITELOCKED | CC_CLAIMED)

// eligible for writeback (unaccessed)
#define CC_CLEANABLE1_STATUS /* dirty */ (0)

// eligible for writeback (accessed)
#define CC_CLEANABLE2_STATUS /* dirty */ (0 | CC_ACCESSED)

// actively in writeback (unaccessed)
#define CC_WRITEBACK1_STATUS (0 | CC_WRITEBACK)

// actively in writeback (accessed)
#define CC_WRITEBACK2_STATUS (0 | CC_ACCESSED | CC_WRITEBACK)

// loading for read
#define CC_READ_LOADING_STATUS (0 | CC_ACCESSED | CC_CLEAN | CC_LOADING)

/*
 *-----------------------------------------------------------------------------
 * Clock cache Functions
 *-----------------------------------------------------------------------------
 */
/*-----------------------------------------------------------------------------
 * clockcache_{set/clear/test}_flag --
 *
 *      Atomically sets, clears or tests the given flag in the entry.
 *-----------------------------------------------------------------------------
 */

/* Validate entry_number, and return addr of clockcache_entry slot */
static inline clockcache_entry *
clockcache_get_entry(clockcache *cc, uint32 entry_number)
{
   debug_assert(entry_number < cc->cfg->page_capacity,
                "entry_number=%u is out-of-bounds. Should be < %d.",
                entry_number,
                cc->cfg->page_capacity);
   return (&cc->entry[entry_number]);
}

static inline entry_status
clockcache_get_status(clockcache *cc, uint32 entry_number)
{
   return __atomic_load_n(&clockcache_get_entry(cc, entry_number)->status,
                          __ATOMIC_SEQ_CST);
}

static inline void
clockcache_set_status(clockcache *cc, uint32 entry_number, entry_status status)
{
   __atomic_store_n(&clockcache_get_entry(cc, entry_number)->status,
                    status,
                    __ATOMIC_RELEASE);
}
static inline entry_status
clockcache_set_flag(clockcache *cc, uint32 entry_number, entry_status flag)
{
   return flag
          & __sync_fetch_and_or(&clockcache_get_entry(cc, entry_number)->status,
                                flag);
}

static inline uint32
clockcache_clear_flag(clockcache *cc, uint32 entry_number, entry_status flag)
{
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
   return flag & __sync_fetch_and_and(&entry->status, ~flag);
}

static inline uint32
clockcache_test_flag(clockcache *cc, uint32 entry_number, entry_status flag)
{
   return flag & clockcache_get_status(cc, entry_number);
}

/*
 *--------------------------------------------------------------------------
 * Dirty-generation bookkeeping
 *
 * Each entry records the generation in which its current dirty interval began
 * (0 when clean/free). A writeback fence takes a "cut" of the generation
 * counter and drains every entry stamped at or below that cut. These
 * transitions need no dedicated lock: clockcache_dirty_begin runs under the
 * page's write lock, and a write lock cannot be held while CC_WRITEBACK is set
 * (see clockcache_get_write), so a clean->dirty transition never races a
 * writeback completion on the same entry.
 *--------------------------------------------------------------------------
 */
static void
clockcache_dirty_begin(clockcache *cc, uint32 entry_number)
{
   if (clockcache_test_flag(cc, entry_number, CC_CLEAN)) {
      clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
      debug_assert(__atomic_load_n(&entry->dirty_generation, __ATOMIC_RELAXED)
                   == 0);
      // Stamp before clearing CC_CLEAN so a fence that observes the page dirty
      // always sees a valid generation. clear_flag is a full barrier.
      __atomic_store_n(&entry->dirty_generation,
                       __atomic_load_n(&cc->dirty_generation, __ATOMIC_RELAXED),
                       __ATOMIC_RELAXED);
      clockcache_clear_flag(cc, entry_number, CC_CLEAN);
   }
}

/*
 * The dirty interval the entry is currently in, or 0 if it is clean.
 *
 * Meaningful as a writeback receipt only when read while CC_WRITEBACK is set,
 * which excludes the writer and so pins the interval; see
 * clockcache_writeback_page().
 */
static inline uint64
clockcache_writeback_get_generation(clockcache *cc, uint32 entry_number)
{
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
   // Pairs with the store in clockcache_dirty_complete_writeback().
   return __atomic_load_n(&entry->dirty_generation, __ATOMIC_ACQUIRE);
}

/*
 * Record a failed writeback. Deliberately leaves both dirty_generation and
 * CC_WRITEBACK alone: the page must stay excluded from claiming, eviction and
 * writing until a retry succeeds, and its generation must stay pinned so that
 * an outstanding writeback receipt naming it stays valid. See
 * CC_WRITEBACK_ERROR.
 */
static void
clockcache_dirty_fail_writeback(clockcache *cc, uint32 entry_number)
{
   debug_only uint32 was_error =
      clockcache_set_flag(cc, entry_number, CC_WRITEBACK_ERROR);
   debug_assert(!was_error, "writeback failed twice with no retry in between");
}

/*
 * Mark an entry clean once its writeback has completed.
 *
 * CC_CLEAN must be set before the generation is cleared: a fence or receipt
 * that reads generation 0 is done, and its caller may then expect the page to
 * be clean (see clockcache_flush()). Together with clockcache_dirty_begin(),
 * this means that a dirty page in the cache always has a generation.
 *
 * CC_CLEAN must also be set before CC_WRITEBACK is cleared: the intermediate
 * CC_CLEAN|CC_WRITEBACK state is not cleanable, so no thread can start a
 * duplicate writeback in the gap. And CC_WRITEBACK must be cleared last: see
 * clockcache_writeback_get_page_status().
 */
static void
clockcache_dirty_complete_writeback(clockcache *cc, uint32 entry_number)
{
   debug_only uint32 was_clean =
      clockcache_set_flag(cc, entry_number, CC_CLEAN);
   debug_assert(!was_clean);
   __atomic_store_n(&clockcache_get_entry(cc, entry_number)->dirty_generation,
                    0,
                    __ATOMIC_RELEASE);
   debug_only uint32 was_writeback =
      clockcache_clear_flag(cc, entry_number, CC_WRITEBACK);
   debug_assert(was_writeback);
}

#ifdef RECORD_ACQUISITION_STACKS
static inline uint64
clockcache_total_refs(clockcache *cc, uint32 entry_number);

static void
clockcache_record_backtrace(clockcache *cc, uint32 entry_number)
{
   // clang-format off
   int myhistindex = __sync_fetch_and_add(
                            &clockcache_get_entry(cc, entry_number)->next_history_record,
                            1);
   // clang-format on
   myhistindex = myhistindex % NUM_HISTORY_RECORDS;

   // entry_number is now known to be valid; offset into slot directly.
   clockcache_entry *myEntry = &cc->entry[entry_number];

   myEntry->history[myhistindex].status =
      __atomic_load_n(&myEntry->status, __ATOMIC_SEQ_CST);
   myEntry->history[myhistindex].refcount =
      clockcache_total_refs(cc, entry_number);
   platform_backtrace(myEntry->history[myhistindex].backtrace,
                      NUM_HISTORY_RECORDS);
}
#else
#   define clockcache_record_backtrace(a, b)
#endif

/*
 *----------------------------------------------------------------------
 *
 * Utility functions
 *
 *----------------------------------------------------------------------
 */

static inline uint64
clockcache_config_page_size(const clockcache_config *cfg)
{
   return cfg->page_size;
}

static inline uint64
clockcache_config_extent_size(const clockcache_config *cfg)
{
   return cfg->extent_size;
}

static inline uint64
clockcache_multiply_by_page_size(const clockcache *cc, uint64 pages)
{
   return pages << cc->cfg->log_page_size;
}

static inline uint64
clockcache_divide_by_page_size(const clockcache *cc, uint64 bytes)
{
   return bytes >> cc->cfg->log_page_size;
}

/*
 * The key for an address which cannot be that of a page. It is not in the map,
 * and the address it stands for is not valid on any disk.
 */
#define CC_BAD_KEY 0

static __attribute__((noinline)) uint64
clockcache_reject_addr(uint64 addr)
{
   platform_error_log("Misaligned page addr %lu\n", addr);
   return CC_BAD_KEY;
}

static inline uint64
clockcache_disk_key(const clockcache_disk *disk, uint64 addr)
{
   // Shifting a misaligned address would turn it into a valid one.
   if (UNLIKELY(addr % CACHE_KEY_UNIT != 0)) {
      return clockcache_reject_addr(addr);
   }
   return disk->key_base | (addr >> CACHE_LOG_KEY_UNIT);
}

static inline uint64
clockcache_key_addr(uint64 key)
{
   return key << CACHE_LOG_KEY_UNIT; // drops the id of the disk
}

static inline uint32
clockcache_key_disk_id(uint64 key)
{
   return key >> CC_DISK_ID_SHIFT;
}

static inline bool32
clockcache_disk_has_key(const clockcache_disk *disk, uint64 key)
{
   return clockcache_key_disk_id(key ^ disk->key_base) == 0;
}

/* The key of the page which is num_pages after the one with this key */
static inline uint64
clockcache_key_add_pages(const clockcache *cc, uint64 key, uint64 num_pages)
{
   return key + num_pages * cc->cfg->keys_per_page;
}

static inline bool32
clockcache_keys_share_extent(const clockcache *cc, uint64 key1, uint64 key2)
{
   return (key1 ^ key2) < cc->cfg->keys_per_extent;
}

static inline uint32
clockcache_lookup(const clockcache *cc, uint64 key)
{
   // This catches callers which pass an address instead of a key. If they look
   // for all pages of an extent with a bad address, the keys count up from
   // CC_BAD_KEY.
   debug_assert(clockcache_key_disk_id(key) != CC_NO_DISK_ID
                || key - CC_BAD_KEY < cc->cfg->keys_per_extent);
   return clockcache_map_lookup(&cc->map, key);
}

static inline void
clockcache_assert_page_type_valid(uint64 key, page_type type)
{
   platform_assert(type >= PAGE_TYPE_FIRST && type < NUM_PAGE_TYPES,
                   "Invalid page type %d for addr %lu",
                   type,
                   clockcache_key_addr(key));
}

/* CC_BAD_KEY is not valid, because no page is in the first extent of a disk. */
MIGHT_WAIT static inline bool32
clockcache_page_valid(clockcache_disk *disk, uint64 key)
{
   return allocator_page_valid(disk->al, clockcache_key_addr(key));
}

MIGHT_WAIT static inline void
clockcache_assert_page_access_valid(clockcache_disk *disk,
                                    uint64           key,
                                    page_type        type)
{
   clockcache_assert_page_type_valid(key, type);

   /*
    * Keep the allocation check in production too. A page address can be in
    * range yet name an extent that a malicious refcount map marks free.
    * allocator_page_valid() checks range and alignment before reading the map.
    */
   platform_assert(clockcache_page_valid(disk, key),
                   "Invalid or unallocated page addr %lu (type %d)",
                   clockcache_key_addr(key),
                   type);
}

static inline clockcache_entry *
clockcache_page_to_entry(const clockcache *cc, page_handle *page)
{
   return (clockcache_entry *)page->page;
}

static inline uint32
clockcache_page_to_entry_number(const clockcache *cc, page_handle *page)
{
   return clockcache_page_to_entry(cc, page) - cc->entry;
}

static inline uint32
clockcache_data_to_entry_number(const clockcache *cc, char *data)
{
   return clockcache_divide_by_page_size(cc, data - cc->data);
}

debug_only static inline clockcache_entry *
clockcache_data_to_entry(const clockcache *cc, char *data)
{
   return &cc->entry[clockcache_data_to_entry_number(cc, data)];
}

static inline uint64
clockcache_page_size(const clockcache *cc)
{
   return clockcache_config_page_size(cc->cfg);
}

static inline uint64
clockcache_extent_size(const clockcache *cc)
{
   return clockcache_config_extent_size(cc->cfg);
}

/*
 *-----------------------------------------------------------------------------
 * ref counts
 *
 *      Each entry has a distributed ref count. This ref count is striped
 *      across cache lines, so the ref count for entry 0 tid 0 is on a
 *      different cache line from both the ref count for entry 1 tid 0 and
 *      entry 0 tid 1. This reduces false sharing.
 *
 *      clockcache_get_ref_internal converts an entry_number to the index of
 *      its counters.
 *-----------------------------------------------------------------------------
 */

static inline uint32
clockcache_get_ref_by_number(clockcache *cc,
                             uint64      rc_number,
                             uint64      counter_no)
{
   counter_no %= CC_RC_WIDTH;
   debug_assert(rc_number < cc->rc_stride);
   return __atomic_load_n(&cc->refcount[counter_no * cc->rc_stride + rc_number],
                          __ATOMIC_SEQ_CST);
}

static inline uint32
clockcache_get_ref(clockcache *cc, uint32 entry_number, uint64 counter_no)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   return clockcache_get_ref_by_number(cc, rc_number, counter_no);
}

/* Diagnostic snapshot only. Each stripe can change during the scan. */
static inline uint64
clockcache_total_refs(clockcache *cc, uint32 entry_number)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   uint64 total     = 0;
   for (uint64 stripe = 0; stripe < CC_RC_WIDTH; stripe++) {
      total += clockcache_get_ref_by_number(cc, rc_number, stripe);
   }
   return total;
}

static inline void
clockcache_inc_ref_by_number(clockcache *cc,
                             uint32      entry_number,
                             uint64      rc_number,
                             threadid    counter_no)
{
   counter_no %= CC_RC_WIDTH;
   debug_assert(rc_number < cc->rc_stride);

   uint32 count =
      __atomic_add_fetch(&cc->refcount[counter_no * cc->rc_stride + rc_number],
                         1,
                         __ATOMIC_SEQ_CST);
   platform_assert(count <= MAX_READ_REFCOUNT,
                   "Read refcount overflow for entry %u, stripe %lu\n",
                   entry_number,
                   counter_no);
}

static inline void
clockcache_inc_ref(clockcache *cc, uint32 entry_number, threadid counter_no)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   clockcache_inc_ref_by_number(cc, entry_number, rc_number, counter_no);
}

static inline void
clockcache_dec_ref_by_number(clockcache *cc,
                             uint32      entry_number,
                             uint64      rc_number,
                             threadid    counter_no)
{
   threadid input_counter_no = counter_no;

   counter_no %= CC_RC_WIDTH;
   debug_assert(rc_number < cc->rc_stride);

   uint32 refcount = __sync_fetch_and_sub(
      &cc->refcount[counter_no * cc->rc_stride + rc_number], 1);
   platform_assert((refcount != 0),
                   "Invalid refcount, %u, before decrement."
                   " input counter_no=%lu, rc_number=%lu, counter_no=%lu\n",
                   refcount,
                   input_counter_no,
                   rc_number,
                   counter_no);
}

static inline void
clockcache_dec_ref(clockcache *cc, uint32 entry_number, threadid counter_no)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   clockcache_dec_ref_by_number(cc, entry_number, rc_number, counter_no);
}

static inline uint32
clockcache_get_pin_by_number(clockcache *cc, uint64 rc_number)
{
   debug_assert(rc_number < cc->rc_stride);
   return __atomic_load_n(&cc->pincount[rc_number], __ATOMIC_SEQ_CST);
}

static inline uint32
clockcache_get_pin(clockcache *cc, uint32 entry_number)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   return clockcache_get_pin_by_number(cc, rc_number);
}

static inline void
clockcache_inc_pin(clockcache *cc, uint32 entry_number)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   debug_assert(rc_number < cc->rc_stride);
   uint32 count =
      __atomic_add_fetch(&cc->pincount[rc_number], 1, __ATOMIC_SEQ_CST);
   platform_assert(
      count <= INT32_MAX, "Pin count overflow for entry %u\n", entry_number);
}

static inline void
clockcache_dec_pin(clockcache *cc, uint32 entry_number)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   debug_assert(rc_number < cc->rc_stride);
   uint32 refcount = __sync_fetch_and_sub(&cc->pincount[rc_number], 1);
   platform_assert(refcount != 0);
}

static inline void
clockcache_reset_pin(clockcache *cc, uint32 entry_number)
{
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);
   debug_assert(rc_number < cc->rc_stride);
   if (__atomic_load_n(&cc->pincount[rc_number], __ATOMIC_SEQ_CST) != 0) {
      __sync_lock_test_and_set(&cc->pincount[rc_number], 0);
   }
}

/*
 * For debugging: nobody may have a reference to a page of the disk, or a write
 * lock on it. Threads of other databases can have them for a moment, when they
 * try to evict the page, so wait for those.
 */
MIGHT_WAIT static void
clockcache_assert_no_locks_held(clockcache_disk *disk)
{
   clockcache *cc = disk->cc;
   for (uint32 entry_no = 0; entry_no < cc->cfg->page_capacity; entry_no++) {
      yield_waiter waiter = YIELD_WAITER;
      timestamp    start  = platform_get_timestamp();
      while (clockcache_total_refs(cc, entry_no) != 0
             || clockcache_test_flag(cc, entry_no, CC_WRITELOCKED))
      {
         uint64 key = clockcache_entry_key(clockcache_get_entry(cc, entry_no));
         if (key != CC_UNMAPPED_KEY && !clockcache_disk_has_key(disk, key)) {
            break;
         }
         platform_assert(platform_timestamp_elapsed(start)
                            < CC_MAX_EVICTION_WAIT_NS,
                         "entry %u at addr %lu is in use, with status 0x%x and "
                         "%lu references",
                         entry_no,
                         clockcache_key_addr(key),
                         clockcache_get_status(cc, entry_no),
                         clockcache_total_refs(cc, entry_no));
         yield_wait(&waiter);
      }
   }
}

/*
 *----------------------------------------------------------------------
 *
 * page locking functions
 *
 *----------------------------------------------------------------------
 */

typedef enum {
   GET_RC_SUCCESS = 0,
   GET_RC_CONFLICT,
   GET_RC_EVICTED,
   GET_RC_FLUSHING,
} get_rc;

/*
 *----------------------------------------------------------------------
 * clockcache_try_get_read
 *
 *      returns:
 *      - GET_RC_SUCCESS if a read lock was obtained
 *      - GET_RC_EVICTED if the entry was evicted
 *      - GET_RC_CONFLICT if another thread holds a write lock
 *
 *      does not block
 *----------------------------------------------------------------------
 */
static get_rc
clockcache_try_get_read_by_number(clockcache *cc,
                                  uint32      entry_number,
                                  uint64      rc_number,
                                  bool32      set_access)
{
   const threadid    tid   = platform_get_tid();
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);

   // first check if write lock is held
   entry_status status = __atomic_load_n(&entry->status, __ATOMIC_SEQ_CST);
   if (UNLIKELY(status & CC_WRITELOCKED)) {
      return GET_RC_CONFLICT;
   }

   // then obtain the read lock
   clockcache_inc_ref_by_number(cc, entry_number, rc_number, tid);

   status            = __atomic_load_n(&entry->status, __ATOMIC_SEQ_CST);
   uint32 cc_free    = status & CC_FREE;
   uint32 cc_writing = status & CC_WRITELOCKED;
   if (LIKELY(!cc_free && !cc_writing)) {
      // test and test and set to reduce contention
      if (set_access && !(status & CC_ACCESSED)) {
         clockcache_set_flag(cc, entry_number, CC_ACCESSED);
      }
      clockcache_record_backtrace(cc, entry_number);
      return GET_RC_SUCCESS;
   }

   // cannot hold the read lock (either write lock is held or entry has been
   // evicted), dec ref and return
   clockcache_dec_ref_by_number(cc, entry_number, rc_number, tid);

   if (cc_free) {
      return GET_RC_EVICTED;
   }

   // must be cc_writing
   debug_assert(cc_writing);
   return GET_RC_CONFLICT;
}

static get_rc
clockcache_try_get_read(clockcache *cc, uint32 entry_number, bool32 set_access)
{
   const threadid    tid   = platform_get_tid();
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);

   entry_status status = __atomic_load_n(&entry->status, __ATOMIC_SEQ_CST);
   if (UNLIKELY(status & CC_WRITELOCKED)) {
      return GET_RC_CONFLICT;
   }

   clockcache_inc_ref(cc, entry_number, tid);

   status            = __atomic_load_n(&entry->status, __ATOMIC_SEQ_CST);
   uint32 cc_free    = status & CC_FREE;
   uint32 cc_writing = status & CC_WRITELOCKED;
   if (LIKELY(!cc_free && !cc_writing)) {
      if (set_access && !(status & CC_ACCESSED)) {
         clockcache_set_flag(cc, entry_number, CC_ACCESSED);
      }
      clockcache_record_backtrace(cc, entry_number);
      return GET_RC_SUCCESS;
   }

   clockcache_dec_ref(cc, entry_number, tid);

   if (cc_free) {
      return GET_RC_EVICTED;
   }
   return GET_RC_CONFLICT;
}

/*
 * Out of line so that uncontended reads do not pay for setting up a wait.
 *
 * Another page can have taken the entry. Do not wait for its writer, who could
 * itself be waiting for another disk, which may be broken.
 */
MIGHT_WAIT static __attribute__((noinline)) get_rc
clockcache_get_read_contended(clockcache *cc, uint32 entry_number, uint64 key)
{
   clockcache_entry *entry  = clockcache_get_entry(cc, entry_number);
   yield_waiter      waiter = YIELD_WAITER;
   get_rc            rc     = GET_RC_CONFLICT;
   while (rc == GET_RC_CONFLICT && clockcache_entry_key(entry) == key) {
      yield_wait(&waiter);
      rc = clockcache_try_get_read(cc, entry_number, TRUE);
   }
   return rc == GET_RC_CONFLICT ? GET_RC_EVICTED : rc;
}

/*
 *----------------------------------------------------------------------
 * clockcache_get_read
 *
 *      returns:
 *      - GET_RC_SUCCESS if a read lock was obtained. The entry can hold
 *        another page than the one with this key.
 *      - GET_RC_EVICTED if that page was evicted
 *
 *      blocks if another thread holds a write lock on the page
 *----------------------------------------------------------------------
 */
MIGHT_WAIT static get_rc
clockcache_get_read(clockcache *cc, uint32 entry_number, uint64 key)
{
   might_yield();
   get_rc rc = clockcache_try_get_read(cc, entry_number, TRUE);
   if (rc == GET_RC_CONFLICT) {
      rc = clockcache_get_read_contended(cc, entry_number, key);
   }
   return rc;
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_get_claim
 *
 *      Attempts to upgrade a read lock to claim.
 *
 *      NOTE: A caller must release the read lock on GET_RC_CONFLICT before
 *      attempting try_get_claim again to avoid deadlock.
 *
 *      returns:
 *      - GET_RC_SUCCESS if a claim was obtained
 *      - GET_RC_CONFLICT if another thread holds a claim (or write lock)
 *
 *      does not block
 *----------------------------------------------------------------------
 */
static get_rc
clockcache_try_get_claim(clockcache *cc, uint32 entry_number)
{
   clockcache_log(0,
                  entry_number,
                  "try_get_claim: entry_number %u claimed: %u\n",
                  entry_number,
                  clockcache_test_flag(cc, entry_number, CC_CLAIMED));

   if (clockcache_set_flag(cc, entry_number, CC_CLAIMED)) {
      clockcache_log(0, entry_number, "return false\n", NULL);
      return GET_RC_CONFLICT;
   }

   clockcache_record_backtrace(cc, entry_number);

   return GET_RC_SUCCESS;
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_retry_writeback
 *
 *      Claims the retry of a failed writeback, returning TRUE if we took it.
 *      Clearing CC_WRITEBACK_ERROR *is* the claim: only one thread can observe
 *      the bit set, so no exact-match compare-and-swap is needed and the other
 *      status bits are irrelevant.
 *
 *      CC_WRITEBACK stays set throughout, so the page remains excluded from
 *      claiming, eviction and writing across the whole failure-and-retry
 *      window, and its dirty_generation stays pinned -- which is what keeps an
 *      outstanding cache_writeback_request naming it valid. The winner must
 *      issue the write, just as if it had won clockcache_try_set_writeback().
 *----------------------------------------------------------------------
 */
static inline bool32
clockcache_try_retry_writeback(clockcache *cc, uint32 entry_number)
{
   return clockcache_clear_flag(cc, entry_number, CC_WRITEBACK_ERROR) != 0;
}

static inline void
clockcache_count_sync(clockcache_disk *disk, page_type type)
{
   cache_stats *stats = &disk->stats[stats_stripe(platform_get_tid())];
   stats_add(&stats->page_writes[type], 1);
   stats_add(&stats->syncs_issued, 1);
}

/*
 *----------------------------------------------------------------------
 * clockcache_writeback_page_sync
 *
 *      Writes a page back synchronously and does the dirty->clean bookkeeping
 *      inline that clockcache_write_callback() would otherwise do.
 *
 *      Synchronous because the caller needs the write to have *landed* before
 *      it can proceed -- see clockcache_get_write(), which cannot take the
 *      write lock until the page leaves CC_WRITEBACK. Issuing asynchronously
 *      would just send it back to waiting. io_write() is a bare pwrite() and
 *      never re-enters the cache, so this is safe to call under the page lock.
 *
 *      The caller must own the writeback claim -- CC_WRITEBACK set with the
 *      error bit clear -- having won clockcache_try_set_writeback() or
 *      clockcache_try_retry_writeback(). On failure the page goes back into the
 *      error state for someone else to retry.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT static void
clockcache_writeback_page_sync(clockcache_disk *disk, uint32 entry_number)
{
   clockcache       *cc    = disk->cc;
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
   uint64            addr  = clockcache_key_addr(clockcache_entry_key(entry));

   debug_assert(clockcache_disk_has_key(disk, clockcache_entry_key(entry)));
   debug_assert(clockcache_test_flag(cc, entry_number, CC_WRITEBACK));
   debug_assert(!clockcache_test_flag(cc, entry_number, CC_WRITEBACK_ERROR));

   if (disk->use_stats) {
      clockcache_count_sync(disk, entry->type);
   }

   platform_status rc =
      io_write(disk->io, entry->page.data, clockcache_page_size(cc), addr);
   if (SUCCESS(rc)) {
      clockcache_dirty_complete_writeback(cc, entry_number);
   } else {
      platform_error_log("clockcache_writeback_page_sync: io_write failed for "
                         "addr %lu: %s\n",
                         addr,
                         platform_status_to_string(rc));
      clockcache_dirty_fail_writeback(cc, entry_number);
   }
}

/*
 *----------------------------------------------------------------------
 * clockcache_get_write
 *
 *      Upgrades a claim to a write lock.
 *
 *      blocks:
 *      - while read locks are released
 *      - while write back completes
 *
 *      cannot fail
 *
 *      Note: does not wait on CC_LOADING. Caller must either ensure that
 *      CC_LOADING is not set prior to calling (e.g. via a prior call to
 *      clockcache_get).
 *----------------------------------------------------------------------
 */
MIGHT_WAIT static void
clockcache_get_write(clockcache_disk *disk, uint32 entry_number, threadid tid)
{
   might_wait_for_io();
   clockcache  *cc        = disk->cc;
   const uint64 rc_number = clockcache_get_ref_internal(cc, entry_number);

   debug_assert(clockcache_test_flag(cc, entry_number, CC_CLAIMED));
   debug_only uint32 was_writing =
      clockcache_set_flag(cc, entry_number, CC_WRITELOCKED);
   debug_assert(!was_writing);
   debug_assert(!clockcache_test_flag(cc, entry_number, CC_LOADING));

   /*
    * The handle owns one reference in its acquisition thread's stripe. The
    * thread upgrading it may differ. Wait for every other reference, including
    * those acquired by a thread that reused the original registration id.
    */
   debug_assert(clockcache_get_ref_by_number(cc, rc_number, tid) >= 1);
   /*
    * Wait for flushing to finish.
    *
    * A page whose writeback failed stays in CC_WRITEBACK (see
    * CC_WRITEBACK_ERROR), so we cannot simply proceed: granting the write lock
    * would let dirty_generation advance, and an outstanding
    * cache_writeback_request naming this page would then read as REDIRTIED --
    * i.e. satisfied -- for contents that never reached the device.
    *
    * We can, however, re-issue the write ourselves instead of waiting for a
    * cleaner or checkpoint pass to happen along. We are already blocked on
    * this exact page, so a synchronous write costs nothing we were not already
    * paying, and it removes the dependency on another actor showing up. Doing
    * so does not grant the lock early, so the receipt stays honest either way.
    */
   uint64    sync_retries     = 0;
   io_waiter writeback_waiter = IO_WAITER(disk->io);
   while (clockcache_test_flag(cc, entry_number, CC_WRITEBACK)) {
      if (sync_retries < CC_MAX_WRITEBACK_SYNC_RETRIES
          && clockcache_try_retry_writeback(cc, entry_number))
      {
         sync_retries++;
         platform_error_log(
            "clockcache_get_write: re-issuing failed writeback of addr %lu "
            "(attempt %lu)\n",
            clockcache_key_addr(
               clockcache_entry_key(clockcache_get_entry(cc, entry_number))),
            sync_retries);
         clockcache_writeback_page_sync(disk, entry_number);
         continue;
      }
      io_wait(&writeback_waiter);
   }

   // Wait for readers to finish
   yield_waiter reader_waiter = YIELD_WAITER_WITH_BACKOFF(1, 1);
   for (threadid thr_i = 0; thr_i < CC_RC_WIDTH; thr_i++) {
      if (tid % CC_RC_WIDTH != thr_i) {
         while (clockcache_get_ref_by_number(cc, rc_number, thr_i)) {
            yield_wait(&reader_waiter);
         }
      } else {
         // we have a single ref, so wait for others to drop
         while (clockcache_get_ref_by_number(cc, rc_number, thr_i) > 1) {
            yield_wait(&reader_waiter);
         }
      }
   }

   clockcache_record_backtrace(cc, entry_number);
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_get_write
 *
 *      Attempts to upgrade a claim to a write lock.
 *
 *      returns:
 *      - GET_RC_SUCCESS if the write lock was obtained
 *      - GET_RC_CONFLICT if another thread holds a read lock
 *
 *      blocks on write back
 *
 *      Note: does not wait on CC_LOADING. Caller must either ensure that
 *      CC_LOADING is not set prior to calling (e.g. via a prior call to
 *      clockcache_get).
 *----------------------------------------------------------------------
 */
static get_rc
clockcache_try_get_write(clockcache *cc, uint32 entry_number, uint64 rc_number)
{
   threadid thr_i;
   threadid tid = platform_get_tid();
   get_rc   rc;

   debug_assert(clockcache_test_flag(cc, entry_number, CC_CLAIMED));
   debug_only uint32 was_writing =
      clockcache_set_flag(cc, entry_number, CC_WRITELOCKED);
   debug_assert(!was_writing);
   debug_assert(!clockcache_test_flag(cc, entry_number, CC_LOADING));

   /*
    * If flushing, then bail. This also covers a page whose writeback failed and
    * is awaiting a retry, since such a page stays in CC_WRITEBACK; the caller
    * will keep retrying until a writeback retry succeeds. See
    * clockcache_get_write() for why we must not grant the lock instead.
    */
   if (clockcache_test_flag(cc, entry_number, CC_WRITEBACK)) {
      rc = GET_RC_FLUSHING;
      goto failed;
   }

   // check for readers
#pragma GCC unroll 4
   for (thr_i = 0; thr_i < CC_RC_WIDTH; thr_i++) {
      if (tid % CC_RC_WIDTH != thr_i) {
         if (clockcache_get_ref_by_number(cc, rc_number, thr_i)) {
            // there is a reader, so bail
            rc = GET_RC_CONFLICT;
            goto failed;
         }
      } else {
         // we have a single ref, so if > 1 bail
         if (clockcache_get_ref_by_number(cc, rc_number, thr_i) > 1) {
            // there is a reader, so bail
            rc = GET_RC_CONFLICT;
            goto failed;
         }
      }
   }

   clockcache_record_backtrace(cc, entry_number);

   return GET_RC_SUCCESS;

failed:
   was_writing = clockcache_clear_flag(cc, entry_number, CC_WRITELOCKED);
   debug_assert(was_writing);
   return rc;
}

/*
 *----------------------------------------------------------------------
 *
 * writeback functions
 *
 *----------------------------------------------------------------------
 */

/*
 *----------------------------------------------------------------------
 * clockcache_ok_to_writeback
 *
 *      Tests the entry to see if write back is possible. Used for test and
 *      test and set.
 *----------------------------------------------------------------------
 */
static inline bool32
clockcache_ok_to_writeback(clockcache *cc,
                           uint32      entry_number,
                           bool32      with_access)
{
   uint32 status = clockcache_get_status(cc, entry_number);
   return (status == CC_CLEANABLE1_STATUS)
          || (with_access && status == CC_CLEANABLE2_STATUS);
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_set_writeback
 *
 *      Atomically sets the CC_WRITEBACK flag if the status permits; current
 *      status must be:
 *         -- CC_CLEANABLE1_STATUS (= 0)                  // dirty
 *         -- CC_CLEANABLE2_STATUS (= 0 | CC_ACCESSED)    // dirty
 *
 *      Returns FALSE only if the page is genuinely not writeback-able (locked,
 *      claimed, already in writeback, clean, ...). The CC_ACCESSED bit can flip
 *      (a reader sets it, the clock hand clears it) between the two
 *      compare-and- swaps, so we retry as long as the status remains one of the
 *      cleanable states rather than spuriously failing on a page that stayed
 *      cleanable.
 *
 *      INVARIANT: a claim cannot be retracted. Once CC_WRITEBACK is set, a
 *      write must be issued and must run to completion, because another thread
 *      may already hold a CC_WRITEBACK_INFLIGHT receipt naming this page's
 *      dirty interval (see cache_writeback_page()). Clearing CC_WRITEBACK
 *      without writing would make that thread's next status poll read the page
 *      as REDIRTIED, which is indistinguishable from a completed write followed
 *      by a legitimate re-dirty -- a silent durability violation. Submission
 *      and completion failures therefore retain CC_WRITEBACK and set
 *      CC_WRITEBACK_ERROR, so waiters report failure and a later caller can
 *      claim a retry of the same dirty interval.
 *----------------------------------------------------------------------
 */
static inline bool32
clockcache_try_set_writeback(clockcache *cc,
                             uint32      entry_number,
                             bool32      with_access)
{
   // Validate first, as we need access to volatile status * below.
   debug_assert(entry_number < cc->cfg->page_capacity,
                "entry_number=%u is out-of-bounds. Should be < %d.",
                entry_number,
                cc->cfg->page_capacity);

   volatile uint32 *status = &cc->entry[entry_number].status;
   while (TRUE) {
      uint32 cur = __atomic_load_n(status, __ATOMIC_SEQ_CST);
      if (cur == CC_CLEANABLE1_STATUS) {
         if (__sync_bool_compare_and_swap(
                status, CC_CLEANABLE1_STATUS, CC_WRITEBACK1_STATUS))
         {
            return TRUE;
         }
      } else if (with_access && cur == CC_CLEANABLE2_STATUS) {
         if (__sync_bool_compare_and_swap(
                status, CC_CLEANABLE2_STATUS, CC_WRITEBACK2_STATUS))
         {
            return TRUE;
         }
      } else {
         // Not a cleanable state: the page cannot be written back right now.
         return FALSE;
      }
      // The CAS failed because the status changed under us. If it is still
      // cleanable, retry; otherwise the next iteration returns FALSE.
   }
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_claim_writeback
 *
 *      Takes ownership of writing a page back, either freshly (it is dirty and
 *      cleanable) or as a retry (an earlier write of it failed). Both outcomes
 *      leave the page in the same state -- CC_WRITEBACK set and owned by us --
 *      so a caller that goes on to issue the I/O need not tell them apart.
 *      That is what lets clockcache_batch_start_writeback()'s extent coalescing
 *      treat a retried page and a freshly dirtied one as interchangeable, and
 *      keeps its backward/forward walk unchanged.
 *
 *      A retry is deliberately not gated on with_access: that bit is a hint
 *      about eviction cost, whereas a failed write must be re-issued regardless
 *      in order to release whatever is blocked behind it.
 *----------------------------------------------------------------------
 */
static inline bool32
clockcache_try_claim_writeback(clockcache *cc,
                               uint32      entry_number,
                               bool32      with_access)
{
   return (clockcache_ok_to_writeback(cc, entry_number, with_access)
           && clockcache_try_set_writeback(cc, entry_number, with_access))
          || clockcache_try_retry_writeback(cc, entry_number);
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_get_read_at
 *
 *      Finds the page with this key and tries to take a reference on it,
 *      without waiting. Fills in *entry_number if the page is resident.
 *
 *      After we look up the page's entry, the page can be evicted and another
 *      page can take the entry. The reference prevents that, so once we have
 *      it, check that the entry still holds our page.
 *
 *      Returns GET_RC_SUCCESS with a reference, GET_RC_CONFLICT if the entry is
 *      write-locked (it may hold another page by now), or GET_RC_EVICTED.
 *----------------------------------------------------------------------
 */
static get_rc
clockcache_try_get_read_at(clockcache *cc, uint64 key, uint32 *entry_number)
{
   *entry_number = clockcache_lookup(cc, key);
   if (*entry_number == CC_UNMAPPED_ENTRY) {
      return GET_RC_EVICTED;
   }
#if SPLINTER_DEBUG
   if (cc->before_writeback_claim != NULL) {
      cc->before_writeback_claim(cc,
                                 clockcache_key_addr(key),
                                 *entry_number,
                                 cc->before_writeback_claim_arg);
   }
#endif
   get_rc rc = clockcache_try_get_read(cc, *entry_number, FALSE);
   if (rc == GET_RC_SUCCESS
       && clockcache_entry_key(clockcache_get_entry(cc, *entry_number)) != key)
   {
      clockcache_dec_ref(cc, *entry_number, platform_get_tid());
      return GET_RC_EVICTED;
   }
   return rc;
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_claim_neighbor
 *
 *      Claims the page with this key for writeback, as
 *      clockcache_try_claim_writeback does, if that is possible right now. This
 *      is opportunistic, so skip the page if it has been evicted. In
 *      particular, never claim another page which has taken its entry: a claim
 *      cannot be retracted (see clockcache_try_set_writeback), so we would have
 *      to write that page.
 *----------------------------------------------------------------------
 */
static bool32
clockcache_try_claim_neighbor(clockcache *cc, uint64 key, bool32 with_access)
{
   uint32 entry_number;
   if (clockcache_try_get_read_at(cc, key, &entry_number) != GET_RC_SUCCESS) {
      return FALSE;
   }
   bool32 claimed =
      clockcache_try_claim_writeback(cc, entry_number, with_access);
   clockcache_dec_ref(cc, entry_number, platform_get_tid());
   return claimed;
}

/*
 *----------------------------------------------------------------------
 *
 * the disks
 *
 *----------------------------------------------------------------------
 */

/*
 * Visit a disk to work with its I/O handle. Returns NULL if there is no such
 * disk. Otherwise, the disk exists until the visitor leaves, because
 * clockcache_unmount() removes it from the table first, and then waits for all
 * visitors. To see each other, both must write before they read.
 */
static clockcache_disk *
clockcache_disk_enter(clockcache *cc, uint32 disk_id)
{
   clockcache_disk_slot *slot = &cc->disks[disk_id];
   __atomic_add_fetch(&slot->num_visitors, 1, __ATOMIC_SEQ_CST);
   clockcache_disk *disk = __atomic_load_n(&slot->disk, __ATOMIC_SEQ_CST);
   if (disk == NULL) {
      __atomic_sub_fetch(&slot->num_visitors, 1, __ATOMIC_RELEASE);
   }
   return disk;
}

static void
clockcache_disk_leave(clockcache *cc, uint32 disk_id)
{
   __atomic_sub_fetch(&cc->disks[disk_id].num_visitors, 1, __ATOMIC_RELEASE);
}

/*
 * A wait for the I/O of any disk, for threads which need any free page.
 *
 * It processes the completions which have arrived, because on a cooperative
 * scheduler, this can be the only thread which does. It does not wait for
 * others, because a disk may be broken, and then they never arrive.
 */
BEGIN_RAW_WAITS
MIGHT_WAIT static void
clockcache_wait_for_any_io(clockcache *cc, wait_state *state)
{
   uint32 highest = __atomic_load_n(&cc->highest_disk_no, __ATOMIC_ACQUIRE);
   for (uint32 disk_no = 1; disk_no <= highest; disk_no++) {
      uint32           disk_id = clockcache_map_disk_id(disk_no);
      clockcache_disk *disk    = clockcache_disk_enter(cc, disk_id);
      if (disk != NULL) {
         io_process_completions(disk->io);
         clockcache_disk_leave(cc, disk_id);
      }
   }
   wait_backoff(state, WAIT_LEVEL_IO);
}
END_RAW_WAITS

#define CC_ANY_IO_WAIT_STATE WAIT_STATE(1, 2048)

struct async_io_state {
   clockcache                  *cc;
   io_async_state_extent_buffer iostate;
};

/* Bounded by the width of the bitvector that tracks the reserve. */
#define CC_IO_STATE_POOL_SIZE (64)
_Static_assert(CC_IO_STATE_POOL_SIZE <= 64,
               "clockcache::io_state_pool_free is a uint64");

/*
 *----------------------------------------------------------------------
 * clockcache_io_state_acquire --
 *
 *      Obtains an async_io_state with which to issue a writeback. Never fails.
 *
 *      Tries the heap first, so the reserve stays untouched in the common case
 *      and its fixed size never caps writeback concurrency. Falls back to the
 *      reserve only when the heap is exhausted, which is exactly when a
 *      writeback most needs to proceed.
 *
 *      An empty reserve means all CC_IO_STATE_POOL_SIZE states are checked out,
 *      i.e. that many writebacks are in flight, so waiting for one to land is
 *      guaranteed to make progress. They can be on any disk.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT static async_io_state *
clockcache_io_state_acquire(clockcache *cc)
{
   might_wait_for_io();
   wait_state waiter = CC_ANY_IO_WAIT_STATE;
   while (TRUE) {
      async_io_state *state = TYPED_MALLOC(PROCESS_PRIVATE_HEAP_ID, state);
      if (state != NULL) {
         return state;
      }

      uint64 free_mask =
         __atomic_load_n(&cc->io_state_pool_free, __ATOMIC_RELAXED);
      while (free_mask != 0) {
         uint64 slot = __builtin_ctzl(free_mask);
         uint64 bit  = 1ULL << slot;
         // Clearing the bit is the claim: whoever observes it set was the one
         // who cleared it.
         uint64 prev = __sync_fetch_and_and(&cc->io_state_pool_free, ~bit);
         if (prev & bit) {
            return &cc->io_state_pool[slot];
         }
         free_mask = prev & ~bit;
      }

      clockcache_wait_for_any_io(cc, &waiter);
   }
}

/*
 *----------------------------------------------------------------------
 * clockcache_io_state_release --
 *
 *      Returns a state obtained from clockcache_io_state_acquire(). Whether it
 *      came from the reserve is decided by its address, so callers need not
 *      remember where it came from.
 *----------------------------------------------------------------------
 */
static void
clockcache_io_state_release(clockcache *cc, async_io_state *state)
{
   if (cc->io_state_pool <= state
       && state < cc->io_state_pool + CC_IO_STATE_POOL_SIZE)
   {
      uint64            slot = (uint64)(state - cc->io_state_pool);
      uint64            bit  = 1ULL << slot;
      debug_only uint64 prev =
         __sync_fetch_and_or(&cc->io_state_pool_free, bit);
      debug_assert(!(prev & bit), "double release of io state slot %lu", slot);
   } else {
      platform_free(PROCESS_PRIVATE_HEAP_ID, state);
   }
}

MIGHT_SPIN static void
clockcache_write_callback(void *wbs)
{
   async_io_state *state = (async_io_state *)wbs;
   clockcache     *cc    = state->cc;

   if (io_async_resume(state->iostate) != ASYNC_STATUS_DONE) {
      return;
   }

   platform_status rc = io_async_state_get_result(state->iostate);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_write_callback: async write failed: %s\n",
                         platform_status_to_string(rc));
   }

   const struct iovec *iovec;
   uint64              count;
   iovec = io_async_state_get_iovec(state->iostate, &count);

   platform_assert(count > 0);
   platform_assert(count <= cc->cfg->pages_per_extent);


   uint64            i;
   uint32            entry_number;
   clockcache_entry *entry;
   uint64            key;
   for (i = 0; i < count; i++) {
      entry_number =
         clockcache_data_to_entry_number(cc, (char *)iovec[i].iov_base);
      entry = clockcache_get_entry(cc, entry_number);
      key   = clockcache_entry_key(entry);

      clockcache_log(key,
                     entry_number,
                     "write_callback i %lu entry %u key 0x%lx\n",
                     i,
                     entry_number,
                     key);

      if (SUCCESS(rc)) {
         clockcache_dirty_complete_writeback(cc, entry_number);
      } else {
         /*
          * One status covers the whole request, so a failure fails every
          * page in it. Some may in fact have landed; retrying is harmless.
          */
         clockcache_dirty_fail_writeback(cc, entry_number);
      }
   }

   io_async_state_deinit(state->iostate);
   clockcache_io_state_release(cc, state);
}

/*
 *----------------------------------------------------------------------
 * clockcache_batch_start_writeback --
 *
 *      Iterates through all pages in the batch and issues writeback for any
 *      which are cleanable. Skips those which are on other disks, unless
 *      disk_id is CC_NO_DISK_ID.
 *
 *      Where possible, the write is extended to the extent, including pages
 *      outside the batch.
 *
 *      If is_urgent is set, pages with CC_ACCESSED are written back, otherwise
 *      they are not.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT static platform_status
clockcache_batch_start_writeback(clockcache *cc,
                                 uint64      batch,
                                 uint32      disk_id,
                                 bool32      is_urgent)
{
   uint32         entry_no, next_entry_no;
   uint64         key, first_key, end_key, i;
   const threadid tid            = platform_get_tid();
   uint64         start_entry_no = batch * CC_ENTRIES_PER_BATCH;
   uint64         end_entry_no   = start_entry_no + CC_ENTRIES_PER_BATCH;

   clockcache_entry *entry, *next_entry;

   debug_assert(tid != INVALID_TID);
   debug_assert(cc != NULL);
   debug_assert(batch < cc->cfg->page_capacity / CC_ENTRIES_PER_BATCH);

   clockcache_open_log_stream();
   clockcache_log_stream(0,
                         0,
                         "batch_start_writeback: %lu, entries %lu-%lu\n",
                         batch,
                         start_entry_no,
                         end_entry_no - 1);

   uint64 page_keys = cc->cfg->keys_per_page;

   // Iterate through the entries in the batch and try to write out the extents.
   for (entry_no = start_entry_no; entry_no < end_entry_no; entry_no++) {
      entry = &cc->entry[entry_no];
      if (disk_id != CC_NO_DISK_ID
          && clockcache_key_disk_id(clockcache_entry_key(entry)) != disk_id)
      {
         continue;
      }
#if SPLINTER_DEBUG
      if (cc->before_writeback_claim != NULL
          && !clockcache_test_flag(cc, entry_no, CC_CLEAN | CC_FREE))
      {
         cc->before_writeback_claim(
            cc,
            clockcache_key_addr(clockcache_entry_key(entry)),
            entry_no,
            cc->before_writeback_claim_arg);
      }
#endif
      // test and test and set in the if condition
      if (clockcache_try_claim_writeback(cc, entry_no, is_urgent)) {
         // Until we claimed it, the entry could be freed and reused, even for a
         // page of another disk. Then we must write that page.
         key = clockcache_entry_key(entry);
         debug_assert(clockcache_lookup(cc, key) == entry_no);
         first_key = key;
         // walk backwards through extent to find first cleanable entry
         do {
            first_key -= page_keys;
         } while (clockcache_keys_share_extent(cc, first_key, key)
                  && clockcache_try_claim_neighbor(cc, first_key, is_urgent));
         first_key += page_keys;
         end_key = key;
         // walk forwards through extent to find last cleanable entry
         do {
            end_key += page_keys;
         } while (clockcache_keys_share_extent(cc, end_key, key)
                  && clockcache_try_claim_neighbor(cc, end_key, is_urgent));

         async_io_state *state = clockcache_io_state_acquire(cc);

         // The disk is still mounted, because unmounting it waits for pages
         // which are claimed. But once they have been written, we could still
         // be working with its I/O handle, so be a visitor until we are done.
         uint32           visited_id = clockcache_key_disk_id(key);
         clockcache_disk *disk       = clockcache_disk_enter(cc, visited_id);
         platform_assert(disk != NULL);

         state->cc = cc;
         platform_status rc =
            io_async_state_init_extent(state->iostate,
                                       disk->io,
                                       io_async_pwritev,
                                       clockcache_key_addr(first_key),
                                       clockcache_write_callback,
                                       state);
         if (!SUCCESS(rc)) {
            platform_error_log("clockcache_batch_start_writeback: "
                               "io_async_state_init failed: %s\n",
                               platform_status_to_string(rc));
         }
         platform_assert_status_ok(rc);

         uint64 req_count = (end_key - first_key) / page_keys;

         for (i = 0; i < req_count; i++) {
            key           = clockcache_key_add_pages(cc, first_key, i);
            next_entry_no = clockcache_lookup(cc, key);
            platform_assert(next_entry_no != CC_UNMAPPED_ENTRY);
            // We have claimed all these pages, so they are still in the cache.
            debug_assert(clockcache_test_flag(cc, next_entry_no, CC_WRITEBACK));
            next_entry = clockcache_get_entry(cc, next_entry_no);

            clockcache_log_stream(key,
                                  next_entry_no,
                                  "flush: entry %u key 0x%lx\n",
                                  next_entry_no,
                                  key);
            rc = io_async_state_append_page(state->iostate,
                                            next_entry->page.data);
            if (!SUCCESS(rc)) {
               platform_error_log("clockcache_batch_start_writeback: "
                                  "io_async_state_append_page failed: %s\n",
                                  platform_status_to_string(rc));
            }
            platform_assert_status_ok(rc);
         }

         if (disk->use_stats) {
            cache_stats *stats = &disk->stats[stats_stripe(tid)];
            stats_add(&stats->page_writes[entry->type], req_count);
            stats_add(&stats->writes_issued, 1);
         }

         /* Drive submission through the completion handler too: a rejected
          * submission finishes synchronously without scheduling a callback. */
         clockcache_write_callback(state);
         clockcache_disk_leave(cc, visited_id);
      }
   }

   clockcache_close_log_stream();
   return STATUS_OK;
}

/*
 *--------------------------------------------------------------------------
 * clockcache_writeback_dirty --
 *
 * Write back every page of the disk that was dirty when this call began, and
 * wait for those writes (only those) to complete, so a subsequent
 * durable_barrier can make them durable.
 *
 * We take a "cut" by incrementing the dirty generation: pages dirtied before
 * now carry a generation <= cutoff and must be drained; pages dirtied
 * afterward carry a higher generation and never delay this call. This is what
 * lets us avoid io_wait_all, which waits for *global* I/O quiescence -- a
 * condition a busy cache (background cleaner writes, async reads) may never
 * reach. All disks share the generation counter, so this raises the generation
 * of pages which others dirty from now on. That does not affect them.
 *
 * A single scan of the entries suffices, because a generation only ever moves
 * above the cut (a page must go clean before it can be re-dirtied), so an entry
 * that has left the pre-cut set never re-enters it. We first issue writeback
 * for every dirty, unlocked page in one bulk pass so the writes pipeline, then
 * walk the entries once, waiting per entry for its pre-cut interval to drain.
 *
 * The bulk pass leaves every pre-cut page that belongs to this checkpoint in
 * CC_WRITEBACK: such a page is dirty and, under copy-on-write, never locked or
 * claimed (not even to evict it, see clockcache_try_evict), so
 * clockcache_try_set_writeback issues it (or a concurrent cleaner already has,
 * which can be a thread of another database). The drain therefore only has to
 * wait on pages that are in writeback; a pre-cut page that is not in writeback
 * is either already clean, or was held by a writer during the bulk pass and so
 * cannot belong to this checkpoint -- either way we skip it, which is what
 * keeps this deadlock-free.
 * Per-context background reapers complete the issued writes; io_wait() also
 * polls our own context to help things along.
 *
 * Termination: once a page is in writeback the writer is excluded (see
 * clockcache_get_write), so it progresses to clean and, if re-dirtied, moves to
 * a generation above the cut.
 *--------------------------------------------------------------------------
 */
static cache_writeback_status
clockcache_writeback_get_page_status(clockcache *cc, uint64 key, uint64 gen);

MIGHT_WAIT platform_status
clockcache_writeback_dirty(clockcache_disk *disk)
{
   clockcache *cc      = disk->cc;
   uint32      disk_id = clockcache_key_disk_id(disk->key_base);
   uint64      cutoff =
      __atomic_fetch_add(&cc->dirty_generation, 1, __ATOMIC_SEQ_CST);
   platform_assert(cutoff < UINT64_MAX);

   // Bulk-issue writeback for every dirty, unlocked page so the writes pipeline
   // rather than draining one batch at a time.
   for (uint64 batch = 0; batch < cc->cfg->batch_capacity; batch++) {
      platform_status result =
         clockcache_batch_start_writeback(cc, batch, disk_id, TRUE);
      if (!SUCCESS(result)) {
         return result;
      }
   }

   // Wait for each pre-cut interval's writeback to complete, in a single pass.
   platform_status result = STATUS_OK;
   for (uint32 entry_no = 0; entry_no < cc->cfg->page_capacity; entry_no++) {
      uint64 gen = clockcache_writeback_get_generation(cc, entry_no);
      uint64 key = clockcache_entry_key(clockcache_get_entry(cc, entry_no));
      if (gen == 0 || gen > cutoff || !clockcache_disk_has_key(disk, key)) {
         continue;
      }

      io_waiter              waiter = IO_WAITER(disk->io);
      cache_writeback_status status;
      while ((status = clockcache_writeback_get_page_status(cc, key, cutoff))
             == CACHE_WRITEBACK_PENDING)
      {
         io_wait(&waiter);
      }
      if (status == CACHE_WRITEBACK_FAILED) {
         /*
          * This page's write failed and it stays in CC_WRITEBACK until a retry
          * succeeds. Record the failure and keep draining the remaining
          * entries, so that when we do return, no pre-cut write is still
          * outstanding.
          */
         platform_error_log("clockcache_writeback_dirty: writeback of addr "
                            "%lu failed\n",
                            clockcache_key_addr(key));
         result = STATUS_IO_ERROR;
      }
   }

   return result;
}

/*
 *----------------------------------------------------------------------
 *
 * eviction functions
 *
 *----------------------------------------------------------------------
 */

/*
 *----------------------------------------------------------------------
 * clockcache_try_evict
 *
 *      Attempts to evict the page if it is evictable
 *
 *      Evictability requires CC_EVICTABLE_STATUS, i.e. CC_CLEAN and nothing
 *      else, and CC_CLEAN is set only by clockcache_dirty_complete_writeback().
 *      So a page cannot leave the cache before its writeback has completed --
 *      an invariant clockcache_writeback_get_page_status() relies on to treat a
 *      non-resident page as written.
 *
 *      Never claims a dirty page, not even for a moment. Otherwise
 *      clockcache_writeback_dirty() would skip the page, as if its user had
 *      claimed it, and cache_writeback_page() would fail.
 *----------------------------------------------------------------------
 */
MIGHT_SPIN static void
clockcache_try_evict(clockcache *cc, uint32 entry_number)
{
   clockcache_entry *entry     = clockcache_get_entry(cc, entry_number);
   const threadid    tid       = platform_get_tid();
   const uint64      rc_number = clockcache_get_ref_internal(cc, entry_number);

   /* store status for testing, then clear CC_ACCESSED */
   uint32 status = __atomic_load_n(&entry->status, __ATOMIC_SEQ_CST);
   /* T&T&S */
   if (clockcache_test_flag(cc, entry_number, CC_ACCESSED)) {
      clockcache_clear_flag(cc, entry_number, CC_ACCESSED);
   }

   /*
    * perform fast tests and quit if they fail */
   /* Note: this implicitly tests for:
    * CC_ACCESSED, CC_CLAIMED, CC_WRITELOCK, CC_WRITEBACK
    * Note: here is where we check that the evicting thread doesn't hold a read
    * lock itself.
    */
   if (status != CC_EVICTABLE_STATUS
       || clockcache_get_ref_by_number(cc, rc_number, tid)
       || clockcache_get_pin_by_number(cc, rc_number))
   {
      goto out;
   }

   /* try to evict:
    * 1. try to read lock
    * 2. check that the page is still clean, and try to claim
    * 3. try to write lock
    * 4. verify still evictable
    * 5. clear lookup, key
    * 6. set status to CC_FREE_STATUS (clears claim and write lock)
    * 7. release read lock */

#if SPLINTER_DEBUG
   if (cc->before_eviction_ref != NULL) {
      cc->before_eviction_ref(cc,
                              clockcache_key_addr(clockcache_entry_key(entry)),
                              entry_number,
                              cc->before_eviction_ref_arg);
   }
#endif

   /* 1. try to read lock */
   if (clockcache_try_get_read_by_number(cc, entry_number, rc_number, FALSE)
       != GET_RC_SUCCESS)
   {
      goto out;
   }

   /*
    * 2. try to claim
    *      -- first check if somebody has dirtied the page in the meantime. From
    *         now on, nobody can, because that takes a write lock, and whoever
    *         wants that waits for our read lock.
    */
   if (clockcache_get_status(cc, entry_number) != CC_EVICTABLE_STATUS) {
      goto release_ref;
   }
   if (clockcache_try_get_claim(cc, entry_number) != GET_RC_SUCCESS) {
      goto release_ref;
   }
   debug_assert(clockcache_test_flag(cc, entry_number, CC_CLEAN));

   /*
    * 3. try to write lock
    *      -- first check if loading
    */
   if (clockcache_test_flag(cc, entry_number, CC_LOADING)
       || clockcache_try_get_write(cc, entry_number, rc_number)
             != GET_RC_SUCCESS)
   {
      goto release_claim;
   }

   /* 4. verify still evictable
    * redo fast tests in case another thread has changed the status before we
    * obtained the lock
    * note: do not re-check the ref count for the active thread, because
    * it acquired a read lock in order to lock the entry.
    */
   status = __atomic_load_n(&entry->status, __ATOMIC_SEQ_CST);
   if (status != CC_LOCKED_EVICTABLE_STATUS
       || clockcache_get_pin_by_number(cc, rc_number))
   {
      goto release_write;
   }

   /* 5. clear lookup, key */
   uint64 key = clockcache_entry_key(entry);
   if (key != CC_UNMAPPED_KEY) {
      clockcache_map_remove(&cc->map, key, entry_number);
   }
   debug_only uint32 debug_status =
      clockcache_test_flag(cc, entry_number, CC_WRITELOCKED | CC_CLAIMED);
   debug_assert(debug_status);

   /* 6. set status to CC_FREE_STATUS (clears claim and write lock) */
   platform_assert(entry->waiters.head == NULL);
   entry->type = PAGE_TYPE_INVALID;
   __atomic_store_n(&entry->dirty_generation, 0, __ATOMIC_RELAXED);
   clockcache_set_status(cc, entry_number, CC_FREE_STATUS);
   clockcache_log(
      key, entry_number, "evict: entry %u key 0x%lx\n", entry_number, key);

   /* 7. release read lock */
   goto release_ref;

release_write:
   debug_status = clockcache_clear_flag(cc, entry_number, CC_WRITELOCKED);
   debug_assert(debug_status);
release_claim:
   debug_status = clockcache_clear_flag(cc, entry_number, CC_CLAIMED);
   debug_assert(debug_status);
release_ref:
   clockcache_dec_ref_by_number(cc, entry_number, rc_number, tid);
out:
   return;
}

/*
 *----------------------------------------------------------------------
 * clockcache_evict_batch --
 *
 *      Evicts all evictable pages in the batch.
 *----------------------------------------------------------------------
 */
MIGHT_SPIN void
clockcache_evict_batch(clockcache *cc, uint32 batch)
{
   debug_assert(cc != NULL);
   debug_assert(batch < cc->cfg->page_capacity / CC_ENTRIES_PER_BATCH);

   uint32 start_entry_no = batch * CC_ENTRIES_PER_BATCH;
   uint32 end_entry_no   = start_entry_no + CC_ENTRIES_PER_BATCH;

   clockcache_log(0,
                  0,
                  "evict_batch: %u, entries %u-%u\n",
                  batch,
                  start_entry_no,
                  end_entry_no - 1);

   for (uint32 entry_no = start_entry_no; entry_no < end_entry_no; entry_no++) {
      clockcache_try_evict(cc, entry_no);
   }
}

static inline bool32
clockcache_try_lock_batch(clockcache *cc, uint32 batch)
{
   bool32 *busy     = &cc->batches[batch].busy;
   bool32  expected = FALSE;
   return !__atomic_load_n(busy, __ATOMIC_RELAXED)
          && __atomic_compare_exchange_n(
             busy, &expected, TRUE, FALSE, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED);
}

static inline void
clockcache_unlock_batch(clockcache *cc, uint32 batch)
{
   debug_assert(__atomic_load_n(&cc->batches[batch].busy, __ATOMIC_RELAXED));
   __atomic_store_n(&cc->batches[batch].busy, FALSE, __ATOMIC_RELEASE);
}

/*
 * Move the clock hand forward, cleaning and evicting a batch. Clean accessed
 * pages too when is_urgent is set (after a pass through the cache).
 * Return a locked batch or CC_UNMAPPED_ENTRY if the batch is busy. The
 * caller counts both busy and full batches toward the same scan budget.
 */
MIGHT_WAIT static uint32
clockcache_try_acquire_batch(clockcache *cc, bool32 is_urgent)
{
   uint32 evict_hand =
      __sync_add_and_fetch(&cc->evict_hand, 1) % cc->cfg->batch_capacity;
   uint32 cleaner_hand =
      (evict_hand + cc->cleaner_gap) % cc->cfg->batch_capacity;
   if (clockcache_try_lock_batch(cc, cleaner_hand)) {
      platform_status rc = clockcache_batch_start_writeback(
         cc, cleaner_hand, CC_NO_DISK_ID, is_urgent);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "clockcache_try_acquire_batch: writeback failed: %s\n",
            platform_status_to_string(rc));
      }
      clockcache_unlock_batch(cc, cleaner_hand);
   }

   if (!clockcache_try_lock_batch(cc, evict_hand)) {
      return CC_UNMAPPED_ENTRY;
   }
   clockcache_evict_batch(cc, evict_hand);
   return evict_hand;
}


/*
 *----------------------------------------------------------------------
 * clockcache_get_free_page --
 *
 *      Returns a free page with the given status and ref count. To prefetch a
 *      page, pass its disk. Then this returns CC_UNMAPPED_ENTRY after three
 *      unsuccessful passes. Otherwise pass NULL.
 *
 *      To load a page for a reader, pass its key. Then this returns
 *      CC_UNMAPPED_ENTRY if an unsuccessful pass ends and another thread has
 *      brought the page into the cache. The caller must use that one: readers
 *      may hold all entries, including this one, until the caller releases
 *      pages which it holds itself, so waiting for a free entry could take
 *      forever. Otherwise pass CC_UNMAPPED_KEY.
 *
 *      A pass is batch_capacity attempts by this thread. When many threads
 *      search at once, the shared hand laps the cache several times per
 *      pass, so a thread cleans urgently, or gives up a prefetch, only after
 *      it alone has failed for a whole pass.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT uint32
clockcache_get_free_page(clockcache      *cc,
                         uint32           status,
                         page_type        type,
                         bool32           refcount,
                         uint64           load_key,
                         clockcache_disk *prefetch_disk)
{
   uint32            entry_no;
   uint64            num_passes   = 0;
   uint64            batches_left = cc->cfg->batch_capacity;
   uint64            attempts     = 0;
   const threadid    tid          = platform_get_tid();
   clockcache_entry *entry;

   might_wait_for_io();
   debug_assert(tid != INVALID_TID);
   wait_state waiter = CC_ANY_IO_WAIT_STATE;
   // The batch lock protects the entries. A stale hint only costs a retry.
   uint32 *hint  = &cc->free_hand[tid % CC_FREE_HAND_STRIPES].batch;
   uint32  batch = __atomic_load_n(hint, __ATOMIC_RELAXED);
   bool32  batch_locked =
      batch != CC_UNMAPPED_ENTRY && clockcache_try_lock_batch(cc, batch);

   while (TRUE) {
      if (!batch_locked) {
         // The hand may keep returning the same batch, or every batch may
         // be busy. Count attempts so a suspended cleaner or page holder
         // gets a turn even when we never observe the hand wrap.
         if (batches_left == 0) {
            clockcache_wait_for_any_io(cc, &waiter);
            if (prefetch_disk != NULL) {
               // Three passes of a small cache take less time than a read. So
               // wait for one, which may be for earlier pages of this extent.
               // If the disk is broken, its user has to wait anyway.
               io_waiter disk_waiter = IO_WAITER(prefetch_disk->io);
               io_wait(&disk_waiter);
            }
            num_passes++;
            if (load_key != CC_UNMAPPED_KEY
                && clockcache_lookup(cc, load_key) != CC_UNMAPPED_ENTRY)
            {
               return CC_UNMAPPED_ENTRY;
            }
            if (prefetch_disk != NULL && num_passes == 3) {
               return CC_UNMAPPED_ENTRY;
            }
            batches_left = cc->cfg->batch_capacity;
         } else if (attempts != 0 && attempts % CC_BATCHES_BETWEEN_YIELDS == 0)
         {
            yield_turn();
         }
         attempts++;
         batches_left--;
         batch = clockcache_try_acquire_batch(cc, num_passes != 0);
         if (batch == CC_UNMAPPED_ENTRY) {
            continue;
         }
      }
      __atomic_store_n(hint, batch, __ATOMIC_RELAXED);
      uint64 start_entry = batch * CC_ENTRIES_PER_BATCH;
      uint64 end_entry   = start_entry + CC_ENTRIES_PER_BATCH;
      for (entry_no = start_entry; entry_no < end_entry; entry_no++) {
         entry = &cc->entry[entry_no];
         if (clockcache_get_status(cc, entry_no) == CC_FREE_STATUS
             && __sync_bool_compare_and_swap(
                &entry->status, CC_FREE_STATUS, CC_ALLOC_STATUS))
         {

            // A page that begins dirty (a fresh allocation) must carry a dirty
            // generation, just like a clean->dirty transition. The entry is
            // write-locked here, so a concurrent fence skips it regardless.
            if (!(status & CC_CLEAN)) {
               debug_assert(
                  __atomic_load_n(&entry->dirty_generation, __ATOMIC_RELAXED)
                  == 0);
               __atomic_store_n(
                  &entry->dirty_generation,
                  __atomic_load_n(&cc->dirty_generation, __ATOMIC_RELAXED),
                  __ATOMIC_RELAXED);
            }
            entry->type = type;
            clockcache_set_status(cc, entry_no, status);

            if (refcount) {
               clockcache_inc_ref(cc, entry_no, tid);
            }
            platform_assert(entry->waiters.head == NULL);
            debug_assert(clockcache_entry_key(entry) == CC_UNMAPPED_KEY);
            clockcache_record_backtrace(cc, entry_no);
            // The entry's loading/write-lock state protects it after the
            // batch is released. The remaining free entries are available
            // to other threads even if this thread now goes idle or exits.
            clockcache_unlock_batch(cc, batch);
            return entry_no;
         }
      }

      clockcache_unlock_batch(cc, batch);
      batch_locked = FALSE;
   }
}

/*
 * How many pages of the disk are dirty? Exact if nobody changes, allocates or
 * loads any of them in the meantime.
 */
uint32
clockcache_count_dirty(clockcache_disk *disk)
{
   clockcache *cc          = disk->cc;
   uint32      dirty_count = 0;
   for (uint32 entry_no = 0; entry_no < cc->cfg->page_capacity; entry_no++) {
      entry_status status = clockcache_get_status(cc, entry_no);
      // Read the key last. Otherwise, a page of this disk could be evicted, and
      // we would count the dirty page of another disk which takes the entry.
      uint64 key = clockcache_entry_key(clockcache_get_entry(cc, entry_no));
      if (!(status & (CC_CLEAN | CC_FREE))
          && clockcache_disk_has_key(disk, key))
      {
         dirty_count++;
      }
   }
   return dirty_count;
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_flush --
 *
 *      Issues writeback for all pages of the disk, and waits for it.
 *
 *      There must be no pins, read locks, claims or write locks on them, except
 *      for those which threads of other databases take to evict a page.
 *-----------------------------------------------------------------------------
 */
MIGHT_WAIT void
clockcache_flush(clockcache_disk *disk)
{
   platform_status rc = clockcache_writeback_dirty(disk);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_flush: writeback failed: %s\n",
                         platform_status_to_string(rc));
      return;
   }
   debug_assert(clockcache_count_dirty(disk) == 0);
}

/*
 * Evicts the page in this entry if it is on the disk. Other threads can evict
 * it at the same time, but nobody loads another page of this disk.
 */
MIGHT_WAIT static platform_status
clockcache_evict_entry(clockcache_disk *disk,
                       uint32           entry_no,
                       bool32           ignore_pinned_pages)
{
   clockcache       *cc          = disk->cc;
   clockcache_entry *entry       = clockcache_get_entry(cc, entry_no);
   io_waiter         page_waiter = IO_WAITER(disk->io);
   yield_waiter      user_waiter = YIELD_WAITER;
   timestamp         start       = 0;
   while (TRUE) {
      entry_status status = clockcache_get_status(cc, entry_no);
      uint32       pins   = clockcache_get_pin(cc, entry_no);
      // Read the key last. If the page is still here, it was all the time.
      uint64 key = clockcache_entry_key(entry);
      if (!clockcache_disk_has_key(disk, key)
          || (ignore_pinned_pages && pins != 0))
      {
         return STATUS_OK;
      }

      if ((status & CC_LOADING)
          || (status & (CC_WRITEBACK | CC_WRITEBACK_ERROR)) == CC_WRITEBACK)
      {
         // Prefetches and writebacks can go on after their users have left.
         io_wait(&page_waiter);
         continue;
      }

      if ((status & CC_CLEAN) && pins == 0) {
         clockcache_try_evict(cc, entry_no);
         // Do it again for access bits
         clockcache_try_evict(cc, entry_no);
         if (clockcache_entry_key(entry) != key) {
            return STATUS_OK;
         }
         if (start == 0) {
            start = platform_get_timestamp();
         }
         if (platform_timestamp_elapsed(start) < CC_MAX_EVICTION_WAIT_NS) {
            // Another thread is trying to evict the page, too.
            yield_wait(&user_waiter);
            continue;
         }
      }

      platform_error_log("clockcache_evict_all: entry %u at addr %lu remained "
                         "resident with status 0x%x and %u pins\n",
                         entry_no,
                         clockcache_key_addr(key),
                         status,
                         pins);
      return STATUS_BUSY;
   }
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_evict_all --
 *
 *      evicts all the pages of the disk.
 *-----------------------------------------------------------------------------
 */
MIGHT_WAIT platform_status
clockcache_evict_all(clockcache_disk *disk, bool32 ignore_pinned_pages)
{
   clockcache *cc = disk->cc;
   for (uint32 entry_no = 0; entry_no < cc->cfg->page_capacity; entry_no++) {
      platform_status rc =
         clockcache_evict_entry(disk, entry_no, ignore_pinned_pages);
      if (!SUCCESS(rc)) {
         return rc;
      }
   }
   return STATUS_OK;
}

/*
 *----------------------------------------------------------------------
 * clockcache_alloc --
 *
 *      Given a key, allocate entry in the cache and return its page with a
 *      write lock.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT page_handle *
clockcache_alloc(clockcache_disk *disk,
                 uint64           key,
                 page_type        type,
                 page_handle     *page)
{
   clockcache_assert_page_access_valid(disk, key, type);

   clockcache       *cc       = disk->cc;
   uint32            entry_no = clockcache_get_free_page(cc,
                                              CC_ALLOC_STATUS,
                                              type,
                                              TRUE, // refcount
                                              CC_UNMAPPED_KEY, // not a load
                                              NULL); // not a prefetch
   clockcache_entry *entry    = &cc->entry[entry_no];
   entry->read_status         = STATUS_OK;
   entry->type                = type;
   bool32 mapped              = clockcache_map_insert(&cc->map, key, entry_no);
   platform_assert(mapped,
                   "allocation of entry %u found addr %lu in the cache",
                   entry_no,
                   clockcache_key_addr(key));
   clockcache_record_backtrace(cc, entry_no);

   clockcache_log(key, entry_no, "alloc: entry %u key 0x%lx\n", entry_no, key);
   page->page            = &entry->page;
   page->read_ref_stripe = platform_get_tid() % CC_RC_WIDTH;
   return page;
}

/*
 * Wait for a load of entry_number that another thread started. Reaping
 * completions is not always enough: a prefetch marks each page of a run
 * CC_LOADING before it submits the run's read, and it may yield while it
 * finds an entry for the next page. Give the loader a turn on a cooperative
 * scheduler.
 *
 * Out of line so that hits do not pay for setting up a wait.
 */
MIGHT_WAIT static __attribute__((noinline)) void
clockcache_wait_while_loading(clockcache_disk *disk, uint32 entry_number)
{
   io_waiter waiter = IO_WAITER(disk->io);
   while (clockcache_test_flag(disk->cc, entry_number, CC_LOADING)) {
      io_wait(&waiter);
   }
}

MIGHT_WAIT static inline void
clockcache_wait_for_load(clockcache_disk *disk, uint32 entry_number)
{
   might_wait_for_io();
   if (UNLIKELY(clockcache_test_flag(disk->cc, entry_number, CC_LOADING))) {
      clockcache_wait_while_loading(disk, entry_number);
   }
}

/*
 * Wait for the writeback of a page which we have claimed. If it has failed,
 * forget that, so that we can write-lock the page without trying again. This is
 * only for a page whose changes nobody needs any more.
 */
MIGHT_WAIT static void
clockcache_abandon_writeback(clockcache_disk *disk, uint32 entry_number)
{
   clockcache *cc     = disk->cc;
   io_waiter   waiter = IO_WAITER(disk->io);
   debug_assert(clockcache_test_flag(cc, entry_number, CC_CLAIMED));
   while (clockcache_test_flag(cc, entry_number, CC_WRITEBACK)) {
      if (clockcache_try_retry_writeback(cc, entry_number)) {
         // Now it is up to us to write the page, and nobody else will.
         clockcache_clear_flag(cc, entry_number, CC_WRITEBACK);
         return;
      }
      io_wait(&waiter);
   }
}

/*
 *----------------------------------------------------------------------
 * clockcache_try_page_discard --
 *
 *      Evicts the page with this key if it is in cache, even if it is dirty or
 *      pinned. If a writeback of it has failed, tries that again first, unless
 *      the disk is being unmounted. Then it can be broken, and nobody waits for
 *      the writeback any more.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT void
clockcache_try_page_discard(clockcache_disk *disk,
                            uint64           key,
                            bool32           is_unmounting)
{
   clockcache    *cc     = disk->cc;
   const threadid tid    = platform_get_tid();
   yield_waiter   waiter = YIELD_WAITER_WITH_BACKOFF(0, 0);
   while (TRUE) {
      uint32 entry_number = clockcache_lookup(cc, key);
      if (entry_number == CC_UNMAPPED_ENTRY) {
         clockcache_log(key,
                        entry_number,
                        "try_discard_page (uncached): entry %u key 0x%lx\n",
                        entry_number,
                        key);
         return;
      }

      /*
       * in cache, so evict:
       * 1. read lock
       * 2. wait for loading
       * 3. claim
       * 4. write lock
       * 5. clear lookup, key
       * 6. set status to CC_FREE_STATUS (clears claim and write lock)
       * 7. reset pincount to zero
       * 8. release read lock
       */

      // platform_assert(clockcache_get_ref(cc, entry_number, tid) == 0);

      /* 1. read lock */
      if (clockcache_get_read(cc, entry_number, key) == GET_RC_EVICTED) {
         // raced with eviction, try again
         continue;
      }

      clockcache_entry *entry = clockcache_get_entry(cc, entry_number);

      if (clockcache_entry_key(entry) != key) {
         // raced with eviction, try again
         clockcache_dec_ref(cc, entry_number, tid);
         continue;
      }

      /* 2. wait for loading */
      clockcache_wait_for_load(disk, entry_number);

      if (clockcache_entry_key(entry) != key) {
         // the load failed, so the page is not in the cache any more
         clockcache_dec_ref(cc, entry_number, tid);
         continue;
      }

      /* 3. claim */
      if (clockcache_try_get_claim(cc, entry_number) != GET_RC_SUCCESS) {
         clockcache_dec_ref(cc, entry_number, tid);
         // Let the claimant run after dropping our read reference.
         yield_wait(&waiter);
         continue;
      }

      /* log only after steps that can fail */
      clockcache_log(key,
                     entry_number,
                     "try_discard_page (cached): entry %u key 0x%lx\n",
                     entry_number,
                     key);

      /* 4. write lock */
      if (is_unmounting) {
         clockcache_abandon_writeback(disk, entry_number);
      }
      clockcache_get_write(disk, entry_number, tid);

      /* 5. clear lookup and key; set status to CC_FREE_STATUS */
      debug_assert(clockcache_entry_key(entry) == key);
      clockcache_map_remove(&cc->map, key, entry_number);

      /* 6. set status to CC_FREE_STATUS (clears claim and write lock) */
      platform_assert(entry->waiters.head == NULL);
      entry->type = PAGE_TYPE_INVALID;
      __atomic_store_n(&entry->dirty_generation, 0, __ATOMIC_RELAXED);
      clockcache_set_status(cc, entry_number, CC_FREE_STATUS);

      /* 7. reset pincount */
      clockcache_reset_pin(cc, entry_number);

      /* 8. release read lock */
      clockcache_dec_ref(cc, entry_number, tid);
      return;
   }
}

/*
 *----------------------------------------------------------------------
 * clockcache_extent_discard --
 *
 *      Attempts to evict all the pages in the extent. Will wait for writeback,
 *      but will evict and discard dirty pages.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT void
clockcache_extent_discard(clockcache_disk *disk, uint64 addr, page_type type)
{
   clockcache *cc = disk->cc;
   platform_assert(type >= PAGE_TYPE_FIRST && type < NUM_PAGE_TYPES);
   platform_assert(addr % clockcache_extent_size(cc) == 0);
   platform_assert(allocator_get_refcount(disk->al, addr) == AL_NO_REFS);

   uint64 key = clockcache_disk_key(disk, addr);
   clockcache_log(key, 0, "hard evict extent: key 0x%lx\n", key);
   for (uint64 i = 0; i < cc->cfg->pages_per_extent; i++) {
      clockcache_try_page_discard(
         disk, clockcache_key_add_pages(cc, key, i), FALSE);
   }
}

/*
 * Start to load the first bytes of a page into the CPU's cache. Its reader
 * needs them soon, but must increment a reference count before. On x86, no
 * later load can start until that is done, which takes long if the count is not
 * in the CPU's cache either.
 */
static inline void
clockcache_preload_header(const clockcache *cc, uint32 entry_number)
{
   __builtin_prefetch(cc->data
                      + clockcache_multiply_by_page_size(cc, entry_number));
}

/*
 * Get the page with this key if it is at entry_number. Returns TRUE if the
 * caller must retry.
 */
MIGHT_WAIT static bool32
clockcache_get_in_cache(clockcache_disk *disk,         // IN
                        uint64           key,          // IN
                        bool32           blocking,     // IN
                        page_type        type,         // IN
                        uint32           entry_number, // IN
                        cache_page     **page,         // OUT
                        platform_status *rc)           // OUT
{
   clockcache *cc  = disk->cc;
   threadid    tid = platform_get_tid();

   if (blocking) {
      if (clockcache_get_read(cc, entry_number, key) != GET_RC_SUCCESS) {
         // this means we raced with eviction, start over
         clockcache_log(key,
                        entry_number,
                        "get (eviction race): entry %u key 0x%lx\n",
                        entry_number,
                        key);
         return TRUE;
      }
      if (clockcache_entry_key(clockcache_get_entry(cc, entry_number)) != key) {
         // this also means we raced with eviction and really lost
         clockcache_dec_ref(cc, entry_number, tid);
         return TRUE;
      }
   } else {
      get_rc result = clockcache_try_get_read(cc, entry_number, TRUE);
#if SPLINTER_DEBUG
      if (cc->after_candidate_ref_attempt != NULL) {
         cc->after_candidate_ref_attempt(cc,
                                         clockcache_key_addr(key),
                                         entry_number,
                                         result == GET_RC_SUCCESS,
                                         cc->after_candidate_ref_attempt_arg);
      }
#endif
      switch (result) {
         case GET_RC_CONFLICT:
            clockcache_log(key,
                           entry_number,
                           "get (locked -- non-blocking): entry %u key 0x%lx\n",
                           entry_number,
                           key);
            *rc = STATUS_BUSY;
            return FALSE;
         case GET_RC_EVICTED:
            clockcache_log(key,
                           entry_number,
                           "get (eviction race): entry %u key 0x%lx\n",
                           entry_number,
                           key);
            return TRUE;
         case GET_RC_SUCCESS:
            if (clockcache_entry_key(clockcache_get_entry(cc, entry_number))
                != key)
            {
               // this also means we raced with eviction and really lost
               clockcache_dec_ref(cc, entry_number, tid);
               return TRUE;
            }
            break;
         default:
            platform_assert(0);
      }
   }

   clockcache_wait_for_load(disk, entry_number);
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
   if (!SUCCESS(entry->read_status)) {
      *rc = entry->read_status;
      clockcache_dec_ref(cc, entry_number, tid);
      return FALSE;
   }

   platform_assert(entry->type == type,
                   "entry %u type %d != %d",
                   entry_number,
                   entry->type,
                   type);

   if (disk->use_stats) {
      stats_add(&disk->stats[stats_stripe(tid)].cache_hits[type], 1);
   }
   clockcache_log(key,
                  entry_number,
                  "get (cached): entry %u key 0x%lx rc %u\n",
                  entry_number,
                  key,
                  clockcache_get_ref(cc, entry_number, tid));
   *page = &entry->page;
   return FALSE;
}

static void
clockcache_release_unpublished_entry(clockcache *cc, uint32 entry_number)
{
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
   debug_assert(clockcache_entry_key(entry) == CC_UNMAPPED_KEY);
   entry->type = PAGE_TYPE_INVALID;
   __atomic_store_n(&entry->dirty_generation, 0, __ATOMIC_RELAXED);
   platform_assert(entry->waiters.head == NULL);
   clockcache_set_status(cc, entry_number, CC_FREE_STATUS);
}

MIGHT_WAIT static uint64
clockcache_acquire_entry_for_load(clockcache *cc, // IN
                                  uint64      key,
                                  page_type   type) // OUT
{
   /* The demand-read caller has already validated allocation membership. */
   threadid tid = platform_get_tid();
   /* Keep the entry write-locked until it is mapped. Otherwise a reader whose
    * earlier lookup of key also found this entry could take a reference, and
    * we could not free the entry if someone else maps key first. */
   uint32 entry_number =
      clockcache_get_free_page(cc,
                               CC_READ_LOADING_STATUS | CC_WRITELOCKED,
                               type,
                               TRUE, // refcount
                               key,
                               NULL); // not a prefetch
   if (entry_number == CC_UNMAPPED_ENTRY) {
      return CC_UNMAPPED_ENTRY; // Someone else has loaded the page.
   }
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
   entry->read_status      = STATUS_OK;
   /* If someone else is loading the page, let them do it. */
   if (!clockcache_map_insert(&cc->map, key, entry_number)) {
      clockcache_dec_ref(cc, entry_number, tid);
      clockcache_release_unpublished_entry(cc, entry_number);
      clockcache_log(key,
                     entry_number,
                     "get abort: entry: %u key: 0x%lx\n",
                     entry_number,
                     key);
      return CC_UNMAPPED_ENTRY;
   }

   clockcache_clear_flag(cc, entry_number, CC_WRITELOCKED);
   return entry_number;
}

MIGHT_SPIN static void
clockcache_finish_load(clockcache     *cc,  // IN
                       uint64          key, // IN
                       uint32          entry_number,
                       platform_status rc)
{
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);
   entry->read_status      = rc;
   if (!SUCCESS(rc)) {
      /* A failed load has no readable bytes. Remove its mapping before waking
       * waiters, so a subsequent get can retry with a new cache entry. Existing
       * readers protect this entry until they observe the published failure. */
      clockcache_map_remove(&cc->map, key, entry_number);
   }
   clockcache_log(key,
                  entry_number,
                  "finish_load): entry %u key 0x%lx\n",
                  entry_number,
                  key);

   /* Clear the loading flag */
   debug_only uint32 was_loading =
      clockcache_clear_flag(cc, entry_number, CC_LOADING);
   debug_assert(was_loading);

   async_wait_queue_release_all(&entry->waiters);
}

static inline void
clockcache_count_miss(cache_stats *stats, page_type type, uint64 start)
{
   uint64 elapsed = platform_timestamp_elapsed(start);
   stats_add(&stats->cache_misses[type], 1);
   stats_add(&stats->page_reads[type], 1);
   stats_add(&stats->cache_miss_time_ns[type], elapsed);
}

MIGHT_WAIT static bool32
clockcache_get_from_disk(clockcache_disk *disk, // IN
                         uint64           key,  // IN
                         page_type        type, // IN
                         cache_page     **page, // OUT
                         platform_status *rc)   // OUT
{
   clockcache *cc        = disk->cc;
   threadid    tid       = platform_get_tid();
   uint64      page_size = clockcache_page_size(cc);
   uint64      addr      = clockcache_key_addr(key);

   uint64 entry_number = clockcache_acquire_entry_for_load(cc, key, type);
   if (entry_number == CC_UNMAPPED_ENTRY) {
      return TRUE;
   }
   clockcache_entry *entry = clockcache_get_entry(cc, entry_number);

   uint64 start = 0;
   if (disk->use_stats) {
      start = platform_get_timestamp();
   }

   platform_status status =
      io_read(disk->io, entry->page.data, page_size, addr);
   if (!SUCCESS(status)) {
      platform_error_log("clockcache_get_from_disk: io_read failed for addr "
                         "%lu, type %u: %s\n",
                         addr,
                         type,
                         platform_status_to_string(status));
   }
   *rc = status;

   if (disk->use_stats) {
      clockcache_count_miss(&disk->stats[stats_stripe(tid)], type, start);
   }

   clockcache_finish_load(cc, key, entry_number, status);
   if (!SUCCESS(status)) {
      clockcache_dec_ref(cc, entry_number, tid);
      return FALSE;
   }

   *page = &entry->page;

   return FALSE;
}

/*
 *----------------------------------------------------------------------
 * clockcache_get_internal --
 *
 *      Attempts to acquire the shared page identity for the page with this
 *      key. Returns TRUE if the caller must retry; otherwise rc reports success
 *      or the read error. On success, page owns one read reference.
 *
 *      Will ask the caller to retry if we race with the eviction or if
 *      we have to evict an entry and race with someone else loading the
 *      entry.
 *      Blocks while the page is loaded into cache if necessary.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT static bool32
clockcache_get_internal(clockcache_disk *disk,     // IN
                        uint64           key,      // IN
                        bool32           blocking, // IN
                        page_type        type,     // IN
                        cache_page     **page,     // OUT
                        platform_status *rc)       // OUT
{
   clockcache *cc = disk->cc;
   clockcache_assert_page_type_valid(key, type);

   uint32 entry_number = clockcache_lookup(cc, key);
   if (entry_number != CC_UNMAPPED_ENTRY) {
      clockcache_preload_header(cc, entry_number);
#if SPLINTER_DEBUG
      if (cc->before_candidate_ref != NULL) {
         cc->before_candidate_ref(cc,
                                  clockcache_key_addr(key),
                                  entry_number,
                                  cc->before_candidate_ref_arg);
      }
#endif
      return clockcache_get_in_cache(
         disk, key, blocking, type, entry_number, page, rc);
   }

   /* A hit inherits allocation validity from its mapping, which is removed by
    * cache_extent_discard() before the allocator can free the extent. Check
    * misses even for a nonblocking get, before returning STATUS_BUSY. */
   if (!clockcache_page_valid(disk, key)) {
      *rc = STATUS_BAD_PARAM;
      return FALSE;
   }
   if (blocking) {
      return clockcache_get_from_disk(disk, key, type, page, rc);
   } else {
      *rc = STATUS_BUSY;
      return FALSE;
   }
}

/*
 *----------------------------------------------------------------------
 * clockcache_get --
 *
 *      Acquires the page with this key into the caller-owned receipt and
 *      returns status.
 *      Retries cache admission races until the read succeeds or fails.
 *
 *      If blocking is set, then it blocks until the page is unlocked as
 *well.
 *
 *      Returns with a read lock held on success.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT platform_status
clockcache_get(clockcache_disk *disk,
               uint64           key,
               bool32           blocking,
               page_type        type,
               page_handle     *page)
{
   bool32          retry;
   cache_page     *handle = NULL;
   platform_status rc     = STATUS_OK;

   while (1) {
      retry = clockcache_get_internal(disk, key, blocking, type, &handle, &rc);
      if (!retry) {
         if (SUCCESS(rc)) {
            page->page            = handle;
            page->read_ref_stripe = platform_get_tid() % CC_RC_WIDTH;
         }
         return rc;
      }
   }
}

/* Waiting for another loader and issuing our own read are separate branches.
 * An issued read completes this get; it never returns to the waiter arm. */
typedef union clockcache_get_scratch {
   io_async_state_page_buffer iostate;
   async_waiter               wait_node;
} clockcache_get_scratch;

// clang-format off
DEFINE_ASYNC_STATE(clockcache_get_async_state, 3,
   param, clockcache_disk *, disk,
   param, uint64, key,
   param, page_type, type,
   // Use the page-type padding for the acquisition stripe receipt.
   local, uint32, ref_stripe,
   param, async_callback_fn, callback,
   param, void *, callback_arg,
   local, cache_page *, __async_result,
   local, platform_status, result_status,
   local, bool32, succeeded,
   local, uint32, stats_idx,
   local, uint32, entry_number,
   local, clockcache *, cc,
   local, clockcache_entry *, entry,
   local, uint64, io_start_time,
   local, clockcache_get_scratch, work)
// clang-format on

_Static_assert(sizeof(clockcache_get_async_state)
                  <= PAGE_GET_ASYNC_STATE_BUFFER_SIZE,
               "clockcache_get_async_state is too large");
_Static_assert(_Alignof(clockcache_get_async_state)
                  <= _Alignof(page_get_async_state_payload),
               "clockcache_get_async_state has insufficient alignment");


/*
 * Get the page if it is at entry_number. Result is FALSE if we failed to find
 * the page in cache and hence need to retry the get from the beginning, TRUE if
 * we succeeded.
 */
MIGHT_WAIT static async_status
clockcache_get_in_cache_async(clockcache_get_async_state *state, uint64 depth)
{
   async_begin(state, depth);

   // We don't bother yielding for writers because they are expected to be
   // fast.  We do yield (below) if someone else is loading the page.
   if (clockcache_get_read(state->cc, state->entry_number, state->key)
       != GET_RC_SUCCESS)
   {
      // this means we raced with eviction, start over
      clockcache_log(state->key,
                     state->entry_number,
                     "get (eviction race): entry %u key 0x%lx\n",
                     state->entry_number,
                     state->key);
      state->succeeded = FALSE;
      async_return(state);
   }

   state->entry = clockcache_get_entry(state->cc, state->entry_number);
   if (clockcache_entry_key(state->entry) != state->key) {
      // this also means we raced with eviction and really lost
      clockcache_dec_ref(state->cc, state->entry_number, state->ref_stripe);
      state->succeeded = FALSE;
      async_return(state);
   }

   platform_assert(state->entry->type == state->type,
                   "entry->type %d != state->type %d\n",
                   state->entry->type,
                   state->type);

   if (clockcache_test_flag(state->cc, state->entry_number, CC_LOADING)) {
      async_wait_on_queue_until(
         !clockcache_test_flag(state->cc, state->entry_number, CC_LOADING),
         state,
         &state->entry->waiters,
         &state->work.wait_node,
         state->callback,
         state->callback_arg);

      // A prior prefetch can clear CC_LOADING, lose this entry to eviction,
      // and then wake waiters for its replacement. A wakeup does not imply
      // that our load finished. Drop the reference and retry the full lookup
      // to recheck both the address and CC_LOADING.
      clockcache_dec_ref(state->cc, state->entry_number, state->ref_stripe);
      state->succeeded = FALSE;
      async_return(state);
   }

   if (!SUCCESS(state->entry->read_status)) {
      state->result_status = state->entry->read_status;
      clockcache_dec_ref(state->cc, state->entry_number, state->ref_stripe);
      state->succeeded = TRUE;
      async_return(state);
   }

   if (state->disk->use_stats) {
      stats_add(&state->disk->stats[state->stats_idx].cache_hits[state->type],
                1);
   }
   clockcache_log(
      state->key,
      state->entry_number,
      "get (cached): entry %u key 0x%lx rc %u\n",
      state->entry_number,
      state->key,
      clockcache_get_ref(state->cc, state->entry_number, state->ref_stripe));
   state->__async_result = &state->entry->page;
   state->succeeded      = TRUE;
   async_return(state);
}

MIGHT_SPIN void
clockcache_get_from_disk_async_callback(void *arg)
{
   clockcache_get_async_state *state = (clockcache_get_async_state *)arg;

   // Check whether we are done.  If not, this will enqueue us for a future
   // callback so we can check again.
   if (io_async_resume(state->work.iostate) != ASYNC_STATUS_DONE) {
      return;
   }
   platform_status rc = io_async_state_get_result(state->work.iostate);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_get_from_disk_async_callback: async read "
                         "failed for addr %lu, entry %u: %s\n",
                         clockcache_key_addr(state->key),
                         state->entry_number,
                         platform_status_to_string(rc));
   }
   clockcache_finish_load(state->cc, state->key, state->entry_number, rc);
   state->callback(state->callback_arg);
}

MIGHT_WAIT static async_status
clockcache_get_from_disk_async(clockcache_get_async_state *state, uint64 depth)
{
   async_begin(state, depth);

   platform_status rc;

   /* A miss must be allocated before it can reserve a cache entry or issue I/O.
    * Resident hits inherit allocation validity from their existing mapping.
    */
   if (!clockcache_page_valid(state->disk, state->key)) {
      state->result_status = STATUS_BAD_PARAM;
      state->succeeded     = TRUE;
      async_return(state);
   }

   state->entry_number =
      clockcache_acquire_entry_for_load(state->cc, state->key, state->type);
   if (state->entry_number == CC_UNMAPPED_ENTRY) {
      state->succeeded = FALSE;
      async_return(state);
   }
   state->entry = clockcache_get_entry(state->cc, state->entry_number);

   // The normal idiom for async functions is to just pass the callback to the
   // async child, but we pass a wrapper function so that we can always clear
   // the CC_LOADING flag, even if our caller abandoned us.
   rc = io_async_state_init_page(state->work.iostate,
                                 state->disk->io,
                                 io_async_preadv,
                                 clockcache_key_addr(state->key),
                                 clockcache_get_from_disk_async_callback,
                                 state);
   if (!SUCCESS(rc)) {
      clockcache_finish_load(state->cc, state->key, state->entry_number, rc);
      state->result_status = rc;
      clockcache_dec_ref(state->cc, state->entry_number, state->ref_stripe);
      state->succeeded = TRUE;
      async_return(state);
   }

   rc =
      io_async_state_append_page(state->work.iostate, state->entry->page.data);
   if (!SUCCESS(rc)) {
      io_async_state_deinit(state->work.iostate);
      clockcache_finish_load(state->cc, state->key, state->entry_number, rc);
      state->result_status = rc;
      clockcache_dec_ref(state->cc, state->entry_number, state->ref_stripe);
      state->succeeded = TRUE;
      async_return(state);
   }

   if (state->disk->use_stats) {
      state->io_start_time = platform_get_timestamp();
   }

   async_await(state, io_async_run(state->work.iostate) == ASYNC_STATUS_DONE);
   rc = io_async_state_get_result(state->work.iostate);
   /* Hard submission failures complete synchronously without invoking the
    * callback. On a callback-driven completion, the wrapper already published
    * readiness before notifying our caller. */
   if (clockcache_test_flag(state->cc, state->entry_number, CC_LOADING)) {
      clockcache_finish_load(state->cc, state->key, state->entry_number, rc);
   }
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_get_from_disk_async: async read failed "
                         "for addr %lu, entry %u: %s\n",
                         clockcache_key_addr(state->key),
                         state->entry_number,
                         platform_status_to_string(rc));
   }
   io_async_state_deinit(state->work.iostate);
   if (!SUCCESS(rc)) {
      state->result_status = rc;
      clockcache_dec_ref(state->cc, state->entry_number, state->ref_stripe);
      state->succeeded = TRUE;
      async_return(state);
   }

   if (state->disk->use_stats) {
      clockcache_count_miss(&state->disk->stats[state->stats_idx],
                            state->type,
                            state->io_start_time);
   }

   state->__async_result = &state->entry->page;
   state->succeeded      = TRUE;
   async_return(state);
}

// Result is TRUE if successful, FALSE otherwise
MIGHT_WAIT static async_status
clockcache_get_internal_async(clockcache_get_async_state *state, uint64 depth)
{
   async_begin(state, depth);

   // A different thread may complete this attempt. Remember both stripes.
   threadid tid      = platform_get_tid();
   state->stats_idx  = stats_stripe(tid);
   state->ref_stripe = tid % CC_RC_WIDTH;
   clockcache_assert_page_type_valid(state->key, state->type);

   state->entry_number = clockcache_lookup(state->cc, state->key);

   if (state->entry_number != CC_UNMAPPED_ENTRY) {
      clockcache_preload_header(state->cc, state->entry_number);
      async_await_subroutine(state, clockcache_get_in_cache_async);
   } else {
      async_await_subroutine(state, clockcache_get_from_disk_async);
   }
   async_return(state);
}

MIGHT_WAIT async_status
clockcache_get_async(clockcache_get_async_state *state)
{
   async_begin(state, 0);

   state->cc             = state->disk->cc;
   state->succeeded      = FALSE;
   state->result_status  = STATUS_OK;
   state->__async_result = NULL;
   while (!state->succeeded) {
      async_await_subroutine(state, clockcache_get_internal_async);
   }
   async_return(state);
}

void
clockcache_unget(clockcache *cc, page_handle *page)
{
   uint32       entry_number = clockcache_page_to_entry_number(cc, page);
   const uint32 stripe       = page->read_ref_stripe;

   clockcache_record_backtrace(cc, entry_number);

   // T&T&S reduces contention
   if (!clockcache_test_flag(cc, entry_number, CC_ACCESSED)) {
      clockcache_set_flag(cc, entry_number, CC_ACCESSED);
   }

   clockcache_log(page->page->key,
                  entry_number,
                  "unget: entry %u key 0x%lx rc %u\n",
                  entry_number,
                  page->page->key,
                  clockcache_get_ref(cc, entry_number, stripe) - 1);
   clockcache_dec_ref(cc, entry_number, stripe);
}


/*
 *----------------------------------------------------------------------
 * clockcache_try_claim --
 *
 *      Upgrades a read lock to a claim. This function does not block and
 *      returns TRUE if the claim was successfully obtained.
 *
 *      A claimed node has the CC_CLAIMED bit set in its status vector.
 *
 *      NOTE: When a call to claim fails, the caller must drop and reobtain
 *the readlock before trying to claim again to avoid deadlock.
 *----------------------------------------------------------------------
 */
bool32
clockcache_try_claim(clockcache *cc, page_handle *page)
{
   uint32 entry_number = clockcache_page_to_entry_number(cc, page);

   clockcache_record_backtrace(cc, entry_number);
   clockcache_log(page->page->key,
                  entry_number,
                  "claim: entry %u key 0x%lx\n",
                  entry_number,
                  page->page->key);

   return clockcache_try_get_claim(cc, entry_number) == GET_RC_SUCCESS;
}

void
clockcache_unclaim(clockcache *cc, page_handle *page)
{
   uint32 entry_number = clockcache_page_to_entry_number(cc, page);

   clockcache_record_backtrace(cc, entry_number);
   clockcache_log(page->page->key,
                  entry_number,
                  "unclaim: entry %u key 0x%lx\n",
                  entry_number,
                  page->page->key);

   debug_only uint32 status =
      clockcache_clear_flag(cc, entry_number, CC_CLAIMED);
   debug_assert(status);
}


/*
 *----------------------------------------------------------------------
 * clockcache_lock --
 *
 *     Write locks a claimed page and blocks while any read locks are
 *released.
 *
 *     The write lock is indicated by having the CC_WRITELOCKED flag set in
 *     addition to the CC_CLAIMED flag.
 *----------------------------------------------------------------------
 */
MIGHT_WAIT void
clockcache_lock(clockcache_disk *disk, page_handle *page)
{
   clockcache *cc           = disk->cc;
   uint32      entry_number = clockcache_page_to_entry_number(cc, page);

   clockcache_record_backtrace(cc, entry_number);
   clockcache_log(page->page->key,
                  entry_number,
                  "lock: entry %u key 0x%lx\n",
                  entry_number,
                  page->page->key);
   clockcache_get_write(disk, entry_number, page->read_ref_stripe);
   // A write lock marks the page dirty (and stamps its dirty generation). The
   // CC_WRITEBACK exclusion in clockcache_get_write guarantees this cannot race
   // a writeback completion.
   clockcache_dirty_begin(cc, entry_number);
}

void
clockcache_unlock(clockcache *cc, page_handle *page)
{
   uint32 entry_number = clockcache_page_to_entry_number(cc, page);

   clockcache_record_backtrace(cc, entry_number);
   clockcache_log(page->page->key,
                  entry_number,
                  "unlock: entry %u key 0x%lx\n",
                  entry_number,
                  page->page->key);
   debug_only uint32 was_writing =
      clockcache_clear_flag(cc, entry_number, CC_WRITELOCKED);
   debug_assert(was_writing);
}


/*
 *----------------------------------------------------------------------
 * clockcache_pin --
 *
 *      Functionally equivalent to an anonymous read lock. Implemented using
 *a special ref count.
 *
 *      A write lock must be held while pinning to avoid a race with
 *eviction.
 *----------------------------------------------------------------------
 */
void
clockcache_pin(clockcache *cc, page_handle *page)
{
   debug_only clockcache_entry *entry = clockcache_page_to_entry(cc, page);
   uint32 entry_number = clockcache_page_to_entry_number(cc, page);
   debug_assert(clockcache_test_flag(cc, entry_number, CC_WRITELOCKED));
   clockcache_inc_pin(cc, entry_number);

   clockcache_log(clockcache_entry_key(entry),
                  entry_number,
                  "pin: entry %u key 0x%lx\n",
                  entry_number,
                  clockcache_entry_key(entry));
}

void
clockcache_unpin(clockcache *cc, page_handle *page)
{
   debug_only clockcache_entry *entry = clockcache_page_to_entry(cc, page);
   uint32 entry_number = clockcache_page_to_entry_number(cc, page);
   clockcache_dec_pin(cc, entry_number);

   clockcache_log(clockcache_entry_key(entry),
                  entry_number,
                  "unpin: entry %u key 0x%lx\n",
                  entry_number,
                  clockcache_entry_key(entry));
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_writeback_claim_page --
 *
 *      Try to take responsibility for writing back one resident page, and say
 *      what stands in the way if we cannot.  *gen is set for CLAIMED and
 *      INFLIGHT (the interval the write covers) and to 0 for NOT_NEEDED; it is
 *      left untouched for UNAVAILABLE.
 *
 *      Shared by the page and extent writeback paths so that the decision --
 *      and in particular the single-snapshot rule below -- lives in one place.
 *-----------------------------------------------------------------------------
 */
typedef enum clockcache_writeback_claim {
   CC_WRITEBACK_CLAIMED,     // we set CC_WRITEBACK; caller must issue the I/O
   CC_WRITEBACK_NOT_NEEDED,  // already clean: nothing to write
   CC_WRITEBACK_INFLIGHT,    // someone else's write already covers it
   CC_WRITEBACK_UNAVAILABLE, // dirty, but locked or claimed
} clockcache_writeback_claim;

static clockcache_writeback_claim
clockcache_writeback_claim_page(clockcache *cc,
                                uint32      entry_number,
                                uint64     *gen)
{
   while (TRUE) {
      if (clockcache_try_set_writeback(cc, entry_number, TRUE)) {
         /*
          * Read the generation only now that CC_WRITEBACK is set. That excludes
          * the writer (see clockcache_get_write), so the interval cannot
          * advance under us and the receipt provably names the interval this
          * write covers.
          */
         *gen = clockcache_writeback_get_generation(cc, entry_number);
         debug_assert(*gen != 0, "a page claimed for writeback must be dirty");
         return CC_WRITEBACK_CLAIMED;
      }

      /*
       * Decide from a single snapshot of the status word. Testing the flags one
       * at a time lets a concurrent writeback complete in between -- dirty when
       * we test CC_CLEAN, no longer in writeback when we test CC_WRITEBACK --
       * and report a failure for a page whose contents did in fact reach the
       * device.
       */
      entry_status status = clockcache_get_status(cc, entry_number);

      if (status & CC_CLEAN) {
         // Includes the transient CC_CLEAN|CC_WRITEBACK state that
         // clockcache_dirty_complete_writeback passes through: the write has
         // completed by the time CC_CLEAN is set.
         *gen = 0;
         return CC_WRITEBACK_NOT_NEEDED;
      }
      if (status & CC_WRITEBACK_ERROR) {
         /*
          * An earlier write of this page failed. Our caller wants a write,
          * so claim the retry and hand it back as an ordinary claim rather
          * than reporting an error the caller could do nothing about. The
          * generation is unchanged since the failed write, so the receipt
          * still names the same interval.
          *
          * If another thread beat us to the retry, loop: it now holds
          * CC_WRITEBACK without the error bit, so the next pass reports the
          * page as in flight.
          */
         if (clockcache_try_retry_writeback(cc, entry_number)) {
            *gen = clockcache_writeback_get_generation(cc, entry_number);
            debug_assert(*gen != 0,
                         "a page claimed for writeback must be dirty");
            return CC_WRITEBACK_CLAIMED;
         }
         continue;
      }
      if (status & CC_WRITEBACK) {
         /*
          * A pressure cleaner or a checkpoint fence got here first. Report that
          * in-flight interval rather than blocking on it: the caller waits on
          * the receipt exactly as it would on a write we issued ourselves, and
          * blocking would serialize a caller issuing writeback for many pages.
          * This may read 0 if the write has completed since the snapshot, which
          * correctly says there is nothing left to wait for.
          */
         *gen = clockcache_writeback_get_generation(cc, entry_number);
         return CC_WRITEBACK_INFLIGHT;
      }
      if (status & (CC_WRITELOCKED | CC_CLAIMED | CC_FREE | CC_LOADING)) {
         debug_assert(!(status & (CC_FREE | CC_LOADING)),
                      "writeback of a free or loading page: entry=%u status=%u",
                      entry_number,
                      status);
         return CC_WRITEBACK_UNAVAILABLE;
      }

      /*
       * Dirty, unlocked and not in writeback. The tests above cover every
       * status bit but CC_ACCESSED, so the snapshot is CC_CLEANABLE1_STATUS or
       * CC_CLEANABLE2_STATUS -- both of which try_set_writeback() accepts. The
       * status therefore changed between the failed compare-and-swap and the
       * snapshot, so retry rather than report a failure we already know to be
       * stale. (That exhaustiveness is what keeps this from spinning on a
       * status the cascade forgot to handle.)
       */
   }
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_writeback_claim_page_at --
 *
 *      As clockcache_writeback_claim_page(), for the page with this key, on
 *      which the caller need not hold a reference. Fills in *entry_number if it
 *      claims the page.
 *
 *      A page that is not resident needs no write: eviction cannot happen
 *      before writeback completes (see clockcache_try_evict).
 *-----------------------------------------------------------------------------
 */
static clockcache_writeback_claim
clockcache_writeback_claim_page_at(clockcache *cc,
                                   uint64      key,
                                   uint32     *entry_number,
                                   uint64     *gen)
{
   *gen      = 0;
   get_rc rc = clockcache_try_get_read_at(cc, key, entry_number);
   if (rc == GET_RC_SUCCESS) {
      clockcache_writeback_claim claim =
         clockcache_writeback_claim_page(cc, *entry_number, gen);
      clockcache_dec_ref(cc, *entry_number, platform_get_tid());
      return claim;
   }
   if (rc == GET_RC_EVICTED) {
      return CC_WRITEBACK_NOT_NEEDED;
   }

   /*
    * Write-locked, so we cannot claim it, but a write may already be in flight:
    * a writer takes the lock and then waits for that (see
    * clockcache_get_write). Read the key last. If it still matches, then the
    * flags and the generation are our page's.
    */
   entry_status status = clockcache_get_status(cc, *entry_number);
   uint64       cur    = clockcache_writeback_get_generation(cc, *entry_number);
   if (clockcache_entry_key(clockcache_get_entry(cc, *entry_number)) != key
       || (status & CC_CLEAN))
   {
      return CC_WRITEBACK_NOT_NEEDED;
   }
   if (status & CC_WRITEBACK) {
      *gen = cur;
      return CC_WRITEBACK_INFLIGHT;
   }
   return CC_WRITEBACK_UNAVAILABLE;
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_writeback_page --
 *
 *      Issues writeback of the page and fills in *req. This does not make the
 *      page durable; it only hands the write to the I/O layer.
 *
 *      Never blocks. See cache_writeback_page() for the contract.
 *-----------------------------------------------------------------------------
 */
MIGHT_WAIT platform_status
clockcache_writeback_page(clockcache_disk         *disk,
                          page_handle             *page,
                          page_type                type,
                          cache_writeback_request *req)
{
   clockcache     *cc           = disk->cc;
   uint32          entry_number = clockcache_page_to_entry_number(cc, page);
   async_io_state *state;
   uint64          addr = page_handle_addr(page);
   platform_status status;

   req->addr      = addr;
   req->gen       = 0;
   req->is_extent = FALSE;

   switch (clockcache_writeback_claim_page(cc, entry_number, &req->gen)) {
      case CC_WRITEBACK_NOT_NEEDED:
      case CC_WRITEBACK_INFLIGHT:
         // Nothing for us to issue; req->gen says what to wait on, if
         // anything.
         return STATUS_OK;
      case CC_WRITEBACK_UNAVAILABLE:
         return STATUS_BUSY;
      case CC_WRITEBACK_CLAIMED:
         break;
   }

   if (disk->use_stats) {
      clockcache_count_sync(disk, type);
   }

   state     = clockcache_io_state_acquire(cc);
   state->cc = cc;
   status    = io_async_state_init_extent(state->iostate,
                                       disk->io,
                                       io_async_pwritev,
                                       addr,
                                       clockcache_write_callback,
                                       state);
   if (!SUCCESS(status)) {
      platform_error_log("clockcache_writeback_page: io_async_state_init "
                         "failed for addr %lu, entry %u, type %u: %s\n",
                         addr,
                         entry_number,
                         type,
                         platform_status_to_string(status));
   }
   platform_assert_status_ok(status);
   status = io_async_state_append_page(state->iostate, page_handle_data(page));
   if (!SUCCESS(status)) {
      platform_error_log("clockcache_writeback_page: "
                         "io_async_state_append_page failed for addr %lu, "
                         "entry %u, type %u: %s\n",
                         addr,
                         entry_number,
                         type,
                         platform_status_to_string(status));
   }
   platform_assert_status_ok(status);
   clockcache_write_callback(state);
   return STATUS_OK;
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_writeback_extent --
 *
 *      Asynchronously issues writeback of the extent and fills in *req. This
 *      does not make the extent durable; it only hands the writes to the I/O
 *      layer and returns without waiting for completion.
 *
 *      Resident dirty pages are coalesced into as few I/Os as their contiguity
 *      allows. Pages that are clean or not resident need no write and are
 *      skipped. A page that is dirty but not writeback-able fails the whole
 *      request: its contents will not reach the device, so reporting success
 *      would let a caller believe the extent had been written when it had not.
 *
 *      req->gen is the newest dirty interval among the extent's pages, so it is
 *      safe to compare every page of the extent against; see
 *      clockcache_writeback_get_status().
 *-----------------------------------------------------------------------------
 */
MIGHT_WAIT platform_status
clockcache_writeback_extent(clockcache_disk         *disk,
                            uint64                   addr,
                            page_type                type,
                            cache_writeback_request *req)
{
   clockcache     *cc    = disk->cc;
   async_io_state *state = NULL;
   uint64          i;
   uint32          entry_number;
   uint64          extent_key = clockcache_disk_key(disk, addr);
   uint64          req_addr;
   uint64          page_addr;
   uint64          max_gen = 0;
   platform_status result  = STATUS_OK;

   req->addr      = addr;
   req->gen       = 0;
   req->is_extent = TRUE;

   for (i = 0; i < cc->cfg->pages_per_extent; i++) {
      uint64 key = clockcache_key_add_pages(cc, extent_key, i);
      page_addr  = clockcache_key_addr(key);

      uint64                     gen;
      clockcache_writeback_claim claim =
         clockcache_writeback_claim_page_at(cc, key, &entry_number, &gen);
      max_gen = MAX(max_gen, gen);
      if (claim == CC_WRITEBACK_UNAVAILABLE) {
         // No write will be issued for this page, so the extent will not be
         // fully written. The caller has to hear about it.
         result = STATUS_BUSY;
      }

      if (claim == CC_WRITEBACK_CLAIMED) {
         if (disk->use_stats) {
            clockcache_count_sync(disk, type);
         }

         if (state == NULL) {
            req_addr  = page_addr;
            state     = clockcache_io_state_acquire(cc);
            state->cc = cc;
            platform_status rc =
               io_async_state_init_extent(state->iostate,
                                          disk->io,
                                          io_async_pwritev,
                                          req_addr,
                                          clockcache_write_callback,
                                          state);
            if (!SUCCESS(rc)) {
               platform_error_log("clockcache_writeback_extent: "
                                  "io_async_state_init failed for extent addr "
                                  "%lu, req addr %lu, entry %u: %s\n",
                                  addr,
                                  req_addr,
                                  entry_number,
                                  platform_status_to_string(rc));
            }
            platform_assert_status_ok(rc);
         }
         platform_status rc = io_async_state_append_page(
            state->iostate, clockcache_get_entry(cc, entry_number)->page.data);
         if (!SUCCESS(rc)) {
            platform_error_log("clockcache_writeback_extent: "
                               "io_async_state_append_page failed for extent "
                               "addr %lu, page addr %lu, entry %u: %s\n",
                               addr,
                               page_addr,
                               entry_number,
                               platform_status_to_string(rc));
         }
         platform_assert_status_ok(rc);
      } else {
         /* We are not writing this page, so contiguity breaks here: close out
          * whatever run of pages we had accumulated. */
         if (state != NULL) {
            clockcache_write_callback(state);
            state = NULL;
         }
      }
   }
   if (state != NULL) {
      clockcache_write_callback(state);
   }

   /*
    * Publish the generation even on failure: writes were issued for the pages
    * we did claim, and the caller must be able to wait them out before it
    * reuses or frees the extent.
    */
   req->gen = max_gen;
   return result;
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_writeback_get_page_status --
 *
 *      Whether the write covering interval `gen` of the page with this key has
 *      completed.
 *
 *      The flag is tested before the generation is read, and that order is
 *      load-bearing. Completion runs set CC_CLEAN, then gen := 0, then clear
 *      CC_WRITEBACK (see clockcache_dirty_complete_writeback), so observing
 *      CC_WRITEBACK clear implies the generation was already 0 at that instant.
 *      Reading the generation afterwards and finding it back at `gen` therefore
 *      proves the page was cleaned and dirtied again -- whereas reading the
 *      generation first would report that same pair for a write that had merely
 *      just completed, a false report of a concurrent writer.
 *-----------------------------------------------------------------------------
 */
static cache_writeback_status
clockcache_writeback_get_page_status(clockcache *cc, uint64 key, uint64 gen)
{
   if (gen == 0) {
      // No write was issued for this page: nothing to wait for.
      return CACHE_WRITEBACK_COMPLETE;
   }

   uint32 entry_number = clockcache_lookup(cc, key);
   if (entry_number == CC_UNMAPPED_ENTRY) {
      /*
       * Not resident, so the contents reached the device before the page left
       * the cache: eviction requires CC_EVICTABLE_STATUS, which is CC_CLEAN,
       * and only clockcache_dirty_complete_writeback() sets CC_CLEAN.
       */
      return CACHE_WRITEBACK_COMPLETE;
   }

   /*
    * One snapshot, so that CC_WRITEBACK and CC_WRITEBACK_ERROR are read
    * consistently with each other as well as with the generation below.
    */
   entry_status status = clockcache_get_status(cc, entry_number);
   uint64       cur    = clockcache_writeback_get_generation(cc, entry_number);

   if (clockcache_entry_key(clockcache_get_entry(cc, entry_number)) != key) {
      // The entry was rebound under us, so it was evicted -- and hence written
      // back -- and the flag and generation we just read belong to some other
      // page.
      return CACHE_WRITEBACK_COMPLETE;
   }
   if (cur == 0) {
      return CACHE_WRITEBACK_COMPLETE;
   }
   if (cur > gen) {
      // Drained, then dirtied again in a later window.
      return CACHE_WRITEBACK_REDIRTIED;
   }
   if (status & CC_WRITEBACK_ERROR) {
      // The write covering this interval failed. Reported ahead of PENDING: the
      // page stays in CC_WRITEBACK until a retry succeeds, so a caller told
      // PENDING here would poll forever.
      return CACHE_WRITEBACK_FAILED;
   }
   /*
    * cur <= gen: the page may still be in the interval we wrote. Note that
    * cur < gen is legitimate for an extent request, whose gen is the newest
    * interval among its pages -- a writeback_dirty() landing while the extent
    * was being filled leaves its pages spread over two windows.
    */
   return (status & CC_WRITEBACK) ? CACHE_WRITEBACK_PENDING
                                  : CACHE_WRITEBACK_REDIRTIED;
}

cache_writeback_status
clockcache_writeback_get_status(clockcache_disk               *disk,
                                const cache_writeback_request *req)
{
   clockcache *cc        = disk->cc;
   uint64      first_key = clockcache_disk_key(disk, req->addr);
   uint64      num_pages = req->is_extent ? cc->cfg->pages_per_extent : 1;
   bool32      redirtied = FALSE;
   bool32      failed    = FALSE;

   for (uint64 i = 0; i < num_pages; i++) {
      uint64 key = clockcache_key_add_pages(cc, first_key, i);
      switch (clockcache_writeback_get_page_status(cc, key, req->gen)) {
         case CACHE_WRITEBACK_PENDING:
            /*
             * One outstanding page is enough; no need to look at the rest. Note
             * this outranks a failure found earlier in the extent, which
             * is what makes FAILED safe to act on: by the time the caller sees
             * it, no write on the extent is still in flight.
             */
            return CACHE_WRITEBACK_PENDING;
         case CACHE_WRITEBACK_FAILED:
            failed = TRUE;
            break;
         case CACHE_WRITEBACK_REDIRTIED:
            // Keep going: a later page may still be pending, which the caller
            // has to keep waiting for.
            redirtied = TRUE;
            break;
         case CACHE_WRITEBACK_COMPLETE:
            break;
      }
   }
   if (failed) {
      return CACHE_WRITEBACK_FAILED;
   }
   return redirtied ? CACHE_WRITEBACK_REDIRTIED : CACHE_WRITEBACK_COMPLETE;
}

/*
 * Clockcache prefetching
 *
 * The main trickiness here is that we call io_async_read() from the callback we
 * get from io_async_read().  The callback will actually come from io_cleanup,
 * but Sometimes the callback will occur before the first invocation of
 * io_async_read has even finished, so we need to avoid running two instances of
 * io_async_read() at the same time on the same state structure.  We accomplish
 * this by using a lock in the state structure.
 *
 * The other trickiness is that we need to free the state structure in the
 * callback, but only once we are done, and we need to ensure that there is not
 * another callback in progress when we free the state structure.  Because of
 * the lock, we get to execute only once our parent (and hence all ancestors)
 * has finished, so we don't have to worry about our parents.  And we spawn a
 * child callback only if our call to io_async_read() returns that the read is
 * not done, and we only free the state structure if the read is done.
 *
 * Hence we free the state structure only when we are the only callback in
 * progress.
 */

/*
 *----------------------------------------------------------------------
 * clockcache_prefetch_callback --
 *
 *      Internal callback function to clean up after prefetching a collection
 *      of pages from the device.
 *----------------------------------------------------------------------
 */
MIGHT_SPIN static void
clockcache_prefetch_callback(void *pfs)
{
   async_io_state *state = (async_io_state *)pfs;

   // Check whether we are done.  If not, this will enqueue us for a future
   // callback so we can check again.
   if (io_async_resume(state->iostate) != ASYNC_STATUS_DONE) {
      return;
   }

   platform_status rc = io_async_state_get_result(state->iostate);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_prefetch_callback: async read failed: "
                         "%s\n",
                         platform_status_to_string(rc));
   }
   const struct iovec *iovec;
   uint64              count;
   iovec = io_async_state_get_iovec(state->iostate, &count);

   clockcache          *cc       = state->cc;
   debug_only page_type type     = PAGE_TYPE_INVALID;
   debug_only uint64    last_key = CC_UNMAPPED_KEY;

   platform_assert(count > 0);
   platform_assert(count <= cc->cfg->pages_per_extent);

   for (uint64 page_off = 0; page_off < count; page_off++) {
      uint32 entry_no =
         clockcache_data_to_entry_number(cc, (char *)iovec[page_off].iov_base);
      clockcache_entry *entry = &cc->entry[entry_no];
      if (page_off != 0) {
         debug_assert(type == entry->type);
      } else {
         type = entry->type;
      }

      uint64 key = clockcache_entry_key(entry);
      debug_assert(key != CC_UNMAPPED_KEY);
      debug_assert(last_key == CC_UNMAPPED_KEY
                   || key == clockcache_key_add_pages(cc, last_key, 1));
      debug_code(last_key = key);
      debug_assert(entry_no == clockcache_lookup(cc, key));

      clockcache_finish_load(cc, key, entry_no, rc);
   }

   io_async_state_deinit(state->iostate);
   platform_free(PROCESS_PRIVATE_HEAP_ID, state);
}

MIGHT_SPIN static void
clockcache_prefetch_issue(clockcache_disk *disk,
                          async_io_state **state,
                          uint64          *state_num_pages,
                          page_type        type)
{
   platform_assert(state != NULL);
   platform_assert(*state != NULL);
   platform_assert(state_num_pages != NULL);
   platform_assert(*state_num_pages > 0);
   platform_assert(PAGE_TYPE_FIRST <= type && type < NUM_PAGE_TYPES);

   if (disk->use_stats) {
      cache_stats *stats = &disk->stats[stats_stripe(platform_get_tid())];
      stats_add(&stats->page_reads[type], *state_num_pages);
      stats_add(&stats->prefetches_issued[type], 1);
   }

   /* A synchronous submission failure needs the same handling as a failed
    * completion; otherwise these entries stay CC_LOADING forever. */
   clockcache_prefetch_callback(*state);
   *state           = NULL;
   *state_num_pages = 0;
}

static void
clockcache_prefetch_discard_empty(async_io_state **state)
{
   platform_assert(state != NULL);
   platform_assert(*state != NULL);

   io_async_state_deinit((*state)->iostate);
   platform_free(PROCESS_PRIVATE_HEAP_ID, *state);
   *state = NULL;
}

MIGHT_WAIT static void
clockcache_prefetch_pages(clockcache_disk *disk,
                          uint64           first_key,
                          uint64           num_pages,
                          page_type        type)
{
   clockcache     *cc              = disk->cc;
   uint64          first_addr      = clockcache_key_addr(first_key);
   async_io_state *state           = NULL;
   uint64          state_num_pages = 0;
   threadid        tid             = platform_get_tid();

   platform_assert(PAGE_TYPE_FIRST <= type && type < NUM_PAGE_TYPES);
   platform_assert(num_pages > 0);
   platform_assert(num_pages <= cc->cfg->pages_per_extent);
   /* Prefetch is a hint: reject malformed pointers without publishing a
    * mapping. A later demand read will return the address error to its caller.
    */
   if (!clockcache_page_valid(disk, first_key)) {
      return;
   }

   uint64 last_page_offset =
      clockcache_multiply_by_page_size(cc, num_pages - 1);
   if (first_addr > UINT64_MAX - last_page_offset) {
      platform_error_log("Cache prefetch range overflows at address %lu\n",
                         first_addr);
      return;
   }
   uint64 last_key = clockcache_key_add_pages(cc, first_key, num_pages - 1);
   if (last_key != first_key) {
      /* A legal-sized prefetch can straddle an extent boundary. Validate the
       * allocation state at both ends before publishing any cache entries. */
      if (!clockcache_page_valid(disk, last_key)) {
         return;
      }
   }

   for (uint64 page_off = 0; page_off < num_pages; page_off++) {
      uint64 key      = clockcache_key_add_pages(cc, first_key, page_off);
      uint64 addr     = clockcache_key_addr(key);
      uint32 entry_no = clockcache_lookup(cc, key);
      get_rc get_read_rc;
      if (entry_no != CC_UNMAPPED_ENTRY) {
         get_read_rc = clockcache_try_get_read(cc, entry_no, TRUE);
      } else {
         get_read_rc = GET_RC_EVICTED;
      }

      switch (get_read_rc) {
         case GET_RC_SUCCESS:
            clockcache_dec_ref(cc, entry_no, tid);
            // fallthrough
         case GET_RC_CONFLICT:
            if (state != NULL) {
               clockcache_prefetch_issue(disk, &state, &state_num_pages, type);
            }
            clockcache_log(key,
                           entry_no,
                           "prefetch_pages (cached): entry %u key 0x%lx\n",
                           entry_no,
                           key);
            break;
         case GET_RC_EVICTED:
         {
            /*
             * An allocated extent may extend past a regular file's current
             * EOF. Prefetch is only a hint, so leave an absent page unmapped;
             * a later write can extend the file and a later get can load it.
             * Flush an accumulated run before a hole because one async preadv
             * request represents a contiguous range.
             */
            bool32          readable;
            platform_status readable_rc = io_range_is_readable(
               disk->io, addr, clockcache_page_size(cc), &readable);
            if (!SUCCESS(readable_rc)) {
               platform_error_log("clockcache_prefetch_pages: could not query "
                                  "readability of addr %lu: %s\n",
                                  addr,
                                  platform_status_to_string(readable_rc));
               if (state != NULL) {
                  clockcache_prefetch_issue(
                     disk, &state, &state_num_pages, type);
               }
               return;
            }
            if (!readable) {
               if (state != NULL) {
                  clockcache_prefetch_issue(
                     disk, &state, &state_num_pages, type);
               }
               break;
            }

            /* A stale lookup candidate can still name this slot. Prevent it
             * from acquiring a reference until this prefetch wins publication;
             * a losing admission must be able to release the slot outright. */
            const entry_status status = CC_READ_LOADING_STATUS | CC_WRITELOCKED;
            uint32             free_entry_no = clockcache_get_free_page(
               cc, status, type, FALSE, CC_UNMAPPED_KEY, disk);
            if (free_entry_no == CC_UNMAPPED_ENTRY && state != NULL) {
               // Pages in this run cannot leave CC_LOADING until we submit
               // the read. Give it a chance to complete and retry this page.
               clockcache_prefetch_issue(disk, &state, &state_num_pages, type);
               free_entry_no = clockcache_get_free_page(
                  cc, status, type, FALSE, CC_UNMAPPED_KEY, disk);
            }
            if (free_entry_no == CC_UNMAPPED_ENTRY) {
               return; // Leave the remaining pages for demand reads.
            }
            clockcache_entry *entry = &cc->entry[free_entry_no];
            entry->type             = type;
#if SPLINTER_DEBUG
            if (cc->before_prefetch_publish != NULL) {
               cc->before_prefetch_publish(
                  cc, addr, free_entry_no, cc->before_prefetch_publish_arg);
            }
#endif

            if (state == NULL) {
               state = TYPED_MALLOC(PROCESS_PRIVATE_HEAP_ID, state);
               if (state == NULL) {
                  platform_error_log("clockcache_prefetch_pages: "
                                     "async_io_state allocation failed for "
                                     "first addr %lu, page addr %lu, "
                                     "num pages %lu, type %u\n",
                                     first_addr,
                                     addr,
                                     num_pages,
                                     type);
                  clockcache_release_unpublished_entry(cc, free_entry_no);
                  return;
               }
               state->cc = cc;
               platform_status rc =
                  io_async_state_init_extent(state->iostate,
                                             disk->io,
                                             io_async_preadv,
                                             addr,
                                             clockcache_prefetch_callback,
                                             state);
               if (!SUCCESS(rc)) {
                  platform_error_log("clockcache_prefetch_pages: "
                                     "io_async_state_init failed for first "
                                     "addr %lu, page addr %lu, num pages %lu, "
                                     "type %u: %s\n",
                                     first_addr,
                                     addr,
                                     num_pages,
                                     type,
                                     platform_status_to_string(rc));
                  clockcache_release_unpublished_entry(cc, free_entry_no);
                  platform_free(PROCESS_PRIVATE_HEAP_ID, state);
                  state = NULL;
                  return;
               }
            }

            if (clockcache_map_insert(&cc->map, key, free_entry_no)) {
               clockcache_clear_flag(cc, free_entry_no, CC_WRITELOCKED);
               platform_status rc =
                  io_async_state_append_page(state->iostate, entry->page.data);
               if (!SUCCESS(rc)) {
                  platform_error_log("clockcache_prefetch_pages: "
                                     "io_async_state_append_page failed for "
                                     "first addr %lu, page addr %lu, "
                                     "entry %u, num pages %lu, type %u: %s\n",
                                     first_addr,
                                     addr,
                                     free_entry_no,
                                     num_pages,
                                     type,
                                     platform_status_to_string(rc));
                  clockcache_finish_load(cc, key, free_entry_no, rc);
                  if (state_num_pages > 0) {
                     clockcache_prefetch_issue(
                        disk, &state, &state_num_pages, type);
                  } else {
                     clockcache_prefetch_discard_empty(&state);
                  }
                  return;
               }
               state_num_pages++;
               clockcache_log(key,
                              free_entry_no,
                              "prefetch_pages (load): entry %u key 0x%lx\n",
                              free_entry_no,
                              key);
            } else {
               clockcache_release_unpublished_entry(cc, free_entry_no);
               if (state_num_pages > 0) {
                  clockcache_prefetch_issue(
                     disk, &state, &state_num_pages, type);
               } else {
                  clockcache_prefetch_discard_empty(&state);
               }
            }
            break;
         }
         default:
            platform_assert(0);
      }
   }

   if (state != NULL) {
      clockcache_prefetch_issue(disk, &state, &state_num_pages, type);
   }
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_prefetch --
 *
 *      Prefetch asynchronously loads the extent with given base address.
 *-----------------------------------------------------------------------------
 */
MIGHT_WAIT void
clockcache_prefetch(clockcache_disk *disk, uint64 base_addr, page_type type)
{
   if (base_addr % clockcache_extent_size(disk->cc) != 0) {
      platform_error_log("Unaligned cache prefetch extent address %lu\n",
                         base_addr);
      return;
   }

   clockcache_prefetch_pages(disk,
                             clockcache_disk_key(disk, base_addr),
                             disk->cc->cfg->pages_per_extent,
                             type);
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_prefetch_page --
 *
 *      Prefetch asynchronously loads the single page with this key.
 *-----------------------------------------------------------------------------
 */
MIGHT_WAIT void
clockcache_prefetch_page(clockcache_disk *disk, uint64 key, page_type type)
{
   clockcache_prefetch_pages(disk, key, 1, type);
}

/*
 *----------------------------------------------------------------------
 * clockcache_print --
 *
 *      Prints a bitmap representation of the cache.
 *----------------------------------------------------------------------
 */
void
clockcache_print(platform_log_handle *log_handle, clockcache *cc)
{
   uint64 i;
   uint32 status;
   uint64 refcount;

   platform_log(log_handle,
                "************************** CACHE CONTENTS "
                "**************************\n");
   for (i = 0; i < cc->cfg->page_capacity; i++) {
      if (i != 0 && i % 16 == 0) {
         platform_log(log_handle, "\n");
      }
      if (i % CC_ENTRIES_PER_BATCH == 0) {
         platform_log(log_handle,
                      "Word %lu entries %lu-%lu\n",
                      (i / CC_ENTRIES_PER_BATCH),
                      i,
                      i + 63);
      }
      status   = clockcache_get_status(cc, i);
      refcount = clockcache_total_refs(cc, i);
      platform_log(log_handle, "0x%02x-%lu ", status, refcount);
   }

   platform_log(log_handle, "\n\n");
   return;
}

MIGHT_WAIT void
clockcache_validate_page(clockcache_disk *disk, page_handle *page, uint64 addr)
{
   debug_assert(allocator_page_valid(disk->al, addr));
   debug_assert(page_handle_addr(page) == addr);
   debug_assert(!clockcache_test_flag(
      disk->cc, clockcache_page_to_entry_number(disk->cc, page), CC_FREE));
}

void
clockcache_assert_ungot(clockcache *cc, uint64 key)
{
   uint32 entry_number = clockcache_lookup(cc, key);

   if (entry_number != CC_UNMAPPED_ENTRY) {
      for (threadid tid = 0; tid < CC_RC_WIDTH; tid++) {
         debug_only uint32 ref_count =
            clockcache_get_ref(cc, entry_number, tid);
         debug_assert(ref_count == 0,
                      "Entry %u addr %lu has ref count %u for stripe %lu",
                      entry_number,
                      clockcache_key_addr(key),
                      ref_count,
                      tid);
      }
   }
}

void
clockcache_io_stats(clockcache_disk *disk,
                    uint64          *read_bytes,
                    uint64          *write_bytes)
{
   *read_bytes  = 0;
   *write_bytes = 0;

   if (!disk->use_stats) {
      return;
   }

   uint64 read_pages  = 0;
   uint64 write_pages = 0;
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      for (page_type type = 0; type < NUM_PAGE_TYPES; type++) {
         write_pages += stats_load(&disk->stats[i].page_writes[type]);
         read_pages += stats_load(&disk->stats[i].page_reads[type]);
      }
   }

   *write_bytes = write_pages * 4 * KiB;
   *read_bytes  = read_pages * 4 * KiB;
}

MIGHT_WAIT void
clockcache_print_stats(platform_log_handle *log_handle, clockcache_disk *disk)
{
   uint64      i;
   page_type   type;
   cache_stats global_stats;

   if (!disk->use_stats) {
      return;
   }

   uint64 page_writes = 0;
   ZERO_CONTENTS(&global_stats);
   for (i = 0; i < STATS_STRIPES; i++) {
      const cache_stats *stats = &disk->stats[i];
      for (type = 0; type < NUM_PAGE_TYPES; type++) {
         global_stats.cache_hits[type] += stats_load(&stats->cache_hits[type]);
         global_stats.cache_misses[type] +=
            stats_load(&stats->cache_misses[type]);
         global_stats.cache_miss_time_ns[type] +=
            stats_load(&stats->cache_miss_time_ns[type]);
         global_stats.page_writes[type] +=
            stats_load(&stats->page_writes[type]);
         global_stats.page_reads[type] += stats_load(&stats->page_reads[type]);
         global_stats.prefetches_issued[type] +=
            stats_load(&stats->prefetches_issued[type]);
      }
      global_stats.writes_issued += stats_load(&stats->writes_issued);
      global_stats.syncs_issued += stats_load(&stats->syncs_issued);
   }

   fraction miss_time[NUM_PAGE_TYPES];
   fraction avg_prefetch_pages[NUM_PAGE_TYPES];
   fraction avg_write_pages;

   // Concurrent snapshots can observe the two halves of an update separately.
   // Avoid unsigned wraparound in the derived averages.
   for (type = 0; type < NUM_PAGE_TYPES; type++) {
      page_writes += global_stats.page_writes[type];
      miss_time[type] =
         init_fraction(global_stats.cache_miss_time_ns[type], SEC_TO_NSEC(1));
      uint64 reads  = global_stats.page_reads[type];
      uint64 misses = global_stats.cache_misses[type];
      avg_prefetch_pages[type] =
         init_fraction(reads >= misses ? reads - misses : 0,
                       global_stats.prefetches_issued[type]);
   }
   uint64 syncs = global_stats.syncs_issued;
   avg_write_pages =
      init_fraction(page_writes >= syncs ? page_writes - syncs : 0,
                    global_stats.writes_issued);

   // clang-format off
   platform_log(log_handle, "Cache Statistics\n");
   platform_log(log_handle, "-----------------------------------------------------------------------------------------------\n");
   platform_log(log_handle, "page type       |      trunk |     branch |   memtable |     filter |        log |       misc |\n");
   platform_log(log_handle, "----------------|------------|------------|------------|------------|------------|------------|\n");
   platform_log(log_handle, "cache hits      | %10lu | %10lu | %10lu | %10lu | %10lu | %10lu |\n",
         global_stats.cache_hits[PAGE_TYPE_TRUNK],
         global_stats.cache_hits[PAGE_TYPE_BRANCH],
         global_stats.cache_hits[PAGE_TYPE_MEMTABLE],
         global_stats.cache_hits[PAGE_TYPE_FILTER],
         global_stats.cache_hits[PAGE_TYPE_LOG],
         global_stats.cache_hits[PAGE_TYPE_SUPERBLOCK]);
   platform_log(log_handle, "cache misses    | %10lu | %10lu | %10lu | %10lu | %10lu | %10lu |\n",
         global_stats.cache_misses[PAGE_TYPE_TRUNK],
         global_stats.cache_misses[PAGE_TYPE_BRANCH],
         global_stats.cache_misses[PAGE_TYPE_MEMTABLE],
         global_stats.cache_misses[PAGE_TYPE_FILTER],
         global_stats.cache_misses[PAGE_TYPE_LOG],
         global_stats.cache_misses[PAGE_TYPE_SUPERBLOCK]);
   platform_log(log_handle, "cache miss time | " FRACTION_FMT(9, 2)"s | "
                FRACTION_FMT(9, 2)"s | "FRACTION_FMT(9, 2)"s | "
                FRACTION_FMT(9, 2)"s | "FRACTION_FMT(9, 2)"s | "
                FRACTION_FMT(9, 2)"s |\n",
                FRACTION_ARGS(miss_time[PAGE_TYPE_TRUNK]),
                FRACTION_ARGS(miss_time[PAGE_TYPE_BRANCH]),
                FRACTION_ARGS(miss_time[PAGE_TYPE_MEMTABLE]),
                FRACTION_ARGS(miss_time[PAGE_TYPE_FILTER]),
                FRACTION_ARGS(miss_time[PAGE_TYPE_LOG]),
                FRACTION_ARGS(miss_time[PAGE_TYPE_SUPERBLOCK]));
   platform_log(log_handle, "pages written   | %10lu | %10lu | %10lu | %10lu | %10lu | %10lu |\n",
         global_stats.page_writes[PAGE_TYPE_TRUNK],
         global_stats.page_writes[PAGE_TYPE_BRANCH],
         global_stats.page_writes[PAGE_TYPE_MEMTABLE],
         global_stats.page_writes[PAGE_TYPE_FILTER],
         global_stats.page_writes[PAGE_TYPE_LOG],
         global_stats.page_writes[PAGE_TYPE_SUPERBLOCK]);
   platform_log(log_handle, "pages read      | %10lu | %10lu | %10lu | %10lu | %10lu | %10lu |\n",
         global_stats.page_reads[PAGE_TYPE_TRUNK],
         global_stats.page_reads[PAGE_TYPE_BRANCH],
         global_stats.page_reads[PAGE_TYPE_MEMTABLE],
         global_stats.page_reads[PAGE_TYPE_FILTER],
         global_stats.page_reads[PAGE_TYPE_LOG],
         global_stats.page_reads[PAGE_TYPE_SUPERBLOCK]);
   platform_log(log_handle, "avg prefetch pg |  " FRACTION_FMT(9, 2)" |  "
                FRACTION_FMT(9, 2)" |  "FRACTION_FMT(9, 2)" |  "
                FRACTION_FMT(9, 2)" |  "FRACTION_FMT(9, 2)" |  "
                FRACTION_FMT(9, 2)" |\n",
                FRACTION_ARGS(avg_prefetch_pages[PAGE_TYPE_TRUNK]),
                FRACTION_ARGS(avg_prefetch_pages[PAGE_TYPE_BRANCH]),
                FRACTION_ARGS(avg_prefetch_pages[PAGE_TYPE_MEMTABLE]),
                FRACTION_ARGS(avg_prefetch_pages[PAGE_TYPE_FILTER]),
                FRACTION_ARGS(avg_prefetch_pages[PAGE_TYPE_LOG]),
                FRACTION_ARGS(avg_prefetch_pages[PAGE_TYPE_SUPERBLOCK]));
   platform_log(log_handle, "-----------------------------------------------------------------------------------------------\n");
   platform_log(log_handle, "avg write pgs: "FRACTION_FMT(9,2)"\n",
                FRACTION_ARGS(avg_write_pages));
   // clang-format on

   allocator_print_stats(disk->al);
}

void
clockcache_reset_stats(clockcache_disk *disk)
{
   // Threads of other databases can be writing back pages of the disk.
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      uint64 *counter = (uint64 *)&disk->stats[i];
      for (uint64 j = 0; j < sizeof(disk->stats[i]) / sizeof(*counter); j++) {
         __atomic_store_n(&counter[j], 0, __ATOMIC_RELAXED);
      }
   }
}

/*
 *----------------------------------------------------------------------
 *
 * verification functions for cache_test
 *
 *----------------------------------------------------------------------
 */

bool32
clockcache_in_use(clockcache *cc, uint64 key)
{
   uint32 entry_no = clockcache_lookup(cc, key);
   if (entry_no == CC_UNMAPPED_ENTRY) {
      return FALSE;
   }
   uint64 rc_number = clockcache_get_ref_internal(cc, entry_no);
   for (threadid thr_i = 0; thr_i < CC_RC_WIDTH; thr_i++) {
      if (clockcache_get_ref_by_number(cc, rc_number, thr_i) > 0) {
         return TRUE;
      }
   }
   return clockcache_test_flag(cc, entry_no, CC_WRITELOCKED);
}

uint64
clockcache_get_read_ref(clockcache *cc, page_handle *page)
{
   uint32 entry_no = clockcache_page_to_entry_number(cc, page);
   platform_assert(entry_no != CC_UNMAPPED_ENTRY);
   return clockcache_total_refs(cc, entry_no);
}

bool32
clockcache_present(clockcache *cc, page_handle *page)
{
   return clockcache_lookup(cc, page->page->key) != CC_UNMAPPED_ENTRY;
}

/*
 *-----------------------------------------------------------------------------
 *
 * Virtual Functions
 *
 *      Here we define virtual functions for cache_ops
 *
 *      These are just boilerplate polymorph trampolines that cast the
 *      interface type to the concrete (clockcache-specific type) and then call
 *      into the clockcache_ method, so that the clockcache_ method signature
 *      can contain concrete types. These trampolines disappear in link-time
 *      optimization.
 *
 *-----------------------------------------------------------------------------
 */

uint64
clockcache_config_page_size_virtual(const cache_config *cfg)
{
   clockcache_config *ccfg = (clockcache_config *)cfg;
   return clockcache_config_page_size(ccfg);
}

uint64
clockcache_config_extent_size_virtual(const cache_config *cfg)
{
   clockcache_config *ccfg = (clockcache_config *)cfg;
   return clockcache_config_extent_size(ccfg);
}

cache_config_ops clockcache_config_ops = {
   .page_size   = clockcache_config_page_size_virtual,
   .extent_size = clockcache_config_extent_size_virtual,
};

/* A user of a disk must not pass a page which is on another one. */
static inline clockcache *
clockcache_of_page(cache *c, const page_handle *page)
{
   clockcache_disk *disk = (clockcache_disk *)c;
   debug_assert(clockcache_disk_has_key(disk, page->page->key));
   return disk->cc;
}

MIGHT_WAIT page_handle *
clockcache_alloc_virtual(cache       *c,
                         uint64       addr,
                         page_type    type,
                         page_handle *page)
{
   clockcache_disk *disk = (clockcache_disk *)c;
   return clockcache_alloc(disk, clockcache_disk_key(disk, addr), type, page);
}

MIGHT_WAIT void
clockcache_extent_discard_virtual(cache *c, uint64 addr, page_type type)
{
   clockcache_extent_discard((clockcache_disk *)c, addr, type);
}

MIGHT_WAIT platform_status
clockcache_get_virtual(cache       *c,
                       uint64       addr,
                       bool32       blocking,
                       page_type    type,
                       page_handle *page)
{
   clockcache_disk *disk = (clockcache_disk *)c;
   return clockcache_get(
      disk, clockcache_disk_key(disk, addr), blocking, type, page);
}

void
clockcache_unget_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   clockcache_unget(cc, page);
}

bool32
clockcache_try_claim_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   return clockcache_try_claim(cc, page);
}

void
clockcache_unclaim_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   clockcache_unclaim(cc, page);
}

MIGHT_WAIT void
clockcache_lock_virtual(cache *c, page_handle *page)
{
   clockcache_lock((clockcache_disk *)c, page);
}

void
clockcache_unlock_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   clockcache_unlock(cc, page);
}

MIGHT_WAIT void
clockcache_prefetch_virtual(cache *c, uint64 addr, page_type type)
{
   clockcache_prefetch((clockcache_disk *)c, addr, type);
}

MIGHT_WAIT void
clockcache_prefetch_page_virtual(cache *c, uint64 addr, page_type type)
{
   clockcache_disk *disk = (clockcache_disk *)c;
   clockcache_prefetch_page(disk, clockcache_disk_key(disk, addr), type);
}

void
clockcache_pin_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   clockcache_pin(cc, page);
}

void
clockcache_unpin_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   clockcache_unpin(cc, page);
}

static void
clockcache_get_async_state_init_virtual(void             *payload,
                                        cache            *c,
                                        uint64            addr,
                                        page_type         type,
                                        async_callback_fn callback,
                                        void             *callback_arg)
{
   clockcache_get_async_state *state = (clockcache_get_async_state *)payload;
   clockcache_disk            *disk  = (clockcache_disk *)c;
   clockcache_get_async_state_init(state,
                                   disk,
                                   clockcache_disk_key(disk, addr),
                                   type,
                                   callback,
                                   callback_arg);
   // We initialize wait_node here, rather than right before the call to enqueue
   // the waiter on the wait queue, because the async wait system has internal
   // instrumentation that can catch double enqueues, which could break if we
   // re-init before submission.
   async_waiter_init(&state->work.wait_node);
}

MIGHT_WAIT static async_status
clockcache_get_async_virtual(void *payload)
{
   return clockcache_get_async((clockcache_get_async_state *)payload);
}

static platform_status
clockcache_get_async_state_result_virtual(void *payload, page_handle *page)
{
   clockcache_get_async_state *state = (clockcache_get_async_state *)payload;
   if (SUCCESS(state->result_status)) {
      page->page            = state->__async_result;
      page->read_ref_stripe = state->ref_stripe;
   }
   return state->result_status;
}

MIGHT_WAIT platform_status
clockcache_writeback_page_virtual(cache                   *c,
                                  page_handle             *page,
                                  page_type                type,
                                  cache_writeback_request *req)
{
   return clockcache_writeback_page((clockcache_disk *)c, page, type, req);
}

MIGHT_WAIT platform_status
clockcache_writeback_extent_virtual(cache                   *c,
                                    uint64                   addr,
                                    page_type                type,
                                    cache_writeback_request *req)
{
   return clockcache_writeback_extent((clockcache_disk *)c, addr, type, req);
}

cache_writeback_status
clockcache_writeback_get_status_virtual(cache                         *c,
                                        const cache_writeback_request *req)
{
   return clockcache_writeback_get_status((clockcache_disk *)c, req);
}

MIGHT_WAIT void
clockcache_flush_virtual(cache *c)
{
   clockcache_flush((clockcache_disk *)c);
}

MIGHT_WAIT platform_status
clockcache_writeback_dirty_virtual(cache *c)
{
   return clockcache_writeback_dirty((clockcache_disk *)c);
}

MIGHT_WAIT platform_status
clockcache_durable_barrier_virtual(cache *c)
{
   return io_durable_barrier(((clockcache_disk *)c)->io);
}

MIGHT_WAIT platform_status
clockcache_evict_all_virtual(cache *c, bool32 ignore_pinned)
{
   return clockcache_evict_all((clockcache_disk *)c, ignore_pinned);
}

bool32
clockcache_in_use_virtual(cache *c, uint64 addr)
{
   clockcache_disk *disk = (clockcache_disk *)c;
   return clockcache_in_use(disk->cc, clockcache_disk_key(disk, addr));
}

void
clockcache_assert_ungot_virtual(cache *c, uint64 addr)
{
   clockcache_disk *disk = (clockcache_disk *)c;
   clockcache_assert_ungot(disk->cc, clockcache_disk_key(disk, addr));
}

MIGHT_WAIT void
clockcache_assert_no_locks_held_virtual(cache *c)
{
   clockcache_assert_no_locks_held((clockcache_disk *)c);
}

void
clockcache_print_virtual(platform_log_handle *log_handle, cache *c)
{
   clockcache_print(log_handle, ((clockcache_disk *)c)->cc);
}

MIGHT_WAIT void
clockcache_validate_page_virtual(cache *c, page_handle *page, uint64 addr)
{
   clockcache_validate_page((clockcache_disk *)c, page, addr);
}

MIGHT_WAIT void
clockcache_print_stats_virtual(platform_log_handle *log_handle, cache *c)
{
   clockcache_print_stats(log_handle, (clockcache_disk *)c);
}

void
clockcache_io_stats_virtual(cache *c, uint64 *read_bytes, uint64 *write_bytes)
{
   clockcache_io_stats((clockcache_disk *)c, read_bytes, write_bytes);
}

void
clockcache_reset_stats_virtual(cache *c)
{
   clockcache_reset_stats((clockcache_disk *)c);
}

uint32
clockcache_count_dirty_virtual(cache *c)
{
   return clockcache_count_dirty((clockcache_disk *)c);
}

uint64
clockcache_get_read_ref_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   return clockcache_get_read_ref(cc, page);
}

bool32
clockcache_present_virtual(cache *c, page_handle *page)
{
   clockcache *cc = clockcache_of_page(c, page);
   return clockcache_present(cc, page);
}

MIGHT_SPIN static platform_status
clockcache_range_is_readable_virtual(cache  *c,
                                     uint64  addr,
                                     uint64  bytes,
                                     bool32 *readable)
{
   return io_range_is_readable(
      ((clockcache_disk *)c)->io, addr, bytes, readable);
}

allocator *
clockcache_get_allocator_virtual(const cache *c)
{
   return ((const clockcache_disk *)c)->al;
}

io_handle *
clockcache_get_io_handle_virtual(const cache *c)
{
   return ((const clockcache_disk *)c)->io;
}

cache_config *
clockcache_get_config_virtual(const cache *c)
{
   return &((const clockcache_disk *)c)->cc->cfg->super;
}

static cache_ops clockcache_disk_ops = {
   .page_alloc     = clockcache_alloc_virtual,
   .extent_discard = clockcache_extent_discard_virtual,
   .page_get       = clockcache_get_virtual,

   .page_get_async_state_init = clockcache_get_async_state_init_virtual,
   .page_get_async            = clockcache_get_async_virtual,
   .page_get_async_result     = clockcache_get_async_state_result_virtual,

   .page_unget           = clockcache_unget_virtual,
   .page_try_claim       = clockcache_try_claim_virtual,
   .page_unclaim         = clockcache_unclaim_virtual,
   .page_lock            = clockcache_lock_virtual,
   .page_unlock          = clockcache_unlock_virtual,
   .page_prefetch        = clockcache_prefetch_virtual,
   .page_prefetch_page   = clockcache_prefetch_page_virtual,
   .page_pin             = clockcache_pin_virtual,
   .page_unpin           = clockcache_unpin_virtual,
   .page_writeback       = clockcache_writeback_page_virtual,
   .extent_writeback     = clockcache_writeback_extent_virtual,
   .writeback_get_status = clockcache_writeback_get_status_virtual,
   .flush                = clockcache_flush_virtual,
   .writeback_dirty      = clockcache_writeback_dirty_virtual,
   .durable_barrier      = clockcache_durable_barrier_virtual,
   .evict                = clockcache_evict_all_virtual,
   .in_use               = clockcache_in_use_virtual,
   .assert_ungot         = clockcache_assert_ungot_virtual,
   .assert_free          = clockcache_assert_no_locks_held_virtual,
   .print                = clockcache_print_virtual,
   .print_stats          = clockcache_print_stats_virtual,
   .io_stats             = clockcache_io_stats_virtual,
   .reset_stats          = clockcache_reset_stats_virtual,
   .validate_page        = clockcache_validate_page_virtual,
   .count_dirty          = clockcache_count_dirty_virtual,
   .page_get_read_ref    = clockcache_get_read_ref_virtual,
   .cache_present        = clockcache_present_virtual,
   .range_is_readable    = clockcache_range_is_readable_virtual,
   .get_allocator        = clockcache_get_allocator_virtual,
   .get_io_handle        = clockcache_get_io_handle_virtual,
   .get_config           = clockcache_get_config_virtual,
};

platform_status
clockcache_check_capacity(uint64 capacity, uint64 page_size)
{
   uint64 page_capacity = capacity / page_size;
   if (capacity == 0 || capacity % page_size != 0 || page_capacity > UINT32_MAX
       || page_capacity % CC_ENTRIES_PER_BATCH != 0)
   {
      platform_error_log(
         "Cache size must be an exact multiple of the page size and contain "
         "a multiple of %u pages, with at most %u pages.\n",
         CC_ENTRIES_PER_BATCH,
         UINT32_MAX);
      return STATUS_BAD_PARAM;
   }
   return STATUS_OK;
}

/*
 *-----------------------------------------------------------------------------
 * clockcache_config_init --
 *
 *      Initialize clockcache config values
 *-----------------------------------------------------------------------------
 */
void
clockcache_config_init(clockcache_config *cache_cfg,
                       uint64             page_size,
                       uint64             extent_size,
                       uint64             capacity,
                       const char        *cache_logfile)
{
   int rc;
   platform_assert(IS_POWER_OF_2(page_size));
   platform_assert(IS_POWER_OF_2(extent_size));
   platform_assert(CACHE_KEY_UNIT <= page_size && page_size <= extent_size);
   ZERO_CONTENTS(cache_cfg);

   cache_cfg->super.ops       = &clockcache_config_ops;
   cache_cfg->page_size       = page_size;
   cache_cfg->extent_size     = extent_size;
   cache_cfg->capacity        = capacity;
   cache_cfg->log_page_size   = 63 - __builtin_clzll(page_size);
   cache_cfg->page_capacity   = capacity / page_size;
   cache_cfg->keys_per_page   = page_size / CACHE_KEY_UNIT;
   cache_cfg->keys_per_extent = extent_size / CACHE_KEY_UNIT;

   rc = snprintf(cache_cfg->logfile,
                 MAX_STRING_LENGTH,
                 "%s",
                 cache_logfile == NULL ? "" : cache_logfile);
   platform_assert(rc < MAX_STRING_LENGTH);
}

MIGHT_WAIT platform_status
clockcache_init(clockcache        *cc,   // OUT
                clockcache_config *cfg,  // IN
                char              *name, // IN
                platform_heap_id   hid,  // IN
                platform_module_id mid)  // IN
{
   uint64 i;

   platform_assert(cc != NULL);
   ZERO_CONTENTS(cc);

   cc->cfg               = cfg;
   cc->heap_id           = hid;
   cc->num_forks_at_init = platform_get_num_forks();
   platform_status rc    = platform_spinlock_init(&cc->disks_lock);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_init: failed to initialize a lock: %s\n",
                         platform_status_to_string(rc));
      return rc;
   }

   uint64 debug_capacity =
      clockcache_multiply_by_page_size(cc, cc->cfg->page_capacity);
   cc->cfg->batch_capacity = cc->cfg->page_capacity / CC_ENTRIES_PER_BATCH;
   cc->cfg->pages_per_extent =
      clockcache_divide_by_page_size(cc, clockcache_extent_size(cc));

   platform_assert(cc->cfg->capacity == debug_capacity);
   platform_assert(cc->cfg->page_capacity % CC_ENTRIES_PER_BATCH == 0);

   cc->cleaner_gap = CC_CLEANER_GAP;

#if defined(CC_LOG) || defined(ADDR_TRACING)
   cc->logfile = platform_open_log_file(cfg->logfile, "w");
#else
   cc->logfile = NULL;
#endif
   clockcache_log(
      0, 0, "init: capacity %lu name %s\n", cc->cfg->capacity, name);

   // Generation 0 is the sentinel for "clean/free", so dirty stamping starts
   // at 1.
   __atomic_store_n(&cc->dirty_generation, 1, __ATOMIC_RELAXED);

   /*
    * Allocated from the process-private heap, matching the per-I/O states it
    * substitutes for: the io layer's contexts are process-local.
    */
   cc->io_state_pool = TYPED_ARRAY_MALLOC(
      PROCESS_PRIVATE_HEAP_ID, cc->io_state_pool, CC_IO_STATE_POOL_SIZE);
   if (cc->io_state_pool == NULL) {
      platform_error_log("clockcache_init: failed to allocate the io state "
                         "reserve (%lu bytes)\n",
                         CC_IO_STATE_POOL_SIZE * sizeof(cc->io_state_pool[0]));
      goto alloc_error;
   }
   cc->io_state_pool_free = (CC_IO_STATE_POOL_SIZE == 64)
                               ? ~0ULL
                               : ((1ULL << CC_IO_STATE_POOL_SIZE) - 1);

   rc = platform_buffer_init(&cc->entry_bh,
                             cc->cfg->page_capacity * sizeof(cc->entry[0]));
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_init: failed to allocate entries "
                         "(%lu bytes): %s\n",
                         cc->cfg->page_capacity * sizeof(cc->entry[0]),
                         platform_status_to_string(rc));
      goto alloc_error;
   }
   cc->entry = platform_buffer_getaddr(&cc->entry_bh);

   /* data must be aligned because of O_DIRECT */
   rc = platform_buffer_init(&cc->data_bh, cc->cfg->capacity);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_init: failed to allocate page data "
                         "(%lu bytes): %s\n",
                         cc->cfg->capacity,
                         platform_status_to_string(rc));
      goto alloc_error;
   }
   cc->data = platform_buffer_getaddr(&cc->data_bh);

   /* Set up the entries */
   for (i = 0; i < cc->cfg->page_capacity; i++) {
      cc->entry[i].page.data =
         cc->data + clockcache_multiply_by_page_size(cc, i);
      clockcache_entry_set_key(&cc->entry[i], CC_UNMAPPED_KEY);
      clockcache_set_status(cc, i, CC_FREE_STATUS);
      __atomic_store_n(&cc->entry[i].dirty_generation, 0, __ATOMIC_RELAXED);
      cc->entry[i].type = PAGE_TYPE_INVALID;
      async_wait_queue_init(&cc->entry[i].waiters);
   }

   rc = clockcache_map_init(
      &cc->map, cc->entry, cc->cfg->page_capacity, cc->cfg->keys_per_page);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_init: failed to allocate the map from "
                         "keys to entries (%lu bytes): %s\n",
                         clockcache_map_num_bytes(cc->cfg->page_capacity,
                                                  cc->cfg->keys_per_page),
                         platform_status_to_string(rc));
      goto alloc_error;
   }

   /* Each reader stripe has a counter for every cache entry. */
   cc->rc_stride = ROUNDUP((uint64)cc->cfg->page_capacity, CC_RC_BLOCK_SIZE);
   size_t refcount_size = sizeof(cc->refcount[0]) * CC_RC_WIDTH * cc->rc_stride;

   rc = platform_buffer_init(&cc->rc_bh, refcount_size);
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_init: failed to allocate refcounts "
                         "(%lu bytes): %s\n",
                         refcount_size,
                         platform_status_to_string(rc));
      goto alloc_error;
   }
   cc->refcount = platform_buffer_getaddr(&cc->rc_bh);

   /* Separate ref counts for pins */
   rc = platform_buffer_init(&cc->pincount_bh,
                             cc->rc_stride * sizeof(cc->pincount[0]));
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_init: failed to allocate pincounts "
                         "(%lu bytes): %s\n",
                         cc->rc_stride * sizeof(cc->pincount[0]),
                         platform_status_to_string(rc));
      goto alloc_error;
   }
   cc->pincount = platform_buffer_getaddr(&cc->pincount_bh);

   /* The hands and associated page */
   cc->evict_hand = 1;
   for (i = 0; i < CC_FREE_HAND_STRIPES; i++) {
      cc->free_hand[i].batch = CC_UNMAPPED_ENTRY;
   }

   rc = platform_buffer_init(&cc->batch_bh,
                             cc->cfg->page_capacity / CC_ENTRIES_PER_BATCH
                                * sizeof(cc->batches[0]));
   if (!SUCCESS(rc)) {
      platform_error_log("clockcache_init: failed to allocate batch state "
                         "(%lu bytes): %s\n",
                         cc->cfg->page_capacity / CC_ENTRIES_PER_BATCH
                            * sizeof(cc->batches[0]),
                         platform_status_to_string(rc));
      goto alloc_error;
   }
   cc->batches = platform_buffer_getaddr(&cc->batch_bh);

   return STATUS_OK;

alloc_error:
   clockcache_deinit(cc);
   return STATUS_NO_MEMORY;
}

/*
 * De-init the resources allocated to initialize a clockcache.
 * This function may be called to deal with error situations, or a failed
 * clockcache_init(). So check for non-NULL handles before trying to release
 * resources.
 *
 * Callers are responsible for ensuring that the system is quiesced before
 * calling this function. They must have unmounted all disks.
 */
MIGHT_WAIT void
clockcache_deinit(clockcache *cc) // IN/OUT
{
   platform_status rc;
   platform_assert(cc != NULL);

   if (cc->logfile) {
      clockcache_log(0, 0, "deinit %s\n", "");
#if defined(CC_LOG) || defined(ADDR_TRACING)
      platform_close_log_file(cc->logfile);
#endif
   }

   // Completion callbacks would use the memory which we are about to free.
   for (uint32 disk_no = 1; disk_no <= cc->highest_disk_no; disk_no++) {
      platform_assert(!cc->disks[clockcache_map_disk_id(disk_no)].id_in_use);
   }
   platform_spinlock_destroy(&cc->disks_lock);

   clockcache_map_deinit(&cc->map);
   if (cc->entry) {
      for (uint32 i = 0; i < cc->cfg->page_capacity; i++) {
         async_wait_queue_deinit(&cc->entry[i].waiters);
      }
      rc = platform_buffer_deinit(&cc->entry_bh);
      if (!SUCCESS(rc)) {
         platform_error_log("platform_buffer_deinit(&cc->entry_bh) failed: %s",
                            platform_status_to_string(rc));
      }
      cc->entry = NULL;
   }

   if (cc->data) {
      rc = platform_buffer_deinit(&cc->data_bh);

      // We expect above to succeed. Anyway, we are in the process of
      // dismantling the clockcache, hence, for now, can't do much by way
      // of reporting errors further upstream.
      if (!SUCCESS(rc)) {
         platform_error_log("platform_buffer_deinit(&cc->data_bh) failed: %s",
                            platform_status_to_string(rc));
      }
      cc->data = NULL;
   }
   if (cc->refcount) {
      rc = platform_buffer_deinit(&cc->rc_bh);
      if (!SUCCESS(rc)) {
         platform_error_log("platform_buffer_deinit(&cc->rc_bh) failed: %s",
                            platform_status_to_string(rc));
      }
      cc->refcount = NULL;
   }

   if (cc->pincount) {
      rc = platform_buffer_deinit(&cc->pincount_bh);
      if (!SUCCESS(rc)) {
         platform_error_log(
            "platform_buffer_deinit(&cc->pincount_bh) failed: %s",
            platform_status_to_string(rc));
      }
      cc->pincount = NULL;
   }
   if (cc->batches) {
      rc = platform_buffer_deinit(&cc->batch_bh);
      if (!SUCCESS(rc)) {
         platform_error_log("platform_buffer_deinit(&cc->batch_bh) failed: %s",
                            platform_status_to_string(rc));
      }
      cc->batches = NULL;
   }
   if (cc->io_state_pool) {
      platform_free(PROCESS_PRIVATE_HEAP_ID, cc->io_state_pool);
      cc->io_state_pool = NULL;
   }
}

bool32
clockcache_was_forked(const clockcache *cc)
{
   return cc->heap_id != PROCESS_PRIVATE_HEAP_ID
          && platform_get_num_forks() != cc->num_forks_at_init;
}

/*
 * Why the disk cannot be mounted, apart from the limits for all disks.
 * STATUS_OK if nothing speaks against it.
 */
static platform_status
clockcache_check_mount(clockcache *cc, allocator *al)
{
   const clockcache_config *cfg    = cc->cfg;
   const io_config         *io_cfg = allocator_get_config(al)->io_cfg;
   if (io_cfg->page_size != cfg->page_size
       || io_cfg->extent_size != cfg->extent_size)
   {
      platform_error_log("Cannot mount a disk with a page size of %lu and an "
                         "extent size of %lu in a cache with %lu and %lu\n",
                         io_cfg->page_size,
                         io_cfg->extent_size,
                         cfg->page_size,
                         cfg->extent_size);
      return STATUS_BAD_PARAM;
   }

   // Any process can have to write back the pages of the disk. But one which
   // was forked before the disk's file was opened cannot.
   if (clockcache_was_forked(cc)) {
      platform_error_log(
         "Cannot mount a disk in a cache in shared memory after "
         "a fork, because the other processes do not have the "
         "disk's file\n");
      return STATUS_NOTSUP;
   }
   return STATUS_OK;
}

MIGHT_SPIN platform_status
clockcache_mount(clockcache_disk *disk,             // OUT
                 clockcache      *cc,               // IN
                 io_handle       *io,               // IN
                 allocator       *al,               // IN
                 uint64           max_pinned_bytes, // IN
                 bool32           use_stats)                  // IN
{
   platform_status rc = clockcache_check_mount(cc, al);
   if (!SUCCESS(rc)) {
      return rc;
   }

   platform_spin_lock(&cc->disks_lock);
   uint32 disk_no = 1;
   while (disk_no <= CC_MAX_DISKS
          && cc->disks[clockcache_map_disk_id(disk_no)].id_in_use)
   {
      disk_no++;
   }
   uint64                others_max_pinned_bytes = cc->max_pinned_bytes;
   clockcache_disk_slot *slot                    = NULL;
   if (disk_no <= CC_MAX_DISKS
       && max_pinned_bytes <= cc->cfg->capacity - others_max_pinned_bytes)
   {
      slot            = &cc->disks[clockcache_map_disk_id(disk_no)];
      slot->id_in_use = TRUE;
      cc->max_pinned_bytes += max_pinned_bytes;
      if (cc->highest_disk_no < disk_no) {
         __atomic_store_n(&cc->highest_disk_no, disk_no, __ATOMIC_RELEASE);
      }
   }
   platform_spin_unlock(&cc->disks_lock);

   if (disk_no > CC_MAX_DISKS) {
      platform_error_log("Cannot mount more than %u disks in a cache\n",
                         CC_MAX_DISKS);
      return STATUS_LIMIT_EXCEEDED;
   }
   if (slot == NULL) {
      platform_error_log("Cannot mount a disk whose users can pin %lu bytes. "
                         "The cache has %lu bytes, and the users of the other "
                         "disks can pin %lu of them\n",
                         max_pinned_bytes,
                         cc->cfg->capacity,
                         others_max_pinned_bytes);
      return STATUS_LIMIT_EXCEEDED;
   }

   ZERO_CONTENTS(disk);
   disk->super.ops        = &clockcache_disk_ops;
   disk->cc               = cc;
   disk->key_base         = (uint64)(slot - cc->disks) << CC_DISK_ID_SHIFT;
   disk->al               = al;
   disk->io               = io;
   disk->max_pinned_bytes = max_pinned_bytes;
   disk->use_stats        = use_stats;
   __atomic_store_n(&slot->disk, disk, __ATOMIC_SEQ_CST);
   return STATUS_OK;
}

MIGHT_WAIT void
clockcache_unmount(clockcache_disk *disk)
{
   clockcache           *cc = disk->cc;
   clockcache_disk_slot *slot =
      &cc->disks[clockcache_key_disk_id(disk->key_base)];
   platform_assert(slot->disk == disk);

   // Nobody loads pages of this disk any more, so one pass finds them all.
   for (uint32 entry_no = 0; entry_no < cc->cfg->page_capacity; entry_no++) {
      uint64 key = clockcache_entry_key(clockcache_get_entry(cc, entry_no));
      if (clockcache_disk_has_key(disk, key)) {
         clockcache_try_page_discard(disk, key, TRUE);
      }
   }

   // All I/O for these pages has been processed, but the threads which did that
   // can still be working with the I/O handle.
   io_wait_all(disk->io);

   // See clockcache_disk_enter(). Visitors are quick, but can lose the CPU.
   __atomic_store_n(&slot->disk, NULL, __ATOMIC_SEQ_CST);
   yield_waiter waiter = YIELD_WAITER;
   while (__atomic_load_n(&slot->num_visitors, __ATOMIC_SEQ_CST) != 0) {
      yield_wait(&waiter);
   }

   platform_spin_lock(&cc->disks_lock);
   slot->id_in_use = FALSE;
   cc->max_pinned_bytes -= disk->max_pinned_bytes;
   platform_spin_unlock(&cc->disks_lock);
   disk->cc = NULL;
}

void
clockcache_detach(const clockcache *cc) // IN
{
   clockcache_map_detach(&cc->map);
   platform_buffer_detach(&cc->entry_bh);
   platform_buffer_detach(&cc->data_bh);
   platform_buffer_detach(&cc->rc_bh);
   platform_buffer_detach(&cc->pincount_bh);
   platform_buffer_detach(&cc->batch_bh);

   // Each process has its own copy of the pool, at the same address.
   async_io_state *pool = cc->io_state_pool;
   platform_free(PROCESS_PRIVATE_HEAP_ID, pool);
}
