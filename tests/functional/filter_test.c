// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * filter_test.c --
 *
 *     This file contains the test interfaces for Alex's filter
 */
#include "splinterdb/data.h"
#include "test.h"
#include "routing_filter.h"
#include "allocator.h"
#include "rc_allocator.h"
#include "cache.h"
#include "clockcache.h"
#include "util.h"
#include "platform_sleep.h"
#include "platform_time.h"
#include "platform_typed_alloc.h"
#include "platform_assert.h"
#include "poison.h"

typedef struct ONDISK test_routing_hdr {
   uint16 num_remainders;
   char   encoding[];
} test_routing_hdr;

typedef struct ONDISK test_mini_meta_hdr {
   uint64 next_meta_addr;
   uint64 prev_meta_addr;
   uint64 meta_page_no;
   uint64 pos;
   uint32 num_entries;
   uint64 num_charged_extents;
   uint16 format_version;
   char   entry_buffer[];
} test_mini_meta_hdr;

typedef struct ONDISK test_mini_meta_entry {
   uint64 packed;
} test_mini_meta_entry;

static page_handle
test_filter_claim_page(cache *cc, uint64 addr, page_type type)
{
   page_handle  acquired_page = test_cache_get_page(cc, addr, TRUE, type);
   page_handle *page          = &acquired_page;
   platform_assert(page != NULL);
   while (!cache_try_claim(cc, page)) {
      cache_unget(cc, page);
      platform_yield();
      *page = test_cache_get_page(cc, addr, TRUE, type);
      platform_assert(page != NULL);
   }
   cache_lock(cc, page);
   return *page;
}

static void
test_filter_unclaim_page(cache *cc, page_handle *page)
{
   cache_unlock(cc, page);
   cache_unclaim(cc, page);
   cache_unget(cc, page);
}

static platform_status
test_filter_async_lookup_status(cache                *cc,
                                const routing_config *cfg,
                                routing_filter       *filter,
                                key                   target)
{
   uint64 found_values;
   return async_call_sync_callback(cache_cleanup(cc),
                                   routing_filter_lookup_async,
                                   cc,
                                   cfg,
                                   *filter,
                                   target,
                                   &found_values);
}

static bool32
test_filter_lookup_rejects(cache                *cc,
                           const routing_config *cfg,
                           routing_filter       *filter,
                           key                   target)
{
   uint64          found_values;
   platform_status sync_rc =
      routing_filter_lookup(cc, cfg, filter, target, &found_values);
   platform_status async_rc =
      test_filter_async_lookup_status(cc, cfg, filter, target);
   return !SUCCESS(sync_rc) && !SUCCESS(async_rc);
}

static platform_status
test_filter_add_rejects_late_malformed_index(cache           *cc,
                                             routing_config  *cfg,
                                             platform_heap_id hid)
{
   if (cfg->log_index_size + 1 > cfg->fingerprint_size
       || cfg->log_index_size >= 31)
   {
      return STATUS_OK;
   }

   uint32  num_fingerprints = 1U << (cfg->log_index_size + 1);
   uint32  stride_shift     = 32 - (cfg->log_index_size + 1);
   uint32 *fp_arr           = TYPED_ARRAY_MALLOC(hid, fp_arr, num_fingerprints);
   if (fp_arr == NULL) {
      return STATUS_NO_MEMORY;
   }
   for (uint32 i = 0; i < num_fingerprints; i++) {
      fp_arr[i] = i << stride_shift;
   }

   routing_filter  null_filter = NULL_ROUTING_FILTER;
   routing_filter  old_filter  = NULL_ROUTING_FILTER;
   routing_filter  output      = NULL_ROUTING_FILTER;
   platform_status rc          = routing_filter_add(
      cc, cfg, &null_filter, &old_filter, fp_arr, num_fingerprints, 0);
   if (!SUCCESS(rc)) {
      goto out;
   }

   uint64      page_size = cache_page_size(cc);
   page_handle index_page_handle =
      test_filter_claim_page(cc, old_filter.addr, PAGE_TYPE_FILTER);
   page_handle *index_page   = &index_page_handle;
   uint64       hdr_raw_addr = ((uint64 *)page_handle_data(index_page))[1];
   test_filter_unclaim_page(cc, index_page);
   uint64 header_addr = hdr_raw_addr - hdr_raw_addr % page_size;
   uint64 header_off  = hdr_raw_addr - header_addr;

   page_handle header_page_handle =
      test_filter_claim_page(cc, header_addr, PAGE_TYPE_FILTER);
   page_handle      *header_page = &header_page_handle;
   test_routing_hdr *hdr =
      (test_routing_hdr *)(page_handle_data(header_page) + header_off);
   uint64 encoding_size = (hdr->num_remainders + cfg->index_size - 1) / 8 + 4;
   if (encoding_size < sizeof(uint64)) {
      test_filter_unclaim_page(cc, header_page);
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   uint64 saved_encoding_word;
   memcpy(&saved_encoding_word, hdr->encoding, sizeof(saved_encoding_word));
   memset(hdr->encoding, 0, sizeof(saved_encoding_word));
   test_filter_unclaim_page(cc, header_page);

   uint64          allocated_before = allocator_in_use(cache_get_allocator(cc));
   uint32          new_fp           = UINT32_MAX;
   platform_status add_rc =
      routing_filter_add(cc, cfg, &old_filter, &output, &new_fp, 1, 1);
   uint64 allocated_after = allocator_in_use(cache_get_allocator(cc));

   *header_page = test_filter_claim_page(cc, header_addr, PAGE_TYPE_FILTER);
   hdr = (test_routing_hdr *)(page_handle_data(header_page) + header_off);
   memcpy(hdr->encoding, &saved_encoding_word, sizeof(saved_encoding_word));
   test_filter_unclaim_page(cc, header_page);

   if (!STATUS_IS_EQ(add_rc, STATUS_INVALID_STATE)
       || !routing_filters_equal(&output, &NULL_ROUTING_FILTER)
       || allocated_after != allocated_before)
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   rc = STATUS_OK;

out:
   routing_filter_dec_ref(cc, &output);
   routing_filter_dec_ref(cc, &old_filter);
   platform_free(hid, fp_arr);
   return rc;
}

static platform_status
test_filter_malicious_metadata(cache           *cc,
                               routing_config  *cfg,
                               platform_heap_id hid)
{
   platform_default_log(
      "filter_test: malicious routing/mini metadata test started\n");

   platform_status rc =
      test_filter_add_rejects_late_malformed_index(cc, cfg, hid);
   if (!SUCCESS(rc)) {
      return rc;
   }

   auto_writable_buffer keywb = NULL_WRITABLE_BUFFER(hid);
   rc                         = writable_buffer_resize(&keywb, sizeof(uint64));
   if (!SUCCESS(rc)) {
      return rc;
   }
   uint64 *keybuf = writable_buffer_data(&keywb);
   *keybuf        = 42;
   key    target  = key_create(TRUE, sizeof(*keybuf), keybuf);
   uint32 fp      = data_key_hash(cfg->data_cfg, target, cfg->seed);

   routing_filter null_filter = NULL_ROUTING_FILTER;
   routing_filter filter      = NULL_ROUTING_FILTER;
   rc = routing_filter_add(cc, cfg, &null_filter, &filter, &fp, 1, 0);
   if (!SUCCESS(rc)) {
      return rc;
   }

   uint64 found_values;
   rc = routing_filter_lookup(cc, cfg, &filter, target, &found_values);
   if (!SUCCESS(rc)
       || !SUCCESS(test_filter_async_lookup_status(cc, cfg, &filter, target)))
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   routing_filter invalid_filter = filter;
   invalid_filter.value_size     = 6;
   if (!test_filter_lookup_rejects(cc, cfg, &invalid_filter, target)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   invalid_filter                = filter;
   invalid_filter.format_version = ROUTING_FILTER_FORMAT_VERSION + 1;
   if (!test_filter_lookup_rejects(cc, cfg, &invalid_filter, target)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   invalid_filter                = filter;
   invalid_filter.format_version = ROUTING_FILTER_FORMAT_VERSION + 1;
   if (!test_filter_lookup_rejects(cc, cfg, &invalid_filter, target)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   invalid_filter                = filter;
   invalid_filter.log_index_size = 32;
   if (!test_filter_lookup_rejects(cc, cfg, &invalid_filter, target)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   invalid_filter                  = filter;
   invalid_filter.fingerprint_size = 0;
   if (!test_filter_lookup_rejects(cc, cfg, &invalid_filter, target)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   invalid_filter                  = filter;
   invalid_filter.fingerprint_size = 33;
   if (!test_filter_lookup_rejects(cc, cfg, &invalid_filter, target)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   uint64      page_size = cache_page_size(cc);
   page_handle index_page_handle =
      test_filter_claim_page(cc, filter.addr, PAGE_TYPE_FILTER);
   page_handle *index_page   = &index_page_handle;
   uint64 saved_hdr_raw_addr = ((uint64 *)page_handle_data(index_page))[0];
   ((uint64 *)page_handle_data(index_page))[0] =
      saved_hdr_raw_addr - saved_hdr_raw_addr % page_size + page_size - 1;
   test_filter_unclaim_page(cc, index_page);
   bool32 rejected = test_filter_lookup_rejects(cc, cfg, &filter, target);
   *index_page     = test_filter_claim_page(cc, filter.addr, PAGE_TYPE_FILTER);
   ((uint64 *)page_handle_data(index_page))[0] = saved_hdr_raw_addr;
   test_filter_unclaim_page(cc, index_page);
   if (!rejected) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   uint64 header_addr = saved_hdr_raw_addr - saved_hdr_raw_addr % page_size;
   uint64 header_off  = saved_hdr_raw_addr - header_addr;
   page_handle header_page_handle =
      test_filter_claim_page(cc, header_addr, PAGE_TYPE_FILTER);
   page_handle      *header_page = &header_page_handle;
   test_routing_hdr *hdr =
      (test_routing_hdr *)(page_handle_data(header_page) + header_off);
   uint16 saved_num_remainders = hdr->num_remainders;
   hdr->num_remainders         = UINT16_MAX;
   test_filter_unclaim_page(cc, header_page);
   rejected     = test_filter_lookup_rejects(cc, cfg, &filter, target);
   *header_page = test_filter_claim_page(cc, header_addr, PAGE_TYPE_FILTER);
   hdr = (test_routing_hdr *)(page_handle_data(header_page) + header_off);
   hdr->num_remainders = saved_num_remainders;
   test_filter_unclaim_page(cc, header_page);
   if (!rejected) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   uint64 encoding_size = (saved_num_remainders + cfg->index_size - 1) / 8 + 4;
   char  *saved_encoding =
      TYPED_ARRAY_MALLOC(hid, saved_encoding, encoding_size);
   if (saved_encoding == NULL) {
      rc = STATUS_NO_MEMORY;
      goto out;
   }
   *header_page = test_filter_claim_page(cc, header_addr, PAGE_TYPE_FILTER);
   hdr = (test_routing_hdr *)(page_handle_data(header_page) + header_off);
   memcpy(saved_encoding, hdr->encoding, encoding_size);
   memset(hdr->encoding, 0, encoding_size);
   test_filter_unclaim_page(cc, header_page);
   rejected     = test_filter_lookup_rejects(cc, cfg, &filter, target);
   *header_page = test_filter_claim_page(cc, header_addr, PAGE_TYPE_FILTER);
   hdr = (test_routing_hdr *)(page_handle_data(header_page) + header_off);
   memcpy(hdr->encoding, saved_encoding, encoding_size);
   test_filter_unclaim_page(cc, header_page);
   platform_free(hid, saved_encoding);
   if (!rejected) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   routing_filter empty_filters[MAX_FILTERS] = {{0}};
   uint32         estimated_unique;
   uint32         estimate_fingerprint_size;
   rc = routing_filter_estimate_unique_fp(cc,
                                          cfg,
                                          hid,
                                          empty_filters,
                                          MAX_FILTERS,
                                          &estimated_unique,
                                          &estimate_fingerprint_size);
   if (!SUCCESS(rc) || estimated_unique != 0 || estimate_fingerprint_size != 0
       || SUCCESS(
          routing_filter_estimate_unique_fp(cc,
                                            cfg,
                                            hid,
                                            empty_filters,
                                            MAX_FILTERS + 1,
                                            &estimated_unique,
                                            &estimate_fingerprint_size)))
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   page_handle meta_page_handle =
      test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   page_handle        *meta_page = &meta_page_handle;
   test_mini_meta_hdr *meta_hdr =
      (test_mini_meta_hdr *)page_handle_data(meta_page);
   if (meta_hdr->num_entries == 0) {
      test_filter_unclaim_page(cc, meta_page);
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   meta_hdr->format_version = MINI_ALLOCATOR_FORMAT_VERSION + 1;
   test_filter_unclaim_page(cc, meta_page);
   mini_meta_cursor version_cursor;
   if (mini_meta_cursor_init(
          &version_cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, filter.addr)
       != MINI_META_CURSOR_INVALID)
   {
      mini_meta_cursor_deinit(&version_cursor);
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   mini_meta_cursor_deinit(&version_cursor);
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->format_version    = MINI_ALLOCATOR_FORMAT_VERSION;
   test_mini_meta_entry *entry = (test_mini_meta_entry *)meta_hdr->entry_buffer;
   uint64 target_extent        = (entry->packed >> 16) * cache_extent_size(cc);
   if (meta_hdr->meta_page_no != 0) {
      test_filter_unclaim_page(cc, meta_page);
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   test_filter_unclaim_page(cc, meta_page);

   mini_meta_cursor        cursor    = {0};
   mini_meta_cursor_status cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, target_extent);
   if (cursor_rc != MINI_META_CURSOR_ENTRY) {
      mini_meta_cursor_deinit(&cursor);
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   mini_meta_cursor_deinit(&cursor);

   /* The head is page zero. A non-zero ordinal must be rejected even by a
    * cursor initialized in the middle of a stream. */
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->meta_page_no = 1;
   test_filter_unclaim_page(cc, meta_page);
   cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, target_extent);
   mini_meta_cursor_deinit(&cursor);
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->meta_page_no = 0;
   test_filter_unclaim_page(cc, meta_page);
   if (cursor_rc != MINI_META_CURSOR_INVALID) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   /* Build a temporary second metadata page inside the already-owned metadata
    * extent. This exercises exact +1/-1 cursor validation without allocating
    * hundreds of data extents merely to fill the real head page. */
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   uint64               head_next_meta_addr = meta_hdr->next_meta_addr;
   uint32               head_num_entries    = meta_hdr->num_entries;
   test_mini_meta_entry head_entry =
      *(test_mini_meta_entry *)meta_hdr->entry_buffer;
   test_filter_unclaim_page(cc, meta_page);
   uint64 second_meta_addr = filter.meta_head + page_size;
   if (head_next_meta_addr != 0 || head_num_entries == 0
       || second_meta_addr / cache_extent_size(cc)
             != filter.meta_head / cache_extent_size(cc))
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   page_handle  second_meta_storage;
   page_handle *second_meta_page =
      cache_alloc(cc, second_meta_addr, PAGE_TYPE_FILTER, &second_meta_storage);
   memset(page_handle_data(second_meta_page), 0, page_size);
   test_mini_meta_hdr *second_meta_hdr =
      (test_mini_meta_hdr *)page_handle_data(second_meta_page);
   second_meta_hdr->format_version      = MINI_ALLOCATOR_FORMAT_VERSION;
   second_meta_hdr->prev_meta_addr      = filter.meta_head;
   second_meta_hdr->meta_page_no        = 1;
   second_meta_hdr->num_entries         = 1;
   second_meta_hdr->num_charged_extents = 1;
   second_meta_hdr->pos =
      offsetof(test_mini_meta_hdr, entry_buffer) + sizeof(test_mini_meta_entry);
   *(test_mini_meta_entry *)second_meta_hdr->entry_buffer = head_entry;
   test_filter_unclaim_page(cc, second_meta_page);

   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->next_meta_addr = second_meta_addr;
   test_filter_unclaim_page(cc, meta_page);

   bool32 sequence_ok = TRUE;
   cursor_rc          = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, target_extent);
   for (uint32 i = 0;
        cursor_rc == MINI_META_CURSOR_ENTRY && i < head_num_entries;
        i++)
   {
      cursor_rc = mini_meta_cursor_next(&cursor);
   }
   sequence_ok &= cursor_rc == MINI_META_CURSOR_ENTRY
                  && cursor.meta_addr == second_meta_addr;
   mini_meta_cursor_deinit(&cursor);

   *second_meta_page =
      test_filter_claim_page(cc, second_meta_addr, PAGE_TYPE_FILTER);
   second_meta_hdr = (test_mini_meta_hdr *)page_handle_data(second_meta_page);
   second_meta_hdr->meta_page_no = 2;
   test_filter_unclaim_page(cc, second_meta_page);
   cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, target_extent);
   for (uint32 i = 0;
        cursor_rc == MINI_META_CURSOR_ENTRY && i < head_num_entries;
        i++)
   {
      cursor_rc = mini_meta_cursor_next(&cursor);
   }
   sequence_ok &= cursor_rc == MINI_META_CURSOR_INVALID;
   mini_meta_cursor_deinit(&cursor);

   /* Starting in the middle must validate the backward -1 transition too. */
   cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, second_meta_addr, target_extent);
   sequence_ok &= cursor_rc == MINI_META_CURSOR_ENTRY;
   if (cursor_rc == MINI_META_CURSOR_ENTRY) {
      cursor_rc = mini_meta_cursor_prev(&cursor);
      sequence_ok &= cursor_rc == MINI_META_CURSOR_INVALID;
   }
   mini_meta_cursor_deinit(&cursor);

   *second_meta_page =
      test_filter_claim_page(cc, second_meta_addr, PAGE_TYPE_FILTER);
   second_meta_hdr = (test_mini_meta_hdr *)page_handle_data(second_meta_page);
   second_meta_hdr->meta_page_no = 1;
   test_filter_unclaim_page(cc, second_meta_page);
   cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, second_meta_addr, target_extent);
   sequence_ok &= cursor_rc == MINI_META_CURSOR_ENTRY;
   if (cursor_rc == MINI_META_CURSOR_ENTRY) {
      cursor_rc = mini_meta_cursor_prev(&cursor);
      sequence_ok &= cursor_rc == MINI_META_CURSOR_ENTRY
                     && cursor.meta_addr == filter.meta_head;
   }
   mini_meta_cursor_deinit(&cursor);

   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->next_meta_addr = head_next_meta_addr;
   test_filter_unclaim_page(cc, meta_page);
   if (!sequence_ok) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   uint64 saved_pos = meta_hdr->pos;
   meta_hdr->pos    = saved_pos + 1;
   test_filter_unclaim_page(cc, meta_page);
   cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, target_extent);
   mini_meta_cursor_deinit(&cursor);
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->pos = saved_pos;
   test_filter_unclaim_page(cc, meta_page);
   if (cursor_rc != MINI_META_CURSOR_INVALID) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   /* The recovery walker uses the same page validator, but runs before the
    * allocator considers metadata pages allocated. Verify both rejection and
    * a clean retry from a freshly reset recovery map. */
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->pos = saved_pos + 1;
   test_filter_unclaim_page(cc, meta_page);
   allocator *al = cache_get_allocator(cc);
   rc            = allocator_recovery_begin(al);
   if (!SUCCESS(rc)) {
      goto out;
   }
   rc = mini_recover_references(cc, filter.meta_head, PAGE_TYPE_FILTER);
   if (SUCCESS(rc)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   meta_hdr->pos = saved_pos;
   test_filter_unclaim_page(cc, meta_page);
   rc = allocator_recovery_begin(al);
   if (!SUCCESS(rc)) {
      goto out;
   }
   rc = mini_recover_references(cc, filter.meta_head, PAGE_TYPE_FILTER);
   if (!SUCCESS(rc)) {
      goto out;
   }
   allocator_recovery_finish(al);

   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   entry      = (test_mini_meta_entry *)meta_hdr->entry_buffer;
   uint64 saved_entry = entry->packed;
   entry->packed      = (saved_entry & ~UINT64_C(0xff)) | UINT64_C(0xff);
   test_filter_unclaim_page(cc, meta_page);
   cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, target_extent);
   mini_meta_cursor_deinit(&cursor);
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   entry      = (test_mini_meta_entry *)meta_hdr->entry_buffer;
   entry->packed = saved_entry;
   test_filter_unclaim_page(cc, meta_page);
   if (cursor_rc != MINI_META_CURSOR_INVALID) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   /* Non-blob entries may not smuggle a pointer height into the type byte. */
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   entry      = (test_mini_meta_entry *)meta_hdr->entry_buffer;
   entry->packed = saved_entry | (UINT64_C(1) << 12);
   test_filter_unclaim_page(cc, meta_page);
   cursor_rc = mini_meta_cursor_init(
      &cursor, cc, PAGE_TYPE_FILTER, filter.meta_head, target_extent);
   mini_meta_cursor_deinit(&cursor);
   *meta_page = test_filter_claim_page(cc, filter.meta_head, PAGE_TYPE_FILTER);
   meta_hdr   = (test_mini_meta_hdr *)page_handle_data(meta_page);
   entry      = (test_mini_meta_entry *)meta_hdr->entry_buffer;
   entry->packed = saved_entry;
   test_filter_unclaim_page(cc, meta_page);
   if (cursor_rc != MINI_META_CURSOR_INVALID) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   rc = STATUS_OK;

out:
   routing_filter_dec_ref(cc, &filter);
   return rc;
}

static platform_status
test_filter_index_expansion_unique_count(cache           *cc,
                                         routing_config  *cfg,
                                         platform_heap_id hid)
{
   platform_default_log(
      "filter_test: routing filter index expansion test started\n");

   platform_assert(cfg->log_index_size + 2 <= cfg->fingerprint_size);
   platform_assert(cfg->log_index_size < 30);

   /* The old filter has two indices and the combined filter has four.  Offset
    * the new fingerprints by half a stride so both sets remain unique while
    * every old index crosses a new subpartition boundary. */
   uint32  num_fingerprints         = 1U << (cfg->log_index_size + 1);
   uint32  fingerprint_stride_shift = 32 - (cfg->log_index_size + 1);
   uint32  midpoint_bit             = 1U << (fingerprint_stride_shift - 1);
   uint32 *old_fp_arr = TYPED_ARRAY_MALLOC(hid, old_fp_arr, num_fingerprints);
   uint32 *new_fp_arr = TYPED_ARRAY_MALLOC(hid, new_fp_arr, num_fingerprints);
   if (old_fp_arr == NULL || new_fp_arr == NULL) {
      platform_free(hid, old_fp_arr);
      platform_free(hid, new_fp_arr);
      return STATUS_NO_MEMORY;
   }

   for (uint32 i = 0; i < num_fingerprints; i++) {
      old_fp_arr[i] = i << fingerprint_stride_shift;
      new_fp_arr[i] = old_fp_arr[i] | midpoint_bit;
   }

   routing_filter  null_filter     = NULL_ROUTING_FILTER;
   routing_filter  old_filter      = NULL_ROUTING_FILTER;
   routing_filter  expanded_filter = NULL_ROUTING_FILTER;
   platform_status rc              = routing_filter_add(
      cc, cfg, &null_filter, &old_filter, old_fp_arr, num_fingerprints, 0);
   if (!SUCCESS(rc)) {
      goto out;
   }
   platform_assert(old_filter.num_fingerprints == num_fingerprints);
   platform_assert(old_filter.num_unique == num_fingerprints);

   rc = routing_filter_add(
      cc, cfg, &old_filter, &expanded_filter, new_fp_arr, num_fingerprints, 1);
   if (!SUCCESS(rc)) {
      goto out;
   }
   platform_assert(expanded_filter.num_fingerprints == 2 * num_fingerprints);
   platform_assert(expanded_filter.num_unique == 2 * num_fingerprints,
                   "num_unique=%u, expected=%u\n",
                   expanded_filter.num_unique,
                   2 * num_fingerprints);

out:
   routing_filter_dec_ref(cc, &expanded_filter);
   routing_filter_dec_ref(cc, &old_filter);
   platform_free(hid, new_fp_arr);
   platform_free(hid, old_fp_arr);
   return rc;
}

static platform_status
test_filter_mixed_fingerprint_sizes(cache           *cc,
                                    routing_config  *cfg,
                                    platform_heap_id hid)
{
   platform_default_log(
      "filter_test: mixed routing filter fingerprint sizes test started\n");

   if (cfg->fingerprint_size <= cfg->log_index_size + 5) {
      return STATUS_OK;
   }

   routing_config narrow_cfg = *cfg;
   narrow_cfg.fingerprint_size--;
   narrow_cfg.log_index_size--;
   narrow_cfg.index_size >>= 1;
   narrow_cfg.seed ^= 0x12345678;

   routing_filter  null_filter     = NULL_ROUTING_FILTER;
   routing_filter  narrow_filter   = NULL_ROUTING_FILTER;
   routing_filter  extended_filter = NULL_ROUTING_FILTER;
   routing_filter  sample_narrow   = NULL_ROUTING_FILTER;
   routing_filter  sample_wide     = NULL_ROUTING_FILTER;
   uint32         *narrow_fp_arr   = NULL;
   uint32         *wide_fp_arr     = NULL;
   platform_status rc              = STATUS_OK;
   const char     *stage           = "create narrow filter";

   uint64 key_data = 1;
   key    target   = key_create(TRUE, sizeof(key_data), &key_data);
   uint32 fp       = data_key_hash(cfg->data_cfg, target, narrow_cfg.seed);
   rc              = routing_filter_add(
      cc, &narrow_cfg, &null_filter, &narrow_filter, &fp, 1, 0);
   if (!SUCCESS(rc)) {
      goto out;
   }
   if (narrow_filter.format_version != ROUTING_FILTER_FORMAT_VERSION
       || narrow_filter.fingerprint_size != narrow_cfg.fingerprint_size)
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   /* Lookup must use the descriptor width, not the current configuration's
    * default width. */
   uint64 found_values;
   stage = "lookup narrow filter";
   rc = routing_filter_lookup(cc, cfg, &narrow_filter, target, &found_values);
   if (!SUCCESS(rc) || !routing_filter_is_value_found(found_values, 0)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   found_values = 0;
   rc           = async_call_sync_callback(cache_cleanup(cc),
                                 routing_filter_lookup_async,
                                 cc,
                                 cfg,
                                 narrow_filter,
                                 target,
                                 &found_values);
   if (!SUCCESS(rc) || !routing_filter_is_value_found(found_values, 0)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   key_data = 2;
   target   = key_create(TRUE, sizeof(key_data), &key_data);
   fp       = data_key_hash(cfg->data_cfg, target, narrow_cfg.seed);
   stage    = "extend narrow filter";
   rc =
      routing_filter_add(cc, cfg, &narrow_filter, &extended_filter, &fp, 1, 1);
   if (!SUCCESS(rc)) {
      goto out;
   }
   if (extended_filter.fingerprint_size != narrow_cfg.fingerprint_size) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   stage = "lookup extended filter";
   rc = routing_filter_lookup(cc, cfg, &extended_filter, target, &found_values);
   if (!SUCCESS(rc) || !routing_filter_is_value_found(found_values, 1)) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   /* The cross-filter estimator samples one sixteenth of each filter. Build
    * two filters containing the same evenly distributed hashes at different
    * widths; after normalization they must still count as one set. */
   narrow_cfg.seed             = cfg->seed;
   uint32 log_num_fingerprints = cfg->log_index_size + 4;
   uint32 num_fingerprints     = 1U << log_num_fingerprints;
   uint32 stride_shift         = 32 - log_num_fingerprints;
   narrow_fp_arr = TYPED_ARRAY_MALLOC(hid, narrow_fp_arr, num_fingerprints);
   wide_fp_arr   = TYPED_ARRAY_MALLOC(hid, wide_fp_arr, num_fingerprints);
   if (narrow_fp_arr == NULL || wide_fp_arr == NULL) {
      rc = STATUS_NO_MEMORY;
      goto out;
   }
   for (uint32 i = 0; i < num_fingerprints; i++) {
      narrow_fp_arr[i] = i << stride_shift;
      wide_fp_arr[i]   = i << stride_shift;
   }
   stage = "create narrow sample filter";
   rc    = routing_filter_add(cc,
                           &narrow_cfg,
                           &null_filter,
                           &sample_narrow,
                           narrow_fp_arr,
                           num_fingerprints,
                           0);
   if (!SUCCESS(rc)) {
      goto out;
   }
   stage = "create wide sample filter";
   rc    = routing_filter_add(
      cc, cfg, &null_filter, &sample_wide, wide_fp_arr, num_fingerprints, 0);
   if (!SUCCESS(rc)) {
      goto out;
   }

   routing_filter samples[] = {sample_narrow, sample_wide};
   uint32         estimated_unique;
   uint32         estimate_fingerprint_size;
   stage = "estimate mixed filters";
   rc    = routing_filter_estimate_unique_fp(cc,
                                          cfg,
                                          hid,
                                          samples,
                                          ARRAY_SIZE(samples),
                                          &estimated_unique,
                                          &estimate_fingerprint_size);
   if (!SUCCESS(rc) || estimate_fingerprint_size != narrow_cfg.fingerprint_size
       || estimated_unique != num_fingerprints)
   {
      platform_error_log("mixed fingerprint estimate: rc=%s width=%u "
                         "expected_width=%u unique=%u expected_unique=%u\n",
                         platform_status_to_string(rc),
                         estimate_fingerprint_size,
                         narrow_cfg.fingerprint_size,
                         estimated_unique,
                         num_fingerprints);
      rc = STATUS_TEST_FAILED;
   }

out:
   if (!SUCCESS(rc)) {
      platform_error_log("mixed fingerprint test failed during %s: %s\n",
                         stage,
                         platform_status_to_string(rc));
   }
   routing_filter_dec_ref(cc, &sample_wide);
   routing_filter_dec_ref(cc, &sample_narrow);
   routing_filter_dec_ref(cc, &extended_filter);
   routing_filter_dec_ref(cc, &narrow_filter);
   platform_free(hid, wide_fp_arr);
   platform_free(hid, narrow_fp_arr);
   return rc;
}

/* Record the actual seed passed to the application's hash callback. The
 * configuration used for lookup deliberately names none of the saved seeds. */
typedef struct filter_seed_test_config {
   data_config super;
   uint32      calls;
   uint32      seeds[32];
} filter_seed_test_config;

static uint32
filter_seed_test_hash_value(uint64 value, uint32 seed)
{
   uint32 hash = (uint32)value ^ seed;
   hash ^= hash >> 16;
   hash *= 0x7feb352d;
   hash ^= hash >> 15;
   hash *= 0x846ca68b;
   return hash ^ (hash >> 16);
}

static uint32
filter_seed_test_hash(const data_config *cfg, user_key target, uint32 seed)
{
   filter_seed_test_config *test_cfg = (filter_seed_test_config *)cfg;
   platform_assert(test_cfg->calls < ARRAY_SIZE(test_cfg->seeds));
   test_cfg->seeds[test_cfg->calls++] = seed;
   uint64 value;
   platform_assert(slice_length(target.key) == sizeof(value));
   memcpy(&value, slice_data(target.key), sizeof(value));
   return filter_seed_test_hash_value(value, seed);
}

static platform_status
test_filter_query_saved_seeds(cache *cc, routing_config *cfg)
{
   platform_default_log("filter_test: saved-seed query cache test started\n");
   const uint32            seeds[]  = {0, 1, 2, 3, 4, UINT32_MAX};
   const uint32            visits[] = {0, 1, 2, 3, 0, 1, 4, 5, 2, 3, 0, 5};
   const uint32            expected_hashes[]  = {0, 1, 2, 3, 4, UINT32_MAX, 0};
   filter_seed_test_config data_cfg           = {.super = *cfg->data_cfg};
   data_cfg.super.key_hash                    = filter_seed_test_hash;
   routing_config lookup_cfg                  = *cfg;
   lookup_cfg.data_cfg                        = &data_cfg.super;
   lookup_cfg.seed                            = 0xa5a5a5a5;
   routing_filter  filters[ARRAY_SIZE(seeds)] = {0};
   routing_filter  empty                      = NULL_ROUTING_FILTER;
   uint64          key_data                   = 0x123456789;
   key             target = key_create(TRUE, sizeof(key_data), &key_data);
   platform_status rc     = STATUS_OK;
   const char     *stage  = "construct six filters";
   for (uint32 i = 0; i < ARRAY_SIZE(seeds); i++) {
      routing_config create_cfg = lookup_cfg;
      create_cfg.seed           = seeds[i];
      uint32 hash = filter_seed_test_hash_value(key_data, seeds[i]);
      rc =
         routing_filter_add(cc, &create_cfg, &empty, &filters[i], &hash, 1, 0);
      if (!SUCCESS(rc)) {
         goto out;
      }
      if (filters[i].hash_seed != seeds[i]) {
         rc = STATUS_TEST_FAILED;
         goto out;
      }
   }

   stage = "query across cache eviction";
   routing_filter_query query;
   routing_filter_query_init(&query, target);
   data_cfg.calls = 0;
   for (uint32 i = 0; i < ARRAY_SIZE(visits); i++) {
      uint64 found = 0;
      rc           = routing_filter_lookup_with_query(
         cc, &lookup_cfg, &filters[visits[i]], &query, &found);
      if (!SUCCESS(rc) || found != 1) {
         rc = STATUS_TEST_FAILED;
         goto out;
      }
   }
   if (data_cfg.calls != ARRAY_SIZE(expected_hashes)
       || memcmp(data_cfg.seeds, expected_hashes, sizeof(expected_hashes)) != 0
       || query.num_hashes != ROUTING_FILTER_QUERY_HASHES)
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   stage          = "ordinary lookup uses saved seed";
   data_cfg.calls = 0;
   for (uint32 i = 0; i < ARRAY_SIZE(seeds); i++) {
      uint64 found = 0;
      rc = routing_filter_lookup(cc, &lookup_cfg, &filters[i], target, &found);
      if (!SUCCESS(rc) || found != 1) {
         rc = STATUS_TEST_FAILED;
         goto out;
      }
   }
   if (data_cfg.calls != ARRAY_SIZE(seeds)
       || memcmp(data_cfg.seeds, seeds, sizeof(seeds)) != 0)
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }

   stage                     = "reject descriptors before calling hash";
   routing_filter invalid[4] = {filters[0], filters[0], filters[0], empty};
   invalid[0].format_version++;
   invalid[1].fingerprint_size = 0;
   invalid[2].log_index_size   = 32;
   invalid[3].hash_seed        = 1;
   data_cfg.calls              = 0;
   routing_filter_query_init(&query, target);
   for (uint32 i = 0; i < ARRAY_SIZE(invalid); i++) {
      uint64 found;
      if (SUCCESS(routing_filter_lookup_with_query(
             cc, &lookup_cfg, &invalid[i], &query, &found))
          || SUCCESS(routing_filter_lookup(
             cc, &lookup_cfg, &invalid[i], target, &found)))
      {
         rc = STATUS_TEST_FAILED;
         goto out;
      }
   }
   uint64 found = UINT64_MAX;
   if (SUCCESS(routing_filter_lookup_with_query(
          cc, &lookup_cfg, NULL, &query, &found))
       || SUCCESS(routing_filter_lookup(cc, &lookup_cfg, NULL, target, &found)))
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   rc =
      routing_filter_lookup_with_query(cc, &lookup_cfg, &empty, &query, &found);
   if (!SUCCESS(rc) || found != 0) {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   found = UINT64_MAX;
   rc    = routing_filter_lookup(cc, &lookup_cfg, &empty, target, &found);
   if (!SUCCESS(rc) || found != 0 || data_cfg.calls != 0
       || query.num_hashes != 0)
   {
      rc = STATUS_TEST_FAILED;
      goto out;
   }
   platform_default_log("filter_test: six saved seeds, seven hash calls, "
                        "invalid and empty descriptors never hashed\n");
out:
   if (!SUCCESS(rc)) {
      platform_error_log("saved-seed test failed during %s: %s\n",
                         stage,
                         platform_status_to_string(rc));
   }
   for (uint32 i = 0; i < ARRAY_SIZE(filters); i++) {
      routing_filter_dec_ref(cc, &filters[i]);
   }
   return rc;
}

static platform_status
test_filter_arithmetic_limits(cache *cc, routing_config *cfg)
{
   platform_default_log(
      "filter_test: routing filter arithmetic limits test started\n");

   uint64 universe = 1ULL << cfg->fingerprint_size;
   if (routing_filter_estimate_unique_keys_from_count(cfg->fingerprint_size, 0)
          != 0
       || routing_filter_estimate_unique_keys_from_count(cfg->fingerprint_size,
                                                         universe)
             != UINT32_MAX
       || routing_filter_estimate_unique_keys_from_count(cfg->fingerprint_size,
                                                         universe + 1)
             != UINT32_MAX)
   {
      return STATUS_TEST_FAILED;
   }

   routing_config wide_cfg   = *cfg;
   wide_cfg.fingerprint_size = 32;
   uint64 wide_universe      = 1ULL << wide_cfg.fingerprint_size;
   uint32 wide_universe_estimate =
      routing_filter_estimate_unique_keys_from_count(wide_cfg.fingerprint_size,
                                                     wide_universe - 1);
   if (wide_universe_estimate != UINT32_MAX) {
      return STATUS_TEST_FAILED;
   }

   /* With one index and one fingerprint, both the bucket and index extraction
    * helpers shift a uint32 by 32.  The routing format defines that result as
    * zero; do not rely on the C shift operator for this boundary case. */
   wide_cfg.log_index_size     = 0;
   wide_cfg.index_size         = 1;
   uint32          wide_fp     = UINT32_C(0x89abcdef);
   routing_filter  null_filter = NULL_ROUTING_FILTER;
   routing_filter  wide_filter = NULL_ROUTING_FILTER;
   platform_status rc          = routing_filter_add(
      cc, &wide_cfg, &null_filter, &wide_filter, &wide_fp, 1, 0);
   if (!SUCCESS(rc)) {
      return rc;
   }
   uint64 lookup_key = 42;
   uint64 found_values;
   rc =
      routing_filter_lookup(cc,
                            &wide_cfg,
                            &wide_filter,
                            key_create(FALSE, sizeof(lookup_key), &lookup_key),
                            &found_values);
   routing_filter_dec_ref(cc, &wide_filter);
   if (!SUCCESS(rc)) {
      return rc;
   }

   /* This count requires more bucket bits than the fingerprint contains.  The
    * implementation must reject it before deriving a remainder or shifting by
    * the derived size, and therefore must not inspect the nominal input array.
    */
   if (cfg->fingerprint_size < 31) {
      uint32         dummy_fp      = 0;
      routing_filter null_filter   = NULL_ROUTING_FILTER;
      routing_filter filter        = NULL_ROUTING_FILTER;
      uint64         invalid_count = 1ULL << (cfg->fingerprint_size + 1);
      rc                           = routing_filter_add(
         cc, cfg, &null_filter, &filter, &dummy_fp, invalid_count, 0);
      if (!STATUS_IS_EQ(rc, STATUS_LIMIT_EXCEEDED)
          || !routing_filters_equal(&filter, &NULL_ROUTING_FILTER))
      {
         routing_filter_dec_ref(cc, &filter);
         return STATUS_TEST_FAILED;
      }
   }

   return STATUS_OK;
}

static platform_status
test_filter_basic(cache           *cc,
                  routing_config  *cfg,
                  platform_heap_id hid,
                  uint64           key_size,
                  uint64           num_fingerprints,
                  uint64           num_values)
{
   platform_default_log("filter_test: routing filter basic test started\n");
   platform_status rc = STATUS_OK;

   if (key_size < sizeof(uint64)) {
      platform_default_log("key_size %lu too small\n", key_size);
      return STATUS_BAD_PARAM;
   }

   uint32 **fp_arr = TYPED_ARRAY_MALLOC(hid, fp_arr, num_values);
   for (uint64 i = 0; i < num_values; i++) {
      fp_arr[i] = TYPED_ARRAY_MALLOC(hid, fp_arr[i], num_fingerprints);
   }

   bool32 *used_keys =
      TYPED_ARRAY_ZALLOC(hid, used_keys, (num_values + 1) * num_fingerprints);

   uint32 *num_input_keys = TYPED_ARRAY_ZALLOC(hid, num_input_keys, num_values);

   auto_writable_buffer keywb = NULL_WRITABLE_BUFFER(hid);
   writable_buffer_resize(&keywb, key_size);
   writable_buffer_memset(&keywb, 0);
   uint64 *keybuf = writable_buffer_data(&keywb);
   key     target = key_create(TRUE, key_size, keybuf);
   for (uint64 i = 0; i < num_values; i++) {
      if (i != 0) {
         num_input_keys[i] = num_input_keys[i - 1];
      }
      for (uint64 j = 0; j < num_fingerprints; j++) {
         if (!used_keys[(i + 1) * j]) {
            used_keys[(i + 1) * j] = TRUE;
            num_input_keys[i]++;
         }
         *keybuf      = (i + 1) * j;
         fp_arr[i][j] = data_key_hash(cfg->data_cfg, target, cfg->seed);
      }
   }

   platform_free(hid, used_keys);

   routing_filter filter[MAX_FILTERS] = {{0}};
   for (uint64 i = 0; i < num_values; i++) {
      rc = routing_filter_add(
         cc, cfg, &filter[i], &filter[i + 1], fp_arr[i], num_fingerprints, i);
      // platform_default_log("FILTER %lu\n", i);
      // routing_filter_print(cc, cfg, &filter);
      uint32 estimated_input_keys =
         routing_filter_estimate_unique_keys(&filter[i + 1]);

      platform_default_log("num input keys %8u estimate %8u num_unique %u\n",
                           num_input_keys[i],
                           estimated_input_keys,
                           filter[i + 1].num_unique);
   }

   uint32 num_unique;
   uint32 estimate_fingerprint_size;
   rc = routing_filter_estimate_unique_fp(cc,
                                          cfg,
                                          hid,
                                          filter + 1,
                                          num_values,
                                          &num_unique,
                                          &estimate_fingerprint_size);
   if (!SUCCESS(rc)) {
      for (uint64 i = 0; i < num_values; i++) {
         routing_filter_dec_ref(cc, &filter[i + 1]);
      }
      goto out;
   }
   num_unique = routing_filter_estimate_unique_keys_from_count(
      estimate_fingerprint_size, num_unique);
   platform_default_log("across filters: num input keys %8u estimate %8u\n",
                        num_input_keys[num_values - 1],
                        num_unique);

   platform_free(hid, num_input_keys);

   for (uint64 i = 0; i < num_values; i++) {
      for (uint64 j = 0; j < num_fingerprints; j++) {
         *keybuf = (i + 1) * j;
         uint64 found_values;
         rc = routing_filter_lookup(
            cc, cfg, &filter[i + 1], target, &found_values);
         platform_assert_status_ok(rc);
         if (!routing_filter_is_value_found(found_values, i)) {
            platform_default_log(
               "key-value pair (%lu, %lu) not found in filter\n",
               (i + 1) * j,
               i);
            rc = STATUS_NOT_FOUND;
            goto out;
         }
      }
   }

   uint64 unused_key      = (num_values + 1) * num_fingerprints;
   uint64 false_positives = 0;
   for (uint64 i = unused_key; i < unused_key + num_fingerprints; i++) {
      *keybuf = i;
      uint64 found_values;
      rc = routing_filter_lookup(
         cc, cfg, &filter[num_values], target, &found_values);
      if (found_values) {
         false_positives++;
      }
   }

   fraction false_positive_rate =
      init_fraction(false_positives, num_fingerprints);
   platform_default_log(
      "routing filter basic test: false positive rate " FRACTION_FMT(1, 4) "\n",
      FRACTION_ARGS(false_positive_rate));

   for (uint64 i = 0; i < num_values; i++) {
      routing_filter_dec_ref(cc, &filter[i + 1]);
   }

out:
   if (fp_arr) {
      for (uint64 i = 0; i < num_values; i++) {
         platform_free(hid, fp_arr[i]);
      }
   }
   platform_free(hid, fp_arr);
   return rc;
}

static platform_status
test_filter_perf(cache           *cc,
                 routing_config  *cfg,
                 platform_heap_id hid,
                 uint64           key_size,
                 uint64           num_fingerprints,
                 uint64           num_values,
                 uint64           num_trees)
{
   platform_default_log("filter_test: routing filter perf test started\n");
   platform_status rc = STATUS_OK;

   if (key_size < sizeof(uint64)) {
      platform_default_log("key_size %lu too small\n", key_size);
      return STATUS_BAD_PARAM;
   }

   uint32 *fp_arr = TYPED_ARRAY_MALLOC(
      hid, fp_arr, num_trees * num_values * num_fingerprints);
   if (fp_arr == NULL) {
      return STATUS_NO_MEMORY;
   }
   auto_writable_buffer keywb = NULL_WRITABLE_BUFFER(hid);
   writable_buffer_resize(&keywb, key_size);
   writable_buffer_memset(&keywb, 0);
   uint64 *keybuf = writable_buffer_data(&keywb);
   key     target = key_create(TRUE, key_size, keybuf);
   for (uint64 k = 0; k < num_trees; k++) {
      for (uint64 i = 0; i < num_values * num_fingerprints; i++) {
         uint64 idx  = k * num_values * num_fingerprints + i;
         *keybuf     = idx;
         fp_arr[idx] = data_key_hash(cfg->data_cfg, target, cfg->seed);
      }
   }

   uint64          start_time = platform_get_timestamp();
   routing_filter *filter     = TYPED_ARRAY_ZALLOC(hid, filter, num_trees);
   for (uint64 k = 0; k < num_trees; k++) {
      for (uint64 i = 0; i < num_values; i++) {
         routing_filter new_filter = {0};
         uint64         fp_start =
            k * num_fingerprints * num_values + i * num_fingerprints;
         platform_status rc = routing_filter_add(cc,
                                                 cfg,
                                                 &filter[k],
                                                 &new_filter,
                                                 &fp_arr[fp_start],
                                                 num_fingerprints,
                                                 i);
         if (!SUCCESS(rc)) {
            goto out;
         }
         routing_filter_dec_ref(cc, &filter[k]);
         filter[k] = new_filter;
      }
   }
   platform_default_log("filter insert time per key %lu\n",
                        platform_timestamp_elapsed(start_time)
                           / (num_fingerprints * num_values * num_trees));

   start_time = platform_get_timestamp();
   for (uint64 k = 0; k < num_trees; k++) {
      for (uint64 i = 0; i < num_values * num_fingerprints; i++) {
         *keybuf = k * num_values * num_fingerprints + i;
         uint64 found_values;
         rc = routing_filter_lookup(cc, cfg, &filter[k], target, &found_values);
         platform_assert_status_ok(rc);
         if (!routing_filter_is_value_found(found_values, i / num_fingerprints))
         {
            platform_default_log(
               "key-value pair (%lu, %lu) not found in filter %lu (%lu)\n",
               k * num_values * num_fingerprints + i,
               i / num_fingerprints,
               k,
               found_values);

            routing_filter_lookup(cc, cfg, &filter[k], target, &found_values);
            platform_assert(0);
            rc = STATUS_NOT_FOUND;
            goto out;
         }
      }
   }
   platform_default_log("filter positive lookup time per key %lu\n",
                        platform_timestamp_elapsed(start_time)
                           / (num_fingerprints * num_trees * num_values));

   start_time             = platform_get_timestamp();
   uint64 unused_key      = num_values * num_fingerprints * num_trees;
   uint64 false_positives = 0;
   for (uint64 k = 0; k < num_trees; k++) {
      for (uint64 i = 0; i < num_values * num_fingerprints; i++) {
         *keybuf = k * num_values * num_fingerprints + i + unused_key;
         uint64 found_values;
         rc = routing_filter_lookup(cc, cfg, &filter[k], target, &found_values);
         platform_assert_status_ok(rc);
         if (found_values) {
            false_positives++;
         }
      }
   }

   platform_default_log("filter negative lookup time per key %lu\n",
                        platform_timestamp_elapsed(start_time)
                           / (num_fingerprints * num_trees * num_values));
   fraction false_positive_rate =
      init_fraction(false_positives, num_fingerprints * num_trees * num_values);
   platform_default_log("filter_basic_test: false positive rate " FRACTION_FMT(
                           1, 4) " for %lu trees\n",
                        FRACTION_ARGS(false_positive_rate),
                        num_trees);

   cache_print_stats(Platform_default_log_handle, cc);

out:
   for (uint64 i = 0; i < num_trees; i++) {
      routing_filter_dec_ref(cc, &filter[i]);
   }
   if (fp_arr) {
      platform_free(hid, fp_arr);
   }
   platform_free(hid, filter);
   return rc;
}

static void
usage(const char *argv0)
{
   platform_error_log("Usage:\n"
                      "\t%s\n"
                      "\t%s --perf\n",
                      argv0,
                      argv0);
   config_usage();
}

int
filter_test(int argc, char *argv[])
{
   int                    r;
   system_config          system_cfg;
   rc_allocator           al;
   clockcache            *cc;
   int                    config_argc;
   char                 **config_argv;
   bool32                 run_perf_test;
   platform_status        rc;
   uint64                 seed;
   test_message_generator gen;

   platform_register_thread();

   if (argc > 1 && strncmp(argv[1], "--perf", sizeof("--perf")) == 0) {
      run_perf_test = TRUE;
      config_argc   = argc - 2;
      config_argv   = argv + 2;
   } else {
      run_perf_test = FALSE;
      config_argc   = argc - 1;
      config_argv   = argv + 1;
   }

   bool use_shmem = config_parse_use_shmem(config_argc, config_argv);

   // Create a heap for io, allocator, cache and splinter
   platform_heap_id hid = NULL;
   rc                   = platform_heap_create(
      platform_get_module_id(), 512 * MiB, use_shmem, &hid);
   platform_assert_status_ok(rc);

   uint64               num_memtable_bg_threads_unused = 0;
   uint64               num_normal_bg_threads_unused   = 0;
   test_workload_config workload_cfg;

   rc = test_parse_args(&system_cfg,
                        &workload_cfg,
                        &seed,
                        &gen,
                        &num_memtable_bg_threads_unused,
                        &num_normal_bg_threads_unused,
                        config_argc,
                        config_argv);
   if (!SUCCESS(rc)) {
      platform_error_log("filter_test: failed to parse config: %s\n",
                         platform_status_to_string(rc));
      //
      // Provided arguments but set things up incorrectly.
      // Print usage so client can fix commandline.
      usage(argv[0]);
      r = -1;
      goto cleanup;
   }

   io_handle *io = io_handle_create(&system_cfg.io_cfg, hid);
   if (io == NULL) {
      platform_error_log("Failed to create IO handle\n");
      rc = STATUS_NO_MEMORY;
      r  = -1;
      goto cleanup;
   }

   task_system ts;
   rc = task_system_init(&ts, hid, &system_cfg.task_cfg);
   platform_assert_status_ok(rc);

   rc = rc_allocator_init(
      &al, &system_cfg.allocator_cfg, io, hid, platform_get_module_id());
   platform_assert_status_ok(rc);

   cc = TYPED_MALLOC(hid, cc);
   platform_assert(cc);
   rc = clockcache_init(cc,
                        &system_cfg.cache_cfg,
                        io,
                        (allocator *)&al,
                        "test",
                        hid,
                        platform_get_module_id());
   platform_assert_status_ok(rc);

   uint64 rflimit = routing_filter_max_fingerprints(
      (cache_config *)&system_cfg.cache_cfg, &system_cfg.filter_cfg);

   if (run_perf_test) {
      rc = test_filter_perf((cache *)cc,
                            &system_cfg.filter_cfg,
                            hid,
                            workload_cfg.key_size,
                            rflimit / system_cfg.trunk_node_cfg.target_fanout,
                            system_cfg.trunk_node_cfg.target_fanout,
                            100);
      platform_assert(SUCCESS(rc));
   } else {
      rc = test_filter_index_expansion_unique_count(
         (cache *)cc, &system_cfg.filter_cfg, hid);
      platform_assert(SUCCESS(rc));
      rc = test_filter_mixed_fingerprint_sizes(
         (cache *)cc, &system_cfg.filter_cfg, hid);
      platform_assert(SUCCESS(rc));
      rc = test_filter_query_saved_seeds((cache *)cc, &system_cfg.filter_cfg);
      platform_assert(SUCCESS(rc));
      rc = test_filter_arithmetic_limits((cache *)cc, &system_cfg.filter_cfg);
      platform_assert(SUCCESS(rc));
      rc = test_filter_malicious_metadata(
         (cache *)cc, &system_cfg.filter_cfg, hid);
      platform_assert(SUCCESS(rc));
      rc = test_filter_basic((cache *)cc,
                             &system_cfg.filter_cfg,
                             hid,
                             workload_cfg.key_size,
                             rflimit / system_cfg.trunk_node_cfg.target_fanout,
                             system_cfg.trunk_node_cfg.target_fanout);
      platform_assert(SUCCESS(rc));
      rc = test_filter_basic((cache *)cc,
                             &system_cfg.filter_cfg,
                             hid,
                             workload_cfg.key_size,
                             100,
                             system_cfg.trunk_node_cfg.target_fanout);
      platform_assert(SUCCESS(rc));
      rc = test_filter_basic((cache *)cc,
                             &system_cfg.filter_cfg,
                             hid,
                             workload_cfg.key_size,
                             1,
                             system_cfg.trunk_node_cfg.target_fanout);
      platform_assert(SUCCESS(rc));
      rc = test_filter_basic((cache *)cc,
                             &system_cfg.filter_cfg,
                             hid,
                             workload_cfg.key_size,
                             1,
                             2 * system_cfg.trunk_node_cfg.target_fanout);
      platform_assert(SUCCESS(rc));
   }

   io_wait_all(io);
   clockcache_deinit(cc);
   platform_free(hid, cc);
   rc_allocator_deinit(&al);
   task_system_deinit(&ts);
   io_handle_destroy(io);
   r = 0;
cleanup:
   platform_heap_destroy(&hid);
   platform_deregister_thread();
   return r;
}
