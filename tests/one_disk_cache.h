// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * one_disk_cache.h --
 *
 *     A cache for the pages of a single disk. Most tests need no more.
 */

#pragma once

#include "clockcache.h"
#include "clockcache_map.h"

typedef struct one_disk_cache {
   clockcache_disk disk; // must be first, so that tests can cast this to cache
   clockcache      clock;
} one_disk_cache;

MIGHT_WAIT static inline platform_status
one_disk_cache_init(one_disk_cache    *odc,  // OUT
                    clockcache_config *cfg,  // IN
                    io_handle         *io,   // IN
                    allocator         *al,   // IN
                    char              *name, // IN
                    platform_heap_id   hid,  // IN
                    platform_module_id mid)  // IN
{
   platform_status rc = clockcache_init(&odc->clock, cfg, name, hid, mid);
   if (!SUCCESS(rc)) {
      return rc;
   }
   rc = clockcache_mount(&odc->disk, &odc->clock, io, al, 0, FALSE);
   if (!SUCCESS(rc)) {
      clockcache_deinit(&odc->clock);
   }
   return rc;
}

MIGHT_WAIT static inline void
one_disk_cache_deinit(one_disk_cache *odc) // IN
{
   // If the test still has references to pages, unmounting waits forever. This
   // says which page it is.
   cache_assert_free(&odc->disk.super);
   clockcache_unmount(&odc->disk);
   clockcache_deinit(&odc->clock);
}

/* The number of the entry which holds a page of the disk, or UINT32_MAX */
static inline uint32
test_find_entry(const clockcache_disk *disk, uint64 addr)
{
   return clockcache_map_lookup(&disk->cc->map,
                                disk->key_base | (addr / CACHE_KEY_UNIT));
}
