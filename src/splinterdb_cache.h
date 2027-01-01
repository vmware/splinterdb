// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * splinterdb_cache.h --
 *
 *     The caches which applications create for several databases, and the disks
 *     of databases.
 */

#pragma once

#include "splinterdb/splinterdb.h"
#include "clockcache.h"

/*
 * The file or device of an open database.
 *
 * It is in the same heap as the cache in which it is mounted. If processes
 * share that, each of them can have to write back pages of the disk for as long
 * as it has the cache. At that time, it may already have closed the database,
 * and unmapped the memory of that.
 */
typedef struct splinterdb_disk {
   clockcache_disk         handle;
   io_config               io_cfg;
   io_handle              *io;
   platform_heap_id        heap_id;
   splinterdb_cache       *cache; // the one in whose list it is, or NULL
   struct splinterdb_disk *next;
} splinterdb_disk;

/*
 * Opens the file. cache is NULL if the database will get a cache of its own,
 * and then that will be in the heap hid.
 *
 * Returns EBUSY if a process which has lost the database may still write to it.
 * To prevent that, the file is locked while it is mounted in a cache which
 * several processes can share.
 */
MIGHT_WAIT platform_status
splinterdb_disk_open(splinterdb_disk **disk,
                     const io_config  *io_cfg,
                     splinterdb_cache *cache,
                     platform_heap_id  hid);

/* The disk must not be mounted any more. */
MIGHT_WAIT void
splinterdb_disk_close(splinterdb_disk *disk);

/* See clockcache_mount() and clockcache_unmount(). */
MIGHT_SPIN platform_status
splinterdb_cache_mount(splinterdb_cache *cache,
                       splinterdb_disk  *disk,
                       allocator        *al,
                       uint64            max_pinned_bytes);

MIGHT_WAIT void
splinterdb_cache_unmount(splinterdb_disk *disk);

const clockcache_config *
splinterdb_cache_get_config(const splinterdb_cache *cache);

/* Whether the cache is in shared memory, so that processes can share it. */
bool32
splinterdb_cache_is_shareable(const splinterdb_cache *cache);

/*
 * Count the databases which this process has open in the cache. It cannot
 * destroy the cache before it has closed them.
 */
void
splinterdb_cache_add_database(splinterdb_cache *cache);

void
splinterdb_cache_remove_database(splinterdb_cache *cache);
