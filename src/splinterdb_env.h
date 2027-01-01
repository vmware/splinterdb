// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * splinterdb_env.h --
 *
 *     Environments, which have the cache and the memory of databases, and the
 *     disks of the databases in them.
 */

#pragma once

#include "splinterdb/splinterdb.h"
#include "clockcache.h"

/*
 * What is behind a splinterdb_env. All processes which share the environment
 * have the same one.
 */
typedef struct splinterdb_env_state splinterdb_env_state;

/*
 * The file or device of an open database.
 *
 * If processes share the environment, each of them can have to write back pages
 * of the disk for as long as it has the environment. At that time, it may
 * already have closed the database.
 */
typedef struct splinterdb_disk {
   clockcache_disk         handle;
   io_config               io_cfg;
   io_handle              *io;
   splinterdb_env_state   *env;
   bool32                  was_mounted;
   struct splinterdb_disk *next; // in the list of mounted disks
} splinterdb_disk;

/*
 * Count the databases which this process has open in the environment. It cannot
 * deinitialize that before it has closed them.
 *
 * splinterdb_env_add_database() returns STATUS_BAD_PARAM if env has not been
 * initialized, or if somebody has moved it.
 */
platform_status
splinterdb_env_add_database(splinterdb_env        *env,
                            splinterdb_env_state **state); // OUT

void
splinterdb_env_remove_database(splinterdb_env *env);

/* All memory of the databases comes from here. */
platform_heap_id
splinterdb_env_get_heap_id(const splinterdb_env_state *env);

cache_config *
splinterdb_env_get_cache_config(splinterdb_env_state *env);

const splinterdb_env_config *
splinterdb_env_state_get_config(const splinterdb_env_state *env);

/*
 * Opens the file.
 *
 * Returns EBUSY if a process which has lost the database may still write to it.
 * To prevent that, the file is locked while it is mounted in an environment
 * which processes can share.
 */
MIGHT_WAIT platform_status
splinterdb_disk_open(splinterdb_disk     **disk,
                     const io_config      *io_cfg,
                     splinterdb_env_state *env);

/* The disk must not be mounted any more. */
MIGHT_WAIT void
splinterdb_disk_close(splinterdb_disk *disk);

/* See clockcache_mount() and clockcache_unmount(). */
MIGHT_SPIN platform_status
splinterdb_disk_mount(splinterdb_disk *disk,
                      allocator       *al,
                      uint64           max_pinned_bytes,
                      bool32           use_stats);

MIGHT_WAIT void
splinterdb_disk_unmount(splinterdb_disk *disk);
