// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * splinterdb_cache.c --
 *
 *     The caches which applications create for several databases, and the disks
 *     of databases.
 */

#include "splinterdb_cache.h"
#include "platform_heap.h"
#include "platform_log.h"
#include "platform_threads.h"
#include "platform_typed_alloc.h"
#include "platform_units.h"
#include <errno.h>
#include "poison.h"

struct splinterdb_cache {
   clockcache_config cfg;
   clockcache        clock;
   platform_heap_id  heap_id; // has nothing but this and the disks
   // Only the threads of one process change the list, because after a fork,
   // nobody can mount a disk, and the disks stay in the list.
   platform_spinlock disks_lock;
   splinterdb_disk  *disks;
   // How many databases this process has open. Each process has its own copy
   // at this address.
   uint64 *num_databases;
};

/* Room for the handles of more disks than a process can have open by default */
#define SPLINTERDB_CACHE_HEAP_SIZE (512 * MiB)

platform_status
splinterdb_disk_open(splinterdb_disk **disk_out,
                     const io_config  *io_cfg,
                     splinterdb_cache *cache,
                     platform_heap_id  hid)
{
   if (cache != NULL) {
      hid = cache->heap_id;
   }
   splinterdb_disk *disk = TYPED_ZALLOC(hid, disk);
   if (disk == NULL) {
      return STATUS_NO_MEMORY;
   }
   disk->io_cfg  = *io_cfg;
   disk->heap_id = hid;
   disk->io      = io_handle_create(&disk->io_cfg, hid);
   if (disk->io == NULL) {
      platform_error_log("Failed to create IO handle\n");
      platform_free(hid, disk);
      return STATUS_NO_MEMORY;
   }

   /*
    * If a process ends without closing the database, its dirty pages stay in
    * the cache, and the others write them back at some time. If somebody had
    * opened the database again, that would damage it.
    */
   bool32 must_lock   = cache != NULL && splinterdb_cache_is_shareable(cache);
   platform_status rc = io_handle_try_lock(disk->io);
   if (rc.r == EBUSY || (must_lock && !SUCCESS(rc))) {
      platform_error_log("Cannot lock '%s': %s. Another process may still have "
                         "pages of this database in its cache.\n",
                         disk->io_cfg.filename,
                         platform_status_to_string(rc));
      io_handle_destroy(disk->io);
      platform_free(hid, disk);
      return rc;
   }
   if (!must_lock && SUCCESS(rc)) {
      io_handle_unlock(disk->io);
   }
   *disk_out = disk;
   return STATUS_OK;
}

void
splinterdb_disk_close(splinterdb_disk *disk)
{
   splinterdb_cache *cache = disk->cache;
   if (cache != NULL) {
      if (clockcache_was_forked(&cache->clock)) {
         // Each process has the file open. It needs the handle to close that
         // when it destroys the cache.
         return;
      }
      platform_spin_lock(&cache->disks_lock);
      splinterdb_disk **link = &cache->disks;
      while (*link != disk) {
         link = &(*link)->next;
      }
      *link = disk->next;
      platform_spin_unlock(&cache->disks_lock);
   }
   io_handle_destroy(disk->io);
   platform_free(disk->heap_id, disk);
}

platform_status
splinterdb_cache_mount(splinterdb_cache *cache,
                       splinterdb_disk  *disk,
                       allocator        *al,
                       uint64            max_pinned_bytes)
{
   platform_status rc = clockcache_mount(
      &disk->handle, &cache->clock, disk->io, al, max_pinned_bytes);
   if (!SUCCESS(rc)) {
      return rc;
   }
   platform_spin_lock(&cache->disks_lock);
   disk->cache  = cache;
   disk->next   = cache->disks;
   cache->disks = disk;
   platform_spin_unlock(&cache->disks_lock);
   return STATUS_OK;
}

void
splinterdb_cache_unmount(splinterdb_disk *disk)
{
   clockcache_unmount(&disk->handle);
   if (splinterdb_cache_is_shareable(disk->cache)) {
      // Nobody writes to the file any more.
      io_handle_unlock(disk->io);
   }
}

const clockcache_config *
splinterdb_cache_get_config(const splinterdb_cache *cache)
{
   return &cache->cfg;
}

bool32
splinterdb_cache_is_shareable(const splinterdb_cache *cache)
{
   return cache->heap_id != PROCESS_PRIVATE_HEAP_ID;
}

void
splinterdb_cache_add_database(splinterdb_cache *cache)
{
   __atomic_add_fetch(cache->num_databases, 1, __ATOMIC_RELAXED);
}

void
splinterdb_cache_remove_database(splinterdb_cache *cache)
{
   __atomic_sub_fetch(cache->num_databases, 1, __ATOMIC_RELEASE);
}

/*
 * Checks the configuration, and sets the defaults.
 */
static platform_status
splinterdb_cache_init_config(const splinterdb_cache_config *public_cfg,
                             clockcache_config             *cfg)
{
   const char *logfile = public_cfg->cache_logfile;
   if (logfile != NULL && memchr(logfile, '\0', MAX_STRING_LENGTH) == NULL) {
      platform_error_log("Cache logfile must be shorter than %u bytes.\n",
                         MAX_STRING_LENGTH);
      return STATUS_BAD_PARAM;
   }

   uint64 page_size =
      public_cfg->page_size ? public_cfg->page_size : IO_DEFAULT_PAGE_SIZE;
   uint64 extent_size = public_cfg->extent_size ? public_cfg->extent_size
                                                : IO_DEFAULT_EXTENT_SIZE;
   // No disk could have other sizes than these.
   io_config io_cfg;
   io_config_init(&io_cfg, page_size, extent_size, 0, 0, 0, "");
   platform_status rc = io_config_valid(&io_cfg);
   if (!SUCCESS(rc)) {
      return rc;
   }
   rc = clockcache_check_capacity(public_cfg->cache_size, page_size);
   if (!SUCCESS(rc)) {
      return rc;
   }

   clockcache_config_init(cfg,
                          page_size,
                          extent_size,
                          public_cfg->cache_size,
                          logfile,
                          public_cfg->use_stats);
   return STATUS_OK;
}

MIGHT_WAIT int
splinterdb_cache_create(const splinterdb_cache_config *cfg,      // IN
                        splinterdb_cache             **cache_out // OUT
)
{
   platform_status rc = platform_ensure_thread_registered();
   if (!SUCCESS(rc)) {
      return rc.r;
   }
   clockcache_config clock_cfg;
   rc = splinterdb_cache_init_config(cfg, &clock_cfg);
   if (!SUCCESS(rc)) {
      return rc.r;
   }

   // A forked child could not use a cache in private memory.
   if (!cfg->use_shmem) {
      platform_forbid_fork();
   }

   platform_heap_id heap_id;
   rc = platform_heap_create(platform_get_module_id(),
                             SPLINTERDB_CACHE_HEAP_SIZE,
                             cfg->use_shmem,
                             &heap_id);
   if (!SUCCESS(rc)) {
      platform_error_log("Failed to create shared memory for a cache: %s\n",
                         platform_status_to_string(rc));
      goto allow_fork;
   }

   splinterdb_cache *cache = TYPED_ZALLOC(heap_id, cache);
   if (cache == NULL) {
      rc = STATUS_NO_MEMORY;
      goto destroy_heap;
   }
   cache->cfg     = clock_cfg;
   cache->heap_id = heap_id;
   cache->num_databases =
      TYPED_ZALLOC(PROCESS_PRIVATE_HEAP_ID, cache->num_databases);
   if (cache->num_databases == NULL) {
      rc = STATUS_NO_MEMORY;
      goto free_cache;
   }
   rc = platform_spinlock_init(&cache->disks_lock);
   if (!SUCCESS(rc)) {
      goto free_num_databases;
   }
   rc = clockcache_init(&cache->clock,
                        &cache->cfg,
                        "splinterdb",
                        heap_id,
                        platform_get_module_id());
   if (!SUCCESS(rc)) {
      platform_error_log("Failed to initialize a cache: %s\n",
                         platform_status_to_string(rc));
      goto destroy_lock;
   }
   *cache_out = cache;
   return 0;

destroy_lock:
   platform_spinlock_destroy(&cache->disks_lock);
free_num_databases:
   platform_free(PROCESS_PRIVATE_HEAP_ID, cache->num_databases);
free_cache:
   platform_free(heap_id, cache);
destroy_heap:
   platform_heap_destroy(&heap_id);
allow_fork:
   if (!cfg->use_shmem) {
      platform_allow_fork();
   }
   return rc.r;
}

MIGHT_WAIT int
splinterdb_cache_destroy(splinterdb_cache **cache_in) // IN
{
   splinterdb_cache *cache = *cache_in;
   platform_assert(cache != NULL);
   platform_status rc = platform_ensure_thread_registered();
   if (!SUCCESS(rc)) {
      return rc.r;
   }
   if (__atomic_load_n(cache->num_databases, __ATOMIC_ACQUIRE) != 0) {
      return EBUSY;
   }

   platform_heap_id heap_id = cache->heap_id;
   if (clockcache_was_forked(&cache->clock)) {
      // Other processes may go on using the cache. When the last one has
      // unmapped the memory, or ended, the OS frees it.
      for (splinterdb_disk *disk = cache->disks; disk != NULL;
           disk                  = disk->next)
      {
         io_handle_detach(disk->io);
      }
      clockcache_detach(&cache->clock);
      uint64 *num_databases = cache->num_databases; // others need the pointer
      platform_free(PROCESS_PRIVATE_HEAP_ID, num_databases);
      platform_heap_detach(&heap_id);
   } else {
      platform_assert(cache->disks == NULL);
      clockcache_deinit(&cache->clock);
      platform_spinlock_destroy(&cache->disks_lock);
      platform_free(PROCESS_PRIVATE_HEAP_ID, cache->num_databases);
      platform_free(heap_id, cache);
      if (heap_id == PROCESS_PRIVATE_HEAP_ID) {
         platform_allow_fork();
      } else {
         platform_heap_destroy(&heap_id);
      }
   }
   *cache_in = NULL;
   return 0;
}
