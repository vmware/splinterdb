// Copyright 2027 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * splinterdb_env.c --
 *
 *     Environments, which have the cache and the memory of databases, and the
 *     disks of the databases in them.
 */

#include "splinterdb_env.h"
#include "platform_heap.h"
#include "platform_log.h"
#include "platform_threads.h"
#include "platform_typed_alloc.h"
#include "platform_units.h"
#include <errno.h>
#include "poison.h"

#define SPLINTERDB_ENV_DEFAULT_SHMEM_SIZE (512 * MiB)

struct splinterdb_env_state {
   splinterdb_env_config cfg; // with the defaults
   clockcache_config     cache_cfg;
   clockcache            cache;
   platform_heap_id      heap_id; // has this, and all that the databases need
   // Only the threads of one process change the list, because after a fork,
   // nobody can mount a disk, and the disks stay in the list.
   platform_spinlock disks_lock;
   splinterdb_disk  *disks;
};

/*
 * What is in a splinterdb_env. Each process has its own copy at the same
 * address, so that it has its own count.
 */
typedef struct env_handle {
   const splinterdb_env *self; // tells whether somebody has moved this
   splinterdb_env_state *state;
   uint64                num_databases; // which this process has open
} env_handle;

_Static_assert(sizeof(env_handle) <= sizeof(splinterdb_env),
               "env_handle must fit into splinterdb_env");

_Static_assert(__alignof__(env_handle) <= __alignof__(splinterdb_env),
               "splinterdb_env must be aligned for env_handle");

/* Returns NULL if the environment has not been initialized or was moved. */
static env_handle *
env_get_handle(const splinterdb_env *env)
{
   env_handle *handle = (env_handle *)env;
   if (handle == NULL || handle->self != env || handle->state == NULL) {
      platform_error_log("The splinterdb_env has not been initialized, or it "
                         "was moved after that.\n");
      return NULL;
   }
   return handle;
}

/* Whether the environment is in shared memory, so that processes share it. */
static bool32
env_is_shareable(const splinterdb_env_state *env)
{
   return env->heap_id != PROCESS_PRIVATE_HEAP_ID;
}

platform_status
splinterdb_env_add_database(splinterdb_env *env, splinterdb_env_state **state)
{
   env_handle *handle = env_get_handle(env);
   if (handle == NULL) {
      return STATUS_BAD_PARAM;
   }
   __atomic_add_fetch(&handle->num_databases, 1, __ATOMIC_RELAXED);
   *state = handle->state;
   return STATUS_OK;
}

void
splinterdb_env_remove_database(splinterdb_env *env)
{
   env_handle *handle = env_get_handle(env);
   platform_assert(handle != NULL);
   __atomic_sub_fetch(&handle->num_databases, 1, __ATOMIC_RELEASE);
}

platform_heap_id
splinterdb_env_get_heap_id(const splinterdb_env_state *env)
{
   return env->heap_id;
}

cache_config *
splinterdb_env_get_cache_config(splinterdb_env_state *env)
{
   return &env->cache_cfg.super;
}

const splinterdb_env_config *
splinterdb_env_state_get_config(const splinterdb_env_state *env)
{
   return &env->cfg;
}

platform_status
splinterdb_disk_open(splinterdb_disk     **disk_out,
                     const io_config      *io_cfg,
                     splinterdb_env_state *env)
{
   splinterdb_disk *disk = TYPED_ZALLOC(env->heap_id, disk);
   if (disk == NULL) {
      return STATUS_NO_MEMORY;
   }
   disk->env    = env;
   disk->io_cfg = *io_cfg;
   disk->io     = io_handle_create(&disk->io_cfg, env->heap_id);
   if (disk->io == NULL) {
      platform_error_log("Failed to create IO handle\n");
      platform_free(env->heap_id, disk);
      return STATUS_NO_MEMORY;
   }

   /*
    * If a process ends without closing the database, its dirty pages stay in
    * the cache, and the others write them back at some time. If somebody had
    * opened the database again, that would damage it.
    */
   bool32          must_lock = env_is_shareable(env);
   platform_status rc        = io_handle_try_lock(disk->io);
   if (rc.r == EBUSY || (must_lock && !SUCCESS(rc))) {
      platform_error_log("Cannot lock '%s': %s. Another process may still have "
                         "pages of this database in its cache.\n",
                         disk->io_cfg.filename,
                         platform_status_to_string(rc));
      io_handle_destroy(disk->io);
      platform_free(env->heap_id, disk);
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
   splinterdb_env_state *env = disk->env;
   if (disk->was_mounted) {
      if (clockcache_was_forked(&env->cache)) {
         // Each process has the file open. It needs the handle to close that
         // when it deinitializes the environment.
         return;
      }
      platform_spin_lock(&env->disks_lock);
      splinterdb_disk **link = &env->disks;
      while (*link != disk) {
         link = &(*link)->next;
      }
      *link = disk->next;
      platform_spin_unlock(&env->disks_lock);
   }
   io_handle_destroy(disk->io);
   platform_free(env->heap_id, disk);
}

platform_status
splinterdb_disk_mount(splinterdb_disk *disk,
                      allocator       *al,
                      uint64           max_pinned_bytes,
                      bool32           use_stats)
{
   splinterdb_env_state *env = disk->env;
   platform_status       rc  = clockcache_mount(
      &disk->handle, &env->cache, disk->io, al, max_pinned_bytes, use_stats);
   if (!SUCCESS(rc)) {
      return rc;
   }
   platform_spin_lock(&env->disks_lock);
   disk->was_mounted = TRUE;
   disk->next        = env->disks;
   env->disks        = disk;
   platform_spin_unlock(&env->disks_lock);
   return STATUS_OK;
}

void
splinterdb_disk_unmount(splinterdb_disk *disk)
{
   clockcache_unmount(&disk->handle);
   if (env_is_shareable(disk->env)) {
      // Nobody writes to the file any more.
      io_handle_unlock(disk->io);
   }
}

/*
 * Sets the defaults, and checks the configuration.
 */
static platform_status
env_init_config(splinterdb_env_config *cfg,      // IN/OUT
                clockcache_config     *cache_cfg // OUT
)
{
   if (cfg->page_size == 0) {
      cfg->page_size = IO_DEFAULT_PAGE_SIZE;
   }
   if (cfg->extent_size == 0) {
      cfg->extent_size = IO_DEFAULT_EXTENT_SIZE;
   }
   if (cfg->use_shmem && cfg->shmem_size == 0) {
      cfg->shmem_size = SPLINTERDB_ENV_DEFAULT_SHMEM_SIZE;
   }

   if (!cfg->use_shmem && cfg->shmem_size != 0) {
      platform_error_log("shmem_size is set, but use_shmem is not.\n");
      return STATUS_BAD_PARAM;
   }
   // No disk could have other sizes than these.
   io_config io_cfg;
   io_config_init(&io_cfg, cfg->page_size, cfg->extent_size, 0, 0, 0, "");
   platform_status rc = io_config_valid(&io_cfg);
   if (!SUCCESS(rc)) {
      return rc;
   }
   rc = clockcache_check_capacity(cfg->cache_size, cfg->page_size);
   if (!SUCCESS(rc)) {
      return rc;
   }

   clockcache_config_init(
      cache_cfg, cfg->page_size, cfg->extent_size, cfg->cache_size, NULL);
   return STATUS_OK;
}

MIGHT_WAIT int
splinterdb_env_init(splinterdb_env              *env,       // OUT
                    const splinterdb_env_config *public_cfg // IN
)
{
   ZERO_CONTENTS(env);
   platform_status rc = platform_ensure_thread_registered();
   if (!SUCCESS(rc)) {
      return rc.r;
   }
   splinterdb_env_config cfg = *public_cfg;
   clockcache_config     cache_cfg;
   rc = env_init_config(&cfg, &cache_cfg);
   if (!SUCCESS(rc)) {
      return rc.r;
   }

   // A forked child could not use an environment in private memory.
   if (!cfg.use_shmem) {
      platform_forbid_fork();
   }

   platform_heap_id heap_id;
   rc = platform_heap_create(
      platform_get_module_id(), cfg.shmem_size, cfg.use_shmem, &heap_id);
   if (!SUCCESS(rc)) {
      platform_error_log("Failed to create %lu bytes of shared memory: %s\n",
                         cfg.shmem_size,
                         platform_status_to_string(rc));
      goto allow_fork;
   }

   splinterdb_env_state *state = TYPED_ZALLOC(heap_id, state);
   if (state == NULL) {
      rc = STATUS_NO_MEMORY;
      goto destroy_heap;
   }
   state->cfg       = cfg;
   state->cache_cfg = cache_cfg;
   state->heap_id   = heap_id;
   rc               = platform_spinlock_init(&state->disks_lock);
   if (!SUCCESS(rc)) {
      goto free_state;
   }
   rc = clockcache_init(&state->cache,
                        &state->cache_cfg,
                        "splinterdb",
                        heap_id,
                        platform_get_module_id());
   if (!SUCCESS(rc)) {
      platform_error_log("Failed to initialize a cache: %s\n",
                         platform_status_to_string(rc));
      goto destroy_lock;
   }

   env_handle *handle = (env_handle *)env;
   handle->self       = env;
   handle->state      = state;
   return 0;

destroy_lock:
   platform_spinlock_destroy(&state->disks_lock);
free_state:
   platform_free(heap_id, state);
destroy_heap:
   if (cfg.use_shmem && STATUS_IS_EQ(rc, STATUS_NO_MEMORY)) {
      platform_error_log("shmem_size=%lu is too small for a cache of %lu "
                         "bytes.\n",
                         cfg.shmem_size,
                         cfg.cache_size);
   }
   platform_heap_destroy(&heap_id);
allow_fork:
   if (!cfg.use_shmem) {
      platform_allow_fork();
   }
   return rc.r;
}

MIGHT_WAIT int
splinterdb_env_deinit(splinterdb_env *env) // IN
{
   platform_status rc = platform_ensure_thread_registered();
   if (!SUCCESS(rc)) {
      return rc.r;
   }
   env_handle *handle = env_get_handle(env);
   if (handle == NULL) {
      return EINVAL;
   }
   if (__atomic_load_n(&handle->num_databases, __ATOMIC_ACQUIRE) != 0) {
      return EBUSY;
   }

   splinterdb_env_state *state   = handle->state;
   platform_heap_id      heap_id = state->heap_id;
   if (clockcache_was_forked(&state->cache)) {
      // Other processes may go on using it. When the last one has unmapped the
      // memory, or ended, the OS frees it.
      for (splinterdb_disk *disk = state->disks; disk != NULL;
           disk                  = disk->next)
      {
         io_handle_detach(disk->io);
      }
      clockcache_detach(&state->cache);
      platform_heap_detach(&heap_id);
   } else {
      platform_assert(state->disks == NULL);
      clockcache_deinit(&state->cache);
      platform_spinlock_destroy(&state->disks_lock);
      platform_free(heap_id, state);
      if (heap_id == PROCESS_PRIVATE_HEAP_ID) {
         platform_allow_fork();
      } else {
         platform_heap_destroy(&heap_id);
      }
   }
   ZERO_CONTENTS(env);
   return 0;
}

const splinterdb_env_config *
splinterdb_env_get_config(const splinterdb_env *env)
{
   env_handle *handle = env_get_handle(env);
   platform_assert(handle != NULL);
   return &handle->state->cfg;
}
