// Copyright 2021-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 *-----------------------------------------------------------------------------
 * splinterdb.c --
 *
 *     Implementation of SplinterDB's public API
 *
 *     The user must provide a data_config that encodes values into messages.
 *     A simple default data_config is available in default_data_config.h
 *
 *-----------------------------------------------------------------------------
 */

#include "splinterdb/splinterdb.h"
#include "clockcache.h"
#include "mini_blob.h"
#include "data_internal.h"
#include "rc_allocator.h"
#include "superblock.h"
#include "core.h"
#include "lookup_result.h"
#include "notification.h"
#include "shard_log.h"
#include "splinterdb_cache.h"
#include "splinterdb_tests_private.h"
#include "task.h"
#include "platform_typed_alloc.h"
#include "platform_assert.h"
#include "wait.h"
#include "platform_units.h"
#include "platform_sharers.h"
#include "platform_threads.h"
#include "poison.h"
#include "batch_rwlock.h"

const char *BUILD_VERSION = "splinterdb_build_version " GIT_VERSION;

// Function prototypes

MIGHT_WAIT static void
splinterdb_close_print_stats(splinterdb *kvs);

const char *
splinterdb_get_version()
{
   return BUILD_VERSION;
}

typedef struct splinterdb_blob splinterdb_blob;

typedef struct splinterdb {
   splinterdb_config  effective_cfg;
   task_system        task_sys;
   io_config          io_cfg;
   splinterdb_disk   *disk;
   allocator_config   allocator_cfg;
   rc_allocator       allocator_handle;
   clockcache_config  cache_cfg;
   clockcache         own_cache; // unless it shares one
   splinterdb_cache  *shared_cache;
   shard_log_config   log_cfg;
   task_system_config task_cfg;
   allocator_root_id  trunk_id;
   routing_config     filter_cfg;
   btree_config       btree_cfg;
   trunk_config       trunk_node_cfg;
   core_config        trunk_cfg;
   core_handle        spl;
   platform_heap_id   heap_id;
   data_config       *data_cfg;
   bool               we_created_heap;
   batch_rwlock       stats_lock;
   splinterdb_blob   *blobs;
   platform_sharers   sharers; // unless it is in private memory
} splinterdb;

struct splinterdb_blob {
   splinterdb      *owner;
   uint64           creator; // the number of the process that must release it
   uint64           meta_head;
   slice            descriptor;
   splinterdb_blob *next;
   splinterdb_blob *prev;
   char             bytes[];
};

#define SPLINTERDB_STATS_LOCK_IDX     0
#define SPLINTERDB_BLOB_LIST_LOCK_IDX 1

MIGHT_WAIT static void
splinterdb_blob_list_lock(splinterdb *kvs)
{
   batch_rwlock_get(&kvs->stats_lock, SPLINTERDB_BLOB_LIST_LOCK_IDX);
   batch_rwlock_claim_loop(&kvs->stats_lock, SPLINTERDB_BLOB_LIST_LOCK_IDX);
   batch_rwlock_lock(&kvs->stats_lock, SPLINTERDB_BLOB_LIST_LOCK_IDX);
}

static void
splinterdb_blob_list_unlock(splinterdb *kvs)
{
   batch_rwlock_full_unlock(&kvs->stats_lock, SPLINTERDB_BLOB_LIST_LOCK_IDX);
}

MIGHT_WAIT static inline void
splinterdb_stats_read_lock(splinterdb *kvs)
{
   if (kvs->effective_cfg.use_stats) {
      batch_rwlock_get(&kvs->stats_lock, SPLINTERDB_STATS_LOCK_IDX);
   }
}

static inline void
splinterdb_stats_read_unlock(splinterdb *kvs)
{
   if (kvs->effective_cfg.use_stats) {
      batch_rwlock_unget(&kvs->stats_lock, SPLINTERDB_STATS_LOCK_IDX);
   }
}

MIGHT_WAIT static inline void
splinterdb_stats_write_lock(splinterdb *kvs)
{
   batch_rwlock_get(&kvs->stats_lock, SPLINTERDB_STATS_LOCK_IDX);
   batch_rwlock_claim_loop(&kvs->stats_lock, SPLINTERDB_STATS_LOCK_IDX);
   batch_rwlock_lock(&kvs->stats_lock, SPLINTERDB_STATS_LOCK_IDX);
}

static inline void
splinterdb_stats_write_unlock(splinterdb *kvs)
{
   batch_rwlock_full_unlock(&kvs->stats_lock, SPLINTERDB_STATS_LOCK_IDX);
}

/* Whether forked processes can use the database too. */
static inline bool32
splinterdb_is_shared(const splinterdb *kvs)
{
   return kvs->heap_id != PROCESS_PRIVATE_HEAP_ID;
}

/*
 * Extract errno.h -style status int from a platform_status
 *
 * Note this currently relies on the implementation of the splinterdb
 * platform_linux. But at least it doesn't leak the dependency to callers.
 */
static inline int
platform_status_to_int(const platform_status status) // IN
{
   return status.r;
}

MIGHT_WAIT static inline int
splinterdb_ensure_thread_registered(void)
{
   return platform_status_to_int(platform_ensure_thread_registered());
}

MIGHT_WAIT static inline void
splinterdb_assert_thread_registered(void)
{
   platform_status rc = platform_ensure_thread_registered();
   platform_assert_status_ok(rc);
}

MIGHT_HELP int
splinterdb_notification_wait(splinterdb              *kvs,
                             splinterdb_notification *notification)
{
   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   platform_assert(kvs != NULL);
   platform_assert(notification != NULL
                   && notification != SPLINTERDB_NOTIFICATION_FIRE_AND_FORGET);
   splinterdb_stats_read_lock(kvs);

   int         status = 0;
   help_waiter waiter = HELP_WAITER(&kvs->task_sys);
   while (!splinterdb_notification_poll(notification, &status)) {
      help_wait(&waiter);
   }

   splinterdb_stats_read_unlock(kvs);
   return status;
}

static void
splinterdb_config_set_defaults(splinterdb_config *cfg)
{
   if (!cfg->page_size) {
      cfg->page_size = IO_DEFAULT_PAGE_SIZE;
   }
   if (!cfg->extent_size) {
      cfg->extent_size = IO_DEFAULT_EXTENT_SIZE;
   }
   if (!cfg->io_flags) {
      cfg->io_flags = IO_DEFAULT_FLAGS;
   }
   if (!cfg->io_perms) {
      cfg->io_perms = IO_DEFAULT_PERMS;
   }

   if (!cfg->io_async_queue_depth) {
      cfg->io_async_queue_depth = IO_DEFAULT_ASYNC_QUEUE_DEPTH;
   }

   if (!cfg->blob_max_descriptor_size) {
      cfg->blob_max_descriptor_size = BLOB_DEFAULT_MAX_DESCRIPTOR_SIZE;
   }
   if (!cfg->blob_key_prefix_size) {
      cfg->blob_key_prefix_size = BTREE_DEFAULT_KEY_PREFIX_SIZE;
   }
   if (!cfg->btree_rough_count_height) {
      cfg->btree_rough_count_height = 1;
   }

   if (!cfg->filter_log_index_size) {
      cfg->filter_log_index_size = 9;
   }
   if (!cfg->filter_hash_size) {
      cfg->filter_hash_size = 27;
   }

   if (!cfg->memtable_capacity) {
      cfg->memtable_capacity = MiB_TO_B(24);
   }
   if (!cfg->fanout) {
      cfg->fanout = 8;
   }
   if (!cfg->reclaim_threshold) {
      cfg->reclaim_threshold = UINT64_MAX;
   }
   if (!cfg->prefetch_budget) {
      cfg->prefetch_budget = CORE_DEFAULT_PREFETCH_BUDGET;
   }
   if (!cfg->log_group_size_pages) {
      cfg->log_group_size_pages = SHARD_LOG_DEFAULT_GROUP_SIZE_PAGES;
   }
   if (!cfg->checkpoint_log_size_bytes) {
      /*
       * Arm a checkpoint once the log has grown by a cache's worth: replaying
       * much more log than the cache can hold gains little, since those pages
       * cannot stay resident anyway.
       */
      cfg->checkpoint_log_size_bytes = cfg->cache_size;
   }
   if (!cfg->checkpoint_log_grace_bytes) {
      /*
       * Give a newly armed checkpoint one physical memtable budget in which to
       * catch a natural rotation.  The memtable space budget is twice its
       * configured logical capacity; saturate so the eventual hard log limit
       * cannot wrap.
       */
      cfg->checkpoint_log_grace_bytes = cfg->memtable_capacity > UINT64_MAX / 2
                                           ? UINT64_MAX
                                           : 2 * cfg->memtable_capacity;
   }
}

static platform_status
splinterdb_validate_app_data_config(const data_config *cfg)
{
   if (cfg == NULL || cfg->key_compare == NULL || cfg->key_hash == NULL
       || cfg->key_to_string == NULL || cfg->message_to_string == NULL
       || ((cfg->merge_tuples == NULL) != (cfg->merge_tuples_final == NULL)))
   {
      platform_error_log("Invalid data configuration: key, hash, and string "
                         "callbacks are required, and merge callbacks must "
                         "either both be set or both be NULL.\n");
      return STATUS_BAD_PARAM;
   }

   return STATUS_OK;
}

static platform_status
splinterdb_validate_path_config(const splinterdb_config *cfg)
{
   if (cfg->filename == NULL
       || memchr(cfg->filename, '\0', MAX_STRING_LENGTH) == NULL)
   {
      platform_error_log(
         "Filename is required and must be shorter than %u bytes.\n",
         MAX_STRING_LENGTH);
      return STATUS_BAD_PARAM;
   }
   if (cfg->cache_logfile != NULL
       && memchr(cfg->cache_logfile, '\0', MAX_STRING_LENGTH) == NULL)
   {
      platform_error_log("Cache logfile must be shorter than %u bytes.\n",
                         MAX_STRING_LENGTH);
      return STATUS_BAD_PARAM;
   }
   return STATUS_OK;
}

/*
 *-----------------------------------------------------------------------------
 * splinterdb_init_config --
 *
 *      Translate splinterdb_config to configs for individual subsystems.
 *
 *      The resulting splinterdb object will retain a reference to data_config
 *      So kvs_cfg->data_config must live at least that long.
 *
 * Results:
 *      STATUS_OK on success, appropriate error on failure.
 *
 * Side effects:
 *      None.
 *-----------------------------------------------------------------------------
 */
static platform_status
splinterdb_init_config(const splinterdb_config *kvs_cfg, // IN
                       const disk_geometry     *geometry,
                       splinterdb              *kvs // OUT
)
{
   platform_status rc = STATUS_OK;

   rc = splinterdb_validate_app_data_config(kvs_cfg->data_cfg);
   if (!SUCCESS(rc)) {
      return rc;
   }
   kvs->data_cfg = kvs_cfg->data_cfg;

   if (kvs_cfg->filename == NULL
       || (kvs_cfg->cache_size == 0 && kvs_cfg->cache == NULL)
       || (geometry == NULL && kvs_cfg->disk_size == 0))
   {
      platform_error_log("Expect filename and cache_size to be set; disk_size "
                         "is required when creating.\n");
      return STATUS_BAD_PARAM;
   }

   // mutable local config block, where we can set defaults
   splinterdb_config cfg = {0};
   memcpy(&cfg, kvs_cfg, sizeof(cfg));
   if (cfg.cache != NULL) {
      const clockcache_config *shared_cfg =
         splinterdb_cache_get_config(cfg.cache);
      cfg.cache_size    = shared_cfg->capacity;
      cfg.cache_logfile = shared_cfg->logfile;
   }
   splinterdb_config_set_defaults(&cfg);
   if (geometry != NULL) {
      cfg.disk_size =
         kvs_cfg->disk_size != 0 ? kvs_cfg->disk_size : geometry->disk_size;
      cfg.page_size =
         kvs_cfg->page_size != 0 ? kvs_cfg->page_size : geometry->page_size;
      cfg.extent_size = kvs_cfg->extent_size != 0 ? kvs_cfg->extent_size
                                                  : geometry->extent_size;
   }

   io_config_init(&kvs->io_cfg,
                  cfg.page_size,
                  cfg.extent_size,
                  cfg.io_flags,
                  cfg.io_perms,
                  cfg.io_async_queue_depth,
                  cfg.filename);

   // Validate IO-configuration parameters
   rc = io_config_valid(&kvs->io_cfg);
   if (!SUCCESS(rc)) {
      return rc;
   }

   rc = clockcache_check_capacity(cfg.cache_size, cfg.page_size);
   if (!SUCCESS(rc)) {
      return rc;
   }

   uint64 max_fanout = trunk_max_fanout(cfg.page_size);
   if (cfg.fanout < 2 || cfg.fanout > (UINT64_C(1) << 32)
       || cfg.fanout > max_fanout)
   {
      platform_error_log(
         "Fanout must be between 2 and %lu for this page size.\n", max_fanout);
      return STATUS_BAD_PARAM;
   }

   if (cfg.memtable_capacity > UINT64_MAX / MEMTABLE_SPACE_OVERHEAD_FACTOR) {
      platform_error_log("Memtable capacity is too large.\n");
      return STATUS_BAD_PARAM;
   }

   allocator_config_init(&kvs->allocator_cfg, &kvs->io_cfg, cfg.disk_size);

   /*
    * The allocator keeps the reference counts of all extents in memory.  Bound
    * that geometry-derived allocation by the caller's trusted cache budget
    * before rc_allocator_init() makes it.  This also makes a correctly
    * checksummed but hostile geometry incapable of requesting unbounded
    * metadata memory.  The cache's own memory does not depend on the geometry.
    */
   uint64 refcount_bytes =
      kvs->allocator_cfg.extent_capacity * RC_REFCOUNT_BITS / 8;
   if (refcount_bytes > cfg.cache_size) {
      platform_error_log("Device geometry needs %lu bytes of extent reference "
                         "counts, which exceeds the configured cache budget of "
                         "%lu bytes.\n",
                         refcount_bytes,
                         cfg.cache_size);
      return STATUS_LIMIT_EXCEEDED;
   }
   if (geometry != NULL) {
      // The auto-read on-disk geometry must agree with the resolved config;
      // core_mount re-validates it against the superblock, but check here for
      // an early, clear error when the caller overrides a device field.
      if (geometry->disk_size != kvs->allocator_cfg.capacity
          || geometry->page_size != kvs->io_cfg.page_size
          || geometry->extent_size != kvs->io_cfg.extent_size)
      {
         platform_error_log(
            "On-disk geometry (disk_size=%lu page_size=%lu extent_size=%lu) "
            "does not match the configured geometry (disk_size=%lu "
            "page_size=%lu extent_size=%lu).\n",
            geometry->disk_size,
            geometry->page_size,
            geometry->extent_size,
            kvs->allocator_cfg.capacity,
            kvs->io_cfg.page_size,
            kvs->io_cfg.extent_size);
         return STATUS_BAD_PARAM;
      }
   }

   clockcache_config_init(&kvs->cache_cfg,
                          cfg.page_size,
                          cfg.extent_size,
                          cfg.cache_size,
                          cfg.cache_logfile,
                          cfg.use_stats);

   if (cfg.blob_max_descriptor_size < BLOB_MIN_MAX_DESCRIPTOR_SIZE
       || cfg.blob_max_descriptor_size > MAX_INLINE_MESSAGE_SIZE(cfg.page_size))
   {
      return STATUS_BAD_PARAM;
   }
   shard_log_config_init(&kvs->log_cfg, &kvs->cache_cfg.super, kvs->data_cfg);
   kvs->log_cfg.group_size_pages = cfg.log_group_size_pages;
   kvs->log_cfg.blob_cfg.blob_max_descriptor_size =
      cfg.blob_max_descriptor_size;

   uint64 num_bg_threads[NUM_TASK_TYPES] = {0};
   num_bg_threads[TASK_TYPE_MEMTABLE]    = kvs_cfg->num_memtable_bg_threads;
   num_bg_threads[TASK_TYPE_NORMAL]      = kvs_cfg->num_normal_bg_threads;

   rc = task_system_config_init(&kvs->task_cfg, cfg.use_stats, num_bg_threads);
   if (!SUCCESS(rc)) {
      return rc;
   }

   rc = routing_config_init(&kvs->filter_cfg,
                            &kvs->cache_cfg.super,
                            kvs->data_cfg,
                            cfg.filter_hash_size,
                            cfg.filter_log_index_size,
                            kvs->data_cfg->key_hash,
                            42);
   if (!SUCCESS(rc)) {
      platform_error_log("Invalid routing-filter configuration: "
                         "fingerprint_size=%lu log_index_size=%lu.\n",
                         cfg.filter_hash_size,
                         cfg.filter_log_index_size);
      return rc;
   }

   btree_config_init(&kvs->btree_cfg, &kvs->cache_cfg.super, kvs->data_cfg);
   kvs->btree_cfg.blob_cfg.blob_max_descriptor_size =
      cfg.blob_max_descriptor_size;

   kvs->btree_cfg.blob_key_prefix_size =
      cfg.blob_key_prefix_size == UINT64_MAX ? 0 : cfg.blob_key_prefix_size;
   rc = btree_config_validate(&kvs->btree_cfg);
   if (!SUCCESS(rc)) {
      return rc;
   }

   trunk_config_init(&kvs->trunk_node_cfg,
                     kvs->data_cfg,
                     &kvs->btree_cfg,
                     &kvs->filter_cfg,
                     cfg.memtable_capacity,
                     cfg.fanout,
                     cfg.btree_rough_count_height,
                     cfg.prefetch_budget,
                     cfg.use_stats);

   rc = core_config_init(&kvs->trunk_cfg,
                         &kvs->cache_cfg.super,
                         kvs->data_cfg,
                         &kvs->btree_cfg,
                         (log_config *)&kvs->log_cfg,
                         &kvs->trunk_node_cfg,
                         cfg.queue_scale_percent,
                         cfg.prefetch_budget,
                         cfg.use_log,
                         cfg.checkpoint_log_size_bytes,
                         cfg.checkpoint_log_grace_bytes,
                         cfg.use_stats,
                         FALSE,
                         Platform_default_log_handle);
   if (!SUCCESS(rc)) {
      return rc;
   }

   // Memtable pages stay pinned through rotation. Budget for all slots,
   // including the spare extents charged by each tree's mini-allocator.
   // Divide the cache budget to avoid overflowing on a large capacity.
   const memtable_config *mt_cfg        = &kvs->trunk_cfg.mt_cfg;
   uint64                 cache_extents = cfg.cache_size / cfg.extent_size;
   if (cache_extents / mt_cfg->max_memtables < mt_cfg->max_extents_per_memtable)
   {
      if (mt_cfg->max_extents_per_memtable
          > UINT64_MAX / cfg.extent_size / mt_cfg->max_memtables)
      {
         platform_error_log("Memtable capacity %lu needs more cache than can "
                            "be configured.\n",
                            cfg.memtable_capacity);
      } else {
         platform_error_log("Cache size %lu is too small: %lu pinned "
                            "memtables need at least %lu bytes.\n",
                            cfg.cache_size,
                            mt_cfg->max_memtables,
                            mt_cfg->max_memtables
                               * mt_cfg->max_extents_per_memtable
                               * cfg.extent_size);
      }
      return STATUS_BAD_PARAM;
   }

   kvs->effective_cfg          = cfg;
   kvs->effective_cfg.filename = kvs->io_cfg.filename;
   if (cfg.cache_logfile != NULL) {
      kvs->effective_cfg.cache_logfile = kvs->cache_cfg.logfile;
   }

   return STATUS_OK;
}

MIGHT_WAIT static platform_status
splinterdb_config_read_disk_geometry(const char    *filename,
                                     disk_geometry *geometry)
{
   if (filename == NULL) {
      platform_error_log("Expect filename to be set.\n");
      return STATUS_BAD_PARAM;
   }

   platform_status status = superblock_read_geometry(filename, geometry);
   if (!SUCCESS(status)) {
      return status;
   }

   if (geometry->disk_size == 0 || geometry->page_size == 0
       || geometry->extent_size == 0)
   {
      platform_error_log("Invalid SplinterDB disk geometry: "
                         "disk_size=%lu, page_size=%lu, extent_size=%lu\n",
                         geometry->disk_size,
                         geometry->page_size,
                         geometry->extent_size);
      return STATUS_BAD_PARAM;
   }

   return STATUS_OK;
}


/*
 * Mount the disk in the cache. If the database does not share one, create it.
 */
MIGHT_WAIT static platform_status
splinterdb_mount_disk(splinterdb *kvs)
{
   allocator             *al     = (allocator *)&kvs->allocator_handle;
   const memtable_config *mt_cfg = &kvs->trunk_cfg.mt_cfg;
   uint64                 max_pinned_bytes = mt_cfg->max_memtables
                             * mt_cfg->max_extents_per_memtable
                             * kvs->io_cfg.extent_size;
   if (kvs->shared_cache != NULL) {
      return splinterdb_cache_mount(
         kvs->shared_cache, kvs->disk, al, max_pinned_bytes);
   }

   platform_status rc = clockcache_init(&kvs->own_cache,
                                        &kvs->cache_cfg,
                                        "splinterdb",
                                        kvs->heap_id,
                                        platform_get_module_id());
   if (!SUCCESS(rc)) {
      return rc;
   }
   rc = clockcache_mount(
      &kvs->disk->handle, &kvs->own_cache, kvs->disk->io, al, max_pinned_bytes);
   if (!SUCCESS(rc)) {
      clockcache_deinit(&kvs->own_cache);
   }
   return rc;
}

/* Undo splinterdb_mount_disk(). The pages of the disk are dropped. */
MIGHT_WAIT static void
splinterdb_unmount_disk(splinterdb *kvs)
{
   if (kvs->shared_cache != NULL) {
      splinterdb_cache_unmount(kvs->disk);
   } else {
      // This takes less time than to unmount the disk first.
      clockcache_deinit(&kvs->own_cache);
   }
}

/*
 * Internal function for create or open
 */
MIGHT_HELP int
splinterdb_create_or_open(const splinterdb_config *kvs_cfg,      // IN
                          splinterdb             **kvs_out,      // OUT
                          bool                     open_existing // IN
)
{
   splinterdb     *kvs = NULL;
   platform_status status;

   bool                 we_created_heap    = FALSE;
   platform_heap_id     use_this_heap_id   = kvs_cfg->heap_id;
   splinterdb_cache    *shared_cache       = kvs_cfg->cache;
   uint64               created_shmem_size = 0;
   disk_geometry        geometry;
   const disk_geometry *config_geometry = NULL;

   status = platform_ensure_thread_registered();
   if (!SUCCESS(status)) {
      return platform_status_to_int(status);
   }

   status = splinterdb_validate_path_config(kvs_cfg);
   if (!SUCCESS(status)) {
      return platform_status_to_int(status);
   }

   // A forked child could not use a database in private memory.
   const bool32 is_private =
      !kvs_cfg->use_shmem && kvs_cfg->heap_id == PROCESS_PRIVATE_HEAP_ID;
   if (shared_cache != NULL) {
      if (!is_private && !splinterdb_cache_is_shareable(shared_cache)) {
         platform_error_log("A database in shared memory cannot use a cache "
                            "which is not in shared memory.\n");
         return platform_status_to_int(STATUS_BAD_PARAM);
      }
      splinterdb_cache_add_database(shared_cache);
   }
   if (is_private) {
      platform_forbid_fork();
   }

   // Allocate a shared segment if so requested. For now, we hard-code
   // the required size big enough to run most tests. Eventually this
   // has to be calculated here based on other run-time params.
   // (Some tests externally create the platform_heap, so we should
   // only create one if it does not already exist.)
   if (kvs_cfg->use_shmem && (use_this_heap_id == NULL)) {
      size_t shmem_size =
         (kvs_cfg->shmem_size ? kvs_cfg->shmem_size : 512 * MiB);
      created_shmem_size = shmem_size;
      status             = platform_heap_create(
         platform_get_module_id(), shmem_size, TRUE, &use_this_heap_id);
      if (!SUCCESS(status)) {
         platform_error_log(
            "Shared memory creation failed. "
            "Failed to %s SplinterDB device '%s' with specified "
            "configuration: %s\n",
            (open_existing ? "open existing" : "initialize"),
            kvs_cfg->filename,
            platform_status_to_string(status));
         goto deinit_kvhandle;
      }
      we_created_heap = TRUE;
   }

   if (open_existing) {
      status =
         splinterdb_config_read_disk_geometry(kvs_cfg->filename, &geometry);
      if (!SUCCESS(status)) {
         platform_error_log("Failed to read SplinterDB disk geometry from "
                            "'%s': %s\n",
                            kvs_cfg->filename,
                            platform_status_to_string(status));
         goto deinit_kvhandle;
      }
      config_geometry = &geometry;
   }

   platform_assert(kvs_out != NULL);

   kvs = TYPED_ZALLOC(use_this_heap_id, kvs);
   if (kvs == NULL) {
      status = STATUS_NO_MEMORY;
      goto deinit_kvhandle;
   }
   batch_rwlock_init(&kvs->stats_lock);
   // Remember, so at close() we only destroy heap if we created it here.
   kvs->we_created_heap = we_created_heap;

   // All memory allocation after this call should -ONLY- use heap handles
   // from the handle to the running Splinter instance; i.e. 'kvs'.
   status = splinterdb_init_config(kvs_cfg, config_geometry, kvs);
   if (!SUCCESS(status)) {
      platform_error_log("Failed to %s SplinterDB device '%s' with specified "
                         "configuration: %s\n",
                         (open_existing ? "open existing" : "initialize"),
                         kvs_cfg->filename,
                         platform_status_to_string(status));
      goto deinit_kvhandle;
   }

   // All future memory allocation should come from shared memory, if so
   // configured.
   kvs->heap_id               = use_this_heap_id;
   kvs->shared_cache          = shared_cache;
   kvs->effective_cfg.heap_id = use_this_heap_id;
   if (created_shmem_size != 0) {
      kvs->effective_cfg.shmem_size = created_shmem_size;
   }

   if (!is_private) {
      status = platform_sharers_init(&kvs->sharers);
      if (!SUCCESS(status)) {
         platform_error_log("Failed to share SplinterDB device '%s' with "
                            "forked processes: %s\n",
                            kvs_cfg->filename,
                            platform_status_to_string(status));
         goto deinit_kvhandle;
      }
   }

   status = splinterdb_disk_open(
      &kvs->disk, &kvs->io_cfg, kvs->shared_cache, kvs->heap_id);
   if (!SUCCESS(status)) {
      goto disk_open_failed;
   }

   status = task_system_init(&kvs->task_sys, kvs->heap_id, &kvs->task_cfg);
   if (!SUCCESS(status)) {
      platform_error_log(
         "Failed to initialize SplinterDB task system state: %s\n",
         platform_status_to_string(status));
      goto close_disk;
   }

   if (open_existing) {
      status = rc_allocator_mount(&kvs->allocator_handle,
                                  &kvs->allocator_cfg,
                                  kvs->disk->io,
                                  kvs->heap_id,
                                  platform_get_module_id());
   } else {
      status = rc_allocator_init(&kvs->allocator_handle,
                                 &kvs->allocator_cfg,
                                 kvs->disk->io,
                                 kvs->heap_id,
                                 platform_get_module_id());
   }
   if (!SUCCESS(status)) {
      platform_error_log("Failed to %s SplinterDB allocator: %s\n",
                         (open_existing ? "mount existing" : "initialize"),
                         platform_status_to_string(status));
      goto deinit_system;
   }

   status = splinterdb_mount_disk(kvs);
   if (!SUCCESS(status)) {
      platform_error_log("Failed to initialize SplinterDB cache: %s\n",
                         platform_status_to_string(status));
      goto deinit_allocator;
   }

   kvs->trunk_id = 1;
   if (open_existing) {
      status = core_mount(&kvs->spl,
                          &kvs->trunk_cfg,
                          (allocator *)&kvs->allocator_handle,
                          (cache *)&kvs->disk->handle,
                          kvs->disk->io,
                          &kvs->task_sys,
                          kvs->trunk_id,
                          kvs->heap_id);
   } else {
      status = core_mkfs(&kvs->spl,
                         &kvs->trunk_cfg,
                         (allocator *)&kvs->allocator_handle,
                         (cache *)&kvs->disk->handle,
                         kvs->disk->io,
                         &kvs->task_sys,
                         kvs->trunk_id,
                         kvs->heap_id);
   }
   if (!SUCCESS(status)) {
      platform_error_log("Failed to %s SplinterDB instance: %s\n",
                         (open_existing ? "mount existing" : "initialize"),
                         platform_status_to_string(status));
      goto unmount_disk;
   }

   *kvs_out = kvs;
   return platform_status_to_int(status);

unmount_disk:
   splinterdb_unmount_disk(kvs);
deinit_allocator:
   /* Initialization/open failed before a successful clean core shutdown. */
   rc_allocator_deinit(&kvs->allocator_handle);
deinit_system:
   task_system_deinit(&kvs->task_sys);
close_disk:
   splinterdb_disk_close(kvs->disk);
disk_open_failed:
   if (!is_private) {
      platform_sharers_deinit(&kvs->sharers);
   }
deinit_kvhandle:
   // Depending on the place where a configuration / setup error lead
   // us to here via a 'goto', heap_id handle, if in use, may be in a
   // different place. Use one carefully, to avoid ASAN-errors.
   if (we_created_heap) {
      // => Caller did not setup a platform-heap on entry.
      debug_assert(kvs_cfg->heap_id == NULL);

      if (kvs) {
         platform_free(use_this_heap_id, kvs);
      }
      platform_heap_destroy(&use_this_heap_id);
   } else {
      if (kvs) {
         platform_free(use_this_heap_id, kvs);
      }
   }
   if (is_private) {
      platform_allow_fork();
   }
   if (shared_cache != NULL) {
      splinterdb_cache_remove_database(shared_cache);
   }

   return platform_status_to_int(status);
}

MIGHT_HELP int
splinterdb_create(const splinterdb_config *cfg, // IN
                  splinterdb             **kvs  // OUT
)
{
   return splinterdb_create_or_open(cfg, kvs, FALSE);
}

MIGHT_HELP int
splinterdb_open(const splinterdb_config *cfg, // IN
                splinterdb             **kvs  // OUT
)
{
   return splinterdb_create_or_open(cfg, kvs, TRUE);
}

const splinterdb_config *
splinterdb_get_config(const splinterdb *kvs)
{
   platform_assert(kvs != NULL);
   return &kvs->effective_cfg;
}

MIGHT_WAIT int
splinterdb_get_cost_stats(splinterdb *kvs, splinterdb_cost_stats *stats)
{
   platform_assert(kvs != NULL);
   platform_assert(stats != NULL);

   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   ZERO_CONTENTS(stats);
   splinterdb_stats_read_lock(kvs);

   stats->target_fanout = kvs->spl.trunk_context.cfg->target_fanout;

   platform_status status =
      trunk_get_height(&kvs->spl.trunk_context, &stats->trunk_height);
   if (!SUCCESS(status)) {
      splinterdb_stats_read_unlock(kvs);
      return platform_status_to_int(status);
   }

   memtable_context *mt_ctxt = &kvs->spl.mt_ctxt;
   if (mt_ctxt->cfg.max_memtables > SPLINTERDB_COST_STATS_MAX_MEMTABLES) {
      splinterdb_stats_read_unlock(kvs);
      return platform_status_to_int(STATUS_LIMIT_EXCEEDED);
   }

   stats->nmemtables = mt_ctxt->cfg.max_memtables;

   memtable_begin_lookup(mt_ctxt);
   for (uint64 mt_no = 0; mt_no < mt_ctxt->cfg.max_memtables; mt_no++) {
      uint32 height;
      status = btree_get_root_height(mt_ctxt->cc,
                                     mt_ctxt->cfg.btree_cfg,
                                     memtable_root_addr(&mt_ctxt->mt[mt_no]),
                                     (btree_format){0},
                                     PAGE_TYPE_MEMTABLE,
                                     &height);
      if (!SUCCESS(status)) {
         memtable_end_lookup(mt_ctxt);
         splinterdb_stats_read_unlock(kvs);
         return platform_status_to_int(status);
      }
      stats->memtable_heights[mt_no] = height;
   }
   memtable_end_lookup(mt_ctxt);
   splinterdb_stats_read_unlock(kvs);

   return 0;
}

/* Returns a blob value which this process has created, or NULL. */
MIGHT_WAIT static splinterdb_blob *
splinterdb_find_own_blob(splinterdb *kvs)
{
   uint64 self = platform_get_process_number();
   splinterdb_blob_list_lock(kvs);
   splinterdb_blob *blob = kvs->blobs;
   while (blob != NULL && blob->creator != self) {
      blob = blob->next;
   }
   splinterdb_blob_list_unlock(kvs);
   return blob;
}

/*
 * Leave the database to the other processes which still use it, or to nobody.
 * Returns the same as splinterdb_close(). The caller holds the lock on the
 * sharers, and this releases it.
 */
MIGHT_HELP static platform_status
splinterdb_detach(splinterdb *kvs, bool32 may_be_last_user, bool32 force)
{
   // Any of the others may crash later, so do not leave this to the last one.
   int rc = splinterdb_durable_barrier(kvs, SPLINTERDB_NOTIFICATION_BLOCKING);
   if (rc != 0 && !force) {
      platform_sharers_unlock(&kvs->sharers);
      return CONST_STATUS(rc);
   }
   if (rc == 0 && may_be_last_user && kvs->spl.cfg.use_log) {
      // If nobody closes the database after this, then the next open recovers.
      // Do not make it replay the log. This comes second, because a process
      // that has crashed may keep it from ever finishing.

      // A forked child can first register and reset statistics while this
      // checkpoint is running, even if we were the only registered user.
      splinterdb_stats_read_lock(kvs);
      platform_status checkpoint_rc = core_checkpoint(&kvs->spl, 0);
      splinterdb_stats_read_unlock(kvs);
      if (!SUCCESS(checkpoint_rc)) {
         platform_error_log("The checkpoint failed, so the next open may have "
                            "to replay the log: %s\n",
                            platform_status_to_string(checkpoint_rc));
      }
   }

   // Stop all that runs in this process, and then unmap what that has used.
   task_system_stop_threads(&kvs->task_sys);
   if (kvs->shared_cache == NULL) {
      io_handle_detach(kvs->disk->io);
      clockcache_detach(&kvs->own_cache);
   } else {
      // To get free pages for other databases, this process can still have to
      // write back pages of this one. So it needs the disk as long as it has
      // the cache.
      splinterdb_cache_remove_database(kvs->shared_cache);
   }
   core_detach(&kvs->spl);

   platform_heap_id heap_id         = kvs->heap_id;
   bool             we_created_heap = kvs->we_created_heap;
   platform_sharers_leave(&kvs->sharers);
   // Now another process may free kvs. If there is none, the OS does that.
   if (we_created_heap) {
      platform_heap_detach(&heap_id);
   }
   return CONST_STATUS(rc);
}

/* Close a database which all other processes have closed already. */
MIGHT_HELP static platform_status
splinterdb_close_last(splinterdb *kvs, bool32 force)
{
   platform_assert(kvs->blobs == NULL);

   // Print stats if shared memory is enabled.
   if (kvs->heap_id) {
      splinterdb_close_print_stats(kvs);
   }
   /*
    * NOTE: These dismantling routines must appear in exactly the reverse
    * order when these sub-systems were init'ed when a Splinter device was
    * created or re-opened. Otherwise, asserts will trip.
    */
   platform_status status = core_unmount(&kvs->spl, force);
   /*
    * Every non-forced error is a refusal made before destructive teardown.
    * Keep the wrapper and all of its subsystems intact so the caller can retry
    * or force.  A forced close always spends the handle, even when its status
    * says that preservation could not be guaranteed.
    */
   if (!SUCCESS(status) && !force) {
      return status;
   }
   splinterdb_unmount_disk(kvs);
   /*
    * core_unmount() either published a trustworthy refcount map or deliberately
    * left allocation state invalid for recovery; the allocator now only tears
    * down its in-memory structures.
    */
   rc_allocator_deinit(&kvs->allocator_handle);
   task_system_deinit(&kvs->task_sys);
   splinterdb_disk_close(kvs->disk);
   if (kvs->shared_cache != NULL) {
      splinterdb_cache_remove_database(kvs->shared_cache);
   }
   batch_rwlock_deinit(&kvs->stats_lock);
   if (splinterdb_is_shared(kvs)) {
      platform_sharers_deinit(&kvs->sharers);
   } else {
      platform_allow_fork();
   }

   // Free resources carefully to avoid ASAN-test failures
   platform_heap_id heap_id         = kvs->heap_id;
   bool             we_created_heap = kvs->we_created_heap;
   platform_free(kvs->heap_id, kvs);
   if (we_created_heap) {
      platform_heap_destroy(&heap_id);
   }

   /*
    * The instance is gone either way; a non-OK status here reports what the
    * unmount could not guarantee about the data, not a failure to close.
    */
   return status;
}

/* Close a database which other processes may have open, too. */
MIGHT_HELP static platform_status
splinterdb_close_shared(splinterdb *kvs, bool32 force)
{
   // The others cannot decide what to do before this process has left.
   platform_sharers_lock(&kvs->sharers);
   bool32 others_have_it_open = platform_sharers_have_others(&kvs->sharers);
   bool32 others_have_used_it = // and have not closed it
      platform_sharers_have_other_users(&kvs->sharers);
   if (!others_have_it_open && !others_have_used_it) {
      platform_sharers_unlock(&kvs->sharers);
      return splinterdb_close_last(kvs, force);
   }

   if (!others_have_it_open) {
      // They may have been in the middle of anything, and they may have held
      // references. So do not rely on what is in memory.
      platform_error_log("A process has ended without closing SplinterDB, so "
                         "the next open must recover.\n");
   }
   // Those that have it open, but have not used it, may never close it.
   bool32 may_be_last_user = !others_have_it_open || !others_have_used_it;
   return splinterdb_detach(kvs, may_be_last_user, force);
}

/*
 *-----------------------------------------------------------------------------
 * splinterdb_close --
 *
 *      Close a splinterdb, flushing to disk and releasing resources.
 *      Platform heap memory is also destroyed when closing SplinterDB.
 *
 *      If other processes still use the database, this only detaches the
 *      calling process from it.  The last process does the rest.
 *
 * Results:
 *      0 when all acknowledged data is recoverable (possibly after replay or
 *      allocator reconstruction).  Without force, an error closes nothing and
 *      leaves *kvs_in open and usable.  With force, an error means preservation
 *      could not be guaranteed, but teardown still completes.  In either case,
 *      an error leaves *kvs_in open if the calling thread cannot be registered.
 *
 * Side effects:
 *      On success or any forced close, *kvs_in is freed and set to NULL.
 *-----------------------------------------------------------------------------
 */
MIGHT_HELP int
splinterdb_close(splinterdb **kvs_in, bool32 force) // IN
{
   splinterdb *kvs = *kvs_in;
   platform_assert(kvs != NULL);
   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   // Close requires that all other API calls of this process have stopped.
   splinterdb_blob *blob;
   while ((blob = splinterdb_find_own_blob(kvs)) != NULL) {
      if (!force) {
         return EBUSY;
      }
      message value = message_create_internal(
         MESSAGE_TYPE_INVALID, kvs->spl.cc, blob->descriptor);
      splinterdb_blob_release(&value);
   }

   platform_status status = splinterdb_is_shared(kvs)
                               ? splinterdb_close_shared(kvs, force)
                               : splinterdb_close_last(kvs, force);
   if (!SUCCESS(status) && !force) {
      platform_error_log("SplinterDB remains open because it could not be "
                         "closed with guaranteed data preservation: %s\n",
                         platform_status_to_string(status));
      return platform_status_to_int(status);
   }
   if (!SUCCESS(status)) {
      platform_error_log("SplinterDB was forcibly closed, but data "
                         "preservation could not be guaranteed: %s\n",
                         platform_status_to_string(status));
   }
   *kvs_in = (splinterdb *)NULL;
   return platform_status_to_int(status);
}

void
splinterdb_lookup_result_init_full(
   const splinterdb                            *kvs,    // IN
   splinterdb_lookup_result                    *result, // IN/OUT
   const splinterdb_lookup_result_init_options *options // IN
)
{
   platform_assert(options != NULL
                   && options->struct_size
                         >= sizeof(splinterdb_lookup_result_init_options));
   lookup_result *_result = lookup_result_from_splinterdb(result);
   lookup_result_init(_result,
                      kvs->spl.cfg.data_cfg,
                      options->flags,
                      slice_length(options->buffer),
                      (char *)slice_data(options->buffer));
   lookup_result_set_owner(_result, kvs);
}

MIGHT_WAIT void
splinterdb_lookup_result_deinit(splinterdb_lookup_result *result) // IN
{
   splinterdb_assert_thread_registered();
   lookup_result *_result = lookup_result_from_splinterdb(result);
   splinterdb    *owner   = (splinterdb *)_result->owner;
   splinterdb_stats_read_lock(owner);
   lookup_result_deinit(_result);
   splinterdb_stats_read_unlock(owner);
}

_Bool
splinterdb_lookup_found(const splinterdb_lookup_result *result) // IN
{
   const lookup_result *_result = lookup_result_from_const_splinterdb(result);
   return lookup_result_found(_result);
}

MIGHT_WAIT int
splinterdb_lookup_result_value(const splinterdb_lookup_result *result, // IN
                               slice                          *value)
{
   const lookup_result *_result = lookup_result_from_const_splinterdb(result);
   splinterdb          *owner   = (splinterdb *)_result->owner;

   if (lookup_result_is_existence(_result)) {
      return EINVAL;
   }

   if (!splinterdb_lookup_found(result)) {
      return EINVAL;
   }

   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   lookup_result *mutable_result =
      lookup_result_from_splinterdb((splinterdb_lookup_result *)result);
   splinterdb_stats_read_lock(owner);
   platform_status status = lookup_result_ensure_materialized(mutable_result);
   splinterdb_stats_read_unlock(owner);
   if (!SUCCESS(status)) {
      return platform_status_to_int(status);
   }

   *value =
      merge_accumulator_to_value(lookup_result_accumulator(mutable_result));
   return 0;
}

/*
 *-----------------------------------------------------------------------------
 * splinterdb_lookup --
 *
 *      Lookup a single tuple
 *
 *      result must have been initialized via splinterdb_lookup_result_init()
 *
 *      Use splinterdb_lookup_result_parse to interpret the result
 *
 *      A single result may be used for multiple lookups
 *
 * Results:
 *      0 on success (including key not found), otherwise an error number.
 *      Check for not-found via splinterdb_lookup_result_parse
 *
 * Side effects:
 *      None.
 *-----------------------------------------------------------------------------
 */
MIGHT_WAIT int
splinterdb_lookup(splinterdb               *kvs, // IN
                  slice                     user_key,
                  splinterdb_lookup_result *result) // IN/OUT
{
   platform_status status;
   lookup_result  *_result = lookup_result_from_splinterdb(result);
   key             target  = key_create_from_slice(TRUE, user_key);

   platform_assert(kvs != NULL);
   status = platform_ensure_thread_registered();
   if (!SUCCESS(status)) {
      return platform_status_to_int(status);
   }

   splinterdb_stats_read_lock(kvs);
   lookup_result_set_data_config(_result, kvs->spl.cfg.data_cfg);
   status = core_lookup(&kvs->spl, target, _result);
   lookup_result_set_owner(_result, kvs);
   splinterdb_stats_read_unlock(kvs);
   return platform_status_to_int(status);
}


/*
 *-----------------------------------------------------------------------------
 * splinterdb_insert_raw_message --
 *
 *      Insert a key and a raw message into splinter
 *
 * Results:
 *      0 on success, otherwise an errno
 *
 * Side effects:
 *      None.
 *-----------------------------------------------------------------------------
 */
MIGHT_HELP static int
splinterdb_insert_message(splinterdb    *kvs,       // IN
                          slice          user_key,  // IN
                          message        msg,       // IN
                          lookup_result *old_result // IN/OUT
)
{
   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   key tuple_key = key_create_from_slice(FALSE, user_key);
   platform_assert(kvs != NULL);
   splinterdb_stats_read_lock(kvs);
   if (old_result != NULL) {
      lookup_result_set_data_config(old_result, kvs->spl.cfg.data_cfg);
   }
   platform_status status = core_insert(&kvs->spl, tuple_key, msg, old_result);
   if (old_result != NULL) {
      lookup_result_set_owner(old_result, kvs);
   }
   splinterdb_stats_read_unlock(kvs);
   return platform_status_to_int(status);
}

// Only API-created blob values have this private prefix. Public copies are
// borrowed aliases of the same descriptor and do not add an ownership count.
static splinterdb_blob *
splinterdb_message_blob(message value)
{
   return (splinterdb_blob *)((char *)slice_data(value.data)
                              - offsetof(splinterdb_blob, bytes));
}

MIGHT_HELP static int
splinterdb_apply_value(splinterdb               *kvs,
                       slice                     user_key,
                       message                   value,
                       message_type              type,
                       splinterdb_lookup_result *old_result)
{
   if (kvs == NULL
       || (slice_length(value.data) != 0 && slice_data(value.data) == NULL))
   {
      return EINVAL;
   }
   if (message_is_blob(value) && value.cc != kvs->spl.cc) {
      return EINVAL;
   }
   message        msg = message_create_internal(type, value.cc, value.data);
   lookup_result *result =
      old_result == NULL ? NULL : lookup_result_from_splinterdb(old_result);
   return splinterdb_insert_message(kvs, user_key, msg, result);
}

MIGHT_HELP int
splinterdb_insert(splinterdb               *kvsb,
                  slice                     user_key,
                  message                   value,
                  splinterdb_lookup_result *old_result)
{
   return splinterdb_apply_value(
      kvsb, user_key, value, MESSAGE_TYPE_INSERT, old_result);
}

MIGHT_WAIT int
splinterdb_blob_create(splinterdb *kvs, slice value, message *out)
{
   if (out == NULL) {
      return EINVAL;
   }
   *out = message_create(0, NULL);
   if (kvs == NULL || (slice_length(value) != 0 && slice_data(value) == NULL)) {
      return EINVAL;
   }
   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   cache     *cc = kvs->spl.cc;
   allocator *al = cache_get_allocator(cc);
   if (slice_length(value) > allocator_get_config(al)->capacity) {
      return ENOSPC;
   }
   mini_blob_config cfg = kvs->btree_cfg.blob_cfg;
   cfg.page_batch = cfg.subpage_batch = 0;
   uint64          descriptor_capacity;
   platform_status status = mini_blob_descriptor_size_bound(
      &cfg, cache_extent_size(cc), slice_length(value), &descriptor_capacity);
   if (!SUCCESS(status)) {
      return platform_status_to_int(status);
   }
   splinterdb_blob *handle = TYPED_FLEXIBLE_STRUCT_ZALLOC(
      kvs->heap_id, handle, bytes, descriptor_capacity);
   if (handle == NULL) {
      return ENOMEM;
   }
   handle->owner   = kvs;
   handle->creator = platform_get_process_number();
   writable_buffer descriptor;
   writable_buffer_init_with_buffer(
      &descriptor, kvs->heap_id, descriptor_capacity, handle->bytes, 0);

   splinterdb_stats_read_lock(kvs);
   status = allocator_alloc(al, &handle->meta_head, PAGE_TYPE_BLOB);
   if (!SUCCESS(status)) {
      goto fail;
   }

   mini_allocator mini;
   status = mini_init(&mini, cc, handle->meta_head, 0, 1, PAGE_TYPE_BLOB, NULL);
   if (!SUCCESS(status)) {
      refcount ref = allocator_dec_ref(al, handle->meta_head, PAGE_TYPE_BLOB);
      platform_assert(ref == AL_NO_REFS);
      cache_extent_discard(cc, handle->meta_head, PAGE_TYPE_BLOB);
      ref = allocator_dec_ref(al, handle->meta_head, PAGE_TYPE_BLOB);
      platform_assert(ref == AL_FREE);
      goto fail;
   }

   // A private mini allocator isolates the caller's lifetime from memtable
   // rotations and log reclamation. One batch suffices for this one blob.
   status = mini_blob_build(&cfg, cc, &mini, value, &descriptor);
   mini_release(&mini);
   if (!SUCCESS(status)) {
      mini_dec_ref(cc, handle->meta_head, PAGE_TYPE_BLOB);
      goto fail;
   }

   platform_assert(writable_buffer_data(&descriptor) == handle->bytes);
   handle->descriptor = writable_buffer_to_slice(&descriptor);
   writable_buffer_deinit(&descriptor);
   splinterdb_blob_list_lock(kvs);
   handle->next = kvs->blobs;
   if (handle->next != NULL) {
      handle->next->prev = handle;
   }
   kvs->blobs = handle;
   splinterdb_blob_list_unlock(kvs);
   splinterdb_stats_read_unlock(kvs);
   *out = message_create_internal(MESSAGE_TYPE_INVALID, cc, handle->descriptor);
   return 0;

fail:
   splinterdb_stats_read_unlock(kvs);
   writable_buffer_deinit(&descriptor);
   platform_free(kvs->heap_id, handle);
   return platform_status_to_int(status);
}

MIGHT_WAIT void
splinterdb_blob_release(message *value)
{
   if (value == NULL || !message_is_blob(*value)) {
      return;
   }
   splinterdb_assert_thread_registered();
   splinterdb_blob *handle = splinterdb_message_blob(*value);
   splinterdb      *kvs    = handle->owner;
   splinterdb_stats_read_lock(kvs);
   splinterdb_blob_list_lock(kvs);
   if (handle->prev != NULL) {
      handle->prev->next = handle->next;
   } else {
      kvs->blobs = handle->next;
   }
   if (handle->next != NULL) {
      handle->next->prev = handle->prev;
   }
   splinterdb_blob_list_unlock(kvs);
   mini_dec_ref(kvs->spl.cc, handle->meta_head, PAGE_TYPE_BLOB);
   platform_free(kvs->heap_id, handle);
   *value = message_create(0, NULL);
   splinterdb_stats_read_unlock(kvs);
}

MIGHT_HELP int
splinterdb_delete(splinterdb               *kvsb,
                  slice                     user_key,
                  splinterdb_lookup_result *old_result)
{
   lookup_result *_old_result =
      old_result == NULL ? NULL : lookup_result_from_splinterdb(old_result);
   return splinterdb_insert_message(
      kvsb, user_key, DELETE_MESSAGE, _old_result);
}

MIGHT_HELP int
splinterdb_update(splinterdb               *kvsb,
                  slice                     user_key,
                  message                   update,
                  splinterdb_lookup_result *old_result)
{
   if (kvsb == NULL || kvsb->data_cfg == NULL
       || kvsb->data_cfg->merge_tuples == NULL
       || kvsb->data_cfg->merge_tuples_final == NULL)
   {
      return platform_status_to_int(STATUS_BAD_PARAM);
   }
   return splinterdb_apply_value(
      kvsb, user_key, update, MESSAGE_TYPE_UPDATE, old_result);
}

MIGHT_HELP int
splinterdb_optimize_full(splinterdb                        *kvs,
                         const splinterdb_optimize_options *options)
{
   if (options == NULL
       || options->struct_size < sizeof(splinterdb_optimize_options))
   {
      return platform_status_to_int(STATUS_BAD_PARAM);
   }
   slice user_min_key                    = options->min_key;
   slice user_max_key                    = options->max_key;
   _Bool full_leaf_compactions           = options->full_leaf_compactions;
   splinterdb_notification *notification = options->notification;

   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   platform_assert(kvs != NULL);

   key min_key = slice_is_null(user_min_key)
                    ? NEGATIVE_INFINITY_KEY
                    : key_create_from_slice(TRUE, user_min_key);
   key max_key = slice_is_null(user_max_key)
                    ? POSITIVE_INFINITY_KEY
                    : key_create_from_slice(TRUE, user_max_key);

   bool32 blocking = notification == SPLINTERDB_NOTIFICATION_BLOCKING;
   splinterdb_notification *completion = notification;
   if (blocking) {
      platform_status status =
         notification_create_blocking(kvs->heap_id, &completion);
      if (!SUCCESS(status)) {
         return platform_status_to_int(status);
      }
   } else if (notification == SPLINTERDB_NOTIFICATION_FIRE_AND_FORGET) {
      // Internal NULL means there is no completion recipient.
      completion = NULL;
   }

   splinterdb_stats_read_lock(kvs);
   platform_status status = core_optimize(
      &kvs->spl, min_key, max_key, full_leaf_compactions, completion);
   splinterdb_stats_read_unlock(kvs);
   if (!SUCCESS(status)) {
      if (blocking) {
         // Rejected submission never acquired the completion reference.
         notification_release_blocking(completion);
         notification_release_blocking(completion);
      }
      return platform_status_to_int(status);
   }

   if (blocking) {
      rc = splinterdb_notification_wait(kvs, completion);
      // Completion may still be pending after a wait error. Its reference
      // retains the object even after this caller releases its ownership.
      notification_release_blocking(completion);
      return rc;
   }
   return 0;
}

MIGHT_HELP int
splinterdb_durable_barrier(splinterdb              *kvs,
                           splinterdb_notification *notification)
{
   int rc = splinterdb_ensure_thread_registered();
   if (rc != 0) {
      return rc;
   }

   platform_assert(kvs != NULL);
   splinterdb_stats_read_lock(kvs);
   platform_status status;
   if (notification == SPLINTERDB_NOTIFICATION_BLOCKING) {
      status = core_durable_barrier(&kvs->spl);
   } else {
      splinterdb_notification *completion =
         notification == SPLINTERDB_NOTIFICATION_FIRE_AND_FORGET ? NULL
                                                                 : notification;
      status = core_durable_barrier_async(&kvs->spl, completion);
   }
   splinterdb_stats_read_unlock(kvs);
   return platform_status_to_int(status);
}

struct splinterdb_iterator {
   core_range_iterator sri;
   platform_status     last_rc;
   const splinterdb   *parent;
   merge_accumulator   materialized_message;
};

static inline bool32
splinterdb_iterator_min_comparison_is_valid(comparison cmp)
{
   return cmp == greater_than || cmp == greater_than_or_equal;
}

static inline bool32
splinterdb_iterator_max_comparison_is_valid(comparison cmp)
{
   return cmp == less_than || cmp == less_than_or_equal;
}

MIGHT_WAIT int
splinterdb_iterator_init_full(
   splinterdb                             *kvs,    // IN
   splinterdb_iterator                   **iter,   // OUT
   const splinterdb_iterator_init_options *options // IN
)
{
   if (options == NULL
       || options->struct_size < sizeof(splinterdb_iterator_init_options))
   {
      return platform_status_to_int(STATUS_BAD_PARAM);
   }
   slice                    user_min_key       = options->lower_limit.key;
   slice                    user_max_key       = options->upper_limit.key;
   slice                    user_start_key     = options->start_position.key;
   splinterdb_key_predicate predicate          = options->predicate;
   void                    *predicate_context  = options->predicate_context;
   slice                    routing_filter_key = options->routing_filter_key;

   // A limit's comparison only matters when it has a key.
   if ((predicate == NULL && !slice_is_null(routing_filter_key))
       || (!slice_is_null(user_min_key)
           && !splinterdb_iterator_min_comparison_is_valid(
              options->lower_limit.cmp))
       || (!slice_is_null(user_max_key)
           && !splinterdb_iterator_max_comparison_is_valid(
              options->upper_limit.cmp)))
   {
      return platform_status_to_int(STATUS_BAD_PARAM);
   }

   int auto_register_rc = splinterdb_ensure_thread_registered();
   if (auto_register_rc != 0) {
      return auto_register_rc;
   }
   splinterdb_stats_read_lock(kvs);

   splinterdb_iterator *it = TYPED_MALLOC(kvs->spl.heap_id, it);
   if (it == NULL) {
      platform_error_log("TYPED_MALLOC error\n");
      splinterdb_stats_read_unlock(kvs);
      return platform_status_to_int(STATUS_NO_MEMORY);
   }
   it->last_rc = STATUS_OK;
   merge_accumulator_init(&it->materialized_message, kvs->spl.heap_id);

   core_range_iterator *range_itor = &(it->sri);
   // NULL_SLICE becomes NULL_KEY, which the core treats as "no key".
   platform_status rc = core_range_iterator_init(
      &kvs->spl,
      range_itor,
      &(const core_range_iterator_init_options){
         .lower_limit =
            make_key_lower_limit(options->lower_limit.cmp,
                                 key_create_from_slice(TRUE, user_min_key)),
         .upper_limit =
            make_key_upper_limit(options->upper_limit.cmp,
                                 key_create_from_slice(TRUE, user_max_key)),
         .start_position    = {.k = key_create_from_slice(TRUE, user_start_key),
                               .backward  = options->start_position.backward,
                               .exclusive = options->start_position.exclusive},
         .predicate         = predicate,
         .predicate_context = predicate_context,
         .routing_filter_key =
            key_create_from_slice(TRUE, routing_filter_key)});
   if (!SUCCESS(rc)) {
      merge_accumulator_deinit(&it->materialized_message);
      platform_free(kvs->spl.heap_id, it);
      splinterdb_stats_read_unlock(kvs);
      return platform_status_to_int(rc);
   }
   it->parent = kvs;

   *iter = it;
   splinterdb_stats_read_unlock(kvs);
   return EXIT_SUCCESS;
}

MIGHT_WAIT void
splinterdb_iterator_deinit(splinterdb_iterator *iter)
{
   splinterdb_assert_thread_registered();
   splinterdb *parent = (splinterdb *)iter->parent;
   splinterdb_stats_read_lock(parent);

   core_range_iterator *range_itor = &(iter->sri);
   core_range_iterator_deinit(range_itor);
   merge_accumulator_deinit(&iter->materialized_message);

   core_handle *spl = range_itor->spl;
   splinterdb_stats_read_unlock(parent);
   platform_free(spl->heap_id, range_itor);
}

_Bool
splinterdb_iterator_valid(splinterdb_iterator *kvi)
{
   if (!SUCCESS(kvi->last_rc)) {
      return FALSE;
   }
   iterator *itor = &(kvi->sri.super);
   return iterator_can_curr(itor);
}

_Bool
splinterdb_iterator_can_prev(splinterdb_iterator *kvi)
{
   if (!SUCCESS(kvi->last_rc)) {
      return FALSE;
   }
   iterator *itor = &(kvi->sri.super);
   return iterator_can_prev(itor);
}

_Bool
splinterdb_iterator_can_next(splinterdb_iterator *kvi)
{
   if (!SUCCESS(kvi->last_rc)) {
      return FALSE;
   }
   iterator *itor = &(kvi->sri.super);
   return iterator_can_next(itor);
}

MIGHT_WAIT void
splinterdb_iterator_next(splinterdb_iterator *kvi)
{
   // Keep an error, such as that of splinterdb_iterator_get_current().
   if (!SUCCESS(kvi->last_rc)) {
      return;
   }
   kvi->last_rc = platform_ensure_thread_registered();
   if (!SUCCESS(kvi->last_rc)) {
      return;
   }

   splinterdb *parent = (splinterdb *)kvi->parent;
   splinterdb_stats_read_lock(parent);
   iterator *itor = &(kvi->sri.super);
   kvi->last_rc   = iterator_next(itor);
   splinterdb_stats_read_unlock(parent);
}

MIGHT_WAIT void
splinterdb_iterator_prev(splinterdb_iterator *kvi)
{
   // Keep an error, such as that of splinterdb_iterator_get_current().
   if (!SUCCESS(kvi->last_rc)) {
      return;
   }
   kvi->last_rc = platform_ensure_thread_registered();
   if (!SUCCESS(kvi->last_rc)) {
      return;
   }

   splinterdb *parent = (splinterdb *)kvi->parent;
   splinterdb_stats_read_lock(parent);
   iterator *itor = &(kvi->sri.super);
   kvi->last_rc   = iterator_prev(itor);
   splinterdb_stats_read_unlock(parent);
}

int
splinterdb_iterator_status(const splinterdb_iterator *iter)
{
   return platform_status_to_int(iter->last_rc);
}

MIGHT_WAIT void
splinterdb_iterator_get_current(splinterdb_iterator *iter,   // IN
                                slice               *outkey, // OUT
                                slice               *value   // OUT
)
{
   splinterdb_assert_thread_registered();
   splinterdb *parent = (splinterdb *)iter->parent;
   splinterdb_stats_read_lock(parent);

   key       result_key;
   message   msg;
   iterator *itor = &(iter->sri.super);

   iterator_curr(itor, &result_key, &msg);
   *outkey = key_slice(result_key);
   if (message_is_blob(msg)) {
      iter->last_rc = message_materialize(msg, &iter->materialized_message);
      *value        = SUCCESS(iter->last_rc)
                         ? merge_accumulator_to_value(&iter->materialized_message)
                         : NULL_SLICE;
   } else {
      *value = message_slice(msg);
   }
   splinterdb_stats_read_unlock(parent);
}

MIGHT_WAIT void
splinterdb_stats_print_insertion(const splinterdb *kvs)
{
   splinterdb_assert_thread_registered();
   splinterdb_stats_read_lock((splinterdb *)kvs);
   core_print_insertion_stats(Platform_default_log_handle,
                              &((splinterdb *)kvs)->spl);
   splinterdb_stats_read_unlock((splinterdb *)kvs);
}

MIGHT_WAIT void
splinterdb_stats_print_lookup(splinterdb *kvs)
{
   splinterdb_assert_thread_registered();
   splinterdb_stats_read_lock(kvs);
   core_print_lookup_stats(Platform_default_log_handle, &kvs->spl);
   splinterdb_stats_read_unlock(kvs);
}

MIGHT_HELP void
splinterdb_stats_reset(splinterdb *kvs)
{
   splinterdb_assert_thread_registered();
   if (!kvs->effective_cfg.use_stats) {
      return;
   }
   splinterdb_stats_write_lock(kvs);
   platform_status rc = task_perform_until_quiescent(&kvs->task_sys);
   if (!SUCCESS(rc)) {
      platform_error_log(
         "splinterdb_stats_reset: failed to quiesce tasks: %s\n",
         platform_status_to_string(rc));
      splinterdb_stats_write_unlock(kvs);
      return;
   }
   core_reset_stats(&kvs->spl);
   trunk_reset_stats(&kvs->spl.trunk_context);
   cache_reset_stats(kvs->spl.cc);
   task_reset_stats(&kvs->task_sys);
   splinterdb_stats_write_unlock(kvs);
}

static void
splinterdb_close_print_stats(splinterdb *kvs)
{
   task_print_stats(&kvs->task_sys);
   splinterdb_stats_print_insertion(kvs);
}

/*
 * -------------------------------------------------------------------------
 * External "APIs" provided mainly to invoke lower-level functions intended
 * for use -ONLY- as testing interfaces.
 * -------------------------------------------------------------------------
 */
void
splinterdb_cache_flush(splinterdb *kvs)
{
   splinterdb_assert_thread_registered();
   splinterdb_stats_read_lock(kvs);
   cache_flush(kvs->spl.cc);
   splinterdb_stats_read_unlock(kvs);
}

bool32
splinterdb_stats_have_readers(const splinterdb *kvs)
{
   for (uint64 i = 0; i < BATCH_RWLOCK_READER_STRIPES; i++) {
      const volatile uint32 *readers =
         &kvs->stats_lock.read_counter[i][SPLINTERDB_STATS_LOCK_IDX];
      if (__atomic_load_n(readers, __ATOMIC_SEQ_CST) != 0) {
         return TRUE;
      }
   }
   return FALSE;
}

platform_heap_id
splinterdb_get_heap_id(const splinterdb *kvs)
{
   return kvs->heap_id;
}

const task_system *
splinterdb_get_task_system_handle(const splinterdb *kvs)
{
   return &kvs->task_sys;
}

const io_handle *
splinterdb_get_io_handle(const splinterdb *kvs)
{
   return kvs->disk->io;
}

const allocator *
splinterdb_get_allocator_handle(const splinterdb *kvs)
{
   return (allocator *)&kvs->allocator_handle;
}

const cache *
splinterdb_get_cache_handle(const splinterdb *kvs)
{
   return (cache *)&kvs->disk->handle;
}

const core_handle *
splinterdb_get_trunk_handle(const splinterdb *kvs)
{
   return &kvs->spl;
}

const memtable_context *
splinterdb_get_memtable_context_handle(const splinterdb *kvs)
{
   return &kvs->spl.mt_ctxt;
}
