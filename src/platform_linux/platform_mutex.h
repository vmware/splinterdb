// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "splinterdb/platform_linux/public_platform.h"
#include "platform_assert.h"
#include "platform_threads.h"
#include "platform_status.h"
#include "wait.h"

// Thread-specific mutex, with ownership tracking.
typedef struct platform_mutex {
   pthread_mutex_t mutex;
   threadid        owner;
} platform_mutex;

platform_status
platform_mutex_init(platform_mutex    *mu,
                    platform_module_id module_id,
                    platform_heap_id   heap_id);

// After initialization, a mutex operation fails only if the caller misuses the
// mutex. So these assert success instead of returning a status.
void
platform_mutex_destroy(platform_mutex *mu);

MIGHT_WAIT ENTERS_LOCK_SECTION static inline void
platform_mutex_lock(platform_mutex *lock)
{
   might_yield();
   int rc = pthread_mutex_lock(&lock->mutex);
   platform_assert(rc == 0, "pthread_mutex_lock failed with error %d", rc);
   platform_assert(lock->owner == INVALID_TID,
                   "Found an unlocked a mutex with an existing owner:\n"
                   "lock: %p, tid: %lu, owner: %lu\n",
                   lock,
                   platform_get_tid(),
                   lock->owner);
   lock->owner = platform_get_tid();
   wait_note_acquired(WAIT_RESOURCE_MUTEX);
}

LEAVES_LOCK_SECTION static inline void
platform_mutex_unlock(platform_mutex *lock)
{
   platform_assert(lock->owner == platform_get_tid(),
                   "Attempt to unlock a mutex without ownership:\n"
                   "lock: %p, tid: %lu, owner: %lu\n",
                   lock,
                   platform_get_tid(),
                   lock->owner);
   lock->owner = INVALID_TID;
   int rc      = pthread_mutex_unlock(&lock->mutex);
   platform_assert(rc == 0, "pthread_mutex_unlock failed with error %d", rc);
   wait_note_released(WAIT_RESOURCE_MUTEX);
}
