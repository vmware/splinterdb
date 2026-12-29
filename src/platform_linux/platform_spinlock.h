// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "platform_assert.h"
#include "platform_status.h"
#include "wait.h"
#include <pthread.h>

// Spin lock
typedef pthread_spinlock_t platform_spinlock;

static inline platform_status
platform_spinlock_init(platform_spinlock *lock)
{
   int ret;

   // Init spinlock so it can be shared between processes, if so configured
   ret = pthread_spin_init(lock, PTHREAD_PROCESS_SHARED);
   return CONST_STATUS(ret);
}

// After initialization, a spinlock operation fails only if the caller misuses
// the lock. So these assert success instead of returning a status.
static inline void
platform_spinlock_destroy(platform_spinlock *lock)
{
   int rc = pthread_spin_destroy(lock);
   platform_assert(rc == 0, "pthread_spin_destroy failed with error %d", rc);
}

ENTERS_SPIN_SECTION IMPLEMENTS_LOCK static inline void
platform_spin_lock(platform_spinlock *lock)
{
   might_spin();
   int rc = pthread_spin_lock(lock);
   platform_assert(rc == 0, "pthread_spin_lock failed with error %d", rc);
   wait_note_acquired(WAIT_RESOURCE_SPIN_LOCK);
}

LEAVES_SPIN_SECTION IMPLEMENTS_LOCK static inline void
platform_spin_unlock(platform_spinlock *lock)
{
   wait_note_released(WAIT_RESOURCE_SPIN_LOCK);
   int rc = pthread_spin_unlock(lock);
   platform_assert(rc == 0, "pthread_spin_unlock failed with error %d", rc);
}
