// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "platform_assert.h"
#include "platform_status.h"
#include "wait.h"
#include <pthread.h>

typedef struct platform_condvar {
   pthread_mutex_t lock;
   pthread_cond_t  cond;
} platform_condvar;

platform_status
platform_condvar_init(platform_condvar *cv, bool32 process_shared);

MIGHT_WAIT platform_status
platform_condvar_wait(platform_condvar *cv);

// After initialization, locking and notification must succeed. A caller
// must be in a context where it can block and must respect lock ownership.
void
platform_condvar_signal(platform_condvar *cv);

void
platform_condvar_broadcast(platform_condvar *cv);

MIGHT_WAIT ENTERS_LOCK_SECTION static inline void
platform_condvar_lock(platform_condvar *cv)
{
   might_yield();
   int rc = pthread_mutex_lock(&cv->lock);
   platform_assert(rc == 0, "pthread_mutex_lock failed with error %d", rc);
   wait_note_acquired(WAIT_RESOURCE_MUTEX);
}

LEAVES_LOCK_SECTION static inline void
platform_condvar_unlock(platform_condvar *cv)
{
   wait_note_released(WAIT_RESOURCE_MUTEX);
   int rc = pthread_mutex_unlock(&cv->lock);
   platform_assert(rc == 0, "pthread_mutex_unlock failed with error %d", rc);
}

static inline void
platform_condvar_destroy(platform_condvar *cv)
{
   pthread_mutex_destroy(&cv->lock);
   pthread_cond_destroy(&cv->cond);
}
