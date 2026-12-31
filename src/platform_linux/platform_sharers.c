// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "platform_sharers.h"
#include "platform_assert.h"
#include "platform_log.h"
#include "platform_typed_alloc.h"
#include <errno.h>
#include <string.h>
#include <sys/ipc.h>
#include <sys/shm.h>

platform_status
platform_sharers_init(platform_sharers *sharers)
{
   process_counter *counter = TYPED_MALLOC(PROCESS_PRIVATE_HEAP_ID, counter);
   if (counter == NULL) {
      return STATUS_NO_MEMORY;
   }

   // Anyone may ask for the count, because a sharer may change its user.
   int id = shmget(IPC_PRIVATE, 1, IPC_CREAT | 0444);
   if (id == -1) {
      platform_status rc = CONST_STATUS(errno);
      platform_error_log("shmget() failed: %s\n",
                         platform_status_to_string(rc));
      platform_free(PROCESS_PRIVATE_HEAP_ID, counter);
      return rc;
   }
   void           *segment = shmat(id, NULL, SHM_RDONLY);
   platform_status rc      = STATUS_OK;
   if (segment == (void *)-1) {
      rc = CONST_STATUS(errno);
      platform_error_log("shmat() failed: %s\n", platform_status_to_string(rc));
   }
   // The segment now exists for as long as it is attached.
   int ret = shmctl(id, IPC_RMID, NULL);
   platform_assert(ret == 0, "shmctl() failed: %s", strerror(errno));
   if (!SUCCESS(rc)) {
      platform_free(PROCESS_PRIVATE_HEAP_ID, counter);
      return rc;
   }
   sharers->segment_id = id;
   sharers->segment    = segment;

   // If a process dies while it holds the lock, the others can go on.
   pthread_mutexattr_t attr;
   ret = pthread_mutexattr_init(&attr);
   platform_assert(ret == 0);
   ret = pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
   platform_assert(ret == 0);
   ret = pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);
   platform_assert(ret == 0);
   ret = pthread_mutex_init(&sharers->lock, &attr);
   platform_assert(ret == 0);
   ret = pthread_mutexattr_destroy(&attr);
   platform_assert(ret == 0);

   sharers->num_users     = 0;
   sharers->counter       = counter;
   counter->num_processes = &sharers->num_users;
   platform_add_process_counter(counter);
   return STATUS_OK;
}

MIGHT_SPIN static void
sharers_detach(platform_sharers *sharers)
{
   // The others need this pointer for their own copy.
   process_counter *counter = sharers->counter;
   platform_remove_process_counter(counter);
   platform_free(PROCESS_PRIVATE_HEAP_ID, counter);
   int ret = shmdt(sharers->segment);
   platform_assert(ret == 0, "shmdt() failed: %s", strerror(errno));
}

void
platform_sharers_deinit(platform_sharers *sharers)
{
   sharers_detach(sharers);
   int ret = pthread_mutex_destroy(&sharers->lock);
   platform_assert(ret == 0, "pthread_mutex_destroy() failed: %d", ret);
}

void
platform_sharers_lock(platform_sharers *sharers)
{
   might_yield();
   int ret = pthread_mutex_lock(&sharers->lock);
   if (ret == EOWNERDEAD) {
      // The process that held it has left by dying, so there is nothing to fix.
      ret = pthread_mutex_consistent(&sharers->lock);
   }
   platform_assert(ret == 0, "pthread_mutex_lock() failed: %d", ret);
}

void
platform_sharers_unlock(platform_sharers *sharers)
{
   int ret = pthread_mutex_unlock(&sharers->lock);
   platform_assert(ret == 0, "pthread_mutex_unlock() failed: %d", ret);
}

bool32
platform_sharers_have_others(const platform_sharers *sharers)
{
   struct shmid_ds info;
   if (shmctl(sharers->segment_id, IPC_STAT, &info) != 0) {
      platform_error_log("Cannot tell how many processes share a database: "
                         "shmctl() failed: %s\n",
                         strerror(errno));
      return TRUE;
   }
   return 1 < info.shm_nattch;
}

bool32
platform_sharers_have_other_users(const platform_sharers *sharers)
{
   return 1 < __atomic_load_n(&sharers->num_users, __ATOMIC_ACQUIRE);
}

void
platform_sharers_leave(platform_sharers *sharers)
{
   sharers_detach(sharers);
   platform_sharers_unlock(sharers);
}
