// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * platform_sharers.h --
 *
 *     Counts the processes which share an object in shared memory, so that the
 *     last one can clean up.
 */

#pragma once

#include "platform_status.h"
#include "platform_threads.h"
#include "wait.h"
#include <pthread.h>

/*
 * The process that creates this is the first sharer. A process forked from a
 * sharer is one too, even if it does not know that. A sharer leaves by calling
 * platform_sharers_leave() or exec(), or by ending in any way.
 *
 * This is part of the object. All sharers have a System V shared memory segment
 * attached, and the kernel counts them. So the count is right even if a process
 * crashes. The kernel finishes the asynchronous I/O of a process that ends
 * before it stops counting it.
 */
typedef struct platform_sharers {
   pthread_mutex_t lock; // held by a process that decides whether to leave
   int             segment_id;
   void           *segment;
   // Those that have registered a thread, and have not called leave().
   uint64           num_users;
   process_counter *counter; // each has its own copy at this address
} platform_sharers;

/* The process must have registered a thread. */
MIGHT_SPIN platform_status
platform_sharers_init(platform_sharers *sharers);

/* Only the last sharer may do this. */
MIGHT_SPIN void
platform_sharers_deinit(platform_sharers *sharers);

/*
 * If two sharers want to leave at the same time, each must wait for the other
 * to decide. If it does not find another one, it is the last. The holder may
 * run tasks, because no task ever needs this lock.
 */
MIGHT_WAIT void
platform_sharers_lock(platform_sharers *sharers);

void
platform_sharers_unlock(platform_sharers *sharers);

/*
 * Returns whether there are other sharers. It may also return TRUE if it cannot
 * tell, so be sure that nothing gets lost if nobody is the last.
 */
bool32
platform_sharers_have_others(const platform_sharers *sharers);

/*
 * Returns whether another process may have used the object, and has not left.
 * If there are no other sharers, then it has ended without leaving.
 */
bool32
platform_sharers_have_other_users(const platform_sharers *sharers);

/*
 * Leaves and unlocks. After that, the last sharer may destroy the object any
 * time.
 */
MIGHT_SPIN void
platform_sharers_leave(platform_sharers *sharers);
