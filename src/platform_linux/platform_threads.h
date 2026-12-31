// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "splinterdb/platform_linux/public_platform.h"
#include "might_wait.h"
#include "platform_status.h"
#include "platform_heap.h"
#include "platform_util.h"
#include <unistd.h>
#include <pthread.h>

/*
 * MAX_THREADS is used primarily for convenience, where allocations made on a
 * per-thread basis create an array with MAX_THREADS items, e.g. the
 * trunk_stats field in trunk_handle. The task subsystem also uses a 64-bit
 * bit-array to track thread IDs in use. This could be changed relatively
 * easily if needed.
 */
#define MAX_THREADS (64)
#define INVALID_TID (MAX_THREADS)


static inline threadid
platform_get_tid()
{
   extern __thread threadid xxxtid;
   return xxxtid;
}

/* The public header cannot use MIGHT_WAIT, so mark these here. */
MIGHT_WAIT int
platform_register_thread(void);

MIGHT_WAIT void
platform_deregister_thread(void);

MIGHT_WAIT static inline platform_status
platform_ensure_thread_registered()
{
   extern __thread threadid xxxtid;

   if (LIKELY(xxxtid != INVALID_TID)) {
      return STATUS_OK;
   }

   return platform_register_thread() == 0 ? STATUS_OK : STATUS_BUSY;
}

/*
 * Returns the calling thread's counts of what it holds, which wait.c uses to
 * check waits. There are NUM_WAIT_RESOURCES of them, all zero when the thread
 * starts. Unregistered threads use them too. If several threads share an OS
 * thread, each needs counts of its own. Only needed if WAIT_CHECKS is set.
 */
uint64 *
platform_get_wait_held(void);

/* This is not part of the platform API.  It is used internally to this platform
 * implementation. Specifically, it is used in laio.c. */
static inline threadid
platform_linux_get_pid()
{
   extern threadid xxxpid;
   return xxxpid;
}

typedef void (*process_event_callback)(threadid, void *);

typedef struct process_event_callback_list_node {
   CALL_MIGHT_WAIT process_event_callback   termination;
   void                                    *arg;
   struct process_event_callback_list_node *next;
} process_event_callback_list_node;

/*
 * Add or remove a callback to run when this process deregisters its last
 * thread. It shuts down something which this process set up for itself, such as
 * its context for I/O, even if that is part of an object which other processes
 * use too.
 *
 * So each process has its own list, and a forked child starts with an empty
 * one. A node may be in shared memory, but only the process that added it may
 * use it.
 *
 * Each callback is removed before it runs. It may wait, but it must not
 * register or create a thread, because that waits until all callbacks are done.
 */
MIGHT_SPIN void
platform_linux_add_process_event_callback(
   process_event_callback_list_node *node);

MIGHT_SPIN void
platform_linux_remove_process_event_callback(
   process_event_callback_list_node *node);

static inline int
platform_get_os_pid()
{
   return getpid();
}

typedef void (*platform_thread_worker)(void *);

typedef pthread_t platform_thread;

MIGHT_WAIT platform_status
platform_thread_create(platform_thread       *thread,
                       bool32                 detached,
                       platform_thread_worker worker,
                       void                  *arg,
                       platform_heap_id       heap_id);

MIGHT_WAIT platform_status
platform_thread_join(platform_thread *thread);

threadid
platform_num_threads(void);
