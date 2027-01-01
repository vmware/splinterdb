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
 * Registration still uses a bounded ID allocator. Task workers, blocking
 * wait guards, WAL participants and process I/O contexts depend on it.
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

/*
 * Like platform_register_thread(), but says why it failed: STATUS_BUSY if there
 * are too many threads, STATUS_NOTSUP because of platform_forbid_fork().
 */
MIGHT_WAIT platform_status
platform_try_register_thread(void);

/*
 * Borrow at least size bytes of uninitialized, cache-line-aligned storage
 * from the calling registered logical thread. The storage must follow that
 * thread across yields and migration. Nested acquisitions are independent.
 * Release on the same thread in reverse order, before deregistration. No
 * buffer or reference to it may be shared with another thread or process.
 * On failure *scratch is NULL and earlier acquisitions remain valid.
 */
platform_status
platform_thread_scratch_acquire(size_t size, void **scratch);

void
platform_thread_scratch_release(void *scratch);

MIGHT_WAIT static inline platform_status
platform_ensure_thread_registered()
{
   extern __thread threadid xxxtid;

   if (LIKELY(xxxtid != INVALID_TID)) {
      return STATUS_OK;
   }

   return platform_try_register_thread();
}

/*
 * A forked child has none of its parent's threads, and only a copy of its
 * private memory, but it shares its cache and its files. So it must not use a
 * database which its parent has in private memory. While such a database is
 * open, forbid fork(). That does not make fork() fail, because the child may
 * just want to call exec(). But no thread of the child, or of a process forked
 * from it, can ever register.
 */
MIGHT_SPIN void
platform_forbid_fork(void);

MIGHT_SPIN void
platform_allow_fork(void);

/*
 * How often this process has forked, including how often its parent had when it
 * forked this process, and so on. Something in shared memory which was created
 * when this was the same is not shared with any other process.
 */
uint64
platform_get_num_forks(void);

/*
 * Identifies the calling process among all that share memory with it. Unlike
 * the ID that the OS gives it, no other process ever gets this one. It must
 * have registered a thread.
 */
uint64
platform_get_process_number(void);

/*
 * Counts the processes which have something in shared memory open. Adding this
 * counts the calling process, and removing it stops that. A forked child gets a
 * copy, because it has open what its parent has. But it is only counted from
 * the moment when it registers a thread. A process that ends is not removed.
 *
 * This must be in private memory, so that each process has its own.
 */
typedef struct process_counter {
   uint64                 *num_processes; // in shared memory
   struct process_counter *next;
} process_counter;

MIGHT_SPIN void
platform_add_process_counter(process_counter *counter);

MIGHT_SPIN void
platform_remove_process_counter(process_counter *counter);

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

/*
 * Add or remove a callback to run when this process calls exit(), if it may
 * share something with other processes. exit() ends all threads wherever they
 * are. So this stops those that may hold something which the others wait for.
 *
 * Removing returns FALSE if this process has not added the callback, or if it
 * has run already.
 */
MIGHT_SPIN void
platform_add_atexit_callback(process_event_callback_list_node *node);

MIGHT_SPIN bool32
platform_remove_atexit_callback(process_event_callback_list_node *node);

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
