// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "platform_threads.h"
#include "splinterdb/platform_linux/public_platform.h"
#include "platform_log.h"
#include "platform_spinlock.h"
#include "wait.h"
#include <sys/mman.h>
#include <errno.h>
#include <string.h>

__thread threadid xxxtid = INVALID_TID;

#if WAIT_CHECKS

static __thread uint64 wait_held[NUM_WAIT_RESOURCES];

uint64 *
platform_get_wait_held(void)
{
   return wait_held;
}

#endif // WAIT_CHECKS

// The slot of this process, or INVALID_TID if none of its threads is
// registered.
threadid xxxpid = INVALID_TID;

/*
 * The rest of what this process keeps about itself. A forked child starts over,
 * because it has none of its parent's threads and none of its I/O contexts.
 */
typedef struct process_state {
   platform_spinlock lock;
   // The registered threads, and those that are about to start.
   uint64 num_threads;
   // The last thread has gone, and the callbacks are running.
   bool32                            terminating;
   process_event_callback_list_node *callbacks;
} process_state;

static process_state this_process;

static pthread_once_t process_init_once_control = PTHREAD_ONCE_INIT;
static pthread_key_t  thread_registration_key;
static char           thread_registration_key_value;


/****************************************
 * Thread ID allocation and management  *
 ****************************************/

/*
 * bitmask used for allocating thread id's.
 * If a bit is set to 0, it means we have an in use thread id for that
 * particular position, 1 means it is unset and that thread id is available
 * for use.
 */
typedef struct threadid_allocator {
   volatile uint64 bitmask_lock;
   uint64          available_tids[(MAX_THREADS + 63) / 64];
   // number of threads allocated so far.
   threadid num_threads;
} threadid_allocator;

// Has no lock, so a process that dies cannot leave one locked for the others.
typedef struct pid_allocator {
   bool32 in_use[MAX_THREADS];
} pid_allocator;

typedef struct thread_invocation {
   CALL_MIGHT_WAIT platform_thread_worker worker;
   void                                  *arg;
} thread_invocation;

typedef struct id_allocator {
   threadid_allocator tid_allocator;
   pid_allocator      pid_allocator;
   thread_invocation  thread_invocations[MAX_THREADS];
} id_allocator;

// This will be allocated in shared memory so that it is shared by all
// processes.
static id_allocator *id_alloc = NULL;

static void
process_state_init(void)
{
   ZERO_STRUCT(this_process);
   platform_status rc = platform_spinlock_init(&this_process.lock);
   platform_assert_status_ok(rc);
}

static void
process_after_fork_child(void)
{
   /*
    * The child inherits TLS values, but the parent's thread ID still belongs to
    * the parent in the shared allocator. Force the child through registration.
    */
   xxxtid = INVALID_TID;
   xxxpid = INVALID_TID;
   // Another thread of the parent may have held the lock.
   process_state_init();
}

MIGHT_WAIT static void
thread_registration_destructor(void *arg)
{
   (void)arg;

   if (xxxtid != INVALID_TID) {
      platform_deregister_thread();
   }
}

static void
process_init_once(void)
{
   process_state_init();

   int ret = pthread_key_create(&thread_registration_key,
                                thread_registration_destructor);
   platform_assert(ret == 0);

   ret = pthread_atfork(NULL, NULL, process_after_fork_child);
   platform_assert(ret == 0);
}

static platform_status
thread_registration_cleanup_set(void *value)
{
   int ret = pthread_setspecific(thread_registration_key, value);
   return CONST_STATUS(ret);
}

static platform_status
thread_registration_cleanup_arm(void)
{
   return thread_registration_cleanup_set(&thread_registration_key_value);
}

static void
thread_registration_cleanup_disarm(void)
{
   platform_status rc = thread_registration_cleanup_set(NULL);
   platform_assert_status_ok(rc);
}

/*
 * task_init_tid_bitmask() - Initialize the global bitmask of active threads
 * in the task system structure to indicate that no threads are currently
 * active.
 */
static platform_status
id_allocator_init_if_needed(void)
{
   // Do this first, so that a forked child starts over all that follows.
   int ret = pthread_once(&process_init_once_control, process_init_once);
   if (ret != 0) {
      return CONST_STATUS(ret);
   }

   if (id_alloc == NULL) {
      id_allocator *my_id_alloc = NULL;
      my_id_alloc               = mmap(NULL,
                         sizeof(id_allocator),
                         PROT_READ | PROT_WRITE,
                         MAP_SHARED | MAP_ANONYMOUS,
                         -1,
                         0);
      if (my_id_alloc == MAP_FAILED) {
         platform_error_log("id_allocator_init_if_needed: mmap failed for "
                            "id allocator: %s\n",
                            strerror(errno));
         return STATUS_NO_MEMORY;
      }
      memset(my_id_alloc, 0x00, sizeof(id_allocator));
      memset(my_id_alloc->tid_allocator.available_tids,
             0xFF,
             sizeof(my_id_alloc->tid_allocator.available_tids));
      if (!__sync_bool_compare_and_swap(&id_alloc, NULL, my_id_alloc)) {
         munmap(my_id_alloc, sizeof(id_allocator));
      }
   }
   return STATUS_OK;
}

/*
 * Allocate a threadid.  Returns INVALID_TID when no tid is available.
 */
MIGHT_SPIN static threadid
allocate_threadid()
{
   threadid tid         = INVALID_TID;
   uint64  *tid_bitmask = id_alloc->tid_allocator.available_tids;
   uint64   old_bitmask;
   uint64   new_bitmask;

   while (__sync_lock_test_and_set(&id_alloc->tid_allocator.bitmask_lock, 1)) {
      spin_wait();
   }

   int    i;
   uint64 pos = 0;
   for (i = 0; pos == 0 && i < (MAX_THREADS + 63) / 64; i++) {
      old_bitmask = tid_bitmask[i];
      // first bit set to 1 starting from LSB.
      pos = __builtin_ffsl(old_bitmask);
   }

   if (pos == 0) {
      __sync_lock_release(&id_alloc->tid_allocator.bitmask_lock);
      platform_error_log("No thread id available");
      return INVALID_TID;
   }

   i--;

   // builtin_ffsl returns the position plus 1.
   tid = pos - 1;
   // set bit at that position to 0, indicating in use.
   new_bitmask = (old_bitmask & ~(1ULL << tid));
   int r       = __sync_bool_compare_and_swap(
      &id_alloc->tid_allocator.available_tids[i], old_bitmask, new_bitmask);
   platform_assert(r);

   __sync_lock_release(&id_alloc->tid_allocator.bitmask_lock);

   tid += i * 64;

   // Invariant: we have successfully allocated tid

   // atomically increment the num_threads.
   uint64 tmp = __sync_fetch_and_add(&id_alloc->tid_allocator.num_threads, 1);
   platform_assert(tmp < MAX_THREADS);

   return tid;
}

/*
 * De-registering a task frees up the thread's index so that it can be
 * re-used.
 */
MIGHT_SPIN static void
deallocate_threadid(threadid tid)
{
   uint64 *tid_bitmask = id_alloc->tid_allocator.available_tids;

   while (__sync_lock_test_and_set(&id_alloc->tid_allocator.bitmask_lock, 1)) {
      spin_wait();
   }

   uint64 bitmask_val = tid_bitmask[tid / 64];

   // Ensure that caller is only clearing for a thread that's in-use.
   platform_assert(!(bitmask_val & (1ULL << (tid % 64))),
                   "Thread [%lu] is expected to be in-use. Bitmap: 0x%lx",
                   tid,
                   bitmask_val);

   // set bit back to 1 to indicate a free slot.
   uint64 tmp_bitmask = tid_bitmask[tid / 64];
   uint64 new_value   = tmp_bitmask | (1ULL << (tid % 64));
   while (!__sync_bool_compare_and_swap(
      tid_bitmask + tid / 64, tmp_bitmask, new_value))
   {
      tmp_bitmask = tid_bitmask[tid / 64];
      new_value   = tmp_bitmask | (1ULL << (tid % 64));
   }

   __sync_lock_release(&id_alloc->tid_allocator.bitmask_lock);

   // atomically decrement the num_threads.
   uint64 tmp = __sync_fetch_and_sub(&id_alloc->tid_allocator.num_threads, 1);
   platform_assert(0 < tmp);
}

/* Returns INVALID_TID if no slot is available. */
static threadid
allocate_pid(void)
{
   for (threadid pid = 0; pid < MAX_THREADS; pid++) {
      bool32 in_use = FALSE;
      if (__atomic_compare_exchange_n(&id_alloc->pid_allocator.in_use[pid],
                                      &in_use,
                                      TRUE,
                                      FALSE,
                                      __ATOMIC_ACQUIRE,
                                      __ATOMIC_RELAXED))
      {
         return pid;
      }
   }
   return INVALID_TID;
}

static void
deallocate_pid(threadid pid)
{
   __atomic_store_n(
      &id_alloc->pid_allocator.in_use[pid], FALSE, __ATOMIC_RELEASE);
}

MIGHT_WAIT static platform_status
ensure_xxxpid_is_setup(void)
{
   platform_status rc     = STATUS_OK;
   yield_waiter    waiter = YIELD_WAITER;

   platform_spin_lock(&this_process.lock);
   while (this_process.terminating) {
      platform_spin_unlock(&this_process.lock);
      yield_wait(&waiter);
      platform_spin_lock(&this_process.lock);
   }

   if (this_process.num_threads == 0) {
      xxxpid = allocate_pid();
   }
   if (xxxpid == INVALID_TID) {
      rc = STATUS_BUSY;
   } else {
      this_process.num_threads++;
   }
   platform_spin_unlock(&this_process.lock);

   if (!SUCCESS(rc)) {
      platform_error_log("ensure_xxxpid_is_setup: no PID slot available for "
                         "OS pid %d\n",
                         platform_get_os_pid());
   }
   return rc;
}

/* Removes and returns a callback, or NULL if there is none. */
MIGHT_SPIN static process_event_callback_list_node *
take_callback(void)
{
   platform_spin_lock(&this_process.lock);
   process_event_callback_list_node *node = this_process.callbacks;
   if (node != NULL) {
      this_process.callbacks = node->next;
   }
   platform_spin_unlock(&this_process.lock);
   return node;
}

/*
 * If this was the last thread of the process, run the callbacks, and then give
 * back the slot of the process.
 */
MIGHT_WAIT static void
decref_xxxpid(void)
{
   platform_spin_lock(&this_process.lock);
   platform_assert(xxxpid < INVALID_TID && 0 < this_process.num_threads);
   this_process.num_threads--;
   this_process.terminating = this_process.num_threads == 0;
   bool32 terminating       = this_process.terminating;
   platform_spin_unlock(&this_process.lock);

   if (!terminating) {
      return;
   }

   // These wait for I/O and for threads to end, so do not hold the lock.
   process_event_callback_list_node *node;
   while ((node = take_callback()) != NULL) {
      node->termination(xxxpid, node->arg);
   }

   platform_spin_lock(&this_process.lock);
   deallocate_pid(xxxpid);
   xxxpid                   = INVALID_TID;
   this_process.terminating = FALSE;
   platform_spin_unlock(&this_process.lock);
}

void
platform_linux_add_process_event_callback(
   process_event_callback_list_node *node)
{
   platform_assert(xxxpid < INVALID_TID,
                   "A process without registered threads cannot add a "
                   "callback\n");

   platform_spin_lock(&this_process.lock);
   node->next             = this_process.callbacks;
   this_process.callbacks = node;
   platform_spin_unlock(&this_process.lock);
}

void
platform_linux_remove_process_event_callback(
   process_event_callback_list_node *node)
{
   platform_spin_lock(&this_process.lock);
   process_event_callback_list_node **link = &this_process.callbacks;
   while (*link != node) {
      platform_assert(*link != NULL, "This process has no such callback\n");
      link = &(*link)->next;
   }
   *link = node->next;
   platform_spin_unlock(&this_process.lock);
}

/******************************************************************************
 * Registering/deregistering threads.
 ******************************************************************************/

/*
 * platform_deregister_thread() - Deregister an active thread.
 *
 * Deregistration involves clearing the thread ID (index) for this thread.
 */
void
platform_deregister_thread()
{
   threadid tid = platform_get_tid();

   platform_assert(tid != INVALID_TID,
                   "Error! Attempt to deregister unregistered thread.\n");

   thread_registration_cleanup_disarm();
   // This may run callbacks, so keep the thread ID until it is done.
   decref_xxxpid();
   deallocate_threadid(tid);
   xxxtid = INVALID_TID;
}

MIGHT_WAIT static void
thread_registration_cleanup_function(void *arg)
{
   (void)arg;

   if (xxxtid == INVALID_TID) {
      platform_error_log("Thread registration cleanup function called for "
                         "unregistered thread %lu",
                         xxxtid);
   } else {
      platform_deregister_thread();
   }
}

/*
 * platform_register_thread(): Register this new thread.
 *
 * Registration implies:
 *  - Acquire a new thread ID (index) for this to-be-active thread
 */
int
platform_register_thread(void)
{
   platform_status status;
   threadid        thread_tid = xxxtid;

   // Before registration, all SplinterDB threads' tid will be its default
   // value; i.e. INVALID_TID.
   platform_assert(thread_tid == INVALID_TID,
                   "Attempt to register thread that is already "
                   "registered as thread %lu\n",
                   thread_tid);

   status = id_allocator_init_if_needed();
   if (!SUCCESS(status)) {
      platform_error_log("platform_register_thread: id allocator init failed: "
                         "%s\n",
                         platform_status_to_string(status));
      return -1;
   }

   status = ensure_xxxpid_is_setup();
   if (!SUCCESS(status)) {
      platform_error_log("platform_register_thread: PID setup failed: %s\n",
                         platform_status_to_string(status));
      return -1;
   }

   thread_tid = allocate_threadid();
   // Unavailable threads is a temporary state that could go away.
   if (thread_tid == INVALID_TID) {
      decref_xxxpid();
      platform_error_log("platform_register_thread: thread id allocation "
                         "failed\n");
      return -1;
   }

   platform_assert(thread_tid < MAX_THREADS);
   xxxtid = thread_tid;

   status = thread_registration_cleanup_arm();
   if (!SUCCESS(status)) {
      deallocate_threadid(thread_tid);
      xxxtid = INVALID_TID;
      decref_xxxpid();
      platform_error_log("platform_register_thread: cleanup arm failed: %s\n",
                         platform_status_to_string(status));
      return -1;
   }

   return 0;
}


/******************************************************************************
 * Thread creation and joining.
 ******************************************************************************/

MIGHT_WAIT static void *
thread_worker_function(void *arg)
{
   pthread_cleanup_push(thread_registration_cleanup_function, NULL);
   thread_invocation *thread_inv = (thread_invocation *)arg;
   threadid           tid        = thread_inv - id_alloc->thread_invocations;
   xxxtid                        = tid;
   platform_status rc            = thread_registration_cleanup_arm();
   platform_assert_status_ok(rc);
   thread_inv->worker(thread_inv->arg);
   pthread_cleanup_pop(1);
   return NULL;
}

/*
 * platform_thread_create() - External interface to create a Splinter thread.
 */
platform_status
platform_thread_create(platform_thread       *thread,
                       bool32                 detached,
                       platform_thread_worker worker,
                       void                  *arg,
                       platform_heap_id       heap_id)
{
   int ret;

   platform_status rc = id_allocator_init_if_needed();
   if (!SUCCESS(rc)) {
      platform_error_log("platform_thread_create: id allocator init failed: "
                         "%s\n",
                         platform_status_to_string(rc));
      return rc;
   }

   rc = ensure_xxxpid_is_setup();
   if (!SUCCESS(rc)) {
      platform_error_log("platform_thread_create: PID setup failed: %s\n",
                         platform_status_to_string(rc));
      return rc;
   }

   // We allocate the threadid here, rather than in the thread_worker_function,
   // so that we can report an error if the threadid allocation fails.
   threadid tid = allocate_threadid();
   if (tid == INVALID_TID) {
      decref_xxxpid();
      platform_error_log("platform_thread_create: thread id allocation "
                         "failed\n");
      return STATUS_BUSY;
   }
   thread_invocation *thread_inv = &id_alloc->thread_invocations[tid];
   thread_inv->worker            = worker;
   thread_inv->arg               = arg;

   ret = pthread_create(thread, NULL, thread_worker_function, thread_inv);
   if (ret != 0) {
      deallocate_threadid(tid);
      decref_xxxpid();
      platform_error_log("platform_thread_create: pthread_create failed: "
                         "%s\n",
                         strerror(ret));
      return STATUS_NO_MEMORY;
   }

   return CONST_STATUS(ret);
}

platform_status
platform_thread_join(platform_thread *thread)
{
   int   ret;
   void *retval;

   ret = pthread_join(*thread, &retval);

   return CONST_STATUS(ret);
}

threadid
platform_num_threads(void)
{
   platform_status rc = id_allocator_init_if_needed();
   if (!SUCCESS(rc)) {
      platform_error_log("platform_num_threads: id allocator init failed: %s\n",
                         platform_status_to_string(rc));
      return 0;
   }

   return __atomic_load_n(&id_alloc->tid_allocator.num_threads,
                          __ATOMIC_RELAXED);
}
