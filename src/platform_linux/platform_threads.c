// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "platform_threads.h"
#include "splinterdb/platform_linux/public_platform.h"
#include "platform_log.h"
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

// xxxpid is valid iff ospid == getpid()
threadid xxxpid;
pid_t    ospid;

static pthread_key_t  thread_registration_key;
static pthread_once_t thread_registration_key_once = PTHREAD_ONCE_INIT;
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

typedef struct pid_allocator {
   volatile uint64 lock;
   uint64          thread_count[MAX_THREADS];
} pid_allocator;

typedef struct thread_invocation {
   CALL_MIGHT_WAIT platform_thread_worker worker;
   void                                  *arg;
} thread_invocation;

typedef struct id_allocator {
   threadid_allocator                tid_allocator;
   pid_allocator                     pid_allocator;
   volatile uint64                   process_event_callback_list_lock;
   process_event_callback_list_node *process_event_callback_list;
   thread_invocation                 thread_invocations[MAX_THREADS];
} id_allocator;

// This will be allocated in shared memory so that it is shared by all
// processes.
static id_allocator *id_alloc = NULL;

static void
thread_registration_after_fork_child(void)
{
   /*
    * The child inherits TLS values, but the parent's thread ID still belongs to
    * the parent in the shared allocator. Force the child through registration.
    */
   xxxtid = INVALID_TID;
   xxxpid = INVALID_TID;
   ospid  = 0;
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
thread_registration_key_init(void)
{
   int ret = pthread_key_create(&thread_registration_key,
                                thread_registration_destructor);
   platform_assert(ret == 0);

   ret = pthread_atfork(NULL, NULL, thread_registration_after_fork_child);
   platform_assert(ret == 0);
}

static platform_status
thread_registration_cleanup_set(void *value)
{
   int ret;

   ret =
      pthread_once(&thread_registration_key_once, thread_registration_key_init);
   if (ret != 0) {
      return CONST_STATUS(ret);
   }

   ret = pthread_setspecific(thread_registration_key, value);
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

   xxxtid = INVALID_TID;
}

/*
 * For the locks that decref_xxxpid() holds while it runs the process
 * termination callbacks, which join threads and so may yield.
 */
MIGHT_WAIT static void
process_lock(volatile uint64 *lock)
{
   yield_waiter waiter = YIELD_WAITER;
   while (__sync_lock_test_and_set(lock, 1)) {
      yield_wait(&waiter);
   }
}

MIGHT_WAIT static platform_status
ensure_xxxpid_is_setup(void)
{
   pid_t myospid = getpid();

   process_lock(&id_alloc->pid_allocator.lock);

   if (myospid == ospid) {
      platform_assert(xxxpid < INVALID_TID);
      id_alloc->pid_allocator.thread_count[xxxpid]++;
      __sync_lock_release(&id_alloc->pid_allocator.lock);
      return STATUS_OK;
   }

   for (int i = 0; i < MAX_THREADS; i++) {
      if (id_alloc->pid_allocator.thread_count[i] == 0) {
         id_alloc->pid_allocator.thread_count[i] = 1;
         xxxpid                                  = i;
         ospid                                   = myospid;
         xxxtid                                  = INVALID_TID;

         break;
      }
   }

   __sync_lock_release(&id_alloc->pid_allocator.lock);

   if (ospid != myospid) {
      platform_error_log("ensure_xxxpid_is_setup: no PID slot available for "
                         "OS pid %d\n",
                         myospid);
      return STATUS_BUSY;
   }

   return STATUS_OK;
}

MIGHT_WAIT static void
decref_xxxpid(void)
{
   process_lock(&id_alloc->pid_allocator.lock);

   platform_assert(xxxpid < INVALID_TID);

   id_alloc->pid_allocator.thread_count[xxxpid]--;
   if (id_alloc->pid_allocator.thread_count[xxxpid] == 0) {

      process_lock(&id_alloc->process_event_callback_list_lock);
      process_event_callback_list_node *current =
         id_alloc->process_event_callback_list;
      while (current != NULL) {
         current->termination(xxxpid, current->arg);
         current = current->next;
      }
      __sync_lock_release(&id_alloc->process_event_callback_list_lock);

      xxxpid = INVALID_TID;
      ospid  = 0;
   }

   __sync_lock_release(&id_alloc->pid_allocator.lock);
}

platform_status
platform_linux_add_process_event_callback(
   process_event_callback_list_node *node)
{
   platform_status rc = id_allocator_init_if_needed();
   if (!SUCCESS(rc)) {
      platform_error_log("platform_linux_add_process_event_callback: "
                         "id allocator init failed: %s\n",
                         platform_status_to_string(rc));
      return rc;
   }

   process_lock(&id_alloc->process_event_callback_list_lock);
   node->next = id_alloc->process_event_callback_list;
   id_alloc->process_event_callback_list = node;
   __sync_lock_release(&id_alloc->process_event_callback_list_lock);
   return STATUS_OK;
}

void
platform_linux_remove_process_event_callback(
   process_event_callback_list_node *node)
{
   process_lock(&id_alloc->process_event_callback_list_lock);

   process_event_callback_list_node *current =
      id_alloc->process_event_callback_list;
   process_event_callback_list_node *prev = NULL;
   while (current != NULL) {
      if (current == node) {
         if (prev == NULL) {
            id_alloc->process_event_callback_list = current->next;
         } else {
            prev->next = current->next;
         }
         break;
      }
      prev    = current;
      current = current->next;
   }

   __sync_lock_release(&id_alloc->process_event_callback_list_lock);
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
   deallocate_threadid(tid);
   decref_xxxpid();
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
