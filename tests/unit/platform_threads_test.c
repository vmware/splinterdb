// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * platform_threads_test.c --
 *
 *  Validate platform thread registration state that is not covered by task
 *  system tests.
 * -----------------------------------------------------------------------------
 */

#include <sys/wait.h>
#include <unistd.h>

#include "ctest.h" // This is required for all test-case files.
#include "platform_threads.h"
#include "unit_tests.h"

enum {
   CHILD_OK = 0,
   CHILD_REGISTER_FAILED,
   CHILD_INVALID_TID_AFTER_REGISTER,
   CHILD_INVALID_PID_AFTER_REGISTER,
   CHILD_TID_LEAKED_AFTER_DEREGISTER,
   CHILD_PID_LEAKED_AFTER_DEREGISTER,
   CHILD_BAD_SCRATCH,
   CHILD_FUNCTION_RETURNED,
};

typedef void (*forked_child_fn)(void);

static const char *
child_status_to_string(int status)
{
   switch (status) {
      case CHILD_OK:
         return "ok";
      case CHILD_REGISTER_FAILED:
         return "register failed";
      case CHILD_INVALID_TID_AFTER_REGISTER:
         return "invalid tid after register";
      case CHILD_INVALID_PID_AFTER_REGISTER:
         return "invalid pid after register";
      case CHILD_TID_LEAKED_AFTER_DEREGISTER:
         return "tid leaked after deregister";
      case CHILD_PID_LEAKED_AFTER_DEREGISTER:
         return "pid leaked after deregister";
      case CHILD_BAD_SCRATCH:
         return "invalid scratch state after fork";
      case CHILD_FUNCTION_RETURNED:
         return "child function returned";
      default:
         return "unknown child status";
   }
}

static void
child_register_and_check_ids(void)
{
   int rc = platform_register_thread();
   if (rc != 0) {
      _exit(CHILD_REGISTER_FAILED);
   }

   if (platform_get_tid() == INVALID_TID) {
      platform_deregister_thread();
      _exit(CHILD_INVALID_TID_AFTER_REGISTER);
   }

   if (platform_linux_get_pid() >= MAX_THREADS) {
      platform_deregister_thread();
      _exit(CHILD_INVALID_PID_AFTER_REGISTER);
   }
}

static void
register_and_deregister_in_child(void)
{
   child_register_and_check_ids();

   platform_deregister_thread();

   if (platform_get_tid() != INVALID_TID) {
      _exit(CHILD_TID_LEAKED_AFTER_DEREGISTER);
   }

   if (platform_linux_get_pid() != INVALID_TID) {
      _exit(CHILD_PID_LEAKED_AFTER_DEREGISTER);
   }

   _exit(CHILD_OK);
}

static void
register_and_exit_in_child(void)
{
   child_register_and_check_ids();

   pthread_exit(NULL);
}

static void
wait_for_child(pid_t pid, uint64 iteration)
{
   int   status = 0;
   pid_t waited = waitpid(pid, &status, 0);
   ASSERT_EQUAL(pid, waited, "waitpid failed for child %d", pid);

   ASSERT_TRUE(WIFEXITED(status),
               "child %d exited abnormally; signal=%d",
               pid,
               WIFSIGNALED(status) ? WTERMSIG(status) : 0);
   ASSERT_EQUAL(CHILD_OK,
                WEXITSTATUS(status),
                "child %d failed on iteration %lu: %s",
                pid,
                iteration,
                child_status_to_string(WEXITSTATUS(status)));
}

static void
assert_parent_registration_unchanged(threadid parent_tid, threadid parent_pid)
{
   ASSERT_EQUAL(parent_tid, platform_get_tid());
   ASSERT_EQUAL(parent_pid, platform_linux_get_pid());
   ASSERT_EQUAL(1, platform_num_threads());
}

static void
churn_forked_children(forked_child_fn child_fn)
{
   threadid parent_tid = platform_get_tid();
   threadid parent_pid = platform_linux_get_pid();

   ASSERT_TRUE(parent_tid < MAX_THREADS);
   ASSERT_TRUE(parent_pid < MAX_THREADS);
   ASSERT_EQUAL(1, platform_num_threads());

   /*
    * The parent holds one TID/PID slot. If child cleanup leaks either kind of
    * slot, sequential children will exhaust the remaining slots before this
    * loop completes.
    */
   for (uint64 i = 0; i < MAX_THREADS + 1; i++) {
      pid_t pid = fork();
      ASSERT_TRUE(pid >= 0, "fork failed on iteration %lu", i);

      if (pid == 0) {
         child_fn();
         _exit(CHILD_FUNCTION_RETURNED);
      }

      wait_for_child(pid, i);
      assert_parent_registration_unchanged(parent_tid, parent_pid);
   }
}

CTEST_DATA(platform_threads){};

CTEST_SETUP(platform_threads)
{
   ASSERT_EQUAL(0, platform_register_thread());
}

CTEST_TEARDOWN(platform_threads)
{
   platform_deregister_thread();
}

CTEST2(platform_threads, scratch_grows_and_reuses_largest_buffer)
{
   (void)data;
   void *scratch;
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(4096, &scratch)));
   ASSERT_EQUAL_U(0, (uintptr_t)scratch % PLATFORM_CACHELINE_SIZE);
   platform_thread_scratch_release(scratch);

   void *outer;
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(65536, &outer)));
   ASSERT_EQUAL_U(0, (uintptr_t)outer % PLATFORM_CACHELINE_SIZE);
   memset(outer, 0xa5, 65536);
   void *inner;
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(123, &inner)));
   ASSERT_TRUE(inner != outer);
   ASSERT_EQUAL_U(0, (uintptr_t)inner % PLATFORM_CACHELINE_SIZE);
   memset(inner, 0x5a, 123);
   platform_thread_scratch_release(inner);
   ASSERT_EQUAL(0xa5, ((uint8 *)outer)[0]);
   ASSERT_EQUAL(0xa5, ((uint8 *)outer)[65535]);
   platform_thread_scratch_release(outer);

   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(4096, &scratch)));
   ASSERT_TRUE(scratch == outer);
   platform_thread_scratch_release(scratch);
}

CTEST2(platform_threads, scratch_rejects_invalid_size_and_unregistered_thread)
{
   (void)data;
   void *scratch = data;
   ASSERT_TRUE(STATUS_IS_EQ(platform_thread_scratch_acquire(0, &scratch),
                            STATUS_BAD_PARAM));
   ASSERT_NULL(scratch);
   ASSERT_TRUE(STATUS_IS_EQ(platform_thread_scratch_acquire(SIZE_MAX, &scratch),
                            STATUS_NO_MEMORY));
   ASSERT_NULL(scratch);
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(4096, &scratch)));
   platform_thread_scratch_release(scratch);
   platform_deregister_thread();
   platform_status rc = platform_thread_scratch_acquire(4096, &scratch);
   ASSERT_EQUAL(0, platform_register_thread());
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_BAD_PARAM));
   ASSERT_NULL(scratch);
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(4096, &scratch)));
   platform_thread_scratch_release(scratch);
}

#if PLATFORM_MEMORY_FAULT_INJECTION
CTEST2(platform_threads, scratch_allocation_failure_preserves_existing_buffers)
{
   (void)data;
   void *small;
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(4096, &small)));
   platform_thread_scratch_release(small);

   platform_memory_fault_config saved;
   platform_memory_fault_config_get(&saved);
   platform_memory_fault_config fault = {
      .mode         = PLATFORM_MEMORY_FAULT_RANGE,
      .range_start  = 1,
      .range_count  = 2,
      .max_failures = 2,
   };
   platform_memory_fault_config_set(&fault);
   platform_memory_fault_enable();
   void           *larger, *outer, *inner;
   platform_status grow  = platform_thread_scratch_acquire(8192, &larger);
   platform_status reuse = platform_thread_scratch_acquire(4096, &outer);
   platform_status nest  = platform_thread_scratch_acquire(4096, &inner);
   platform_memory_fault_disable();
   platform_memory_fault_config_set(&saved);

   ASSERT_TRUE(STATUS_IS_EQ(grow, STATUS_NO_MEMORY));
   ASSERT_NULL(larger);
   ASSERT_TRUE(SUCCESS(reuse));
   ASSERT_TRUE(outer == small);
   ASSERT_TRUE(STATUS_IS_EQ(nest, STATUS_NO_MEMORY));
   ASSERT_NULL(inner);
   platform_thread_scratch_release(outer);
}
#endif

static void *
scratch_worker(void *arg)
{
   void *scratch;
   if (platform_register_thread() != 0
       || !SUCCESS(platform_thread_scratch_acquire(4096, &scratch)))
   {
      return NULL;
   }
   memset(scratch, 0x5a, 4096);
   platform_thread_scratch_release(scratch);
   // Exercise the thread-exit destructor with an idle buffer.
   return arg;
}

CTEST2(platform_threads, scratch_is_private_and_cleaned_up_on_thread_exit)
{
   void *outer;
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(4096, &outer)));
   memset(outer, 0xa5, 4096);
   for (int i = 0; i < 4; i++) {
      pthread_t thread;
      ASSERT_EQUAL(0, pthread_create(&thread, NULL, scratch_worker, data));
      void *result;
      ASSERT_EQUAL(0, pthread_join(thread, &result));
      ASSERT_TRUE(result == data);
      ASSERT_EQUAL(1, platform_num_threads());
      ASSERT_EQUAL(0xa5, ((uint8 *)outer)[0]);
   }
   platform_thread_scratch_release(outer);
}

CTEST2(platform_threads, scratch_is_private_after_fork)
{
   (void)data;
   void *outer;
   ASSERT_TRUE(SUCCESS(platform_thread_scratch_acquire(4096, &outer)));
   memset(outer, 0xa5, 4096);

   pid_t pid = fork();
   ASSERT_TRUE(pid >= 0);
   if (pid == 0) {
      void *scratch;
      if (SUCCESS(platform_thread_scratch_acquire(4096, &scratch))) {
         _exit(CHILD_BAD_SCRATCH);
      }
      child_register_and_check_ids();
      if (!SUCCESS(platform_thread_scratch_acquire(4096, &scratch))) {
         _exit(CHILD_BAD_SCRATCH);
      }
      memset(scratch, 0x5a, 4096);
      platform_thread_scratch_release(scratch);
      platform_deregister_thread();
      _exit(CHILD_OK);
   }
   wait_for_child(pid, 0);
   ASSERT_EQUAL(1, platform_num_threads());
   ASSERT_EQUAL(0xa5, ((uint8 *)outer)[0]);
   platform_thread_scratch_release(outer);
}

CTEST2(platform_threads, test_forked_child_pid_slots_are_reused)
{
   (void)data;

   churn_forked_children(register_and_deregister_in_child);
}

/*
 * ThreadSanitizer adds a thread of its own to every process, so the child would
 * not exit when its last thread does.
 */
#if PLATFORM_TSAN
#   define CTEST2_WITHOUT_TSAN CTEST2_SKIP
#else
#   define CTEST2_WITHOUT_TSAN CTEST2
#endif

CTEST2_WITHOUT_TSAN(platform_threads,
                    test_forked_child_auto_cleanup_reuses_tid_and_pid_slots)
{
   (void)data;

   churn_forked_children(register_and_exit_in_child);
}

/*
 * Each process has its own callbacks to run when it deregisters its last
 * thread. The node is static, so that all processes have it at the same
 * address, like whatever a forked child inherits.
 */
static process_event_callback_list_node exit_node;
static uint64                           num_exit_callbacks;

static void
count_exit_callback(threadid pid, void *arg)
{
   platform_assert(pid == platform_linux_get_pid());
   platform_assert(arg == &num_exit_callbacks);
   num_exit_callbacks++;
}

static void
add_exit_callback(process_event_callback callback, void *arg)
{
   exit_node.termination = callback;
   exit_node.arg         = arg;
   platform_linux_add_process_event_callback(&exit_node);
}

/* Processes tell each other to go on by writing to these. */
static int to_parent[2];
static int to_child[2];

static void
create_pipes(void)
{
   platform_assert(pipe(to_parent) == 0 && pipe(to_child) == 0);
}

static void
notify(int fds[2])
{
   char c = 0;
   platform_assert(write(fds[1], &c, 1) == 1);
}

static void
wait_for_notice(int fds[2])
{
   char c;
   platform_assert(read(fds[0], &c, 1) == 1);
}

/*
 * Runs body in a child, where a failure or a hang does no harm. Checks in body
 * must use platform_assert(). After a failed ASSERT_*(), the child would go on
 * with the next test case.
 */
static pid_t
start_child(forked_child_fn body)
{
   pid_t pid = fork();
   platform_assert(pid >= 0);
   if (pid == 0) {
      alarm(60);
      body();
      _exit(CHILD_OK);
   }
   return pid;
}

static void
assert_child_succeeds(pid_t pid)
{
   int status;
   platform_assert(waitpid(pid, &status, 0) == pid);
   platform_assert(WIFEXITED(status) && WEXITSTATUS(status) == CHILD_OK,
                   "child failed with status 0x%x",
                   status);
}

static void
register_and_deregister(void)
{
   platform_assert(platform_register_thread() == 0);
   platform_deregister_thread();
   platform_assert(num_exit_callbacks == 0);
}

static void
fork_after_adding_callback(void)
{
   platform_assert(platform_register_thread() == 0);
   add_exit_callback(count_exit_callback, &num_exit_callbacks);
   assert_child_succeeds(start_child(register_and_deregister));
   platform_deregister_thread();
   platform_assert(num_exit_callbacks == 1);

   // It must not run a second time.
   platform_assert(platform_register_thread() == 0);
   platform_deregister_thread();
   platform_assert(num_exit_callbacks == 1);
}

CTEST2(platform_threads, test_exit_callback_is_not_inherited)
{
   assert_child_succeeds(start_child(fork_after_adding_callback));
}

static void
run_exit_callback_after_parent(void)
{
   platform_assert(platform_register_thread() == 0);
   add_exit_callback(count_exit_callback, &num_exit_callbacks);
   notify(to_parent);
   wait_for_notice(to_child);
   platform_deregister_thread();
   platform_assert(num_exit_callbacks == 1);
}

static void
run_exit_callback_before_child(void)
{
   create_pipes();
   pid_t pid = start_child(run_exit_callback_after_parent);
   wait_for_notice(to_parent);
   platform_assert(platform_register_thread() == 0);
   add_exit_callback(count_exit_callback, &num_exit_callbacks);
   platform_deregister_thread();
   platform_assert(num_exit_callbacks == 1);
   notify(to_child);
   assert_child_succeeds(pid);
}

CTEST2(platform_threads, test_exit_callback_runs_only_in_its_process)
{
   assert_child_succeeds(start_child(run_exit_callback_before_child));
}

static void
slow_exit_callback(threadid pid, void *arg)
{
   notify(to_parent);
   wait_for_notice(to_child);
}

static void
run_slow_exit_callback(void)
{
   platform_assert(platform_register_thread() == 0);
   add_exit_callback(slow_exit_callback, NULL);
   platform_deregister_thread();
}

static void
register_during_exit_callback(void)
{
   create_pipes();
   pid_t pid = start_child(run_slow_exit_callback);
   wait_for_notice(to_parent);
   register_and_deregister();
   notify(to_child);
   assert_child_succeeds(pid);
}

CTEST2(platform_threads, test_exit_callback_does_not_block_other_processes)
{
   assert_child_succeeds(start_child(register_during_exit_callback));
}
