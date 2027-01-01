// Copyright 2022-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * task_system_test.c --
 *
 *  These unit-tests are constructed to verify basic execution of interfaces
 *  in the SplinterDB task system, as implemented in task.c .
 *
 * ***** NOTE **** Splinter's task system has external and internal APIs:
 *
 * External interfaces:
 *  - task_thread_create()
 *  - platform_thread_join()
 *
 * Internal-use-only interfaces:
 *  - platform_thread_create(), platform_thread_join()
 *  - task_register_this_thread()
 *  - task_deregister_this_thread()
 *
 * This test exercises both variants for completeness. However, all new user
 * programs must only use the external interfaces listed above.
 * -----------------------------------------------------------------------------
 */
#include "unit_tests.h"
#include "ctest.h" // This is required for all test-case files.
#include "platform.h"
#include "platform_threads.h"
#include "config.h" // Reqd for definition of master_config{}
#include "task.h"

// Configuration for each worker thread
typedef struct {
   task_system    *tasks;
   platform_thread this_thread_id; // OS-generated thread ID
   threadid        exp_thread_idx; // Splinter-generated expected thread index
   uint64         *done;           // Shared by the threads
} thread_config;

// Configuration for worker threads used in lock-step testing exercise
typedef struct {
   task_system *tasks;
   threadid     exp_thread_idx;      // Splinter-generated expected thread index
   threadid     exp_max_tid;         // After this thread gets created
   bool32       stop_thread;         // Set by the main thread
   bool32       waitfor_stop_signal; // Set by the new thread
   int          line;                // Thread created on / around this line #
} thread_config_lockstep;

#define TEST_MAX_KEY_SIZE 13

// Function prototypes
static platform_status
create_task_system_without_bg_threads(void *datap);

static platform_status
create_task_system_with_bg_threads(void  *datap,
                                   uint64 num_memtable_bg_threads,
                                   uint64 num_normal_bg_threads);

static void
exec_one_thread_use_lower_apis(void *arg);

static void
exec_one_thread_use_extern_apis(void *arg);

static void
exec_one_of_n_threads(void *arg);

static void
exec_user_thread_loop_for_stop(void *arg);

/*
 * Global data declaration macro:
 */
CTEST_DATA(task_system)
{
   // Declare heap handles for io allocation.
   platform_heap_id hid;

   // Config structs required, to exercise task subsystem
   io_config          io_cfg;
   task_system_config task_cfg;

   // Following get setup pointing to allocated memory
   io_handle  *ioh; // Only prerequisite needed to setup task system
   task_system tasks;
};

/*
 * ------------------------------------------------------------------------
 * Do enough setup of IO-system and task-system, without setting up
 * rest of Splinter sub-systems. This sets up just-enough to start
 * exercising and testing the task system interfaces.
 * ------------------------------------------------------------------------
 */
CTEST_SETUP(task_system)
{
   ASSERT_EQUAL(0, platform_register_thread());

   platform_status rc = STATUS_OK;
   bool use_shmem     = config_parse_use_shmem(Ctest_argc, (char **)Ctest_argv);

   uint64 heap_capacity = (256 * MiB); // small heap is sufficient.
   // Create a heap for io and task system to use.
   rc = platform_heap_create(
      platform_get_module_id(), heap_capacity, use_shmem, &data->hid);
   platform_assert_status_ok(rc);

   // Do minimal IO config setup, using default IO values.
   master_config master_cfg;
   config_set_defaults(&master_cfg);

   io_config_init(&data->io_cfg,
                  master_cfg.page_size,
                  master_cfg.extent_size,
                  master_cfg.io_flags,
                  master_cfg.io_perms,
                  master_cfg.io_async_queue_depth,
                  master_cfg.io_filename);

   data->ioh = io_handle_create(&data->io_cfg, data->hid);
   ASSERT_TRUE(data->ioh != NULL, "Failed to create IO handle\n");

   // Background threads are OFF by default.
   rc = create_task_system_without_bg_threads(data);
   ASSERT_TRUE(SUCCESS(rc));

   // Main task (this thread) is at index 0
   ASSERT_EQUAL(0, platform_get_tid());
}

// Teardown function for suite, called after every test in suite
CTEST_TEARDOWN(task_system)
{
   task_system_deinit(&data->tasks);
   io_handle_destroy(data->ioh);
   platform_heap_destroy(&data->hid);
   platform_deregister_thread();
}

static void
assert_no_worker_handles(const task_system *ts)
{
   for (task_type type = TASK_TYPE_FIRST; type != NUM_TASK_TYPES; type++) {
      ASSERT_EQUAL_U(0, ts->group[type].bg.num_threads);
      ASSERT_NULL(ts->group[type].bg.threads);
   }
}

CTEST2(task_system, test_basic_create_destroy)
{
   threadid main_thread_idx = platform_get_tid();
   ASSERT_EQUAL(main_thread_idx, 0);
   assert_no_worker_handles(&data->tasks);
}

static void
stats_test_task(task *t)
{
   (void)t;
}

CTEST2(task_system, help_wait_selects_one_group)
{
   task_system *ts = &data->tasks;
   task         normal, memtable;
   help_waiter  flush =
      HELP_WAITER_WITH_BACKOFF(ts, 100, 3200, .task_type = TASK_TYPE_MEMTABLE);

   // No memtable work yet. Leave the normal task queued and back off.
   task_enqueue(ts, TASK_TYPE_NORMAL, &normal, stats_test_task, FALSE);
   help_wait(&flush);
   ASSERT_EQUAL_U(200, flush.state.backoff_ns);
   ASSERT_TRUE(ts->group[TASK_TYPE_NORMAL].tq.head == &normal);

   // A successful step resets the delay. The default waiter can drain the rest.
   task_enqueue(ts, TASK_TYPE_MEMTABLE, &memtable, stats_test_task, FALSE);
   help_wait(&flush);
   ASSERT_EQUAL_U(100, flush.state.backoff_ns);
   ASSERT_NULL(ts->group[TASK_TYPE_MEMTABLE].tq.head);
   ASSERT_TRUE(ts->group[TASK_TYPE_NORMAL].tq.head == &normal);
   help_waiter any = HELP_WAITER(ts);
   help_wait(&any);
   ASSERT_TRUE(task_system_is_quiescent(ts));

   // Selecting the normal queue must bypass the usual memtable priority.
   task_enqueue(ts, TASK_TYPE_MEMTABLE, &memtable, stats_test_task, FALSE);
   task_enqueue(ts, TASK_TYPE_NORMAL, &normal, stats_test_task, FALSE);
   help_waiter compact = HELP_WAITER(ts, .task_type = TASK_TYPE_NORMAL);
   help_wait(&compact);
   ASSERT_NULL(ts->group[TASK_TYPE_NORMAL].tq.head);
   ASSERT_TRUE(ts->group[TASK_TYPE_MEMTABLE].tq.head == &memtable);
   help_wait(&any);
   ASSERT_TRUE(task_system_is_quiescent(ts));
}

CTEST2(task_system, execution_stats_count_each_task_once)
{
   task_system_deinit(&data->tasks);
   ASSERT_TRUE(SUCCESS(create_task_system_with_bg_threads(data, 1, 3)));

   task jobs[128];
   for (uint64 i = 0; i < ARRAY_SIZE(jobs); i++) {
      task_enqueue(
         &data->tasks, TASK_TYPE_NORMAL, &jobs[i], stats_test_task, FALSE);
   }
   ASSERT_TRUE(SUCCESS(task_perform_until_quiescent(&data->tasks)));

   task_group *group    = &data->tasks.group[TASK_TYPE_NORMAL];
   uint64      enqueued = 0, executed = 0;
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      task_stats *stats = &group->stats[i];
      enqueued += stats->total_tasks_enqueued;
      executed +=
         stats->total_fg_task_executions + stats->total_bg_task_executions;
      if (stats->max_runtime_ns != 0) {
         ASSERT_TRUE(stats->max_runtime_func == stats_test_task);
      }
   }
   ASSERT_EQUAL_U(ARRAY_SIZE(jobs), enqueued);
   ASSERT_EQUAL_U(enqueued, executed);

   task_reset_stats(&data->tasks);
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      task_stats *stats = &group->stats[i];
      ASSERT_EQUAL_U(0, stats->total_tasks_enqueued);
      ASSERT_EQUAL_U(0, stats->total_fg_task_executions);
      ASSERT_EQUAL_U(0, stats->total_bg_task_executions);
      ASSERT_EQUAL_U(0, stats->max_runtime_ns);
      ASSERT_NULL(stats->max_runtime_func);
   }
}

CTEST2(task_system, test_rejects_oversized_thread_counts)
{
   task_system_config cfg;
   uint64             counts[NUM_TASK_TYPES] = {0};

   counts[TASK_TYPE_NORMAL] = UINT64_MAX;
   ASSERT_EQUAL(STATUS_BAD_PARAM.r,
                task_system_config_init(&cfg, FALSE, counts).r);

   ZERO_ARRAY(counts);
   counts[TASK_TYPE_MEMTABLE] = UINT64_MAX;
   ASSERT_EQUAL(STATUS_BAD_PARAM.r,
                task_system_config_init(&cfg, FALSE, counts).r);

   ZERO_ARRAY(counts);
   counts[TASK_TYPE_NORMAL]   = MAX_THREADS - 1;
   counts[TASK_TYPE_MEMTABLE] = 1;
   ASSERT_EQUAL(STATUS_BAD_PARAM.r,
                task_system_config_init(&cfg, FALSE, counts).r);
}

/*
 * ------------------------------------------------------------------------
 * Test creation of one new thread which will do the stuff required
 * to start a thread using lower-level Splinter interfaces.
 * We validate expected outputs from interfaces in this main thread and
 * the thread's worker-function validates thread-specific expected outputs.
 *
 * This test case and its minion worker function,
 * exec_one_thread_use_lower_apis(), is written to use lower-level platform
 * and task-system APIs. In this pair of functions, we explicitly create
 * a new thread and exercise lower-level register / deregister interfaces.

 * In contrast, the test case, test_one_thread_using_extern_apis() does very
 * similar testing of thread invocation but uses external Splinter task
 * system APIs.
 * ------------------------------------------------------------------------
 */
CTEST2(task_system, test_one_thread_using_lower_apis)
{
   platform_thread new_thread;
   thread_config   thread_cfg;

   ZERO_STRUCT(thread_cfg);

   threadid main_thread_idx = platform_get_tid();
   ASSERT_EQUAL(main_thread_idx, 0, "main_thread_idx=%lu", main_thread_idx);

   // Setup thread-specific struct, needed for validation in thread's worker fn
   thread_cfg.tasks = &data->tasks;

   // Main thread is at index 0
   thread_cfg.exp_thread_idx = 1;

   platform_status rc = STATUS_OK;

   rc = platform_thread_create(&new_thread,
                               FALSE,
                               exec_one_thread_use_lower_apis,
                               &thread_cfg,
                               data->hid);
   ASSERT_TRUE(SUCCESS(rc));

   thread_cfg.this_thread_id = new_thread;

   // This main-thread's thread-index remains unchanged.
   ASSERT_EQUAL(main_thread_idx, platform_get_tid());

   rc = platform_thread_join(&new_thread);
   ASSERT_TRUE(SUCCESS(rc));

   // This main-thread's thread-index remains unchanged.
   threadid get_tid_after_thread_exits = platform_get_tid();
   ASSERT_EQUAL(main_thread_idx,
                get_tid_after_thread_exits,
                "main_thread_idx=%lu != get_tid_after_thread_exits=%lu",
                main_thread_idx,
                get_tid_after_thread_exits);
}

/*
 * ------------------------------------------------------------------------
 * Test creation of one new thread using external Splinter interfaces (like
 * in a real application code-flow). These interfaces will do all the stuff
 * required to start a thread and set it up to perform Splinter work.
 *
 * This test case and its minion worker function,
 * exec_one_thread_use_extern_apis(), is written to use external platform
 * and task-system APIs. Otherwise, the testing done is identical to what's
 * done in its sibling test case, test_one_thread_using_lower_apis.
 * ------------------------------------------------------------------------
 */
CTEST2(task_system, test_one_thread_using_extern_apis)
{
   platform_thread new_thread;
   thread_config   thread_cfg;

   ZERO_STRUCT(thread_cfg);

   threadid main_thread_idx = platform_get_tid();
   ASSERT_EQUAL(main_thread_idx, 0, "main_thread_idx=%lu", main_thread_idx);

   // Setup thread-specific struct, needed for validation in thread's worker fn
   thread_cfg.tasks = &data->tasks;

   // Main thread is at index 0
   thread_cfg.exp_thread_idx = 1;

   platform_status rc = STATUS_OK;

   // This interface packages all the platform_thread_create() and
   // register / deregister business, around the invocation of the
   // user's worker function, exec_one_thread_use_extern_apis().
   rc = platform_thread_create(&new_thread,
                               FALSE,
                               exec_one_thread_use_extern_apis,
                               &thread_cfg,
                               data->hid);
   ASSERT_TRUE(SUCCESS(rc));

   thread_cfg.this_thread_id = new_thread;

   // This main-thread's thread-index remains unchanged.
   ASSERT_EQUAL(main_thread_idx, platform_get_tid());

   // task_thread_join(), if it were to exist, would have been
   // a pass-through to platform-specific join() method, anyways.
   rc = platform_thread_join(&new_thread);
   ASSERT_TRUE(SUCCESS(rc));

   // This main-thread's thread-index remains unchanged.
   threadid get_tid_after_thread_exits = platform_get_tid();
   ASSERT_EQUAL(main_thread_idx,
                get_tid_after_thread_exits,
                "main_thread_idx=%lu != get_tid_after_thread_exits=%lu",
                main_thread_idx,
                get_tid_after_thread_exits);
}

/*
 * ------------------------------------------------------------------------
 * Test creation and execution of multiple threads which will do the stuff
 * required to start threads using lower-level Splinter interfaces.
 * Background threads are off, by default.
 * ------------------------------------------------------------------------
 */
CTEST2(task_system, test_max_threads_using_lower_apis)
{
   platform_thread new_thread;
   thread_config   thread_cfg[MAX_THREADS];
   thread_config  *thread_cfgp = NULL;
   int             tctr        = 0;
   platform_status rc          = STATUS_OK;

   ZERO_ARRAY(thread_cfg);
   ASSERT_EQUAL(platform_num_threads(),
                1,
                "Before threads start, platform_num_threads() = %lu",
                platform_num_threads());

   // We may have started some background threads, if this test was so
   // configured. So, start-up all the remaining threads.
   threadid max_tid_so_far = platform_num_threads();

   // Start-up n-threads, record their expected thread-IDs, which will be
   // validated by the thread's execution function below.
   uint64 done = 0;
   for (tctr = max_tid_so_far; tctr < ARRAY_SIZE(thread_cfg); tctr++) {
      thread_cfgp = &thread_cfg[tctr];

      // These are independent of the new thread's creation.
      thread_cfgp->tasks          = &data->tasks;
      thread_cfgp->exp_thread_idx = tctr;
      thread_cfgp->done           = &done;

      rc = platform_thread_create(
         &new_thread, FALSE, exec_one_of_n_threads, thread_cfgp, data->hid);
      ASSERT_TRUE(SUCCESS(rc));

      thread_cfgp->this_thread_id = new_thread;
   }

   // Complete execution of n-threads. Worker fn does the validation.
   for (tctr = max_tid_so_far; tctr < ARRAY_SIZE(thread_cfg); tctr++) {
      thread_cfgp = &thread_cfg[tctr];
      rc          = platform_thread_join(&thread_cfgp->this_thread_id);
      ASSERT_TRUE(SUCCESS(rc));
   }
}

/*
 * ------------------------------------------------------------------------
 * Test creation of task system with background threads configured.
 * ------------------------------------------------------------------------
 */
CTEST2(task_system, test_task_system_creation_with_bg_threads)
{
   // Destroy the task system setup by the harness, by default, w/o bg threads.
   task_system_deinit(&data->tasks);
   platform_status rc = create_task_system_with_bg_threads(data, 2, 4);
   ASSERT_TRUE(SUCCESS(rc));
   ASSERT_EQUAL_U(2, data->tasks.group[TASK_TYPE_MEMTABLE].bg.num_threads);
   ASSERT_EQUAL_U(4, data->tasks.group[TASK_TYPE_NORMAL].bg.num_threads);
   ASSERT_NOT_NULL(data->tasks.group[TASK_TYPE_MEMTABLE].bg.threads);
   ASSERT_NOT_NULL(data->tasks.group[TASK_TYPE_NORMAL].bg.threads);

   // An opener can stop its workers before another process deinitializes.
   task_system_stop_threads(&data->tasks);
   assert_no_worker_handles(&data->tasks);
   ASSERT_EQUAL_U(1, platform_num_threads());
}

#if PLATFORM_MEMORY_FAULT_INJECTION
CTEST2(task_system, worker_handle_allocation_failure)
{
   task_system        other;
   task_system_config cfg                         = {0};
   cfg.num_background_threads[TASK_TYPE_MEMTABLE] = 1;
   cfg.num_background_threads[TASK_TYPE_NORMAL]   = 1;

   platform_memory_fault_config saved;
   platform_memory_fault_config_get(&saved);
   // Fail each group's allocation, including after the first worker starts.
   for (uint64 i = 1; i <= 2; i++) {
      platform_memory_fault_config fault = {
         .mode         = PLATFORM_MEMORY_FAULT_RANGE,
         .range_start  = i,
         .range_count  = 1,
         .max_failures = 1,
      };
      platform_memory_fault_config_set(&fault);
      platform_memory_fault_enable();
      platform_status rc = task_system_init(&other, data->hid, &cfg);
      platform_memory_fault_disable();
      platform_memory_fault_config_set(&saved);

      ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_NO_MEMORY));
      assert_no_worker_handles(&other);
      ASSERT_EQUAL_U(1, platform_num_threads());
   }

   ASSERT_TRUE(SUCCESS(task_system_init(&other, data->hid, &cfg)));
   task_system_deinit(&other);
}
#endif

/*
 * ------------------------------------------------------------------------
 * Test creation of task system using up the threads for background threads.
 * Verify that we can create just one more user-thread and that the next
 * user-thread creation should fail with a proper error message.
 * ------------------------------------------------------------------------
 */
CTEST2(task_system, test_use_all_but_one_threads_for_bg_threads)
{
   platform_status rc = STATUS_OK;
   set_log_streams_for_tests(MSG_LEVEL_ERRORS);

   // Destroy the task system setup by the harness, by default, w/o bg threads.
   task_system_deinit(&data->tasks);

   // Consume all-but-one available threads with background threads.
   rc = create_task_system_with_bg_threads(data, 1, (MAX_THREADS - 3));
   ASSERT_TRUE(SUCCESS(rc));

   // A second system can start one worker, but must join it and release
   // its handles when the next worker cannot obtain a thread ID.
   task_system        other;
   task_system_config cfg                       = {0};
   cfg.num_background_threads[TASK_TYPE_NORMAL] = 2;
   rc = task_system_init(&other, data->hid, &cfg);
   ASSERT_TRUE(STATUS_IS_EQ(rc, STATUS_BUSY));
   assert_no_worker_handles(&other);
   ASSERT_EQUAL_U(MAX_THREADS - 1, platform_num_threads());

   threadid main_thread_idx = platform_get_tid();
   ASSERT_EQUAL(0, main_thread_idx, "main_thread_idx=%lu", main_thread_idx);

   thread_config_lockstep thread_cfg[2];
   ZERO_ARRAY(thread_cfg);
   thread_cfg[0].tasks          = &data->tasks;
   thread_cfg[0].exp_thread_idx = platform_num_threads();
   thread_cfg[0].exp_max_tid    = MAX_THREADS;
   thread_cfg[0].line           = __LINE__;

   platform_thread new_thread[2] = {0};

   // This should successfully create a new (the last) thread
   rc = platform_thread_create(&new_thread[0],
                               FALSE,
                               exec_user_thread_loop_for_stop,
                               &thread_cfg[0],
                               data->hid);
   ASSERT_TRUE(SUCCESS(rc));

   // Wait till 1st user-thread gets to its wait-for-stop loop
   while (
      !__atomic_load_n(&thread_cfg[0].waitfor_stop_signal, __ATOMIC_ACQUIRE))
   {
      platform_sleep_ns(USEC_TO_NSEC(100000)); // 100 msec.
   }
   thread_cfg[1].tasks          = &data->tasks;
   thread_cfg[1].exp_thread_idx = platform_num_threads();

   // We've used up all threads. This thread creation should fail.
   rc = platform_thread_create(&new_thread[1],
                               FALSE,
                               exec_user_thread_loop_for_stop,
                               &thread_cfg[1],
                               data->hid);
   ASSERT_FALSE(SUCCESS(rc),
                "Thread should not have been created"
                ", new_thread=%lu, num_threads=%lu\n",
                new_thread[1],
                platform_num_threads());

   // Stop the running user-thread now that our test is done.
   __atomic_store_n(&thread_cfg[0].stop_thread, TRUE, __ATOMIC_RELEASE);

   for (uint64 tctr = 0; tctr < ARRAY_SIZE(new_thread); tctr++) {
      if (new_thread[tctr]) {
         rc = platform_thread_join(&new_thread[tctr]);
         ASSERT_TRUE(SUCCESS(rc));
      }
   }
   set_log_streams_for_tests(MSG_LEVEL_INFO);
}

/* Wrapper function to create Splinter Task system w/o background threads. */
static platform_status
create_task_system_without_bg_threads(void *datap)
{
   // Cast void * datap to ptr-to-CTEST_DATA() struct in use.
   struct CTEST_IMPL_DATA_SNAME(task_system) *data =
      (struct CTEST_IMPL_DATA_SNAME(task_system) *)datap;

   platform_status rc = STATUS_OK;

   // no background threads by default.
   uint64 num_bg_threads[NUM_TASK_TYPES] = {0};
   rc = task_system_config_init(&data->task_cfg,
                                TRUE, // use stats
                                num_bg_threads);
   ASSERT_TRUE(SUCCESS(rc));
   rc = task_system_init(&data->tasks, data->hid, &data->task_cfg);
   return rc;
}

/*
 * Wrapper function to create Splinter Task system with background threads.
 * We wait till all the background threads start-up, so test code can reliably
 * check various states of threads and bitmasks.
 */
static platform_status
create_task_system_with_bg_threads(void  *datap,
                                   uint64 num_memtable_bg_threads,
                                   uint64 num_normal_bg_threads)
{
   platform_status rc;
   // Cast void * datap to ptr-to-CTEST_DATA() struct in use.
   struct CTEST_IMPL_DATA_SNAME(task_system) *data =
      (struct CTEST_IMPL_DATA_SNAME(task_system) *)datap;

   uint64 num_bg_threads[NUM_TASK_TYPES] = {0};
   num_bg_threads[TASK_TYPE_MEMTABLE]    = num_memtable_bg_threads;
   num_bg_threads[TASK_TYPE_NORMAL]      = num_normal_bg_threads;
   rc = task_system_config_init(&data->task_cfg,
                                TRUE, // use stats
                                num_bg_threads);
   ASSERT_TRUE(SUCCESS(rc));

   rc = task_system_init(&data->tasks, data->hid, &data->task_cfg);
   if (!SUCCESS(rc)) {
      return rc;
   }

   // Wait-for all background threads to startup.
   uint64   nbg_threads   = (num_memtable_bg_threads + num_normal_bg_threads);
   threadid max_thread_id = platform_num_threads();
   while (max_thread_id < nbg_threads) {
      platform_sleep_ns(USEC_TO_NSEC(100000)); // 100 msec.
      max_thread_id = platform_num_threads();
   }
   return rc;
}

/*
 * exec_one_thread_use_lower_apis() - Worker routine executed by a single
 * thread.
 *
 * This worker method uses lower-level thread register / deregister APIs,
 * as a way to exercise them and to check for correctness. In this method,
 * we also do careful examination and validation of internal structures to
 * follow the machinations of the task system.
 */
static void
exec_one_thread_use_lower_apis(void *arg)
{
   thread_config *thread_cfg = (thread_config *)arg;

   threadid this_threads_idx = platform_get_tid();
   ASSERT_EQUAL(thread_cfg->exp_thread_idx,
                this_threads_idx,
                "exp_thread_idx=%lu, this_threads_idx=%lu\n",
                thread_cfg->exp_thread_idx,
                this_threads_idx);
}

/*
 * exec_one_thread_use_extern_apis() - Worker routine executed by a single
 * thread.
 *
 * This worker method uses external interfaces to start a thread, thru
 * task_invoke_with_hooks(). That interface registers the new thread with
 * Splinter -before- invoking this worker function. Adjust the task-bitmask
 * checks accordingly.
 */
static void
exec_one_thread_use_extern_apis(void *arg)
{
   thread_config *thread_cfg = (thread_config *)arg;

   threadid this_threads_idx = platform_get_tid();
   ASSERT_EQUAL(thread_cfg->exp_thread_idx, this_threads_idx);

   /*
    * Dead Code Warning!
    * The interface used here has already registered this thread. An attempt to
    * re-register this thread will trip an assertion. (Left here for posterity.)
    */
   // task_register_this_thread(thread_cfg->tasks);

   /*
    * Dead Code Warning!
    * You cannot explicitly deregister this thread through this interface as
    * that's done by task_invoke_with_hooks(). If you enable the call below,
    * an assertion will trap in that other function when the thread is being
    * torn down. (Left here for posterity.)
    */
   // task_deregister_this_thread(thread_cfg->tasks);
}

/*
 * exec_one_of_n_threads() - Worker routine executed by one of a set of
 * multiple threads.
 *
 * We don't have any sophisticated sync-points mechanism across threads, so we
 * cannot do any deep validation of state while multiple threads are executing.
 * Again this worker function is written to use lower-level register /
 * deregister APIs of the task system.
 */
static void
exec_one_of_n_threads(void *arg)
{
   thread_config *thread_cfg = (thread_config *)arg;

   threadid this_threads_index = platform_get_tid();

   ASSERT_TRUE((this_threads_index < MAX_THREADS),
               "Thread [%lu] Registered thread idx = %lu is invalid.",
               thread_cfg->exp_thread_idx,
               this_threads_index);

   if (platform_num_threads() == MAX_THREADS) {
      __atomic_store_n(thread_cfg->done, 1, __ATOMIC_RELEASE);
      return;
   }

   // Test case is carefully constructed to fire-up n-threads. Wait for
   // them to all start-up.
   while (__atomic_load_n(thread_cfg->done, __ATOMIC_ACQUIRE) == 0) {
      platform_sleep_ns(USEC_TO_NSEC(100000)); // 100 msec.
   }
}

/*
 * exec_user_thread_loop_for_stop() - Worker routine executed by a single
 * thread which will simply wait-for 'stop' command that will be sent by
 * outer main thread. This function exists simply to use up a thread.
 */
static void
exec_user_thread_loop_for_stop(void *arg)
{
   thread_config_lockstep *thread_cfg = (thread_config_lockstep *)arg;

   // If we got this far, thread was created. Reconfirm expected index.
   threadid this_threads_idx = platform_get_tid();
   ASSERT_EQUAL(thread_cfg->exp_thread_idx, this_threads_idx);

   // We should have used up all available threads. Next create should fail.
   ASSERT_EQUAL(thread_cfg->exp_max_tid,
                platform_num_threads(),
                "Num threads is incorrect for thread created on line=%d\n",
                thread_cfg->line);

   // The calling interface has already registered this thread. All we do
   // here is sit in a loop, pretending to do some Splinter work, while waiting
   // for a notification to stop ourselves.
   __atomic_store_n(&thread_cfg->waitfor_stop_signal, TRUE, __ATOMIC_RELEASE);
   while (!__atomic_load_n(&thread_cfg->stop_thread, __ATOMIC_ACQUIRE)) {
      platform_sleep_ns(USEC_TO_NSEC(100000)); // 100 msec.
   }
   CTEST_LOG_INFO("Last user thread ID=%lu, created on line=%d exiting ...\n",
                  this_threads_idx,
                  thread_cfg->line);
}
