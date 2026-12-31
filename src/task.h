// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "splinterdb/public_platform.h"
#include "platform_status.h"
#include "platform_heap.h"
#include "platform_threads.h"
#include "platform_condvar.h"
#include "platform_time.h"
#include "wait.h"
#include "stats.h"

/*
 * We maintain separate task groups for the memtable because memtable
 * jobs are much shorter than other jobs and are latency critical.  By
 * separating them out, we can devote a small number of threads to
 * deal with these small, latency critical tasks.
 */
typedef enum task_type {
   TASK_TYPE_INVALID = 0,
   TASK_TYPE_MEMTABLE,
   TASK_TYPE_NORMAL,
   NUM_TASK_TYPES,
   TASK_TYPE_FIRST = TASK_TYPE_MEMTABLE
} task_type;

typedef struct task_system_config {
   bool32 use_stats;
   uint64 num_background_threads[NUM_TASK_TYPES];
} task_system_config;

platform_status
task_system_config_init(task_system_config *task_cfg,
                        bool32              use_stats,
                        const uint64 num_background_threads[NUM_TASK_TYPES]);


typedef struct task_system task_system;

typedef struct help_waiter {
   wait_state   state;
   task_system *ts;
   uint64       first_backoff_ns; // restored after running a task
} help_waiter;

#define HELP_WAITER_WITH_BACKOFF(task_system_ptr, first_ns, max_ns)            \
   ((help_waiter){.state            = WAIT_STATE(first_ns, max_ns),            \
                  .ts               = (task_system_ptr),                       \
                  .first_backoff_ns = (first_ns)})
#define HELP_WAITER(task_system_ptr)                                           \
   HELP_WAITER_WITH_BACKOFF(task_system_ptr, 1, 1 << 16)

/* Run a queued task if there is one, otherwise back off. */
MIGHT_HELP void
help_wait(help_waiter *waiter);

typedef struct task task;

typedef void (*task_fn)(task *arg);

struct task {
   struct task            *next;
   CALL_MIGHT_WAIT task_fn func;
   task_system            *ts;
   timestamp               enqueue_time;
};

typedef struct task_tracker      task_tracker;
typedef struct task_tracker_list task_tracker_list;

typedef void (*task_tracker_callback)(task_tracker *tracker);

/*
 * Tracks a dynamically growing set of tasks.  The tracker starts with one
 * outstanding reference owned by the launcher.  Call task_tracker_add() before
 * publishing each new unit of work, including follow-up work published by a
 * tracked task.  Each unit must call task_tracker_done() exactly once.
 *
 * The final caller of task_tracker_done() links the tracker onto the supplied
 * completion list.  Call task_tracker_notify_all() after dropping any locks
 * that should not be held while invoking callbacks.  The callback owns the
 * lifetime of the tracker and may free an enclosing object.
 *
 * The completion list is caller-owned.  It is intended to be a private local
 * accumulator for one thread of execution, not a shared multi-producer queue.
 */
struct task_tracker {
   volatile uint64       outstanding;
   volatile bool32       failed;
   platform_status       status;
   task_tracker_callback callback;
   void                 *user_data;
   task_tracker         *next;
};

struct task_tracker_list {
   task_tracker *head;
};

void
task_tracker_init(task_tracker         *tracker,
                  task_tracker_callback callback,
                  void                 *user_data);

void
task_tracker_list_init(task_tracker_list *list);

void
task_tracker_add(task_tracker *tracker);

void
task_tracker_done(task_tracker      *tracker,
                  platform_status    status,
                  task_tracker_list *completed);
void
task_tracker_done_but_not_last(task_tracker *tracker, platform_status status);

MIGHT_WAIT void
task_tracker_notify_all(task_tracker_list *completed);

/*
 * Run-time task-specific execution metrics structure.
 */
typedef struct {
   timestamp max_runtime_ns;
   void     *max_runtime_func;
   uint64    max_queue_wait_time_ns;
   uint64    max_outstanding_tasks;
   uint64    total_queue_wait_time_ns;
   uint64    total_bg_task_executions;
   uint64    total_fg_task_executions;
   uint64    total_tasks_enqueued;
} PLATFORM_CACHELINE_ALIGNED task_stats;

typedef struct task_queue {
   task *head;
   task *tail;
} task_queue;

typedef struct task_bg_thread_group {
   bool32          stop;
   uint64          num_threads;
   platform_thread threads[MAX_THREADS];
} task_bg_thread_group;

/*
 * Tasks are grouped into NUM_TASK_TYPES groups. Each group is described
 * by a structure of this type.
 */
typedef struct task_group {
   task_system *ts;
   task_queue   tq; // Queue of tasks in this group, of a task type

   volatile uint64 current_waiting_tasks;
   volatile uint64 current_executing_tasks;

   platform_condvar     cv;
   task_bg_thread_group bg;

   // Shared statistics. The group lock protects the runtime/function pair.
   bool32     use_stats;
   task_stats stats[STATS_STRIPES];
} task_group;

/*
 * ----------------------------------------------------------------------
 * Splinter specific state that gets created during initialization in
 * splinter_system_init(). Contains global state for splinter such as the
 * init thread, thread_id counter and an array of all the threads, which
 * acts like a map that is accessed by thread ID to get the thread pointer.
 *
 * This structure is passed around like an opaque structure to all the
 * entities that need to access it. Some of them are task creation and
 * execution, task queue and clockcache.
 * ----------------------------------------------------------------------
 */
struct task_system {
   const task_system_config *cfg;
   platform_heap_id          heap_id;
   // task groups
   task_group group[NUM_TASK_TYPES];
   /* A blocking task may pump this same queue. Opt-in wait guards let such
    * tasks defer recursive waits instead of growing a chain on the stack.
    * Each registered thread exclusively accesses its own slot. */
   bool32 blocking_wait_active[MAX_THREADS];
   // Added by the process which runs the background threads, if there are any.
   process_event_callback_list_node atexit_callback;
};

__attribute__((warn_unused_result)) static inline bool32
task_try_begin_blocking_wait(task_system *ts)
{
   threadid tid = platform_get_tid();
   if (ts->blocking_wait_active[tid]) {
      return FALSE;
   }
   ts->blocking_wait_active[tid] = TRUE;
   return TRUE;
}

static inline void
task_end_blocking_wait(task_system *ts)
{
   ts->blocking_wait_active[platform_get_tid()] = FALSE;
}

/*
 * Initialize a task system and register the calling thread.
 */
MIGHT_WAIT platform_status
task_system_init(task_system              *system,
                 platform_heap_id          hid,
                 const task_system_config *cfg);

/*
 * Deregister the calling thread (if it is registered) and deinitialize the
 * task system.  It is recommended to not deinitialize the task system
 * until all registered threads have deregistered.
 *
 * task_system_deinit() waits for currently executing background
 * tasks and cleanly shuts down all background threads, but it
 * abandons tasks that are still waiting to execute.  To ensure that
 * no enqueued tasks are abandoned by a shutdown,
 *
 * 1. Ensure that your application will not enqueue any more tasks.
 * 2. Call task_perform_until_quiescent().
 * 3. Then call task_system_deinit().
 */
MIGHT_WAIT void
task_system_deinit(task_system *ts);

/*
 * Stop the background threads, if this process runs them. Other processes can
 * go on using the task system. They then run all tasks themselves.
 */
MIGHT_WAIT void
task_system_stop_threads(task_system *ts);

/* Enqueue a caller-provided task. Ownership transfers to the queue, and a
 * worker may already have run the task and freed it by the time we return. */
MIGHT_WAIT void
task_enqueue(task_system *ts,
             task_type    type,
             task        *arg,
             task_fn      func,
             bool32       at_head);

/*
 * Possibly performs one background task if there is one waiting,
 * based on the specified queue_scale_percent.  Otherwise returns
 * immediately.
 *
 * Returns:
 * - STATUS_TIMEDOUT to indicate that it did not run any task.
 * - STATUS_OK indicates that it did run a task.
 *
 * queue_scale_percent specifies how big the queue must be, relative
 * to the number of background threads for that task group, for us to
 * perform a task in that group.
 *
 * So, for example,
 * - A queue_scale_percent of 0 means always perform a task if one is
 *   waiting.
 * - A queue_scale_percent of 100 means perform a task if there are
 *   more waiting tasks than background threads for that task
 *   queue. (a reasonable default)
 * - A queue_scale_percent of UINT64_MAX means (essentially) to never
 *   perform any tasks on that queue unless the number of background
 *   threads for that queue is 0.
 */
MIGHT_HELP platform_status
task_perform_one_if_needed(task_system *ts, uint64 queue_scale_percent);

/*
 * Performs one task if there is one waiting.  Otherwise returns
 * immediately.  Returns STATUS_TIMEDOUT to indicate that there was no
 * task to run.
 *
 * To run tasks while waiting for something, use help_wait() instead.
 */
MIGHT_HELP RAW_WAIT static inline platform_status
task_perform_one(task_system *ts)
{
   return task_perform_one_if_needed(ts, 0);
}

/*
 * task_perform_all() - Perform all tasks queued with the task system.
 * Returns as soon as it finds the queue is empty.  Useful
 * specifically when you are preparing to shut down the task system.
 */
MIGHT_HELP void
task_perform_all(task_system *ts);

/* TRUE if there are no running or waiting tasks. */
MIGHT_WAIT bool32
task_system_is_quiescent(task_system *ts);

/*
 * Execute background tasks until there are no executing or enqueued
 * background tasks. Once the system is quiescent, no new tasks will be
 * enqueued unless the application does so.
 */
MIGHT_HELP platform_status
task_perform_until_quiescent(task_system *ts);

/*
 *Functions for tests and debugging.
 */

MIGHT_WAIT void
task_print_stats(task_system *ts);

/* Caller must ensure that no task is executing or being enqueued. */
void
task_reset_stats(task_system *ts);
