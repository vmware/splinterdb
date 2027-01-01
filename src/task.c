// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#define SPLINTERDB_RAW_WAITS_ALLOWED // implements help_wait()

#include "task.h"
#include "platform_log.h"
#include "platform_time.h"
#include "platform_typed_alloc.h"
#include "platform_trace.h"
#include "wait.h"
#include "poison.h"

const char *task_type_name[] = {"TASK_TYPE_ANY",
                                "TASK_TYPE_MEMTABLE",
                                "TASK_TYPE_NORMAL"};
_Static_assert((ARRAY_SIZE(task_type_name) == NUM_TASK_TYPES),
               "Array task_type_name[] is incorrectly sized.");

/****************************************
 * Task trackers
 ****************************************/

void
task_tracker_init(task_tracker         *tracker,
                  task_tracker_callback callback,
                  void                 *user_data)
{
   tracker->outstanding = 1;
   tracker->failed      = FALSE;
   tracker->status      = STATUS_OK;
   tracker->callback    = callback;
   tracker->user_data   = user_data;
   tracker->next        = NULL;
}

void
task_tracker_list_init(task_tracker_list *list)
{
   list->head = NULL;
}

void
task_tracker_add(task_tracker *tracker)
{
   platform_assert(tracker != NULL);
   __sync_fetch_and_add(&tracker->outstanding, 1);
}

static uint64
tracker_done_common(task_tracker *tracker, platform_status status)
{
   platform_assert(tracker != NULL);

   if (!SUCCESS(status)
       && __sync_bool_compare_and_swap(&tracker->failed, FALSE, TRUE))
   {
      tracker->status = status;
   }

   uint64 old_outstanding = __sync_fetch_and_sub(&tracker->outstanding, 1);
   platform_assert(0 < old_outstanding);

   return old_outstanding;
}

void
task_tracker_done(task_tracker      *tracker,
                  platform_status    status,
                  task_tracker_list *completed)
{
   uint64 old_outstanding = tracker_done_common(tracker, status);

   if (old_outstanding == 1 && tracker->callback != NULL) {
      platform_assert(completed != NULL);
      tracker->next   = completed->head;
      completed->head = tracker;
   }
}

/* Use this in cases where you want to document that this finish site should
 * never call the callback, e.g. in error paths inside locks. */
void
task_tracker_done_but_not_last(task_tracker *tracker, platform_status status)
{
   uint64 old_outstanding = tracker_done_common(tracker, status);
   platform_assert(1 < old_outstanding);
}

void
task_tracker_notify_all(task_tracker_list *completed)
{
   while (completed->head != NULL) {
      task_tracker         *tracker  = completed->head;
      task_tracker_callback callback = tracker->callback;
      completed->head                = tracker->next;
      tracker->next                  = NULL;

      if (callback != NULL) {
         callback(tracker);
      }
   }
}


/****************************************
 * Background task management
 ****************************************/

MIGHT_WAIT ENTERS_LOCK_SECTION static inline void
task_group_lock(task_group *group)
{
   platform_condvar_lock(&group->cv);
}

LEAVES_LOCK_SECTION static inline void
task_group_unlock(task_group *group)
{
   platform_condvar_unlock(&group->cv);
}

/* Caller must hold lock on the group. */
static task *
task_group_get_next_task(task_group *group)
{
   task_queue *tq            = &group->tq;
   task       *assigned_task = NULL;
   if (group->current_waiting_tasks == 0) {
      return assigned_task;
   }

   platform_assert(tq->head != NULL);
   platform_assert(tq->tail != NULL);

   uint64 outstanding_tasks =
      __sync_fetch_and_sub(&group->current_waiting_tasks, 1);
   platform_assert(outstanding_tasks != 0);

   assigned_task = tq->head;
   tq->head      = tq->head->next;
   if (tq->head == NULL) {
      platform_assert(tq->tail == assigned_task);
      tq->tail = NULL;
      platform_assert((outstanding_tasks == 1),
                      "outstanding_tasks=%lu\n",
                      outstanding_tasks);
      ;
   }

   return assigned_task;
}

/*
 * The caller must not hold the lock on the group. Clang does not ask for the
 * mark, because it cannot tell what the task might call.
 */
MIGHT_HELP static void
task_group_run_task(task_group *group, task *assigned_task, bool32 foreground)
{
   task_stats *stats   = NULL;
   timestamp   current = 0;
   if (group->use_stats) {
      stats   = &group->stats[stats_stripe(platform_get_tid())];
      current = platform_get_timestamp();
      timestamp queue_wait_time = current - assigned_task->enqueue_time;
      stats_add(&stats->total_queue_wait_time_ns, queue_wait_time);
      stats_max(&stats->max_queue_wait_time_ns, queue_wait_time);
      stats_add(foreground ? &stats->total_fg_task_executions
                           : &stats->total_bg_task_executions,
                1);
   }

   task_fn func          = assigned_task->func;
   assigned_task->func   = (task_fn)(void *)0xdeadbeef;
   timestamp trace_start = platform_trace_begin();
   func(assigned_task);
   platform_trace_end(foreground ? "task_fg" : "task_bg",
                      trace_start,
                      group - group->ts->group,
                      (uint64)(uintptr_t)func);

   if (stats) {
      timestamp elapsed = platform_timestamp_elapsed(current);
      // Only take the queue lock for a possible new maximum. Readers
      // take the same lock to keep the duration and function together.
      if (elapsed > stats_load(&stats->max_runtime_ns)) {
         task_group_lock(group);
         if (elapsed > stats_load(&stats->max_runtime_ns)) {
            __atomic_store_n(&stats->max_runtime_ns, elapsed, __ATOMIC_RELAXED);
            stats->max_runtime_func = func;
         }
         task_group_unlock(group);
      }
   }

   // A task can requeue itself. Give other workers a turn even when the
   // queue never empties. Both foreground and background callers have
   // dropped the queue lock here.
   yield_turn();
}

/*
 * task_worker_thread() - Worker function for the background task pool.
 *
 * This function is invoked when configured background threads are created.
 * We sit in an endless-loop looking for work to do and execute the tasks
 * enqueued.
 */
MIGHT_HELP static void
task_worker_thread(void *arg)
{
   task_group *group = (task_group *)arg;

   task_group_lock(group);

   while (group->bg.stop != TRUE) {
      /* Invariant: we hold the lock */
      task *task_to_run = NULL;
      task_to_run       = task_group_get_next_task(group);

      if (task_to_run != NULL) {
         __sync_fetch_and_add(&group->current_executing_tasks, 1);
         task_group_unlock(group);
         task_group_run_task(group, task_to_run, FALSE);
         task_group_lock(group);
         __sync_fetch_and_sub(&group->current_executing_tasks, 1);
      } else {
         platform_status rc = platform_condvar_wait(&group->cv);
         platform_assert_status_ok(rc);
      }
   }

   task_group_unlock(group);
}

/*
 * Function to terminate all background threads. They leave the tasks that are
 * still waiting to other threads.
 */
MIGHT_WAIT static void
task_group_stop_and_wait_for_threads(task_group *group)
{
   task_group_lock(group);

   uint64 num_threads = group->bg.num_threads;

   // Inform the background thread that it's time to exit now.
   group->bg.stop = TRUE;
   platform_condvar_broadcast(&group->cv);
   task_group_unlock(group);

   // Allow all background threads to wrap up their work.
   for (uint64 i = 0; i < num_threads; i++) {
      platform_status rc = platform_thread_join(&group->bg.threads[i]);
      platform_assert_status_ok(rc);
      __sync_fetch_and_sub(&group->bg.num_threads, 1);
   }
   // The process that joins the workers may leave before final teardown.
   if (group->bg.threads != NULL) {
      platform_free(group->ts->heap_id, group->bg.threads);
   }
}

/* This process must have stopped its background threads. */
static void
task_group_deinit(task_group *group)
{
   platform_assert(group->bg.num_threads == 0);
   platform_assert(group->bg.threads == NULL);
   platform_assert(group->tq.head == NULL);
   platform_assert(group->tq.tail == NULL);
   platform_assert(group->current_waiting_tasks == 0,
                   "Attempt to shut down task group with %lu waiting tasks",
                   group->current_waiting_tasks);
   platform_condvar_destroy(&group->cv);
}

MIGHT_WAIT static platform_status
task_group_init(task_group  *group,
                task_system *ts,
                bool32       use_stats,
                uint64       num_bg_threads)
{
   ZERO_CONTENTS(group);
   group->ts            = ts;
   group->use_stats     = use_stats;
   platform_heap_id hid = ts->heap_id;
   platform_status  rc;

   // Allow for both multiplication and the allocator's alignment rounding.
   if (num_bg_threads > (SIZE_MAX - (PLATFORM_CACHELINE_SIZE - 1))
                           / sizeof(*group->bg.threads))
   {
      return STATUS_NO_MEMORY;
   }

   rc = platform_condvar_init(&group->cv, hid != PROCESS_PRIVATE_HEAP_ID);
   if (!SUCCESS(rc) || num_bg_threads == 0) {
      return rc;
   }

   group->bg.threads =
      TYPED_ARRAY_MALLOC(hid, group->bg.threads, num_bg_threads);
   if (group->bg.threads == NULL) {
      rc = STATUS_NO_MEMORY;
      goto out;
   }

   for (uint64 i = 0; i < num_bg_threads; i++) {
      rc = platform_thread_create(&group->bg.threads[i],
                                  FALSE,
                                  task_worker_thread,
                                  (void *)group,
                                  ts->heap_id);
      if (!SUCCESS(rc)) {
         task_group_stop_and_wait_for_threads(group);
         goto out;
      }
      group->bg.num_threads++;
   }
   return STATUS_OK;

out:
   debug_assert(!SUCCESS(rc));
   platform_condvar_destroy(&group->cv);
   return rc;
}

/*
 * task_enqueue() - Adds one task to the task queue.
 */
void
task_enqueue(task_system *ts,
             task_type    type,
             task        *new_task,
             task_fn      func,
             bool32       at_head)
{
   debug_assert(type >= TASK_TYPE_FIRST && type < NUM_TASK_TYPES);
   memset(new_task, 0, sizeof(*new_task));
   new_task->func = func;
   new_task->ts   = ts;

   task_group *group = &ts->group[type];
   task_queue *tq    = &group->tq;

   task_group_lock(group);

   if (tq->tail) {
      if (at_head) {
         new_task->next = tq->head;
         tq->head       = new_task;
      } else {
         tq->tail->next = new_task;
         tq->tail       = new_task;
      }
   } else {
      platform_assert(tq->head == NULL);
      tq->head = tq->tail = new_task;
   }

   __sync_fetch_and_add(&group->current_waiting_tasks, 1);

   if (group->use_stats) {
      new_task->enqueue_time = platform_get_timestamp();
      task_stats *stats      = &group->stats[stats_stripe(platform_get_tid())];
      stats_max(&stats->max_outstanding_tasks, group->current_waiting_tasks);
      stats_add(&stats->total_tasks_enqueued, 1);
   }
   platform_condvar_signal(&group->cv);
   task_group_unlock(group);
}

/*
 * Run a task if the number of waiting tasks is at least
 * queue_scale_percent of the number of background threads for that
 * group.
 */
MIGHT_HELP static platform_status
task_group_perform_one(task_group *group, uint64 queue_scale_percent)
{
   // We do not hold the lock, so this may be changing.
   uint64 waiting_tasks =
      __atomic_load_n(&group->current_waiting_tasks, __ATOMIC_RELAXED);

   /* We do the queue size comparison in this round-about way to avoid
      integer overflow. */
   if (queue_scale_percent
       && 100 * waiting_tasks / queue_scale_percent
             < __atomic_load_n(&group->bg.num_threads, __ATOMIC_RELAXED))
   {
      return STATUS_TIMEDOUT;
   }

   // The task may need anything the caller holds.
   might_help();

   task_group_lock(group);
   task *assigned_task = task_group_get_next_task(group);
   if (assigned_task == NULL) {
      task_group_unlock(group);
      return STATUS_TIMEDOUT;
   }

   /*
    * It is important to update the current_executing_tasks while
    * holding the lock. The reason is that, if we release the lock
    * before updating current_executing_tasks, then another thread
    * might observe that both the number of enqueued tasks and the
    * number of executing tasks are both 0, and hence that the system
    * is quiescent, even though it is not.
    */
   __sync_fetch_and_add(&group->current_executing_tasks, 1);
   task_group_unlock(group);

   task_group_run_task(group, assigned_task, TRUE);
   __sync_fetch_and_sub(&group->current_executing_tasks, 1);
   return STATUS_OK;
}

/*
 * Perform a task only if there are more waiting tasks than
 * queue_scale_percent * num bg threads.
 */
platform_status
task_perform_one_if_needed(task_system *ts, uint64 queue_scale_percent)
{
   platform_status rc = STATUS_OK;
   for (task_type type = TASK_TYPE_FIRST; type != NUM_TASK_TYPES; type++) {
      rc = task_group_perform_one(&ts->group[type], queue_scale_percent);
      /* STATUS_TIMEDOUT means no task was waiting. */
      if (STATUS_IS_NE(rc, STATUS_TIMEDOUT)) {
         return rc;
      }
   }
   return rc;
}

void
task_perform_all(task_system *ts)
{
   platform_status rc;
   do {
      rc = task_perform_one(ts);
      debug_assert(SUCCESS(rc) || STATUS_IS_EQ(rc, STATUS_TIMEDOUT));
      /* STATUS_TIMEDOUT means no task was waiting. */
   } while (STATUS_IS_NE(rc, STATUS_TIMEDOUT));
}

bool32
task_system_is_quiescent(task_system *ts)
{
   for (task_type tt = TASK_TYPE_FIRST; tt < NUM_TASK_TYPES; tt++) {
      task_group_lock(&ts->group[tt]);
   }

   bool32 result = TRUE;
   for (task_type tt = TASK_TYPE_FIRST; tt < NUM_TASK_TYPES; tt++) {
      // Threads decrement current_executing_tasks without the lock.
      if (__atomic_load_n(&ts->group[tt].current_executing_tasks,
                          __ATOMIC_ACQUIRE)
          || ts->group[tt].current_waiting_tasks)
      {
         result = FALSE;
         break;
      }
   }

   for (task_type tt = TASK_TYPE_FIRST; tt < NUM_TASK_TYPES; tt++) {
      task_group_unlock(&ts->group[tt]);
   }

   return result;
}

void
help_wait(help_waiter *waiter)
{
   task_type type = waiter->task_type;
   debug_assert(type == TASK_TYPE_ANY
                || (type >= TASK_TYPE_FIRST && type < NUM_TASK_TYPES));
   platform_status rc =
      type == TASK_TYPE_ANY
         ? task_perform_one(waiter->ts)
         : task_group_perform_one(&waiter->ts->group[type], 0);
   if (SUCCESS(rc)) {
      // That may have been the task we need, so do not back off.
      waiter->state.backoff_ns = waiter->first_backoff_ns;
      wait_note_progress(&waiter->state);
      return;
   }
   debug_assert(STATUS_IS_EQ(rc, STATUS_TIMEDOUT));
   wait_backoff(&waiter->state, WAIT_LEVEL_HELP);
}

platform_status
task_perform_until_quiescent(task_system *ts)
{
   help_waiter waiter = HELP_WAITER(ts);
   while (!task_system_is_quiescent(ts)) {
      help_wait(&waiter);
   }
   return STATUS_OK;
}

/*
 * Validate that the task system configuration is basically supportable.
 */
static platform_status
task_config_valid(const uint64 num_background_threads[NUM_TASK_TYPES])
{
   uint64 normal_bg_threads   = num_background_threads[TASK_TYPE_NORMAL];
   uint64 memtable_bg_threads = num_background_threads[TASK_TYPE_MEMTABLE];

   // Until platform registration is unbounded, leave one ID for the caller.
   if (normal_bg_threads >= MAX_THREADS
       || memtable_bg_threads >= MAX_THREADS - normal_bg_threads)
   {
      platform_error_log("Total number of background threads configured"
                         ", normal_bg_threads=%lu, memtable_bg_threads=%lu, "
                         "must be <= %d.\n",
                         normal_bg_threads,
                         memtable_bg_threads,
                         (MAX_THREADS - 1));
      return STATUS_BAD_PARAM;
   }
   return STATUS_OK;
}

platform_status
task_system_config_init(task_system_config *task_cfg,
                        bool32              use_stats,
                        const uint64        num_bg_threads[NUM_TASK_TYPES])
{
   platform_status rc = task_config_valid(num_bg_threads);
   if (!SUCCESS(rc)) {
      return rc;
   }

   task_cfg->use_stats = use_stats;

   memcpy(task_cfg->num_background_threads,
          num_bg_threads,
          NUM_TASK_TYPES * sizeof(num_bg_threads[0]));
   return STATUS_OK;
}

MIGHT_WAIT static void
task_system_stop_and_wait_for_threads(task_system *ts)
{
   for (task_type type = TASK_TYPE_FIRST; type != NUM_TASK_TYPES; type++) {
      task_group_stop_and_wait_for_threads(&ts->group[type]);
   }
}

/* exit() would end the background threads in the middle of a task. */
MIGHT_WAIT static void
task_system_atexit_callback(threadid UNUSED_PARAM(pid), void *arg)
{
   task_system *ts = (task_system *)arg;
   // Nobody else waits for the tasks unless they are in shared memory.
   if (ts->heap_id != PROCESS_PRIVATE_HEAP_ID) {
      task_system_stop_and_wait_for_threads(ts);
   }
}

void
task_system_stop_threads(task_system *ts)
{
   // Only the process which runs the threads has added the callback.
   if (platform_remove_atexit_callback(&ts->atexit_callback)) {
      task_system_stop_and_wait_for_threads(ts);
   }
}

/*
 * -----------------------------------------------------------------------------
 * Task system initializer.
 *
 * Needs to be called at the beginning of the main thread that uses splinter,
 * similar to how __attribute__((constructor)) works.
 * -----------------------------------------------------------------------------
 */
platform_status
task_system_init(task_system              *ts,
                 platform_heap_id          hid,
                 const task_system_config *cfg)
{
   platform_status rc = task_config_valid(cfg->num_background_threads);
   if (!SUCCESS(rc)) {
      return rc;
   }

   ZERO_CONTENTS(ts);
   ts->cfg     = cfg;
   ts->heap_id = hid;

   bool32 have_workers = FALSE;
   for (task_type type = TASK_TYPE_FIRST; type != NUM_TASK_TYPES; type++) {
      platform_status rc = task_group_init(&ts->group[type],
                                           ts,
                                           cfg->use_stats,
                                           cfg->num_background_threads[type]);
      if (!SUCCESS(rc)) {
         /*
          * task_group_init() cleans up the group that failed.  Only preceding
          * groups reached a fully initialized state; later groups are still
          * zeroed.  Deinitializing either kind would operate on a destroyed or
          * uninitialized pthread mutex/condition variable.
          */
         while (type != TASK_TYPE_FIRST) {
            type--;
            task_group_stop_and_wait_for_threads(&ts->group[type]);
            task_group_deinit(&ts->group[type]);
         }
         return rc;
      }
      uint64 nbg_threads = cfg->num_background_threads[type];
      if (nbg_threads) {
         have_workers = TRUE;
         platform_default_log("Splinter task system created %lu"
                              " background thread%sof type '%s'.\n",
                              nbg_threads,
                              ((nbg_threads > 1) ? "s " : " "),
                              task_type_name[type]);
      }
   }
   if (have_workers) {
      ts->atexit_callback.termination = task_system_atexit_callback;
      ts->atexit_callback.arg         = ts;
      platform_add_atexit_callback(&ts->atexit_callback);
   }
   return STATUS_OK;
}

/*
 * -----------------------------------------------------------------------------
 * task_system_deinit() : Task system de-initializer.
 *
 * Tear down task system structures.
 * -----------------------------------------------------------------------------
 */
void
task_system_deinit(task_system *ts)
{
   task_system_stop_threads(ts);
   for (task_type type = TASK_TYPE_FIRST; type != NUM_TASK_TYPES; type++) {
      task_group_deinit(&ts->group[type]);
   }
}

MIGHT_WAIT static void
task_group_print_stats(task_group *group, task_type type)
{
   if (!group->use_stats) {
      platform_default_log("no stats\n");
      return;
   }

   task_stats global = {0};

   task_group_lock(group);
   for (uint64 i = 0; i < STATS_STRIPES; i++) {
      const task_stats *stats = &group->stats[i];
      global.total_bg_task_executions +=
         stats_load(&stats->total_bg_task_executions);
      global.total_fg_task_executions +=
         stats_load(&stats->total_fg_task_executions);
      global.total_queue_wait_time_ns +=
         stats_load(&stats->total_queue_wait_time_ns);
      uint64 runtime = stats_load(&stats->max_runtime_ns);
      if (runtime > global.max_runtime_ns) {
         global.max_runtime_ns   = runtime;
         global.max_runtime_func = stats->max_runtime_func;
      }
      uint64 wait = stats_load(&stats->max_queue_wait_time_ns);
      global.max_queue_wait_time_ns = MAX(global.max_queue_wait_time_ns, wait);
      uint64 outstanding            = stats_load(&stats->max_outstanding_tasks);
      global.max_outstanding_tasks =
         MAX(global.max_outstanding_tasks, outstanding);
      global.total_tasks_enqueued += stats_load(&stats->total_tasks_enqueued);
   }
   task_group_unlock(group);

   switch (type) {
      case TASK_TYPE_NORMAL:
         platform_default_log("\nMain Task Group Statistics\n");
         break;
      case TASK_TYPE_MEMTABLE:
         platform_default_log("\nMemtable Task Group Statistics\n");
         break;
      default:
         platform_assert(0);
         break;
   }
   platform_default_log("--------------------------------\n");
   platform_default_log("| max runtime (ns)     : %10lu\n",
                        global.max_runtime_ns);
   platform_default_log("| max runtime func     : %10p\n",
                        global.max_runtime_func);
   platform_default_log("| total queue_wait_time (ns)   : %10lu\n",
                        global.total_queue_wait_time_ns);
   platform_default_log("| max queue_wait_time (ns)     : %10lu\n",
                        global.max_queue_wait_time_ns);

   uint64 nbytes = (global.total_tasks_enqueued * sizeof(task));
   platform_default_log("| total tasks enqueued : %lu consumed=%lu bytes (%s) "
                        "of memory\n",
                        global.total_tasks_enqueued,
                        nbytes,
                        size_str(nbytes));

   platform_default_log("| total bg tasks run      : %10lu\n",
                        global.total_bg_task_executions);
   platform_default_log("| total fg tasks run      : %10lu\n",
                        global.total_fg_task_executions);
   platform_default_log(
      "| current waiting tasks : %lu\n",
      __atomic_load_n(&group->current_waiting_tasks, __ATOMIC_RELAXED));
   platform_default_log("| max outstanding tasks : %lu\n",
                        global.max_outstanding_tasks);
   platform_default_log("\n");
}

void
task_print_stats(task_system *ts)
{
   for (task_type type = TASK_TYPE_FIRST; type != NUM_TASK_TYPES; type++) {
      task_group_print_stats(&ts->group[type], type);
   }
}

void
task_reset_stats(task_system *ts)
{
   for (task_type type = TASK_TYPE_FIRST; type != NUM_TASK_TYPES; type++) {
      memset(ts->group[type].stats, 0, sizeof(ts->group[type].stats));
   }
}
