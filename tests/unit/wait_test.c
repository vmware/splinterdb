// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * -----------------------------------------------------------------------------
 * wait_test.c --
 *
 *  Tests the waits in wait.h, and the checks that they are used correctly. The
 *  checks abort, so each one runs in a forked child.
 * -----------------------------------------------------------------------------
 */
#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include "async.h"
#include "ctest.h"
#include "platform_condvar.h"
#include "platform_spinlock.h"
#include "platform_threads.h"
#include "platform_time.h"
#include "platform_units.h"
#include "unit_tests.h"
#include "wait.h"

CTEST_DATA(wait){};

CTEST_SETUP(wait)
{
   ASSERT_EQUAL(0, platform_register_thread());
}

CTEST_TEARDOWN(wait)
{
   platform_deregister_thread();
}

CTEST2(wait, test_backoff_doubles_up_to_its_maximum)
{
   (void)data;
   yield_waiter waiter       = YIELD_WAITER_WITH_BACKOFF(100, 1000);
   uint64       expected[]   = {100, 200, 400, 800, 1000, 1000};
   uint64       num_expected = ARRAY_SIZE(expected);
   for (uint64 i = 0; i < num_expected; i++) {
      ASSERT_EQUAL(expected[i], waiter.state.backoff_ns);
      yield_wait(&waiter);
   }

   // Zero never grows: such a waiter only yields.
   waiter = YIELD_WAITER_WITH_BACKOFF(0, 0);
   yield_wait(&waiter);
   ASSERT_EQUAL(0, waiter.state.backoff_ns);
}

CTEST2(wait, test_bounded_wait_gives_up)
{
   (void)data;
   yield_waiter waiter    = YIELD_WAITER;
   uint64       num_waits = 0;
   while (yield_wait_bounded(&waiter, 3)) {
      num_waits++;
   }
   ASSERT_EQUAL(3, num_waits);
   ASSERT_FALSE(yield_wait_bounded(&waiter, 3));
}

/*
 * Async wait queues. In these tests, one thread waits for a condition, and
 * another makes it true and calls one of the release functions.
 */
typedef void (*release_fn)(async_wait_queue *queue);

static const release_fn release_fns[] = {async_wait_queue_release_one,
                                         async_wait_queue_release_all};

typedef struct queue_test {
   async_wait_queue queue;
   release_fn       release;
   uint64           num_callbacks;
   // One thread writes these while the other reads them.
   uint64 condition;
   uint64 started_round;
   uint64 released_round;
} queue_test;

static void
count_callback(void *arg)
{
   queue_test *test = arg;
   __sync_fetch_and_add(&test->num_callbacks, 1);
}

static void
make_true_and_release(queue_test *test)
{
   __sync_fetch_and_add(&test->condition, 1);
   test->release(&test->queue);
}

#if !PLATFORM_COOP_SIM

static void *
release_once(void *arg)
{
   make_true_and_release(arg);
   return NULL;
}

/*
 * A waiter which holds the lock may have found the condition false, but not be
 * on the queue yet. A release must not miss it. This cannot happen in the
 * simulation, because a thread which holds the lock never yields.
 */
CTEST2(wait, test_release_sees_waiter_getting_on_queue)
{
   (void)data;
   for (uint64 i = 0; i < ARRAY_SIZE(release_fns); i++) {
      queue_test   test = {.release = release_fns[i]};
      async_waiter waiter;
      pthread_t    thread;
      async_wait_queue_init(&test.queue);
      async_waiter_init(&waiter);

      async_wait_queue_lock(&test.queue);
      platform_assert(pthread_create(&thread, NULL, release_once, &test) == 0);
      while (!__atomic_load_n(&test.condition, __ATOMIC_ACQUIRE)) {
         usleep(100);
      }
      // The thread looks at the queue in the meantime.
      usleep(10000);
      async_wait_queue_append(&test.queue, &waiter, count_callback, &test);
      async_wait_queue_unlock(&test.queue);

      platform_assert(pthread_join(thread, NULL) == 0);
      ASSERT_EQUAL(1, test.num_callbacks, "release function %lu\n", i);
   }
}

#endif // !PLATFORM_COOP_SIM

// clang-format off
DEFINE_ASYNC_STATE(wait_for_condition_state, 1,
   param, queue_test *,      test,
   param, async_callback_fn, callback,
   param, void *,            callback_arg,
   local, async_waiter,      waiter)
// clang-format on

static async_status
wait_for_condition(wait_for_condition_state *state)
{
   async_begin(state, 0);
   async_wait_on_queue_until(
      __atomic_load_n(&state->test->condition, __ATOMIC_ACQUIRE),
      state,
      &state->test->queue,
      &state->waiter,
      state->callback,
      state->callback_arg);
   async_return(state);
}

static void
wait_for_round(uint64 *round, uint64 value)
{
   for (uint64 i = 1; __atomic_load_n(round, __ATOMIC_ACQUIRE) != value; i++) {
      if (i % 1000 == 0) {
         sched_yield();
      }
   }
}

/* Moves the threads against each other, to try different interleavings. */
static void
delay(uint64 num_steps)
{
   for (volatile uint64 i = 0; i < num_steps; i++) {
   }
}

static void *
release_in_rounds(void *arg)
{
   queue_test *test = arg;
   for (uint64 round = 1;; round++) {
      wait_for_round(&test->started_round, round);
      if (test->release == NULL) {
         return NULL;
      }
      delay(round / 64 % 64);
      make_true_and_release(test);
      __atomic_store_n(&test->released_round, round, __ATOMIC_RELEASE);
   }
}

/*
 * In each round, both threads run at once. Afterwards, the waiter must have
 * seen that the condition is true, or its callback must have been called.
 */
CTEST2(wait, test_queue_loses_no_wakeup)
{
   (void)data;
   for (uint64 i = 0; i < ARRAY_SIZE(release_fns); i++) {
      queue_test test = {.release = release_fns[i]};
      pthread_t  thread;
      async_wait_queue_init(&test.queue);
      platform_assert(pthread_create(&thread, NULL, release_in_rounds, &test)
                      == 0);

      bool32    lost  = FALSE;
      uint64    round = 1;
      timestamp start = platform_get_timestamp();
      while (!lost && platform_timestamp_elapsed(start) < 200 * MILLION) {
         wait_for_condition_state state;
         test.condition     = 0;
         test.num_callbacks = 0;
         wait_for_condition_state_init(&state, &test, count_callback, &test);
         async_waiter_init(&state.waiter);
         __atomic_store_n(&test.started_round, round, __ATOMIC_RELEASE);
         delay(round % 64);
         async_status status = wait_for_condition(&state);
         wait_for_round(&test.released_round, round);
         uint64 expected = status == ASYNC_STATUS_RUNNING ? 1 : 0;
         lost            = test.num_callbacks != expected;
         round++;
      }

      // Stop the thread.
      test.release = NULL;
      __atomic_store_n(&test.started_round, round, __ATOMIC_RELEASE);
      platform_assert(pthread_join(thread, NULL) == 0);
      ASSERT_FALSE(lost, "release function %lu, round %lu\n", i, round - 1);
   }
}

#if WAIT_CHECKS

typedef void (*child_fn)(void *arg);

/* Returns TRUE if fn aborts, and FALSE if it returns. */
static bool32
aborts(child_fn fn, void *arg)
{
   fflush(NULL);
   pid_t pid = fork();
   platform_assert(pid >= 0);
   if (pid == 0) {
      // The failure is expected, so do not report it or dump core.
      struct rlimit no_core = {0};
      setrlimit(RLIMIT_CORE, &no_core);
      if (freopen("/dev/null", "w", stderr) == NULL) {
         _exit(1);
      }
      fn(arg);
      _exit(0);
   }

   int status;
   platform_assert(waitpid(pid, &status, 0) == pid);
   if (WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT) {
      return TRUE;
   }
   platform_assert(WIFEXITED(status) && WEXITSTATUS(status) == 0,
                   "unexpected child status %d",
                   status);
   return FALSE;
}

typedef struct check_case {
   wait_resource resource;
   wait_level    level;
} check_case;

static void
wait_while_holding(void *arg)
{
   check_case *c = arg;
   wait_note_acquired(c->resource);
   wait_assert_allowed(c->level, __func__, __LINE__);
   wait_note_released(c->resource);
   // Nothing is forbidden any more.
   might_help();
}

CTEST2(wait, test_checks_reject_exactly_the_forbidden_waits)
{
   (void)data;
   static const bool32 forbidden[NUM_WAIT_RESOURCES][WAIT_LEVEL_HELP + 1] = {
      // clang-format off
      //                             SPIN   YIELD  IO     HELP
      [WAIT_RESOURCE_SPIN_LOCK]   = {TRUE,  TRUE,  TRUE,  TRUE},
      [WAIT_RESOURCE_IO_CALLBACK] = {FALSE, TRUE,  TRUE,  TRUE},
      [WAIT_RESOURCE_MUTEX]       = {FALSE, FALSE, FALSE, TRUE},
      [WAIT_RESOURCE_PAGE_CLAIM]  = {FALSE, FALSE, FALSE, TRUE},
      [WAIT_RESOURCE_INSERT_LOCK] = {FALSE, FALSE, FALSE, TRUE},
      // clang-format on
   };
   for (wait_resource r = 0; r < NUM_WAIT_RESOURCES; r++) {
      for (wait_level l = WAIT_LEVEL_SPIN; l <= WAIT_LEVEL_HELP; l++) {
         check_case c = {.resource = r, .level = l};
         ASSERT_EQUAL(forbidden[r][l],
                      aborts(wait_while_holding, &c),
                      "resource %d, level %d",
                      r,
                      l);
      }
   }
}

/* Clang rejects the next two functions too, so it must not check them. */
DOES_NOT_WAIT static void
take_a_second_spin_lock(void *arg)
{
   platform_spinlock first, second;
   platform_assert_status_ok(platform_spinlock_init(&first));
   platform_assert_status_ok(platform_spinlock_init(&second));
   platform_spin_lock(&first);
   platform_spin_lock(&second);
}

DOES_NOT_WAIT static void
help_with_a_condvar_locked(void *arg)
{
   platform_condvar cv;
   platform_assert_status_ok(platform_condvar_init(&cv, FALSE));
   platform_condvar_lock(&cv);
   might_help();
}

CTEST2(wait, test_checks_notice_locks)
{
   (void)data;
   ASSERT_TRUE(aborts(take_a_second_spin_lock, NULL));
   ASSERT_TRUE(aborts(help_with_a_condvar_locked, NULL));
}

static void
release_what_was_not_acquired(void *arg)
{
   wait_note_released(WAIT_RESOURCE_PAGE_CLAIM);
}

CTEST2(wait, test_checks_reject_unmatched_release)
{
   (void)data;
   ASSERT_TRUE(aborts(release_what_was_not_acquired, NULL));
}

static void
help_while_holding_nothing(void *arg)
{
   might_help();
}

static void
hold_a_claim_while_another_thread_helps(void *arg)
{
   wait_note_acquired(WAIT_RESOURCE_PAGE_CLAIM);
   platform_thread thread;
   platform_status rc = platform_thread_create(
      &thread, FALSE, help_while_holding_nothing, NULL, platform_get_heap_id());
   platform_assert_status_ok(rc);
   rc = platform_thread_join(&thread);
   platform_assert_status_ok(rc);
   wait_note_released(WAIT_RESOURCE_PAGE_CLAIM);
}

CTEST2(wait, test_checks_count_each_thread_separately)
{
   (void)data;
   ASSERT_FALSE(aborts(hold_a_claim_while_another_thread_helps, NULL));
}

#endif // WAIT_CHECKS

#if PLATFORM_COOP_SIM

typedef enum waiting_style {
   WAIT_CORRECTLY,
   WAIT_WITHOUT_YIELDING,
   WAIT_FOR_WHAT_NEVER_COMES,
} waiting_style;

static void *
set_flag(void *arg)
{
   __atomic_store_n((bool32 *)arg, TRUE, __ATOMIC_RELEASE);
   return NULL;
}

static void
wait_for_another_thread(void *arg)
{
   waiting_style style = *(waiting_style *)arg;
   // Wait long enough that a busy machine does not look like a hang.
   platform_coop_set_limits(SEC_TO_NSEC(2), SEC_TO_NSEC(2));

   bool32    flag = FALSE;
   pthread_t thread;
   int       rc = pthread_create(&thread, NULL, set_flag, &flag);
   platform_assert(rc == 0);

   yield_waiter waiter = YIELD_WAITER;
   while (style == WAIT_FOR_WHAT_NEVER_COMES
          || !__atomic_load_n(&flag, __ATOMIC_ACQUIRE))
   {
      if (style == WAIT_WITHOUT_YIELDING) {
         spin_wait();
      } else {
         yield_wait(&waiter);
      }
   }
   pthread_join(thread, NULL);
}

CTEST2(wait, test_simulation_reports_hangs)
{
   (void)data;
   waiting_style style = WAIT_CORRECTLY;
   ASSERT_FALSE(aborts(wait_for_another_thread, &style));
   style = WAIT_WITHOUT_YIELDING;
   ASSERT_TRUE(aborts(wait_for_another_thread, &style));
   style = WAIT_FOR_WHAT_NEVER_COMES;
   ASSERT_TRUE(aborts(wait_for_another_thread, &style));
}

#endif // PLATFORM_COOP_SIM
