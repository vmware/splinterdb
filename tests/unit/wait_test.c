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
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include "ctest.h"
#include "platform_condvar.h"
#include "platform_spinlock.h"
#include "platform_threads.h"
#include "platform_units.h"
#include "unit_tests.h"
#include "wait.h"

CTEST_DATA(wait){};

CTEST_SETUP(wait)
{
   platform_register_thread();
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
   platform_spinlock_init(&first);
   platform_spinlock_init(&second);
   platform_spin_lock(&first);
   platform_spin_lock(&second);
}

DOES_NOT_WAIT static void
help_with_a_condvar_locked(void *arg)
{
   platform_condvar cv;
   platform_condvar_init(&cv, FALSE);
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
