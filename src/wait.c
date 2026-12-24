// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * wait.c --
 *
 *     Implements the waits in wait.h, except for help_wait(), which is in
 *     task.c.
 */

#define SPLINTERDB_RAW_WAITS_ALLOWED

#include "wait.h"
#include "platform_io.h"
#include "platform_threads.h"

/* Look at the condition again after each completion. */
#define WAIT_MAX_IO_EVENTS (1)

#if WAIT_CHECKS

static __thread uint64 wait_held[NUM_WAIT_RESOURCES];

static const char *wait_resource_name[NUM_WAIT_RESOURCES] = {
   [WAIT_RESOURCE_SPIN_LOCK]   = "a spin lock",
   [WAIT_RESOURCE_IO_CALLBACK] = "an I/O completion callback",
   [WAIT_RESOURCE_MUTEX]       = "a mutex",
   [WAIT_RESOURCE_PAGE_CLAIM]  = "a page claim or write lock",
   [WAIT_RESOURCE_INSERT_LOCK] = "the memtable insert lock",
};

static const char *wait_level_name[] = {
   [WAIT_LEVEL_YIELD] = "yield",
   [WAIT_LEVEL_IO]    = "wait for I/O",
   [WAIT_LEVEL_HELP]  = "run a queued task",
};

void
wait_note_acquired(wait_resource resource)
{
   wait_held[resource]++;
}

void
wait_note_released(wait_resource resource)
{
   platform_assert(wait_held[resource] != 0,
                   "thread %lu releases %s which it did not acquire",
                   platform_get_tid(),
                   wait_resource_name[resource]);
   wait_held[resource]--;
}

void
wait_assert_allowed(wait_level level, const char *func, int line)
{
   wait_resource num_forbidden = level == WAIT_LEVEL_HELP
                                    ? NUM_WAIT_RESOURCES
                                    : WAIT_RESOURCE_IO_CALLBACK + 1;
   for (wait_resource r = 0; r < num_forbidden; r++) {
      platform_assert(wait_held[r] == 0,
                      "%s():%d may %s, which is not allowed inside %s "
                      "(thread %lu holds %lu). See wait.h.",
                      func,
                      line,
                      wait_level_name[level],
                      wait_resource_name[r],
                      platform_get_tid(),
                      wait_held[r]);
   }
#   if PLATFORM_COOP_SIM
   platform_coop_maybe_yield();
#   endif
}

#endif // WAIT_CHECKS

void
wait_backoff(wait_state *state, wait_level level)
{
#if WAIT_CHECKS
   wait_assert_allowed(level, state->func, state->line);
#endif
#if PLATFORM_COOP_SIM
   platform_coop_check_stuck(&state->start_ns, state->func, state->line);
   platform_coop_wait_begin(state->func, state->line);
#endif
   platform_backoff(state->backoff_ns);
   state->backoff_ns = MIN(2 * state->backoff_ns, state->max_backoff_ns);
   state->num_waits++;
#if PLATFORM_COOP_SIM
   platform_coop_wait_end();
#endif
}

void
yield_wait(yield_waiter *waiter)
{
   wait_backoff(&waiter->state, WAIT_LEVEL_YIELD);
}

bool32
yield_wait_bounded(yield_waiter *waiter, uint64 max_waits)
{
   if (waiter->state.num_waits >= max_waits) {
      return FALSE;
   }
   yield_wait(waiter);
   return TRUE;
}

void
io_wait(io_waiter *waiter)
{
   io_cleanup(waiter->io, WAIT_MAX_IO_EVENTS);
   wait_backoff(&waiter->state, WAIT_LEVEL_IO);
}

void
yield_turn(void)
{
   wait_assert_allowed(WAIT_LEVEL_YIELD, __func__, __LINE__);
   platform_yield();
}
