// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * wait.h --
 *
 *     Every loop that waits for something waits through this file.
 *
 *     A wait is correct if its step can make the condition come true, and if
 *     the waiter holds nothing that the step may need. There are four levels.
 *     IO and HELP both yield too.
 *
 *     Level  Use when the condition is made true by     The waiter must not
 *     -----  -----------------------------------------  -------------------
 *     SPIN   a thread in a short section which never    hold a spin lock
 *            yields
 *     YIELD  a thread which may be suspended            (same, or) be in an I/O
 *                                                       callback
 *     IO     an I/O completion, which some thread must  (same as YIELD)
 *            process
 *     HELP   a queued task, which some thread must run  (same, and) hold a page
 *                                                       claim, page write lock,
 *                                                       mutex, or memtable
 *                                                       insert lock
 *
 *     Choose the level by asking who makes the condition true. If the waiter
 *     holds something that its level forbids, release everything and start
 *     over; the btree's retry_claim does this.
 *
 *     HELP does not poll for I/O, because a task which needs I/O polls for it
 *     while it runs. If an I/O callback ever enqueues a task, HELP must poll.
 *     When processes share a cache, each needs a thread which polls, because
 *     one process cannot poll for another's I/O.
 *
 *     Prefer a function owned by the module which owns the condition, such as
 *     cache_get_claimed() or cache_wait_for_writeback(), to a new loop.
 *
 *     The level is part of the waiter's type, so passing a waiter to the wrong
 *     level's function does not compile:
 *
 *        yield_waiter waiter = YIELD_WAITER;
 *        while (!try_get_the_thing()) {
 *           yield_wait(&waiter);
 *        }
 *
 *     Waiting for the thing may involve releasing and reacquiring other things.
 *     That is ordinary code in the loop.
 *
 *     See docs/waiting.md for how these rules are checked.
 */

#pragma once

#include "might_wait.h"
#include "platform_assert.h"
#include "platform_coop_sim.h"
#include "platform_sleep.h"
#include "platform_util.h"

typedef struct io_handle   io_handle;
typedef struct task_system task_system;

/*
 * Checking the rules updates per-thread counts at every lock and unlock, so
 * only debug builds do it.
 */
#if SPLINTER_DEBUG || PLATFORM_COOP_SIM
#   define WAIT_CHECKS 1
#else
#   define WAIT_CHECKS 0
#endif

/*
 *-----------------------------------------------------------------------------
 * Run-time checks
 *-----------------------------------------------------------------------------
 */

/*
 * Things which restrict how the thread holding them may wait, from the most
 * restrictive to the least.
 */
typedef enum wait_resource {
   WAIT_RESOURCE_SPIN_LOCK,
   WAIT_RESOURCE_IO_CALLBACK, // the thread is running a completion callback
   WAIT_RESOURCE_MUTEX,
   WAIT_RESOURCE_PAGE_CLAIM, // or a page write lock, which includes a claim
   WAIT_RESOURCE_INSERT_LOCK,
   NUM_WAIT_RESOURCES,
} wait_resource;

typedef enum wait_level {
   WAIT_LEVEL_SPIN,
   WAIT_LEVEL_YIELD,
   WAIT_LEVEL_IO,
   WAIT_LEVEL_HELP,
} wait_level;

#if WAIT_CHECKS

/* The calling thread acquired or released one of these. */
ENTERS_LOCK_SECTION void
wait_note_acquired(wait_resource resource);

LEAVES_LOCK_SECTION void
wait_note_released(wait_resource resource);

/* Asserts that the calling thread may wait at this level. */
void
wait_assert_allowed(wait_level level, const char *func, int line);

#else

ENTERS_LOCK_SECTION static inline void
wait_note_acquired(wait_resource UNUSED_PARAM(resource))
{
}

LEAVES_LOCK_SECTION IMPLEMENTS_LOCK static inline void
wait_note_released(wait_resource UNUSED_PARAM(resource))
{
}

static inline void
wait_assert_allowed(wait_level  UNUSED_PARAM(level),
                    const char *UNUSED_PARAM(func),
                    int         UNUSED_PARAM(line))
{
}

#endif

/*
 * Begin a function with one of these if it sometimes waits at that level, so
 * that calling it with something forbidden held fails every time and not only
 * when it happens to wait. Like might_sleep() in the Linux kernel.
 */
#define might_spin()        wait_might_spin(__func__, __LINE__)
#define might_yield()       wait_might_wait(WAIT_LEVEL_YIELD, __func__, __LINE__)
#define might_wait_for_io() wait_might_wait(WAIT_LEVEL_IO, __func__, __LINE__)
#define might_help()        wait_might_help(__func__, __LINE__)

MIGHT_SPIN static inline void
wait_might_spin(const char *func, int line)
{
   wait_assert_allowed(WAIT_LEVEL_SPIN, func, line);
}

MIGHT_WAIT static inline void
wait_might_wait(wait_level level, const char *func, int line)
{
   wait_assert_allowed(level, func, line);
#if PLATFORM_COOP_SIM
   platform_coop_maybe_yield();
#endif
}

MIGHT_HELP static inline void
wait_might_help(const char *func, int line)
{
   wait_might_wait(WAIT_LEVEL_HELP, func, line);
}

/*
 *-----------------------------------------------------------------------------
 * Waiters
 *-----------------------------------------------------------------------------
 */

typedef struct wait_state {
   uint64 backoff_ns;
   uint64 max_backoff_ns;
   uint64 num_waits;
#if WAIT_CHECKS
   const char *func;
   int         line;
   uint64      start_ns;
#endif
} wait_state;

#if WAIT_CHECKS
#   define WAIT_STATE(first_ns, max_ns)                                        \
      {.backoff_ns     = (first_ns),                                           \
       .max_backoff_ns = (max_ns),                                             \
       .func           = __func__,                                             \
       .line           = __LINE__}
#else
#   define WAIT_STATE(first_ns, max_ns)                                        \
      {.backoff_ns = (first_ns), .max_backoff_ns = (max_ns)}
#endif

typedef struct yield_waiter {
   wait_state state;
} yield_waiter;

typedef struct io_waiter {
   wait_state state;
   io_handle *io;
} io_waiter;

typedef struct help_waiter {
   wait_state   state;
   task_system *ts;
   uint64       first_backoff_ns; // restored after running a task
} help_waiter;

/*
 * Each wait backs off for twice as long as the last, from first_ns up to
 * max_ns. These bound how long the waiter can take to notice that the
 * condition came true. They do not affect correctness.
 */
#define YIELD_WAITER_WITH_BACKOFF(first_ns, max_ns)                            \
   ((yield_waiter){.state = WAIT_STATE(first_ns, max_ns)})
#define YIELD_WAITER YIELD_WAITER_WITH_BACKOFF(1, 2048)

/* io_cleanup() paces these waits, so they need no backoff of their own. */
#define IO_WAITER(io_handle_ptr)                                               \
   ((io_waiter){.state = WAIT_STATE(0, 0), .io = (io_handle_ptr)})

#define HELP_WAITER_WITH_BACKOFF(task_system_ptr, first_ns, max_ns)            \
   ((help_waiter){.state            = WAIT_STATE(first_ns, max_ns),            \
                  .ts               = (task_system_ptr),                       \
                  .first_backoff_ns = (first_ns)})
#define HELP_WAITER(task_system_ptr)                                           \
   HELP_WAITER_WITH_BACKOFF(task_system_ptr, 1, 1 << 16)

/*
 *-----------------------------------------------------------------------------
 * Waits
 *
 * Call one of these once per iteration, after finding that the condition is
 * false.
 *-----------------------------------------------------------------------------
 */

/* The holder must never yield or block, on any path, while we could be here. */
BEGIN_RAW_WAITS
MIGHT_SPIN static inline void
spin_wait(void)
{
   platform_pause();
}
END_RAW_WAITS

MIGHT_WAIT void
yield_wait(yield_waiter *waiter);

/*
 * For a waiter which holds something that the thread it waits for may need.
 * Returns FALSE, without waiting, once the waiter has waited max_waits times.
 * The caller must then release what it holds and start over.
 */
MIGHT_WAIT __attribute__((warn_unused_result)) bool32
yield_wait_bounded(yield_waiter *waiter, uint64 max_waits);

MIGHT_WAIT void
io_wait(io_waiter *waiter);

/* Defined in task.c. Runs a queued task if there is one. */
MIGHT_HELP void
help_wait(help_waiter *waiter);

/* For implementing waits: the backoff which ends each of them. */
MIGHT_WAIT void
wait_backoff(wait_state *state, wait_level level);

/* For implementing waits: a wait which made progress is not stuck. */
static inline void
wait_note_progress(wait_state *UNUSED_PARAM(state))
{
#if WAIT_CHECKS
   state->start_ns = 0;
#endif
}

/*
 * Give other threads a turn between steps of a long job. This is not a wait:
 * the caller has work to do, and is only being fair.
 */
MIGHT_WAIT void
yield_turn(void);
