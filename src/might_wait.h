// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * might_wait.h --
 *
 *     Compile-time checks of where the code waits. See wait.h for how to wait.
 *
 *     Mark every function which might wait, on its first declaration. If more
 *     than one of these marks fits, use the last of them:
 *
 *     Mark        The function might             Its caller must not hold
 *     ----------  -----------------------------  ------------------------
 *     MIGHT_SPIN  wait for a spin lock           a spin lock
 *     MIGHT_WAIT  yield, block, or wait for I/O  a spin lock
 *     MIGHT_HELP  run a queued task              any lock listed in wait.h
 *
 *     Clang's thread-safety analysis then verifies that
 *
 *     - no function calls one with a stronger mark, so a function which is not
 *       marked does not wait;
 *     - nothing calls a marked function while holding a lock that its mark
 *       forbids;
 *     - every path releases the spin locks that it takes.
 *
 *     So spin locks are leaf locks: nothing waits while holding one, not even
 *     for another spin lock.
 *
 *     If a function which is stored in a struct has a mark, put CALL_ and the
 *     same mark on the member. Clang does not check a call through a pointer,
 *     but it then lets only functions with that mark read the pointer.
 *
 *     Clang cannot tell that a system call blocks, or what any other function
 *     pointer might call. A function which waits only through one of those
 *     still needs the mark, but the compiler does not ask for it.
 *
 *     Never mark an I/O completion callback MIGHT_WAIT or MIGHT_HELP. It may
 *     only spin, and without the mark the compiler checks that.
 */

#pragma once

#if defined(__clang__)
#   define WAIT_ATTRIBUTE(...) __attribute__((__VA_ARGS__))
#else
#   define WAIT_ATTRIBUTE(...)
#endif

struct WAIT_ATTRIBUTE(capability("spin section")) wait_spin_section {
   int unused;
};
struct WAIT_ATTRIBUTE(capability("lock section")) wait_lock_section {
   int unused;
};
struct WAIT_ATTRIBUTE(capability("mark")) wait_mark {
   int unused;
};
/* These exist only for the analysis. They are never defined. */
extern struct wait_spin_section in_spin_section;
extern struct wait_lock_section in_lock_section;
extern struct wait_mark         might_wait;
extern struct wait_mark         might_help;

/*
 * Nothing acquires might_wait or might_help, so a function has them only if it
 * is marked itself. Code outside of the library, such as the tests, need not
 * mark its functions.
 */
#ifdef SPLINTERDB_UNMARKED_WAITS_ALLOWED
#   define MIGHT_SPIN WAIT_ATTRIBUTE(locks_excluded(&in_spin_section))
#   define MIGHT_WAIT WAIT_ATTRIBUTE(locks_excluded(&in_spin_section))
#   define MIGHT_HELP                                                          \
      WAIT_ATTRIBUTE(locks_excluded(&in_spin_section, &in_lock_section))
#   define CALL_MIGHT_SPIN
#   define CALL_MIGHT_WAIT
#   define CALL_MIGHT_HELP
#else
#   define MIGHT_SPIN WAIT_ATTRIBUTE(requires_capability(!&in_spin_section))
#   define MIGHT_WAIT                                                          \
      WAIT_ATTRIBUTE(requires_capability(&might_wait, !&in_spin_section))
#   define MIGHT_HELP                                                          \
      WAIT_ATTRIBUTE(requires_capability(                                      \
         &might_wait, &might_help, !&in_spin_section, !&in_lock_section))
#   define CALL_MIGHT_SPIN WAIT_ATTRIBUTE(guarded_by(!&in_spin_section))
#   define CALL_MIGHT_WAIT                                                     \
      WAIT_ATTRIBUTE(guarded_by(&might_wait), guarded_by(!&in_spin_section))
#   define CALL_MIGHT_HELP                                                     \
      CALL_MIGHT_WAIT                                                          \
      WAIT_ATTRIBUTE(guarded_by(&might_help), guarded_by(!&in_lock_section))
#endif

/* For the functions which take and release a spin lock. */
#define ENTERS_SPIN_SECTION                                                    \
   MIGHT_SPIN WAIT_ATTRIBUTE(acquire_capability(&in_spin_section))
#define LEAVES_SPIN_SECTION WAIT_ATTRIBUTE(release_capability(&in_spin_section))

/*
 * For the functions which take and release any other lock whose holder must not
 * run a queued task, and for those which return with one held or release their
 * caller's. Clang does not ask for these marks, and does not check that such a
 * lock is released.
 */
#define ENTERS_LOCK_SECTION WAIT_ATTRIBUTE(assert_capability(&in_lock_section))
#define LEAVES_LOCK_SECTION                                                    \
   WAIT_ATTRIBUTE(assert_capability(&in_lock_section),                         \
                  release_capability(&in_lock_section))

/*
 * Clang does not check the functions which have one of these. The first is for
 * those which implement a lock, and the second for those which clang wrongly
 * says might wait. If one of the latter might spin, mark it MIGHT_SPIN too.
 */
#define IMPLEMENTS_LOCK WAIT_ATTRIBUTE(no_thread_safety_analysis)
#define DOES_NOT_WAIT   WAIT_ATTRIBUTE(no_thread_safety_analysis)
