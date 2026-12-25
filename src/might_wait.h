// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * might_wait.h --
 *
 *     Compile-time checks of where the code waits. See wait.h for how to wait.
 *
 *     Mark every function which might wait MIGHT_WAIT, on its first
 *     declaration. Clang's thread-safety analysis then verifies that
 *
 *     - only functions marked MIGHT_WAIT call it, so a function which is not
 *       marked does not wait;
 *     - nothing calls it while holding a spin lock;
 *     - every path releases the spin locks that it takes.
 *
 *     Mark a function pointer in a struct CALL_MIGHT_WAIT, if a function stored
 *     there might wait. Clang does not check a call through a pointer, but it
 *     then lets only functions marked MIGHT_WAIT read the pointer.
 *
 *     Clang cannot tell that a system call blocks, or what any other function
 *     pointer might call. A function which waits only through one of those
 *     still needs the mark, but the compiler does not ask for it.
 *
 *     Do not mark I/O completion callbacks. They may not wait, and leaving them
 *     unmarked makes the compiler check that.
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
struct WAIT_ATTRIBUTE(capability("mark")) wait_mark {
   int unused;
};
/* These exist only for the analysis. They are never defined. */
extern struct wait_spin_section in_spin_section;
extern struct wait_mark         might_wait;

/*
 * Nothing acquires might_wait, so a function has it only if it is marked
 * itself. Code outside of the library, such as the tests, need not mark its
 * functions.
 */
#ifdef SPLINTERDB_UNMARKED_WAITS_ALLOWED
#   define MIGHT_WAIT WAIT_ATTRIBUTE(locks_excluded(&in_spin_section))
#   define CALL_MIGHT_WAIT
#else
#   define MIGHT_WAIT                                                          \
      WAIT_ATTRIBUTE(requires_capability(&might_wait, !&in_spin_section))
#   define CALL_MIGHT_WAIT                                                     \
      WAIT_ATTRIBUTE(guarded_by(&might_wait), guarded_by(!&in_spin_section))
#endif

#define ENTERS_SPIN_SECTION WAIT_ATTRIBUTE(acquire_capability(&in_spin_section))
#define LEAVES_SPIN_SECTION WAIT_ATTRIBUTE(release_capability(&in_spin_section))
/* For the functions which implement a spin lock. */
#define IMPLEMENTS_SPIN_LOCK WAIT_ATTRIBUTE(no_thread_safety_analysis)
/* Not checked by clang. For a function which it wrongly says might wait. */
#define DOES_NOT_WAIT WAIT_ATTRIBUTE(no_thread_safety_analysis)
