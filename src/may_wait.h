// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * may_wait.h --
 *
 *     Compile-time checks of where the code waits. See wait.h for how to wait.
 *
 *     Clang's thread-safety analysis verifies that no code calls a function
 *     marked MAY_WAIT while it holds a spin lock, and that every path releases
 *     the lock. It looks at one function at a time, so mark each function which
 *     may wait.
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
/* Exists only for the analysis. It is never defined. */
extern struct wait_spin_section in_spin_section;

#define MAY_WAIT            WAIT_ATTRIBUTE(locks_excluded(&in_spin_section))
#define ENTERS_SPIN_SECTION WAIT_ATTRIBUTE(acquire_capability(&in_spin_section))
#define LEAVES_SPIN_SECTION WAIT_ATTRIBUTE(release_capability(&in_spin_section))
/* For the functions which implement a spin lock. */
#define IMPLEMENTS_SPIN_LOCK WAIT_ATTRIBUTE(no_thread_safety_analysis)
