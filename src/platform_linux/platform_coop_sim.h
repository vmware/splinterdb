// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * platform_coop_sim.h --
 *
 *     Simulates a single-core cooperative scheduler on Linux, to find waits
 *     which depend on preemption.  See docs/waiting.md.
 */

#pragma once

#include "splinterdb/platform_linux/public_platform.h"
#include "might_wait.h"

#ifndef PLATFORM_COOP_SIM
#   define PLATFORM_COOP_SIM 0
#endif

#if PLATFORM_COOP_SIM

/* Let the other threads which are ready to run take a turn. */
MIGHT_WAIT void
platform_coop_yield(void);

/* When COOP_SIM_SEED is set, yields at random. */
MIGHT_WAIT void
platform_coop_maybe_yield(void);

/* TRUE if only waiting threads may reap I/O completions. */
bool32
platform_coop_io_reaper_disabled(void);

/* Name the calling thread's current wait loop in the watchdog's report. */
void
platform_coop_wait_begin(const char *func, int line);

void
platform_coop_wait_end(void);

/*
 * Aborts with a report if the wait which began at *start_ns, or which begins
 * now if *start_ns is zero, has lasted too long.
 */
void
platform_coop_check_stuck(uint64 *start_ns, const char *func, int line);

/* For testing the checks themselves. Overrides the environment. */
void
platform_coop_set_limits(uint64 watchdog_ns, uint64 stuck_ns);

#endif // PLATFORM_COOP_SIM
