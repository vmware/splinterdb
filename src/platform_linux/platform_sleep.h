// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "splinterdb/platform_linux/public_platform.h"
#include "might_wait.h"
#include "platform_coop_sim.h"
#include "platform_units.h"
#include <time.h>

/*
 * These are the building blocks of the waits in wait.h. Code which waits for
 * something must use wait.h instead, so that it cannot forget to yield or to
 * poll for I/O. A file which implements a wait can define
 * SPLINTERDB_RAW_WAITS_ALLOWED before its first include.
 */
#ifdef SPLINTERDB_RAW_WAITS_ALLOWED
#   define RAW_WAIT
#else
#   define RAW_WAIT __attribute__((deprecated("use a wait from wait.h")))
#endif

/* Brackets the headers that build one raw wait from another. */
#define BEGIN_RAW_WAITS                                                        \
   _Pragma("GCC diagnostic push")                                              \
      _Pragma("GCC diagnostic ignored \"-Wdeprecated-declarations\"")
#define END_RAW_WAITS _Pragma("GCC diagnostic pop")

BEGIN_RAW_WAITS

RAW_WAIT static inline void
platform_pause()
{
#if defined(__i386__) || defined(__x86_64__)
   __builtin_ia32_pause();
#elif defined(__aarch64__) // ARM64
   // pause + memory fence for x64 and ARM
   // https://chromium.googlesource.com/chromium/src/third_party/WebKit/Source/wtf/+/823d62cdecdbd5f161634177e130e5ac01eb7b48/SpinLock.cpp
   __asm__ __volatile__("yield");
#else
#   error Unknown CPU arch
#endif
}

/* Sleep for about ns nanoseconds. */
MIGHT_WAIT RAW_WAIT static inline void
platform_sleep_ns(uint64 ns)
{
   if (ns < USEC_TO_NSEC(50)) {
#if PLATFORM_COOP_SIM
      platform_coop_yield();
#else
      for (uint64 i = 0; i < ns / 5 + 1; i++) {
         platform_pause();
      }
#endif
   } else {
      struct timespec res;
      res.tv_sec  = ns / SEC_TO_NSEC(1);
      res.tv_nsec = (ns - (res.tv_sec * SEC_TO_NSEC(1)));
      clock_nanosleep(CLOCK_MONOTONIC, 0, &res, NULL);
   }
}

/*
 * Let other runnable threads run. A no-op on Linux, whose threads are
 * preemptive.
 */
MIGHT_WAIT RAW_WAIT static inline void
platform_yield()
{
#if PLATFORM_COOP_SIM
   platform_coop_yield();
#endif
}

/*
 * Let other runnable threads run, and wait about ns nanoseconds before
 * returning. Every wait in wait.h which can yield does so here. A platform with
 * a cooperative scheduler must yield for every ns, including zero. Linux
 * threads are preemptive, so this spins for short waits.
 */
MIGHT_WAIT RAW_WAIT static inline void
platform_backoff(uint64 ns)
{
   if (ns == 0) {
      platform_yield();
   } else {
      platform_sleep_ns(ns);
   }
}

END_RAW_WAITS
