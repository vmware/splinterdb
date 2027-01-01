// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "wal_pacer.h"
#include "ctest.h"

CTEST(wal_pacer, headroom_and_idle)
{
   wal_pacer p = {0};
   // One device barrier retires four groups at 900 ns/group.
   for (uint64 i = 1; i <= 4; i++) {
      wal_pacer_cut(&p, i, 0, 8, 100);
   }
   wal_pacer_durable(&p, 0, 4, 3700);
   ASSERT_EQUAL(0, wal_pacer_delay(&p, 4, 4, 8, 3700));

   // The long idle gap contributes no service time. At a quarter, half and
   // three quarters of the budget, target 3x, 1x and 1/3 of measured service.
   uint64 now = SEC_TO_NSEC(60);
   wal_pacer_cut(&p, 5, 4, 8, now);
   ASSERT_FALSE(wal_pacer_active(5, 4, 8));
   for (uint64 i = 6; i <= 10; i++) {
      wal_pacer_cut(&p, i, 4, 8, now);
      if (i == 6) {
         ASSERT_EQUAL(300, wal_pacer_delay(&p, i, 4, 8, now));
      } else if (i == 8) {
         ASSERT_EQUAL(900, wal_pacer_delay(&p, i, 4, 8, now));
      }
   }
   ASSERT_EQUAL(2700, wal_pacer_delay(&p, 10, 4, 8, now));
   ASSERT_EQUAL(0, wal_pacer_delay(&p, 10, 11, 8, now));
}

CTEST(wal_pacer, unfinished_service_and_recovery)
{
   wal_pacer p = {0};
   wal_pacer_cut(&p, 1, 0, 8, 100);
   wal_pacer_durable(&p, 0, 1, 1000);
   wal_pacer_cut(&p, 2, 1, 8, 2000);
   wal_pacer_cut(&p, 3, 1, 8, 2000);
   wal_pacer_cut(&p, 4, 1, 8, 2000);
   // Another 7200 ns of busy time, charged across eight groups of history.
   wal_pacer_cut(&p, 5, 1, 8, 9200);
   ASSERT_EQUAL(1800, wal_pacer_delay(&p, 5, 1, 8, 9200));
   ASSERT_EQUAL(1100, wal_pacer_delay(&p, 5, 1, 8, 10000));
   wal_pacer_durable(&p, 1, 5, 10000);
   ASSERT_EQUAL(0, wal_pacer_delay(&p, 5, 5, 8, 10000));
}

CTEST(wal_pacer, stalled_before_first_completion)
{
   wal_pacer p = {0};
   ASSERT_FALSE(wal_pacer_active(0, 0, 2));
   for (uint64 i = 1; i <= 4; i++) {
      wal_pacer_cut(&p, i, 0, 4, 100);
   }
   // A recheck after the soft budget fills cannot postpone the next probe.
   uint64 end = 100 + WAL_PACER_MAX_DELAY_NS;
   ASSERT_EQUAL(WAL_PACER_MAX_DELAY_NS, wal_pacer_delay(&p, 4, 0, 4, 99));
   ASSERT_EQUAL(1, wal_pacer_delay(&p, 4, 0, 4, end - 1));
   ASSERT_EQUAL(0, wal_pacer_delay(&p, 4, 0, 4, end));
   wal_pacer_cut(&p, 5, 0, 4, end);
   ASSERT_EQUAL(WAL_PACER_MAX_DELAY_NS, wal_pacer_delay(&p, 5, 0, 4, end));
   ASSERT_EQUAL(0, wal_pacer_delay(&p, 5, 0, 4, end + WAL_PACER_MAX_DELAY_NS));
}
