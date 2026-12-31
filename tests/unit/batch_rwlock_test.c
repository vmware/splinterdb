// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include "batch_rwlock.h"
#include "ctest.h"
#include "platform_time.h"
#include "unit_tests.h"

/* These tests exercise the lock independently of the still-bounded platform
 * registration allocator. Raw pthreads use distinct synthetic identities and
 * never call another subsystem that indexes by thread ID. */
extern __thread threadid xxxtid;

CTEST_DATA(batch_rwlock)
{
   batch_rwlock lock;
   threadid     saved_tid;
};

CTEST_SETUP(batch_rwlock)
{
   data->saved_tid = xxxtid;
   xxxtid          = MAX_THREADS + 1;
   batch_rwlock_init(&data->lock);
}

CTEST_TEARDOWN(batch_rwlock)
{
   batch_rwlock_deinit(&data->lock);
   xxxtid = data->saved_tid;
}

static uint64
reader_count(batch_rwlock *lock, uint64 idx)
{
   uint64 sum = 0;
   for (uint64 stripe = 0; stripe < BATCH_RWLOCK_READER_STRIPES; stripe++) {
      sum +=
         __atomic_load_n(&lock->read_counter[stripe][idx], __ATOMIC_SEQ_CST);
   }
   return sum;
}

static void
wait_for_count(uint64 *value, uint64 expected)
{
   timestamp start = platform_get_timestamp();
   while (__atomic_load_n(value, __ATOMIC_ACQUIRE) != expected) {
      platform_assert(platform_timestamp_elapsed(start) < SEC_TO_NSEC(10),
                      "timed out waiting for test phase %lu",
                      expected);
      sched_yield();
   }
}

static void
wait_for_writer(batch_rwlock *lock)
{
   timestamp start = platform_get_timestamp();
   while (!__atomic_load_n(&lock->write_lock[0].lock, __ATOMIC_SEQ_CST)) {
      platform_assert(platform_timestamp_elapsed(start) < SEC_TO_NSEC(10),
                      "timed out waiting for writer admission");
      sched_yield();
   }
}

CTEST2(batch_rwlock, all_lock_indices_and_high_identities)
{
   for (uint64 idx = 0; idx < BATCH_RWLOCK_LOCKS_PER_BATCH; idx++) {
      batch_rwlock_get(&data->lock, idx);
      ASSERT_EQUAL_U(1, reader_count(&data->lock, idx));
      ASSERT_TRUE(batch_rwlock_try_claim(&data->lock, idx));
      ASSERT_EQUAL_U(0, reader_count(&data->lock, idx));
      batch_rwlock_lock(&data->lock, idx);
      batch_rwlock_full_unlock(&data->lock, idx);
      ASSERT_EQUAL_U(0, reader_count(&data->lock, idx));
   }
}

typedef struct claim_transfer {
   batch_rwlock *lock;
   threadid      receiver_tid;
   uint64        readers_while_locked;
} claim_transfer;

static void *
receive_claim(void *arg)
{
   claim_transfer *transfer = arg;
   xxxtid                   = transfer->receiver_tid;
   /* The sender transferred a claim, so the receiver has no read reference
    * to remove. full_unlock must balance its temporary unclaim reference. */
   batch_rwlock_lock(transfer->lock, 0);
   transfer->readers_while_locked = reader_count(transfer->lock, 0);
   batch_rwlock_full_unlock(transfer->lock, 0);
   xxxtid = INVALID_TID;
   return NULL;
}

CTEST2(batch_rwlock, claim_transfers_to_another_stripe)
{
   batch_rwlock_get(&data->lock, 0);
   ASSERT_TRUE(batch_rwlock_try_claim(&data->lock, 0));
   ASSERT_EQUAL_U(0, reader_count(&data->lock, 0));
   claim_transfer transfer = {.lock = &data->lock, .receiver_tid = xxxtid + 1};
   if (BATCH_RWLOCK_READER_STRIPES > 1) {
      ASSERT_NOT_EQUAL(xxxtid % BATCH_RWLOCK_READER_STRIPES,
                       transfer.receiver_tid % BATCH_RWLOCK_READER_STRIPES);
   }
   pthread_t receiver;
   ASSERT_EQUAL(0, pthread_create(&receiver, NULL, receive_claim, &transfer));
   ASSERT_EQUAL(0, pthread_join(receiver, NULL));
   ASSERT_EQUAL_U(0, transfer.readers_while_locked);
   ASSERT_EQUAL_U(0, reader_count(&data->lock, 0));
   ASSERT_EQUAL_U(0, data->lock.write_lock[0].lock);
   ASSERT_EQUAL_U(0, data->lock.write_lock[0].claim);
}

typedef struct claim_race {
   batch_rwlock lock;
   threadid     reader_tid;
   uint64       ready;
   uint64       try_claim;
   uint64       attempted;
   uint64       unexpected_claim;
} claim_race;

static void *
colliding_reader(void *arg)
{
   claim_race *race = arg;
   xxxtid           = race->reader_tid;
   batch_rwlock_get(&race->lock, 0);
   __atomic_store_n(&race->ready, 1, __ATOMIC_RELEASE);
   wait_for_count(&race->try_claim, 1);
   bool32 claimed = batch_rwlock_try_claim(&race->lock, 0);
   __atomic_store_n(&race->unexpected_claim, claimed, __ATOMIC_RELEASE);
   __atomic_store_n(&race->attempted, 1, __ATOMIC_RELEASE);
   platform_assert(!claimed, "second reader unexpectedly acquired claim");
   wait_for_writer(&race->lock);
   batch_rwlock_unget(&race->lock, 0);
   xxxtid = INVALID_TID;
   return NULL;
}

static void
claim_and_drain(claim_race *race)
{
   wait_for_count(&race->ready, 1);
   ASSERT_EQUAL_U(2, reader_count(&race->lock, 0));
   ASSERT_TRUE(batch_rwlock_try_claim(&race->lock, 0));
   ASSERT_EQUAL_U(1, reader_count(&race->lock, 0));
   __atomic_store_n(&race->try_claim, 1, __ATOMIC_RELEASE);
   wait_for_count(&race->attempted, 1);
   ASSERT_EQUAL_U(0, race->unexpected_claim);
   ASSERT_EQUAL_U(1, reader_count(&race->lock, 0));
   /* The reader releases only after this call publishes its writer flag. */
   batch_rwlock_lock(&race->lock, 0);
   ASSERT_EQUAL_U(0, reader_count(&race->lock, 0));
   batch_rwlock_full_unlock(&race->lock, 0);
   ASSERT_EQUAL_U(0, reader_count(&race->lock, 0));
}

CTEST2(batch_rwlock, colliding_claimants_and_reader_drain)
{
   claim_race race = {.reader_tid = xxxtid + BATCH_RWLOCK_READER_STRIPES};
   batch_rwlock_init(&race.lock);
   batch_rwlock_get(&race.lock, 0);
   pthread_t reader;
   ASSERT_EQUAL(0, pthread_create(&reader, NULL, colliding_reader, &race));
   claim_and_drain(&race);
   ASSERT_EQUAL(0, pthread_join(reader, NULL));
   batch_rwlock_deinit(&race.lock);
}

CTEST2(batch_rwlock, shared_process_claimants_and_reader_drain)
{
   claim_race *race = mmap(NULL,
                           sizeof(*race),
                           PROT_READ | PROT_WRITE,
                           MAP_SHARED | MAP_ANONYMOUS,
                           -1,
                           0);
   ASSERT_TRUE(race != MAP_FAILED);
   ZERO_CONTENTS(race);
   race->reader_tid = xxxtid + BATCH_RWLOCK_READER_STRIPES;
   batch_rwlock_init(&race->lock);
   batch_rwlock_get(&race->lock, 0);
   pid_t child = fork();
   ASSERT_TRUE(child >= 0);
   if (child == 0) {
      alarm(10);
      colliding_reader(race);
      _exit(0);
   }
   claim_and_drain(race);
   int status = -1;
   ASSERT_EQUAL(child, waitpid(child, &status, 0));
   ASSERT_TRUE(WIFEXITED(status));
   ASSERT_EQUAL(0, WEXITSTATUS(status));
   ASSERT_EQUAL(0, munmap(race, sizeof(*race)));
}

typedef struct reader_group {
   batch_rwlock *lock;
   uint64        ready;
   uint64        release;
} reader_group;

typedef struct group_reader_args {
   reader_group *group;
   threadid      tid;
} group_reader_args;

static void *
group_reader(void *arg)
{
   group_reader_args *args  = arg;
   reader_group      *group = args->group;
   xxxtid                   = args->tid;
   batch_rwlock_get(group->lock, 0);
   __atomic_fetch_add(&group->ready, 1, __ATOMIC_RELEASE);
   wait_for_count(&group->release, 1);
   batch_rwlock_unget(group->lock, 0);
   xxxtid = INVALID_TID;
   return NULL;
}

CTEST2(batch_rwlock, more_readers_than_platform_slots)
{
   enum { NUM_READERS = 128 };
   pthread_t         readers[NUM_READERS];
   group_reader_args args[NUM_READERS];
   reader_group      group = {.lock = &data->lock};
   for (uint64 i = 0; i < NUM_READERS; i++) {
      args[i] = (group_reader_args){
         .group = &group,
         .tid   = xxxtid + (i + 1) * BATCH_RWLOCK_READER_STRIPES};
      ASSERT_EQUAL(0,
                   pthread_create(&readers[i], NULL, group_reader, &args[i]));
   }
   wait_for_count(&group.ready, NUM_READERS);
   ASSERT_EQUAL_U(NUM_READERS, reader_count(&data->lock, 0));
   __atomic_store_n(&group.release, 1, __ATOMIC_RELEASE);
   for (uint64 i = 0; i < NUM_READERS; i++) {
      ASSERT_EQUAL(0, pthread_join(readers[i], NULL));
   }
   ASSERT_EQUAL_U(0, reader_count(&data->lock, 0));
}

CTEST2(batch_rwlock, last_valid_reader)
{
   uint64 stripe = xxxtid % BATCH_RWLOCK_READER_STRIPES;
   /* Model existing peers without starting billions of pthreads. */
   data->lock.read_counter[stripe][0] = INT32_MAX - 1;
   batch_rwlock_get(&data->lock, 0);
   ASSERT_EQUAL_U(INT32_MAX, reader_count(&data->lock, 0));
   ASSERT_TRUE(batch_rwlock_try_claim(&data->lock, 0));
   ASSERT_EQUAL_U(INT32_MAX - 1, reader_count(&data->lock, 0));
   batch_rwlock_unclaim(&data->lock, 0);
   ASSERT_EQUAL_U(INT32_MAX, reader_count(&data->lock, 0));
   batch_rwlock_unget(&data->lock, 0);
   ASSERT_EQUAL_U(INT32_MAX - 1, reader_count(&data->lock, 0));
   data->lock.read_counter[stripe][0] = 0;
}

CTEST2(batch_rwlock, first_excess_reader_aborts_with_nonzero_count)
{
   batch_rwlock *lock = mmap(NULL,
                             sizeof(*lock),
                             PROT_READ | PROT_WRITE,
                             MAP_SHARED | MAP_ANONYMOUS,
                             -1,
                             0);
   ASSERT_TRUE(lock != MAP_FAILED);
   batch_rwlock_init(lock);
   uint64 stripe                 = xxxtid % BATCH_RWLOCK_READER_STRIPES;
   lock->read_counter[stripe][0] = INT32_MAX;
   threadid tid                  = xxxtid;
   pid_t    child                = fork();
   ASSERT_TRUE(child >= 0);
   if (child == 0) {
      struct rlimit no_core = {0, 0};
      setrlimit(RLIMIT_CORE, &no_core);
      alarm(10);
      xxxtid = tid;
      batch_rwlock_get(lock, 0);
      _exit(1);
   }
   int status = -1;
   ASSERT_EQUAL(child, waitpid(child, &status, 0));
   ASSERT_TRUE(WIFSIGNALED(status));
   ASSERT_EQUAL(SIGABRT, WTERMSIG(status));
   ASSERT_EQUAL_U((uint32)INT32_MAX + 1, lock->read_counter[stripe][0]);
   ASSERT_EQUAL(0, munmap(lock, sizeof(*lock)));
}

#if SPLINTER_DEBUG

typedef struct increment_race {
   batch_rwlock *lock;
   threadid      tid;
   uint64        incremented;
   uint64        acquired;
} increment_race;

static void
pause_after_increment(batch_rwlock *lock, uint64 idx, void *arg)
{
   increment_race *race = arg;
   platform_assert(idx == 0);
   if (__atomic_fetch_add(&race->incremented, 1, __ATOMIC_RELEASE) == 0) {
      /* The writer cannot finish draining until this reader backs out. */
      wait_for_writer(lock);
   }
}

static void *
racing_reader(void *arg)
{
   increment_race *race = arg;
   xxxtid               = race->tid;
   batch_rwlock_get(race->lock, 0);
   __atomic_store_n(&race->acquired, 1, __ATOMIC_RELEASE);
   batch_rwlock_unget(race->lock, 0);
   xxxtid = INVALID_TID;
   return NULL;
}

CTEST2(batch_rwlock, reader_rechecks_writer_after_increment)
{
   batch_rwlock_get(&data->lock, 0);
   ASSERT_TRUE(batch_rwlock_try_claim(&data->lock, 0));
   increment_race race                 = {.lock = &data->lock,
                                          .tid  = xxxtid + BATCH_RWLOCK_READER_STRIPES};
   data->lock.after_read_increment     = pause_after_increment;
   data->lock.after_read_increment_arg = &race;
   pthread_t reader;
   ASSERT_EQUAL(0, pthread_create(&reader, NULL, racing_reader, &race));
   wait_for_count(&race.incremented, 1);
   batch_rwlock_lock(&data->lock, 0);
   ASSERT_EQUAL_U(0, reader_count(&data->lock, 0));
   ASSERT_EQUAL_U(0, __atomic_load_n(&race.acquired, __ATOMIC_ACQUIRE));
   batch_rwlock_full_unlock(&data->lock, 0);
   ASSERT_EQUAL(0, pthread_join(reader, NULL));
   ASSERT_EQUAL_U(1, race.acquired);
   ASSERT_EQUAL_U(2, race.incremented);
   ASSERT_EQUAL_U(0, reader_count(&data->lock, 0));
   data->lock.after_read_increment     = NULL;
   data->lock.after_read_increment_arg = NULL;
}

#else
CTEST2_SKIP(batch_rwlock, reader_rechecks_writer_after_increment) {}
#endif
