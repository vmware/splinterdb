// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * platform_coop_sim.c --
 *
 *     Simulates a single-core cooperative scheduler on Linux.
 *
 *     Built only by "make BUILD_MODE=debug BUILD_COOP_SIM=1".  See
 *     docs/waiting.md.
 *
 *     All threads of the process share one baton, and only its holder runs.
 *     The holder gives up the baton when it yields, blocks, or exits, and at
 *     no other time, just as a thread on a cooperative scheduler gives up the
 *     CPU.  A loop which waits for another thread without yielding therefore
 *     hangs every time, rather than only on the platform which cannot preempt
 *     it, and the watchdog reports it.
 *
 *     The linker's --wrap option redirects blocking calls to the __wrap_
 *     functions below.  This covers the tests as well as the library, and
 *     leaves both unchanged.
 *
 *     Each process has its own baton.  Processes which share a cache run in
 *     parallel with each other.
 */

#include "platform_coop_sim.h"

#if PLATFORM_COOP_SIM

#   include "platform_assert.h"
#   include "platform_util.h"
#   include <errno.h>
#   include <execinfo.h>
#   include <libaio.h>
#   include <pthread.h>
#   include <semaphore.h>
#   include <signal.h>
#   include <stdio.h>
#   include <stdlib.h>
#   include <string.h>
#   include <sys/types.h>
#   include <sys/wait.h>
#   include <time.h>
#   include <unistd.h>

#   define COOP_DUMP_SIGNAL           (SIGRTMIN + 6)
#   define COOP_DEFAULT_WATCHDOG_SECS (20)
#   define COOP_DEFAULT_STUCK_SECS    (120)
#   define COOP_WATCHDOG_PERIOD_NS    (100 * 1000 * 1000)
#   define COOP_BACKTRACE_DEPTH       (48)
/* Consecutive yields with nobody else to run before we nap. */
#   define COOP_LONE_YIELDS_BEFORE_NAP (64)
#   define COOP_LONE_NAP_NS            (20 * 1000)

typedef struct coop_thread {
   struct coop_thread *next_ready;
   struct coop_thread *next, *prev; // all participating threads
   pthread_cond_t      cond;
   pthread_t           pthread;
   uint64              id;
   uint64              lone_yields;
   uint64              rng;
   const char         *wait_func; // the wait loop this thread is in, if any
   int                 wait_line;
   bool32              blocked; // in the kernel, without the baton
   int                 destructor_rounds;
   void *(*start)(void *);
   void *arg;
} coop_thread;

/* Every __real_ function is the libc or libaio original. */
int
__real_pthread_create(pthread_t            *thread,
                      const pthread_attr_t *attr,
                      void *(*start)(void *),
                      void *arg);
int
__real_pthread_join(pthread_t thread, void **retval);
int
__real_pthread_mutex_lock(pthread_mutex_t *mutex);
int
__real_pthread_cond_wait(pthread_cond_t *cond, pthread_mutex_t *mutex);
int
__real_pthread_cond_timedwait(pthread_cond_t        *cond,
                              pthread_mutex_t       *mutex,
                              const struct timespec *abstime);
int
__real_pthread_barrier_wait(pthread_barrier_t *barrier);
int
__real_sem_wait(sem_t *sem);
int
__real_nanosleep(const struct timespec *req, struct timespec *rem);
int
__real_clock_nanosleep(clockid_t              clock,
                       int                    flags,
                       const struct timespec *req,
                       struct timespec       *rem);
int
__real_usleep(useconds_t usec);
unsigned int
__real_sleep(unsigned int secs);
int
__real_sched_yield(void);
ssize_t
__real_pread(int fd, void *buf, size_t count, off_t offset);
ssize_t
__real_pwrite(int fd, const void *buf, size_t count, off_t offset);
int
__real_fdatasync(int fd);
int
__real_fsync(int fd);
int
__real_io_getevents(io_context_t     ctx,
                    long             min_nr,
                    long             nr,
                    struct io_event *events,
                    struct timespec *timeout);
pid_t
__real_wait(int *status);
pid_t
__real_waitpid(pid_t pid, int *status, int options);

/*
 * coop_lock protects everything in this block.  It is a leaf lock: no thread
 * waits for anything but its own condition variable while holding it.
 */
static pthread_mutex_t coop_lock = PTHREAD_MUTEX_INITIALIZER;
static coop_thread    *coop_holder;
static coop_thread    *coop_ready_head;
static coop_thread    *coop_ready_tail;
static uint64          coop_num_ready;
static coop_thread    *coop_threads;
static uint64          coop_next_id;
static uint64          coop_num_threads; // includes any which have yet to start
/* Changes whenever a thread takes, offers or returns the baton. */
static uint64 coop_progress;

static __thread coop_thread *coop_self;
static pthread_key_t         coop_key;
static uint64                coop_seed;
static uint64                coop_watchdog_ns;
static uint64                coop_stuck_ns;
static bool32                coop_reaper_disabled;
static sem_t                 coop_dump_done;
static sem_t                 coop_all_exited;

static uint64
coop_now(void)
{
   struct timespec ts;
   clock_gettime(CLOCK_MONOTONIC, &ts);
   return (uint64)ts.tv_sec * 1000000000UL + (uint64)ts.tv_nsec;
}

static uint64
coop_env(const char *name, uint64 default_value)
{
   const char *value = getenv(name);
   return value == NULL || *value == '\0' ? default_value
                                          : strtoull(value, NULL, 0);
}

static uint64
coop_random(coop_thread *self)
{
   // xorshift64
   self->rng ^= self->rng << 13;
   self->rng ^= self->rng >> 7;
   self->rng ^= self->rng << 17;
   return self->rng;
}

static void
coop_lock_scheduler(void)
{
   int rc = __real_pthread_mutex_lock(&coop_lock);
   platform_assert(rc == 0);
}

static void
coop_unlock_scheduler(void)
{
   int rc = pthread_mutex_unlock(&coop_lock);
   platform_assert(rc == 0);
}

/* coop_lock is held. */
static void
coop_enqueue(coop_thread *thread)
{
   thread->next_ready = NULL;
   if (coop_ready_tail == NULL) {
      coop_ready_head = thread;
   } else {
      coop_ready_tail->next_ready = thread;
   }
   coop_ready_tail = thread;
   coop_num_ready++;
}

/*
 * coop_lock is held. The baton is free. Hand it to the thread which has waited
 * longest or, when a seed is set, to a random one.
 */
static void
coop_dispatch(coop_thread *chooser)
{
   platform_assert(coop_holder == NULL);
   coop_progress++;
   if (coop_num_ready == 0) {
      return;
   }

   uint64 skip = 0;
   if (coop_seed != 0) {
      skip = coop_random(chooser) % coop_num_ready;
   }
   coop_thread *prev = NULL;
   coop_thread *next = coop_ready_head;
   while (skip-- != 0) {
      prev = next;
      next = next->next_ready;
   }
   if (prev == NULL) {
      coop_ready_head = next->next_ready;
   } else {
      prev->next_ready = next->next_ready;
   }
   if (coop_ready_tail == next) {
      coop_ready_tail = prev;
   }
   coop_num_ready--;
   next->next_ready = NULL;
   coop_holder      = next;
   if (next != chooser) {
      pthread_cond_signal(&next->cond);
   }
}

/* coop_lock is held. */
static void
coop_wait_for_baton(coop_thread *self)
{
   while (coop_holder != self) {
      __real_pthread_cond_wait(&self->cond, &coop_lock);
   }
}

static void
coop_take_baton(coop_thread *self)
{
   coop_lock_scheduler();
   self->blocked = FALSE;
   coop_enqueue(self);
   if (coop_holder == NULL) {
      coop_dispatch(self);
   }
   coop_wait_for_baton(self);
   coop_unlock_scheduler();
}

static void
coop_drop_baton(coop_thread *self)
{
   coop_lock_scheduler();
   platform_assert(coop_holder == self);
   self->blocked = TRUE;
   coop_holder   = NULL;
   coop_dispatch(self);
   coop_unlock_scheduler();
}

/*
 * Bracket a call which can block in the kernel. Preserves errno. Threads which
 * we did not create, such as the watchdog, do not take part.
 */
static coop_thread *
coop_begin_blocking(void)
{
   coop_thread *self = coop_self;
   if (self != NULL) {
      coop_drop_baton(self);
   }
   return self;
}

static void
coop_end_blocking(coop_thread *self)
{
   if (self != NULL) {
      int saved_errno = errno;
      coop_take_baton(self);
      errno = saved_errno;
   }
}

void
platform_coop_yield(void)
{
   coop_thread *self = coop_self;
   if (self == NULL) {
      return;
   }

   coop_lock_scheduler();
   platform_assert(
      coop_holder == self, "thread %lu yields without the baton", self->id);
   if (coop_num_ready != 0) {
      self->lone_yields = 0;
      coop_enqueue(self);
      coop_holder = NULL;
      coop_dispatch(self);
      coop_wait_for_baton(self);
      coop_unlock_scheduler();
      return;
   }
   coop_progress++;
   coop_unlock_scheduler();

   // Everyone else is blocked in the kernel. Let real time pass.
   if (++self->lone_yields >= COOP_LONE_YIELDS_BEFORE_NAP) {
      self->lone_yields        = 0;
      const struct timespec ts = {.tv_nsec = COOP_LONE_NAP_NS};
      coop_begin_blocking();
      __real_nanosleep(&ts, NULL);
      coop_end_blocking(self);
   }
}

void
platform_coop_maybe_yield(void)
{
   coop_thread *self = coop_self;
   if (coop_seed != 0 && self != NULL && coop_random(self) % 8 == 0) {
      platform_coop_yield();
   }
}

bool32
platform_coop_io_reaper_disabled(void)
{
   return coop_reaper_disabled;
}

void
platform_coop_set_limits(uint64 watchdog_ns, uint64 stuck_ns)
{
   coop_lock_scheduler();
   coop_watchdog_ns = watchdog_ns;
   coop_stuck_ns    = stuck_ns;
   coop_unlock_scheduler();
}

/****************************************
 * Reporting
 ****************************************/

static void
coop_write_string(const char *s)
{
   ssize_t ignored = write(STDERR_FILENO, s, strlen(s));
   (void)ignored;
}

/* Runs on the thread being reported. */
static void
coop_dump_handler(int UNUSED_PARAM(signal))
{
   int   saved_errno = errno;
   void *frames[COOP_BACKTRACE_DEPTH];
   int   num_frames = backtrace(frames, COOP_BACKTRACE_DEPTH);
   backtrace_symbols_fd(frames, num_frames, STDERR_FILENO);
   sem_post(&coop_dump_done);
   errno = saved_errno;
}

static void
coop_die(const char *reason)
{
   fflush(stdout);
   fprintf(stderr, "\ncoop-sim: %s\n", reason);

   /*
    * The process is about to abort, so tolerate a lock which never comes free:
    * the report is more useful than the exclusion.
    */
   struct timespec deadline;
   clock_gettime(CLOCK_REALTIME, &deadline);
   deadline.tv_sec += 1;
   (void)pthread_mutex_timedlock(&coop_lock, &deadline);

   for (coop_thread *t = coop_threads; t != NULL; t = t->next) {
      fprintf(stderr,
              "\ncoop-sim: thread %lu: %s",
              t->id,
              t == coop_holder ? "RUNNING, holds the CPU"
              : t->blocked     ? "blocked in the kernel"
                               : "ready, waiting for the CPU");
      if (t->wait_func != NULL) {
         fprintf(stderr, "; waiting at %s():%d", t->wait_func, t->wait_line);
      }
      fprintf(stderr, "\n");
      if (pthread_kill(t->pthread, COOP_DUMP_SIGNAL) != 0) {
         coop_write_string("coop-sim: (exited)\n");
         continue;
      }
      clock_gettime(CLOCK_REALTIME, &deadline);
      deadline.tv_sec += 1;
      while (sem_timedwait(&coop_dump_done, &deadline) != 0 && errno == EINTR) {
      }
   }
   abort();
}

/*
 * A thread which spins instead of yielding never returns the baton, so
 * coop_progress stops changing while others are ready to run.
 */
static void *
coop_watchdog(void *UNUSED_PARAM(arg))
{
   uint64 last_progress = 0;
   uint64 last_change   = coop_now();
   while (TRUE) {
      struct timespec wakeup;
      clock_gettime(CLOCK_REALTIME, &wakeup);
      wakeup.tv_nsec += COOP_WATCHDOG_PERIOD_NS;
      if (wakeup.tv_nsec >= 1000000000L) {
         wakeup.tv_nsec -= 1000000000L;
         wakeup.tv_sec++;
      }
      if (sem_timedwait(&coop_all_exited, &wakeup) == 0) {
         // Do not keep the process alive.
         break;
      }

      coop_lock_scheduler();
      uint64 progress    = coop_progress;
      uint64 limit_ns    = coop_watchdog_ns;
      bool32 others_wait = coop_holder != NULL && coop_num_ready != 0;
      coop_unlock_scheduler();

      uint64 now = coop_now();
      if (progress != last_progress || !others_wait) {
         last_progress = progress;
         last_change   = now;
      } else if (now - last_change > limit_ns) {
         coop_die("a thread has kept the CPU without yielding while others "
                  "were ready to run. It may be spinning on something that "
                  "one of them must do.");
      }
   }
   return NULL;
}

void
platform_coop_wait_begin(const char *func, int line)
{
   coop_thread *self = coop_self;
   if (self != NULL) {
      self->wait_func = func;
      self->wait_line = line;
   }
}

void
platform_coop_wait_end(void)
{
   coop_thread *self = coop_self;
   if (self != NULL) {
      self->wait_func = NULL;
   }
}

void
platform_coop_check_stuck(uint64 *start_ns, const char *func, int line)
{
   uint64 now = coop_now();
   if (*start_ns == 0) {
      *start_ns = now;
   } else if (coop_self != NULL && now - *start_ns > coop_stuck_ns) {
      char reason[256];
      snprintf(reason,
               sizeof(reason),
               "the wait at %s():%d has made no progress for %lu seconds. It "
               "may need to wait at a higher level (see wait.h), or the thread "
               "it waits for may be stuck. The stacks below show both.",
               func,
               line,
               (now - *start_ns) / 1000000000UL);
      coop_die(reason);
   }
}

/****************************************
 * Threads
 ****************************************/

static coop_thread *
coop_thread_create(void)
{
   coop_thread *thread = calloc(1, sizeof(*thread));
   platform_assert(thread != NULL);
   int rc = pthread_cond_init(&thread->cond, NULL);
   platform_assert(rc == 0);
   coop_lock_scheduler();
   coop_num_threads++;
   coop_unlock_scheduler();
   return thread;
}

/* Make the calling thread take part, and wait for its turn to run. */
static void
coop_thread_join_in(coop_thread *self)
{
   self->pthread = pthread_self();
   coop_lock_scheduler();
   self->id   = coop_next_id++;
   self->rng  = (coop_seed + self->id + 1) * 0x9e3779b97f4a7c15UL;
   self->next = coop_threads;
   if (coop_threads != NULL) {
      coop_threads->prev = self;
   }
   coop_threads = self;
   coop_unlock_scheduler();
   coop_self = self;
   int rc    = pthread_setspecific(coop_key, self);
   platform_assert(rc == 0);
   coop_take_baton(self);
}

/*
 * Runs when a thread exits. Other destructors, such as the one which
 * deregisters the thread, run library code and so need the baton. pthreads
 * repeats the destructors while any key is set, so give the others a round
 * first.
 */
static void
coop_thread_destructor(void *arg)
{
   coop_thread *self = arg;
   if (self->destructor_rounds++ == 0) {
      int rc = pthread_setspecific(coop_key, self);
      platform_assert(rc == 0);
      return;
   }

   coop_drop_baton(self);
   coop_self = NULL;
   coop_lock_scheduler();
   if (self->prev == NULL) {
      coop_threads = self->next;
   } else {
      self->prev->next = self->next;
   }
   if (self->next != NULL) {
      self->next->prev = self->prev;
   }
   coop_num_threads--;
   if (coop_num_threads == 0) {
      sem_post(&coop_all_exited);
   }
   coop_unlock_scheduler();
   pthread_cond_destroy(&self->cond);
   free(self);
}

static void *
coop_thread_start(void *arg)
{
   coop_thread *self = arg;
   coop_thread_join_in(self);
   return self->start(self->arg);
}

static void
coop_start_watchdog(void)
{
   pthread_t      thread;
   pthread_attr_t attr;
   int            rc = pthread_attr_init(&attr);
   platform_assert(rc == 0);
   rc = pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
   platform_assert(rc == 0);
   rc = __real_pthread_create(&thread, &attr, coop_watchdog, NULL);
   platform_assert(rc == 0, "cannot create the watchdog: %s", strerror(rc));
   pthread_attr_destroy(&attr);
}

static void
coop_before_fork(void)
{
   coop_lock_scheduler();
}

static void
coop_after_fork_parent(void)
{
   coop_unlock_scheduler();
}

/* Only the forking thread exists in the child, and it is running. */
static void
coop_after_fork_child(void)
{
   coop_thread *self = coop_self;
   pthread_mutex_init(&coop_lock, NULL);
   coop_ready_head = coop_ready_tail = NULL;
   coop_num_ready                    = 0;
   coop_threads                      = self;
   coop_num_threads                  = self != NULL;
   coop_holder                       = self;
   if (self != NULL) {
      self->next = self->prev = NULL;
      self->pthread           = pthread_self();
   }
   coop_start_watchdog();
}

/* Runs before main() and before any thread exists. */
__attribute__((constructor)) static void
coop_init(void)
{
   coop_seed = coop_env("COOP_SIM_SEED", 0);
   coop_watchdog_ns =
      1000000000UL
      * coop_env("COOP_SIM_WATCHDOG_SECS", COOP_DEFAULT_WATCHDOG_SECS);
   coop_stuck_ns =
      1000000000UL * coop_env("COOP_SIM_STUCK_SECS", COOP_DEFAULT_STUCK_SECS);
   coop_reaper_disabled = coop_env("COOP_SIM_NO_IO_REAPER", 0) != 0;

   int rc = sem_init(&coop_dump_done, 0, 0);
   platform_assert(rc == 0);
   rc = sem_init(&coop_all_exited, 0, 0);
   platform_assert(rc == 0);
   struct sigaction action = {.sa_handler = coop_dump_handler,
                              .sa_flags   = SA_RESTART};
   rc                      = sigaction(COOP_DUMP_SIGNAL, &action, NULL);
   platform_assert(rc == 0);
   // The first backtrace() loads libgcc, which is not safe in a handler.
   void *frame[1];
   (void)backtrace(frame, 1);

   rc = pthread_key_create(&coop_key, coop_thread_destructor);
   platform_assert(rc == 0);
   rc = pthread_atfork(
      coop_before_fork, coop_after_fork_parent, coop_after_fork_child);
   platform_assert(rc == 0);

   coop_thread_join_in(coop_thread_create());
   coop_start_watchdog();
}

/****************************************
 * Wrapped blocking calls
 ****************************************/

int
__wrap_pthread_create(pthread_t            *thread,
                      const pthread_attr_t *attr,
                      void *(*start)(void *),
                      void *arg)
{
   coop_thread *child = coop_thread_create();
   child->start       = start;
   child->arg         = arg;
   int rc = __real_pthread_create(thread, attr, coop_thread_start, child);
   if (rc != 0) {
      coop_lock_scheduler();
      coop_num_threads--;
      coop_unlock_scheduler();
      pthread_cond_destroy(&child->cond);
      free(child);
   }
   return rc;
}

int
__wrap_pthread_join(pthread_t thread, void **retval)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_pthread_join(thread, retval);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_pthread_mutex_lock(pthread_mutex_t *mutex)
{
   int rc = pthread_mutex_trylock(mutex);
   if (rc != EBUSY) {
      return rc;
   }
   coop_thread *self = coop_begin_blocking();
   rc                = __real_pthread_mutex_lock(mutex);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_pthread_cond_wait(pthread_cond_t *cond, pthread_mutex_t *mutex)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_pthread_cond_wait(cond, mutex);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_pthread_cond_timedwait(pthread_cond_t        *cond,
                              pthread_mutex_t       *mutex,
                              const struct timespec *abstime)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_pthread_cond_timedwait(cond, mutex, abstime);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_pthread_barrier_wait(pthread_barrier_t *barrier)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_pthread_barrier_wait(barrier);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_sem_wait(sem_t *sem)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_sem_wait(sem);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_nanosleep(const struct timespec *req, struct timespec *rem)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_nanosleep(req, rem);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_clock_nanosleep(clockid_t              clock,
                       int                    flags,
                       const struct timespec *req,
                       struct timespec       *rem)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_clock_nanosleep(clock, flags, req, rem);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_usleep(useconds_t usec)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_usleep(usec);
   coop_end_blocking(self);
   return rc;
}

unsigned int
__wrap_sleep(unsigned int secs)
{
   coop_thread *self = coop_begin_blocking();
   unsigned int rc   = __real_sleep(secs);
   coop_end_blocking(self);
   return rc;
}

MIGHT_WAIT int
__wrap_sched_yield(void)
{
   platform_coop_yield();
   return 0;
}

ssize_t
__wrap_pread(int fd, void *buf, size_t count, off_t offset)
{
   coop_thread *self = coop_begin_blocking();
   ssize_t      rc   = __real_pread(fd, buf, count, offset);
   coop_end_blocking(self);
   return rc;
}

ssize_t
__wrap_pwrite(int fd, const void *buf, size_t count, off_t offset)
{
   coop_thread *self = coop_begin_blocking();
   ssize_t      rc   = __real_pwrite(fd, buf, count, offset);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_fdatasync(int fd)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_fdatasync(fd);
   coop_end_blocking(self);
   return rc;
}

int
__wrap_fsync(int fd)
{
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_fsync(fd);
   coop_end_blocking(self);
   return rc;
}

/* Polling keeps the baton: a loop which only polls does not yield. */
int
__wrap_io_getevents(io_context_t     ctx,
                    long             min_nr,
                    long             nr,
                    struct io_event *events,
                    struct timespec *timeout)
{
   if (min_nr == 0) {
      return __real_io_getevents(ctx, min_nr, nr, events, timeout);
   }
   coop_thread *self = coop_begin_blocking();
   int          rc   = __real_io_getevents(ctx, min_nr, nr, events, timeout);
   coop_end_blocking(self);
   return rc;
}

pid_t
__wrap_wait(int *status)
{
   coop_thread *self = coop_begin_blocking();
   pid_t        rc   = __real_wait(status);
   coop_end_blocking(self);
   return rc;
}

pid_t
__wrap_waitpid(pid_t pid, int *status, int options)
{
   coop_thread *self = coop_begin_blocking();
   pid_t        rc   = __real_waitpid(pid, status, options);
   coop_end_blocking(self);
   return rc;
}

#endif // PLATFORM_COOP_SIM
