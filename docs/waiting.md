# Waiting

SplinterDB runs on preemptive threads, and also on schedulers which run each
thread until it yields. On the latter, a thread which waits without yielding
stops the thread it waits for, and hangs. To prevent this, all waiting goes
through [wait.h](../src/wait.h), and this page explains how to choose a wait and
how the choice is checked.

## Choosing a wait

Ask who makes the condition true, and use the first level that covers them.

| Level | The condition is made true by | Wait with |
|-------|-------------------------------|-----------|
| SPIN  | a thread in a short section which never yields | `spin_wait()` |
| YIELD | a thread which may be suspended | `yield_wait()` |
| IO    | an I/O completion | `io_wait()` |
| HELP  | a queued task | `help_wait()` |

IO also yields and polls for completions. HELP also yields and runs one queued
task. A level which is too low hangs, because nobody makes the condition true.
A level which is too high can deadlock or recurse, because its step may need
something that the waiter holds:

| While holding | A thread may use |
|---------------|------------------|
| a spin lock, or inside an I/O completion callback | SPIN |
| a page claim or write lock, a mutex, or the memtable insert lock | SPIN, YIELD, IO |
| none of these | any level |

If the right level is not allowed, release everything and start over.
`yield_wait_bounded()` helps when the waiter holds something that the thread it
waits for may need: it says when to give up.

First look for a function owned by the module which owns the condition, such as
`cache_get_claimed()`, `cache_wait_for_writeback()`, or
`task_perform_until_quiescent()`. If there is none, consider adding one.

On a path as hot as a cache hit, put the waiting loop in a separate `noinline`
function, so that the usual case does not pay for setting up the waiter.
`clockcache_get_read()` does this.

`yield_turn()` is not a wait. Call it between the steps of a long job which
would otherwise keep the CPU.

## How it is checked

### By every compiler

- Each level has its own waiter type, so `io_wait()` does not accept a
  `yield_waiter`, and an `io_waiter` cannot be made without an I/O handle.
- The primitives (`platform_pause()`, `platform_yield()`, `platform_sleep_ns()`,
  `platform_backoff()`, `io_cleanup()`, `task_perform_one()`, and
  `cache_cleanup()`) are deprecated outside of the code which implements waits,
  and warnings are errors. The tests may use them.

### By clang

Clang builds use `-Wthread-safety` to prevent one kind of bug: waiting with a
spin lock held, or inside an I/O completion callback, no matter how many calls
away the wait is.

Every function in the library which might wait is marked `MIGHT_WAIT`, from
[might_wait.h](../src/might_wait.h), on its first declaration. The following do
not compile:

- calling a marked function from one which is not marked;
- calling a marked function with a spin lock held;
- returning without releasing a spin lock.

So a function which is not marked does not wait. If you add a wait to one, mark
it, and then mark the callers that the compiler reports. Mark the declaration in
the header, if there is one: if only the definition is marked, clang does not
check the callers in other files.

Clang does not check calls through function pointers, and does not accept a mark
on their type. Instead, mark a function pointer in a struct `CALL_MIGHT_WAIT` if
a function stored there might wait. `cache_ops.page_get` is an example. Then
only marked functions can read the pointer, and not with a spin lock held.

[format-check.sh](../format-check.sh) looks for two mistakes which clang does
not report: marking only the definition of a function, and storing a marked
function in an unmarked member of a struct whose name ends in `_ops`.

There are three special cases:

- Clang cannot tell that a system call blocks, or what an unmarked function
  pointer might call. Parameters are always unmarked, and so are pointers which
  functions that never wait also read, such as `task_tracker.callback`. If a
  function waits only through one of these, mark it by hand.
- I/O completion callbacks may not wait, so never mark them. They continue their
  I/O with `io_async_resume()`.
- Public headers cannot use `MIGHT_WAIT`. Mark the definition instead. If
  another file in the library calls the function, declare it again in a private
  header, with the mark.

Clang can be wrong in two ways:

- A mark covers every call of a function, whatever the arguments, and every
  function stored in a pointer. If a call cannot wait, move it to a function of
  its own, marked `DOES_NOT_WAIT`, as `io_async_resume()` is. Clang does not
  check that function, but debug builds still do.
- Clang does not tell spin locks apart, and does not compare conditions. So it
  rejects holding two of them, and taking and releasing one under two separate
  but equal conditions. Restructure the code.

Clang does not check

- page claims, mutexes and the memtable insert lock. Debug builds do;
- the lock of an async wait queue, although it is a spin lock. Debug builds do;
- whether the level of a wait is high enough. The simulation does;
- the order in which locks are taken. Nothing does.

Tests, tools and benchmarks need no marks, because the Makefile compiles them
with `SPLINTERDB_UNMARKED_WAITS_ALLOWED`. In them, the compiler checks only the
spin locks.

### By debug builds

Debug builds count what each thread holds, and assert that it may wait at the
level that it asks for. A function which only sometimes waits should begin with
`might_yield()`, `might_wait_for_io()`, or `might_help()`, so that the assertion
fails on every bad call and not only when the wait happens.

The counts belong to threads. A thread which hands a claimed page to another
must call `wait_note_released(WAIT_RESOURCE_PAGE_CLAIM)`, and the receiver must
call `wait_note_acquired(WAIT_RESOURCE_PAGE_CLAIM)`.

### By the cooperative-scheduler simulation

    $ make BUILD_MODE=debug BUILD_COOP_SIM=1

This builds the library and all tests into `build/debug-coop`. In each process,
one thread runs at a time, and only until it yields, blocks or exits. A missing
yield then hangs every time. A watchdog reports it, with the stack of every
thread, and aborts.

| Environment variable | Effect |
|----------------------|--------|
| `COOP_SIM_SEED=n` | Choose the next thread at random, and yield at random wherever the code says that it might. The default is round-robin, yielding only when a wait does. |
| `COOP_SIM_NO_IO_REAPER=1` | Do not process I/O completions in the background, so that every wait for I/O must poll for itself. Not for tests in which processes share a cache, because a process cannot poll for another's I/O. |
| `COOP_SIM_WATCHDOG_SECS=n` | Report a thread which keeps the CPU for this long while others are ready. The default is 20. A long scan of cached pages does not need to yield, so on a busy machine it can be reported too. To tell the two apart, raise the limit: a stuck thread is reported again. |
| `COOP_SIM_STUCK_SECS=n` | Report a wait which makes no progress for this long, such as one at too low a level. The default is 120. |

The simulation does not make runs repeatable, because I/O completes in real
time. Processes which share a cache run in parallel with each other.

CI runs the `coop_sim_*` groups of [test.sh](../test.sh), each as its own job. To
run one of them:

    $ BUILD_MODE=debug BUILD_COOP_SIM=1 TESTS_FUNCTION=coop_sim_unit_tests make run-tests

Runs which are meant to checkpoint use `run_checkpointed`, which fails if there
were no checkpoints.

## Porting to a cooperative scheduler

The platform must provide:

- `platform_yield()`, which lets other threads run.
- `platform_backoff(ns)`, which lets other threads run for every `ns`, including
  zero, and returns after about `ns` nanoseconds.
- `platform_sleep_ns(ns)`, which does the same for `ns` greater than zero.
- `io_cleanup()`, which yields if it finds nothing to do.
- Mutexes, condition variables, and thread joins which let other threads run
  while they block.

The library does not yield while it holds a platform spin lock, or inside an I/O
completion callback.

If any other platform function might yield, mark it `MIGHT_WAIT`. Clang then
reports every caller which is not prepared for that.
