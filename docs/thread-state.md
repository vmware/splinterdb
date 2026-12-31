# Thread state after step 3

Cache hints, insert scratch, statistics and task queues no longer require
one slot per registered thread. Registration is still limited to 64 threads.
The disk format and the public API are unchanged.

## Sharing a free-page hint

Each clockcache holds `CC_FREE_HAND_STRIPES` cache-line-aligned batch hints
(default 64). A caller reads the hint at its thread ID modulo the stripe count
and tries to lock that batch. A miss follows the usual shared clock hand.
The hint carries no ownership or page state. An overlapping relaxed atomic
store can replace it without invalidating a scan. The batch lock and page
state transitions still decide who gets a page. Pass accounting stays local
to the scan.

## Borrowing insert scratch

`core_insert` borrows one page of aligned scratch through
`platform_thread_scratch_acquire` before taking the memtable insert lock or
reserving a WAL record. It passes the buffer explicitly to `memtable_insert`.
A failed allocation can return ENOMEM before the write begins. On success
or failure the caller releases the buffer after ending its insert.

The platform owns the storage. Acquisitions can nest and must be released in
reverse order on the same logical thread. A user-level threading platform
must keep the outstanding stack with the logical thread across yields and
migration. Library code never addresses a native thread-local variable for
this purpose.

Linux caches the largest released buffer per registered pthread, shared
across its database handles. Storage is process-private even for a shared
database. Readers need no scratch. The first write, a larger page size or
a nested operation can require allocation. Deregistration and thread exit
free the buffers after any last-thread callbacks run. After fork the child
discards inherited buffers on registration or thread exit, outside the fork
handler.

## Counting operations

Cache, core, trunk and task statistics use `STATS_STRIPES` stripes (default
64). Each subsystem keeps its totals across thread and process exits. Async
cache operations save their statistics stripe separately from their reader
reference. Counter updates use relaxed atomic addition. A maximum needs a
compare-and-swap only when the observed value is smaller. Task runtime and
the corresponding function are published together under the task group
lock. Histogram insertion updates the extrema and sum, then publishes the
sample with a release increment of its bucket. Reports acquire the bucket
counts before reading the extrema and sum. They derive the sample count
by summing the buckets, saving one atomic increment per write.

Live reports can see different counters at slightly different times.
Quiescent reports include all completed operations. Reset requires excluding
operations and draining background work, as in `splinterdb_stats_reset`.
Reset reuses the histogram storage. A detaching process also holds a
statistics read lock during its final checkpoint. A forked child can
start using the database and request a reset during that checkpoint.

Both stripe counts are independent positive build-time constants. Compile
all translation units with the same settings. Setting both to one forces
collisions and is useful for testing. More stripes trade memory for less
contention and increase the cost of aggregating a report.

## Task workers and waits

Each group allocates one join handle per configured worker. A group with
zero workers allocates none. If startup fails, the creator stops and joins
the workers that started and frees their handles. On normal shutdown the
creator follows the same rule, even if a forked child keeps using the queues
and later closes the database.

A [queued durable barrier](async-durable-barriers.md) can help run memtable
flushes while waiting for checkpoint progress. Its stack-local waiter
selects that queue explicitly. This keeps other barriers on the normal
queue without tracking recursion by thread ID. Foreground notification
waits can run either queue.

## Remaining limits

- The Linux platform allocates fixed thread and process IDs and tracks
  thread invocations in a fixed array. Linux AIO indexes its contexts by
  process ID.
- Task configuration still reserves one of the available thread IDs for
  the caller. Drop that validation when the platform can register all workers.
- The WAL reserves a slot per thread and sizes group buffers, participant
  metadata and packing arrays by `MAX_THREADS`. A live reservation needs
  exclusive storage until completion.

The [reader-counter design](striped-reader-counters.md) covers the previous
step and the distinction between reader references and statistics.

See the [paired measurements and test coverage](../benchmarks/striped_counters/THREAD_STATE.md) for step 2.
