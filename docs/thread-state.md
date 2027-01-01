# Thread state after step 4

Cache hints, insert scratch, statistics, task queues and the WAL no longer require
one slot per registered thread. Registration is still limited to 64 threads.
The disk format and public signatures are unchanged. A nonblocking barrier
can return EAGAIN if a new WAL group would use the slot reserved for a
blocking barrier.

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

## Pinning WAL groups

Each WAL stream has a ring of `SHARD_LOG_RING_SIZE` group pointers (default
1024) and `SHARD_LOG_REF_STRIPES` rows of 32-bit counters (default 32).
The counters occupy 128 KiB per stream at those settings. The ring size
limits the number of outstanding groups, including the open one. Writers
can share a stripe and still reserve private staging space independently.

A writer reads the full accepting ID, increments its stripe at the ID modulo
the ring size and rechecks the full ID. Only after a match may it read the
group pointer. Otherwise it decrements and retries. The increment, recheck,
publication of a new ID and scan of the old group's counts are sequentially
consistent. Any increment that passed validation for the old group precedes
the cut and thus precedes the scan. Each release decrement publishes the
writer's changes to the scanner. A delayed increment can happen after the
scan, even after several laps of the ring. It cannot validate the old ID.
Never clear counters during slot reuse, since a late decrement still has
to balance its own increment.

The cut winner installs a pointer and then publishes its ID. Another caller
can share the winner's ticket once it has claimed installation. A waiter
must observe publication before processing the closed group. The high bit
on the accepting ID publishes a terminal cut and requires no spare slot.
The WAL assigns permanent page numbers in group order. A writer in a later
group may have to help finish an earlier group, so draining a group must
release the graduation lock while waiting for pins.

## Staging and packing

Each stripe has a growable list of writer records. Preparation borrows
one exclusively until abort or finish. The record caches a group ID and
staging buffer plus a spare page. Before building a blob the writer also
ensures it has a detached page for preparation in case the group changes
during blob I/O. This keeps staging allocation failures ahead of the log
taking ownership of blob storage. All linked buffers, including their
writeback sets and retained cache references, belong to their group.
A writer checks the full ID under a live pin before using the cached buffer.
Its old group may already have been freed.

Preparation enrolls blob writes and makes space under a temporary pin,
then releases that pin. The update takes a new pin at reservation. If a cut
intervened, it links the initialized spare into the current group without
allocating or doing I/O. The older group's blob writes are covered by the
durable prefix. Finish publishes the entry before releasing the pin.
Writer records and unused spares are reusable until stream destruction,
so their memory depends on peak concurrent preparations per stripe.

Each group owns a final page, even if it is empty. When the mutable
payloads fit in one page, closing needs no packing workspace. Larger groups
use first fit decreasing with workspace sized to the nonempty buffers.
If allocation fails, closing fills the final page with whatever fits and
writes the remaining buffers individually. Retries preserve the packed
layout and any already frozen pages.

## Backpressure

A cut can install group `G` only when `G - durable_ticket <= SHARD_LOG_RING_SIZE`.
The open group occupies one slot. Only advancing the durable prefix frees
slots. We pace new asynchronous WAL cuts, leaving inserts and synchronous
barriers free of pacing delays.
[Queued barriers](async-durable-barriers.md) can make several closed groups
durable with one device sync.

In the default 1,024-slot ring, asynchronous callers can close at most
1,022 groups ahead of durability. This reserves a successor for a blocking
caller. Rings of four slots or fewer keep their full capacity so a four-slot
ring can still coalesce three groups. We check the limit against the exact
ticket before claiming installation. Concurrent submissions can share a
cut without consuming extra slots or waiting for capacity.

The last eighth of asynchronous capacity absorbs short stalls. After 895
pending groups, an explicit submission needing a new cut drops the insert
lock and backs off once for 1 ms if there are normal workers. It then
rechecks the live log and checkpoint state and tries the asynchronous
limit. With no workers it skips the delay. At the limit it returns EAGAIN
without accepting work. An automatic cut defers at the first threshold
and leaves its size hint set so the next insert can retry. If no waiter
remains after an I/O failure, [automatic submission](log-group-limit.md)
can retry the closed prefix without consuming a slot.

When the ring is full, inserts and blocking barriers pin the closed prefix
and drive it to durability outside the insert lock, even with zero workers.
An I/O stall can block these callers. If the wait fails, the insert returns
the error before changing the key. Foreground task assistance can also
run queued durability work independently of ring occupancy.

In a [stress test with continuous barrier submissions](../benchmarks/striped_counters/WAL_OVERLOAD.md),
removing insert pacing improved throughput but concentrated most of the
writer's wait time in the few inserts that encountered a full ring.
In a [paired test of submission pacing](../benchmarks/striped_counters/WAL_SUBMISSION.md),
the ring never filled. Submission latency rose and throughput fell when
we artificially slowed each sync.

The ring bounds the number of groups per stream. Their byte sizes can
vary, and staging buffers, queued notifications and retired streams still
consume memory independently.

## Remaining limits

- The Linux platform allocates fixed thread and process IDs and tracks
  thread invocations in a fixed array. Linux AIO indexes its contexts by
  process ID.
- Task configuration still reserves one of the available thread IDs for
  the caller. Drop that validation when the platform can register all workers.

The [reader-counter design](striped-reader-counters.md) covers step 1.
See the paired measurements and test coverage for
[step 2](../benchmarks/striped_counters/THREAD_STATE.md),
[step 3](../benchmarks/striped_counters/TASK_STATE.md) and
[step 4](../benchmarks/striped_counters/WAL_FINAL.md). The
[initial WAL ring experiments](../benchmarks/striped_counters/WAL_RING.md)
cover the earlier insert pacing policy.
