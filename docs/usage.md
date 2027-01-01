# Using SplinterDB

SplinterDB is an embedded key-value store.  It is currently Linux-only.

To use SplinterDB, you must link your program to the library and call
the C functions declared in the [`include/splinterdb`](../include/splinterdb)
headers.  More details on our build process are [here](build.md).

This document is a high-level overview, but the code comments in the
[header files](../include/splinterdb) are the definitive API reference.
We're actively evolving our public API surface right now, and will do our
best to keep this document up to date as details change.  If something
looks out-of-date, please open an issue or pull request.

## Program flow

- Choose values for [configuration options](../include/splinterdb/splinterdb.h#:~:text=Configuration%20options%20for%20SplinterDB)
  defined in the `splinterdb_config{}` structure.
  For the `data_cfg` field, simple applications may opt to use
  the `default_data_config_init()`
  [initializer method](../src/default_data_config.c#:~:text=default%5Fdata%5Fconfig%5Finit)
  which provides a basic key / value interface with lexicographical
  sorting of keys.

- Call `splinterdb_env_init()` to initialize an [environment](#environments),
  which has the cache. Its size is in the `splinterdb_env_config{}` structure.

- Call `splinterdb_create()` to create a new database in a file or block device,
  `splinterdb_open()` to open an existing database, and
  `splinterdb_close()` to flush any pending writes and close the database.

   All access to a SplinterDB database file or device must go through the
   single `splinterdb*` object returned.  It is not safe for more than one
   process to open the same SplinterDB database file or device.  But processes
   can [share an open database](#sharing-a-database-with-forked-processes).

- After you have closed all databases in the environment, call
  `splinterdb_env_deinit()` to release its memory.

- Most functions return 0 on success and an error code otherwise. To find the
  calls which ignore an error, compile your program with
  `-DSPLINTERDB_WARN_UNUSED_RESULT`. The compiler then warns about each of them.
  For example, `splinterdb_close()` can fail, and the database is then still
  open. If an error does not matter, cast the result to `void`.

- Basic key/value operations like `insert`, `delete`, point `lookup` and
  range scan using an `iterator` are available.  See the code comments
  in [`splinterdb.h`](../include/splinterdb/splinterdb.h).

- If an application frequently makes small modifications to existing values,
  better performance may be possible by using a custom `data_config` object
  and the `splinterdb_insert_raw_message()` function.
  A raw message may encode a "blind update" to a value, for example an
  "append" or "increment" operation that may be persisted without doing a read.
  Some applications may be able to avoid a read-modify-write sequence this way.
  To use the message-oriented API, the application implements the `data_config`
  interface defined in
  [`data.h`](../include/splinterdb/data.h#:~:text=struct%20data%5Fconfig%20{))
  and sets it on `splinterdb_config` when creating/opening a database.

- SplinterDB is designed to deliver high-performance for multi-threaded
  applications, but follow these guidelines:

  - The thread which called `splinterdb_create()` or `splinterdb_open()`
    is called the "initial thread".

  - The initial thread should be the one to call `splinterdb_close()` when
    the `splinterdb` instance is no longer needed.

  - Threads are registered automatically the first time they call a SplinterDB
    public API, and are deregistered automatically when they exit. Internally,
    SplinterDB allocates per-thread scratch space at registration time.

  - The low-level thread registration APIs remain available for tests and
    callers that want to reserve or release a thread ID explicitly.

  - Note these rules apply to system threads, not [runtime-managed threading](https://en.wikipedia.org/wiki/Green_threads)
    available in higher-level languages.

- Internally SplinterDB supports asynchronous IO, but this capability is not
  yet documented.  Some example code for this may be found in the unit and
  functional tests.


## Passing values and reusable blobs

Both `splinterdb_insert()` and `splinterdb_update()` accept a public `message`.
Use `message_create(length, pointer)` for direct bytes, or
`message_from_slice(slice)` for an existing slice. These constructors borrow
the input without allocation or copying. Keys and lookup results still use
slices. Existing callers can replace value-side `slice_create()` calls with
`message_create()`.

The called operation determines the message type: insert always overwrites,
and update always applies a delta through the configured merge callbacks.
Neither modifies the caller's message. Its `type` field is ignored on input,
so the same message can be passed to either operation.

Use `splinterdb_blob_create()` to copy bytes into blob storage once, then pass
the returned message to either operation. Full extents are shared; tails may
be copied on insertion or compaction. Small values may be copied entirely,
and each created blob has allocation overhead, so this API is most useful
for large repeated payloads.

```c
int
insert_shared_values(splinterdb *db, slice bytes, slice first_key, slice second_key)
{
   message value;
   int rc = splinterdb_blob_create(db, bytes, &value);
   if (rc != 0) {
      return rc;
   }

   rc = splinterdb_insert(db, first_key, value, NULL);
   if (rc == 0) {
      rc = splinterdb_insert(db, second_key, value, NULL);
   }
   splinterdb_blob_release(&value);
   if (rc == 0) {
      rc = splinterdb_durable_barrier(db, NULL);
   }
   return rc;
}
```

A reusable delta is passed as `splinterdb_update(db, key, value, NULL)`.
It is processed by the configured merge callbacks just like a direct delta;
the resulting value need not retain the delta's blob storage.

The input bytes may be released after blob creation succeeds. Releasing the
message drops the caller's ownership and resets that message to an empty
direct message; successfully inserted values or deltas retain their own
ownership. Operations are independent: if a second operation fails, a first
successful operation remains applied.

Copying a message only borrows the same payload. Release each created blob
exactly once, after all uses of all copies finish; release invalidates the
other copies. Callback messages are borrowed and must not be released.
Do not change a blob message's `cc`, `data`, or descriptor bytes.
For a blob, `message_data()`, `message_length()`, and `message_slice()`
describe its encoded descriptor, not its logical bytes.

A blob belongs to the open database instance that created it. Threads may
reuse it concurrently, but release must not race any use. Blob messages cannot
be serialized or reused after close/reopen. Release all created blobs before
`splinterdb_close(&db, FALSE)`, which returns `EBUSY` while they remain live.
Forced close releases them and invalidates every outstanding copy. This applies
to the blobs that the calling process has created, if several processes share
the database.

Creating a standalone blob does not establish crash durability. Inserted
references follow ordinary update and durability-barrier semantics. Recovery
reclaims storage that no recovered data references. Keys retain the existing
size limit; large-key support is separate.

## Environments

An environment is the memory that databases live in: a cache, and shared memory
if several processes use them. So every program needs at least one environment.

```c
splinterdb_env        env;
splinterdb_env_config env_cfg = {.cache_size = 4UL << 30};
int                   rc      = splinterdb_env_init(&env, &env_cfg);
...
rc = splinterdb_open(&env, &first_cfg, &first);
rc = splinterdb_open(&env, &second_cfg, &second);
...
rc = splinterdb_close(&first, FALSE);
rc = splinterdb_close(&second, FALSE);
rc = splinterdb_env_deinit(&env);
```

The options for the memory are in the `splinterdb_env_config`, and those of a
single database are in the `splinterdb_config`.

Your program provides the storage of the `splinterdb_env`. It must remain at the
same address until `splinterdb_env_deinit()`, because the databases point to it.

If several databases are in one environment, they share its cache. Then the
memory goes to the pages which are used most, whichever database they belong to.
To keep databases apart, give each an environment of its own.

- Databases can be opened and closed while others in the same environment are in
  use.

- The memtables of all databases must fit into the cache at once. Each database
  needs room for 8 times its `memtable_capacity`. If that is not left,
  `splinterdb_create()` and `splinterdb_open()` return `ENOSPC`. So reduce the
  `memtable_capacity` if there are many databases in an environment. If the
  whole cache is too small for the database, they return `EINVAL`.

- Each database has background threads of its own, if you configure any. A
  process can have at most 64 threads which use SplinterDB, including these. So
  with many databases, use few or none of them.

- There are no quotas. A database which reads a lot can push out the pages of
  the others.

- If the disk of one database no longer accepts writes, its changes stay in the
  cache, and can fill it up. Then the others have to wait, too. To prevent that,
  close the broken one with `splinterdb_close(&db, TRUE)`, which drops them.

## Sharing a database with forked processes

Set `use_shmem` in the `splinterdb_env_config` to put an environment and all of
its databases in shared memory. When a process forks while such a database is
open, it is open in the child too, which uses it through the same `splinterdb*`.
It does not matter which process has opened it. Each of them can fork again.

```c
splinterdb_env_config env_cfg = {.cache_size = 4UL << 30, .use_shmem = TRUE};
```

- Open all databases in the environment before the first fork. After that, no
  process can open another one in it: the functions return `ENOTSUP`. But each
  process can initialize more environments.

- `splinterdb_close()` closes the database only in the calling process, as long
  as it is open in others. The last one closes it for good.

- Each process should close all databases that are open in it before it ends,
  including those that it has inherited, and then call `splinterdb_env_deinit()`
  for each environment. A child which has never used SplinterDB does not need to.
  But no other process can be the last one until this child ends or calls
  `exec()`.

- As long as a process has the environment, it can have to write back changes to
  all of its databases, even to one that it has closed.

- Processes share only databases. A child must not use the iterators and lookup
  results of its parent, nor release them. It may use a blob until the
  process that has created it releases it.

- The callbacks in `data_cfg` run in all of the processes, because each of them
  can do a part of the work for the others. Each uses its own copy of
  `data_cfg`, unless that is in shared memory.

- The background threads run in the process that has opened the database. When
  it closes the database or ends, the others go on without background threads.

- Do not fork while another thread opens or closes a database, or initializes or
  deinitializes an environment. Do not call `exit()` in one of the callbacks.

- Each process has a `splinterdb_env` of its own, which it gets when it is
  forked. So do not put it in shared memory. If another thread than the one that
  forks has it on its stack, the child cannot use it.

- All databases in the environment together need some shared memory in addition to
  the cache, usually less than 20 MiB each. The default of 512 MiB is enough for
  dozens of them. To change it, set `shmem_size`.

An environment which is not in shared memory cannot be shared. From
`splinterdb_env_init()` to `splinterdb_env_deinit()`, only fork children that call
`exec()`, or that end without using SplinterDB. They cannot use any other
environment either: the functions return `ENOTSUP`.

### When a process ends without closing its databases

No matter how it ends, the other processes never get wrong data. But they may
have to wait forever for something that only this process could have done. Then
end all of them, and open the database again. It recovers all updates that a
[durable barrier](async-durable-barriers.md) or a close has covered.

| The process | The others |
|-------------|------------|
| calls `exit()` or returns from `main()`, after its other threads have ended | go on. |
| ends in another way, such as `_exit()`, `exec()` or a signal, but not during a call of a SplinterDB function | go on, unless the process still had I/O in progress. Its threads remain registered, and all related processes together can only have 64. To avoid both, call `platform_deregister_thread()` in each thread first. |
| ends during a call | may wait forever. The database may also keep space that it no longer needs, until all of them have ended. |

In all three cases, the last process that closes the database cannot rely on what
the other one has left in memory. So the next `splinterdb_open()` has to find out
which space is in use, which takes longer. If the last process ends without
closing the database, the next open also has to replay the log, as after any
crash.

The databases that the process had open stay in the cache until all others have
deinitialized the environment or ended. Until then, nobody can open them again:
`splinterdb_open()` returns `EBUSY`.

## Example programs
- [`tests/unit/splinterdb_quick_test.c`](../tests/unit/splinterdb_quick_test.c) covers
   various basic operations on a single thread. The
   [setup step](../tests/unit/splinterdb_quick_test.c#:~:text=CTEST%5FSETUP\(splinterdb%5Fquick)
   shows how to specify a default configuration and then create a new instance.
- [`tests/unit/splinterdb_stress_test.c`](../tests/unit/splinterdb_stress_test.c) uses multiple threads
- [`tests/unit/splinter_test.c`](../tests/unit/splinter_test.c#:~:text=CTEST%5FSETUP\(splinter)
  covers slightly advanced steps to create a SplinterDB instance. It covers
  configuration of a SplinterDB instance, creating heap memory, allocating
  memory for various sub-system configurations, and initialization of
  individual sub-systems.
