// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * io.h --
 *
 *     This file contains the abstract interface for IO.
 */

#pragma once

#include "async.h"
#include "platform_status.h"
#include "platform_string.h"
#include "platform_util.h"
#include "platform_heap.h"
#include "platform_time.h"
#include "wait.h"
#include <fcntl.h>

typedef struct io_handle      io_handle;
typedef struct io_async_req   io_async_req;
typedef struct io_async_state io_async_state;

struct iovec;

/*
 * SplinterDB can be configured with different page-sizes, given by these
 * min & max values.
 */
#define IO_MIN_PAGE_SIZE (4096)
#define IO_MAX_PAGE_SIZE (8192)

#define IO_DEFAULT_PAGE_SIZE        IO_MIN_PAGE_SIZE
#define IO_DEFAULT_PAGES_PER_EXTENT 32
#define IO_DEFAULT_EXTENT_SIZE                                                 \
   (IO_DEFAULT_PAGES_PER_EXTENT * IO_DEFAULT_PAGE_SIZE)

#define IO_DEFAULT_FLAGS             (O_RDWR | O_CREAT)
#define IO_DEFAULT_PERMS             (0600)
#define IO_DEFAULT_KERNEL_QUEUE_SIZE (256)
#define IO_DEFAULT_ASYNC_QUEUE_DEPTH (256)

/*
 * IO Configuration structure - used to setup the run-time IO system.
 */
typedef struct io_config {
   uint64 kernel_queue_size;
   uint64 page_size;
   uint64 extent_size;
   char   filename[MAX_STRING_LENGTH];
   int    flags;
   uint32 perms;
} io_config;

typedef void (*io_callback_fn)(void           *metadata,
                               struct iovec   *iovec,
                               uint64          count,
                               platform_status status);

typedef platform_status (*io_read_fn)(io_handle *io,
                                      void      *buf,
                                      uint64     bytes,
                                      uint64     addr);
typedef platform_status (*io_write_fn)(io_handle *io,
                                       void      *buf,
                                       uint64     bytes,
                                       uint64     addr);
typedef platform_status (*io_range_is_readable_fn)(io_handle *io,
                                                   uint64     addr,
                                                   uint64     bytes,
                                                   bool32    *readable);

#define IO_ASYNC_STATE_PAGE_BUFFER_SIZE   (208)
#define IO_ASYNC_STATE_EXTENT_BUFFER_SIZE (704)
/* Both buffers hold the same backend state, with room for one page or a full
 * extent of iovecs. Preserve alignment when embedded in another structure. */
typedef uint8 io_async_state_page_buffer[IO_ASYNC_STATE_PAGE_BUFFER_SIZE]
   __attribute__((aligned(_Alignof(max_align_t))));
typedef uint8 io_async_state_extent_buffer[IO_ASYNC_STATE_EXTENT_BUFFER_SIZE]
   __attribute__((aligned(_Alignof(max_align_t))));
typedef enum { io_async_preadv, io_async_pwritev } io_async_cmd;
/* The backend must reject storage too small for one iovec and bound subsequent
 * appends by both buffer_size and the configured pages per extent. */
typedef platform_status (*io_async_state_init_fn)(io_async_state   *state,
                                                  uint64            buffer_size,
                                                  io_handle        *io,
                                                  io_async_cmd      cmd,
                                                  uint64            addr,
                                                  async_callback_fn callback,
                                                  void *callback_arg);

typedef void (*io_cleanup_fn)(io_handle *io, uint64 count);
typedef void (*io_process_completions_fn)(io_handle *io);
typedef void (*io_wait_all_fn)(io_handle *io);
typedef platform_status (*io_durable_barrier_fn)(io_handle *io);
typedef void (*io_register_thread_fn)(io_handle *io);
typedef void (*io_deregister_thread_fn)(io_handle *io);
typedef bool32 (*io_max_latency_elapsed_fn)(io_handle *io, timestamp ts);
typedef void (*io_print_stats_fn)(io_handle *io, platform_log_handle *log);
typedef void (*io_reset_stats_fn)(io_handle *io);

typedef void *(*io_get_context_fn)(io_handle *io);

/*
 * An abstract IO interface, holding different IO Ops function pointers.
 */
typedef struct io_ops {
   CALL_MIGHT_WAIT io_read_fn                read;
   CALL_MIGHT_WAIT io_write_fn               write;
   CALL_MIGHT_SPIN io_range_is_readable_fn   range_is_readable;
   io_async_state_init_fn                    async_state_init;
   CALL_MIGHT_WAIT io_cleanup_fn             cleanup;
   CALL_MIGHT_WAIT io_process_completions_fn process_completions;
   CALL_MIGHT_WAIT io_wait_all_fn            wait_all;
   CALL_MIGHT_WAIT io_durable_barrier_fn     durable_barrier;
   io_register_thread_fn                     register_thread;
   io_deregister_thread_fn                   deregister_thread;
   io_max_latency_elapsed_fn                 max_latency_elapsed;
   io_print_stats_fn                         print_stats;
   io_reset_stats_fn                         reset_stats;
   io_get_context_fn                         get_context;
} io_ops;

/*
 * To sub-class io, make an io your first field;
 */
struct io_handle {
   const io_ops *ops;
};

typedef void (*io_async_state_deinit_fn)(io_async_state *state);
typedef platform_status (*io_async_state_append_page_fn)(io_async_state *state,
                                                         void           *buf);
typedef const struct iovec *(
   *io_async_state_get_iovec_fn)(io_async_state *state, uint64 *iovlen);
typedef async_status (*io_async_io_fn)(io_async_state *state);

typedef platform_status (*io_async_state_get_result_fn)(io_async_state *state);

typedef struct io_async_state_ops {
   io_async_state_append_page_fn  append_page;
   CALL_MIGHT_WAIT io_async_io_fn run;
   io_async_state_get_result_fn   get_result;
   io_async_state_get_iovec_fn    get_iovec;
   io_async_state_deinit_fn       deinit;
} io_async_state_ops;

struct io_async_state {
   const io_async_state_ops *ops;
};

MIGHT_WAIT static inline platform_status
io_read(io_handle *io, void *buf, uint64 bytes, uint64 addr)
{
   return io->ops->read(io, buf, bytes, addr);
}

/*
 * Report whether the complete half-open range [addr, addr + bytes) is
 * currently readable from the backing object.  This is a logical-size query,
 * not a promise that the range contains allocated blocks, was ever written, or
 * is durable: a sparse hole below a regular file's EOF is readable and reports
 * TRUE.  Callers must still validate the data they subsequently read.
 * Regular files are bounded by their current logical EOF; block devices are
 * bounded by the capacity reported by the kernel.
 *
 * Query errors are returned separately from absence.  On success, a zero-byte
 * range is readable exactly when addr is no greater than the logical size.
 * An overflowing range is invalid and returns STATUS_BAD_PARAM.
 *
 * The result is coherent with writes made through this io_handle.  As with the
 * rest of the IO interface, modifying the backing object independently is not
 * supported.
 */
MIGHT_SPIN static inline platform_status
io_range_is_readable(io_handle *io, uint64 addr, uint64 bytes, bool32 *readable)
{
   return io->ops->range_is_readable(io, addr, bytes, readable);
}

MIGHT_WAIT static inline platform_status
io_write(io_handle *io, void *buf, uint64 bytes, uint64 addr)
{
   return io->ops->write(io, buf, bytes, addr);
}

static inline platform_status
io_async_state_init_page(io_async_state_page_buffer buffer,
                         io_handle                 *io,
                         io_async_cmd               cmd,
                         uint64                     addr,
                         async_callback_fn          callback,
                         void                      *callback_arg)
{
   io_async_state *state = (io_async_state *)buffer;
   return io->ops->async_state_init(state,
                                    IO_ASYNC_STATE_PAGE_BUFFER_SIZE,
                                    io,
                                    cmd,
                                    addr,
                                    callback,
                                    callback_arg);
}

static inline platform_status
io_async_state_init_extent(io_async_state_extent_buffer buffer,
                           io_handle                   *io,
                           io_async_cmd                 cmd,
                           uint64                       addr,
                           async_callback_fn            callback,
                           void                        *callback_arg)
{
   io_async_state *state = (io_async_state *)buffer;
   return io->ops->async_state_init(state,
                                    IO_ASYNC_STATE_EXTENT_BUFFER_SIZE,
                                    io,
                                    cmd,
                                    addr,
                                    callback,
                                    callback_arg);
}

/* The remaining operations accept either initialized buffer type. */
static inline void
io_async_state_deinit(void *buffer)
{
   io_async_state *state = (io_async_state *)buffer;
   return state->ops->deinit(state);
}

static inline platform_status
io_async_state_append_page(void *buffer, void *buf)
{
   io_async_state *state = (io_async_state *)buffer;
   return state->ops->append_page(state, buf);
}

static inline const struct iovec *
io_async_state_get_iovec(void *buffer, uint64 *iovlen)
{
   io_async_state *state = (io_async_state *)buffer;
   return state->ops->get_iovec(state, iovlen);
}

/* Starts the I/O. May wait to set up this process's I/O context. */
MIGHT_WAIT static inline async_status
io_async_run(void *buffer)
{
   io_async_state *state = (io_async_state *)buffer;
   return state->ops->run(state);
}

/*
 * For completion callbacks, which may not wait. Continues an I/O which
 * io_async_run() started, so the I/O context is already set up. Might spin if
 * it has to submit the I/O again.
 */
MIGHT_SPIN DOES_NOT_WAIT static inline async_status
io_async_resume(void *buffer)
{
   io_async_state *state = (io_async_state *)buffer;
   return state->ops->run(state);
}

static inline platform_status
io_async_state_get_result(void *buffer)
{
   io_async_state *state = (io_async_state *)buffer;
   return state->ops->get_result(state);
}

/*
 * Process count completions, or every outstanding one if count is zero. Waits
 * for them if necessary, so it must yield on a cooperative scheduler. Returns
 * early once no I/O is outstanding.
 */
MIGHT_WAIT RAW_WAIT static inline void
io_cleanup(io_handle *io, uint64 count)
{
   return io->ops->cleanup(io, count);
}

/*
 * Process the completions which have already arrived. This does not wait for
 * others, so it returns even if the device is broken. It does not yield either.
 */
MIGHT_WAIT RAW_WAIT static inline void
io_process_completions(io_handle *io)
{
   return io->ops->process_completions(io);
}

// Wait until we have seen each process's I/O be quiescent.
//
// This means that all I/Os that were in-flight at the start of this call are
// guaranteed to have finished before this call returns.
//
// But I/Os that are issued after this call starts may not be complete when
// this call returns.
MIGHT_WAIT static inline void
io_wait_all(io_handle *io)
{
   might_wait_for_io();
   return io->ops->wait_all(io);
}

/*
 *--------------------------------------------------------------------------
 * io_durable_barrier
 *
 * Ensure that writes which completed before this call survive a power loss.
 * This is deliberately distinct from io_wait_all(), which only waits for
 * asynchronous I/O completion.
 *--------------------------------------------------------------------------
 */
MIGHT_WAIT static inline platform_status
io_durable_barrier(io_handle *io)
{
   return io->ops->durable_barrier(io);
}

static inline void
io_register_thread(io_handle *io)
{
   if (io->ops->register_thread) {
      return io->ops->register_thread(io);
   }
}

static inline void
io_deregister_thread(io_handle *io)
{
   if (io->ops->deregister_thread) {
      return io->ops->deregister_thread(io);
   }
}

static inline bool32
io_max_latency_elapsed(io_handle *io, timestamp ts)
{
   if (io->ops->max_latency_elapsed) {
      return io->ops->max_latency_elapsed(io, ts);
   }
   return TRUE;
}

static inline void
io_print_stats(io_handle *io, platform_log_handle *log_handle)
{
   if (io->ops->print_stats) {
      io->ops->print_stats(io, log_handle);
   }
}

static inline void
io_reset_stats(io_handle *io)
{
   if (io->ops->reset_stats) {
      io->ops->reset_stats(io);
   }
}

/*
 *-----------------------------------------------------------------------------
 * io_config_init --
 *
 *      Initialize io config values
 *
 *  (Stores a copy of io_filename to io_cfg->filename, so the caller may
 *  deallocate io_filename once this returns)
 *-----------------------------------------------------------------------------
 */

static inline void
io_config_init(io_config  *io_cfg,
               uint64      page_size,
               uint64      extent_size,
               int         flags,
               uint32      perms,
               uint64      async_queue_depth,
               const char *io_filename)
{
   ZERO_CONTENTS(io_cfg);

   io_cfg->page_size   = page_size;
   io_cfg->extent_size = extent_size;

   int rc = snprintf(io_cfg->filename, MAX_STRING_LENGTH, "%s", io_filename);
   platform_assert(rc < MAX_STRING_LENGTH);

   io_cfg->flags             = flags;
   io_cfg->perms             = perms;
   io_cfg->kernel_queue_size = async_queue_depth;
}

platform_status
io_config_valid(io_config *cfg);

MIGHT_WAIT platform_status
io_read_bootstrap(const char *filename, void *buf, uint64 bytes, uint64 addr);


MIGHT_WAIT io_handle *
io_handle_create(io_config *cfg, platform_heap_id hid);

MIGHT_WAIT void
io_handle_destroy(io_handle *ioh);

/*
 * Leave a handle which other processes still use. This waits for the I/O that
 * this process has started. It cannot use the handle any more.
 */
MIGHT_WAIT void
io_handle_detach(io_handle *ioh);

/*
 * Lock the file or device, so that this fails for every other handle which has
 * it open, in any process. Returns EBUSY if another handle has locked it.
 *
 * The lock belongs to the handle, and so to all processes which have that. It
 * ends when one of them unlocks it, or when the last of them has detached from
 * the handle, destroyed it, or ended in any way.
 */
platform_status
io_handle_try_lock(io_handle *ioh);

void
io_handle_unlock(io_handle *ioh);
