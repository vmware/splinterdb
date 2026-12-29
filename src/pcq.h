// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * pcq.h --
 *
 *     Multi-producer, single-consumer queue. The queue has a fixed
 *     number of maximum elements.
 */

#pragma once

#include "splinterdb/public_platform.h"
#include "platform_machine.h"
#include "platform_heap.h"
#include "platform_typed_alloc.h"

typedef struct {
   uint32               num_elems;
   cache_aligned_uint32 tail; // Producers enqueue to here
   cache_aligned_uint32 head; // Consumer dequeues from here
   void                *elems[];
} pcq;


/*
 * Allocate a PCQ. Returns NULL on out of memory.
 */
static inline pcq *
pcq_alloc(platform_heap_id hid, size_t num_elems)
{
   pcq *q;

   q = TYPED_FLEXIBLE_STRUCT_ZALLOC(hid, q, elems, num_elems);
   if (q != NULL) {
      q->num_elems = num_elems;
   }

   return q;
}

/*
 * Count of elements in a PCQ. A non-zero count does not guarantee a
 * subsequent dequeue will succeed. It could fail because the enqueuer
 * had advanced the tail but hasn't yet filled in the elem.
 */
static inline uint32
pcq_count(const pcq *q)
{
   return __atomic_load_n(&q->tail.v, __ATOMIC_ACQUIRE)
          - __atomic_load_n(&q->head.v, __ATOMIC_ACQUIRE);
}

// Return TRUE if PCQ is empty, FALSE otherwise
static inline bool32
pcq_is_empty(const pcq *q)
{
   return pcq_count(q) == 0;
}

// Return TRUE if PCQ is full, FALSE otherwise
static inline bool32
pcq_is_full(const pcq *q)
{
   return pcq_count(q) == q->num_elems;
}

// Deallocate a PCQ
static inline void
pcq_free(platform_heap_id hid, pcq *q)
{
   platform_free(hid, q);
}

// Enqueue an elem to a PCQ. Element must not be NULL
static inline void
pcq_enqueue(pcq *q, void *elem)
{
   // NULL element is used to detect empty elements. Can't enqueue them.
   debug_assert(elem != NULL);
   uint32 old = __sync_fetch_and_add(&q->tail.v, 1);
   /*
    * Check if tail bumped into head. None of our callers enqueue more
    * than num_elems. But if any user needed this, we could return
    * STATUS_NO_SPACE here.
    */
   debug_assert(old - __atomic_load_n(&q->head.v, __ATOMIC_ACQUIRE)
                <= q->num_elems);
   old %= q->num_elems;
   debug_assert(q->elems[old] == NULL);
   /*
    * An element may remain NULL after tail is advanced until here. Dequeue
    * detects this, and does not dequeue a NULL element. This is a release, so
    * that the consumer also sees what we wrote to the memory at elem.
    */
   __atomic_store_n(&q->elems[old], elem, __ATOMIC_RELEASE);
}

/*
 * Dequeue an elem from a PCQ. Returns STATUS_NOT_FOUND if PCQ is empty,
 * STATUS_OK otherwise. This assumes a single consumer, so MT safety is
 * not done here.
 */
static inline platform_status
pcq_dequeue(pcq   *q,    // IN
            void **elem) // OUT
{
   if (pcq_is_empty(q)) {
      return STATUS_NOT_FOUND;
   }
   uint32 head = q->head.v; // Only the consumer changes this.
   void **slot = &q->elems[head % q->num_elems];
   void  *next = __atomic_load_n(slot, __ATOMIC_ACQUIRE);
   /*
    * Enqueue has advanced the tail, but not filled in the element
    * yet. There might other elements up in the queue that are ready
    * and filled in by other threads, but we can't dequeue out of
    * order. So just indicate to caller that queue is empty.
    */
   if (next == NULL) {
      return STATUS_NOT_FOUND;
   }
   *elem = next;
   __atomic_store_n(slot, NULL, __ATOMIC_RELAXED);
   debug_assert(!pcq_is_empty(q));
   // A producer which sees this also sees that the slot is free.
   __atomic_store_n(&q->head.v, head + 1, __ATOMIC_RELEASE);

   return STATUS_OK;
}
