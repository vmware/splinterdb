// Copyright 2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * ondisk_ref.h --
 *
 *     In-memory ownership references for allocator-backed on-disk objects.
 */

#pragma once

#include "allocator.h"
#include "cache.h"

/*
 * ondisk_ref is an in-memory owner for an allocator-backed on-disk object.
 * Callers provide object-specific inc/dec callbacks so the ref can protect
 * roots of compound structures such as trunk nodes or btree mini-allocators.
 *
 * Lifecycle mirrors RAII:
 *    init       acquires a new reference
 *    init_adopt records an already-owned reference
 *    deinit     releases the held reference
 *    copy       initializes dst with a newly acquired copy of src
 *    replace    releases dst only after successfully acquiring src
 *    move       transfers src into dst without acquiring another reference
 *
 * init/copy require an uninitialized or null destination; failure leaves it
 * null. replace failure preserves dst and src. An inc callback must leave
 * ownership unchanged when it returns an error.
 */
typedef struct ondisk_ref {
   cache                   *cc;
   uint64                   addr;
   page_type                type;
   const void              *arg;
   const struct ondisk_ref *self;
   platform_status (*inc)(const struct ondisk_ref *ref);
   void (*dec)(const struct ondisk_ref *ref);
   const uint8 no_copy;
} ondisk_ref;

#define ONDISK_REF_NULL ((ondisk_ref){0})

bool32
ondisk_ref_is_null(const ondisk_ref *ref);

void
ondisk_ref_init_null(ondisk_ref *ref);

MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
ondisk_ref_init(ondisk_ref *ref,
                cache      *cc,
                uint64      addr,
                page_type   type,
                const void *arg,
                platform_status (*inc)(const ondisk_ref *ref),
                void (*dec)(const ondisk_ref *ref));

void
ondisk_ref_init_adopt(ondisk_ref *ref,
                      cache      *cc,
                      uint64      addr,
                      page_type   type,
                      const void *arg,
                      platform_status (*inc)(const ondisk_ref *ref),
                      void (*dec)(const ondisk_ref *ref));

MIGHT_WAIT void
ondisk_ref_deinit(ondisk_ref *ref);

MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
ondisk_ref_copy(ondisk_ref *dst, const ondisk_ref *src);

MIGHT_WAIT __attribute__((warn_unused_result)) platform_status
ondisk_ref_replace(ondisk_ref *dst, const ondisk_ref *src);

/* Move an acquired owner without retaining again. Releases dst, consumes src,
 * and leaves src null. Self-move is a no-op. */
MIGHT_WAIT void
ondisk_ref_move(ondisk_ref *dst, ondisk_ref *src);
