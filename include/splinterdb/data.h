// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * data.h --
 *
 * SplinterDB allows the application to specify the encoding of keys and
 * values in order to support features like a custom sort order on keys and
 * blind-write mutations.
 *
 * Internally, SplinterDB operates on keys and _messages_, where a message
 * encodes a verb like "insert with overwrite", "delete" or "update/mutate".
 *
 * To initialize a SplinterDB instance, an application must provide a
 * data_config (defined below).  Either the application provides a custom one
 * or it may use the default_data_config.
 *
 */

#pragma once

#include "splinterdb/public_platform.h"
#include "splinterdb/public_util.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Message type up to MESSAGE_TYPE_MAX_VALID_USER_TYPE is a
 * disk-resident value (not including MESSAGE_TYPE_INVALID).
 */
typedef enum message_type {
   MESSAGE_TYPE_INVALID = 0,
   MESSAGE_TYPE_INSERT,
   MESSAGE_TYPE_UPDATE,
   MESSAGE_TYPE_DELETE,
   MESSAGE_TYPE_MAX_VALID_USER_TYPE = MESSAGE_TYPE_DELETE,
   MESSAGE_TYPE_PIVOT_DATA          = 1000
} message_type;

/*
 * Messages
 *
 * Messages are similar to slices in that they are essentially just
 * pointers to the message contents.  They just help carry around a
 * little extra information about the message (i.e. its type and
 * length).
 */
typedef struct message {
   message_type type;
   // Internal: non-NULL means data is a blob descriptor. Do not change cc or
   // descriptor bytes; use splinterdb_blob_create() to create reusable blobs.
   void *cc;
   slice data;
} message;

// Construct an input message borrowing direct bytes, without allocation or
// copying. insert/update choose the operation type; the constructor leaves it
// INVALID. The bytes must remain valid until the operation returns.
// Keys and lookup results use slices.
static inline message
message_create(uint64 length, const void *data)
{
   return (message){.type = MESSAGE_TYPE_INVALID,
                    .cc   = NULL,
                    .data = slice_create(length, data)};
}

static inline message
message_from_slice(slice data)
{
   return message_create(slice_length(data), slice_data(data));
}

// Copying a message borrows the same payload; it does not acquire ownership.
// Release an API-created blob exactly once, after all uses of all copies
// finish. Callback messages are borrowed and must not be released by callers.
// For blobs, message_data/length/slice below describe the encoded descriptor,
// not the logical bytes. Ordinary merge callbacks receive materialized data.

static inline message_type
message_class(message msg)
{
   return msg.type;
}

static inline slice
message_slice(message msg)
{
   return msg.data;
}

static inline uint64
message_length(message msg)
{
   return slice_length(msg.data);
}

static inline _Bool
message_is_blob(message msg)
{
   return msg.cc != NULL;
}

static inline const void *
message_data(message msg)
{
   return slice_data(msg.data);
}

/*
 * Merge accumulators
 */

typedef struct merge_accumulator merge_accumulator;

message_type
merge_accumulator_message_class(const merge_accumulator *ma);

void *
merge_accumulator_data(const merge_accumulator *ma);

uint64
merge_accumulator_length(const merge_accumulator *ma);

slice
merge_accumulator_to_slice(const merge_accumulator *ma);

// These two return false if they cannot allocate memory.
SPLINTERDB_MUST_CHECK _Bool
merge_accumulator_copy_message(merge_accumulator *ma, message msg);

SPLINTERDB_MUST_CHECK _Bool
merge_accumulator_resize(merge_accumulator *ma, uint64 newsize);

void
merge_accumulator_set_class(merge_accumulator *ma, message_type type);

/*
 * Data configuration callback function types
 */

typedef struct data_config data_config;

typedef struct user_key {
   slice  key;
   bool32 is_query_key;
} user_key;

typedef int (*key_compare_fn)(const data_config *cfg,
                              user_key           key1,
                              user_key           key2);

typedef uint32 (*key_hash_fn)(const data_config *cfg,
                              user_key           key,
                              uint32             seed);

// Given two messages, old_message and new_message, merge them
// and return the result in new_message.
//
// Upon entry, new_message is guaranteed to be an UPDATE and
// old_messge is guaranteed to be an INSERT or an UPDATE.
//
// Returns 0 on success.  Non-zero indicates an internal error.
typedef int (*merge_tuple_fn)(const data_config *cfg,
                              slice              key,          // IN
                              message            old_message,  // IN
                              merge_accumulator *new_message); // IN/OUT

// Called for MESSAGE_TYPE_UPDATE messages when there is no older
// record to apply the update to.
//
// Upon return, merge_accumulator_message_class(old_message) must be
// either MESSAGE_TYPE_INSERT or MESSAGE_TYPE_DELETE.
//
// Returns 0 on success.  non-zero indicates an internal error.
typedef int (*merge_tuple_final_fn)(const data_config *cfg,
                                    slice              key,
                                    merge_accumulator *oldest_message);

typedef void (*key_to_str_fn)(const data_config *cfg,
                              user_key           key,
                              char              *str,
                              uint64             max_len);

typedef void (*message_to_str_fn)(const data_config *cfg,
                                  message            msg,
                                  char              *str,
                                  uint64             max_len);

/*
 * data_config: This structure defines the handshake between an
 * application and the SplinterDB library.
 *
 * The application needs to tell SplinterDB some things about keys and values:
 *
 *  1. The sorting order of keys - defined by the key_compare function
 *  2. How to hash keys - defined by the key_hash function
 *  3. How to merge update messages - defined by the pair of merge_tuples* fns.
 *  4. How to convert between messages and values (encode and decode functions)
 *  4. Few other debugging aids on how-to print & diagnose messages.
 *
 * Callback code and application key/value schemas are not serialized. Reopening
 * an existing database requires callbacks with the same key ordering, hash
 * algorithm, and message interpretation used when it was written. Persisted
 * routing filters supply their own hash seed to key_hash.
 *
 * default_data_config.c is a simple reference implementation, provided
 * as a "batteries included" solution. If an application wishes
 * to do something differently, it has to provide these implementations.
 */
struct data_config {
   key_compare_fn key_compare;
   key_hash_fn    key_hash;
   /* The merge functions may be NULL, in which case
      splinterdb_update() is not allowed. */
   merge_tuple_fn       merge_tuples;
   merge_tuple_final_fn merge_tuples_final;
   key_to_str_fn        key_to_string;
   message_to_str_fn    message_to_string;
   /* Opt in only when key_compare is exactly unsigned bytewise lexical order,
    * with shorter equal-prefix keys first, for both stored and query keys.
    * Enables common-prefix compression in immutable branch leaves. Clear this
    * when replacing the default comparator with a different ordering. */
   bool32 key_compare_is_lexical;
};

#ifdef __cplusplus
}
#endif
