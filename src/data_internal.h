// Copyright 2018-2026 VMware, Inc.
// SPDX-License-Identifier: Apache-2.0

/*
 * data_internal.h --
 *
 *     A slice-based interface to the datatype definitions
 */

#pragma once

#include "splinterdb/data.h"
#include "blob.h"
#include "cache.h"
#include "util.h"

/*
 * KEYS
 *
 * Structures for passing around and manipulating keys in memory.
 * These functions are like those for slices: they do not manage the
 * underlying memory that holds the bytes of they key.  So they are
 * essentially just pointers that carry around a little metadata.
 *
 * We also define two special keys, +/-infinity, for specifying
 * iterator ranges and similar applications.
 *
 * The key type is not exposed to the user in any way, since the API
 * does not require them to deal with infinite keys.
 */

/*
 * USER_KEY must be 0, so that a zero-initialized key is NULL_KEY (a user key
 * with a NULL_SLICE); there is exactly one representation of "no key".
 * data_key_compare() orders keys of different kinds by subtracting their
 * kinds, so the values must also stay in -inf < user < +inf order.
 */
typedef enum {
   NEGATIVE_INFINITY = -1,
   USER_KEY          = 0,
   POSITIVE_INFINITY = 1,
} key_type;

// Shared inline-key policy for B-trees, trunk pivots, and the log.
#define MAX_INLINE_KEY_SIZE(page_size) ((page_size) / 8) // Bytes

typedef struct key {
   key_type kind;
   uint16   is_query_key;
   // Internal stored-key encoding; never passed to callbacks.
   uint16 is_blob;
   slice  user_slice;
} key;
_Static_assert(sizeof(key) == sizeof(slice) + 8,
               "Blob flags must not enlarge the frequently copied key");

#define NEGATIVE_INFINITY_KEY                                                  \
   ((key){.kind         = NEGATIVE_INFINITY,                                   \
          .is_query_key = FALSE,                                               \
          .user_slice   = INVALID_SLICE})
#define POSITIVE_INFINITY_KEY                                                  \
   ((key){.kind         = POSITIVE_INFINITY,                                   \
          .is_query_key = FALSE,                                               \
          .user_slice   = INVALID_SLICE})
#define NULL_KEY                                                               \
   ((key){.kind = USER_KEY, .is_query_key = FALSE, .user_slice = NULL_SLICE})
_Static_assert(USER_KEY == 0, "a zero-initialized key must be NULL_KEY");
_Static_assert(NEGATIVE_INFINITY < USER_KEY && USER_KEY < POSITIVE_INFINITY,
               "data_key_compare orders kinds by subtraction");

static inline bool32
key_is_negative_infinity(key k)
{
   return k.kind == NEGATIVE_INFINITY;
}

static inline bool32
key_is_positive_infinity(key k)
{
   return k.kind == POSITIVE_INFINITY;
}

static inline bool32
key_is_user_key(key k)
{
   return k.kind == USER_KEY;
}

static inline bool32
key_is_query_key(key k)
{
   return k.is_query_key;
}

static inline slice
key_slice(key k)
{
   debug_assert(k.kind == USER_KEY);
   return k.user_slice;
}

static inline key
key_create_from_slice(bool32 is_query_key, slice user_slice)
{
   return (key){
      .kind = USER_KEY, .is_query_key = is_query_key, .user_slice = user_slice};
}

static inline key
key_create(bool32 is_query_key, uint64 length, const void *data)
{
   return (key){.kind         = USER_KEY,
                .is_query_key = is_query_key,
                .user_slice   = slice_create(length, data)};
}

static inline bool32
key_equals(key a, key b)
{
   return a.kind == b.kind && a.is_blob == b.is_blob
          && IMPLIES(a.kind == USER_KEY,
                     slice_equals(a.user_slice, b.user_slice));
}

static inline bool32
key_is_null(key k)
{
   return k.kind == USER_KEY && slice_is_null(k.user_slice);
}

static inline uint64
key_length(key k)
{
   return k.kind == USER_KEY ? slice_length(k.user_slice) : 0;
}

static inline const void *
key_data(key k)
{
   debug_assert(k.kind == USER_KEY);
   return slice_data(k.user_slice);
}

static inline void
key_copy_contents(void *dst, key k)
{
   debug_assert(k.kind == USER_KEY);
   slice_copy_contents(dst, k.user_slice);
}

/*
 * KEY BUFFERS
 *
 * A key buffer is a piece of managed memory for holding a key.
 * There are two primary uses.  Occasionally, we need to make a local
 * copy of a key (see, e.g. uses of KEY_CREATE_LOCAL_COPY).  And, in
 * the tests, we need to construct keys for inserts, queries, etc.
 */

#define DEFAULT_KEY_BUFFER_SIZE (128)
typedef struct {
   key_type        kind;
   bool32          is_query_key;
   bool32          is_blob;
   writable_buffer wb;
} key_buffer;

/*
 * key_buffer functions
 */

static inline key
key_buffer_key(const key_buffer *kb)
{
   if (kb->kind == NEGATIVE_INFINITY) {
      return NEGATIVE_INFINITY_KEY;
   } else if (kb->kind == POSITIVE_INFINITY) {
      return POSITIVE_INFINITY_KEY;
   } else {
      key result     = key_create_from_slice(kb->is_query_key,
                                         writable_buffer_to_slice(&kb->wb));
      result.is_blob = kb->is_blob;
      return result;
   }
}

static inline bool32
key_buffer_is_null(key_buffer *kb)
{
   return kb->kind == USER_KEY && writable_buffer_is_null(&kb->wb);
}

static inline void
key_buffer_init(key_buffer *kb, platform_heap_id hid)
{
   kb->kind         = USER_KEY;
   kb->is_query_key = FALSE;
   kb->is_blob      = FALSE;
   // An empty buffer, not a null one.
   writable_buffer_init_with_buffer(&kb->wb, hid, 0, NULL, 0);
}

static inline platform_status
key_buffer_copy_slice(key_buffer *kb, bool32 is_query_key, slice src)
{
   kb->kind         = USER_KEY;
   kb->is_query_key = is_query_key;
   kb->is_blob      = FALSE;
   return writable_buffer_copy_slice(&kb->wb, src);
}

static inline platform_status
key_buffer_copy_key(key_buffer *kb, key src)
{
   if (key_is_negative_infinity(src)) {
      kb->kind = NEGATIVE_INFINITY;
   } else if (key_is_positive_infinity(src)) {
      kb->kind = POSITIVE_INFINITY;
   } else {
      platform_status rc =
         key_buffer_copy_slice(kb, src.is_query_key, key_slice(src));
      kb->is_blob = src.is_blob;
      return rc;
   }
   return STATUS_OK;
}

static inline platform_status
key_buffer_init_from_key(key_buffer *kb, platform_heap_id hid, key src)
{
   key_buffer_init(kb, hid);
   return key_buffer_copy_key(kb, src);
}

static inline uint64
key_buffer_length(key_buffer *kb)
{
   return writable_buffer_length(&kb->wb);
}

/* Converts kb to a user key if it isn't already. */
static inline platform_status
key_buffer_resize(key_buffer *kb, uint64 length)
{
   kb->kind    = USER_KEY;
   kb->is_blob = FALSE;
   return writable_buffer_resize(&kb->wb, length);
}

static inline void *
key_buffer_data(key_buffer *kb)
{
   debug_assert(kb->kind == USER_KEY);
   return writable_buffer_data(&kb->wb);
}

static inline void
key_buffer_deinit(key_buffer *kb)
{
   writable_buffer_deinit(&kb->wb);
}

#define DECLARE_AUTO_KEY_BUFFER(kb, hid)                                       \
   key_buffer kb __attribute__((cleanup(key_buffer_deinit)));                  \
   key_buffer_init(&kb, hid)

/* Success will be stored in rc, which must already be declared. */
#define KEY_CREATE_LOCAL_COPY(rc, dst, hid, src)                               \
   DECLARE_AUTO_KEY_BUFFER(dst##kb, hid);                                      \
   rc      = key_buffer_copy_key(&dst##kb, src);                               \
   key dst = key_buffer_key(&dst##kb)


/*
 * ON-DISK KEY REPRESENTATION
 */
typedef uint16 ondisk_key_length;
typedef uint8  ondisk_flags;

typedef struct ONDISK ondisk_key {
   ondisk_key_length length;
   ondisk_flags      flags;
   char              bytes[];
} ondisk_key;

#define ONDISK_KEY_LENGTH_BITS (bitsizeof(ondisk_key_length))
#define ONDISK_KEY_NEGATIVE_INFINITY                                           \
   ((((ondisk_key_length)1) << ONDISK_KEY_LENGTH_BITS) - 1)
#define ONDISK_KEY_POSITIVE_INFINITY                                           \
   ((((ondisk_key_length)1) << ONDISK_KEY_LENGTH_BITS) - 2)

#define ONDISK_KEY_DEFAULT_FLAGS (0)
/* Bit 0 is reserved for B-tree index statistics; it is invalid in leaf keys. */
#define ONDISK_KEY_IS_BLOB (1 << 1)

/* How big is the flexible array field of the given ondisk_key */
static inline uint64
sizeof_ondisk_key_data(const ondisk_key *odk)
{
   if (odk->length == ONDISK_KEY_NEGATIVE_INFINITY
       || odk->length == ONDISK_KEY_POSITIVE_INFINITY)
   {
      return 0;
   } else {
      return odk->length;
   }
}

/*
 * How much space would be required for the bytes field of an ondisk_key
 * holding k.
 */
static inline uint64
ondisk_key_required_data_capacity(key k)
{
   return key_length(k);
}

static inline key
ondisk_key_to_key(const ondisk_key *odk)
{
   if (odk->length == ONDISK_KEY_NEGATIVE_INFINITY) {
      return NEGATIVE_INFINITY_KEY;
   } else if (odk->length == ONDISK_KEY_POSITIVE_INFINITY) {
      return POSITIVE_INFINITY_KEY;
   } else {
      return (key){.kind       = USER_KEY,
                   .is_blob    = (odk->flags & ONDISK_KEY_IS_BLOB) != 0,
                   .user_slice = slice_create(odk->length, odk->bytes)};
   }
}

static inline void
copy_key_to_ondisk_key(ondisk_key *odk, key k)
{
   odk->flags = k.is_blob ? ONDISK_KEY_IS_BLOB : ONDISK_KEY_DEFAULT_FLAGS;
   if (key_is_user_key(k)) {
      odk->length = key_length(k);
      memcpy(odk->bytes, key_data(k), key_length(k));
   } else if (key_is_negative_infinity(k)) {
      odk->length = ONDISK_KEY_NEGATIVE_INFINITY;
   } else if (key_is_positive_infinity(k)) {
      odk->length = ONDISK_KEY_POSITIVE_INFINITY;
   }
}

/*
 * MESSAGES
 *
 * Note: The message data type is exposed to user callbacks, so it is
 * defined in include/splinterdb/data.h.
 *
 * Convenience functions for dealing with messages.
 */

static inline char *
message_type_string(message_type type)
{
   switch (type) {
      case MESSAGE_TYPE_INSERT:
         return "insert";
      case MESSAGE_TYPE_UPDATE:
         return "update";
      case MESSAGE_TYPE_DELETE:
         return "delete";
      case MESSAGE_TYPE_PIVOT_DATA:
         return "pivot_data";
      case MESSAGE_TYPE_INVALID:
      default:
         debug_assert(FALSE, "Invalid message type=%d", type);
         return "invalid";
   }
}

#define NULL_MESSAGE                                                           \
   ((message){.type = MESSAGE_TYPE_INVALID, .data = NULL_SLICE})
#define DELETE_MESSAGE                                                         \
   ((message){.type = MESSAGE_TYPE_DELETE, .data = NULL_SLICE})

static inline message
message_create_internal(message_type type, cache *cc, slice data)
{
   return (message){.type = type, .cc = cc, .data = data};
}

static inline bool32
message_is_null(message msg)
{
   bool32 r = slice_is_null(msg.data);
   debug_assert(IMPLIES(r, msg.type == MESSAGE_TYPE_INVALID));
   return r;
}

static inline bool32
message_is_definitive(message msg)
{
   return msg.type == MESSAGE_TYPE_INSERT || msg.type == MESSAGE_TYPE_DELETE;
}

static inline bool32
message_is_invalid_user_type(message msg)
{
   return msg.type == MESSAGE_TYPE_INVALID
          || msg.type > MESSAGE_TYPE_MAX_VALID_USER_TYPE;
}

static inline uint64
message_materialized_length(message msg)
{
   if (message_is_blob(msg)) {
      return blob_length(message_slice(msg));
   } else {
      return message_length(msg);
   }
}

/* Inline messages are covered by their containing page or log record. */
MIGHT_WAIT static inline platform_status
message_validate(message msg)
{
   return message_is_blob(msg) ? blob_validate(msg.cc, message_slice(msg))
                               : STATUS_OK;
}

MIGHT_WAIT static inline platform_status
message_materialize(message msg, merge_accumulator *tmp);

MIGHT_WAIT static inline platform_status
message_materialize_if_needed(platform_heap_id heap_id,
                              message          msg,
                              writable_buffer *tmp,
                              message         *result)
{
   if (message_is_blob(msg)) {
      writable_buffer_init(tmp, heap_id);
      platform_status rc =
         blob_materialize_full(msg.cc, message_slice(msg), tmp);
      if (!SUCCESS(rc)) {
         writable_buffer_deinit(tmp);
         return rc;
      }
      *result = message_create_internal(
         message_class(msg), NULL, writable_buffer_to_slice(tmp));
   } else {
      *result = msg;
   }
   return STATUS_OK;
}

static inline void
message_dematerialize_if_needed(message msg, writable_buffer *tmp)
{
   if (message_is_blob(msg)) {
      writable_buffer_deinit(tmp);
   }
}

static inline const char *
message_class_string(message msg)
{
   return message_type_string(msg.type);
}

/*
 * ON-DISK TUPLE REPRESENTATION
 *
 * The key and message data are laid out abutting each other. This structure
 * describes that layout in terms of the length of the key-portion and the
 * message-portion, following which appears the concatenated [<key>, <message>]
 * datum.
 *
 * Tuple keys cannot be infinite.
 */

typedef uint16 ondisk_message_length;

typedef struct ONDISK ondisk_tuple {
   ondisk_key_length     key_length;
   ondisk_flags          key_flags;
   ondisk_message_length message_length;
   ondisk_flags          flags;
   char                  key_and_message[];
} ondisk_tuple;

#define ONDISK_MESSAGE_TYPE_BITS (2)
_Static_assert(MESSAGE_TYPE_MAX_VALID_USER_TYPE
                  < (1ULL << ONDISK_MESSAGE_TYPE_BITS),
               "ONDISK_MESSAGE_TYPE_BITS is too small");
#define ONDISK_MESSAGE_TYPE_MASK ((0x1 << ONDISK_MESSAGE_TYPE_BITS) - 1)
#define ONDISK_MESSAGE_IS_BLOB   (0x4)

/* Size of the data part of an existing ondisk_tuple */
static inline uint64
sizeof_ondisk_tuple_data(const ondisk_tuple *odt)
{
   return odt->key_length + odt->message_length;
}

/*
 * Amount of space required to hold the data part of an ondisk_tuple
 * containing k and msg
 */
static inline uint64
ondisk_tuple_required_data_capacity(key k, message msg)
{
   debug_assert(key_is_user_key(k));
   return key_length(k) + message_length(msg);
}

static inline key
ondisk_tuple_key(const ondisk_tuple *odt)
{
   return (key){.kind    = USER_KEY,
                .is_blob = (odt->key_flags & ONDISK_KEY_IS_BLOB) != 0,
                .user_slice =
                   slice_create(odt->key_length, odt->key_and_message)};
}

static inline message_type
ondisk_tuple_message_class(const ondisk_tuple *odt)
{
   return odt->flags & ONDISK_MESSAGE_TYPE_MASK;
}

static inline bool32
ondisk_tuple_message_is_blob(const ondisk_tuple *odt)
{
   return (odt->flags & ONDISK_MESSAGE_IS_BLOB) != 0;
}

static inline message
ondisk_tuple_message(cache *cc, const ondisk_tuple *odt)
{
   slice data =
      slice_create(odt->message_length, odt->key_and_message + odt->key_length);
   return message_create_internal(ondisk_tuple_message_class(odt),
                                  ondisk_tuple_message_is_blob(odt) ? cc : NULL,
                                  data);
}

static inline void
copy_message_to_ondisk_tuple(ondisk_tuple *odt, message msg)
{
   odt->message_length = message_length(msg);
   odt->flags          = message_class(msg);
   odt->flags |= message_is_blob(msg) ? ONDISK_MESSAGE_IS_BLOB : 0;
   memcpy(odt->key_and_message + odt->key_length,
          message_data(msg),
          message_length(msg));
}

static inline void
copy_tuple_to_ondisk_tuple(ondisk_tuple *odt, key k, message msg)
{
   debug_assert(key_is_user_key(k));
   odt->key_length = key_length(k);
   odt->key_flags  = k.is_blob ? ONDISK_KEY_IS_BLOB : ONDISK_KEY_DEFAULT_FLAGS;
   memcpy(odt->key_and_message, key_data(k), key_length(k));
   copy_message_to_ondisk_tuple(odt, msg);
}

/*
 * MERGE ACCUMULATORS
 *
 * Merge accumulators are basically the message version of a writable buffer.
 */

struct merge_accumulator {
   message_type    type;
   cache          *cc;
   writable_buffer data;
};

static inline void
merge_accumulator_init(merge_accumulator *ma, platform_heap_id heap_id)
{
   writable_buffer_init(&ma->data, heap_id);
   ma->type = MESSAGE_TYPE_INVALID;
   ma->cc   = NULL;
}

static inline void
merge_accumulator_init_with_buffer(merge_accumulator *ma,
                                   platform_heap_id   heap_id,
                                   uint64             allocation_size,
                                   void              *data,
                                   uint64             logical_size,
                                   message_type       type)

{
   writable_buffer_init_with_buffer(
      &ma->data, heap_id, allocation_size, data, logical_size);
   ma->type = type;
   ma->cc   = NULL;
}

static inline void
merge_accumulator_deinit(merge_accumulator *ma)
{
   writable_buffer_deinit(&ma->data);
   ma->type = MESSAGE_TYPE_INVALID;
   ma->cc   = NULL;
}

static inline bool32
merge_accumulator_is_definitive(const merge_accumulator *ma)
{
   return ma->type == MESSAGE_TYPE_INSERT || ma->type == MESSAGE_TYPE_DELETE;
}

static inline bool32
merge_accumulator_is_blob(const merge_accumulator *ma)
{
   return ma->cc != NULL;
}

static inline message
merge_accumulator_to_message(const merge_accumulator *ma)
{
   return message_create_internal(
      ma->type, ma->cc, writable_buffer_to_slice(&ma->data));
}

static inline slice
merge_accumulator_to_value(const merge_accumulator *ma)
{
   debug_assert(ma->type == MESSAGE_TYPE_INSERT);
   debug_assert(ma->cc == NULL);
   return writable_buffer_to_slice(&ma->data);
}

/* Initialize an uninitialized merge_accumulator and copy msg into it. */
__attribute__((warn_unused_result)) static inline bool32
merge_accumulator_init_from_message(merge_accumulator *ma,
                                    platform_heap_id   heap_id,
                                    message            msg)
{
   merge_accumulator_init(ma, heap_id);
   return merge_accumulator_copy_message(ma, msg);
}

static inline void
merge_accumulator_set_to_null(merge_accumulator *ma)
{
   ma->type = MESSAGE_TYPE_INVALID;
   ma->cc   = NULL;
   writable_buffer_set_to_null(&ma->data);
}

static inline bool32
merge_accumulator_is_null(const merge_accumulator *ma)
{
   bool32 r = writable_buffer_is_null(&ma->data);
   debug_assert(IMPLIES(r, ma->type == MESSAGE_TYPE_INVALID));
   debug_assert(IMPLIES(r, ma->cc == NULL));
   return r;
}

static inline platform_status
message_materialize(message msg, merge_accumulator *tmp)
{
   debug_assert(message_is_blob(msg));
   tmp->type = message_class(msg);
   tmp->cc   = NULL;
   return blob_materialize_full(msg.cc, message_slice(msg), &tmp->data);
}

MIGHT_WAIT static inline platform_status
merge_accumulator_ensure_materialized(merge_accumulator *ma)
{
   if (!merge_accumulator_is_blob(ma)) {
      return STATUS_OK;
   }

   writable_buffer materialized;
   writable_buffer_init(&materialized, ma->data.heap_id);
   platform_status rc = blob_materialize_full(
      ma->cc, writable_buffer_to_slice(&ma->data), &materialized);
   if (!SUCCESS(rc)) {
      writable_buffer_deinit(&materialized);
      return rc;
   }

   writable_buffer old_data = ma->data;
   ma->data                 = materialized;
   ma->cc                   = NULL;
   writable_buffer_deinit(&old_data);
   return STATUS_OK;
}

/*
 * USER CALLBACK WRAPPERS
 *
 * These functions handle any special processing needed before calling
 * the user's callback functions.  For example, the user callback
 * functions are not required to deal with infinite keys, so we handle
 * them here.
 */

static inline int
data_key_compare(const data_config *cfg, key key1, key key2)
{
   if (key_is_user_key(key1) && key_is_user_key(key2)) {
      user_key user_key1 = {.key          = key1.user_slice,
                            .is_query_key = key1.is_query_key};
      user_key user_key2 = {.key          = key2.user_slice,
                            .is_query_key = key2.is_query_key};
      return cfg->key_compare(cfg, user_key1, user_key2);
   } else {
      return (int)key1.kind - (int)key2.kind;
   }
}

static inline uint32
data_key_hash(const data_config *cfg, key k, uint32 seed)
{
   if (key_is_user_key(k)) {
      user_key arg = {.key = k.user_slice, .is_query_key = k.is_query_key};
      return cfg->key_hash(cfg, arg, seed);
   } else {
      return seed * (uint32)k.kind;
   }
}

MIGHT_WAIT __attribute__((warn_unused_result)) static inline int
data_merge_tuples_final(const data_config *cfg,
                        key                tuple_key,
                        merge_accumulator *oldest_message);

MIGHT_WAIT __attribute__((warn_unused_result)) static inline int
data_merge_tuples(const data_config *cfg,
                  key                tuple_key,
                  message            old_raw_message,
                  merge_accumulator *new_message)
{
   debug_assert(key_is_user_key(tuple_key));
   debug_assert(!key_is_query_key(tuple_key));

   if (merge_accumulator_is_definitive(new_message)) {
      return 0;
   }

   message_type oldclass = message_class(old_raw_message);
   if (oldclass == MESSAGE_TYPE_DELETE) {
      return data_merge_tuples_final(cfg, tuple_key, new_message);
   }

   if (cfg == NULL || cfg->merge_tuples == NULL) {
      return -1;
   }

   // new class is UPDATE and old class is INSERT or UPDATE
   platform_status rc = merge_accumulator_ensure_materialized(new_message);
   if (!SUCCESS(rc)) {
      return -1;
   }

   writable_buffer old_tmp;
   message         old_materialized_message;
   rc = message_materialize_if_needed(new_message->data.heap_id,
                                      old_raw_message,
                                      &old_tmp,
                                      &old_materialized_message);
   if (!SUCCESS(rc)) {
      return -1;
   }

   int result = cfg->merge_tuples(
      cfg, tuple_key.user_slice, old_materialized_message, new_message);
   message_dematerialize_if_needed(old_raw_message, &old_tmp);

   if (result == 0
       && merge_accumulator_message_class(new_message) == MESSAGE_TYPE_DELETE)
   {
      bool32 success = merge_accumulator_resize(new_message, 0);
      platform_assert(success);
   }
   return result;
}

static inline int
data_merge_tuples_final(const data_config *cfg,
                        key                tuple_key,
                        merge_accumulator *oldest_message)
{
   debug_assert(key_is_user_key(tuple_key));
   // debug_assert(!key_is_query_key(tuple_key));

   if (merge_accumulator_is_definitive(oldest_message)) {
      return 0;
   }

   if (cfg == NULL || cfg->merge_tuples_final == NULL) {
      return -1;
   }

   platform_status rc = merge_accumulator_ensure_materialized(oldest_message);
   if (!SUCCESS(rc)) {
      return -1;
   }

   int result =
      cfg->merge_tuples_final(cfg, tuple_key.user_slice, oldest_message);
   if (result == 0
       && merge_accumulator_message_class(oldest_message)
             == MESSAGE_TYPE_DELETE)
   {
      bool32 success = merge_accumulator_resize(oldest_message, 0);
      platform_assert(success);
   }
   return result;
}

static inline void
data_key_to_string(const data_config *cfg, key k, char *str, size_t size)
{
   if (key_is_negative_infinity(k)) {
      snprintf(str, size, "(negative_infinity)");
   } else if (key_is_positive_infinity(k)) {
      snprintf(str, size, "(positive_infinity)");
   } else {
      user_key user_key = {.key = k.user_slice, .is_query_key = k.is_query_key};
      cfg->key_to_string(cfg, user_key, str, size);
   }
}

MIGHT_WAIT static inline void
data_message_to_string(const data_config *cfg,
                       message            msg,
                       char              *str,
                       size_t             size)
{
   writable_buffer tmp;
   message         materialized;
   platform_status rc = message_materialize_if_needed(
      platform_get_heap_id(), msg, &tmp, &materialized);
   if (!SUCCESS(rc)) {
      if (size != 0) {
         str[0] = '\0';
      }
      return;
   }
   cfg->message_to_string(cfg, materialized, str, size);
   message_dematerialize_if_needed(msg, &tmp);
}

/* Define an arbitrary ordering on messages. In practice, all we care
 * about is equality, but this follows the same interface as ordered types. */
MIGHT_WAIT static inline int
message_lex_cmp(message a, message b)
{
   if (a.type < b.type) {
      return -1;
   } else if (b.type < a.type) {
      return 1;
   } else {
      writable_buffer  a_tmp;
      message          a_materialized;
      writable_buffer  b_tmp;
      message          b_materialized;
      platform_heap_id hid = platform_get_heap_id();

      platform_status rc =
         message_materialize_if_needed(hid, a, &a_tmp, &a_materialized);
      platform_assert_status_ok(rc);
      rc = message_materialize_if_needed(hid, b, &b_tmp, &b_materialized);
      platform_assert_status_ok(rc);

      int result = slice_lex_cmp(message_slice(a_materialized),
                                 message_slice(b_materialized));
      message_dematerialize_if_needed(a, &a_tmp);
      message_dematerialize_if_needed(b, &b_tmp);
      return result;
   }
}

#define key_string(cfg, key_to_print)                                          \
   (({                                                                         \
       struct {                                                                \
          char buffer[128];                                                    \
       } b;                                                                    \
       data_key_to_string((cfg), (key_to_print), b.buffer, 128);               \
       b;                                                                      \
    }).buffer)

#define message_string(cfg, msg)                                               \
   (({                                                                         \
       struct {                                                                \
          char buffer[128];                                                    \
       } b;                                                                    \
       data_message_to_string((cfg), (msg), b.buffer, 128);                    \
       b;                                                                      \
    }).buffer)
