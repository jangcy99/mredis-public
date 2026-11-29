#ifndef CMDJSON_CSET_H
#define CMDJSON_CSET_H
/*
 * cmdjson_cset.h — CSET range → s_replyObject (REPLY_STRING = JSON)
 *   s_replyObject *cmdjson_XXXX(MRedisHandle *h, string_t *args[], uint32_t argc);
 *   args[0]=command (dispatch 호환), args[1]=key, ...
 */
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_cset.h"

s_replyObject *cmdjson_encode_pairs(MRedisHandle *h, s_replyObject *array, int short_escapes);
s_replyObject *cmdjson_crange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_crangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_cparse(MRedisHandle *h, string_t *args[], uint32_t argc);

#endif
