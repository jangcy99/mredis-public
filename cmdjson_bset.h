#ifndef CMDJSON_BSET_H
#define CMDJSON_BSET_H
/*
 * cmdjson_bset.h — BSET range → s_replyObject (REPLY_STRING = JSON)
 *   s_replyObject *cmdjson_XXXX(MRedisHandle *h, string_t *args[], uint32_t argc);
 *   args[0]=command (dispatch 호환), args[1]=key, ...
 */
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_bset.h"

s_replyObject *cmdjson_brange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_brangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_brevrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_bparse(MRedisHandle *h, string_t *args[], uint32_t argc);

#endif
