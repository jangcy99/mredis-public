#ifndef CMDJSON_LSET_H
#define CMDJSON_LSET_H
/*
 * cmdjson_lset.h — LSET range → s_replyObject (REPLY_STRING = JSON)
 *   s_replyObject *cmdjson_XXXX(MRedisHandle *h, string_t *args[], uint32_t argc);
 *   args[0]=command (dispatch 호환), args[1]=key, ...
 */
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_lset.h"

s_replyObject *cmdjson_lrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_lrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_lrevrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_parse(MRedisHandle *h, string_t *args[], uint32_t argc);

#endif
