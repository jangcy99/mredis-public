#ifndef CMDJSON_LHSET_H
#define CMDJSON_LHSET_H
/*
 * cmdjson_lhset.h — LHSET range → JSON string (s_replyObject)
 *
 *   s_replyObject *cmdjson_XXXX(MRedisHandle *h, string_t *args[], uint32_t argc);
 *   args[0]=command (dispatch 호환), args[1]=key, ...
 *
 * JSON (flat, same as BHSET json style):
 *   [
 *     {"score":"alice","name":"Alice","city":"seoul"},
 *     {"score":"bob","name":"Bob","city":"busan"}
 *   ]
 *
 * cmdjson_lhrange    args: CMD key min max [LIMIT off cnt]
 * cmdjson_lhrevrange args: CMD key max min [LIMIT off cnt]
 * cmdjson_lhparse    args: CMD json_text → ARRAY [score, field, value, ...]
 */
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_lhset.h"

s_replyObject *cmdjson_lhrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_lhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_lhparse(MRedisHandle *h, string_t *args[], uint32_t argc);

#endif
