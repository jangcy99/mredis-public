#ifndef CMDJSON_BHSET_H
#define CMDJSON_BHSET_H
/*
 * cmdjson_bhset.h — BHSET range → s_replyObject (REPLY_STRING = JSON)
 *
 *   s_replyObject *cmdjson_XXXX(MRedisHandle *h, string_t *args[], uint32_t argc);
 *   args[0]=command (dispatch 호환), args[1]=key, ...
 *
 * JSON (flat object per row):
 *   [
 *     {"score":"1000","name":"alice","city":"seoul"},
 *     {"score":"1001","name":"bob","city":"busan"}
 *   ]
 *
 * cmdjson_bhrange    args: CMD key min max [LIMIT off cnt]
 * cmdjson_bhrevrange args: CMD key max min [LIMIT off cnt]
 * cmdjson_bhparse    args: CMD json_text
 *   → ARRAY [ score, field, value, field, value, ... ] (per object)
 */
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_bhset.h"

s_replyObject *cmdjson_bhrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_bhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_bhparse(MRedisHandle *h, string_t *args[], uint32_t argc);

#endif /* CMDJSON_BHSET_H */
