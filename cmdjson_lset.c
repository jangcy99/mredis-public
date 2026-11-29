/*
 * cmdjson_lset.c  —  LSET range → s_replyObject (REPLY_STRING = JSON)
 */
#include "cmd_lset.h"
#include "cmdjson_lset.h"
#include "cmdjson_cset.h"

s_replyObject *cmdjson_lrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return cmdjson_encode_pairs(h, cmd_lrange(h, args, argc), 1);
}

s_replyObject *cmdjson_lrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return cmdjson_encode_pairs(h, cmd_lrangebylex(h, args, argc), 1);
}

s_replyObject *cmdjson_lrevrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return cmdjson_encode_pairs(h, cmd_lrevrangebylex(h, args, argc), 1);
}

s_replyObject *cmdjson_parse(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return cmdjson_cparse(h, args, argc);
}
