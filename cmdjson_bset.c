/*
 * cmdjson_bset.c  —  BSET range → s_replyObject (REPLY_STRING = JSON)
 * score = uint64_t → "s" decimal string
 */
#include "cmd_bset.h"
#include "cmdjson_bset.h"
#include "cmdjson_cset.h"

s_replyObject *cmdjson_brange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return cmdjson_encode_pairs(h, bset_rank_range(h, args, argc, 1), 0);
}

s_replyObject *cmdjson_brangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return cmdjson_encode_pairs(h, bset_score_range(h, args, argc, 0, 1), 0);
}

s_replyObject *cmdjson_brevrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return cmdjson_encode_pairs(h, bset_score_range(h, args, argc, 1, 1), 0);
}

s_replyObject *cmdjson_bparse(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return cmdjson_cparse(h, args, argc);
}
