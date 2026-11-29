#include "cmd_hiset.h"

/* Keep legacy names registered, but do not interpret unsupported binary layouts. */
s_replyObject *cmd_hiset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    (void)args;
    (void)argc;
    return reply_error(h, SHM_ERR_INVAL, "HISET legacy binary adapter is unsupported; use HSET, BHSET, CHSET or LHSET");
}

s_replyObject *cmd_higet(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    (void)args;
    (void)argc;
    return reply_error(h, SHM_ERR_INVAL, "HIGET legacy binary adapter is unsupported; use HGET, BHGET, CHGET or LHGET");
}
