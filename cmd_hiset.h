#ifndef _CMD_HISET_H_
#define _CMD_HISET_H_
#include "mredis_types.h"
#include "mredis_core.h"

s_replyObject *cmd_hiset(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_higet(MRedisHandle *h, string_t *args[], uint32_t argc);
#endif
