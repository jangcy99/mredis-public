#ifndef CMD_HJOIN_H
#define CMD_HJOIN_H
#include "mredis_core.h"

s_replyObject *cmd_hjoin(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hrevjoin(MRedisHandle *h, string_t *args[], uint32_t argc);
#endif
