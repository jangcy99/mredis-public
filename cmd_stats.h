#ifndef CMD_STATS_H
#define CMD_STATS_H
#include "mredis_types.h"
s_replyObject *cmd_info(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_buckets(MRedisHandle *h, string_t *args[], uint32_t argc);
#endif
