#ifndef CMD_HELP_H
#define CMD_HELP_H
#include "cmd_dispatch.h"
s_replyObject *cmd_help(MRedisHandle *h, string_t *args[], uint32_t argc);
#endif
