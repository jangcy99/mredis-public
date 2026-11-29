#ifndef CMD_KEYS_H
#define CMD_KEYS_H
#include "mredis_types.h"
#include "mredis_core.h"
s_replyObject *cmd_keys(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_scan(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_type(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_exists(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_dbsize(MRedisHandle *h, string_t *args[], uint32_t argc);
int mredis_key_matches(const string_t *pattern, const void *key, size_t length);
const char *mredis_entry_type_name(uint32_t type);
int mredis_key_type(MRedisHandle *h, const string_t *key, uint32_t *type);
#endif
