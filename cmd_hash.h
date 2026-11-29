#ifndef CMD_HASH_H
#define CMD_HASH_H
/*
 * cmd_hash.h  -  Hash Map 커맨드 (ENTRY_HASH)
 *
 *  HCREATE  key
 *  HALIAS   source_key alias_key   # 두 키가 동일 Hash 공유
 *  HALIASES key                    # 동일 Hash를 공유하는 모든 키 조회
 *  HDROP    key                    # alias 포함, refcount 0 일 때만 본문 해제
 *  HSET     key field value [field value …]
 *  HGET     key field
 *  HDEL     key field [field …]
 *  HEXISTS  key field
 *  HLEN     key
 *  HGETALL  key
 *  HKEYS    key
 *  HVALS    key
 *  HINCRBY      key field delta
 *  HINCRBYFLOAT key field delta
 */
#include "mredis_types.h"
#include "mredis_core.h"

typedef struct
{
    uint64_t next_offset;
    uint64_t field_offset; /* v7: shared dictionary name; v6: private name. */
    uint64_t val_offset;
    uint32_t field_len;
    uint32_t val_len;
} FieldEntry;

typedef struct
{
    pthread_mutex_t mutex;
    uint64_t field_count;
    uint32_t n_buckets;
    uint32_t refcount; /* NameEntry 공유 수 (최소 1) */
    /* 뒤이어 uint64_t field_buckets[n_buckets] */
} HashHeader;

s_replyObject *cmd_hcreate(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_halias(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_haliases(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hdrop(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hset(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hget(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hmget(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hdel(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hexists(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hlen(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hgetall(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hkeys(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hvals(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hincrby(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_hincrbyfloat(MRedisHandle *h, string_t *args[], uint32_t argc);

/* Private test-only pause points; absent from ordinary/release builds. */
#ifdef MREDIS_HASH_TEST_HOOKS
enum {
    HASH_HOOK_ACQUIRE_LOOKUP = 1, HASH_HOOK_ACQUIRE_LOCKED = 2,
    HASH_HOOK_ALIAS_RESERVED = 3, HASH_HOOK_ALIAS_LINKED = 4,
    HASH_HOOK_DROP_LOCKED = 5, HASH_HOOK_ACQUIRE_READY = 6, HASH_HOOK_HEADER_WAIT = 7
};
#endif

int drop_hash(MRedisHandle *h, const void *key, uint32_t klen);

static inline uint64_t *hh_field_buckets(HashHeader *hh)
{
    return (uint64_t *)((uint8_t *)hh + sizeof(HashHeader));
}

#endif /* CMD_HASH_H */
