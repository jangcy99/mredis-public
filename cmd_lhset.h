#ifndef CMD_LHSET_H
#define CMD_LHSET_H
/*
 * cmd_lhset.h — Lexicographic score + field/value schema (BHSET 대응)
 *
 * BHSET 과 동일: 키당 schema + score 행별 sparse field/value
 * score 는 uint64 가 아니라 힙 문자열 (memcmp lex 오름차순)
 *
 *   LHHeader
 *     schema_offset → [n:u32][flen][name]…
 *     array_offset  → LHEntry[] (score 문자열 오름차순)
 *       score_offset / score_len
 *       row_offset   → [np:u32][id:u32][vlen:u32][value…]…
 *
 *  LHSET key score field value [field value …]
 *  LHGET  key score [field …]
 *  LHRANGE / LHREVRANGE key min max [LIMIT…] [FILTER…] [EXCLUDE…] [field…]
 *  LHDEL  key score [field …]
 *  LHCARD / LHDROP
 *  LHFIELDS key        # 스키마에 등록된 field 이름 (등록 순서)
 */

#include "mredis_types.h"
#include "mredis_core.h"

#define LHSET_CHUNK 64
#define LHSET_MAX_FIELD 256

typedef struct
{
    pthread_mutex_t mutex;
    uint64_t count;
    uint64_t capacity;
    uint64_t array_offset;
    uint64_t schema_offset;
    uint32_t schema_bytes;
    uint32_t nschema;
} LHHeader;

typedef struct
{
    uint64_t score_offset;
    uint32_t score_len;
    uint32_t _pad0;
    uint64_t row_offset;
    uint32_t row_bytes;
    uint32_t npairs;
} LHEntry;

int lhset_range_bound(MRedisHandle *h, const LHEntry *arr, uint64_t count,
                      const void *score, uint32_t slen, int upper, uint64_t *out); /* 32 bytes */

s_replyObject *cmd_lhset(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lhget(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lhrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lhdel(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lhcard(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lhdrop(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lhfields(MRedisHandle *h, string_t *args[], uint32_t argc);

LHHeader *core_lhset_get(MRedisHandle *h, const void *key, uint32_t klen);
/* create: 0=lookup, 1=upsert, 2=create only. Success holds the mutex. */
int lhset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                  int create, uint64_t *out);
void lhset_release(MRedisHandle *h, uint64_t off);
int drop_lhset(MRedisHandle *h, const void *key, uint32_t klen);

#endif /* CMD_LHSET_H */
