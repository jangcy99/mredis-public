#ifndef CMD_BHSET_H
#define CMD_BHSET_H
/*
 * cmd_bhset.h  –  BHSET: score 정렬 + field/value (스키마 + field id)
 *
 * 메모리 최적화:
 *   field 이름은 키 단위 스키마에 1회만 저장하고,
 *   각 score 행에는 field_id + value 만 저장한다.
 *
 *   BHHeader
 *     schema_offset → [n:u32][flen][name]…     # 키당 1회
 *     array_offset  → BHEntry[] (score 오름차순)
 *       row_offset  → [np:u32][id:u32][vlen:u32][value…]…
 *
 * 저장: BHSET key score field value [field value …]
 * 조회: BHGET      key score [field …]          # 단일 score
 *       BHMAX      key [field …]                # 최대 score 행, 삭제 없음
 *       BHRANGE    key min max [LIMIT…] [FILTER…] [EXCLUDE…] [field…]
 *       BHREVRANGE key max min [LIMIT…] [FILTER…] [EXCLUDE…] [field…]
 *         FILTER  = field 값이 value 인 행만 (AND)
 *         EXCLUDE = field 값이 value 인 행 제외
 *         LIMIT   = 필터 적용 후 offset/count
 * 삭제: BHDEL key score [field …]
 * field 목록: BHFIELDS key        # 스키마에 등록된 field 이름 (등록 순서)
 *
 * 타입: ENTRY_BHSET (8)
 */

#include "mredis_types.h"
#include "mredis_core.h"

#define BHSET_CHUNK 64
#define BHSET_MAX_FIELD 256

typedef struct
{
    pthread_mutex_t mutex; /* PROCESS_SHARED + ROBUST */
    uint64_t count;
    uint64_t capacity;
    uint64_t array_offset;
    uint64_t schema_offset; /* field 이름 딕셔너리 */
    uint32_t schema_bytes;
    uint32_t nschema; /* 등록된 field 수 */
} BHHeader;

typedef struct
{
    uint64_t score;
    uint64_t row_offset; /* sparse id+value blob */
    uint32_t row_bytes;
    uint32_t npairs; /* row 안 (id,value) 쌍 수 */
} BHEntry;

s_replyObject *cmd_bhset(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhget(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhmax(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhdel(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhcard(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhdrop(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhfields(MRedisHandle *h, string_t *args[], uint32_t argc);

/* create: 0=lookup, 1=upsert, 2=create only. Success holds the mutex. */
int bhset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                  int create, uint64_t *out);
void bhset_release(MRedisHandle *h, uint64_t off);
int drop_bhset(MRedisHandle *h, const void *key, uint32_t klen);


/* Inclusive rank/score interval deletion; returns removed entries/rows. */
s_replyObject *cmd_bhremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_bhremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc);
#endif /* CMD_BHSET_H */
