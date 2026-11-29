#ifndef CMD_LSET_H
#define CMD_LSET_H
/*
 * cmd_lset.h  —  Lexicographic Sorted Set (LSET)
 *
 * BSET 와 동일한 단일 정렬 배열 + PROCESS_SHARED robust mutex 구조.
 * score 가 uint64_t 가 아니라 힙에 저장된 바이트열(문자열)이며,
 * memcmp 기반 사전식(lexicographic) 오름차순으로 정렬된다.
 *
 *  ┌─────────────────────────────────────────────────────────────┐
 *  │  LSetHeader (SHM 힙)                                        │
 *  │    └─ array_offset → LSetEntry[] (score 문자열 오름차순)    │
 *  │         ├─ score_offset / score_len  → 정렬 키 (힙)         │
 *  │         └─ val_offset   / vlen       → 값 (힙)              │
 *  │                                                             │
 *  │  삽입 Fast-Path:                                            │
 *  │    score > arr[count-1].score (memcmp) → 끝에 O(1) 추가     │
 *  │                                                             │
 *  │  커맨드                                                     │
 *  │  ─────────────────────────────────────────────────────────  │
 *  │  LSET          key score value [score value …] → INT 신규수 │
 *  │  LGET          key score                       → STR|NIL    │
 *  │  LDEL          key score [score …]             → INT 삭재수 │
 *  │  LRANGE        key start stop                  → ARRAY      │
 *  │  LRANGEBYLEX   key min max [LIMIT …]           → ARRAY      │
 *  │  LREVRANGEBYLEX key max min [LIMIT …]          → ARRAY      │
 *  │  LCARD         key                             → INTEGER    │
 *  │  LRANK         key score                       → INT|NIL    │
 *  │  LCOUNT        key min max                     → INTEGER    │
 *  │  LPOPMIN       key [count]                     → ARRAY      │
 *  │  LPOPMAX       key [count]                     → ARRAY      │
 *  │  LDROP         key                             → STATUS OK  │
 *  └─────────────────────────────────────────────────────────────┘
 *
 *  min/max 경계 (선택, Redis ZRANGEBYLEX 스타일):
 *    인자 앞에 '[' inclusive, '(' exclusive. 없으면 inclusive.
 *    빈 문자열 score 허용.
 */

#include "mredis_types.h"
#include "mredis_core.h"

#define LSET_CHUNK 1024u

typedef struct
{
    uint64_t score_offset; /* 정렬 키 바이트열 (힙) */
    uint32_t score_len;
    uint32_t _pad0;
    uint64_t val_offset; /* 값 바이트열 (힙) */
    uint32_t vlen;
    uint32_t _pad1;
} LSetEntry; /* 32 bytes, 8-byte aligned */

typedef struct
{
    uint64_t array_offset;
    uint64_t count;
    uint64_t capacity;
    pthread_mutex_t mutex; /* PROCESS_SHARED + ROBUST */
} LSetHeader;

s_replyObject *cmd_lset(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lget(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_ldel(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lrevrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lcard(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lrank(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lcount(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lpopmin(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_lpopmax(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_ldrop(MRedisHandle *h, string_t *args[], uint32_t argc);

LSetHeader *core_lset_get(MRedisHandle *h, const void *key, uint32_t klen);
int drop_lset(MRedisHandle *h, const void *key, uint32_t klen);

/* Acquires bucket -> body, then releases bucket; release exactly once. */
int lset_acquire(MRedisHandle *h, const void *key, uint32_t len, int create, uint64_t *out);
void lset_release(MRedisHandle *h, uint64_t off);

#endif /* CMD_LSET_H */
