#ifndef CMD_ZHSET_H
#define CMD_ZHSET_H
/*
 * cmd_zhset.h  -  ZHSET: score 정렬 + field/value (ZSET 의 field 에 value 부착)
 *
 * 모델
 *   key 하나 = field 집합. 각 field 는 유일하며 (score, value) 를 가진다.
 *   순서는 (score 오름차순, field 바이트 사전순) — ZSET 과 동일.
 *
 * 자료구조 (모두 SHM 힙 offset 으로 연결)
 *   ZHHeader
 *     ├ skip list : head_offset → ZHNode … (score 순, 레벨별 forward[])
 *     └ hash index: bucket_offset → uint64_t[n_buckets] (field → ZHNode)
 *   ZHNode  = 고정 헤더 + forward[level_count]   (레벨 수만큼만 할당)
 *   data blob = [field bytes][value bytes]       (노드당 1블록)
 *
 *   field 조회 O(1) (해시), score 순 삽입/삭제 O(log n) (skip list).
 *   rank / 인덱스 range 는 ZSET 과 같이 선형 순회 O(n).
 *
 * 커맨드
 *   ZHSET    key score field value [field value …]   새 field 수 반환
 *   ZHGET    key field                               [score, value] | nil
 *   ZHSCORE  key field                               score | nil
 *   ZHINCRBY key delta field                         새 score (field 없으면 value="" 로 생성)
 *   ZHDEL    key field [field …]                     삭제 수
 *   ZHCARD   key
 *   ZHRANK / ZHREVRANK key field
 *   ZHRANGE / ZHREVRANGE key start stop              [field score value …]
 *   ZHRANGEBYSCORE key min max [REV] [LIMIT off cnt] [field score value …]
 *                                                    min/max: "(" 접두사 = 제외, -inf/+inf 허용
 *   ZHCOUNT  key min max
 *   ZHGETALL key                                     [field score value …]
 *   ZHKEYS / ZHVALS key
 *   ZHPOPMIN / ZHPOPMAX key [count]                  [field score value …]
 *   ZHDROP   key
 *
 * 타입: ENTRY_ZHSET (11)
 */
#include "mredis_types.h"
#include "mredis_core.h"
#include "skiplist.h"

#define ZHSET_INIT_BUCKETS 16u /* 2 의 거듭제곱 */
#define ZHSET_MAX_BUCKETS (1u << 30)
#define ZHSET_LOAD_FACTOR 2u /* length > n_buckets * 2 이면 2배 rehash */

typedef struct
{
    pthread_mutex_t mutex; /* PROCESS_SHARED + ROBUST, 이 key 의 모든 구조 보호 */
    uint64_t head_offset;  /* sentinel ZHNode (level = SL_MAX_LEVEL) */
    uint64_t tail_offset;  /* 마지막 노드, 비어 있으면 OFFSET_NULL */
    uint64_t length;
    uint64_t bucket_offset; /* uint64_t[n_buckets]: hash chain head */
    uint32_t n_buckets;
    uint32_t cur_level;
} ZHHeader;

typedef struct
{
    double score;
    uint64_t backward_offset; /* 첫 노드는 OFFSET_NULL (sentinel 을 가리키지 않음) */
    uint64_t hnext_offset;    /* field hash chain */
    uint64_t data_offset;     /* [field][value] */
    uint32_t field_len;
    uint32_t val_len;
    uint32_t hash; /* field hash (rehash 시 재계산 회피) */
    uint32_t level_count;
    uint64_t forward[]; /* level_count 개 */
} ZHNode;

s_replyObject *cmd_zhset(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhget(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhscore(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhincrby(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhdel(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhcard(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhrank(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhrevrank(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhcount(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhgetall(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhkeys(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhvals(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhpopmin(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhpopmax(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhdrop(MRedisHandle *h, string_t *args[], uint32_t argc);

int drop_zhset(MRedisHandle *h, const void *key, uint32_t klen);


/* Inclusive rank/score interval deletion; returns removed entries/rows. */
s_replyObject *cmd_zhremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_zhremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc);
#endif /* CMD_ZHSET_H */
