#ifndef CMD_CHSET_H
#define CMD_CHSET_H
/*
 * cmd_chset.h  -  CHSET: score 정렬 + 스키마(field id) + sparse value row,
 *                 저장은 청크 리스트 (CSET 방식) - BHSET 과 같은 명령 형태
 *
 *   CHHeader
 *     schema_offset → [n:u32][flen][name]…          # 키당 1회 (field_schema.h 참고)
 *     chunk_head/tail → CHChunk ⇄ CHChunk …          # 청크당 CHSET_CHUNK 개, score 오름차순
 *       e[i].row_offset → [np:u32][id:u32][vlen:u32][value…]…
 *
 *   삽입/삭제가 청크 하나 안에서 끝나므로 대량 데이터에서도 memmove 가 작다.
 *   빈 청크는 즉시 해제하고, 성긴 이웃 청크는 합친다.
 *
 * 저장: CHSET key score field value [field value …]   새 score 면 1, 기존 score 갱신이면 0
 * 조회: CHGET      key score [field …]
 *       CHMAX      key [field …]                  최대 score 행, 삭제 없음
 *       CHRANGE    key min max [LIMIT off cnt] [FILTER f v …] [EXCLUDE f v …] [field …]
 *       CHREVRANGE key max min [같은 옵션]
 * 삭제: CHDEL key score [field …]    field 생략 시 score 행 전체, 지정 시 해당 field 값만
 * 기타: CHCARD key / CHDROP key / CHFIELDS key
 * field 정보 관리: FIELDS / FIELDREFS / FIELDDEL / FIELDPRUNE (field_schema.h)
 *
 * score 는 0 이상의 10진 정수만 허용한다. field 이름은 비어 있을 수 없다.
 * 타입: ENTRY_CHSET (12)
 */
#include "mredis_types.h"
#include "mredis_core.h"

#define CHSET_CHUNK 256u
#define CHSET_MAX_FIELD 256

typedef struct
{
    uint64_t score;
    uint64_t row_offset;
    uint32_t row_bytes;
    uint32_t npairs;
} CHEntry; /* 24 bytes */

typedef struct
{
    uint64_t prev_offset;
    uint64_t next_offset;
    uint32_t count; /* 1..CHSET_CHUNK (빈 청크는 존재하지 않는다) */
    uint32_t _pad;
    CHEntry e[CHSET_CHUNK];
} CHChunk;

typedef struct
{
    pthread_mutex_t mutex; /* PROCESS_SHARED + ROBUST */
    uint64_t count;        /* 전체 score 수 */
    uint64_t chunk_head;
    uint64_t chunk_tail;
    uint64_t chunk_count;
    uint64_t schema_offset;
    uint32_t schema_bytes;
    uint32_t nschema;
} CHHeader;

s_replyObject *cmd_chset(MRedisHandle *h, string_t *args[], uint32_t argc);
/* Internal entry for JSON range wrappers; shares normal range parsing/snapshot. */
s_replyObject *chset_range_json(MRedisHandle *h, string_t *args[], uint32_t argc, int reverse);
s_replyObject *cmd_chget(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chmax(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chrevrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chdel(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chcard(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chdrop(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chfields(MRedisHandle *h, string_t *args[], uint32_t argc);

int drop_chset(MRedisHandle *h, const void *key, uint32_t klen);
/* create: 0=lookup, 1=upsert, 2=create only. Success holds the mutex. */
int chset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                  int create, uint64_t *out);
void chset_release(MRedisHandle *h, uint64_t off);


/* Inclusive rank/score interval deletion; returns removed entries/rows. */
s_replyObject *cmd_chremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_chremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc);
#endif /* CMD_CHSET_H */
