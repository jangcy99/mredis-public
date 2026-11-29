/*
 * cmd_del.c    범용 DEL / UNLINK 라우팅 테이블 구현
 *
 *  기존 cmd_kv.c 의 DEL 은 ENTRY_KV 만 삭제했다.
 *  이 파일은 NameEntry.type 을 먼저 읽고 해당 타입의
 *  drop 함수를 호출하는 라우팅 레이어를 추가한다.
 *
 *  UNLINK 는 Redis 호환 별칭. SHM 힙은 프로세스 공유라
 *  백그라운드 회수도 같은 heap mutex 가 필요하므로
 *  현재는 DEL 과 동일하게 동기 drop 한다.
 */

#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_kv.h"
#include "cmd_zset.h"
#include "cmd_hash.h"
#include "cmd_del.h"
#include "cmd_set.h"
#include "cmd_bset.h"
#include "cmd_cset.h"
#include "cmd_bhset.h"
#include "cmd_lset.h"
#include "cmd_lhset.h"
#include "cmd_zhset.h"
#include "cmd_chset.h"
#include "cmd_mlhset.h"

static DelRouteEntry g_del_route[64] = {
    {ENTRY_KV, "KV", drop_kv},
    {ENTRY_HASH, "HASH", drop_hash},
    {ENTRY_BSET, "BSET", drop_bset},
    {ENTRY_CSET, "CSET", drop_cset},
    {ENTRY_ZSET, "ZSET", drop_zset},
    {ENTRY_SET, "SET", drop_set},
    {ENTRY_BHSET, "BHSET", drop_bhset},
    {ENTRY_LSET, "LSET", drop_lset},
    {ENTRY_LHSET, "LHSET", drop_lhset},
    {ENTRY_ZHSET, "ZHSET", drop_zhset},
    {ENTRY_CHSET, "CHSET", drop_chset},
    {ENTRY_MLHSET, "MLHSET", drop_mlhset},
};

static size_t g_del_route_count = 12;

const DelRouteEntry *del_route_table_get(size_t *out_count)
{
    if (out_count) *out_count = g_del_route_count;
    return g_del_route;
}

int register_cmd_del(const uint32_t entry_type, const char *type_name, DelDropFn func)
{
    if (!type_name || !func || g_del_route_count >= sizeof(g_del_route) / sizeof(g_del_route[0])) return -1;
    char *copy = strdup(type_name);
    if (!copy) return -1;
    g_del_route[g_del_route_count].entry_type = entry_type;
    g_del_route[g_del_route_count].type_name = copy;
    g_del_route[g_del_route_count].drop_fn = func;
    g_del_route_count++;
    return 0;
}

static s_replyObject *del_keys(MRedisHandle *h, string_t *args[], uint32_t argc,
                               const char *usage)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, usage);

    int64_t removed = 0;

    for (uint32_t a = 1; a < argc; a++)
    {
        const void *key = args[a]->ptr;
        uint32_t klen = args[a]->len;
        if (klen == 0) continue;

        uint32_t idx = mredis_hash(key, klen) % ((MRedisHeader *)(h->base))->hash_table_size;
        BucketEntry *bk = core_get_bucket(h, idx);
        uint64_t ne_off;
        if (bucket_lock_find(h, idx, key, klen, 0, NULL, &ne_off) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "store lock failed; offline recovery required");
        uint32_t type = 0;
        if (ne_off != OFFSET_NULL) type = ((NameEntry *)OFF2PTR(h, ne_off))->type;
        pthread_mutex_unlock(&bk->mutex);

        if (ne_off == OFFSET_NULL) continue;

        DelDropFn drop_fn = NULL;
        const char *type_name = "UNKNOWN";
        for (size_t i = 0; i < g_del_route_count; i++)
        {
            if (g_del_route[i].entry_type == type)
            {
                drop_fn = g_del_route[i].drop_fn;
                type_name = g_del_route[i].type_name;
                break;
            }
        }
        if (!drop_fn)
        {
            LOG_WARN("DEL/UNLINK: '%.*s' 알 수 없는 타입 %u skip",
                     klen, (const char *)key, type);
            continue;
        }

        int rc = drop_fn(h, key, klen);
        if (rc == SHM_OK)
        {
            removed++;
            LOG_TRACE("DEL/UNLINK: '%.*s' (%s) 삭제", klen, (const char *)key, type_name);
        }
        else if (rc != SHM_ERR_NOT_FOUND)
        {
            LOG_ERR("DEL/UNLINK: '%.*s' (%s) drop 실패 rc=%d",
                    klen, (const char *)key, type_name, rc);
            return reply_error(h, rc, mredis_strerror(rc));
        }
    }

    return reply_integer(h, removed);
}

s_replyObject *cmd_del(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return del_keys(h, args, argc, "usage: DEL key [key …]");
}

s_replyObject *cmd_unlink(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return del_keys(h, args, argc, "usage: UNLINK key [key …]");
}
