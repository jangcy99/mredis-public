/*
 * cmd_fields.c  -  FIELDS / FIELDREFS / FIELDDEL / FIELDPRUNE : 타입 자동 판별
 *
 * key 의 NameEntry 타입만 bucket 잠금 하에 읽고 곧바로 푼 뒤, 타입별 구현으로
 * 위임한다. 각 타입 구현이 자기 헤더 mutex 를 잡으므로 여기서는 중첩 잠금이 없다.
 */
#include <string.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_fields.h"
#include "field_schema.h"
#include "cmd_hash.h"
#include "cmd_bhset.h"
#include "cmd_lhset.h"
#include "cmd_zhset.h"
#include "cmd_chset.h"
#include "cmd_mlhset.h"

static uint32_t key_type(MRedisHandle *h, const string_t *key)
{
    uint32_t idx = (uint32_t)(mredis_hash(key->ptr, key->len) %
                              ((MRedisHeader *)(h->base))->hash_table_size);
    uint32_t type = 0;
    uint64_t ne_off;

    if (bucket_lock_find(h, idx, key->ptr, key->len, 0, NULL, &ne_off) != SHM_OK) return UINT32_MAX;
    if (ne_off != OFFSET_NULL) type = ((NameEntry *)OFF2PTR(h, ne_off))->type;
    bucket_unlock(h, idx);
    return type;
}

static const FsAdapter *adapter_for(uint32_t type)
{
    switch (type)
    {
    case ENTRY_BHSET:
        return bhset_fs_adapter();
    case ENTRY_LHSET:
        return lhset_fs_adapter();
    case ENTRY_CHSET:
        return chset_fs_adapter();
    case ENTRY_MLHSET:
        return mlhset_fs_adapter();
    default:
        return NULL;
    }
}

s_replyObject *cmd_fields(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint32_t type;

    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: FIELDS key");
    if (args[1]->len == 0) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));

    type = key_type(h, args[1]);
    if (type == UINT32_MAX) return reply_error(h, SHM_ERR_CORRUPT, "bucket lock failed");
    switch (type)
    {
    case 0:
        return reply_array(h, 0); /* key 없음 */
    case ENTRY_HASH:
        return cmd_hkeys(h, args, argc);
    case ENTRY_ZHSET:
        return cmd_zhkeys(h, args, argc);
    case ENTRY_BHSET:
    case ENTRY_LHSET:
    case ENTRY_CHSET:
    case ENTRY_MLHSET:
        return fs_command(adapter_for(type), h, args, argc, FS_OP_LIST);
    default:
        return reply_error(h, SHM_ERR_TYPE,
                           "field 목록을 지원하지 않는 타입 "
                           "(HSET/ZHSET/BHSET/LHSET/CHSET/MLHSET 만 가능)");
    }
}

/* FIELDREFS / FIELDDEL / FIELDPRUNE 공통 */
static s_replyObject *fs_admin(MRedisHandle *h, string_t *args[], uint32_t argc,
                               int op, uint32_t min_argc, const char *usage)
{
    uint32_t type;
    const FsAdapter *a;

    if (argc < min_argc) return reply_error(h, SHM_ERR_ARGC, usage);
    if (args[1]->len == 0) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));

    type = key_type(h, args[1]);
    if (type == UINT32_MAX) return reply_error(h, SHM_ERR_CORRUPT, "bucket lock failed");
    if (type == 0) return op == FS_OP_DEL ? reply_integer(h, 0) : reply_array(h, 0);
    a = adapter_for(type);
    if (!a)
    {
        if (type == ENTRY_HASH || type == ENTRY_ZHSET) return reply_error(h, SHM_ERR_TYPE, "HSET/ZHSET 은 field 를 지우면 정보도 함께 삭제됨 (HDEL/ZHDEL 사용)");
        return reply_error(h, SHM_ERR_TYPE,
                           "field 정보를 지원하지 않는 타입 (BHSET/LHSET/CHSET/MLHSET 만 가능)");
    }
    return fs_command(a, h, args, argc, op);
}

s_replyObject *cmd_fieldrefs(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return fs_admin(h, args, argc, FS_OP_REFS, 2, "usage: FIELDREFS key");
}

s_replyObject *cmd_fielddel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return fs_admin(h, args, argc, FS_OP_DEL, 3, "usage: FIELDDEL key field [field ...]");
}

s_replyObject *cmd_fieldprune(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return fs_admin(h, args, argc, FS_OP_PRUNE, 2, "usage: FIELDPRUNE key");
}
