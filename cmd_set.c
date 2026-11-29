/*
 * cmd_set.c Redis Set 구현 (SADD, SREM, SISMEMBER, SCARD, SMEMBERS, SPOP, SRANDMEMBER,
 * SUNION, SINTER, SDIFF, drop_set)
 *
 * 락 규칙:
 * - 단일 키: bucket_lock -> mredis_resync_mapping -> SetHeader.mutex -> bucket_unlock
 * - 다중 키(SUNION/SINTER/SDIFF): 고유 버킷 오름차순 잠금 -> mredis_resync_mapping ->
 *   고유 SetHeader 오프셋 오름차순 잠금 -> 버킷 전체 해제 (자가/AB-BA 데드락 차단)
 * - EOWNERDEAD 및 매핑 재동기화 실패는 Fail-Closed (mredis_lock_failure)
 */
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <time.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_set.h"

static inline SetHeader *set_hdr(MRedisHandle *h, uint64_t off)
{
    return (SetHeader *)OFF2PTR(h, off);
}

static inline uint64_t set_alloc_size(void)
{
    return sizeof(SetHeader);
}

static int set_lock(MRedisHandle *h, uint64_t off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (off == OFFSET_NULL || off % 8 || off < start ||
        off > mapped || sizeof(SetHeader) > mapped - off) return mredis_lock_failure();
    SetHeader *sh = set_hdr(h, off);
    int rc = pthread_mutex_lock(&sh->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&sh->mutex);
        return mredis_lock_failure();
    }
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&set_hdr(h, off)->mutex);
        return mredis_lock_failure();
    }
    sh = set_hdr(h, off);
    if (!sh->n_buckets || sh->n_buckets > SET_BUCKETS)
    {
        pthread_mutex_unlock(&sh->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

/* Validate a bucket before walking or modifying it. The checkpoint detects
 * cycles even if the persisted member count is itself damaged. */
static int set_check_chain(MRedisHandle *h, const SetHeader *sh, uint32_t b, uint64_t *total)
{
    uint64_t cur = sh->buckets[b];
    uint64_t checkpoint = cur, stride = 1, steps = 0;
    while (cur != OFFSET_NULL)
    {
        if (cur % 8 || !mredis_data_range_valid(h, cur, sizeof(SetEntry))) return SHM_ERR_CORRUPT;
        const SetEntry *entry = OFF2PTR(h, cur);
        if (!entry->member_len || entry->member_offset % 8 ||
            !mredis_data_range_valid(h, entry->member_offset, entry->member_len)) return SHM_ERR_CORRUPT;
        if (++*total > sh->member_count) return SHM_ERR_CORRUPT;
        if (mredis_field_hash(OFF2PTR(h, entry->member_offset), entry->member_len, sh->n_buckets) != b) return SHM_ERR_CORRUPT;
        cur = entry->next_offset;
        if (cur == checkpoint) return SHM_ERR_CORRUPT;
        if (++steps == stride)
        {
            checkpoint = cur;
            stride *= 2;
            steps = 0;
        }
    }
    return SHM_OK;
}

static int set_check_members(MRedisHandle *h, const SetHeader *sh, string_t **members, uint32_t n)
{
    uint64_t total = 0;
    if (members)
    {
        uint8_t checked[SET_BUCKETS] = {0};
        for (uint32_t i = 0; i < n; i++)
        {
            uint32_t b = mredis_field_hash(members[i]->ptr, members[i]->len, sh->n_buckets);
            if (!checked[b] && set_check_chain(h, sh, b, &total) != SHM_OK) return SHM_ERR_CORRUPT;
            checked[b] = 1;
        }
        return SHM_OK;
    }
    for (uint32_t b = 0; b < sh->n_buckets; b++)
        if (set_check_chain(h, sh, b, &total) != SHM_OK) return SHM_ERR_CORRUPT;
    return total == sh->member_count ? SHM_OK : SHM_ERR_CORRUPT;
}

static void set_unlock(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&set_hdr(h, off)->mutex);
}

static uint64_t setheader_new(MRedisHandle *h, int *err_out)
{
    uint64_t off = heap_alloc(h, set_alloc_size());
    if (off == OFFSET_NULL)
    {
        if (err_out) *err_out = SHM_ERR_NOMEM;
        return OFFSET_NULL;
    }

    SetHeader *sh = set_hdr(h, off);
    memset(sh, 0, sizeof(SetHeader));
    sh->member_count = 0;
    sh->n_buckets = SET_BUCKETS;
    sh->data_offset = OFFSET_NULL;
    for (uint32_t i = 0; i < SET_BUCKETS; i++) sh->buckets[i] = OFFSET_NULL;

    pthread_mutexattr_t ma;
    int rc = pthread_mutexattr_init(&ma);
    if (rc == 0)
    {
        rc = pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
        if (rc == 0) rc = pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
        if (rc == 0) rc = pthread_mutex_init(&sh->mutex, &ma);
        pthread_mutexattr_destroy(&ma);
    }
    if (rc != 0)
    {
        heap_free(h, off);
        if (err_out) *err_out = SHM_ERR;
        return OFFSET_NULL;
    }

    if (err_out) *err_out = SHM_OK;
    return off;
}

/* 버킷 락 보유 중 SetHeader.mutex 획득 후 버킷 언락 (동시 DEL/drop_set UAF 차단) */
static int set_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                       int create, uint64_t *out_off)
{
    *out_off = OFFSET_NULL;
    if (!klen) return create ? SHM_ERR_INVAL : SHM_ERR_NOT_FOUND;

    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    uint64_t ne_off = OFFSET_NULL, sh_off = OFFSET_NULL;
    int created = 0;
    int rc = bucket_lock_find(h, idx, key, klen, 0, NULL, &ne_off);
    if (rc != SHM_OK) return rc;
    if (ne_off != OFFSET_NULL)
    {
        NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
        if (ne->type != ENTRY_SET)
        {
            rc = create ? SHM_ERR_KEY_EXISTS : SHM_ERR_NOT_FOUND;
            goto done;
        }
        sh_off = ne->data_offset;
    }
    else
    {
        if (!create)
        {
            rc = SHM_ERR_NOT_FOUND;
            goto done;
        }
        sh_off = setheader_new(h, &rc);
        if (sh_off == OFFSET_NULL) goto done;

        ne_off = nameentry_alloc(h, key, klen, ENTRY_SET, sh_off);
        if (ne_off == OFFSET_NULL)
        {
            pthread_mutex_destroy(&set_hdr(h, sh_off)->mutex);
            heap_free(h, sh_off);
            rc = SHM_ERR_NOMEM;
            goto done;
        }
        created = 1;
    }

    rc = set_lock(h, sh_off);
    if (rc != SHM_OK)
    {
        if (created)
        {
            nameentry_free(h, ne_off);
            pthread_mutex_destroy(&set_hdr(h, sh_off)->mutex);
            heap_free(h, sh_off);
        }
        goto done;
    }

    if (created)
    {
        BucketEntry *bk = core_get_bucket(h, idx);
        ((NameEntry *)OFF2PTR(h, ne_off))->next_offset = bk->head_offset;
        bk->head_offset = ne_off;
    }
    *out_off = sh_off;
done:
    bucket_unlock(h, idx);
    return rc;
}

/* ============================================================
 * SADD
 * ============================================================ */
s_replyObject *cmd_sadd(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "ERR syntax");

    uint64_t sh_off;
    int rc = set_acquire(h, args[1]->ptr, args[1]->len, 1, &sh_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    if (set_check_members(h, set_hdr(h, sh_off), args + 2, argc - 2) != SHM_OK)
    {
        set_unlock(h, sh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid set chain");
    }

    int64_t added = 0;
    for (uint32_t i = 2; i < argc; i++)
    {
        const void *member = args[i]->ptr;
        uint32_t mlen = args[i]->len;
        if (mlen == 0) continue;

        SetHeader *sh = set_hdr(h, sh_off);
        uint32_t bi = mredis_field_hash(member, mlen, sh->n_buckets);
        uint64_t cur = sh->buckets[bi];
        int exists = 0;

        while (cur != OFFSET_NULL)
        {
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            if (se->member_len == mlen && memcmp(OFF2PTR(h, se->member_offset), member, mlen) == 0)
            {
                exists = 1;
                break;
            }
            cur = se->next_offset;
        }

        if (!exists)
        {
            if (sh->member_count == UINT32_MAX)
            {
                set_unlock(h, sh_off);
                return reply_error(h, SHM_ERR_NOMEM, "set is full");
            }
            uint64_t moff = heap_alloc(h, mlen);
            uint64_t soff = heap_alloc(h, sizeof(SetEntry));
            if (moff == OFFSET_NULL || soff == OFFSET_NULL)
            {
                if (moff != OFFSET_NULL) heap_free(h, moff);
                if (soff != OFFSET_NULL) heap_free(h, soff);
                set_unlock(h, sh_off);
                return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
            }
            memcpy(OFF2PTR(h, moff), member, mlen);
            sh = set_hdr(h, sh_off);
            SetEntry *se = (SetEntry *)OFF2PTR(h, soff);
            se->member_offset = moff;
            se->member_len = mlen;
            se->pad = 0;
            se->next_offset = sh->buckets[bi];
            sh->buckets[bi] = soff;
            sh->member_count++;
            added++;
        }
    }
    set_unlock(h, sh_off);
    return reply_integer(h, added);
}

/* ============================================================
 * SREM
 * ============================================================ */
s_replyObject *cmd_srem(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "ERR syntax");

    uint64_t sh_off;
    int rc = set_acquire(h, args[1]->ptr, args[1]->len, 0, &sh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    if (set_check_members(h, set_hdr(h, sh_off), args + 2, argc - 2) != SHM_OK)
    {
        set_unlock(h, sh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid set chain");
    }

    int64_t removed = 0;
    for (uint32_t i = 2; i < argc; i++)
    {
        const void *member = args[i]->ptr;
        uint32_t mlen = args[i]->len;

        SetHeader *sh = set_hdr(h, sh_off);
        uint32_t bi = mredis_field_hash(member, mlen, sh->n_buckets);
        uint64_t cur = sh->buckets[bi];
        uint64_t prev = OFFSET_NULL;

        while (cur != OFFSET_NULL)
        {
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            if (se->member_len == mlen && memcmp(OFF2PTR(h, se->member_offset), member, mlen) == 0)
            {
                uint64_t next = se->next_offset;
                uint64_t moff = se->member_offset;
                if (prev == OFFSET_NULL) sh->buckets[bi] = next;
                else ((SetEntry *)OFF2PTR(h, prev))->next_offset = next;
                heap_free(h, moff);
                heap_free(h, cur);
                set_hdr(h, sh_off)->member_count--;
                removed++;
                break;
            }
            prev = cur;
            cur = se->next_offset;
        }
    }
    set_unlock(h, sh_off);
    return reply_integer(h, removed);
}

/* ============================================================
 * SISMEMBER / SCARD / SMEMBERS
 * ============================================================ */
s_replyObject *cmd_sismember(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "ERR syntax");

    uint64_t sh_off;
    int rc = set_acquire(h, args[1]->ptr, args[1]->len, 0, &sh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    if (set_check_members(h, set_hdr(h, sh_off), args + 2, 1) != SHM_OK)
    {
        set_unlock(h, sh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid set chain");
    }

    SetHeader *sh = set_hdr(h, sh_off);
    uint32_t bi = mredis_field_hash(args[2]->ptr, args[2]->len, sh->n_buckets);
    uint64_t cur = sh->buckets[bi];
    int found = 0;
    while (cur != OFFSET_NULL)
    {
        SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
        if (se->member_len == args[2]->len && memcmp(OFF2PTR(h, se->member_offset), args[2]->ptr, se->member_len) == 0)
        {
            found = 1;
            break;
        }
        cur = se->next_offset;
    }
    set_unlock(h, sh_off);
    return reply_integer(h, found);
}

s_replyObject *cmd_scard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "ERR syntax");

    uint64_t sh_off;
    int rc = set_acquire(h, args[1]->ptr, args[1]->len, 0, &sh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint32_t count = set_hdr(h, sh_off)->member_count;
    set_unlock(h, sh_off);
    return reply_integer(h, (int64_t)count);
}

s_replyObject *cmd_smembers(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "ERR syntax");

    uint64_t sh_off;
    int rc = set_acquire(h, args[1]->ptr, args[1]->len, 0, &sh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    if (set_check_members(h, set_hdr(h, sh_off), NULL, 0) != SHM_OK)
    {
        set_unlock(h, sh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid set chain");
    }

    SetHeader *sh = set_hdr(h, sh_off);
    s_replyObject *arr = reply_array(h, sh->member_count);
    if (!arr)
    {
        set_unlock(h, sh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    for (uint32_t b = 0; b < sh->n_buckets; b++)
    {
        uint64_t cur = sh->buckets[b];
        while (cur != OFFSET_NULL)
        {
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            s_replyObject *item = reply_string(h, (const char *)OFF2PTR(h, se->member_offset), se->member_len);
            if (!item || reply_array_append(arr, item) != SHM_OK)
            {
                reply_free(item);
                reply_free(arr);
                set_unlock(h, sh_off);
                return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
            }
            cur = se->next_offset;
        }
    }
    set_unlock(h, sh_off);
    return arr;
}

/* ============================================================
 * SPOP / SRANDMEMBER
 * ============================================================ */
s_replyObject *cmd_spop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "ERR syntax");

    uint64_t sh_off;
    int rc = set_acquire(h, args[1]->ptr, args[1]->len, 0, &sh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    SetHeader *sh = set_hdr(h, sh_off);
    s_replyObject *reply = NULL;
    for (uint32_t b = 0; b < sh->n_buckets; b++)
    {
        uint64_t cur = sh->buckets[b];
        if (cur != OFFSET_NULL)
        {
            uint64_t seen = 0;
            if (set_check_chain(h, sh, b, &seen) != SHM_OK)
            {
                set_unlock(h, sh_off);
                return reply_error(h, SHM_ERR_CORRUPT, "invalid set chain");
            }
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            reply = reply_string(h, (const char *)OFF2PTR(h, se->member_offset), se->member_len);
            if (!reply)
            {
                set_unlock(h, sh_off);
                return reply_error(h, SHM_ERR_NOMEM, "set reply allocation failed");
            }
            uint64_t moff = se->member_offset;
            sh->buckets[b] = se->next_offset;
            heap_free(h, moff);
            heap_free(h, cur);
            set_hdr(h, sh_off)->member_count--;
            break;
        }
    }
    int inconsistent = !reply && sh->member_count;
    set_unlock(h, sh_off);
    if (inconsistent) return reply_error(h, SHM_ERR_CORRUPT, "invalid set count");
    return reply ? reply : reply_nil(h);
}

s_replyObject *cmd_srandmember(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "ERR syntax");

    uint64_t sh_off;
    int rc = set_acquire(h, args[1]->ptr, args[1]->len, 0, &sh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    SetHeader *sh = set_hdr(h, sh_off);
    s_replyObject *reply = NULL;
    for (uint32_t b = 0; b < sh->n_buckets; b++)
    {
        uint64_t cur = sh->buckets[b];
        if (cur != OFFSET_NULL)
        {
            uint64_t seen = 0;
            if (set_check_chain(h, sh, b, &seen) != SHM_OK)
            {
                set_unlock(h, sh_off);
                return reply_error(h, SHM_ERR_CORRUPT, "invalid set chain");
            }
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            reply = reply_string(h, (const char *)OFF2PTR(h, se->member_offset), se->member_len);
            if (!reply)
            {
                set_unlock(h, sh_off);
                return reply_error(h, SHM_ERR_NOMEM, "set reply allocation failed");
            }
            break;
        }
    }
    int inconsistent = !reply && sh->member_count;
    set_unlock(h, sh_off);
    if (inconsistent) return reply_error(h, SHM_ERR_CORRUPT, "invalid set count");
    return reply ? reply : reply_nil(h);
}

/* ============================================================
 * DROP_SET (버킷 보유 중 헤더 락 확보 -> 동시 커맨드 UAF 차단)
 * ============================================================ */
int drop_set(MRedisHandle *h, const void *key, uint32_t klen)
{
    if (!klen) return SHM_ERR_NOT_FOUND;
    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_SET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }

    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t sh_off = ne->data_offset;
    if (set_lock(h, sh_off) != SHM_OK)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }

    if (set_check_members(h, set_hdr(h, sh_off), NULL, 0) != SHM_OK)
    {
        set_unlock(h, sh_off);
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }

    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    SetHeader *sh = set_hdr(h, sh_off);
    for (uint32_t b = 0; b < sh->n_buckets; b++)
    {
        uint64_t cur = sh->buckets[b];
        while (cur != OFFSET_NULL)
        {
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            uint64_t next = se->next_offset;
            uint64_t moff = se->member_offset;
            heap_free(h, moff);
            heap_free(h, cur);
            cur = next;
        }
    }
    set_unlock(h, sh_off);
    pthread_mutex_destroy(&set_hdr(h, sh_off)->mutex);
    heap_free(h, sh_off);
    return SHM_OK;
}

/* ============================================================
 * SUNION / SINTER / SDIFF (다중 키 오름차순 잠금 - 데드락 차단)
 * ============================================================ */
static int set_cmp_u32(const void *a, const void *b)
{
    uint32_t x = *(const uint32_t *)a;
    uint32_t y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}

static int set_cmp_u64(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

typedef struct
{
    uint64_t *key_offs;
    uint64_t *locked_offs;
    uint32_t nkeys;
    uint32_t nlocked;
} SetMultiLock;

static void set_release_multi(MRedisHandle *h, SetMultiLock *ml)
{
    if (!ml) return;
    while (ml->nlocked) set_unlock(h, ml->locked_offs[--ml->nlocked]);
    free(ml->locked_offs);
    free(ml->key_offs);
    ml->locked_offs = NULL;
    ml->key_offs = NULL;
    ml->nkeys = 0;
}

/* 고유 버킷을 오름차순으로 일괄 잠근 뒤 고유 SetHeader 오프셋을 오름차순으로 잠근다. */
static int set_acquire_multi(MRedisHandle *h, string_t *args[], uint32_t nkeys, SetMultiLock *ml)
{
    memset(ml, 0, sizeof(*ml));
    ml->nkeys = nkeys;
    ml->key_offs = (uint64_t *)malloc(sizeof(uint64_t) * nkeys);
    ml->locked_offs = (uint64_t *)malloc(sizeof(uint64_t) * nkeys);
    uint32_t *buckets = (uint32_t *)malloc(sizeof(uint32_t) * nkeys);
    if (!ml->key_offs || !ml->locked_offs || !buckets)
    {
        free(buckets);
        set_release_multi(h, ml);
        return SHM_ERR_NOMEM;
    }

    uint32_t table_size = core_mredis_hdr(h)->hash_table_size;
    uint32_t nb = 0;
    for (uint32_t i = 0; i < nkeys; i++)
    {
        ml->key_offs[i] = OFFSET_NULL;
        if (args[i]->len) buckets[nb++] = (uint32_t)(mredis_hash(args[i]->ptr, args[i]->len) % table_size);
    }
    if (nb > 1) qsort(buckets, nb, sizeof(uint32_t), set_cmp_u32);
    uint32_t uniq_b = 0;
    for (uint32_t i = 0; i < nb; i++)
        if (!uniq_b || buckets[i] != buckets[uniq_b - 1]) buckets[uniq_b++] = buckets[i];

    int rc = SHM_OK;
    uint32_t held_b = 0;
    for (; held_b < uniq_b; held_b++)
    {
        rc = bucket_lock_mapped(h, buckets[held_b]);
        if (rc != SHM_OK) goto unlock_buckets;
    }
    rc = mredis_resync_mapping(h);
    if (rc != SHM_OK) goto unlock_buckets;

    uint32_t found_n = 0;
    for (uint32_t i = 0; i < nkeys; i++)
    {
        if (!args[i]->len) continue;
        uint32_t idx = (uint32_t)(mredis_hash(args[i]->ptr, args[i]->len) % table_size);
        uint64_t ne_off;
        rc = bucket_lookup_locked(h, idx, args[i]->ptr, args[i]->len, ENTRY_SET, NULL, &ne_off);
        if (rc != SHM_OK) goto unlock_buckets;
        if (ne_off != OFFSET_NULL)
        {
            uint64_t off = ((NameEntry *)OFF2PTR(h, ne_off))->data_offset;
            ml->key_offs[i] = off;
            ml->locked_offs[found_n++] = off;
        }
    }

    if (found_n > 1) qsort(ml->locked_offs, found_n, sizeof(uint64_t), set_cmp_u64);
    uint32_t uniq_h = 0;
    for (uint32_t i = 0; i < found_n; i++)
        if (!uniq_h || ml->locked_offs[i] != ml->locked_offs[uniq_h - 1]) ml->locked_offs[uniq_h++] = ml->locked_offs[i];

    for (uint32_t i = 0; i < uniq_h; i++)
    {
        rc = set_lock(h, ml->locked_offs[i]);
        if (rc != SHM_OK) break;
        ml->nlocked++;
    }

unlock_buckets:
    while (held_b) bucket_unlock(h, buckets[--held_b]);
    free(buckets);
    for (uint32_t i = 0; rc == SHM_OK && i < ml->nlocked; i++)
        rc = set_check_members(h, set_hdr(h, ml->locked_offs[i]), NULL, 0);
    if (rc != SHM_OK) set_release_multi(h, ml);
    return rc;
}

static int set_has_member(MRedisHandle *h, SetHeader *sh, const void *ptr, uint32_t len)
{
    if (!sh) return 0;
    uint32_t bi = mredis_field_hash(ptr, len, sh->n_buckets);
    uint64_t cur = sh->buckets[bi];
    while (cur != OFFSET_NULL)
    {
        SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
        if (se->member_len == len && memcmp(OFF2PTR(h, se->member_offset), ptr, len) == 0) return 1;
        cur = se->next_offset;
    }
    return 0;
}

/* SUNION key [key ...] */
s_replyObject *cmd_sunion(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: SUNION key [key ...]");

    SetMultiLock ml;
    int rc = set_acquire_multi(h, &args[1], argc - 1, &ml);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    s_replyObject *result_arr = reply_array(h, 0);
    if (!result_arr)
    {
        set_release_multi(h, &ml);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    for (uint32_t i = 0; i < ml.nkeys; i++)
    {
        if (ml.key_offs[i] == OFFSET_NULL) continue;
        SetHeader *sh = set_hdr(h, ml.key_offs[i]);

        for (uint32_t b = 0; b < sh->n_buckets; b++)
        {
            uint64_t cur = sh->buckets[b];
            while (cur != OFFSET_NULL)
            {
                SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
                void *m_ptr = OFF2PTR(h, se->member_offset);

                int duplicate = 0;
                for (size_t r = 0; r < result_arr->elements; r++)
                {
                    s_replyObject *item = result_arr->element[r];
                    if (item->len == se->member_len && memcmp(item->ptr, m_ptr, item->len) == 0)
                    {
                        duplicate = 1;
                        break;
                    }
                }
                if (!duplicate)
                {
                    s_replyObject *elem = reply_string(h, (const char *)m_ptr, se->member_len);
                    if (!elem || reply_array_append(result_arr, elem) != SHM_OK)
                    {
                        reply_free(elem);
                        reply_free(result_arr);
                        set_release_multi(h, &ml);
                        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
                    }
                }
                cur = se->next_offset;
            }
        }
    }
    set_release_multi(h, &ml);
    return result_arr;
}

/* SINTER key [key ...] */
s_replyObject *cmd_sinter(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: SINTER key [key ...]");

    SetMultiLock ml;
    int rc = set_acquire_multi(h, &args[1], argc - 1, &ml);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    s_replyObject *result_arr = reply_array(h, 0);
    if (!result_arr)
    {
        set_release_multi(h, &ml);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    for (uint32_t i = 0; i < ml.nkeys; i++)
    {
        if (ml.key_offs[i] == OFFSET_NULL)
        {
            set_release_multi(h, &ml);
            return result_arr;
        }
    }

    SetHeader *first_sh = set_hdr(h, ml.key_offs[0]);
    for (uint32_t b = 0; b < first_sh->n_buckets; b++)
    {
        uint64_t cur = first_sh->buckets[b];
        while (cur != OFFSET_NULL)
        {
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            void *m_ptr = OFF2PTR(h, se->member_offset);

            int in_all = 1;
            for (uint32_t i = 1; i < ml.nkeys; i++)
            {
                if (!set_has_member(h, set_hdr(h, ml.key_offs[i]), m_ptr, se->member_len))
                {
                    in_all = 0;
                    break;
                }
            }
            if (in_all)
            {
                s_replyObject *elem = reply_string(h, (const char *)m_ptr, se->member_len);
                if (!elem || reply_array_append(result_arr, elem) != SHM_OK)
                {
                    reply_free(elem);
                    reply_free(result_arr);
                    set_release_multi(h, &ml);
                    return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
                }
            }
            cur = se->next_offset;
        }
    }

    set_release_multi(h, &ml);
    return result_arr;
}

/* SDIFF key [key ...] */
s_replyObject *cmd_sdiff(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: SDIFF key [key ...]");

    SetMultiLock ml;
    int rc = set_acquire_multi(h, &args[1], argc - 1, &ml);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    s_replyObject *result_arr = reply_array(h, 0);
    if (!result_arr)
    {
        set_release_multi(h, &ml);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    if (ml.key_offs[0] == OFFSET_NULL)
    {
        set_release_multi(h, &ml);
        return result_arr;
    }

    SetHeader *first_sh = set_hdr(h, ml.key_offs[0]);
    for (uint32_t b = 0; b < first_sh->n_buckets; b++)
    {
        uint64_t cur = first_sh->buckets[b];
        while (cur != OFFSET_NULL)
        {
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            void *m_ptr = OFF2PTR(h, se->member_offset);

            int in_any = 0;
            for (uint32_t i = 1; i < ml.nkeys; i++)
            {
                if (ml.key_offs[i] != OFFSET_NULL && set_has_member(h, set_hdr(h, ml.key_offs[i]), m_ptr, se->member_len))
                {
                    in_any = 1;
                    break;
                }
            }
            if (!in_any)
            {
                s_replyObject *elem = reply_string(h, (const char *)m_ptr, se->member_len);
                if (!elem || reply_array_append(result_arr, elem) != SHM_OK)
                {
                    reply_free(elem);
                    reply_free(result_arr);
                    set_release_multi(h, &ml);
                    return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
                }
            }
            cur = se->next_offset;
        }
    }

    set_release_multi(h, &ml);
    return result_arr;
}
