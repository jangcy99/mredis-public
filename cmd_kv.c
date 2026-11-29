/*
 * cmd_kv.c SET / GET / MGET
 *
 * 버그 수정:
 * [FIX-1] cmd_set 갱신 경로: 새 값 할당 성공 및 포인터 발행 후에 old 해제.
 * [FIX-2] KVNode / val_offset 매핑·정렬 검증 및 cmd_get OOM 응답 보강.
 */
#include <stdlib.h>
#include <string.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_kv.h"
#include "read_snapshot.h"

static inline int kv_mapped(MRedisHandle *h, uint64_t offset, size_t length)
{
    return offset != OFFSET_NULL && mredis_data_range_valid(h, offset, length);
}

static inline int kv_node_valid(MRedisHandle *h, uint64_t offset)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    return offset != OFFSET_NULL && (offset % 8) == 0 && offset >= start && kv_mapped(h, offset, sizeof(KVNode));
}


/* ── SET ─────────────────────────────────────────────────── */
s_replyObject *cmd_set(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: SET key value");
    const void *key = args[1]->ptr;
    uint32_t klen = args[1]->len;
    const void *val = args[2]->ptr;
    uint32_t vlen = args[2]->len;
    if (klen == 0) return reply_error(h, SHM_ERR_INVAL, "key 비어있음");

    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t ne_off;
    int rc = bucket_lock_find(h, idx, key, klen, 0, NULL, &ne_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    if (ne_off != OFFSET_NULL && ((NameEntry *)OFF2PTR(h, ne_off))->type != ENTRY_KV)
    {
        pthread_mutex_unlock(&bk->mutex);
        return reply_error(h, SHM_ERR_KEY_EXISTS, mredis_strerror(SHM_ERR_KEY_EXISTS));
    }
    if (ne_off != OFFSET_NULL)
    {
        /* [FIX-1] 새 값 먼저 할당, 포인터 갱신 후 old 해제 */
        NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
        uint64_t kv_off = ne->data_offset;
        if (!kv_node_valid(h, kv_off))
        {
            pthread_mutex_unlock(&bk->mutex);
            return reply_error(h, mredis_lock_failure(), mredis_strerror(SHM_ERR_CORRUPT));
        }
        uint64_t nvo = heap_alloc(h, vlen > 0 ? vlen : 1);
        if (nvo == OFFSET_NULL)
        {
            pthread_mutex_unlock(&bk->mutex);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        if (vlen > 0) memcpy(OFF2PTR(h, nvo), val, vlen);
        KVNode *kv = (KVNode *)OFF2PTR(h, kv_off);
        uint64_t old_vo = kv->val_offset;
        kv->val_offset = nvo;
        kv->val_len = vlen;
        if (old_vo != OFFSET_NULL) heap_free(h, old_vo);
        pthread_mutex_unlock(&bk->mutex);
        LOG_TRACE("SET: 갱신 '%.*s'", klen, (const char *)key);
        return reply_ok(h);
    }
    /* 새 KV 삽입 */
    uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
    uint64_t kv_off = heap_alloc(h, sizeof(KVNode));
    if (vo == OFFSET_NULL || kv_off == OFFSET_NULL)
    {
        if (vo != OFFSET_NULL) heap_free(h, vo);
        if (kv_off != OFFSET_NULL) heap_free(h, kv_off);
        pthread_mutex_unlock(&bk->mutex);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
    KVNode *kv = (KVNode *)OFF2PTR(h, kv_off);
    kv->val_offset = vo;
    kv->val_len = vlen;
    kv->pad = 0;

    uint64_t new_ne = nameentry_alloc(h, key, klen, ENTRY_KV, kv_off);
    if (new_ne == OFFSET_NULL)
    {
        heap_free(h, kv_off);
        heap_free(h, vo);
        pthread_mutex_unlock(&bk->mutex);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    bk = core_get_bucket(h, idx);
    ((NameEntry *)OFF2PTR(h, new_ne))->next_offset = bk->head_offset;
    bk->head_offset = new_ne;
    pthread_mutex_unlock(&bk->mutex);
    LOG_TRACE("SET: 삽입 '%.*s'", klen, (const char *)key);
    return reply_ok(h);
}

/* ── GET ─────────────────────────────────────────────────── */
s_replyObject *cmd_get(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: GET key");
    const void *key = args[1]->ptr;
    uint32_t klen = args[1]->len;
    if (klen == 0) return reply_error(h, SHM_ERR_INVAL, "key 비어있음");

    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t ne_off;
    int rc = bucket_lock_find(h, idx, key, klen, ENTRY_KV, NULL, &ne_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    if (ne_off == OFFSET_NULL)
    {
        pthread_mutex_unlock(&bk->mutex);
        return reply_nil(h);
    }

    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    if (!kv_node_valid(h, ne->data_offset))
    {
        pthread_mutex_unlock(&bk->mutex);
        return reply_error(h, mredis_lock_failure(), mredis_strerror(SHM_ERR_CORRUPT));
    }
    KVNode *kv = (KVNode *)OFF2PTR(h, ne->data_offset);
    if (kv->val_len > 0 && !kv_mapped(h, kv->val_offset, kv->val_len))
    {
        pthread_mutex_unlock(&bk->mutex);
        return reply_error(h, mredis_lock_failure(), mredis_strerror(SHM_ERR_CORRUPT));
    }
    const char *vp = kv->val_len > 0 ? (const char *)OFF2PTR(h, kv->val_offset) : "";
    s_replyObject *r = reply_string(h, vp, kv->val_len);
    pthread_mutex_unlock(&bk->mutex);
    return r ? r : reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
}

/* MGET takes each required bucket once, in ascending order, so duplicate keys
 * observe the same snapshot and concurrent multi-key readers cannot deadlock.
 * Copy into private memory under the locks; build output only after unlock. */
static int mget_compare_bucket(const void *left, const void *right)
{
    uint32_t a = *(const uint32_t *)left, b = *(const uint32_t *)right;
    return (a > b) - (a < b);
}

s_replyObject *cmd_mget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: MGET key [key ...]");
    uint32_t n = argc - 1, count = 0, held = 0;
    uint32_t *buckets = calloc(n, sizeof(*buckets));
    if (!buckets) return reply_error(h, SHM_ERR_NOMEM, "MGET bucket allocation failed");
    READ_SNAPSHOT(snapshot);
    s_replyObject *values = rs_array(&snapshot, n);
    int rc = SHM_OK;
    uint32_t total = core_mredis_hdr(h)->hash_table_size;
    for (uint32_t i = 0; i < n; i++)
        buckets[i] = (uint32_t)(mredis_hash(args[i + 1]->ptr, args[i + 1]->len) % total);
    qsort(buckets, n, sizeof(*buckets), mget_compare_bucket);
    for (uint32_t i = 0; i < n; i++)
    {
        if (!count || buckets[i] != buckets[count - 1]) buckets[count++] = buckets[i];
    }
    for (; held < count; held++)
    {
        rc = bucket_lock_mapped(h, buckets[held]);
        if (rc != SHM_OK) goto done;
    }
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        rc = SHM_ERR_CORRUPT;
        goto done;
    }
    for (uint32_t i = 1; i < argc; i++)
    {
        uint32_t idx = (uint32_t)(mredis_hash(args[i]->ptr, args[i]->len) % total);
        uint64_t off;
        rc = bucket_lookup_locked(h, idx, args[i]->ptr, args[i]->len, ENTRY_KV, NULL, &off);
        if (rc != SHM_OK) goto done;
        s_replyObject *value;
        if (off == OFFSET_NULL) value = rs_nil(&snapshot);
        else
        {
            if (!kv_mapped(h, off, sizeof(NameEntry)))
            {
                rc = SHM_ERR_CORRUPT;
                goto done;
            }
            NameEntry *entry = OFF2PTR(h, off);
            if (!kv_node_valid(h, entry->data_offset))
            {
                rc = SHM_ERR_CORRUPT;
                goto done;
            }
            KVNode *kv = OFF2PTR(h, entry->data_offset);
            if (kv->val_len && !kv_mapped(h, kv->val_offset, kv->val_len))
            {
                rc = SHM_ERR_CORRUPT;
                goto done;
            }
            value = rs_string(&snapshot, kv->val_len ? OFF2PTR(h, kv->val_offset) : "", kv->val_len);
        }
        if (rs_append(&snapshot, values, value) != SHM_OK)
        {
            rc = SHM_ERR_NOMEM;
            goto done;
        }
    }
done:
    while (held) bucket_unlock(h, buckets[--held]);
    free(buckets);
    if (rc != SHM_OK) return reply_error(h, rc, rc == SHM_ERR_NOMEM ? "MGET snapshot allocation failed" : "MGET store lock or data validation failed");
    return rs_finish(h, &snapshot, values);
}

/* ── ENTRY_KV drop ──────────────────────────────────────────
 * bucket 을 lock 한 상태에서 NameEntry 를 bucket chain 에서
 * 제거하고 KVNode + value 를 힙에서 해제한다.
 * ─────────────────────────────────────────────────────────── */
int drop_kv(MRedisHandle *h, const void *key, uint32_t klen)
{
    if (klen == 0) return SHM_ERR_NOT_FOUND;
    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_KV, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        pthread_mutex_unlock(&bk->mutex);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t kv_off = ne->data_offset;
    if (!kv_node_valid(h, kv_off))
    {
        pthread_mutex_unlock(&bk->mutex);
        return mredis_lock_failure();
    }
    KVNode *kv = (KVNode *)OFF2PTR(h, kv_off);
    uint64_t val_off = kv->val_offset;

    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;

    if (val_off != OFFSET_NULL) heap_free(h, val_off);
    heap_free(h, kv_off);
    nameentry_free(h, ne_off);
    pthread_mutex_unlock(&bk->mutex);

    LOG_TRACE("DEL(KV): '%.*s'", klen, (const char *)key);
    return SHM_OK;
}
