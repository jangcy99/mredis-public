#include "read_snapshot.h"
/*
 * cmd_lset.c  —  Lexicographic Sorted Set (LSET)
 *
 * BSET 와 동일 전략:
 *  1) PROCESS_SHARED + ROBUST mutex (배타)
 *  2) 시계열/사전순 증가 Append Fast-Path (memcmp)
 *  3) 스냅샷 후 탐색 (array_offset / count 지역 복사)
 *
 * score 비교: memcmp (짧은 쪽이 접두사이면 짧은 쪽이 작음)
 */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <strings.h>
#include <stdint.h>
#include <stddef.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "mredis_command.h"
#include "container_lock_hooks.h"
#include "cmd_lset.h"

/* ============================================================
 *  §1  mutex 헬퍼 (오프셋 기반 — grow/remap 안전)
 * ============================================================ */
static inline LSetHeader *ls_hdr(MRedisHandle *h, uint64_t off)
{
    return (LSetHeader *)OFF2PTR(h, off);
}

static inline int ls_mutex_init_off(MRedisHandle *h, uint64_t off)
{
    LSetHeader *lh = ls_hdr(h, off);
    pthread_mutexattr_t a;
    if (pthread_mutexattr_init(&a) != 0) return SHM_ERR;
    int rc = pthread_mutexattr_setpshared(&a, PTHREAD_PROCESS_SHARED);
    if (rc == 0) rc = pthread_mutexattr_setrobust(&a, PTHREAD_MUTEX_ROBUST);
    if (rc == 0) rc = pthread_mutex_init(&lh->mutex, &a);
    pthread_mutexattr_destroy(&a);
    return rc == 0 ? SHM_OK : SHM_ERR;
}

static inline int ls_lock_off(MRedisHandle *h, uint64_t off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (off == OFFSET_NULL || off % 8 || off < start ||
        off > mapped || sizeof(LSetHeader) > mapped - off) return mredis_lock_failure();
    LSetHeader *lh = ls_hdr(h, off);
    CONTAINER_HOOK("LSET_WAIT", h, off);
    int rc = pthread_mutex_lock(&lh->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&lh->mutex);
        return mredis_lock_failure();
    }
    CONTAINER_HOOK("LSET_LOCKED", h, off);
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&ls_hdr(h, off)->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static inline void ls_unlock_off(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&ls_hdr(h, off)->mutex);
}

static inline void ls_mutex_destroy_off(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_destroy(&ls_hdr(h, off)->mutex);
}

/* ============================================================
 *  §2  score 비교 / 이진 탐색
 * ============================================================ */
/* 음수: a < b, 0: 같음, 양수: a > b  (memcmp + 길이) */
static int ls_score_cmp(const void *a, uint32_t alen,
                        const void *b, uint32_t blen)
{
    uint32_t n = alen < blen ? alen : blen;
    int c = 0;
    if (n > 0 && a && b) c = memcmp(a, b, n);
    if (c != 0) return c;
    if (alen < blen) return -1;
    if (alen > blen) return 1;
    return 0;
}

static int ls_entry_cmp_score(MRedisHandle *h, const LSetEntry *e,
                              const void *score, uint32_t slen)
{
    const void *sp = (e->score_len > 0 && e->score_offset != OFFSET_NULL)
                         ? OFF2PTR(h, e->score_offset)
                         : "";
    return ls_score_cmp(sp, e->score_len, score, slen);
}

/* First score >= bound, or > bound when upper is set. */
static int ls_range_bound(MRedisHandle *h, const LSetEntry *arr, uint64_t count,
                          const void *score, uint32_t slen, int upper, uint64_t *result)
{
    uint64_t lo = 0, hi = count;
    while (lo < hi)
    {
        uint64_t mid = lo + (hi - lo) / 2;
        if (!mredis_data_range_valid(h, arr[mid].score_offset, arr[mid].score_len)) return SHM_ERR_CORRUPT;
        int cmp = ls_entry_cmp_score(h, &arr[mid], score, slen);
        if (cmp < 0 || (upper && !cmp)) lo = mid + 1;
        else hi = mid;
    }
    *result = lo;
    return SHM_OK;
}

/* ============================================================
 *  §3  배열 안전 접근
 * ============================================================ */
static LSetEntry *ls_arr_checked(MRedisHandle *h, uint64_t lh_off,
                                 uint64_t *out_count, uint64_t *out_cap)
{
    /* A peer may grow unrelated regions. Refresh only regions we will use. */
    if (lh_off > h->size || sizeof(LSetHeader) > h->size - lh_off)
    {
        if (mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (lh_off > h->size || sizeof(LSetHeader) > h->size - lh_off) return NULL;
    }

    LSetHeader *lh = ls_hdr(h, lh_off);
    if (!lh) return NULL;
    if (lh->array_offset == OFFSET_NULL || lh->array_offset == 0) return NULL;
    if (lh->capacity == 0 || lh->count > lh->capacity) return NULL;

    if (lh->capacity > SIZE_MAX / sizeof(LSetEntry) || lh->array_offset % _Alignof(LSetEntry)) return NULL;
    uint64_t bytes = lh->capacity * sizeof(LSetEntry);
    if (!mredis_data_range_valid(h, lh->array_offset, bytes))
    {
        if (h->backend != MREDIS_BACKEND_FILE || mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (!mredis_data_range_valid(h, lh->array_offset, bytes)) return NULL;
    }
    if (out_count) *out_count = lh->count;
    if (out_cap) *out_cap = lh->capacity;
    return (LSetEntry *)OFF2PTR(h, lh->array_offset);
}

/* ============================================================
 *  §4  생명주기
 * ============================================================ */
/* 버킷 락 보유 중 헤더 락 획득 후 버킷 언락 (동시 LDROP/DEL UAF 차단) */
int lset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                        int create, uint64_t *out_off)
{
    *out_off = OFFSET_NULL;
    if (!klen) return create ? SHM_ERR_INVAL : SHM_ERR_NOT_FOUND;

    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    uint64_t ne_off = OFFSET_NULL, lh_off = OFFSET_NULL, arr_off = OFFSET_NULL;
    int created = 0;
    int rc = bucket_lock_find(h, idx, key, klen, 0, NULL, &ne_off);
    if (rc != SHM_OK) return rc;
    if (ne_off != OFFSET_NULL)
    {
        NameEntry *nep = (NameEntry *)OFF2PTR(h, ne_off);
        if (nep->type != ENTRY_LSET)
        {
            rc = create ? SHM_ERR_KEY_EXISTS : SHM_ERR_NOT_FOUND;
            goto done;
        }
        lh_off = nep->data_offset;
    }
    else
    {
        if (!create)
        {
            rc = SHM_ERR_NOT_FOUND;
            goto done;
        }
        lh_off = heap_alloc(h, sizeof(LSetHeader));
        if (lh_off == OFFSET_NULL)
        {
            rc = SHM_ERR_NOMEM;
            goto done;
        }
        LSetHeader *lh = ls_hdr(h, lh_off);
        memset(lh, 0, sizeof(LSetHeader));
        if (ls_mutex_init_off(h, lh_off) != SHM_OK)
        {
            heap_free(h, lh_off);
            rc = SHM_ERR;
            goto done;
        }
        arr_off = heap_alloc(h, LSET_CHUNK * sizeof(LSetEntry));
        if (arr_off == OFFSET_NULL)
        {
            ls_mutex_destroy_off(h, lh_off);
            heap_free(h, lh_off);
            rc = SHM_ERR_NOMEM;
            goto done;
        }
        lh = ls_hdr(h, lh_off);
        memset(OFF2PTR(h, arr_off), 0, LSET_CHUNK * sizeof(LSetEntry));
        lh->array_offset = arr_off;
        lh->count = 0;
        lh->capacity = LSET_CHUNK;

        ne_off = nameentry_alloc(h, key, klen, ENTRY_LSET, lh_off);
        if (ne_off == OFFSET_NULL)
        {
            heap_free(h, arr_off);
            ls_mutex_destroy_off(h, lh_off);
            heap_free(h, lh_off);
            rc = SHM_ERR_NOMEM;
            goto done;
        }
        created = 1;
    }

    rc = ls_lock_off(h, lh_off);
    if (rc != SHM_OK)
    {
        if (created)
        {
            nameentry_free(h, ne_off);
            heap_free(h, arr_off);
            ls_mutex_destroy_off(h, lh_off);
            heap_free(h, lh_off);
        }
        goto done;
    }

    if (created)
    {
        BucketEntry *bk = core_get_bucket(h, idx);
        ((NameEntry *)OFF2PTR(h, ne_off))->next_offset = bk->head_offset;
        bk->head_offset = ne_off;
    }
    *out_off = lh_off;
done:
    bucket_unlock(h, idx);
    return rc;
}

static uint64_t core_lset_get_off(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    uint64_t ne = bucket_find(h, idx, key, klen, ENTRY_LSET, NULL);
    if (ne == OFFSET_NULL) return OFFSET_NULL;
    return ((NameEntry *)OFF2PTR(h, ne))->data_offset;
}

LSetHeader *core_lset_get(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint64_t off = core_lset_get_off(h, key, klen);
    return off == OFFSET_NULL ? NULL : ls_hdr(h, off);
}

/* ============================================================
 *  §5  grow / shrink
 * ============================================================ */
static int ls_grow(MRedisHandle *h, uint64_t lh_off)
{
    LSetHeader *lh = ls_hdr(h, lh_off);
    if (!ls_arr_checked(h, lh_off, NULL, NULL) ||
        lh->capacity > SIZE_MAX / sizeof(LSetEntry) - LSET_CHUNK) return SHM_ERR_CORRUPT;
    uint64_t new_cap = lh->capacity + LSET_CHUNK;
    uint64_t count = lh->count;
    uint64_t old_arr = lh->array_offset;
    uint64_t new_off = heap_alloc(h, new_cap * sizeof(LSetEntry));
    if (new_off == OFFSET_NULL) return SHM_ERR_NOMEM;

    lh = ls_hdr(h, lh_off);
    memcpy(OFF2PTR(h, new_off), OFF2PTR(h, old_arr), count * sizeof(LSetEntry));
    memset((LSetEntry *)OFF2PTR(h, new_off) + count, 0,
           (new_cap - count) * sizeof(LSetEntry));

    lh->array_offset = new_off;
    lh->capacity = new_cap;
    heap_free(h, old_arr);
    return SHM_OK;
}

static void ls_shrink_if_needed(MRedisHandle *h, uint64_t lh_off)
{
    LSetHeader *lh = ls_hdr(h, lh_off);
    if (lh->capacity <= LSET_CHUNK) return;
    if (lh->count >= lh->capacity / 2) return;

    if (!ls_arr_checked(h, lh_off, NULL, NULL)) return;
    uint64_t new_cap = lh->capacity / 2;
    if (new_cap < LSET_CHUNK) new_cap = LSET_CHUNK;
    if (new_cap <= lh->count) return;

    uint64_t count = lh->count;
    uint64_t old_arr = lh->array_offset;
    uint64_t new_off = heap_alloc(h, new_cap * sizeof(LSetEntry));
    if (new_off == OFFSET_NULL) return;

    lh = ls_hdr(h, lh_off);
    memcpy(OFF2PTR(h, new_off), OFF2PTR(h, old_arr),
           count * sizeof(LSetEntry));
    lh->array_offset = new_off;
    lh->capacity = new_cap;
    heap_free(h, old_arr);
}

/* ============================================================
 *  §6  단일 삽입 (lock 구간)
 *  반환: 1=신규, 0=갱신, 음수=에러
 * ============================================================ */
static int ls_insert_one(MRedisHandle *h, uint64_t lh_off,
                         const void *score, uint32_t slen,
                         const void *val, uint32_t vlen)
{
    uint64_t cnt = 0, cap = 0;
    LSetEntry *arr = ls_arr_checked(h, lh_off, &cnt, &cap);
    if (!arr) return SHM_ERR_CORRUPT;
    LSetHeader *lh = ls_hdr(h, lh_off);

    if (cnt && !mredis_data_range_valid(h, arr[cnt - 1].score_offset, arr[cnt - 1].score_len)) return SHM_ERR_CORRUPT;
    /* 마지막 원소 동일 score 빠른 경로 */
    if (cnt > 0 && ls_entry_cmp_score(h, &arr[cnt - 1], score, slen) == 0)
    {
        uint64_t old_vo = arr[cnt - 1].val_offset;
        uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
        if (vo == OFFSET_NULL) return SHM_ERR_NOMEM;
        if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
        arr = ls_arr_checked(h, lh_off, &cnt, &cap);
        if (!arr)
        {
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        arr[cnt - 1].val_offset = vo;
        arr[cnt - 1].vlen = vlen;
        heap_free(h, old_vo);
        return 0;
    }

    /* Append Fast-Path: score > last */
    if (cnt == 0 || ls_entry_cmp_score(h, &arr[cnt - 1], score, slen) < 0)
    {
        if (cnt >= cap)
        {
            int r = ls_grow(h, lh_off);
            if (r != SHM_OK) return r;
            arr = ls_arr_checked(h, lh_off, &cnt, &cap);
            if (!arr) return SHM_ERR_CORRUPT;
        }
        uint64_t so = heap_alloc(h, slen > 0 ? slen : 1);
        uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
        if (so == OFFSET_NULL || vo == OFFSET_NULL)
        {
            if (so != OFFSET_NULL) heap_free(h, so);
            if (vo != OFFSET_NULL) heap_free(h, vo);
            return SHM_ERR_NOMEM;
        }
        if (slen > 0) memcpy(OFF2PTR(h, so), score, slen);
        if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
        arr = ls_arr_checked(h, lh_off, &cnt, &cap);
        if (!arr || cnt >= cap)
        {
            heap_free(h, so);
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        lh = ls_hdr(h, lh_off);
        arr[cnt].score_offset = so;
        arr[cnt].score_len = slen;
        arr[cnt].val_offset = vo;
        arr[cnt].vlen = vlen;
        lh->count = cnt + 1;
        return 1;
    }

    /* 일반: lower_bound + memmove */
    uint64_t pos;
    if (ls_range_bound(h, arr, cnt, score, slen, 0, &pos)) return SHM_ERR_CORRUPT;

    if (pos < cnt && ls_entry_cmp_score(h, &arr[pos], score, slen) == 0)
    {
        uint64_t old_vo = arr[pos].val_offset;
        uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
        if (vo == OFFSET_NULL) return SHM_ERR_NOMEM;
        if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
        arr = ls_arr_checked(h, lh_off, &cnt, &cap);
        if (!arr || pos >= cnt)
        {
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        arr[pos].val_offset = vo;
        arr[pos].vlen = vlen;
        heap_free(h, old_vo);
        return 0;
    }

    if (cnt >= cap)
    {
        int r = ls_grow(h, lh_off);
        if (r != SHM_OK) return r;
        arr = ls_arr_checked(h, lh_off, &cnt, &cap);
        if (!arr) return SHM_ERR_CORRUPT;
    }
    uint64_t so = heap_alloc(h, slen > 0 ? slen : 1);
    uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
    if (so == OFFSET_NULL || vo == OFFSET_NULL)
    {
        if (so != OFFSET_NULL) heap_free(h, so);
        if (vo != OFFSET_NULL) heap_free(h, vo);
        return SHM_ERR_NOMEM;
    }
    if (slen > 0) memcpy(OFF2PTR(h, so), score, slen);
    if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
    arr = ls_arr_checked(h, lh_off, &cnt, &cap);
    if (!arr || cnt >= cap)
    {
        heap_free(h, so);
        heap_free(h, vo);
        return SHM_ERR_CORRUPT;
    }
    lh = ls_hdr(h, lh_off);

    if (pos < cnt) memmove(&arr[pos + 1], &arr[pos], (cnt - pos) * sizeof(LSetEntry));
    arr[pos].score_offset = so;
    arr[pos].score_len = slen;
    arr[pos].val_offset = vo;
    arr[pos].vlen = vlen;
    lh->count = cnt + 1;
    return 1;
}

/* ============================================================
 *  §7  응답 빌더
 * ============================================================ */
static int ls_append_pair(MRedisHandle *h, s_replyObject *arr,
                          const LSetEntry *e)
{
    const char *sp = (e->score_len > 0 && e->score_offset != OFFSET_NULL)
                         ? (const char *)OFF2PTR(h, e->score_offset)
                         : "";
    const char *vp = (e->vlen > 0 && e->val_offset != OFFSET_NULL)
                         ? (const char *)OFF2PTR(h, e->val_offset)
                         : "";
    s_replyObject *rs = reply_string(h, sp, e->score_len);
    s_replyObject *rv = reply_string(h, vp, e->vlen);
    if (!rs || !rv || reply_array_append(arr, rs) != SHM_OK)
    {
        reply_free(rs);
        reply_free(rv);
        return SHM_ERR_NOMEM;
    }
    if (reply_array_append(arr, rv) != SHM_OK)
    {
        reply_free(rv);
        return SHM_ERR_NOMEM;
    }
    return SHM_OK;
}
static int ls_append_pair_snapshot(ReadSnapshot *snapshot, MRedisHandle *h, s_replyObject *arr,
                                   const LSetEntry *e)
{
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if ((e->score_len > 0 && (e->score_offset == OFFSET_NULL || e->score_offset > mapped || e->score_len > mapped - e->score_offset)) ||
        (e->vlen > 0 && (e->val_offset == OFFSET_NULL || e->val_offset > mapped || e->vlen > mapped - e->val_offset)))
        return SHM_ERR_CORRUPT;
    const char *sp = (e->score_len > 0 && e->score_offset != OFFSET_NULL)
                         ? (const char *)OFF2PTR(h, e->score_offset)
                         : "";
    const char *vp = (e->vlen > 0 && e->val_offset != OFFSET_NULL)
                         ? (const char *)OFF2PTR(h, e->val_offset)
                         : "";
    s_replyObject *rs = rs_string(snapshot, sp, e->score_len);
    s_replyObject *rv = rs_string(snapshot, vp, e->vlen);
    if (!rs || !rv || rs_append(snapshot, arr, rs) != SHM_OK || rs_append(snapshot, arr, rv) != SHM_OK)
    {
        rs_discard(rs);
        rs_discard(rv);
        return SHM_ERR_NOMEM;
    }
    return SHM_OK;
}

/* ============================================================
 *  §8  lex 경계 파서  [min / (min / min
 * ============================================================ */
typedef struct
{
    const char *ptr;
    uint32_t len;
    int exclusive; /* 1 = '(' */
} LexBound;

static void parse_lex_bound(string_t *arg, LexBound *out)
{
    out->exclusive = 0;
    out->ptr = arg->ptr;
    out->len = arg->len;
    if (arg->len >= 1)
    {
        if (arg->ptr[0] == '(')
        {
            out->exclusive = 1;
            out->ptr = arg->ptr + 1;
            out->len = arg->len - 1;
        }
        else if (arg->ptr[0] == '[')
        {
            out->exclusive = 0;
            out->ptr = arg->ptr + 1;
            out->len = arg->len - 1;
        }
    }
}

/* ============================================================
 *  §9  LSET
 * ============================================================ */
s_replyObject *cmd_lset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4 || (argc - 2) % 2 != 0) return reply_error(h, SHM_ERR_ARGC, "usage: LSET key score value [score value ...]");
    if (args[1]->len == 0) return reply_error(h, SHM_ERR_INVAL, "key 비어있음");

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 1, &lh_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    int64_t added = 0;
    for (uint32_t i = 2; i + 1 < argc; i += 2)
    {
        int r = ls_insert_one(h, lh_off, args[i]->ptr, args[i]->len, args[i + 1]->ptr, args[i + 1]->len);
        if (r < 0)
        {
            ls_unlock_off(h, lh_off);
            return reply_error(h, r, mredis_strerror(r));
        }
        if (r == 1) added++;
    }

    ls_unlock_off(h, lh_off);
    return reply_integer(h, added);
}

/* ============================================================
 *  §10  LGET
 * ============================================================ */
s_replyObject *cmd_lget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 3) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: LGET key score"));

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_nil(&snapshot));
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t cnt = 0;
    LSetEntry *arr = ls_arr_checked(h, lh_off, &cnt, NULL);
    if (!arr)
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid LSET array");
    }
    uint64_t pos;
    if (ls_range_bound(h, arr, cnt, args[2]->ptr, args[2]->len, 0, &pos))
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid LSET score");
    }
    if (pos >= cnt ||
        ls_entry_cmp_score(h, &arr[pos], args[2]->ptr, args[2]->len) != 0)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_nil(&snapshot));
    }
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (arr[pos].vlen > 0 && (arr[pos].val_offset == OFFSET_NULL || arr[pos].val_offset > mapped || arr[pos].vlen > mapped - arr[pos].val_offset))
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "lset value outside store"));
    }
    const char *vp = arr[pos].vlen > 0
                         ? (const char *)OFF2PTR(h, arr[pos].val_offset)
                         : "";
    s_replyObject *rep = rs_string(&snapshot, vp, arr[pos].vlen);
    ls_unlock_off(h, lh_off);
    return rs_finish(h, &snapshot, rep);
}

/* ============================================================
 *  §11  LDEL
 * ============================================================ */
s_replyObject *cmd_ldel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: LDEL key score [score ...]");

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    int64_t removed = 0;
    for (uint32_t a = 2; a < argc; a++)
    {
        uint64_t cnt = 0, cap = 0;
        LSetEntry *arr = ls_arr_checked(h, lh_off, &cnt, &cap);
        if (!arr)
        {
            ls_unlock_off(h, lh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "lset array invalid");
        }
        uint64_t pos;
        if (ls_range_bound(h, arr, cnt, args[a]->ptr, args[a]->len, 0, &pos))
        {
            ls_unlock_off(h, lh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "invalid LSET score");
        }
        if (pos >= cnt || ls_entry_cmp_score(h, &arr[pos], args[a]->ptr, args[a]->len) != 0) continue;

        uint64_t so = arr[pos].score_offset;
        uint64_t vo = arr[pos].val_offset;
        heap_free(h, so);
        heap_free(h, vo);

        arr = ls_arr_checked(h, lh_off, &cnt, &cap);
        if (!arr)
        {
            ls_unlock_off(h, lh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "lset array invalid after free");
        }
        LSetHeader *lh = ls_hdr(h, lh_off);
        if (pos + 1 < cnt) memmove(&arr[pos], &arr[pos + 1], (cnt - pos - 1) * sizeof(LSetEntry));
        lh->count = cnt - 1;
        removed++;
    }

    ls_shrink_if_needed(h, lh_off);
    ls_unlock_off(h, lh_off);
    return reply_integer(h, removed);
}

/* ============================================================
 *  §12  LRANGE
 * ============================================================ */
s_replyObject *cmd_lrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 4) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: LRANGE key start stop"));

    int64_t start, stop;
    if (mredis_arg_i64(args[2], &start) || mredis_arg_i64(args[3], &stop)) return reply_error(h, SHM_ERR_PARSE, "invalid rank");

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t cnt = 0;
    LSetEntry *earr = ls_arr_checked(h, lh_off, &cnt, NULL);
    if (!earr)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "invalid sorted set array"));
    }
    if (cnt == 0)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }

    int64_t len = (int64_t)cnt;
    if (start < 0) start = len + start;
    if (stop < 0) stop = len + stop;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }

    int64_t need = stop - start + 1;
    s_replyObject *arr = rs_array(&snapshot, (size_t)(need * 2));
    if (!arr)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM)));
    }

    for (int64_t i = start; i <= stop; i++)
    {
        int pair_rc = ls_append_pair_snapshot(&snapshot, h, arr, &earr[i]);
        if (pair_rc != SHM_OK)
        {
            rs_discard(arr);
            ls_unlock_off(h, lh_off);
            return rs_finish(h, &snapshot, rs_error(&snapshot, pair_rc, mredis_strerror(pair_rc)));
        }
    }
    ls_unlock_off(h, lh_off);
    return rs_finish(h, &snapshot, arr);
}

/* ============================================================
 *  §13  LRANGEBYLEX / LREVRANGEBYLEX
 * ============================================================ */
static s_replyObject *lrange_lex_impl(MRedisHandle *h, string_t *args[],
                                      uint32_t argc, int reverse)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 4) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, reverse ? "usage: LREVRANGEBYLEX key max min [LIMIT offset count]" : "usage: LRANGEBYLEX key min max [LIMIT offset count]"));

    LexBound mn, mx;
    if (!reverse)
    {
        parse_lex_bound(args[2], &mn);
        parse_lex_bound(args[3], &mx);
    }
    else
    {
        parse_lex_bound(args[2], &mx); /* max first */
        parse_lex_bound(args[3], &mn);
    }

    int64_t loff = 0, lcnt = -1;
    if (mredis_arg_limit(args, argc, &loff, &lcnt)) return reply_error(h, SHM_ERR_PARSE, "invalid LIMIT");

    /* min > max (exclusive of bounds still) → empty */
    int cmp = ls_score_cmp(mn.ptr, mn.len, mx.ptr, mx.len);
    if (cmp > 0) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t cnt = 0;
    LSetEntry *earr = ls_arr_checked(h, lh_off, &cnt, NULL);
    if (!earr)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "invalid sorted set array"));
    }

    uint64_t lo, hi;
    if (ls_range_bound(h, earr, cnt, mn.ptr, mn.len, mn.exclusive, &lo) != SHM_OK ||
        ls_range_bound(h, earr, cnt, mx.ptr, mx.len, !mx.exclusive, &hi) != SHM_OK)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "invalid score offset"));
    }

    if (lo >= hi)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }

    s_replyObject *arr = rs_array(&snapshot, (size_t)((hi - lo) * 2));
    if (!arr)
    {
        ls_unlock_off(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM)));
    }

    int64_t skipped = 0, collected = 0;
    if (!reverse)
    {
        for (uint64_t i = lo; i < hi; i++)
        {
            if (skipped < loff)
            {
                skipped++;
                continue;
            }
            if (lcnt >= 0 && collected >= lcnt) break;
            int pair_rc = ls_append_pair_snapshot(&snapshot, h, arr, &earr[i]);
            if (pair_rc != SHM_OK)
            {
                rs_discard(arr);
                ls_unlock_off(h, lh_off);
                return rs_finish(h, &snapshot, rs_error(&snapshot, pair_rc, mredis_strerror(pair_rc)));
            }
            collected++;
        }
    }
    else
    {
        for (uint64_t i = hi; i > lo; i--)
        {
            uint64_t idx = i - 1;
            if (skipped < loff)
            {
                skipped++;
                continue;
            }
            if (lcnt >= 0 && collected >= lcnt) break;
            int pair_rc = ls_append_pair_snapshot(&snapshot, h, arr, &earr[idx]);
            if (pair_rc != SHM_OK)
            {
                rs_discard(arr);
                ls_unlock_off(h, lh_off);
                return rs_finish(h, &snapshot, rs_error(&snapshot, pair_rc, mredis_strerror(pair_rc)));
            }
            collected++;
        }
    }

    ls_unlock_off(h, lh_off);
    return rs_finish(h, &snapshot, arr);
}

s_replyObject *cmd_lrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return lrange_lex_impl(h, args, argc, 0);
}

s_replyObject *cmd_lrevrangebylex(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return lrange_lex_impl(h, args, argc, 1);
}

/* ============================================================
 *  §14  LCARD / LRANK / LCOUNT
 * ============================================================ */
s_replyObject *cmd_lcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: LCARD key");
    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    int64_t cnt = (int64_t)ls_hdr(h, lh_off)->count;
    ls_unlock_off(h, lh_off);
    return reply_integer(h, cnt);
}

s_replyObject *cmd_lrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: LRANK key score");

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t cnt = 0;
    LSetEntry *arr = ls_arr_checked(h, lh_off, &cnt, NULL);
    if (!arr)
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid LSET array");
    }
    uint64_t pos;
    if (ls_range_bound(h, arr, cnt, args[2]->ptr, args[2]->len, 0, &pos))
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid LSET score");
    }
    int found = (pos < cnt &&
                 ls_entry_cmp_score(h, &arr[pos], args[2]->ptr, args[2]->len) == 0);
    ls_unlock_off(h, lh_off);
    return found ? reply_integer(h, (int64_t)pos) : reply_nil(h);
}

s_replyObject *cmd_lcount(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: LCOUNT key min max");

    LexBound mn, mx;
    parse_lex_bound(args[2], &mn);
    parse_lex_bound(args[3], &mx);
    if (ls_score_cmp(mn.ptr, mn.len, mx.ptr, mx.len) > 0) return reply_integer(h, 0);

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t cnt = 0;
    LSetEntry *arr = ls_arr_checked(h, lh_off, &cnt, NULL);
    if (!arr)
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid LSET array");
    }
    uint64_t lo, hi;
    if (ls_range_bound(h, arr, cnt, mn.ptr, mn.len, mn.exclusive, &lo) ||
        ls_range_bound(h, arr, cnt, mx.ptr, mx.len, !mx.exclusive, &hi))
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid score offset");
    }
    ls_unlock_off(h, lh_off);
    return reply_integer(h, (int64_t)(hi >= lo ? hi - lo : 0));
}

/* ============================================================
 *  §15  LPOPMIN / LPOPMAX
 * ============================================================ */
static s_replyObject *lpop_impl(MRedisHandle *h, string_t *args[],
                                uint32_t argc, int from_min)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, from_min ? "usage: LPOPMIN key [count]" : "usage: LPOPMAX key [count]");

    int64_t count = 1;
    if (argc >= 3)
    {
        if (mredis_arg_i64(args[2], &count)) return reply_error(h, SHM_ERR_PARSE, "invalid count");
        if (count <= 0) return reply_error(h, SHM_ERR_INVAL, "count > 0 필요");
    }

    uint64_t lh_off;
    int rc = lset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t cnt = 0;
    LSetEntry *earr = ls_arr_checked(h, lh_off, &cnt, NULL);
    if (!earr)
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "lset array invalid");
    }
    if ((uint64_t)count > cnt) count = (int64_t)cnt;
    if ((uint64_t)count > SIZE_MAX / 2 / sizeof(s_replyObject *))
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_OVERFLOW, "pop reply too large");
    }

    s_replyObject *arr = reply_array(h, (size_t)(count * 2));
    if (!arr)
    {
        ls_unlock_off(h, lh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    for (int64_t i = 0; i < count; i++)
    {
        uint64_t idx = from_min ? (uint64_t)i : (cnt - 1 - (uint64_t)i);
        if ((earr[idx].score_len && (earr[idx].score_offset == OFFSET_NULL || earr[idx].score_offset > mapped || earr[idx].score_len > mapped - earr[idx].score_offset)) ||
            (earr[idx].vlen && (earr[idx].val_offset == OFFSET_NULL || earr[idx].val_offset > mapped || earr[idx].vlen > mapped - earr[idx].val_offset)))
        {
            reply_free(arr);
            ls_unlock_off(h, lh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "lset entry outside store");
        }
        if (ls_append_pair(h, arr, &earr[idx]) != SHM_OK)
        {
            reply_free(arr);
            ls_unlock_off(h, lh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
    }

    for (int64_t i = 0; i < count; i++)
    {
        uint64_t idx = from_min ? (uint64_t)i : (cnt - 1 - (uint64_t)i);
        if (earr[idx].score_offset != OFFSET_NULL) heap_free(h, earr[idx].score_offset);
        if (earr[idx].val_offset != OFFSET_NULL) heap_free(h, earr[idx].val_offset);
    }
    if (from_min && cnt > (uint64_t)count) memmove(earr, earr + count, (cnt - (uint64_t)count) * sizeof(LSetEntry));
    ls_hdr(h, lh_off)->count = cnt - (uint64_t)count;
    ls_shrink_if_needed(h, lh_off);
    ls_unlock_off(h, lh_off);
    return arr;
}

s_replyObject *cmd_lpopmin(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return lpop_impl(h, args, argc, 1);
}

s_replyObject *cmd_lpopmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return lpop_impl(h, args, argc, 0);
}

/* ============================================================
 *  §16  LDROP / drop_lset
 * ============================================================ */
s_replyObject *cmd_ldrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: LDROP key");
    int r = drop_lset(h, args[1]->ptr, args[1]->len);
    if (r == SHM_ERR_NOT_FOUND) return reply_error(h, SHM_ERR_NOT_FOUND, mredis_strerror(SHM_ERR_NOT_FOUND));
    if (r != SHM_OK) return reply_error(h, r, mredis_strerror(r));
    return reply_ok(h);
}

int drop_lset(MRedisHandle *h, const void *key, uint32_t klen)
{
    if (!klen) return SHM_ERR_NOT_FOUND;
    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_LSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t lh_off = ne->data_offset;
    /* 버킷 락 보유 중 헤더 락 획득 후 언링크 -> 동시 커맨드 UAF 차단 */
    if (ls_lock_off(h, lh_off) != SHM_OK)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }

    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    {
        uint64_t c = 0;
        LSetEntry *arr = ls_arr_checked(h, lh_off, &c, NULL);
        LSetHeader *lh = ls_hdr(h, lh_off);
        uint64_t arr_off = lh->array_offset;
        if (arr)
        {
            for (uint64_t i = 0; i < c; i++)
            {
                if (arr[i].score_offset != OFFSET_NULL) heap_free(h, arr[i].score_offset);
                if (arr[i].val_offset != OFFSET_NULL) heap_free(h, arr[i].val_offset);
            }
        }
        if (arr_off != OFFSET_NULL && arr_off != 0) heap_free(h, arr_off);
    }
    ls_unlock_off(h, lh_off);
    ls_mutex_destroy_off(h, lh_off);
    heap_free(h, lh_off);

    LOG_TRACE("DEL(LSET): '%.*s'", klen, (const char *)key);
    return SHM_OK;
}

void lset_release(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&((LSetHeader *)OFF2PTR(h, off))->mutex);
}
