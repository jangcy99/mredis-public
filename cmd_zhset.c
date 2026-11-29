/*
 * cmd_zhset.c - ZHSET: score 정렬 + field/value
 *
 * 락 규칙
 *   bucket mutex  : key → NameEntry 체인 보호
 *   ZHHeader.mutex: 해당 key 의 skip list / hash index / 노드 전체 보호
 *
 * 모든 커맨드는 zh_acquire() 로 "bucket 잠금 → NameEntry 조회 →
 * ZHHeader.mutex 잠금 → bucket 해제" (hand-over-hand) 순서로 진입한다.
 * [RACE] drop_zhset() 은 bucket 잠금 하에 NameEntry 를 체인에서 뗀 뒤에야
 * ZHHeader.mutex 를 잡고 해제하므로, 헤더를 얻은 커맨드가 실행 중인 동안
 * 헤더가 free 되는 일은 없다 (use-after-free 차단).
 * ZHHeader.mutex 보유 중에는 bucket mutex 를 다시 잡지 않는다
 * (잠금 순서 역전 없음).
 */
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdio.h>
#include <errno.h>
#include <math.h>
#include <pthread.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "skiplist.h"
#include "cmd_zhset.h"

/* ============================================================
 * 접근자
 * ============================================================ */
static inline int zh_mapped(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    return off != OFFSET_NULL && mredis_data_range_valid(h, off, bytes);
}

static inline ZHHeader *zh_hdr(MRedisHandle *h, uint64_t off)
{
    return (ZHHeader *)OFF2PTR(h, off);
}

static inline ZHNode *zh_node(MRedisHandle *h, uint64_t off)
{
    return (ZHNode *)OFF2PTR(h, off);
}

static int zh_node_valid(MRedisHandle *h, uint64_t off, uint32_t level)
{
    if (off % _Alignof(ZHNode) || !mredis_data_range_valid(h, off, sizeof(ZHNode))) return 0;
    const ZHNode *n = zh_node(h, off);
    uint64_t bytes = (uint64_t)n->field_len + n->val_len;
    return n->level_count > level && n->level_count <= SL_MAX_LEVEL &&
           mredis_data_range_valid(h, off, sizeof(*n) + n->level_count * sizeof(uint64_t)) &&
           n->field_len && mredis_data_range_valid(h, n->data_offset, bytes);
}

static inline const char *zhn_field(MRedisHandle *h, const ZHNode *n)
{
    return (const char *)OFF2PTR(h, n->data_offset);
}

static inline const char *zhn_value(MRedisHandle *h, const ZHNode *n)
{
    return (const char *)OFF2PTR(h, n->data_offset) + n->field_len;
}

static inline uint64_t *zh_buckets(MRedisHandle *h, const ZHHeader *zh)
{
    return (uint64_t *)OFF2PTR(h, zh->bucket_offset);
}

static inline uint32_t zh_field_hash(const void *f, uint32_t flen)
{
    uint64_t x = mredis_hash(f, flen);

    return (uint32_t)(x ^ (x >> 32));
}

/* ============================================================
 * 인자 파싱 (args[i]->ptr 이 NUL 종료가 아니어도 안전하게)
 * ============================================================ */
static int zh_arg_eq(const string_t *a, const char *kw)
{
    size_t n = strlen(kw);

    return a->len == n && strncasecmp(a->ptr, kw, n) == 0;
}

static int zh_parse_double(const string_t *s, double *out)
{
    char buf[64];
    char *ep = NULL;
    double v;

    if (s->len == 0 || s->len >= sizeof(buf)) return SHM_ERR_PARSE;
    memcpy(buf, s->ptr, s->len);
    buf[s->len] = '\0';
    v = strtod(buf, &ep);
    if (ep != buf + s->len || isnan(v)) return SHM_ERR_PARSE;
    *out = v;
    return SHM_OK;
}

/* "(" 접두사 = 제외 경계, -inf / +inf 허용 */
static int zh_parse_bound(const string_t *s, double *v, int *excl)
{
    string_t t = *s;

    *excl = 0;
    if (t.len > 0 && t.ptr[0] == '(')
    {
        *excl = 1;
        t.ptr++;
        t.len--;
    }
    return zh_parse_double(&t, v);
}

static int zh_parse_i64(const string_t *s, int64_t *out)
{
    char buf[32];
    char *ep = NULL;
    long long v;

    if (s->len == 0 || s->len >= sizeof(buf)) return SHM_ERR_PARSE;
    memcpy(buf, s->ptr, s->len);
    buf[s->len] = '\0';
    errno = 0;
    v = strtoll(buf, &ep, 10);
    if (ep != buf + s->len || errno == ERANGE) return SHM_ERR_PARSE;
    *out = (int64_t)v;
    return SHM_OK;
}

/* ============================================================
 * 응답 조립
 * ============================================================ */
static s_replyObject *zh_err(MRedisHandle *h, int rc)
{
    return reply_error(h, rc, mredis_strerror(rc));
}

static int zh_arr_add_str(MRedisHandle *h, s_replyObject *arr, const char *p, size_t l)
{
    s_replyObject *r = reply_string(h, p, l);

    if (!r) return -1;
    if (reply_array_append(arr, r) != SHM_OK)
    {
        reply_free(r);
        return -1;
    }
    return 0;
}

static int zh_arr_add_score(MRedisHandle *h, s_replyObject *arr, double score)
{
    char buf[64];
    int bl = snprintf(buf, sizeof(buf), "%.17g", score);

    return zh_arr_add_str(h, arr, buf, (size_t)bl);
}

/* [field, score, value] */
static int zh_arr_add_triple(MRedisHandle *h, s_replyObject *arr, const ZHNode *n)
{
    if (zh_arr_add_str(h, arr, zhn_field(h, n), n->field_len) || zh_arr_add_score(h, arr, n->score) || zh_arr_add_str(h, arr, zhn_value(h, n), n->val_len)) return -1;
    return 0;
}

/* ============================================================
 * Skip list (ZHHeader.mutex 보유 상태에서만 호출)
 * ============================================================ */

/* (score, field) 보다 작은 마지막 노드를 레벨별로 upd[] 에 기록 */
static int zh_find_path(MRedisHandle *h, const ZHHeader *zh, double sc, const char *f, uint32_t fl, uint64_t upd[SL_MAX_LEVEL])
{
    uint64_t x = zh->head_offset;

    for (int i = (int)zh->cur_level - 1; i >= 0; i--)
    {
        MRedisChainGuard guard = {0};
        for (;;)
        {
            uint64_t nx = zh_node(h, x)->forward[i];
            const ZHNode *n;

            if (nx == OFFSET_NULL) break;
            if (!mredis_chain_step(&guard, nx) || !zh_node_valid(h, nx, (uint32_t)i)) return SHM_ERR_CORRUPT;
            n = zh_node(h, nx);
            if (sl_cmp(n->score, zhn_field(h, n), n->field_len, sc, f, fl) >= 0) break;
            x = nx;
        }
        upd[i] = x;
    }
    return SHM_OK;
}

static void zh_skip_insert(MRedisHandle *h, ZHHeader *zh, uint64_t n_off, uint64_t upd[SL_MAX_LEVEL])
{
    ZHNode *n = zh_node(h, n_off);
    uint32_t lv = n->level_count;

    if (lv > zh->cur_level)
    {
        for (uint32_t i = zh->cur_level; i < lv; i++) upd[i] = zh->head_offset;
        zh->cur_level = lv;
    }
    for (uint32_t i = 0; i < lv; i++)
    {
        ZHNode *p = zh_node(h, upd[i]);

        n->forward[i] = p->forward[i];
        p->forward[i] = n_off;
    }
    n->backward_offset = (upd[0] == zh->head_offset) ? OFFSET_NULL : upd[0];
    if (n->forward[0] != OFFSET_NULL) zh_node(h, n->forward[0])->backward_offset = n_off;
    else zh->tail_offset = n_off;
}

static int zh_skip_unlink(MRedisHandle *h, ZHHeader *zh, uint64_t n_off, uint64_t upd[SL_MAX_LEVEL])
{
    ZHNode *n = zh_node(h, n_off);
    uint64_t prev0 = (upd[0] == zh->head_offset) ? OFFSET_NULL : upd[0];

    if (n->level_count > zh->cur_level || n->backward_offset != prev0) return SHM_ERR_CORRUPT;
    for (uint32_t i = 0; i < zh->cur_level; i++)
    {
        if ((zh_node(h, upd[i])->forward[i] == n_off) != (i < n->level_count)) return SHM_ERR_CORRUPT;
        if (i >= n->level_count) continue;
        uint64_t next = n->forward[i];
        if (next != OFFSET_NULL && (next == n_off || !zh_node_valid(h, next, i))) return SHM_ERR_CORRUPT;
    }
    if (n->forward[0] != OFFSET_NULL && zh_node(h, n->forward[0])->backward_offset != n_off) return SHM_ERR_CORRUPT;
    for (uint32_t i = 0; i < zh->cur_level; i++)
    {
        ZHNode *p = zh_node(h, upd[i]);

        if (p->forward[i] == n_off) p->forward[i] = n->forward[i];
    }
    if (n->forward[0] != OFFSET_NULL) zh_node(h, n->forward[0])->backward_offset = prev0;
    else zh->tail_offset = prev0;

    while (zh->cur_level > 1 && zh_node(h, zh->head_offset)->forward[zh->cur_level - 1] == OFFSET_NULL)
        zh->cur_level--;
    return SHM_OK;
}

/* score >= min (excl 이면 > min) 인 첫 노드, 없으면 OFFSET_NULL */
static uint64_t zh_first_ge(MRedisHandle *h, const ZHHeader *zh, double min, int excl)
{
    uint64_t x = zh->head_offset;

    for (int i = (int)zh->cur_level - 1; i >= 0; i--)
    {
        MRedisChainGuard guard = {0};
        for (;;)
        {
            uint64_t nx = zh_node(h, x)->forward[i];
            double s;

            if (nx == OFFSET_NULL) break;
            if (!mredis_chain_step(&guard, nx) || !zh_node_valid(h, nx, (uint32_t)i)) return SL_INVALID_OFFSET;
            s = zh_node(h, nx)->score;
            if (excl ? (s <= min) : (s < min)) x = nx;
            else break;
        }
    }
    return zh_node(h, x)->forward[0];
}

/* score <= max (excl 이면 < max) 인 마지막 노드, 없으면 OFFSET_NULL */
static uint64_t zh_last_le(MRedisHandle *h, const ZHHeader *zh, double max, int excl)
{
    uint64_t x = zh->head_offset;

    for (int i = (int)zh->cur_level - 1; i >= 0; i--)
    {
        MRedisChainGuard guard = {0};
        for (;;)
        {
            uint64_t nx = zh_node(h, x)->forward[i];
            double s;

            if (nx == OFFSET_NULL) break;
            if (!mredis_chain_step(&guard, nx) || !zh_node_valid(h, nx, (uint32_t)i)) return SL_INVALID_OFFSET;
            s = zh_node(h, nx)->score;
            if (excl ? (s < max) : (s <= max)) x = nx;
            else break;
        }
    }
    return x == zh->head_offset ? OFFSET_NULL : x;
}

/* ============================================================
 * Field hash index
 * ============================================================ */
static uint64_t zh_lookup(MRedisHandle *h, const ZHHeader *zh, const char *f, uint32_t fl, uint32_t hv, uint64_t **link)
{
    uint64_t *slot = &zh_buckets(h, zh)[hv & (zh->n_buckets - 1)];
    uint64_t cur = *slot;
    MRedisChainGuard guard = {0};

    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || !zh_node_valid(h, cur, 0)) return SL_INVALID_OFFSET;
        ZHNode *n = zh_node(h, cur);

        if (n->hash == hv && n->field_len == fl && memcmp(zhn_field(h, n), f, fl) == 0)
        {
            if (link) *link = slot;
            return cur;
        }
        slot = &n->hnext_offset;
        cur = *slot;
    }
    return OFFSET_NULL;
}

static void zh_hash_insert(MRedisHandle *h, ZHHeader *zh, uint64_t n_off)
{
    ZHNode *n = zh_node(h, n_off);
    uint64_t *bk = &zh_buckets(h, zh)[n->hash & (zh->n_buckets - 1)];

    n->hnext_offset = *bk;
    *bk = n_off;
}


/* 실패해도 체인이 길어질 뿐 정합성에는 영향이 없으므로 조용히 포기한다 */
static void zh_maybe_rehash(MRedisHandle *h, uint64_t hdr_off)
{
    ZHHeader *zh = zh_hdr(h, hdr_off);
    uint32_t nn, on;
    uint64_t new_off, old_off;
    uint64_t *nb, *ob;

    if (zh->length <= (uint64_t)zh->n_buckets * ZHSET_LOAD_FACTOR || zh->n_buckets >= ZHSET_MAX_BUCKETS) return;

    on = zh->n_buckets;
    uint64_t seen = 0;
    ob = zh_buckets(h, zh);
    for (uint32_t i = 0; i < on; i++)
    {
        MRedisChainGuard guard = {0};
        for (uint64_t off = ob[i]; off != OFFSET_NULL; off = zh_node(h, off)->hnext_offset)
        {
            if (!mredis_chain_step(&guard, off) || ++seen > zh->length || !zh_node_valid(h, off, 0) ||
                (zh_node(h, off)->hash & (on - 1)) != i)
            {
                mredis_lock_failure();
                return;
            }
        }
    }
    if (seen != zh->length)
    {
        mredis_lock_failure();
        return;
    }
    nn = on << 1;
    new_off = heap_alloc(h, (uint64_t)nn * sizeof(uint64_t));
    if (new_off == OFFSET_NULL) return;

    zh = zh_hdr(h, hdr_off);
    nb = (uint64_t *)OFF2PTR(h, new_off);
    for (uint32_t i = 0; i < nn; i++) nb[i] = OFFSET_NULL;

    ob = zh_buckets(h, zh);
    for (uint32_t i = 0; i < on; i++)
    {
        uint64_t cur = ob[i];

        while (cur != OFFSET_NULL)
        {
            ZHNode *n = zh_node(h, cur);
            uint64_t nxt = n->hnext_offset;
            uint32_t idx = n->hash & (nn - 1);

            n->hnext_offset = nb[idx];
            nb[idx] = cur;
            cur = nxt;
        }
    }
    old_off = zh->bucket_offset;
    zh->bucket_offset = new_off;
    zh->n_buckets = nn;
    heap_free(h, old_off);
}

/* ============================================================
 * 노드 생성 / 해제
 * ============================================================ */
static uint64_t zh_node_alloc(MRedisHandle *h, double sc, const char *f, uint32_t fl, const char *v, uint32_t vl, uint32_t hv, uint32_t lv)
{
    uint64_t n_off, d_off;
    ZHNode *n;

    n_off = heap_alloc(h, sizeof(ZHNode) + (uint64_t)lv * sizeof(uint64_t));
    if (n_off == OFFSET_NULL) return OFFSET_NULL;
    d_off = heap_alloc(h, (uint64_t)fl + vl);
    if (d_off == OFFSET_NULL)
    {
        heap_free(h, n_off);
        return OFFSET_NULL;
    }
    memcpy(OFF2PTR(h, d_off), f, fl);
    if (vl > 0) memcpy((char *)OFF2PTR(h, d_off) + fl, v, vl);

    n = zh_node(h, n_off);
    n->score = sc;
    n->backward_offset = OFFSET_NULL;
    n->hnext_offset = OFFSET_NULL;
    n->data_offset = d_off;
    n->field_len = fl;
    n->val_len = vl;
    n->hash = hv;
    n->level_count = lv;
    for (uint32_t i = 0; i < lv; i++) n->forward[i] = OFFSET_NULL;
    return n_off;
}

static void zh_node_free(MRedisHandle *h, uint64_t n_off)
{
    heap_free(h, zh_node(h, n_off)->data_offset);
    heap_free(h, n_off);
}

/* skip list + hash + length 에서 노드를 떼고 해제 (mutex 보유) */
static int zh_remove_node(MRedisHandle *h, uint64_t hdr_off, uint64_t n_off)
{
    ZHHeader *zh = zh_hdr(h, hdr_off);
    ZHNode *n = zh_node(h, n_off);
    uint64_t upd[SL_MAX_LEVEL];

    uint64_t *link;
    if (zh_lookup(h, zh, zhn_field(h, n), n->field_len, n->hash, &link) != n_off ||
        zh_find_path(h, zh, n->score, zhn_field(h, n), n->field_len, upd) != SHM_OK) return SHM_ERR_CORRUPT;
    if (n->hnext_offset != OFFSET_NULL && (n->hnext_offset == n_off || !zh_node_valid(h, n->hnext_offset, 0))) return SHM_ERR_CORRUPT;
    if (zh_skip_unlink(h, zh, n_off, upd) != SHM_OK) return SHM_ERR_CORRUPT;
    *link = n->hnext_offset;
    zh->length--;
    zh_node_free(h, n_off);
    return SHM_OK;
}

/* ============================================================
 * key 생성 / 획득
 * ============================================================ */
static int zh_lock(MRedisHandle *h, uint64_t hdr_off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    if (hdr_off == OFFSET_NULL || (hdr_off % 8) != 0 || hdr_off < start || !zh_mapped(h, hdr_off, sizeof(ZHHeader))) return mredis_lock_failure();
    ZHHeader *zh = zh_hdr(h, hdr_off);
    int rc = pthread_mutex_lock(&zh->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&zh->mutex);
        return mredis_lock_failure();
    }
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&zh_hdr(h, hdr_off)->mutex);
        return mredis_lock_failure();
    }
    zh = zh_hdr(h, hdr_off);
    if (zh->n_buckets == 0 || zh->n_buckets > ZHSET_MAX_BUCKETS || (zh->n_buckets & (zh->n_buckets - 1)) != 0 || zh->cur_level == 0 || zh->cur_level > SL_MAX_LEVEL || zh->head_offset % _Alignof(ZHNode) || zh->bucket_offset % _Alignof(uint64_t) || !zh_mapped(h, zh->head_offset, sizeof(ZHNode) + (uint64_t)SL_MAX_LEVEL * sizeof(uint64_t)) || !zh_mapped(h, zh->bucket_offset, (uint64_t)zh->n_buckets * sizeof(uint64_t)))
    {
        pthread_mutex_unlock(&zh->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static void zh_unlock(MRedisHandle *h, uint64_t hdr_off)
{
    pthread_mutex_unlock(&zh_hdr(h, hdr_off)->mutex);
}

/* bucket 잠긴 상태에서 호출. Lock-Before-Publish: 헤더 락 확보 후 체인에 연결한다. */
static int zh_create_locked(MRedisHandle *h, BucketEntry *bk, const void *key, uint32_t klen, uint64_t *out_hdr)
{
    uint64_t hdr_off, head_off, bkt_off, ne_off;
    ZHHeader *zh;
    ZHNode *hd;
    uint64_t *bkt;
    pthread_mutexattr_t ma;
    int rc;

    hdr_off = heap_alloc(h, sizeof(ZHHeader));
    if (hdr_off == OFFSET_NULL) return SHM_ERR_NOMEM;
    head_off = heap_alloc(h, sizeof(ZHNode) + (uint64_t)SL_MAX_LEVEL * sizeof(uint64_t));
    if (head_off == OFFSET_NULL)
    {
        heap_free(h, hdr_off);
        return SHM_ERR_NOMEM;
    }
    bkt_off = heap_alloc(h, (uint64_t)ZHSET_INIT_BUCKETS * sizeof(uint64_t));
    if (bkt_off == OFFSET_NULL)
    {
        heap_free(h, head_off);
        heap_free(h, hdr_off);
        return SHM_ERR_NOMEM;
    }

    hd = zh_node(h, head_off);
    memset(hd, 0, sizeof(*hd));
    hd->data_offset = OFFSET_NULL;
    hd->backward_offset = OFFSET_NULL;
    hd->hnext_offset = OFFSET_NULL;
    hd->level_count = SL_MAX_LEVEL;
    for (int i = 0; i < SL_MAX_LEVEL; i++) hd->forward[i] = OFFSET_NULL;

    bkt = (uint64_t *)OFF2PTR(h, bkt_off);
    for (uint32_t i = 0; i < ZHSET_INIT_BUCKETS; i++) bkt[i] = OFFSET_NULL;

    zh = zh_hdr(h, hdr_off);
    memset(zh, 0, sizeof(*zh));
    zh->head_offset = head_off;
    zh->tail_offset = OFFSET_NULL;
    zh->length = 0;
    zh->bucket_offset = bkt_off;
    zh->n_buckets = ZHSET_INIT_BUCKETS;
    zh->cur_level = 1;

    rc = pthread_mutexattr_init(&ma);
    if (rc == 0)
    {
        rc = pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
        if (rc == 0) rc = pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
        if (rc == 0) rc = pthread_mutex_init(&zh->mutex, &ma);
        pthread_mutexattr_destroy(&ma);
    }
    if (rc != 0)
    {
        heap_free(h, bkt_off);
        heap_free(h, head_off);
        heap_free(h, hdr_off);
        return SHM_ERR;
    }

    ne_off = nameentry_alloc(h, key, klen, ENTRY_ZHSET, hdr_off);
    if (ne_off == OFFSET_NULL)
    {
        pthread_mutex_destroy(&zh_hdr(h, hdr_off)->mutex);
        heap_free(h, bkt_off);
        heap_free(h, head_off);
        heap_free(h, hdr_off);
        return SHM_ERR_NOMEM;
    }

    rc = zh_lock(h, hdr_off);
    if (rc != SHM_OK)
    {
        nameentry_free(h, ne_off);
        pthread_mutex_destroy(&zh_hdr(h, hdr_off)->mutex);
        heap_free(h, bkt_off);
        heap_free(h, head_off);
        heap_free(h, hdr_off);
        return rc;
    }

    ((NameEntry *)OFF2PTR(h, ne_off))->next_offset = bk->head_offset;
    bk->head_offset = ne_off;
    *out_hdr = hdr_off;
    return SHM_OK;
}

/*
 * 성공(SHM_OK) 시 ZHHeader.mutex 가 잠긴 채로 반환한다 (호출자가 zh_unlock).
 * SHM_ERR_NOT_FOUND : key 없음 (create=0)
 * SHM_ERR_KEY_EXISTS: 다른 타입으로 존재
 */
static int zh_acquire(MRedisHandle *h, const void *key, uint32_t klen, int create, uint64_t *out_hdr)
{
    uint32_t idx;
    BucketEntry *bk;
    uint64_t ne_off, hdr_off = OFFSET_NULL;
    int rc;

    if (klen == 0) return SHM_ERR_INVAL;
    idx = (uint32_t)(mredis_hash(key, klen) % ((MRedisHeader *)(h->base))->hash_table_size);
    bk = core_get_bucket(h, idx);

    if (bucket_lock_find(h, idx, key, klen, 0, NULL, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off != OFFSET_NULL)
    {
        NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);

        if (ne->type != ENTRY_ZHSET)
        {
            bucket_unlock(h, idx);
            return SHM_ERR_KEY_EXISTS;
        }
        hdr_off = ne->data_offset;
    }
    else if (create)
    {
        rc = zh_create_locked(h, bk, key, klen, &hdr_off);
        bucket_unlock(h, idx);
        if (rc != SHM_OK) return rc;
        *out_hdr = hdr_off;
        return SHM_OK;
    }
    else
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }

    /*
     * [RACE] bucket 을 쥔 채로 헤더 mutex 를 잡는다. drop_zhset() 은
     * bucket 잠금이 있어야 NameEntry 를 뗄 수 있으므로, 여기서 헤더를
     * 확보한 뒤에는 drop 이 헤더 mutex 에서 대기하게 되어 헤더가
     * 해제되지 않는다.
     */
    rc = zh_lock(h, hdr_off);
    bucket_unlock(h, idx);
    if (rc != SHM_OK) return rc;
    *out_hdr = hdr_off;
    return SHM_OK;
}

/* ============================================================
 * upsert (mutex 보유)
 *   v == NULL : 기존 field 의 value 는 유지, 신규면 빈 value
 * ============================================================ */
static int zh_set_one(MRedisHandle *h, uint64_t hdr_off, double score, const string_t *f, const string_t *v, int *isnew)
{
    ZHHeader *zh = zh_hdr(h, hdr_off);
    uint32_t hv = zh_field_hash(f->ptr, f->len);
    uint64_t n_off = zh_lookup(h, zh, f->ptr, f->len, hv, NULL);
    uint64_t upd[SL_MAX_LEVEL];
    uint64_t d2_off = OFFSET_NULL;
    uint32_t vl2 = 0;
    ZHNode *n;
    int value_changed, score_changed;

    if (n_off == SL_INVALID_OFFSET) return SHM_ERR_CORRUPT;
    if (n_off == OFFSET_NULL)
    {
        const char *vp = v ? v->ptr : "";
        uint32_t vl = v ? v->len : 0;

        n_off = zh_node_alloc(h, score, f->ptr, f->len, vp, vl, hv, sl_random_level());
        if (n_off == SL_INVALID_OFFSET) return SHM_ERR_CORRUPT;
    if (n_off == OFFSET_NULL) return SHM_ERR_NOMEM;
        zh = zh_hdr(h, hdr_off);
        if (zh_find_path(h, zh, score, f->ptr, f->len, upd) != SHM_OK)
        {
            zh_node_free(h, n_off);
            return SHM_ERR_CORRUPT;
        }
        zh_skip_insert(h, zh, n_off, upd);
        zh_hash_insert(h, zh, n_off);
        zh->length++;
        zh_maybe_rehash(h, hdr_off);
        *isnew = 1;
        return SHM_OK;
    }

    *isnew = 0;
    n = zh_node(h, n_off);
    value_changed = v && (n->val_len != v->len || (v->len > 0 && memcmp(zhn_value(h, n), v->ptr, v->len) != 0));
    score_changed = (n->score != score);

    /* 길이가 달라질 때만 새 블록을 먼저 할당한다. */
    if (value_changed && n->val_len != v->len)
    {
        vl2 = v->len;
        d2_off = heap_alloc(h, (uint64_t)f->len + vl2);
        if (d2_off == OFFSET_NULL) return SHM_ERR_NOMEM;
        zh = zh_hdr(h, hdr_off);
        n = zh_node(h, n_off);
        memcpy(OFF2PTR(h, d2_off), zhn_field(h, n), f->len);
        if (vl2 > 0) memcpy((char *)OFF2PTR(h, d2_off) + f->len, v->ptr, vl2);
    }

    if (score_changed)
    {
        /* 옛 (score, field) 위치에서 떼고 새 위치에 다시 꽂는다 */
        uint64_t old[SL_MAX_LEVEL];
        if (zh_find_path(h, zh, n->score, zhn_field(h, n), n->field_len, old) != SHM_OK ||
            zh_find_path(h, zh, score, zhn_field(h, n), n->field_len, upd) != SHM_OK)
        {
            heap_free(h, d2_off);
            return SHM_ERR_CORRUPT;
        }
        for (uint32_t i = 0; i < zh->cur_level; i++)
            if (upd[i] == n_off) upd[i] = old[i];
        if (zh_skip_unlink(h, zh, n_off, old) != SHM_OK)
        {
            heap_free(h, d2_off);
            return SHM_ERR_CORRUPT;
        }
        n->score = score;
        zh_skip_insert(h, zh, n_off, upd);
    }

    if (value_changed)
    {
        if (d2_off == OFFSET_NULL)
        {
            if (v->len > 0) memmove((char *)OFF2PTR(h, n->data_offset) + n->field_len, v->ptr, v->len);
        }
        else
        {
            uint64_t old_off = n->data_offset;

            n->data_offset = d2_off;
            n->val_len = vl2;
            heap_free(h, old_off);
        }
    }
    return SHM_OK;
}

/* ============================================================
 * ZHSET key score field value [field value ...]
 * ============================================================ */
s_replyObject *cmd_zhset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    double score;
    uint64_t hdr_off;
    int64_t added = 0;
    int rc, err = SHM_OK;

    if (argc < 5 || ((argc - 3) % 2) != 0) return reply_error(h, SHM_ERR_ARGC, "usage: ZHSET key score field value [field value ...]");
    if (zh_parse_double(args[2], &score) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");
    for (uint32_t i = 3; i + 1 < argc; i += 2)
        if (args[i]->len == 0) return reply_error(h, SHM_ERR_INVAL, "field 비어있음");

    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 1, &hdr_off);
    if (rc != SHM_OK) return zh_err(h, rc);

    for (uint32_t i = 3; i + 1 < argc; i += 2)
    {
        int isnew = 0;

        err = zh_set_one(h, hdr_off, score, args[i], args[i + 1], &isnew);
        if (err != SHM_OK) break;
        added += isnew;
    }
    zh_unlock(h, hdr_off);
    if (err != SHM_OK) return zh_err(h, err);
    return reply_integer(h, added);
}

/* ============================================================
 * ZHGET / ZHSCORE
 * ============================================================ */
s_replyObject *cmd_zhget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t hdr_off, n_off;
    s_replyObject *arr = NULL;
    int rc;

    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: ZHGET key field");
    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return zh_err(h, rc);

    n_off = zh_lookup(h, zh_hdr(h, hdr_off), args[2]->ptr, args[2]->len, zh_field_hash(args[2]->ptr, args[2]->len), NULL);
    if (n_off == SL_INVALID_OFFSET) goto corrupt;
    if (n_off == OFFSET_NULL)
    {
        zh_unlock(h, hdr_off);
        return reply_nil(h);
    }
    {
        const ZHNode *n = zh_node(h, n_off);

        arr = reply_array(h, 2);
        if (!arr || zh_arr_add_score(h, arr, n->score) || zh_arr_add_str(h, arr, zhn_value(h, n), n->val_len))
        {
            zh_unlock(h, hdr_off);
            reply_free(arr);
            return zh_err(h, SHM_ERR_NOMEM);
        }
    }
    zh_unlock(h, hdr_off);
    return arr;
corrupt:
    zh_unlock(h, hdr_off);
    return zh_err(h, SHM_ERR_CORRUPT);
}

s_replyObject *cmd_zhscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t hdr_off, n_off;
    double sc;
    char buf[64];
    int bl, rc;

    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: ZHSCORE key field");
    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return zh_err(h, rc);

    n_off = zh_lookup(h, zh_hdr(h, hdr_off), args[2]->ptr, args[2]->len, zh_field_hash(args[2]->ptr, args[2]->len), NULL);
    if (n_off == SL_INVALID_OFFSET) goto corrupt;
    if (n_off == OFFSET_NULL)
    {
        zh_unlock(h, hdr_off);
        return reply_nil(h);
    }
    sc = zh_node(h, n_off)->score;
    zh_unlock(h, hdr_off);
    bl = snprintf(buf, sizeof(buf), "%.17g", sc);
    return reply_string(h, buf, (size_t)bl);
corrupt:
    zh_unlock(h, hdr_off);
    return zh_err(h, SHM_ERR_CORRUPT);
}

/* ============================================================
 * ZHINCRBY key delta field
 * [RACE] 조회와 갱신을 같은 mutex 구간에서 수행해 원자적으로 증가시킨다.
 * ============================================================ */
s_replyObject *cmd_zhincrby(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    double delta, new_sc;
    uint64_t hdr_off, n_off;
    int isnew = 0, rc;
    char buf[64];
    int bl;

    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZHINCRBY key delta field");
    if (zh_parse_double(args[2], &delta) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "delta 변환 실패");
    if (args[3]->len == 0) return reply_error(h, SHM_ERR_INVAL, "field 비어있음");

    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 1, &hdr_off);
    if (rc != SHM_OK) return zh_err(h, rc);

    new_sc = delta;
    n_off = zh_lookup(h, zh_hdr(h, hdr_off), args[3]->ptr, args[3]->len, zh_field_hash(args[3]->ptr, args[3]->len), NULL);
    if (n_off == SL_INVALID_OFFSET) goto corrupt;
    if (n_off != OFFSET_NULL) new_sc = zh_node(h, n_off)->score + delta;
    if (isnan(new_sc))
    {
        zh_unlock(h, hdr_off);
        return reply_error(h, SHM_ERR_INVAL, "결과 score 가 NaN");
    }

    rc = zh_set_one(h, hdr_off, new_sc, args[3], NULL, &isnew);
    zh_unlock(h, hdr_off);
    if (rc != SHM_OK) return zh_err(h, rc);
    bl = snprintf(buf, sizeof(buf), "%.17g", new_sc);
    return reply_string(h, buf, (size_t)bl);
corrupt:
    zh_unlock(h, hdr_off);
    return zh_err(h, SHM_ERR_CORRUPT);
}

/* ============================================================
 * ZHDEL key field [field ...]
 * ============================================================ */
s_replyObject *cmd_zhdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t hdr_off;
    int64_t removed = 0;
    int rc;

    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: ZHDEL key field [field ...]");
    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);

    for (uint32_t i = 2; i < argc; i++)
    {
        uint64_t n_off = zh_lookup(h, zh_hdr(h, hdr_off), args[i]->ptr, args[i]->len, zh_field_hash(args[i]->ptr, args[i]->len), NULL);
        if (n_off == SL_INVALID_OFFSET) goto corrupt;
        if (n_off == OFFSET_NULL) continue;
        if (zh_remove_node(h, hdr_off, n_off) != SHM_OK) goto corrupt;
        removed++;
    }
    zh_unlock(h, hdr_off);
    return reply_integer(h, removed);
corrupt:
    zh_unlock(h, hdr_off);
    return zh_err(h, SHM_ERR_CORRUPT);
}

/* ============================================================
 * ZHCARD
 * ============================================================ */
s_replyObject *cmd_zhcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t hdr_off;
    int64_t len;
    int rc;

    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: ZHCARD key");
    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);
    len = (int64_t)zh_hdr(h, hdr_off)->length;
    zh_unlock(h, hdr_off);
    return reply_integer(h, len);
}

/* ============================================================
 * ZHRANK / ZHREVRANK key field
 * ============================================================ */
static s_replyObject *zhrank_impl(MRedisHandle *h, string_t *args[], uint32_t argc, int rev)
{
    uint64_t hdr_off, n_off, cur;
    int64_t rank = 0, len;
    int rc;

    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, rev ? "usage: ZHREVRANK key field" : "usage: ZHRANK key field");
    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return zh_err(h, rc);

    n_off = zh_lookup(h, zh_hdr(h, hdr_off), args[2]->ptr, args[2]->len, zh_field_hash(args[2]->ptr, args[2]->len), NULL);
    if (n_off == SL_INVALID_OFFSET) goto corrupt;
    if (n_off == OFFSET_NULL)
    {
        zh_unlock(h, hdr_off);
        return reply_nil(h);
    }
    cur = zh_node(h, zh_hdr(h, hdr_off)->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL && cur != n_off)
    {
        if (!mredis_chain_step(&guard, cur) || !zh_node_valid(h, cur, 0)) goto corrupt;
        rank++;
        cur = zh_node(h, cur)->forward[0];
    }
    len = (int64_t)zh_hdr(h, hdr_off)->length;
    zh_unlock(h, hdr_off);
    return reply_integer(h, rev ? len - 1 - rank : rank);
corrupt:
    zh_unlock(h, hdr_off);
    return zh_err(h, SHM_ERR_CORRUPT);
}

s_replyObject *cmd_zhrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhrank_impl(h, args, argc, 0);
}

s_replyObject *cmd_zhrevrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhrank_impl(h, args, argc, 1);
}

/* ============================================================
 * ZHRANGE / ZHREVRANGE key start stop
 * rev 일 때 인덱스는 역순(0 = 최고 score) 기준.
 * ============================================================ */
static s_replyObject *zhrange_impl(MRedisHandle *h, string_t *args[], uint32_t argc, int rev)
{
    uint64_t hdr_off, cur;
    int64_t start, stop, len, i = 0;
    s_replyObject *arr;
    const ZHHeader *zh;
    int rc;

    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, rev ? "usage: ZHREVRANGE key start stop" : "usage: ZHRANGE key start stop");
    if (zh_parse_i64(args[2], &start) != SHM_OK || zh_parse_i64(args[3], &stop) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "start/stop 변환 실패");

    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);

    zh = zh_hdr(h, hdr_off);
    len = (int64_t)zh->length;
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (len == 0 || start > stop)
    {
        zh_unlock(h, hdr_off);
        return reply_array(h, 0);
    }

    uint64_t need = (uint64_t)(stop - start) + 1u;
    if (need > SIZE_MAX / 3u / sizeof(s_replyObject *))
    {
        zh_unlock(h, hdr_off);
        return zh_err(h, SHM_ERR_OVERFLOW);
    }

    arr = reply_array(h, (size_t)need * 3u);
    if (!arr)
    {
        zh_unlock(h, hdr_off);
        return zh_err(h, SHM_ERR_NOMEM);
    }
    cur = rev ? zh->tail_offset : zh_node(h, zh->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL && i <= stop)
    {
        if (!mredis_chain_step(&guard, cur) || !zh_node_valid(h, cur, 0)) goto corrupt;
        const ZHNode *n = zh_node(h, cur);

        if (i >= start && zh_arr_add_triple(h, arr, n))
        {
            zh_unlock(h, hdr_off);
            reply_free(arr);
            return zh_err(h, SHM_ERR_NOMEM);
        }
        cur = rev ? n->backward_offset : n->forward[0];
        i++;
    }
    zh_unlock(h, hdr_off);
    return arr;
corrupt:
    zh_unlock(h, hdr_off);
    reply_free(arr);
    return zh_err(h, SHM_ERR_CORRUPT);
}

s_replyObject *cmd_zhrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhrange_impl(h, args, argc, 0);
}

s_replyObject *cmd_zhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhrange_impl(h, args, argc, 1);
}

/* ============================================================
 * ZHRANGEBYSCORE key min max [REV] [LIMIT offset count]
 * ZHCOUNT key min max
 * REV 일 때도 min/max 는 그대로 (min <= score <= max), 순회만 역순.
 * ============================================================ */
static int zh_score_empty(double mn, int mnx, double mx, int mxx)
{
    return mn > mx || (mn == mx && (mnx || mxx));
}

s_replyObject *cmd_zhrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    double mn, mx;
    int mnx, mxx, rev = 0, rc;
    int64_t loff = 0, lcnt = -1, skipped = 0, filled = 0;
    uint64_t hdr_off, cur;
    s_replyObject *arr;
    const ZHHeader *zh;

    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZHRANGEBYSCORE key min max [REV] [LIMIT offset count]");
    if (zh_parse_bound(args[2], &mn, &mnx) != SHM_OK || zh_parse_bound(args[3], &mx, &mxx) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "min/max 변환 실패");

    for (uint32_t i = 4; i < argc; i++)
    {
        if (zh_arg_eq(args[i], "REV"))
        {
            rev = 1;
        }
        else if (zh_arg_eq(args[i], "LIMIT") && i + 2 < argc)
        {
            if (zh_parse_i64(args[i + 1], &loff) != SHM_OK || zh_parse_i64(args[i + 2], &lcnt) != SHM_OK || loff < 0) return reply_error(h, SHM_ERR_PARSE, "LIMIT 변환 실패");
            i += 2;
        }
        else
        {
            return reply_error(h, SHM_ERR_PARSE, "알 수 없는 옵션");
        }
    }
    if (zh_score_empty(mn, mnx, mx, mxx)) return reply_array(h, 0);

    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);

    zh = zh_hdr(h, hdr_off);
    arr = reply_array(h, 0);
    if (!arr)
    {
        zh_unlock(h, hdr_off);
        return zh_err(h, SHM_ERR_NOMEM);
    }
    cur = rev ? zh_last_le(h, zh, mx, mxx) : zh_first_ge(h, zh, mn, mnx);
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || !zh_node_valid(h, cur, 0)) goto corrupt;
        const ZHNode *n = zh_node(h, cur);

        if (rev ? (mnx ? n->score <= mn : n->score < mn) : (mxx ? n->score >= mx : n->score > mx)) break;
        if (skipped < loff)
        {
            skipped++;
        }
        else
        {
            if (lcnt >= 0 && filled >= lcnt) break;
            if (zh_arr_add_triple(h, arr, n))
            {
                zh_unlock(h, hdr_off);
                reply_free(arr);
                return zh_err(h, SHM_ERR_NOMEM);
            }
            filled++;
        }
        cur = rev ? n->backward_offset : n->forward[0];
    }
    zh_unlock(h, hdr_off);
    return arr;
corrupt:
    zh_unlock(h, hdr_off);
    reply_free(arr);
    return zh_err(h, SHM_ERR_CORRUPT);
}

s_replyObject *cmd_zhcount(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    double mn, mx;
    int mnx, mxx, rc;
    int64_t cnt = 0;
    uint64_t hdr_off, cur;

    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZHCOUNT key min max");
    if (zh_parse_bound(args[2], &mn, &mnx) != SHM_OK || zh_parse_bound(args[3], &mx, &mxx) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "min/max 변환 실패");
    if (zh_score_empty(mn, mnx, mx, mxx)) return reply_integer(h, 0);

    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);

    cur = zh_first_ge(h, zh_hdr(h, hdr_off), mn, mnx);
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || !zh_node_valid(h, cur, 0)) goto corrupt;
        const ZHNode *n = zh_node(h, cur);

        if (mxx ? n->score >= mx : n->score > mx) break;
        cnt++;
        cur = n->forward[0];
    }
    zh_unlock(h, hdr_off);
    return reply_integer(h, cnt);
corrupt:
    zh_unlock(h, hdr_off);
    return zh_err(h, SHM_ERR_CORRUPT);
}

/* ============================================================
 * ZHGETALL / ZHKEYS / ZHVALS key (score 오름차순)
 * ============================================================ */
enum
{
    ZH_DUMP_ALL,
    ZH_DUMP_KEYS,
    ZH_DUMP_VALS
};

static s_replyObject *zhdump_impl(MRedisHandle *h, string_t *args[], uint32_t argc, int mode, const char *usage)
{
    uint64_t hdr_off, cur;
    s_replyObject *arr;
    const ZHHeader *zh;
    int rc;

    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, usage);
    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);

    zh = zh_hdr(h, hdr_off);
    size_t mult = (mode == ZH_DUMP_ALL) ? 3u : 1u;
    if (zh->length > SIZE_MAX / mult / sizeof(s_replyObject *))
    {
        zh_unlock(h, hdr_off);
        return zh_err(h, SHM_ERR_OVERFLOW);
    }
    arr = reply_array(h, (size_t)zh->length * mult);
    if (!arr)
    {
        zh_unlock(h, hdr_off);
        return zh_err(h, SHM_ERR_NOMEM);
    }
    cur = zh_node(h, zh->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || !zh_node_valid(h, cur, 0)) goto corrupt;
        const ZHNode *n = zh_node(h, cur);
        int bad;

        if (mode == ZH_DUMP_ALL) bad = zh_arr_add_triple(h, arr, n);
        else if (mode == ZH_DUMP_KEYS) bad = zh_arr_add_str(h, arr, zhn_field(h, n), n->field_len);
        else bad = zh_arr_add_str(h, arr, zhn_value(h, n), n->val_len);
        if (bad)
        {
            zh_unlock(h, hdr_off);
            reply_free(arr);
            return zh_err(h, SHM_ERR_NOMEM);
        }
        cur = n->forward[0];
    }
    zh_unlock(h, hdr_off);
    return arr;
corrupt:
    zh_unlock(h, hdr_off);
    reply_free(arr);
    return zh_err(h, SHM_ERR_CORRUPT);
}

s_replyObject *cmd_zhgetall(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhdump_impl(h, args, argc, ZH_DUMP_ALL, "usage: ZHGETALL key");
}

s_replyObject *cmd_zhkeys(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhdump_impl(h, args, argc, ZH_DUMP_KEYS, "usage: ZHKEYS key");
}

s_replyObject *cmd_zhvals(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhdump_impl(h, args, argc, ZH_DUMP_VALS, "usage: ZHVALS key");
}

/* ============================================================
 * ZHPOPMIN / ZHPOPMAX key [count]
 * 전체 응답 조립 성공 후 일괄 삭제 (중간 NOMEM/손상 시 데이터 유실 차단)
 * ============================================================ */
static s_replyObject *zhpop_impl(MRedisHandle *h, string_t *args[], uint32_t argc, int from_min)
{
    int64_t count = 1;
    uint64_t hdr_off;
    s_replyObject *arr;
    int rc;

    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, from_min ? "usage: ZHPOPMIN key [count]" : "usage: ZHPOPMAX key [count]");
    if (argc >= 3 && (zh_parse_i64(args[2], &count) != SHM_OK || count <= 0)) return reply_error(h, SHM_ERR_INVAL, "count > 0 필요");

    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);

    if ((uint64_t)count > zh_hdr(h, hdr_off)->length) count = (int64_t)zh_hdr(h, hdr_off)->length;
    if (count == 0)
    {
        zh_unlock(h, hdr_off);
        return reply_array(h, 0);
    }
    if ((uint64_t)count > SIZE_MAX / 3u / sizeof(s_replyObject *) || (uint64_t)count > SIZE_MAX / sizeof(uint64_t))
    {
        zh_unlock(h, hdr_off);
        return zh_err(h, SHM_ERR_OVERFLOW);
    }

    uint64_t *nodes = (uint64_t *)malloc((size_t)count * sizeof(uint64_t));
    arr = nodes ? reply_array(h, (size_t)count * 3u) : NULL;
    if (!nodes || !arr)
    {
        free(nodes);
        reply_free(arr);
        zh_unlock(h, hdr_off);
        return zh_err(h, SHM_ERR_NOMEM);
    }

    int64_t filled = 0;
    const ZHHeader *zh = zh_hdr(h, hdr_off);
    uint64_t cur = from_min ? zh_node(h, zh->head_offset)->forward[0] : zh->tail_offset;
    uint64_t previous = OFFSET_NULL;
    while (cur != OFFSET_NULL && filled < count)
    {
        if (!zh_node_valid(h, cur, 0))
        {
            free(nodes);
            reply_free(arr);
            zh_unlock(h, hdr_off);
            return zh_err(h, SHM_ERR_CORRUPT);
        }
        const ZHNode *n = zh_node(h, cur);
        if ((from_min ? n->backward_offset : n->forward[0]) != previous) goto corrupt;
        previous = cur;
        uint64_t dlen = (uint64_t)n->field_len + (uint64_t)n->val_len;
        if (dlen > 0 && !zh_mapped(h, n->data_offset, dlen))
        {
            free(nodes);
            reply_free(arr);
            zh_unlock(h, hdr_off);
            return zh_err(h, SHM_ERR_CORRUPT);
        }
        if (zh_arr_add_triple(h, arr, n))
        {
            free(nodes);
            reply_free(arr);
            zh_unlock(h, hdr_off);
            return zh_err(h, SHM_ERR_NOMEM);
        }
        nodes[filled++] = cur;
        cur = from_min ? n->forward[0] : n->backward_offset;
    }

    if (filled != count) goto corrupt;
    for (int64_t i = 0; i < filled; i++)
        if (zh_remove_node(h, hdr_off, nodes[i]) != SHM_OK) goto corrupt;
    free(nodes);
    zh_unlock(h, hdr_off);
    return arr;
corrupt:
    free(nodes);
    reply_free(arr);
    zh_unlock(h, hdr_off);
    return reply_error(h, SHM_ERR_CORRUPT, "invalid POP selection");
}

s_replyObject *cmd_zhpopmin(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhpop_impl(h, args, argc, 1);
}

s_replyObject *cmd_zhpopmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhpop_impl(h, args, argc, 0);
}

/* ============================================================
 * drop
 * ① bucket lock → ZHHeader.mutex lock → NameEntry 체인에서 제거 → bucket unlock
 * ② 모든 노드 / bucket 배열 / sentinel / 헤더 해제
 * ============================================================ */
int drop_zhset(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx;
    BucketEntry *bk;
    uint64_t prev = OFFSET_NULL, ne_off, hdr_off, cur;
    NameEntry *ne;
    ZHHeader *zh;

    if (klen == 0) return SHM_ERR_INVAL;
    idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    bk = core_get_bucket(h, idx);

    if (bucket_lock_find(h, idx, key, klen, ENTRY_ZHSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    ne = (NameEntry *)OFF2PTR(h, ne_off);
    hdr_off = ne->data_offset;
    /* 버킷 락 보유 중 헤더 락 확보 -> 잠금 실패 시 이름 보존, 동시 커맨드 UAF 차단 */
    if (zh_lock(h, hdr_off) != SHM_OK)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }
    zh = zh_hdr(h, hdr_off);
    uint64_t last = OFFSET_NULL, seen = 0;
    for (uint64_t off = zh_node(h, zh->head_offset)->forward[0]; off != OFFSET_NULL; off = zh_node(h, off)->forward[0])
    {
        if (++seen > zh->length || !zh_node_valid(h, off, 0) || zh_node(h, off)->backward_offset != last) goto corrupt;
        last = off;
    }
    if (seen != zh->length || last != zh->tail_offset) goto corrupt;
    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    zh = zh_hdr(h, hdr_off);
    cur = zh_node(h, zh->head_offset)->forward[0];
    while (cur != OFFSET_NULL)
    {
        uint64_t nx = zh_node(h, cur)->forward[0];
        zh_node_free(h, cur);
        cur = nx;
    }
    heap_free(h, zh->bucket_offset);
    heap_free(h, zh->head_offset);
    pthread_mutex_unlock(&zh->mutex);
    pthread_mutex_destroy(&zh->mutex);
    heap_free(h, hdr_off);

    LOG_TRACE("DEL(ZHSET): '%.*s'", klen, (const char *)key);
    return SHM_OK;
corrupt:
    zh_unlock(h, hdr_off);
    bucket_unlock(h, idx);
    return SHM_ERR_CORRUPT;
}

s_replyObject *cmd_zhdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    int rc;

    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: ZHDROP key");
    rc = drop_zhset(h, args[1]->ptr, args[1]->len);
    if (rc == SHM_ERR_NOT_FOUND)
    {
        /* 다른 타입으로 존재하는 key 인지 구분해서 알려준다 */
        uint32_t idx = (uint32_t)(mredis_hash(args[1]->ptr, args[1]->len) % ((MRedisHeader *)(h->base))->hash_table_size);
        uint64_t any;

        if (bucket_lock_find(h, idx, args[1]->ptr, args[1]->len, 0, NULL, &any) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "store lock failed; offline recovery required");
        bucket_unlock(h, idx);
        if (any != OFFSET_NULL) return zh_err(h, SHM_ERR_KEY_EXISTS);
    }
    return rc == SHM_OK ? reply_ok(h) : zh_err(h, rc);
}

/* ── 구간 삭제: 인자를 모두 검증한 뒤 해당 key 의 쓰기 락으로 처리 ── */
typedef struct
{
    double value;
    int infinity, exclusive;
} RRemBound;
typedef struct
{
    int by_rank;
    int64_t start, stop;
    uint64_t first, last;
    RRemBound min, max;
} RRemSpec;
static int rr_i64(const string_t *arg, int64_t *out)
{
    char text[32], *end;
    if (!arg->len || arg->len >= sizeof(text)) return SHM_ERR_PARSE;
    for (uint32_t i = 0; i < arg->len; i++)
        if ((arg->ptr[i] < '0' || arg->ptr[i] > '9') && (i || (arg->ptr[i] != '-' && arg->ptr[i] != '+'))) return SHM_ERR_PARSE;
    memcpy(text, arg->ptr, arg->len);
    text[arg->len] = 0;
    errno = 0;
    long long value = strtoll(text, &end, 10);
    if (errno == ERANGE || end != text + arg->len || end == text) return SHM_ERR_PARSE;
    *out = (int64_t)value;
    return SHM_OK;
}
static int rr_bound(const string_t *arg, RRemBound *out)
{
    string_t value = *arg;
    memset(out, 0, sizeof(*out));
    if (value.len && (value.ptr[0] == '(' || value.ptr[0] == '['))
    {
        out->exclusive = value.ptr[0] == '(';
        value.ptr++;
        value.len--;
    }
    if ((value.len == 4 && !strncasecmp(value.ptr, "-inf", 4)) || (value.len == 4 && !strncasecmp(value.ptr, "+inf", 4)) || (value.len == 3 && !strncasecmp(value.ptr, "inf", 3)))
    {
        out->infinity = value.ptr[0] == '-' ? -1 : 1;
        return SHM_OK;
    }

    char text[128], *end;
    if (!value.len || value.len >= sizeof(text)) return SHM_ERR_PARSE;
    for (uint32_t i = 0; i < value.len; i++)
        if ((unsigned char)value.ptr[i] <= ' ' || (unsigned char)value.ptr[i] == 127) return SHM_ERR_PARSE;
    memcpy(text, value.ptr, value.len);
    text[value.len] = 0;
    errno = 0;
    double number = strtod(text, &end);
    if (errno == ERANGE || end != text + value.len || end == text || !isfinite(number)) return SHM_ERR_PARSE;
    out->value = number;
    return SHM_OK;
}
static int rr_parse(string_t **args, uint32_t argc, int by_rank, RRemSpec *spec)
{
    memset(spec, 0, sizeof(*spec));
    if (argc != 4) return SHM_ERR_ARGC;
    if (!args[1]->len) return SHM_ERR_INVAL;
    spec->by_rank = by_rank;
    if (by_rank)
    {
        if (rr_i64(args[2], &spec->start) != SHM_OK || rr_i64(args[3], &spec->stop) != SHM_OK) return SHM_ERR_PARSE;
    }
    else if (rr_bound(args[2], &spec->min) != SHM_OK || rr_bound(args[3], &spec->max) != SHM_OK) return SHM_ERR_PARSE;
    return SHM_OK;
}
static int rr_limits(RRemSpec *spec, uint64_t count)
{
    if (count > INT64_MAX) return SHM_ERR_CORRUPT;
    if (!count) return 0;
    if (!spec->by_rank) return 1;
    int64_t length = (int64_t)count;
    int64_t first = spec->start < 0 ? length + spec->start : spec->start;
    int64_t last = spec->stop < 0 ? length + spec->stop : spec->stop;
    if (first < 0) first = 0;
    if (last >= length) last = length - 1;
    if (first > last || first >= length || last < 0) return 0;
    spec->first = (uint64_t)first;
    spec->last = (uint64_t)last;
    return 1;
}
static int rr_selected(const RRemSpec *spec, uint64_t rank, double score)
{
    if (spec->by_rank) return rank >= spec->first && rank <= spec->last;
    int lo = spec->min.infinity ? -spec->min.infinity : (score > spec->min.value) - (score < spec->min.value);
    int hi = spec->max.infinity ? -spec->max.infinity : (score > spec->max.value) - (score < spec->max.value);
    if (spec->min.infinity && isinf(score) && ((score < 0) ? -1 : 1) == spec->min.infinity) lo = 0;
    if (spec->max.infinity && isinf(score) && ((score < 0) ? -1 : 1) == spec->max.infinity) hi = 0;
    return (lo > 0 || (!lo && !spec->min.exclusive)) && (hi < 0 || (!hi && !spec->max.exclusive));
}

static s_replyObject *zhremrange(MRedisHandle *h, string_t **args, uint32_t argc, int by_rank)
{
    RRemSpec spec;
    int rc = rr_parse(args, argc, by_rank, &spec);
    if (rc != SHM_OK) return reply_error(h, rc, by_rank ? "usage: ZHREMRANGEBYRANK key start stop" : "usage: ZHREMRANGEBYSCORE key min max");
    uint64_t offset;
    rc = zh_acquire(h, args[1]->ptr, args[1]->len, 0, &offset);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return zh_err(h, rc);
    ZHHeader *header = zh_hdr(h, offset);
    rc = mredis_resync_mapping(h);
    if (rc == SHM_OK) rc = rr_limits(&spec, header->length);
    uint64_t rank = 0, removed = 0;
    uint64_t current = zh_node(h, header->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    if (rc > 0) while (current != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, current) || !zh_node_valid(h, current, 0)) goto corrupt;
        ZHNode *node = zh_node(h, current);
        uint64_t next = node->forward[0];
        if (rr_selected(&spec, rank, node->score))
        {
            if (zh_remove_node(h, offset, current) != SHM_OK) goto corrupt;
            removed++;
        }
        current = next;
        rank++;
    }
    zh_unlock(h, offset);
    return rc < 0 ? zh_err(h, rc) : reply_integer(h, (int64_t)removed);
corrupt:
    zh_unlock(h, offset);
    return zh_err(h, SHM_ERR_CORRUPT);
}

s_replyObject *cmd_zhremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhremrange(h, args, argc, 1);
}

s_replyObject *cmd_zhremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zhremrange(h, args, argc, 0);
}
