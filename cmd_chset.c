#include "mredis_command.h"
/*
 * cmd_chset.c — score 정렬 + 스키마(field id) + sparse value row, 청크 리스트 저장
 *
 * 락 규칙 (ZHSET 과 동일):
 *   모든 커맨드는 ch_acquire() 로 "bucket 잠금 → NameEntry 조회/생성 →
 *   CHHeader.mutex 잠금 → bucket 해제" 순서로 진입한다.
 *   [RACE] drop_chset() 도 bucket → 헤더 순서로 잠근 뒤 NameEntry 를 제거한다.
 *   실행 중인 커맨드가 쥔 헤더는 해제되지 않는다.
 *   헤더 mutex 보유 중에는 bucket mutex 를 다시 잡지 않는다.
 *
 * 불변식: 리스트의 모든 청크는 count >= 1, 청크 내/청크 간 score 오름차순, score 유일.
 */
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdio.h>
#include <errno.h>
#include <pthread.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "container_lock_hooks.h"
#include "cmd_chset.h"
#include "cmdjson_chset.h"
#include "field_schema.h"

/* ── 접근자 / 할당 ───────────────────────────────────────── */
static inline CHHeader *ch_hdr(MRedisHandle *h, uint64_t off)
{
    return (CHHeader *)OFF2PTR(h, off);
}

static inline CHChunk *ch_ck(MRedisHandle *h, uint64_t off)
{
    return (CHChunk *)OFF2PTR(h, off);
}

/* heap_alloc guarantees its returned region is mapped, with a fixed base. */
static uint64_t ch_alloc(MRedisHandle *h, uint64_t size)
{
    uint64_t off = heap_alloc(h, size);

    return off;
}

static s_replyObject *ch_err(MRedisHandle *h, int rc)
{
    return reply_error(h, rc, mredis_strerror(rc));
}

static int ch_parse_u64(const string_t *s, uint64_t *out)
{
    uint64_t v = 0;

    if (s->len == 0 || s->len > 20) return SHM_ERR_PARSE;
    for (uint32_t i = 0; i < s->len; i++)
    {
        unsigned c = (unsigned char)s->ptr[i];

        if (c < '0' || c > '9') return SHM_ERR_PARSE;
        if (v > (UINT64_MAX - (c - '0')) / 10) return SHM_ERR_PARSE;
        v = v * 10 + (c - '0');
    }
    *out = v;
    return SHM_OK;
}

/* ── 스키마 (공통 모듈 사용) ─────────────────────────────── */
typedef FsEnt SchField;
static const FsAdapter g_ch_fs;

static int schema_load(MRedisHandle *h, uint64_t off,
                       SchField *out, uint32_t max_out, uint32_t *out_n)
{
    return fs_parse(&g_ch_fs, h, off, out, max_out, out_n);
}

static int schema_intern(MRedisHandle *h, uint64_t off,
                         const char *name, uint32_t nlen)
{
    return fs_intern(&g_ch_fs, h, off, name, nlen);
}

static int schema_find(MRedisHandle *h, uint64_t off,
                       const char *name, uint32_t nlen)
{
    SchField f[CHSET_MAX_FIELD];
    uint32_t n = 0;

    if (nlen == 0 || schema_load(h, off, f, CHSET_MAX_FIELD, &n) != SHM_OK) return -1;
    for (uint32_t i = 0; i < n; i++)
        if (f[i].len == nlen && memcmp(f[i].name, name, nlen) == 0) return (int)i;
    return -1;
}

/* ── row: [np:u32][id:u32][vlen:u32][value…]… ────────────── */
typedef FsRowPair RowPair;

static uint64_t row_pack(MRedisHandle *h, const RowPair *pairs, uint32_t n,
                         uint32_t *out_bytes, uint64_t reuse_off, uint32_t reuse_bytes)
{
    uint64_t need = 4;
    for (uint32_t i = 0; i < n; i++)
        need += 8ULL + pairs[i].vlen;
    if (need > UINT32_MAX) return OFFSET_NULL;

    /* row_merge snapshots every value before an existing row is overwritten. */
    uint64_t off = reuse_off;
    if (off == OFFSET_NULL || need != reuse_bytes)
    {
        off = heap_alloc(h, need);
        if (off == OFFSET_NULL) return OFFSET_NULL;
        /* heap_alloc returns a mapped region; base never moves. */
    }

    uint8_t *p = (uint8_t *)OFF2PTR(h, off);
    uint32_t np = n;
    memcpy(p, &np, 4);
    p += 4;
    for (uint32_t i = 0; i < n; i++)
    {
        memcpy(p, &pairs[i].id, 4);
        p += 4;
        memcpy(p, &pairs[i].vlen, 4);
        p += 4;
        if (pairs[i].vlen)
        {
            memcpy(p, pairs[i].vptr, pairs[i].vlen);
            p += pairs[i].vlen;
        }
    }
    if (out_bytes) *out_bytes = (uint32_t)need;
    return off;
}

/* 같은 길이면 old_off 재사용. 다른 길이면 호출자가 교체 후 old_off 해제. */
static uint64_t row_merge(MRedisHandle *h,
                          uint64_t old_off, uint32_t old_bytes,
                          const RowPair *add, uint32_t nadd,
                          uint32_t *out_bytes, uint32_t *out_np, int *error)
{
    RowPair oldp[CHSET_MAX_FIELD];
    uint32_t nold = 0;
    *error = SHM_ERR_NOMEM;
    if (old_off != OFFSET_NULL || old_bytes)
    {
        if (fs_read_row(h, old_off, old_bytes, oldp, CHSET_MAX_FIELD, &nold) != SHM_OK)
        {
            *error = SHM_ERR_CORRUPT;
            return OFFSET_NULL;
        }
    }

    RowPair merged[CHSET_MAX_FIELD];
    uint32_t nm = 0;
    for (uint32_t i = 0; i < nold; i++)
        merged[nm++] = oldp[i];

    for (uint32_t i = 0; i < nadd; i++)
    {
        int found = 0;
        for (uint32_t j = 0; j < nm; j++)
        {
            if (merged[j].id == add[i].id)
            {
                merged[j] = add[i];
                found = 1;
                break;
            }
        }
        if (!found)
        {
            if (nm >= CHSET_MAX_FIELD) break;
            merged[nm++] = add[i];
        }
    }

    /* 값 임시 복사 */
    size_t tsz = 0;
    for (uint32_t i = 0; i < nm; i++)
    {
        if (merged[i].vlen > SIZE_MAX - tsz) return OFFSET_NULL;
        tsz += merged[i].vlen;
    }
    if ((uint64_t)tsz > UINT32_MAX - 4ULL - 8ULL * nm) return OFFSET_NULL;
    char *tmp = (char *)malloc(tsz ? tsz : 1);
    if (!tmp) return OFFSET_NULL;
    char *tp = tmp;
    RowPair copy[CHSET_MAX_FIELD];
    for (uint32_t i = 0; i < nm; i++)
    {
        copy[i].id = merged[i].id;
        copy[i].vlen = merged[i].vlen;
        copy[i].vptr = tp;
        if (merged[i].vlen)
        {
            memcpy(tp, merged[i].vptr, merged[i].vlen);
            tp += merged[i].vlen;
        }
    }

    uint32_t nbytes = 0;
    uint64_t noff = row_pack(h, copy, nm, &nbytes, old_off, old_bytes);
    free(tmp);
    if (noff == OFFSET_NULL) return OFFSET_NULL;
    *out_bytes = nbytes;
    *out_np = nm;
    return noff;
}

/* ── 청크 리스트 ─────────────────────────────────────────── */
static uint32_t ck_lower_bound(const CHChunk *c, uint64_t score)
{
    uint32_t lo = 0, hi = c->count;

    while (lo < hi)
    {
        uint32_t mid = lo + (hi - lo) / 2;

        if (c->e[mid].score < score) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}

/* score 이상인 첫 entry 의 위치. 없으면 0 */
static int ch_chunk_valid(MRedisHandle *h, uint64_t off)
{
    if (off % _Alignof(CHChunk) || !mredis_data_range_valid(h, off, sizeof(CHChunk))) return 0;
    const CHChunk *c = ch_ck(h, off);
    return c->count && c->count <= CHSET_CHUNK;
}

static int ch_links_valid(MRedisHandle *h, const CHHeader *hd, uint64_t off)
{
    if (!ch_chunk_valid(h, off)) return 0;
    const CHChunk *c = ch_ck(h, off);
    if (c->prev_offset == OFFSET_NULL && off != hd->chunk_head) return 0;
    if (c->next_offset == OFFSET_NULL && off != hd->chunk_tail) return 0;
    return (c->prev_offset == OFFSET_NULL || (ch_chunk_valid(h, c->prev_offset) &&
            ch_ck(h, c->prev_offset)->next_offset == off)) &&
           (c->next_offset == OFFSET_NULL || (ch_chunk_valid(h, c->next_offset) &&
            ch_ck(h, c->next_offset)->prev_offset == off));
}

static int ch_header_valid(MRedisHandle *h, const CHHeader *hd)
{
    if (!hd->count) return !hd->chunk_count && hd->chunk_head == OFFSET_NULL && hd->chunk_tail == OFFSET_NULL;
    return hd->chunk_count && hd->chunk_count <= hd->count && hd->chunk_count <= h->size / sizeof(CHChunk) &&
           ch_links_valid(h, hd, hd->chunk_head) && ch_links_valid(h, hd, hd->chunk_tail) &&
           ch_ck(h, hd->chunk_head)->prev_offset == OFFSET_NULL && ch_ck(h, hd->chunk_tail)->next_offset == OFFSET_NULL;
}

static int ch_lower(MRedisHandle *h, const CHHeader *hd, uint64_t s,
                    uint64_t *co, uint32_t *ix)
{
    const CHChunk *f, *t, *c;
    uint64_t cur, lo, hi;

    if (hd->chunk_head == OFFSET_NULL) return 0;
    t = ch_ck(h, hd->chunk_tail);
    hi = t->e[t->count - 1].score;
    if (hi < s) return 0;
    f = ch_ck(h, hd->chunk_head);
    lo = f->e[0].score;
    if (lo >= s)
    {
        *co = hd->chunk_head;
        *ix = 0;
        return 1;
    }
    /* lo < s <= hi : 가까운 쪽 끝에서 탐색 */
    if (s - lo <= hi - s)
    {
        cur = hd->chunk_head;
        for (;;)
        {
            if (!ch_links_valid(h, hd, cur)) return SHM_ERR_CORRUPT;
            c = ch_ck(h, cur);
            if (c->e[c->count - 1].score >= s || c->next_offset == OFFSET_NULL) break;
            cur = c->next_offset;
        }
    }
    else
    {
        cur = hd->chunk_tail;
        for (;;)
        {
            if (!ch_links_valid(h, hd, cur)) return SHM_ERR_CORRUPT;
            c = ch_ck(h, cur);
            if (c->prev_offset == OFFSET_NULL) break;
            const CHChunk *p = ch_ck(h, c->prev_offset);

            if (p->e[p->count - 1].score >= s) cur = c->prev_offset;
            else break;
        }
    }
    *co = cur;
    *ix = ck_lower_bound(ch_ck(h, cur), s);
    if (*ix >= ch_ck(h, cur)->count) return SHM_ERR_CORRUPT;
    return 1;
}

/* score 이하인 마지막 entry 의 위치. 없으면 0 */
static int ch_last_le(MRedisHandle *h, const CHHeader *hd, uint64_t s,
                      uint64_t *co, uint32_t *ix)
{
    const CHChunk *t;
    uint64_t c0;
    uint32_t i0;

    if (hd->chunk_head == OFFSET_NULL) return 0;
    t = ch_ck(h, hd->chunk_tail);
    if (t->e[t->count - 1].score <= s)
    {
        *co = hd->chunk_tail;
        *ix = t->count - 1;
        return 1;
    }
    /* s < 마지막 score 이므로 s+1 은 오버플로하지 않는다 */
    int found = ch_lower(h, hd, s + 1, &c0, &i0);
    if (found <= 0) return found;
    if (i0 > 0)
    {
        *co = c0;
        *ix = i0 - 1;
        return 1;
    }
    if (ch_ck(h, c0)->prev_offset == OFFSET_NULL) return 0;
    *co = ch_ck(h, c0)->prev_offset;
    *ix = ch_ck(h, *co)->count - 1;
    return 1;
}

static uint64_t ck_new(MRedisHandle *h)
{
    uint64_t off = ch_alloc(h, sizeof(CHChunk));
    CHChunk *c;

    if (off == OFFSET_NULL) return OFFSET_NULL;
    c = ch_ck(h, off);
    memset(c, 0, sizeof(*c));
    c->prev_offset = OFFSET_NULL;
    c->next_offset = OFFSET_NULL;
    return off;
}

/* c 뒤에 n 을 연결 (c == OFFSET_NULL 이면 리스트가 비어 있다) */
static void ck_link_after(MRedisHandle *h, uint64_t hdr, uint64_t c, uint64_t n)
{
    CHHeader *hd = ch_hdr(h, hdr);
    CHChunk *nc = ch_ck(h, n);

    if (c == OFFSET_NULL)
    {
        nc->prev_offset = OFFSET_NULL;
        nc->next_offset = OFFSET_NULL;
        hd->chunk_head = hd->chunk_tail = n;
    }
    else
    {
        CHChunk *cc = ch_ck(h, c);

        nc->prev_offset = c;
        nc->next_offset = cc->next_offset;
        if (cc->next_offset != OFFSET_NULL) ch_ck(h, cc->next_offset)->prev_offset = n;
        else hd->chunk_tail = n;
        cc->next_offset = n;
    }
    hd->chunk_count++;
}

static void ck_unlink_free(MRedisHandle *h, uint64_t hdr, uint64_t c)
{
    CHHeader *hd = ch_hdr(h, hdr);
    CHChunk *cc = ch_ck(h, c);

    if (cc->prev_offset != OFFSET_NULL) ch_ck(h, cc->prev_offset)->next_offset = cc->next_offset;
    else hd->chunk_head = cc->next_offset;
    if (cc->next_offset != OFFSET_NULL) ch_ck(h, cc->next_offset)->prev_offset = cc->prev_offset;
    else hd->chunk_tail = cc->prev_offset;
    hd->chunk_count--;
    heap_free(h, c);
}

/*
 * 새 score 삽입 (이미 존재하지 않는 score). 성공 시 hd->count++.
 * 실패 시 리스트는 변하지 않는다 (호출자가 row 를 해제한다).
 */
static int ch_insert(MRedisHandle *h, uint64_t hdr, const CHEntry *ent)
{
    uint64_t co = OFFSET_NULL;
    uint32_t ix = 0;
    int found = ch_lower(h, ch_hdr(h, hdr), ent->score, &co, &ix);
    CHChunk *c;

    if (found < 0) return found;
    if (!found)
    { /* 맨 끝에 추가 */
        uint64_t tail = ch_hdr(h, hdr)->chunk_tail;

        if (tail != OFFSET_NULL && ch_ck(h, tail)->count < CHSET_CHUNK)
        {
            c = ch_ck(h, tail);
            c->e[c->count++] = *ent;
        }
        else
        {
            uint64_t n = ck_new(h);

            if (n == OFFSET_NULL) return SHM_ERR_NOMEM;
            ck_link_after(h, hdr, ch_hdr(h, hdr)->chunk_tail, n);
            c = ch_ck(h, n);
            c->e[0] = *ent;
            c->count = 1;
        }
        ch_hdr(h, hdr)->count++;
        return SHM_OK;
    }

    c = ch_ck(h, co);
    if (c->count >= CHSET_CHUNK)
    { /* 가득 참 → 반으로 분할 */
        uint64_t n = ck_new(h);
        uint32_t half = CHSET_CHUNK / 2;
        CHChunk *nc;

        if (n == OFFSET_NULL) return SHM_ERR_NOMEM;
        c = ch_ck(h, co);
        nc = ch_ck(h, n);
        memcpy(nc->e, &c->e[half], (CHSET_CHUNK - half) * sizeof(CHEntry));
        nc->count = CHSET_CHUNK - half;
        c->count = half;
        ck_link_after(h, hdr, co, n);
        if (ix > half)
        {
            co = n;
            ix -= half;
            c = ch_ck(h, co);
        }
    }
    if (ix < c->count) memmove(&c->e[ix + 1], &c->e[ix], (c->count - ix) * sizeof(CHEntry));
    c->e[ix] = *ent;
    c->count++;
    ch_hdr(h, hdr)->count++;
    return SHM_OK;
}

/* entry 하나를 목록에서 제거 (row 는 호출자가 해제). 청크가 비면 해제, 성기면 합친다 */
static void ch_remove_at(MRedisHandle *h, uint64_t hdr, uint64_t co, uint32_t ix)
{
    CHChunk *c = ch_ck(h, co);
    const uint32_t merge_max = CHSET_CHUNK * 3 / 4;

    if (ix + 1 < c->count) memmove(&c->e[ix], &c->e[ix + 1], (c->count - ix - 1) * sizeof(CHEntry));
    c->count--;
    ch_hdr(h, hdr)->count--;

    if (c->count == 0)
    {
        ck_unlink_free(h, hdr, co);
        return;
    }
    if (c->count >= CHSET_CHUNK / 4) return;
    if (c->next_offset != OFFSET_NULL)
    {
        CHChunk *nx = ch_ck(h, c->next_offset);

        if (c->count + nx->count <= merge_max)
        {
            memcpy(&c->e[c->count], nx->e, nx->count * sizeof(CHEntry));
            c->count += nx->count;
            ck_unlink_free(h, hdr, c->next_offset);
            return;
        }
    }
    if (c->prev_offset != OFFSET_NULL)
    {
        CHChunk *pv = ch_ck(h, c->prev_offset);

        if (pv->count + c->count <= merge_max)
        {
            memcpy(&pv->e[pv->count], c->e, c->count * sizeof(CHEntry));
            pv->count += c->count;
            ck_unlink_free(h, hdr, co);
        }
    }
}

/* ── 키 생성 / 획득 ──────────────────────────────────────── */
static int ch_walk_rows(MRedisHandle *h, uint64_t hdr, FsRowFn fn, void *ctx, int check_values)
{
    CHHeader *hd = ch_hdr(h, hdr);
    uint64_t cur = hd->chunk_head, prev = OFFSET_NULL;
    uint64_t chunks = 0, rows = 0;
    while (cur != OFFSET_NULL)
    {
        if (++chunks > hd->chunk_count || cur % _Alignof(CHChunk) ||
            !mredis_data_range_valid(h, cur, sizeof(CHChunk))) return SHM_ERR_CORRUPT;
        const CHChunk *c = ch_ck(h, cur);
        if (c->prev_offset != prev || !c->count || c->count > CHSET_CHUNK ||
            c->count > hd->count - rows) return SHM_ERR_CORRUPT;
        if (check_values) for (uint32_t i = 0; i < c->count; i++)
        {
            const CHEntry *entry = &c->e[i];
            if (entry->row_bytes < 4 || !mredis_data_range_valid(h, entry->row_offset, entry->row_bytes)) return SHM_ERR_CORRUPT;
            if (fn) fn(OFF2PTR(h, entry->row_offset), entry->row_bytes, ctx);
        }
        rows += c->count;
        prev = cur;
        cur = c->next_offset;
    }
    return prev == hd->chunk_tail && rows == hd->count && chunks == hd->chunk_count ? SHM_OK : SHM_ERR_CORRUPT;
}

static int ch_lock(MRedisHandle *h, uint64_t off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (off == OFFSET_NULL || off % 8 || off < start ||
        off > mapped || sizeof(CHHeader) > mapped - off) return mredis_lock_failure();
    CHHeader *hd = ch_hdr(h, off);
    CONTAINER_HOOK("CHSET_WAIT", h, off);
    int rc = pthread_mutex_lock(&hd->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&hd->mutex);
        return mredis_lock_failure();
    }
    CONTAINER_HOOK("CHSET_LOCKED", h, off);
    if (mredis_resync_mapping(h) != SHM_OK || !ch_header_valid(h, hd))
    {
        pthread_mutex_unlock(&ch_hdr(h, off)->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static void ch_unlock(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&ch_hdr(h, off)->mutex);
}

/* bucket 잠긴 상태에서 호출 */
static int ch_create_locked(MRedisHandle *h, BucketEntry *bk,
                            const void *key, uint32_t klen, uint64_t *out_hdr)
{
    uint64_t hdr = ch_alloc(h, sizeof(CHHeader)), ne_off;
    CHHeader *hd;
    pthread_mutexattr_t ma;

    if (hdr == OFFSET_NULL) return SHM_ERR_NOMEM;
    hd = ch_hdr(h, hdr);
    memset(hd, 0, sizeof(*hd));
    hd->chunk_head = hd->chunk_tail = OFFSET_NULL;
    hd->schema_offset = OFFSET_NULL;

    pthread_mutexattr_init(&ma);
    pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
    pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
    if (pthread_mutex_init(&hd->mutex, &ma) != 0)
    {
        pthread_mutexattr_destroy(&ma);
        heap_free(h, hdr);
        return SHM_ERR;
    }
    pthread_mutexattr_destroy(&ma);

    ne_off = nameentry_alloc(h, key, klen, ENTRY_CHSET, hdr);
    if (ne_off == OFFSET_NULL)
    {
        pthread_mutex_destroy(&ch_hdr(h, hdr)->mutex);
        heap_free(h, hdr);
        return SHM_ERR_NOMEM;
    }
    CONTAINER_HOOK("CHSET_LOOKUP", h, hdr);
    int rc = ch_lock(h, hdr);
    if (rc != SHM_OK)
    {
        nameentry_free(h, ne_off);
        pthread_mutex_destroy(&ch_hdr(h, hdr)->mutex);
        heap_free(h, hdr);
        return rc;
    }
    ((NameEntry *)OFF2PTR(h, ne_off))->next_offset = bk->head_offset;
    bk->head_offset = ne_off;
    *out_hdr = hdr;
    return SHM_OK;
}

/*
 * 성공(SHM_OK) 시 CHHeader.mutex 가 잠긴 채로 반환 (호출자가 ch_unlock).
 * SHM_ERR_NOT_FOUND: key 없음 (create=0) / SHM_ERR_KEY_EXISTS: 다른 타입
 */
static int ch_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                      int create, uint64_t *out_hdr)
{
    uint32_t idx;
    BucketEntry *bk;
    uint64_t ne_off, hdr = OFFSET_NULL;
    int rc;

    if (klen == 0) return SHM_ERR_INVAL;
    idx = (uint32_t)(mredis_hash(key, klen) %
                     ((MRedisHeader *)(h->base))->hash_table_size);
    bk = core_get_bucket(h, idx);

    rc = bucket_lock_find(h, idx, key, klen, 0, NULL, &ne_off);
    if (rc != SHM_OK) return rc;
    if (ne_off != OFFSET_NULL)
    {
        NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
        if (create == 2)
        {
            bucket_unlock(h, idx);
            return SHM_ERR_KEY_EXISTS;
        }

        if (ne->type != ENTRY_CHSET)
        {
            bucket_unlock(h, idx);
            return SHM_ERR_KEY_EXISTS;
        }
        hdr = ne->data_offset;
    }
    else if (create)
    {
        rc = ch_create_locked(h, bk, key, klen, &hdr);
        bucket_unlock(h, idx);
        if (rc != SHM_OK) return rc;
        *out_hdr = hdr;
        CONTAINER_HOOK("CHSET_READY", h, hdr);
        return SHM_OK;
    }
    else
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    CONTAINER_HOOK("CHSET_LOOKUP", h, hdr);
    rc = ch_lock(h, hdr); /* bucket 을 쥔 채로 헤더 잠금 (drop 과의 경쟁 차단) */
    bucket_unlock(h, idx);
    if (rc != SHM_OK) return rc;
    *out_hdr = hdr;
    CONTAINER_HOOK("CHSET_READY", h, hdr);
    return SHM_OK;
}

int chset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                  int create, uint64_t *out)
{
    int rc = ch_acquire(h, key, klen, create, out);
    if (rc == SHM_OK && ch_walk_rows(h, *out, NULL, NULL, 0) != SHM_OK)
    {
        ch_unlock(h, *out);
        return mredis_lock_failure();
    }
    return rc;
}

void chset_release(MRedisHandle *h, uint64_t off)
{
    ch_unlock(h, off);
}

/* ── CHSET key score field value [field value …] ─────────── */
s_replyObject *cmd_chset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t score, hdr, co = 0;
    uint32_t npairs, ix = 0;
    RowPair adds[CHSET_MAX_FIELD];
    int rc;

    if (argc < 5 || ((argc - 3) % 2) != 0) return reply_error(h, SHM_ERR_ARGC, "usage: CHSET key score field value [field value ...]");
    if (ch_parse_u64(args[2], &score) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");
    npairs = (argc - 3) / 2;
    if (npairs > CHSET_MAX_FIELD) return reply_error(h, SHM_ERR_ARGC, "too many fields (max 256)");
    for (uint32_t i = 0; i < npairs; i++)
        if (args[3 + i * 2]->len == 0) return reply_error(h, SHM_ERR_INVAL, "field 이름이 비어있음");

    rc = ch_acquire(h, args[1]->ptr, args[1]->len, 1, &hdr);
    if (rc != SHM_OK) return ch_err(h, rc);

    for (uint32_t i = 0; i < npairs; i++)
    {
        int id = schema_intern(h, hdr, args[3 + i * 2]->ptr, args[3 + i * 2]->len);

        if (id < 0)
        {
            ch_unlock(h, hdr);
            return reply_error(h, id == SHM_ERR_CORRUPT ? id : SHM_ERR_NOMEM, "invalid or full field schema");
        }
        adds[i].id = (uint32_t)id;
        adds[i].vptr = args[3 + i * 2 + 1]->ptr;
        adds[i].vlen = args[3 + i * 2 + 1]->len;
    }

    int found = ch_lower(h, ch_hdr(h, hdr), score, &co, &ix);
    if (found < 0)
    {
        ch_unlock(h, hdr);
        return ch_err(h, found);
    }
    if (found &&
        ch_ck(h, co)->e[ix].score == score)
    {
        uint64_t old_row = ch_ck(h, co)->e[ix].row_offset;
        uint32_t old_bytes = ch_ck(h, co)->e[ix].row_bytes;
        uint32_t nbytes = 0, np = 0;
        int merge_rc;
        uint64_t nrow = row_merge(h, old_row, old_bytes, adds, npairs,
                                  &nbytes, &np, &merge_rc);
        CHEntry *e;

        if (nrow == OFFSET_NULL)
        {
            ch_unlock(h, hdr);
            return ch_err(h, merge_rc);
        }
        e = &ch_ck(h, co)->e[ix];
        e->row_offset = nrow;
        e->row_bytes = nbytes;
        e->npairs = np;
        if (old_row != OFFSET_NULL && old_row != nrow) heap_free(h, old_row);
        ch_unlock(h, hdr);
        return reply_integer(h, 0);
    }

    {
        uint32_t nbytes = 0, np = 0;
        int merge_rc;
        uint64_t nrow = row_merge(h, OFFSET_NULL, 0, adds, npairs, &nbytes, &np, &merge_rc);
        CHEntry ent;

        if (nrow == OFFSET_NULL)
        {
            ch_unlock(h, hdr);
            return ch_err(h, merge_rc);
        }
        ent.score = score;
        ent.row_offset = nrow;
        ent.row_bytes = nbytes;
        ent.npairs = np;
        rc = ch_insert(h, hdr, &ent);
        if (rc != SHM_OK)
        {
            heap_free(h, nrow);
            ch_unlock(h, hdr);
            return ch_err(h, rc);
        }
        ch_unlock(h, hdr);
        return reply_integer(h, 1);
    }
}

/* ── 조건 / 옵션 (BHSET 과 동일) ─────────────────────────── */
typedef struct
{
    const char *fname;
    uint32_t flen;
    const char *vname;
    uint32_t vlen;
    int id; /* schema id, -1 if unknown */
} ChCond;

static int row_value_eq(const RowPair *pairs, uint32_t np,
                        int field_id,
                        const char *vptr, uint32_t vlen)
{
    if (field_id < 0) return 0;
    for (uint32_t j = 0; j < np; j++)
    {
        if ((int)pairs[j].id == field_id)
        {
            if (pairs[j].vlen != vlen) return 0;
            if (vlen == 0) return 1;
            return memcmp(pairs[j].vptr, vptr, vlen) == 0;
        }
    }
    return 0; /* field 없음 → 불일치 */
}

static int row_matches(const RowPair *pairs, uint32_t np,
                       const ChCond *filters, uint32_t nfilt,
                       const ChCond *excludes, uint32_t nexcl)
{
    for (uint32_t i = 0; i < nfilt; i++)
    {
        if (!row_value_eq(pairs, np, filters[i].id, filters[i].vname, filters[i].vlen)) return 0;
    }
    for (uint32_t i = 0; i < nexcl; i++)
    {
        if (row_value_eq(pairs, np, excludes[i].id, excludes[i].vname, excludes[i].vlen)) return 0;
    }
    return 1;
}

/* 옵션 파서: LIMIT / FILTER / EXCLUDE / 나머지=출력 field */
static int ch_parse_range_opts(string_t *args[], uint32_t argc, uint32_t start,
                               int64_t *lim_off, int64_t *lim_cnt,
                               ChCond *filters, uint32_t *nfilt,
                               ChCond *excludes, uint32_t *nexcl,
                               string_t ***out_fields, uint32_t *nout)
{
    *lim_off = 0;
    *lim_cnt = -1;
    *nfilt = 0;
    *nexcl = 0;
    *out_fields = NULL;
    *nout = 0;

    uint32_t i = start;
    while (i < argc)
    {
        if (args[i]->len == 5 && !strncasecmp(args[i]->ptr, "LIMIT", 5))
        {
            if (i + 2 >= argc) return -1;
            if (mredis_arg_i64(args[i + 1], lim_off) || mredis_arg_i64(args[i + 2], lim_cnt)) return -1;
            i += 3;
            continue;
        }
        if (args[i]->len == 6 && !strncasecmp(args[i]->ptr, "FILTER", 6))
        {
            if (i + 2 >= argc) return -2;
            if (*nfilt >= CHSET_MAX_FIELD) return -3;
            filters[*nfilt].fname = args[i + 1]->ptr;
            filters[*nfilt].flen = args[i + 1]->len;
            filters[*nfilt].vname = args[i + 2]->ptr;
            filters[*nfilt].vlen = args[i + 2]->len;
            filters[*nfilt].id = -1;
            (*nfilt)++;
            i += 3;
            continue;
        }
        if (args[i]->len == 7 && !strncasecmp(args[i]->ptr, "EXCLUDE", 7))
        {
            if (i + 2 >= argc) return -4;
            if (*nexcl >= CHSET_MAX_FIELD) return -5;
            excludes[*nexcl].fname = args[i + 1]->ptr;
            excludes[*nexcl].flen = args[i + 1]->len;
            excludes[*nexcl].vname = args[i + 2]->ptr;
            excludes[*nexcl].vlen = args[i + 2]->len;
            excludes[*nexcl].id = -1;
            (*nexcl)++;
            i += 3;
            continue;
        }
        /* 나머지는 출력 field 목록 */
        *out_fields = &args[i];
        *nout = argc - i;
        break;
    }
    return 0;
}

/* 행 하나를 [f v f v …] (nout==0 이면 전체, 아니면 지정 field) 배열로 만든다 */
static s_replyObject *ch_row_reply(MRedisHandle *h, uint64_t hdr,
                                   const SchField *schema, uint32_t nsch,
                                   const RowPair *pairs, uint32_t np,
                                   string_t **out_fields, uint32_t nout)
{
    (void)hdr;
    s_replyObject *fv = reply_array(h, nout ? nout * 2 : np * 2);

    if (!fv) return NULL;
    if (nout == 0)
    {
        for (uint32_t j = 0; j < np; j++)
        {
            uint32_t id = pairs[j].id;
            s_replyObject *n = (id < nsch) ? reply_string(h, schema[id].name, schema[id].len) : reply_string(h, "?", 1);
            s_replyObject *v = reply_string(h, pairs[j].vptr, pairs[j].vlen);

            if (!n || !v || reply_array_append(fv, n) != SHM_OK)
            {
                reply_free(n);
                reply_free(v);
                reply_free(fv);
                return NULL;
            }
            if (reply_array_append(fv, v) != SHM_OK)
            {
                reply_free(v);
                reply_free(fv);
                return NULL;
            }
        }
        return fv;
    }
    for (uint32_t f = 0; f < nout; f++)
    {
        const char *fn = out_fields[f]->ptr;
        uint32_t fl = out_fields[f]->len;
        int id = -1;
        for (uint32_t j = 0; fl && j < nsch; j++) if (schema[j].len == fl && !memcmp(schema[j].name, fn, fl))
        {
            id = (int)j;
            break;
        }
        s_replyObject *n = reply_string(h, fn, fl), *v = NULL;

        for (uint32_t j = 0; id >= 0 && j < np; j++)
            if ((int)pairs[j].id == id)
            {
                v = reply_string(h, pairs[j].vptr, pairs[j].vlen);
                break;
            }
        if (!v) v = reply_nil(h);
        if (!n || !v || reply_array_append(fv, n) != SHM_OK)
        {
            reply_free(n);
            reply_free(v);
            reply_free(fv);
            return NULL;
        }
        if (reply_array_append(fv, v) != SHM_OK)
        {
            reply_free(v);
            reply_free(fv);
            return NULL;
        }
    }
    return fv;
}

/* Owned snapshots: no shared-memory pointer may escape the header mutex. */
typedef struct ChReadRow
{
    struct ChReadRow *next;
    uint64_t score;
    uint32_t np;
    RowPair pairs[];
} ChReadRow;

static ChReadRow *ch_read_copy(uint64_t score, const RowPair *pairs, uint32_t np)
{
    size_t bytes = sizeof(ChReadRow) + np * sizeof(RowPair);
    for (uint32_t i = 0; i < np; i++)
    {
        if (pairs[i].vlen > SIZE_MAX - bytes) return NULL;
        bytes += pairs[i].vlen;
    }
    ChReadRow *row = malloc(bytes);
    if (!row) return NULL;
    row->next = NULL;
    row->score = score;
    row->np = np;
    char *p = (char *)(row->pairs + np);
    for (uint32_t i = 0; i < np; i++)
    {
        row->pairs[i] = pairs[i];
        row->pairs[i].vptr = p;
        if (pairs[i].vlen) memcpy(p, pairs[i].vptr, pairs[i].vlen);
        p += pairs[i].vlen;
    }
    return row;
}

static void ch_read_free(ChReadRow *row)
{
    while (row)
    {
        ChReadRow *next = row->next;
        free(row);
        row = next;
    }
}

static char *ch_schema_copy(SchField *schema, uint32_t nsch)
{
    size_t bytes = 1;
    for (uint32_t i = 0; i < nsch; i++)
    {
        if (schema[i].len > SIZE_MAX - bytes) return NULL;
        bytes += schema[i].len;
    }
    char *copy = malloc(bytes), *p = copy;
    if (!copy) return NULL;
    for (uint32_t i = 0; i < nsch; i++)
    {
        if (schema[i].len) memcpy(p, schema[i].name, schema[i].len);
        schema[i].name = p;
        p += schema[i].len;
    }
    return copy;
}

/* RANGE copies packed rows in stable blocks, avoiding per-row malloc and
 * unpack/repack under the key mutex. Block addresses never move. */
typedef struct ChReadBlock
{
    struct ChReadBlock *next;
    size_t used, capacity;
    max_align_t alignment;
    unsigned char data[];
} ChReadBlock;

static ChPackedRow *ch_packed_copy(MRedisHandle *h, const CHEntry *e, ChReadBlock **blocks, int *out_rc)
{
    *out_rc = SHM_ERR_NOMEM;
    if (e->row_bytes < 4 || !mredis_data_range_valid(h, e->row_offset, e->row_bytes))
    {
        *out_rc = SHM_ERR_CORRUPT;
        return NULL;
    }
    size_t bytes = sizeof(ChPackedRow) + (size_t)e->row_bytes;
    size_t align = _Alignof(max_align_t);
    if (bytes > SIZE_MAX - align) return NULL;
    bytes = (bytes + align - 1) / align * align;
    ChReadBlock *b = *blocks;
    if (!b || bytes > b->capacity - b->used)
    {
        size_t capacity = bytes > 65536 ? bytes : 65536;
        if (capacity > SIZE_MAX - sizeof(*b)) return NULL;
        b = malloc(sizeof(*b) + capacity);
        if (!b) return NULL;
        b->next = *blocks;
        b->used = 0;
        b->capacity = capacity;
        *blocks = b;
    }
    ChPackedRow *row = (ChPackedRow *)(b->data + b->used);
    b->used += bytes;
    row->next = NULL;
    row->score = e->score;
    row->bytes = e->row_bytes;
    if (e->row_bytes) memcpy(row->data, OFF2PTR(h, e->row_offset), e->row_bytes);
    return row;
}

static s_replyObject *ch_range_query(MRedisHandle *h, const void *key, uint32_t klen,
                                     uint64_t mn, uint64_t mx, int reverse,
                                     int64_t lim_off, int64_t lim_cnt,
                                     ChCond *filters, uint32_t nfilt,
                                     ChCond *excludes, uint32_t nexcl,
                                     string_t **out_fields, uint32_t nout, int json)
{
    uint64_t hdr, co = 0;
    uint32_t ix = 0, nsch = 0;
    SchField schema[CHSET_MAX_FIELD];
    s_replyObject *out;
    ChPackedRow *rows = NULL, **tail = &rows;
    ChReadBlock *blocks = NULL;
    char *schema_copy = NULL;
    int64_t skip = lim_off > 0 ? lim_off : 0, matched = 0, collected = 0;
    int ok, rc;

    if (mn > mx) return json ? reply_string(h, "[]", 2) : reply_array(h, 0);
    rc = ch_acquire(h, key, klen, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return json ? reply_string(h, "[]", 2) : reply_array(h, 0);
    if (rc != SHM_OK) return ch_err(h, rc);

    rc = schema_load(h, hdr, schema, CHSET_MAX_FIELD, &nsch);
    if (rc != SHM_OK) goto snapshot_done;
    schema_copy = ch_schema_copy(schema, nsch);
    if (!schema_copy)
    {
        rc = SHM_ERR_NOMEM;
        goto snapshot_done;
    }
    for (uint32_t i = 0; i < nfilt; i++)
        filters[i].id = schema_find(h, hdr, filters[i].fname, filters[i].flen);
    for (uint32_t i = 0; i < nexcl; i++)
        excludes[i].id = schema_find(h, hdr, excludes[i].fname, excludes[i].flen);

    ok = reverse ? ch_last_le(h, ch_hdr(h, hdr), mx, &co, &ix)
                 : ch_lower(h, ch_hdr(h, hdr), mn, &co, &ix);
    if (ok < 0)
    {
        rc = ok;
        goto snapshot_done;
    }
    uint64_t remaining = ch_hdr(h, hdr)->chunk_count;
    while (ok && (lim_cnt < 0 || collected < lim_cnt))
    {
        const CHChunk *c = ch_ck(h, co);
        const CHEntry *e = &c->e[ix];
        RowPair pairs[CHSET_MAX_FIELD];
        uint32_t np = 0;

        if (reverse ? e->score < mn : e->score > mx) break;
        if (nfilt || nexcl) rc = fs_read_row(h, e->row_offset, e->row_bytes, pairs, CHSET_MAX_FIELD, &np);
        if (rc != SHM_OK) break;
        if (row_matches(pairs, np, filters, nfilt, excludes, nexcl))
        {
            if (matched < skip)
            {
                matched++;
            }
            else
            {
                int copy_rc = SHM_OK;
                ChPackedRow *row = ch_packed_copy(h, e, &blocks, &copy_rc);
                if (!row)
                {
                    rc = copy_rc;
                    break;
                }
                *tail = row;
                tail = &row->next;
                collected++;
            }
        }
        if (!reverse)
        {
            if (ix + 1 < c->count)
            {
                ix++;
            }
            else if (c->next_offset != OFFSET_NULL)
            {
                if (!remaining-- || !ch_links_valid(h, ch_hdr(h, hdr), c->next_offset))
                {
                    rc = SHM_ERR_CORRUPT;
                    break;
                }
                co = c->next_offset;
                ix = 0;
            }
            else
            {
                break;
            }
        }
        else
        {
            if (ix > 0)
            {
                ix--;
            }
            else if (c->prev_offset != OFFSET_NULL)
            {
                if (!remaining-- || !ch_links_valid(h, ch_hdr(h, hdr), c->prev_offset))
                {
                    rc = SHM_ERR_CORRUPT;
                    break;
                }
                co = c->prev_offset;
                ix = ch_ck(h, co)->count - 1;
            }
            else
            {
                break;
            }
        }
    }
snapshot_done:
    ch_unlock(h, hdr);
    if (json && rc == SHM_OK)
    {
        out = chset_json_range_reply(h, rows, schema, nsch, out_fields, nout);
        if (!out) rc = SHM_ERR_NOMEM;
        goto snapshot_free;
    }
    out = rc == SHM_OK ? reply_array(h, 64) : NULL;
    if (rc == SHM_OK && !out) rc = SHM_ERR_NOMEM;
    for (ChPackedRow *row = rows; rc == SHM_OK && row; row = row->next)
    {
        RowPair pairs[CHSET_MAX_FIELD];
        uint32_t np;
        rc = fs_decode_row(row->data, row->bytes, pairs, CHSET_MAX_FIELD, &np);
        if (rc != SHM_OK) break;
        char sb[32];
        int sn = snprintf(sb, sizeof(sb), "%llu", (unsigned long long)row->score);
        s_replyObject *score = reply_string(h, sb, (size_t)sn);
        s_replyObject *fv = ch_row_reply(h, 0, schema, nsch, pairs, np, out_fields, nout);
        if (!score || !fv || reply_array_append(out, score) != SHM_OK)
        {
            reply_free(score);
            reply_free(fv);
            rc = SHM_ERR_NOMEM;
            break;
        }
        if (reply_array_append(out, fv) != SHM_OK)
        {
            reply_free(fv);
            rc = SHM_ERR_NOMEM;
        }
    }
snapshot_free:
    while (blocks)
    {
        ChReadBlock *next = blocks->next;
        free(blocks);
        blocks = next;
    }
    free(schema_copy);
    if (rc != SHM_OK)
    {
        reply_free(out);
        return ch_err(h, rc);
    }
    return out;
}

static s_replyObject *ch_range_cmd(MRedisHandle *h, string_t *args[], uint32_t argc,
                                   int reverse, int json)
{
    uint64_t a, b, mn, mx;
    int64_t lim_off = 0, lim_cnt = -1;
    ChCond filters[CHSET_MAX_FIELD], excludes[CHSET_MAX_FIELD];
    uint32_t nfilt = 0, nexcl = 0, nout = 0;
    string_t **outf = NULL;
    const char *name = reverse ? "CHREVRANGE" : "CHRANGE";

    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, reverse ? "usage: CHREVRANGE key max min [LIMIT off cnt] [FILTER f v …] [EXCLUDE f v …] [field …]" : "usage: CHRANGE key min max [LIMIT off cnt] [FILTER f v …] [EXCLUDE f v …] [field …]");
    if (ch_parse_u64(args[2], &a) != SHM_OK || ch_parse_u64(args[3], &b) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");
    mn = reverse ? b : a;
    mx = reverse ? a : b;
    if (ch_parse_range_opts(args, argc, 4, &lim_off, &lim_cnt, filters, &nfilt,
                            excludes, &nexcl, &outf, &nout) != 0)
    {
        char m[128];

        snprintf(m, sizeof(m), "%s option parse error "
                               "(LIMIT/FILTER/EXCLUDE need enough args)",
                 name);
        return reply_error(h, SHM_ERR_ARGC, m);
    }
    return ch_range_query(h, args[1]->ptr, args[1]->len, mn, mx, reverse,
                          lim_off, lim_cnt, filters, nfilt, excludes, nexcl,
                          outf, nout, json);
}

s_replyObject *cmd_chrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return ch_range_cmd(h, args, argc, 0, 0);
}

s_replyObject *cmd_chrevrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return ch_range_cmd(h, args, argc, 1, 0);
}

s_replyObject *chset_range_json(MRedisHandle *h, string_t *args[], uint32_t argc, int reverse)
{
    return ch_range_cmd(h, args, argc, reverse, 1);
}

/* ── CHGET key score [field …] ───────────────────────────── */
s_replyObject *cmd_chget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t score, hdr, co = 0;
    uint32_t ix = 0, nsch = 0, np = 0;
    SchField schema[CHSET_MAX_FIELD];
    RowPair pairs[CHSET_MAX_FIELD];
    s_replyObject *fv;
    int rc;

    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: CHGET key score [field …]");
    if (ch_parse_u64(args[2], &score) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");
    rc = ch_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return ch_err(h, rc);

    int found = ch_lower(h, ch_hdr(h, hdr), score, &co, &ix);
    if (found < 0)
    {
        ch_unlock(h, hdr);
        return ch_err(h, found);
    }
    if (!found ||
        ch_ck(h, co)->e[ix].score != score)
    {
        ch_unlock(h, hdr);
        return reply_nil(h);
    }
    rc = schema_load(h, hdr, schema, CHSET_MAX_FIELD, &nsch);
    {
        const CHEntry *e = &ch_ck(h, co)->e[ix];

        if (rc == SHM_OK) rc = fs_read_row(h, e->row_offset, e->row_bytes, pairs, CHSET_MAX_FIELD, &np);
    }
    char *schema_copy = rc == SHM_OK ? ch_schema_copy(schema, nsch) : NULL;
    ChReadRow *row = rc == SHM_OK ? ch_read_copy(score, pairs, np) : NULL;
    ch_unlock(h, hdr);
    if (!schema_copy || !row)
    {
        free(schema_copy);
        ch_read_free(row);
        return ch_err(h, rc == SHM_OK ? SHM_ERR_NOMEM : rc);
    }
    fv = ch_row_reply(h, 0, schema, nsch, row->pairs, row->np,
                      argc > 3 ? &args[3] : NULL, argc > 3 ? argc - 3 : 0);
    free(schema_copy);
    ch_read_free(row);
    return fv ? fv : ch_err(h, SHM_ERR_NOMEM);
}

/* ── CHDEL key score [field …] ───────────────────────────── */
s_replyObject *cmd_chdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t score, hdr, co = 0;
    uint32_t ix = 0, np = 0, nk = 0, ndel = 0;
    int del_ids[CHSET_MAX_FIELD];
    RowPair pairs[CHSET_MAX_FIELD], keep[CHSET_MAX_FIELD], copy[CHSET_MAX_FIELD];
    int64_t removed = 0;
    uint64_t old_row, nrow;
    uint32_t nbytes = 0;
    size_t tsz = 0;
    char *tmp, *tp;
    int rc;

    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: CHDEL key score [field ...]");
    if (ch_parse_u64(args[2], &score) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");
    rc = ch_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return ch_err(h, rc);

    int found = ch_lower(h, ch_hdr(h, hdr), score, &co, &ix);
    if (found < 0)
    {
        ch_unlock(h, hdr);
        return ch_err(h, found);
    }
    if (!found ||
        ch_ck(h, co)->e[ix].score != score)
    {
        ch_unlock(h, hdr);
        return reply_integer(h, 0);
    }
    const CHChunk *chunk = ch_ck(h, co);
    if (chunk->next_offset != OFFSET_NULL && !ch_links_valid(h, ch_hdr(h, hdr), chunk->next_offset))
    {
        ch_unlock(h, hdr);
        return ch_err(h, SHM_ERR_CORRUPT);
    }
    const CHEntry *entry = &ch_ck(h, co)->e[ix];
    old_row = entry->row_offset;
    if (entry->row_bytes < 4 || !mredis_data_range_valid(h, old_row, entry->row_bytes))
    {
        ch_unlock(h, hdr);
        return ch_err(h, SHM_ERR_CORRUPT);
    }

    if (argc == 3)
    { /* score 행 전체 삭제 */
        ch_remove_at(h, hdr, co, ix);
        ch_unlock(h, hdr);
        if (old_row != OFFSET_NULL) heap_free(h, old_row);
        return reply_integer(h, 1);
    }

    for (uint32_t a = 3; a < argc && ndel < CHSET_MAX_FIELD; a++)
    {
        int id = schema_find(h, hdr, args[a]->ptr, args[a]->len);

        if (id >= 0) del_ids[ndel++] = id;
    }
    rc = fs_read_row(h, old_row, ch_ck(h, co)->e[ix].row_bytes, pairs, CHSET_MAX_FIELD, &np);
    if (rc != SHM_OK)
    {
        ch_unlock(h, hdr);
        return ch_err(h, rc);
    }
    for (uint32_t i = 0; i < np; i++)
    {
        int del = 0;

        for (uint32_t d = 0; d < ndel; d++)
            if ((int)pairs[i].id == del_ids[d])
            {
                del = 1;
                removed++;
                break;
            }
        if (!del) keep[nk++] = pairs[i];
    }
    if (removed == 0)
    {
        ch_unlock(h, hdr);
        return reply_integer(h, 0);
    }
    if (nk == 0)
    { /* 모든 field 가 지워짐 → score 삭제 */
        ch_remove_at(h, hdr, co, ix);
        ch_unlock(h, hdr);
        if (old_row != OFFSET_NULL) heap_free(h, old_row);
        return reply_integer(h, removed);
    }

    for (uint32_t i = 0; i < nk; i++)
    {
        if (keep[i].vlen > SIZE_MAX - tsz)
        {
            ch_unlock(h, hdr);
            return reply_error(h, SHM_ERR_CORRUPT, "invalid row size");
        }
        tsz += keep[i].vlen;
    }
    tmp = (char *)malloc(tsz ? tsz : 1);
    if (!tmp)
    {
        ch_unlock(h, hdr);
        return ch_err(h, SHM_ERR_NOMEM);
    }
    tp = tmp;
    for (uint32_t i = 0; i < nk; i++)
    {
        copy[i].id = keep[i].id;
        copy[i].vlen = keep[i].vlen;
        copy[i].vptr = tp;
        if (keep[i].vlen)
        {
            memcpy(tp, keep[i].vptr, keep[i].vlen);
            tp += keep[i].vlen;
        }
    }
    nrow = row_pack(h, copy, nk, &nbytes, OFFSET_NULL, 0);
    free(tmp);
    if (nrow == OFFSET_NULL)
    {
        ch_unlock(h, hdr);
        return ch_err(h, SHM_ERR_NOMEM);
    }
    {
        CHEntry *e = &ch_ck(h, co)->e[ix];

        e->row_offset = nrow;
        e->row_bytes = nbytes;
        e->npairs = nk;
    }
    ch_unlock(h, hdr);
    if (old_row != OFFSET_NULL) heap_free(h, old_row);
    return reply_integer(h, removed);
}

/* ── CHCARD ──────────────────────────────────────────────── */
s_replyObject *cmd_chcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t hdr;
    int64_t c;
    int rc;

    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: CHCARD key");
    rc = ch_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return ch_err(h, rc);
    c = (int64_t)ch_hdr(h, hdr)->count;
    ch_unlock(h, hdr);
    return reply_integer(h, c);
}

/* ── field 정보 관리 어댑터 ──────────────────────────────── */
static int ch_fs_acquire(MRedisHandle *h, const void *key, uint32_t klen, uint64_t *hdr)
{
    return ch_acquire(h, key, klen, 0, hdr);
}

static void ch_fs_release(MRedisHandle *h, uint64_t hdr)
{
    ch_unlock(h, hdr);
}

static void ch_fs_schema(MRedisHandle *h, uint64_t hdr,
                         uint64_t **off, uint32_t **bytes, uint32_t **cnt)
{
    CHHeader *hd = ch_hdr(h, hdr);

    *off = &hd->schema_offset;
    *bytes = &hd->schema_bytes;
    *cnt = &hd->nschema;
}

static int ch_fs_rows(MRedisHandle *h, uint64_t hdr, FsRowFn fn, void *ctx)
{
    return ch_walk_rows(h, hdr, fn, ctx, 1);
}

static const FsAdapter g_ch_fs = {
    "CHSET", ch_fs_acquire, ch_fs_release, ch_fs_schema, ch_fs_rows};

const FsAdapter *chset_fs_adapter(void)
{
    return &g_ch_fs;
}

/* CHFIELDS key : 등록된 field 이름 목록 (id 순서) */
s_replyObject *cmd_chfields(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t hdr;
    uint32_t nsch = 0;
    SchField schema[CHSET_MAX_FIELD];
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: FIELDS key");
    int rc = ch_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return ch_err(h, rc);
    rc = schema_load(h, hdr, schema, CHSET_MAX_FIELD, &nsch);
    char *copy = rc == SHM_OK ? ch_schema_copy(schema, nsch) : NULL;
    ch_unlock(h, hdr);
    if (!copy) return ch_err(h, rc == SHM_OK ? SHM_ERR_NOMEM : rc);
    s_replyObject *out = reply_array(h, nsch);
    if (!out) rc = SHM_ERR_NOMEM;
    for (uint32_t i = 0; rc == SHM_OK && i < nsch; i++)
    {
        if (!schema[i].len) continue;
        s_replyObject *name = reply_string(h, schema[i].name, schema[i].len);
        if (!name || reply_array_append(out, name) != SHM_OK)
        {
            reply_free(name);
            rc = SHM_ERR_NOMEM;
        }
    }
    free(copy);
    if (rc != SHM_OK)
    {
        reply_free(out);
        return ch_err(h, rc);
    }
    return out;
}

/* ── drop ────────────────────────────────────────────────── *
 *  ① bucket lock → 헤더 mutex lock → NameEntry 제거 → bucket unlock
 *  ② 잠금 실패 시 key 를 유지한다
 *  ③ 모든 행 / 청크 / 스키마 / 헤더 해제
 */
int drop_chset(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx;
    BucketEntry *bk;
    uint64_t prev = OFFSET_NULL, ne_off, hdr, cur;
    NameEntry *ne;
    CHHeader *hd;

    if (klen == 0) return SHM_ERR_INVAL;
    idx = (uint32_t)(mredis_hash(key, klen) %
                     ((MRedisHeader *)(h->base))->hash_table_size);
    bk = core_get_bucket(h, idx);

    if (bucket_lock_find(h, idx, key, klen, ENTRY_CHSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    ne = (NameEntry *)OFF2PTR(h, ne_off);
    hdr = ne->data_offset;
    if (ch_lock(h, hdr) != SHM_OK)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }
    if (ch_walk_rows(h, hdr, NULL, NULL, 1) != SHM_OK)
    {
        ch_unlock(h, hdr);
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }
    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    hd = ch_hdr(h, hdr);
    cur = hd->chunk_head;
    while (cur != OFFSET_NULL)
    {
        CHChunk *c = ch_ck(h, cur);
        uint64_t nx = c->next_offset;

        for (uint32_t i = 0; i < c->count; i++)
            if (c->e[i].row_offset != OFFSET_NULL) heap_free(h, c->e[i].row_offset);
        heap_free(h, cur);
        cur = nx;
    }
    if (hd->schema_offset != OFFSET_NULL && hd->schema_offset != 0) heap_free(h, hd->schema_offset);
    pthread_mutex_unlock(&hd->mutex);
    pthread_mutex_destroy(&hd->mutex);
    heap_free(h, hdr);
    LOG_TRACE("DEL(CHSET): '%.*s'", klen, (const char *)key);
    return SHM_OK;
}

s_replyObject *cmd_chdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    int rc;

    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: CHDROP key");
    rc = drop_chset(h, args[1]->ptr, args[1]->len);
    if (rc == SHM_OK) return reply_integer(h, 1);
    if (rc == SHM_ERR_NOT_FOUND)
    {
        uint32_t idx = (uint32_t)(mredis_hash(args[1]->ptr, args[1]->len) %
                                  ((MRedisHeader *)(h->base))->hash_table_size);
        uint64_t any;

        if (bucket_lock_find(h, idx, args[1]->ptr, args[1]->len, 0, NULL, &any) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "store lock failed; offline recovery required");
        bucket_unlock(h, idx);
        return any != OFFSET_NULL ? ch_err(h, SHM_ERR_KEY_EXISTS) : reply_integer(h, 0);
    }
    return ch_err(h, rc);
}

/* CHSET removes empty chunks, so the tail's final entry is the maximum. */
s_replyObject *cmd_chmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2 || argc - 2 > CHSET_MAX_FIELD) return reply_error(h, SHM_ERR_ARGC, "usage: CHMAX key [field ...] (max 256 fields)");
    uint64_t hdr;
    int rc = ch_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return ch_err(h, rc);
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        ch_unlock(h, hdr);
        return reply_error(h, SHM_ERR_CORRUPT, "store mapping refresh failed");
    }
    if (!ch_hdr(h, hdr)->count)
    {
        ch_unlock(h, hdr);
        return reply_array(h, 0);
    }
    uint64_t tail = ch_hdr(h, hdr)->chunk_tail;
    if (tail == OFFSET_NULL || tail > h->size || sizeof(CHChunk) > h->size - tail)
    {
        ch_unlock(h, hdr);
        return ch_err(h, SHM_ERR_CORRUPT);
    }
    const CHChunk *chunk = ch_ck(h, tail);
    if (!chunk->count || chunk->count > CHSET_CHUNK)
    {
        ch_unlock(h, hdr);
        return ch_err(h, SHM_ERR_CORRUPT);
    }
    const CHEntry entry = chunk->e[chunk->count - 1];
    SchField schema[CHSET_MAX_FIELD];
    RowPair pairs[CHSET_MAX_FIELD];
    uint32_t nsch = 0, np = 0;
    if (schema_load(h, hdr, schema, CHSET_MAX_FIELD, &nsch) != SHM_OK ||
        fs_read_row(h, entry.row_offset, entry.row_bytes, pairs, CHSET_MAX_FIELD, &np) != SHM_OK)
    {
        ch_unlock(h, hdr);
        return ch_err(h, SHM_ERR_CORRUPT);
    }
    char *schema_copy = ch_schema_copy(schema, nsch);
    ChReadRow *row = ch_read_copy(entry.score, pairs, np);
    ch_unlock(h, hdr);
    if (!schema_copy || !row)
    {
        free(schema_copy);
        ch_read_free(row);
        return ch_err(h, SHM_ERR_NOMEM);
    }
    char text[32];
    int length = snprintf(text, sizeof text, "%llu", (unsigned long long)entry.score);
    s_replyObject *out = reply_array(h, 2);
    s_replyObject *score = reply_string(h, text, (size_t)length);
    s_replyObject *fields = ch_row_reply(h, 0, schema, nsch, row->pairs, row->np, argc > 2 ? &args[2] : NULL, argc - 2);
    if (!out || !score || !fields || reply_array_append(out, score) != SHM_OK)
    {
        reply_free(out);
        reply_free(score);
        reply_free(fields);
        out = ch_err(h, SHM_ERR_NOMEM);
    }
    else if (reply_array_append(out, fields) != SHM_OK)
    {
        reply_free(fields);
        reply_free(out);
        out = ch_err(h, SHM_ERR_NOMEM);
    }
    free(schema_copy);
    ch_read_free(row);
    return out;
}

/* ── 구간 삭제: 인자를 모두 검증한 뒤 해당 key 의 쓰기 락으로 처리 ── */
typedef struct
{
    uint64_t value;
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
    if ((value.len == 4 && !strncasecmp(value.ptr, "-inf", 4)) ||
        (value.len == 4 && !strncasecmp(value.ptr, "+inf", 4)) ||
        (value.len == 3 && !strncasecmp(value.ptr, "inf", 3)))
    {
        out->infinity = value.ptr[0] == '-' ? -1 : 1;
        return SHM_OK;
    }

    if (!value.len) return SHM_ERR_PARSE;
    uint64_t number = 0;
    for (uint32_t i = 0; i < value.len; i++)
    {
        unsigned char digit = (unsigned char)value.ptr[i];
        if (digit < '0' || digit > '9' || number > (UINT64_MAX - (digit - '0')) / 10) return SHM_ERR_PARSE;
        number = number * 10 + digit - '0';
    }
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
static int rr_selected(const RRemSpec *spec, uint64_t rank, uint64_t score)
{
    if (spec->by_rank) return rank >= spec->first && rank <= spec->last;
    int lo = spec->min.infinity ? -spec->min.infinity : (score > spec->min.value) - (score < spec->min.value);
    int hi = spec->max.infinity ? -spec->max.infinity : (score > spec->max.value) - (score < spec->max.value);

    return (lo > 0 || (!lo && !spec->min.exclusive)) && (hi < 0 || (!hi && !spec->max.exclusive));
}

static s_replyObject *chremrange(MRedisHandle *h, string_t **args, uint32_t argc, int by_rank)
{
    RRemSpec spec;
    int rc = rr_parse(args, argc, by_rank, &spec);
    if (rc != SHM_OK) return reply_error(h, rc, by_rank ? "usage: CHREMRANGEBYRANK key start stop" : "usage: CHREMRANGEBYSCORE key min max");
    uint64_t offset;
    rc = ch_acquire(h, args[1]->ptr, args[1]->len, 0, &offset);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return ch_err(h, rc);
    CHHeader *header = ch_hdr(h, offset);
    rc = ch_walk_rows(h, offset, NULL, NULL, 1);
    if (rc == SHM_OK) rc = rr_limits(&spec, header->count);
    uint64_t rank = 0, removed = 0;
    /* Compact each affected chunk once; do not repeat point-delete searches. */
    if (rc > 0) for (uint64_t off = header->chunk_head; off != OFFSET_NULL; )
    {
        CHChunk *part = ch_ck(h, off);
        uint64_t next = part->next_offset;
        uint32_t write = 0;
        for (uint32_t i = 0; i < part->count; i++, rank++)
        {
            if (rr_selected(&spec, rank, part->e[i].score))
            {
                heap_free(h, part->e[i].row_offset);
                header->count--;
                removed++;
            }
            else part->e[write++] = part->e[i];
        }
        part->count = write;
        if (!write) ck_unlink_free(h, offset, off);
        off = next;
    }
    ch_unlock(h, offset);
    return rc < 0 ? ch_err(h, rc) : reply_integer(h, (int64_t)removed);
}

s_replyObject *cmd_chremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return chremrange(h, args, argc, 1);
}

s_replyObject *cmd_chremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return chremrange(h, args, argc, 0);
}
