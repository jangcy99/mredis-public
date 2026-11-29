#include "read_snapshot.h"
/*
 * field_schema.c - BHSET / LHSET / CHSET 공통 스키마 관리 (field 정보 삭제 포함)
 */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "field_schema.h"

/* ── 파싱 ─────────────────────────────────────────────────── */
int fs_parse(const FsAdapter *a, MRedisHandle *h, uint64_t hdr,
             FsEnt *out, uint32_t max, uint32_t *n)
{
    uint64_t *so;
    uint32_t *sb, *sn;
    const uint8_t *p, *end;
    uint32_t cnt = 0, got = 0;

    *n = 0;
    a->schema(h, hdr, &so, &sb, &sn);
    if (*so == OFFSET_NULL || !*so) return !*sb && !*sn ? SHM_OK : SHM_ERR_CORRUPT;
    if (*sb < 4) return SHM_ERR_CORRUPT;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (h->backend == MREDIS_BACKEND_FILE &&
        atomic_load_explicit(&core_mredis_hdr(h)->mredis_size, memory_order_acquire) > mapped)
    {
        if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
        a->schema(h, hdr, &so, &sb, &sn);
    }
    if (!mredis_data_range_valid(h, *so, *sb)) return SHM_ERR_CORRUPT;

    p = (const uint8_t *)OFF2PTR(h, *so);
    end = p + *sb;
    memcpy(&cnt, p, 4);
    p += 4;
    if (cnt > max || cnt != *sn) return SHM_ERR_CORRUPT;
    for (uint32_t i = 0; i < cnt; i++)
    {
        uint32_t flen = 0;

        if ((size_t)(end - p) < 4) return SHM_ERR_CORRUPT;
        memcpy(&flen, p, 4);
        p += 4;
        if (flen > (size_t)(end - p)) return SHM_ERR_CORRUPT;
        out[got].name = (const char *)p;
        out[got].len = flen;
        p += flen;
        got++;
    }
    if (p != end) return SHM_ERR_CORRUPT;
    *n = got;
    return SHM_OK;
}

/* ── 재작성: tombstone 유지 + 끝쪽 tombstone 제거 ─────────── */
static int fs_write(const FsAdapter *a, MRedisHandle *h, uint64_t hdr,
                    const FsEnt *ents, uint32_t n)
{
    uint64_t *so;
    uint32_t *sb, *sn;
    uint64_t need, noff, old;
    size_t tsz = 0;
    char *tmp, *tp;
    FsEnt copy[FS_MAX_FIELD];
    uint8_t *p;

    while (n > 0 && ents[n - 1].len == 0)
        n--;

    /* 총 직렬화 크기 사전 검증 (uint32_t / size_t 오버플로 차단) */
    need = 4;
    for (uint32_t i = 0; i < n; i++)
    {
        if (ents[i].len > SIZE_MAX - tsz) return -1;
        tsz += ents[i].len;
        need += 4ULL + (uint64_t)ents[i].len;
        if (need > UINT32_MAX) return -1;
    }

    /* 이름을 임시 버퍼로 복사 (heap 변경 후에도 안전하도록) */
    tmp = (char *)malloc(tsz ? tsz : 1);
    if (!tmp) return -1;
    tp = tmp;
    for (uint32_t i = 0; i < n; i++)
    {
        copy[i].len = ents[i].len;
        copy[i].name = tp;
        if (ents[i].len) memcpy(tp, ents[i].name, ents[i].len);
        tp += ents[i].len;
    }

    if (n == 0)
    {
        a->schema(h, hdr, &so, &sb, &sn);
        old = *so;
        *so = OFFSET_NULL;
        *sb = 0;
        *sn = 0;
        if (old != OFFSET_NULL && old != 0) heap_free(h, old);
        free(tmp);
        return 0;
    }

    noff = heap_alloc(h, need);
    if (noff == OFFSET_NULL)
    {
        free(tmp);
        return -1;
    }
    /* heap_alloc already mapped noff. No fallible resync after allocation. */

    p = (uint8_t *)OFF2PTR(h, noff);
    memcpy(p, &n, 4);
    p += 4;
    for (uint32_t i = 0; i < n; i++)
    {
        memcpy(p, &copy[i].len, 4);
        p += 4;
        if (copy[i].len)
        {
            memcpy(p, copy[i].name, copy[i].len);
            p += copy[i].len;
        }
    }
    free(tmp);

    a->schema(h, hdr, &so, &sb, &sn);
    old = *so;
    *so = noff;
    *sb = (uint32_t)need;
    *sn = n;
    if (old != OFFSET_NULL && old != 0) heap_free(h, old);
    return 0;
}

/* ── 등록 (빈 슬롯 재사용) ────────────────────────────────── */
int fs_intern(const FsAdapter *a, MRedisHandle *h, uint64_t hdr,
              const char *name, uint32_t nlen)
{
    FsEnt ents[FS_MAX_FIELD];
    uint32_t n = 0;
    int free_slot = -1, id;

    if (nlen == 0) return -1;
    if (fs_parse(a, h, hdr, ents, FS_MAX_FIELD, &n) != SHM_OK) return SHM_ERR_CORRUPT;
    for (uint32_t i = 0; i < n; i++)
    {
        if (ents[i].len == 0)
        {
            if (free_slot < 0) free_slot = (int)i;
            continue;
        }
        if (ents[i].len == nlen && memcmp(ents[i].name, name, nlen) == 0) return (int)i;
    }
    if (free_slot >= 0)
    {
        id = free_slot;
    }
    else
    {
        if (n >= FS_MAX_FIELD) return -1;
        id = (int)n++;
    }
    ents[id].name = name;
    ents[id].len = nlen;
    if (fs_write(a, h, hdr, ents, n) != 0) return -1;
    return id;
}

/* ── 참조 수 ──────────────────────────────────────────────── */
int fs_decode_row(const uint8_t *row, uint32_t bytes, FsRowPair *out, uint32_t capacity, uint32_t *count)
{
    *count = 0;
    if (bytes < 4) return SHM_ERR_CORRUPT;
    uint32_t n;
    memcpy(&n, row, 4);
    if (n > capacity) return SHM_ERR_CORRUPT;
    uint32_t pos = 4;
    for (uint32_t i = 0; i < n; i++)
    {
        if (bytes - pos < 8) return SHM_ERR_CORRUPT;
        memcpy(&out[i].id, row + pos, 4);
        memcpy(&out[i].vlen, row + pos + 4, 4);
        pos += 8;
        if (out[i].id >= FS_MAX_FIELD || out[i].vlen > bytes - pos) return SHM_ERR_CORRUPT;
        out[i].vptr = (const char *)row + pos;
        pos += out[i].vlen;
    }
    if (pos != bytes) return SHM_ERR_CORRUPT;
    *count = n;
    return SHM_OK;
}

int fs_read_row(MRedisHandle *h, uint64_t offset, uint32_t bytes, FsRowPair *out, uint32_t capacity, uint32_t *count)
{
    *count = 0;
    if (bytes < 4) return SHM_ERR_CORRUPT;
    if (!mredis_data_range_valid(h, offset, bytes))
    {
        if (h->backend != MREDIS_BACKEND_FILE || mredis_resync_mapping(h) != SHM_OK ||
            !mredis_data_range_valid(h, offset, bytes)) return SHM_ERR_CORRUPT;
    }
    return fs_decode_row(OFF2PTR(h, offset), bytes, out, capacity, count);
}

typedef struct
{
    uint64_t refs[FS_MAX_FIELD];
    const FsEnt *schema;
    uint32_t count;
    int invalid;
} RefCtx;

static void ref_row(const uint8_t *row, uint32_t row_bytes, void *vctx)
{
    RefCtx *ctx = vctx;
    FsRowPair pairs[FS_MAX_FIELD];
    uint32_t n;
    if (ctx->invalid) return;
    if (fs_decode_row(row, row_bytes, pairs, FS_MAX_FIELD, &n) != SHM_OK)
    {
        ctx->invalid = 1;
        return;
    }
    for (uint32_t i = 0; i < n; i++)
    {
        uint32_t id = pairs[i].id;
        if (id >= ctx->count || !ctx->schema[id].len || ctx->refs[id] == INT64_MAX)
        {
            ctx->invalid = 1;
            return;
        }
        ctx->refs[id]++;
    }
}

/* ── 커맨드 ───────────────────────────────────────────────── */
static s_replyObject *fs_err(MRedisHandle *h, int rc)
{
    return reply_error(h, rc, mredis_strerror(rc));
}

static int arr_add_str(MRedisHandle *h, s_replyObject *arr, const char *p, uint32_t l)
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

static int fs_find_id(const FsEnt *e, uint32_t n, const string_t *s)
{
    if (s->len == 0) return -1;
    for (uint32_t i = 0; i < n; i++)
        if (e[i].len == s->len && memcmp(e[i].name, s->ptr, s->len) == 0) return (int)i;
    return -1;
}

s_replyObject *fs_command(const FsAdapter *a, MRedisHandle *h,
                          string_t *args[], uint32_t argc, int op)
{
    static const char *const usage[] = {
        "usage: FIELDS key", "usage: FIELDREFS key",
        "usage: FIELDDEL key field [field ...]", "usage: FIELDPRUNE key"};
    FsEnt ents[FS_MAX_FIELD];
    RefCtx *rc = NULL;
    uint32_t n = 0;
    uint64_t hdr;
    s_replyObject *arr = NULL;
    int r, bad = 0;

    if (argc < (op == FS_OP_DEL ? 3u : 2u)) return reply_error(h, SHM_ERR_ARGC, usage[op]);
    if (args[1]->len == 0) return fs_err(h, SHM_ERR_INVAL);

    r = a->acquire(h, args[1]->ptr, args[1]->len, &hdr);
    if (r == SHM_ERR_NOT_FOUND) return op == FS_OP_DEL ? reply_integer(h, 0) : reply_array(h, 0);
    if (r != SHM_OK) return fs_err(h, r);

    r = fs_parse(a, h, hdr, ents, FS_MAX_FIELD, &n);
    if (r != SHM_OK)
    {
        a->release(h, hdr);
        return fs_err(h, r);
    }

    if (op == FS_OP_LIST)
    {
        READ_SNAPSHOT(snapshot);
        arr = rs_array(&snapshot, n);
        for (uint32_t i = 0; arr && !bad && i < n; i++)
            if (ents[i].len) bad = rs_append(&snapshot, arr, rs_string(&snapshot, ents[i].name, ents[i].len));
        a->release(h, hdr);
        if (!arr || bad)
        {
            rs_discard(arr);
            return fs_err(h, SHM_ERR_NOMEM);
        }
        return rs_finish(h, &snapshot, arr);
    }

    /* REFS / DEL / PRUNE : 참조 수가 필요하다 */
    rc = (RefCtx *)calloc(1, sizeof(*rc));
    if (!rc)
    {
        a->release(h, hdr);
        return fs_err(h, SHM_ERR_NOMEM);
    }
    rc->schema = ents;
    rc->count = n;
    if (a->each_row(h, hdr, ref_row, rc) != SHM_OK || rc->invalid)
    {
        free(rc);
        a->release(h, hdr);
        return fs_err(h, SHM_ERR_CORRUPT);
    }

    if (op == FS_OP_REFS)
    {
        READ_SNAPSHOT(snapshot);
        arr = rs_array(&snapshot, (size_t)n * 2);
        for (uint32_t i = 0; arr && !bad && i < n; i++)
        {
            if (!ents[i].len) continue;
            bad = rs_append(&snapshot, arr, rs_string(&snapshot, ents[i].name, ents[i].len)) ||
                  rs_append(&snapshot, arr, rs_integer(&snapshot, (int64_t)rc->refs[i]));
        }
        free(rc);
        a->release(h, hdr);
        if (!arr || bad)
        {
            rs_discard(arr);
            return fs_err(h, SHM_ERR_NOMEM);
        }
        return rs_finish(h, &snapshot, arr);
    }

    if (op == FS_OP_DEL)
    {
        uint8_t mark[FS_MAX_FIELD] = {0};
        int64_t removed = 0;

        /* 1단계: 검증 (하나라도 참조 중이면 아무것도 지우지 않는다) */
        for (uint32_t i = 2; i < argc; i++)
        {
            int id = fs_find_id(ents, n, args[i]);
            char msg[200];

            if (id < 0) continue; /* 등록 안 된 이름은 무시 */
            if (rc->refs[id] > 0)
            {
                snprintf(msg, sizeof(msg),
                         "field '%.*s' 은(는) %llu개 행에서 참조 중 (행에서 먼저 삭제 필요)",
                         (int)(args[i]->len > 60 ? 60 : args[i]->len),
                         args[i]->ptr, (unsigned long long)rc->refs[id]);
                free(rc);
                a->release(h, hdr);
                return reply_error(h, SHM_ERR_INVAL, msg);
            }
            if (!mark[id])
            {
                mark[id] = 1;
                removed++;
            }
        }
        /* 2단계: 적용 */
        if (removed > 0)
        {
            for (uint32_t i = 0; i < n; i++)
                if (mark[i]) ents[i].len = 0;
            if (fs_write(a, h, hdr, ents, n) != 0)
            {
                free(rc);
                a->release(h, hdr);
                return fs_err(h, SHM_ERR_NOMEM);
            }
        }
        free(rc);
        a->release(h, hdr);
        return reply_integer(h, removed);
    }

    /* FS_OP_PRUNE */
    {
        uint8_t mark[FS_MAX_FIELD] = {0};
        uint32_t nrem = 0;

        arr = reply_array(h, n);
        for (uint32_t i = 0; arr && !bad && i < n; i++)
        {
            if (ents[i].len && rc->refs[i] == 0)
            {
                bad = arr_add_str(h, arr, ents[i].name, ents[i].len);
                mark[i] = 1;
                nrem++;
            }
        }
        free(rc);
        if (!arr || bad)
        {
            reply_free(arr);
            a->release(h, hdr);
            return fs_err(h, SHM_ERR_NOMEM);
        }
        if (nrem > 0)
        {
            /* arr 에 이름을 복사해 두었으므로 ents 의 len 만 비운다 */
            for (uint32_t i = 0; i < n; i++)
                if (mark[i]) ents[i].len = 0;
            if (fs_write(a, h, hdr, ents, n) != 0)
            {
                reply_free(arr);
                a->release(h, hdr);
                return fs_err(h, SHM_ERR_NOMEM);
            }
        }
        a->release(h, hdr);
        return arr;
    }
}
