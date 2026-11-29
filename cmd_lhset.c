#include "mredis_command.h"
#include "read_snapshot.h"
/*
 * cmd_lhset.c — Lex score + schema fields (BHSET 대응, score = 문자열)
 */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <time.h>
#include <pthread.h>
#include <strings.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "container_lock_hooks.h"
#include "cmd_lhset.h"
#include "field_schema.h"

/* ── lock ─────────────────────────────────────────────────── */
static inline LHHeader *lh_hdr(MRedisHandle *h, uint64_t off)
{
    return (LHHeader *)OFF2PTR(h, off);
}

static int lh_mutex_init(MRedisHandle *h, uint64_t off)
{
    LHHeader *lh = lh_hdr(h, off);
    pthread_mutexattr_t a;
    if (pthread_mutexattr_init(&a) != 0) return SHM_ERR;
    int rc = pthread_mutexattr_setpshared(&a, PTHREAD_PROCESS_SHARED);
    if (rc == 0) rc = pthread_mutexattr_setrobust(&a, PTHREAD_MUTEX_ROBUST);
    if (rc == 0) rc = pthread_mutex_init(&lh->mutex, &a);
    pthread_mutexattr_destroy(&a);
    return rc == 0 ? SHM_OK : SHM_ERR;
}

static int lh_lock(MRedisHandle *h, uint64_t off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (off == OFFSET_NULL || off % 8 || off < start ||
        off > mapped || sizeof(LHHeader) > mapped - off) return mredis_lock_failure();
    LHHeader *hdr = lh_hdr(h, off);
    CONTAINER_HOOK("LHSET_WAIT", h, off);
    int rc = pthread_mutex_lock(&hdr->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&hdr->mutex);
        return mredis_lock_failure();
    }
    CONTAINER_HOOK("LHSET_LOCKED", h, off);
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&lh_hdr(h, off)->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static void lh_unlock(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&lh_hdr(h, off)->mutex);
}

/* ── schema ───────────────────────────────────────────────── */
typedef FsEnt SchField;

static const FsAdapter g_lh_fs;

static int schema_load(MRedisHandle *h, uint64_t lh_off,
                       SchField *out, uint32_t max_out, uint32_t *out_n)
{
    return fs_parse(&g_lh_fs, h, lh_off, out, max_out, out_n);
}

static int schema_find(MRedisHandle *h, uint64_t lh_off,
                       const char *name, uint32_t nlen)
{
    SchField fields[LHSET_MAX_FIELD];
    uint32_t nf = 0;
    if (nlen == 0) return -1;
    if (schema_load(h, lh_off, fields, LHSET_MAX_FIELD, &nf) != SHM_OK) return -1;
    for (uint32_t i = 0; i < nf; i++)
        if (fields[i].len == nlen && memcmp(fields[i].name, name, nlen) == 0) return (int)i;
    return -1;
}


static int schema_intern(MRedisHandle *h, uint64_t lh_off,
                         const char *name, uint32_t nlen)
{
    return fs_intern(&g_lh_fs, h, lh_off, name, nlen);
}

/* ── row pack/unpack ──────────────────────────────────────── */
typedef FsRowPair RowPair;

static uint64_t row_pack(MRedisHandle *h, const RowPair *pairs, uint32_t n,
                         uint32_t *out_bytes)
{
    uint64_t need = 4;
    for (uint32_t i = 0; i < n; i++)
        need += 8 + (uint64_t)pairs[i].vlen;
    if (need > UINT32_MAX) return OFFSET_NULL;
    uint64_t off = heap_alloc(h, need);
    if (off == OFFSET_NULL) return OFFSET_NULL;
    /* heap_alloc returns a mapped region; base never moves. */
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

static uint64_t row_merge(MRedisHandle *h,
                          uint64_t old_off, uint32_t old_bytes,
                          const RowPair *add, uint32_t nadd,
                          uint32_t *out_bytes, uint32_t *out_np, int *error)
{
    RowPair oldp[LHSET_MAX_FIELD];
    uint32_t nold = 0;
    *error = SHM_ERR_NOMEM;
    if (old_off != OFFSET_NULL || old_bytes)
    {
        if (fs_read_row(h, old_off, old_bytes, oldp, LHSET_MAX_FIELD, &nold) != SHM_OK)
        {
            *error = SHM_ERR_CORRUPT;
            return OFFSET_NULL;
        }
    }

    RowPair merged[LHSET_MAX_FIELD];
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
            if (nm == LHSET_MAX_FIELD)
            {
                *error = SHM_ERR_OVERFLOW;
                return OFFSET_NULL;
            }
            merged[nm++] = add[i];
        }
    }

    size_t tsz = 0;
    for (uint32_t i = 0; i < nm; i++)
    {
        if (merged[i].vlen > SIZE_MAX - tsz) return OFFSET_NULL;
        tsz += merged[i].vlen;
    }
    char *tmp = (char *)malloc(tsz ? tsz : 1);
    if (!tmp) return OFFSET_NULL;
    char *tp = tmp;
    RowPair copy[LHSET_MAX_FIELD];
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
    uint64_t noff = row_pack(h, copy, nm, out_bytes);
    free(tmp);
    if (out_np) *out_np = nm;
    return noff;
}

/* ── score compare / binary search ────────────────────────── */
static int sc_cmp(const void *a, uint32_t alen, const void *b, uint32_t blen)
{
    uint32_t n = alen < blen ? alen : blen;
    int c = (n && a && b) ? memcmp(a, b, n) : 0;
    if (c) return c;
    if (alen < blen) return -1;
    if (alen > blen) return 1;
    return 0;
}

static int entry_cmp(MRedisHandle *h, const LHEntry *e,
                     const void *score, uint32_t slen)
{
    const void *sp = (e->score_len && e->score_offset != OFFSET_NULL)
                         ? OFF2PTR(h, e->score_offset)
                         : "";
    return sc_cmp(sp, e->score_len, score, slen);
}

static LHEntry *arr_checked(MRedisHandle *h, uint64_t lh_off,
                            uint64_t *out_count, uint64_t *out_cap)
{
    /* A peer may grow unrelated regions. Refresh only regions we will use. */
    if (lh_off > h->size || sizeof(LHHeader) > h->size - lh_off)
    {
        if (mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (lh_off > h->size || sizeof(LHHeader) > h->size - lh_off) return NULL;
    }
    LHHeader *lh = lh_hdr(h, lh_off);
    if (!lh || lh->array_offset == OFFSET_NULL || !lh->array_offset) return NULL;
    if (!lh->capacity || lh->count > lh->capacity) return NULL;
    if (lh->capacity > UINT64_MAX / sizeof(LHEntry) || lh->array_offset % _Alignof(LHEntry)) return NULL;
    uint64_t bytes = lh->capacity * sizeof(LHEntry);
    if (!mredis_data_range_valid(h, lh->array_offset, bytes))
    {
        if (h->backend != MREDIS_BACKEND_FILE || mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (!mredis_data_range_valid(h, lh->array_offset, bytes)) return NULL;
    }
    if (out_count) *out_count = lh->count;
    if (out_cap) *out_cap = lh->capacity;
    return (LHEntry *)OFF2PTR(h, lh->array_offset);
}

static int arr_grow(MRedisHandle *h, uint64_t lh_off)
{
    LHHeader *lh = lh_hdr(h, lh_off);
    if (!arr_checked(h, lh_off, NULL, NULL) ||
        lh->capacity > SIZE_MAX / sizeof(LHEntry) - LHSET_CHUNK) return SHM_ERR_CORRUPT;
    uint64_t new_cap = lh->capacity + LHSET_CHUNK;
    uint64_t count = lh->count;
    uint64_t old_arr = lh->array_offset;
    uint64_t new_off = heap_alloc(h, new_cap * sizeof(LHEntry));
    if (new_off == OFFSET_NULL) return SHM_ERR_NOMEM;

    lh = lh_hdr(h, lh_off);
    memcpy(OFF2PTR(h, new_off), OFF2PTR(h, old_arr), count * sizeof(LHEntry));
    memset((LHEntry *)OFF2PTR(h, new_off) + count, 0,
           (new_cap - count) * sizeof(LHEntry));
    lh->array_offset = new_off;
    lh->capacity = new_cap;
    heap_free(h, old_arr);
    return SHM_OK;
}

/* ── lifecycle ────────────────────────────────────────────── */
static uint64_t core_lh_get_off(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx = mredis_hash(key, klen) %
                   ((MRedisHeader *)(h->base))->hash_table_size;
    uint64_t ne = bucket_find(h, idx, key, klen, ENTRY_LHSET, NULL);
    if (ne == OFFSET_NULL) return OFFSET_NULL;
    return ((NameEntry *)OFF2PTR(h, ne))->data_offset;
}

LHHeader *core_lhset_get(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint64_t off = core_lh_get_off(h, key, klen);
    return off == OFFSET_NULL ? NULL : lh_hdr(h, off);
}

static int lh_create_locked(MRedisHandle *h, BucketEntry *bk,
                            const void *key, uint32_t klen, uint64_t *out)
{
    uint64_t hdr_off = heap_alloc(h, sizeof(LHHeader));
    if (hdr_off == OFFSET_NULL) return SHM_ERR_NOMEM;
    LHHeader *lh = lh_hdr(h, hdr_off);
    memset(lh, 0, sizeof(LHHeader));
    if (lh_mutex_init(h, hdr_off) != SHM_OK)
    {
        heap_free(h, hdr_off);
        return SHM_ERR;
    }
    lh->schema_offset = OFFSET_NULL;
    lh->schema_bytes = 0;
    lh->nschema = 0;

    uint64_t arr_off = heap_alloc(h, LHSET_CHUNK * sizeof(LHEntry));
    if (arr_off == OFFSET_NULL)
    {
        pthread_mutex_destroy(&lh_hdr(h, hdr_off)->mutex);
        heap_free(h, hdr_off);
        return SHM_ERR_NOMEM;
    }
    memset(OFF2PTR(h, arr_off), 0, LHSET_CHUNK * sizeof(LHEntry));
    lh = lh_hdr(h, hdr_off);
    lh->array_offset = arr_off;
    lh->count = 0;
    lh->capacity = LHSET_CHUNK;

    uint64_t ne_off = nameentry_alloc(h, key, klen, ENTRY_LHSET, hdr_off);
    if (ne_off == OFFSET_NULL)
    {
        heap_free(h, arr_off);
        pthread_mutex_destroy(&lh_hdr(h, hdr_off)->mutex);
        heap_free(h, hdr_off);
        return SHM_ERR_NOMEM;
    }
    CONTAINER_HOOK("LHSET_LOOKUP", h, hdr_off);
    int rc = lh_lock(h, hdr_off);
    if (rc != SHM_OK)
    {
        nameentry_free(h, ne_off);
        heap_free(h, arr_off);
        pthread_mutex_destroy(&lh_hdr(h, hdr_off)->mutex);
        heap_free(h, hdr_off);
        return rc;
    }
    ((NameEntry *)OFF2PTR(h, ne_off))->next_offset = bk->head_offset;
    bk->head_offset = ne_off;
    *out = hdr_off;
    return SHM_OK;
}

/* Success returns with the header mutex held. Keep the bucket locked
 * until that mutex is acquired so DROP cannot free the header in between. */
int lhset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                  int create, uint64_t *out)
{
    if (!klen) return SHM_ERR_INVAL;
    uint32_t idx = mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size;
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t ne;
    if (bucket_lock_find(h, idx, key, klen, 0, NULL, &ne) != SHM_OK) return SHM_ERR_CORRUPT;
    int rc = SHM_OK;
    if (ne != OFFSET_NULL && create == 2) rc = SHM_ERR_KEY_EXISTS;
    if (ne == OFFSET_NULL && create)
    {
        rc = lh_create_locked(h, bk, key, klen, out);
        bucket_unlock(h, idx);
        if (rc == SHM_OK) CONTAINER_HOOK("LHSET_READY", h, *out);
        return rc;
    }
    if (rc == SHM_OK && ne == OFFSET_NULL) rc = SHM_ERR_NOT_FOUND;
    if (rc == SHM_OK)
    {
        NameEntry *entry = (NameEntry *)OFF2PTR(h, ne);
        if (entry->type != ENTRY_LHSET) rc = SHM_ERR_TYPE;
        else
        {
            *out = entry->data_offset;
            CONTAINER_HOOK("LHSET_LOOKUP", h, *out);
            rc = lh_lock(h, *out);
        }
    }
    bucket_unlock(h, idx);
    if (rc == SHM_OK) CONTAINER_HOOK("LHSET_READY", h, *out);
    return rc;
}

void lhset_release(MRedisHandle *h, uint64_t off)
{
    lh_unlock(h, off);
}

/* ── LHSET ────────────────────────────────────────────────── */
s_replyObject *cmd_lhset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 5 || ((argc - 3) % 2) != 0) return reply_error(h, SHM_ERR_ARGC, "usage: LHSET key score field value [field value ...]");

    if ((argc - 3) / 2 > LHSET_MAX_FIELD) return reply_error(h, SHM_ERR_ARGC, "too many fields (max 256)");

    const void *key = args[1]->ptr;
    uint32_t klen = args[1]->len;
    const void *score = args[2]->ptr;
    uint32_t slen = args[2]->len;

    for (uint32_t i = 3; i + 1 < argc; i += 2)
        if (args[i]->len == 0) return reply_error(h, SHM_ERR_INVAL, "field 이름이 비어있음");

    uint64_t lh_off;
    int err = lhset_acquire(h, key, klen, 1, &lh_off);
    if (err != SHM_OK) return reply_error(h, err, mredis_strerror(err));

    RowPair adds[LHSET_MAX_FIELD];
    uint32_t nadd = 0;
    for (uint32_t i = 3; i + 1 < argc && nadd < LHSET_MAX_FIELD; i += 2)
    {
        int id = schema_intern(h, lh_off, args[i]->ptr, args[i]->len);
        if (id < 0)
        {
            lh_unlock(h, lh_off);
            return reply_error(h, id == SHM_ERR_CORRUPT ? id : SHM_ERR_NOMEM, "invalid or full field schema");
        }
        adds[nadd].id = (uint32_t)id;
        adds[nadd].vptr = args[i + 1]->ptr;
        adds[nadd].vlen = args[i + 1]->len;
        nadd++;
    }

    uint64_t cnt = 0, cap = 0;
    LHEntry *arr = arr_checked(h, lh_off, &cnt, &cap);
    if (!arr)
    {
        lh_unlock(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "array invalid");
    }

    uint64_t pos;
    if (lhset_range_bound(h, arr, cnt, score, slen, 0, &pos) != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid score offset");
    }
    int is_new = 1;
    if (pos < cnt && entry_cmp(h, &arr[pos], score, slen) == 0)
    {
        is_new = 0;
        uint32_t nbytes = 0, nnp = 0;
        uint64_t old_row = arr[pos].row_offset;
        uint32_t old_bytes = arr[pos].row_bytes;
        int merge_rc;
        uint64_t nrow = row_merge(h, old_row, old_bytes, adds, nadd, &nbytes, &nnp, &merge_rc);
        if (nrow == OFFSET_NULL)
        {
            lh_unlock(h, lh_off);
            return reply_error(h, merge_rc, mredis_strerror(merge_rc));
        }
        arr = arr_checked(h, lh_off, &cnt, &cap);
        if (!arr || pos >= cnt)
        {
            heap_free(h, nrow);
            lh_unlock(h, lh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "array invalid");
        }
        arr[pos].row_offset = nrow;
        arr[pos].row_bytes = nbytes;
        arr[pos].npairs = nnp;
        if (old_row != OFFSET_NULL) heap_free(h, old_row);
    }
    else
    {
        if (cnt >= cap)
        {
            int grow_rc = arr_grow(h, lh_off);
            if (grow_rc != SHM_OK)
            {
                lh_unlock(h, lh_off);
                return reply_error(h, grow_rc, mredis_strerror(grow_rc));
            }
            arr = arr_checked(h, lh_off, &cnt, &cap);
            if (!arr)
            {
                lh_unlock(h, lh_off);
                return reply_error(h, SHM_ERR_CORRUPT, "array invalid");
            }
        }
        uint64_t so = heap_alloc(h, slen > 0 ? slen : 1);
        if (so == OFFSET_NULL)
        {
            lh_unlock(h, lh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        if (slen) memcpy(OFF2PTR(h, so), score, slen);
        /* 동일 커맨드 내 중복 field 를 마지막 값으로 병합 (BHSET/CHSET 와 일관) */
        uint32_t nbytes = 0, nnp = 0;
        int merge_rc;
        uint64_t nrow = row_merge(h, OFFSET_NULL, 0, adds, nadd, &nbytes, &nnp, &merge_rc);
        if (nrow == OFFSET_NULL)
        {
            heap_free(h, so);
            lh_unlock(h, lh_off);
            return reply_error(h, merge_rc, mredis_strerror(merge_rc));
        }
        arr = arr_checked(h, lh_off, &cnt, &cap);
        if (!arr || cnt >= cap)
        {
            heap_free(h, so);
            heap_free(h, nrow);
            lh_unlock(h, lh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "array invalid");
        }
        LHHeader *lh = lh_hdr(h, lh_off);
        if (pos < cnt) memmove(&arr[pos + 1], &arr[pos], (cnt - pos) * sizeof(LHEntry));
        arr[pos].score_offset = so;
        arr[pos].score_len = slen;
        arr[pos].row_offset = nrow;
        arr[pos].row_bytes = nbytes;
        arr[pos].npairs = nnp;
        lh->count = cnt + 1;
    }
    lh_unlock(h, lh_off);
    return reply_integer(h, is_new ? 1 : 0);
}

/* ── LHGET ────────────────────────────────────────────────── */
s_replyObject *cmd_lhget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 3) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: LHGET key score [field ...]"));

    uint64_t lh_off;
    int rc = lhset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_nil(&snapshot));
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));

    SchField schema[LHSET_MAX_FIELD];
    uint32_t nsch = 0;
    rc = schema_load(h, lh_off, schema, LHSET_MAX_FIELD, &nsch);
    if (rc != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    }

    uint64_t cnt = 0;
    LHEntry *arr = arr_checked(h, lh_off, &cnt, NULL);
    if (!arr)
    {
        lh_unlock(h, lh_off);
        return rs_finish(h, &snapshot, rs_nil(&snapshot));
    }
    uint64_t pos;
    if (lhset_range_bound(h, arr, cnt, args[2]->ptr, args[2]->len, 0, &pos) != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid score offset");
    }
    if (pos >= cnt || entry_cmp(h, &arr[pos], args[2]->ptr, args[2]->len) != 0)
    {
        lh_unlock(h, lh_off);
        return rs_finish(h, &snapshot, rs_nil(&snapshot));
    }

    RowPair pairs[LHSET_MAX_FIELD];
    uint32_t np = 0;
    rc = fs_read_row(h, arr[pos].row_offset, arr[pos].row_bytes, pairs, LHSET_MAX_FIELD, &np);
    if (rc != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    }

    uint32_t nout = (argc > 3) ? (argc - 3) : 0;
    s_replyObject *fv = rs_array(&snapshot, nout ? nout * 2 : np * 2);
    if (!fv)
    {
        lh_unlock(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM)));
    }

    if (nout == 0)
    {
        for (uint32_t j = 0; j < np; j++)
        {
            uint32_t id = pairs[j].id;
            if (id < nsch) rs_append(&snapshot, fv, rs_string(&snapshot, schema[id].name, schema[id].len));
            else rs_append(&snapshot, fv, rs_string(&snapshot, "?", 1));
            rs_append(&snapshot, fv, rs_string(&snapshot, pairs[j].vptr, pairs[j].vlen));
        }
    }
    else
    {
        for (uint32_t f = 0; f < nout; f++)
        {
            const char *fn = args[3 + f]->ptr;
            uint32_t fl = args[3 + f]->len;
            rs_append(&snapshot, fv, rs_string(&snapshot, fn, fl));
            int id = rs_field_id(schema, nsch, fn, fl);
            int found = 0;
            if (id >= 0)
            {
                for (uint32_t j = 0; j < np; j++)
                {
                    if ((int)pairs[j].id == id)
                    {
                        rs_append(&snapshot, fv, rs_string(&snapshot, pairs[j].vptr, pairs[j].vlen));
                        found = 1;
                        break;
                    }
                }
            }
            if (!found) rs_append(&snapshot, fv, rs_nil(&snapshot));
        }
    }
    lh_unlock(h, lh_off);
    return rs_finish(h, &snapshot, fv);
}

/* ── range helpers ────────────────────────────────────────── */
typedef struct
{
    const char *fname;
    uint32_t flen;
    const char *vname;
    uint32_t vlen;
    int id;
} LhCond;

static int row_value_eq(const RowPair *pairs, uint32_t np, int field_id,
                        const char *vptr, uint32_t vlen)
{
    if (field_id < 0) return 0;
    for (uint32_t j = 0; j < np; j++)
    {
        if ((int)pairs[j].id == field_id)
        {
            if (pairs[j].vlen != vlen) return 0;
            return vlen == 0 || memcmp(pairs[j].vptr, vptr, vlen) == 0;
        }
    }
    return 0;
}

static int row_matches(const RowPair *pairs, uint32_t np,
                       const LhCond *filters, uint32_t nfilt,
                       const LhCond *excludes, uint32_t nexcl)
{
    for (uint32_t i = 0; i < nfilt; i++)
        if (!row_value_eq(pairs, np, filters[i].id, filters[i].vname, filters[i].vlen)) return 0;
    for (uint32_t i = 0; i < nexcl; i++)
        if (row_value_eq(pairs, np, excludes[i].id, excludes[i].vname, excludes[i].vlen)) return 0;
    return 1;
}

static int parse_range_opts(string_t *args[], uint32_t argc, uint32_t start,
                            int64_t *lim_off, int64_t *lim_cnt,
                            LhCond *filters, uint32_t *nfilt,
                            LhCond *excludes, uint32_t *nexcl,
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
            if (*nfilt >= LHSET_MAX_FIELD) return -3;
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
            if (*nexcl >= LHSET_MAX_FIELD) return -5;
            excludes[*nexcl].fname = args[i + 1]->ptr;
            excludes[*nexcl].flen = args[i + 1]->len;
            excludes[*nexcl].vname = args[i + 2]->ptr;
            excludes[*nexcl].vlen = args[i + 2]->len;
            excludes[*nexcl].id = -1;
            (*nexcl)++;
            i += 3;
            continue;
        }
        *out_fields = &args[i];
        *nout = argc - i;
        break;
    }
    return 0;
}

static void bound_from_arg(string_t *arg, const void **p, uint32_t *len, int *excl)
{
    *excl = 0;
    *p = arg->ptr;
    *len = arg->len;
    if (arg->len >= 1)
    {
        if (arg->ptr[0] == '(')
        {
            *excl = 1;
            *p = arg->ptr + 1;
            *len = arg->len - 1;
        }
        else if (arg->ptr[0] == '[')
        {
            *excl = 0;
            *p = arg->ptr + 1;
            *len = arg->len - 1;
        }
    }
}

int lhset_range_bound(MRedisHandle *h, const LHEntry *arr, uint64_t count,
                          const void *score, uint32_t slen, int upper, uint64_t *out)
{
    uint64_t lo = 0, hi = count;
    while (lo < hi)
    {
        uint64_t mid = lo + (hi - lo) / 2;
        if (!mredis_data_range_valid(h, arr[mid].score_offset, arr[mid].score_len)) return SHM_ERR_CORRUPT;
        int cmp = entry_cmp(h, &arr[mid], score, slen);
        if (cmp < 0 || (upper && cmp == 0)) lo = mid + 1;
        else hi = mid;
    }
    *out = lo;
    return SHM_OK;
}

static s_replyObject *lh_range_query(MRedisHandle *h,
                                     const void *key, uint32_t klen,
                                     const void *mn, uint32_t mn_len, int mn_excl,
                                     const void *mx, uint32_t mx_len, int mx_excl,
                                     int reverse,
                                     int64_t lim_off, int64_t lim_cnt,
                                     LhCond *filters, uint32_t nfilt,
                                     LhCond *excludes, uint32_t nexcl,
                                     string_t **out_fields, uint32_t nout)
{
    READ_SNAPSHOT(snapshot);
    if (sc_cmp(mn, mn_len, mx, mx_len) > 0) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));

    uint64_t lh_off;
    int rc = lhset_acquire(h, key, klen, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));

    SchField schema[LHSET_MAX_FIELD];
    uint32_t nsch = 0;
    rc = schema_load(h, lh_off, schema, LHSET_MAX_FIELD, &nsch);
    if (rc != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    }

    for (uint32_t i = 0; i < nfilt; i++)
        filters[i].id = rs_field_id(schema, nsch, filters[i].fname, filters[i].flen);
    for (uint32_t i = 0; i < nexcl; i++)
        excludes[i].id = rs_field_id(schema, nsch, excludes[i].fname, excludes[i].flen);

    uint64_t cnt = 0;
    LHEntry *arr = arr_checked(h, lh_off, &cnt, NULL);
    if (!arr)
    {
        int has_entries = lh_hdr(h, lh_off)->count != 0;
        lh_unlock(h, lh_off);
        if (has_entries) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "LHSET invalid entry array"));
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }

    uint64_t lo, hi;
    if (lhset_range_bound(h, arr, cnt, mn, mn_len, mn_excl, &lo) != SHM_OK ||
        lhset_range_bound(h, arr, cnt, mx, mx_len, !mx_excl, &hi) != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "LHSET score outside mapped heap"));
    }

    READ_SNAPSHOT(packed);
    ReadPacked *rows = NULL, **tail = &rows;
    if (rs_schema_copy(&packed, schema, nsch) != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return reply_error(h, SHM_ERR_NOMEM, "schema snapshot allocation failed");
    }
    int64_t skipped = 0, collected = 0;
    for (uint64_t k = 0; k < (hi > lo ? hi - lo : 0) && (lim_cnt < 0 || collected < lim_cnt); k++)
    {
        uint64_t i = reverse ? hi - 1 - k : lo + k;
        if (!mredis_data_range_valid(h, arr[i].score_offset, arr[i].score_len) ||
            !mredis_data_range_valid(h, arr[i].row_offset, arr[i].row_bytes))
        {
            lh_unlock(h, lh_off);
            return rs_finish(h, &packed, rs_error(&packed, SHM_ERR_CORRUPT, "LHSET score or row outside mapped heap"));
        }
        if (nfilt || nexcl)
        {
            RowPair pairs[FS_MAX_FIELD];
            uint32_t np = 0;
            rc = fs_read_row(h, arr[i].row_offset, arr[i].row_bytes, pairs, FS_MAX_FIELD, &np);
            if (rc != SHM_OK)
            {
                lh_unlock(h, lh_off);
                return rs_finish(h, &packed, rs_error(&packed, rc, mredis_strerror(rc)));
            }
            if (!row_matches(pairs, np, filters, nfilt, excludes, nexcl)) continue;
        }
        if (skipped < lim_off)
        {
            skipped++;
            continue;
        }
        ReadPacked *row = rs_packed_add(&packed, 0, arr[i].score_len ? OFF2PTR(h, arr[i].score_offset) : "", arr[i].score_len, arr[i].row_bytes ? OFF2PTR(h, arr[i].row_offset) : "", arr[i].row_bytes);
        if (!row) break;
        *tail = row;
        tail = &row->next;
        collected++;
    }
    lh_unlock(h, lh_off);
    return rs_packed_reply(h, &packed, rows, (size_t)collected, 1, schema, nsch, out_fields, nout);
}

s_replyObject *cmd_lhrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: LHRANGE key min max [LIMIT…] [FILTER…] [EXCLUDE…] [field…]");
    const void *mn, *mx;
    uint32_t mn_len, mx_len;
    int mn_excl, mx_excl;
    bound_from_arg(args[2], &mn, &mn_len, &mn_excl);
    bound_from_arg(args[3], &mx, &mx_len, &mx_excl);
    int64_t lim_off = 0, lim_cnt = -1;
    LhCond filters[LHSET_MAX_FIELD], excludes[LHSET_MAX_FIELD];
    uint32_t nfilt = 0, nexcl = 0, nout = 0;
    string_t **out_fields = NULL;
    if (parse_range_opts(args, argc, 4, &lim_off, &lim_cnt, filters, &nfilt, excludes, &nexcl, &out_fields, &nout) < 0) return reply_error(h, SHM_ERR_ARGC, "bad LIMIT/FILTER/EXCLUDE");
    return lh_range_query(h, args[1]->ptr, args[1]->len,
                          mn, mn_len, mn_excl, mx, mx_len, mx_excl,
                          0, lim_off, lim_cnt,
                          filters, nfilt, excludes, nexcl, out_fields, nout);
}

s_replyObject *cmd_lhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: LHREVRANGE key max min [LIMIT…] [FILTER…] [EXCLUDE…] [field…]");
    const void *mx, *mn;
    uint32_t mx_len, mn_len;
    int mx_excl, mn_excl;
    bound_from_arg(args[2], &mx, &mx_len, &mx_excl);
    bound_from_arg(args[3], &mn, &mn_len, &mn_excl);
    int64_t lim_off = 0, lim_cnt = -1;
    LhCond filters[LHSET_MAX_FIELD], excludes[LHSET_MAX_FIELD];
    uint32_t nfilt = 0, nexcl = 0, nout = 0;
    string_t **out_fields = NULL;
    if (parse_range_opts(args, argc, 4, &lim_off, &lim_cnt, filters, &nfilt, excludes, &nexcl, &out_fields, &nout) < 0) return reply_error(h, SHM_ERR_ARGC, "bad LIMIT/FILTER/EXCLUDE");
    return lh_range_query(h, args[1]->ptr, args[1]->len,
                          mn, mn_len, mn_excl, mx, mx_len, mx_excl,
                          1, lim_off, lim_cnt,
                          filters, nfilt, excludes, nexcl, out_fields, nout);
}

/* ── LHDEL ────────────────────────────────────────────────── */
static int lh_remove_row(MRedisHandle *h, uint64_t header, LHEntry *arr, uint64_t count, uint64_t pos)
{
    LHEntry old = arr[pos];
    if (!mredis_data_range_valid(h, old.score_offset, old.score_len) ||
        old.row_bytes < 4 || !mredis_data_range_valid(h, old.row_offset, old.row_bytes)) return SHM_ERR_CORRUPT;
    if (pos + 1 < count) memmove(&arr[pos], &arr[pos + 1], (count - pos - 1) * sizeof(*arr));
    lh_hdr(h, header)->count = count - 1;
    int rc = heap_free(h, old.score_offset);
    int row_rc = heap_free(h, old.row_offset);
    return rc == SHM_OK ? row_rc : rc;
}

s_replyObject *cmd_lhdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: LHDEL key score [field ...]");

    uint64_t lh_off;
    int rc = lhset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t cnt = 0, cap = 0;
    LHEntry *arr = arr_checked(h, lh_off, &cnt, &cap);
    if (!arr)
    {
        lh_unlock(h, lh_off);
        return reply_integer(h, 0);
    }
    uint64_t pos;
    if (lhset_range_bound(h, arr, cnt, args[2]->ptr, args[2]->len, 0, &pos) != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "invalid score offset");
    }
    if (pos >= cnt || entry_cmp(h, &arr[pos], args[2]->ptr, args[2]->len) != 0)
    {
        lh_unlock(h, lh_off);
        return reply_integer(h, 0);
    }

    if (argc == 3)
    {
        rc = lh_remove_row(h, lh_off, arr, cnt, pos);
        if (rc != SHM_OK)
        {
            lh_unlock(h, lh_off);
            return reply_error(h, rc, mredis_strerror(rc));
        }
        lh_unlock(h, lh_off);
        return reply_integer(h, 1);
    }

    /* 필드만 삭제 */
    RowPair pairs[LHSET_MAX_FIELD];
    uint32_t np = 0;
    rc = fs_read_row(h, arr[pos].row_offset, arr[pos].row_bytes, pairs, LHSET_MAX_FIELD, &np);
    if (rc != SHM_OK)
    {
        lh_unlock(h, lh_off);
        return reply_error(h, rc, mredis_strerror(rc));
    }

    int removed = 0;
    for (uint32_t a = 3; a < argc; a++)
    {
        int id = schema_find(h, lh_off, args[a]->ptr, args[a]->len);
        if (id < 0) continue;
        for (uint32_t j = 0; j < np;)
        {
            if ((int)pairs[j].id == id)
            {
                memmove(&pairs[j], &pairs[j + 1], (np - j - 1) * sizeof(RowPair));
                np--;
                removed++;
            }
            else j++;
        }
    }

    uint64_t old_row = arr[pos].row_offset;
    if (np == 0)
    {
        rc = lh_remove_row(h, lh_off, arr, cnt, pos);
        if (rc != SHM_OK)
        {
            lh_unlock(h, lh_off);
            return reply_error(h, rc, mredis_strerror(rc));
        }
    }
    else
    {
        /* 값 복사 후 재팩 */
        size_t tsz = 0;
        for (uint32_t i = 0; i < np; i++)
        {
            if (pairs[i].vlen > SIZE_MAX - tsz)
            {
                lh_unlock(h, lh_off);
                return reply_error(h, SHM_ERR_OVERFLOW, mredis_strerror(SHM_ERR_OVERFLOW));
            }
            tsz += pairs[i].vlen;
        }
        char *tmp = (char *)malloc(tsz ? tsz : 1);
        if (!tmp)
        {
            lh_unlock(h, lh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        char *tp = tmp;
        RowPair copy[LHSET_MAX_FIELD];
        for (uint32_t i = 0; i < np; i++)
        {
            copy[i].id = pairs[i].id;
            copy[i].vlen = pairs[i].vlen;
            copy[i].vptr = tp;
            if (pairs[i].vlen)
            {
                memcpy(tp, pairs[i].vptr, pairs[i].vlen);
                tp += pairs[i].vlen;
            }
        }
        uint32_t nbytes = 0;
        uint64_t nrow = row_pack(h, copy, np, &nbytes);
        free(tmp);
        if (nrow == OFFSET_NULL)
        {
            lh_unlock(h, lh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        arr = arr_checked(h, lh_off, &cnt, &cap);
        if (!arr || pos >= cnt)
        {
            heap_free(h, nrow);
            lh_unlock(h, lh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "array invalid");
        }
        arr[pos].row_offset = nrow;
        arr[pos].row_bytes = nbytes;
        arr[pos].npairs = np;
        if (old_row != OFFSET_NULL) heap_free(h, old_row);
    }
    lh_unlock(h, lh_off);
    return reply_integer(h, removed);
}

s_replyObject *cmd_lhcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: LHCARD key");
    uint64_t lh_off;
    int rc = lhset_acquire(h, args[1]->ptr, args[1]->len, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    int64_t c = (int64_t)lh_hdr(h, lh_off)->count;
    lh_unlock(h, lh_off);
    return reply_integer(h, c);
}

/* ── field 정보 관리 어댑터 (FIELDS / FIELDREFS / FIELDDEL / FIELDPRUNE) ── */
static int lh_fs_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                         uint64_t *hdr)
{
    int rc = lhset_acquire(h, key, klen, 0, hdr);
    return rc == SHM_ERR_TYPE ? SHM_ERR_NOT_FOUND : rc;
}

static void lh_fs_release(MRedisHandle *h, uint64_t hdr)
{
    lh_unlock(h, hdr);
}

static void lh_fs_schema(MRedisHandle *h, uint64_t hdr,
                         uint64_t **off, uint32_t **bytes, uint32_t **cnt)
{
    LHHeader *lh = lh_hdr(h, hdr);
    *off = &lh->schema_offset;
    *bytes = &lh->schema_bytes;
    *cnt = &lh->nschema;
}

static int lh_fs_rows(MRedisHandle *h, uint64_t hdr, FsRowFn fn, void *ctx)
{
    uint64_t cnt = 0;
    LHEntry *arr = arr_checked(h, hdr, &cnt, NULL);
    if (!arr) return SHM_ERR_CORRUPT;
    for (uint64_t i = 0; i < cnt; i++)
    {
        if (arr[i].row_bytes < 4 || !mredis_data_range_valid(h, arr[i].row_offset, arr[i].row_bytes)) return SHM_ERR_CORRUPT;
        fn(OFF2PTR(h, arr[i].row_offset), arr[i].row_bytes, ctx);
    }
    return SHM_OK;
}

static const FsAdapter g_lh_fs = {
    "LHSET", lh_fs_acquire, lh_fs_release, lh_fs_schema, lh_fs_rows};

const FsAdapter *lhset_fs_adapter(void)
{
    return &g_lh_fs;
}

/* LHFIELDS key : 스키마에 등록된 field 이름 목록 (id 순서) */
s_replyObject *cmd_lhfields(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return fs_command(&g_lh_fs, h, args, argc, FS_OP_LIST);
}

s_replyObject *cmd_lhdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: LHDROP key");
    int r = drop_lhset(h, args[1]->ptr, args[1]->len);
    if (r == SHM_ERR_NOT_FOUND) return reply_error(h, SHM_ERR_NOT_FOUND, mredis_strerror(SHM_ERR_NOT_FOUND));
    if (r != SHM_OK) return reply_error(h, r, mredis_strerror(r));
    return reply_ok(h);
}

int drop_lhset(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx = mredis_hash(key, klen) %
                   ((MRedisHeader *)(h->base))->hash_table_size;
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_LHSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t lh_off = ne->data_offset;
    int rc = lh_lock(h, lh_off);
    if (rc != SHM_OK)
    {
        bucket_unlock(h, idx);
        return rc;
    }
    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    uint64_t c = 0;
    LHEntry *arr = arr_checked(h, lh_off, &c, NULL);
    LHHeader *lh = lh_hdr(h, lh_off);
    uint64_t arr_off = lh->array_offset;
    uint64_t sch_off = lh->schema_offset;
    if (arr)
    {
        for (uint64_t i = 0; i < c; i++)
        {
            if (arr[i].score_offset != OFFSET_NULL) heap_free(h, arr[i].score_offset);
            if (arr[i].row_offset != OFFSET_NULL) heap_free(h, arr[i].row_offset);
        }
    }
    if (arr_off != OFFSET_NULL && arr_off != 0) heap_free(h, arr_off);
    if (sch_off != OFFSET_NULL && sch_off != 0) heap_free(h, sch_off);
    lh_unlock(h, lh_off);
    pthread_mutex_destroy(&lh_hdr(h, lh_off)->mutex);
    heap_free(h, lh_off);
    return SHM_OK;
}
