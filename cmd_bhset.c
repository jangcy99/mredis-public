#include "mredis_command.h"
#include "read_snapshot.h"
#include <strings.h>
/*
 * cmd_bhset.c — score 정렬 + 스키마(field id) + sparse value row
 *
 * 스키마: 키당 field 이름 1회 저장
 * 행:    [npairs][id][vlen][value]…  (이름 없음)
 */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <time.h>
#include <pthread.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "container_lock_hooks.h"
#include "cmd_bhset.h"
#include "field_schema.h"

/* ── 락 ──────────────────────────────────────────────────── */
static inline BHHeader *bh_hdr(MRedisHandle *h, uint64_t off)
{
    return (BHHeader *)OFF2PTR(h, off);
}

static int bh_mutex_init(MRedisHandle *h, uint64_t off)
{
    BHHeader *bh = bh_hdr(h, off);
    pthread_mutexattr_t a;
    if (pthread_mutexattr_init(&a) != 0) return SHM_ERR;
    int rc = pthread_mutexattr_setpshared(&a, PTHREAD_PROCESS_SHARED);
    if (rc == 0) rc = pthread_mutexattr_setrobust(&a, PTHREAD_MUTEX_ROBUST);
    if (rc == 0) rc = pthread_mutex_init(&bh->mutex, &a);
    pthread_mutexattr_destroy(&a);
    return rc == 0 ? SHM_OK : SHM_ERR;
}

static int bh_lock(MRedisHandle *h, uint64_t off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (off == OFFSET_NULL || off % 8 || off < start ||
        off > mapped || sizeof(BHHeader) > mapped - off) return mredis_lock_failure();
    BHHeader *hdr = bh_hdr(h, off);
    CONTAINER_HOOK("BHSET_WAIT", h, off);
    int rc = pthread_mutex_lock(&hdr->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&hdr->mutex);
        return mredis_lock_failure();
    }
    CONTAINER_HOOK("BHSET_LOCKED", h, off);
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&bh_hdr(h, off)->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static void bh_unlock(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&bh_hdr(h, off)->mutex);
}

/* ── 스키마: [n:u32][flen:u32][name…]… ───────────────────── */
typedef FsEnt SchField;

static const FsAdapter g_bh_fs;

static int schema_load(MRedisHandle *h, uint64_t bh_off,
                       SchField *out, uint32_t max_out, uint32_t *out_n)
{
    return fs_parse(&g_bh_fs, h, bh_off, out, max_out, out_n);
}


/* field 이름 → id. 없으면 스키마에 추가 (삭제된 슬롯 재사용). 반환 id 또는 -1 */
static int schema_intern(MRedisHandle *h, uint64_t bh_off,
                         const char *name, uint32_t nlen)
{
    return fs_intern(&g_bh_fs, h, bh_off, name, nlen);
}

static int schema_find(MRedisHandle *h, uint64_t bh_off,
                       const char *name, uint32_t nlen)
{
    SchField fields[BHSET_MAX_FIELD];
    uint32_t nf = 0;
    if (nlen == 0) return -1;
    if (schema_load(h, bh_off, fields, BHSET_MAX_FIELD, &nf) != SHM_OK) return -1;
    for (uint32_t i = 0; i < nf; i++)
    {
        if (fields[i].len == nlen && memcmp(fields[i].name, name, nlen) == 0) return (int)i;
    }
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
    RowPair oldp[BHSET_MAX_FIELD];
    uint32_t nold = 0;
    *error = SHM_ERR_NOMEM;
    if (old_off != OFFSET_NULL || old_bytes)
    {
        if (fs_read_row(h, old_off, old_bytes, oldp, BHSET_MAX_FIELD, &nold) != SHM_OK)
        {
            *error = SHM_ERR_CORRUPT;
            return OFFSET_NULL;
        }
    }

    RowPair merged[BHSET_MAX_FIELD];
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
            if (nm >= BHSET_MAX_FIELD) break;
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
    RowPair copy[BHSET_MAX_FIELD];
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

/* ── 배열 ────────────────────────────────────────────────── */
static uint64_t lower_bound(const BHEntry *arr, uint64_t n, uint64_t score)
{
    if (!arr || n == 0) return 0;
    uint64_t lo = 0, hi = n;
    while (lo < hi)
    {
        uint64_t mid = lo + (hi - lo) / 2;
        if (arr[mid].score < score) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}

static uint64_t upper_bound(const BHEntry *arr, uint64_t n, uint64_t score)
{
    if (!arr || n == 0) return 0;
    uint64_t lo = 0, hi = n;
    while (lo < hi)
    {
        uint64_t mid = lo + (hi - lo) / 2;
        if (arr[mid].score <= score) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}

static BHEntry *arr_checked(MRedisHandle *h, uint64_t bh_off,
                            uint64_t *cnt, uint64_t *cap)
{
    /* A peer may grow unrelated regions. Refresh only regions we will use. */
    if (bh_off > h->size || sizeof(BHHeader) > h->size - bh_off)
    {
        if (mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (bh_off > h->size || sizeof(BHHeader) > h->size - bh_off) return NULL;
    }

    BHHeader *bh = bh_hdr(h, bh_off);
    if (bh->array_offset == OFFSET_NULL || bh->array_offset == 0) return NULL;
    if (bh->capacity == 0 || bh->count > bh->capacity) return NULL;
    if (bh->capacity > UINT64_MAX / sizeof(BHEntry) || bh->array_offset % _Alignof(BHEntry)) return NULL;
    uint64_t bytes = bh->capacity * sizeof(BHEntry);
    if (!mredis_data_range_valid(h, bh->array_offset, bytes))
    {
        if (h->backend != MREDIS_BACKEND_FILE || mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (!mredis_data_range_valid(h, bh->array_offset, bytes)) return NULL;
    }
    if (cnt) *cnt = bh->count;
    if (cap) *cap = bh->capacity;
    return (BHEntry *)OFF2PTR(h, bh->array_offset);
}

static int bh_grow(MRedisHandle *h, uint64_t bh_off)
{
    BHHeader *bh = bh_hdr(h, bh_off);
    if (!arr_checked(h, bh_off, NULL, NULL) ||
        bh->capacity > SIZE_MAX / sizeof(BHEntry) - BHSET_CHUNK) return SHM_ERR_CORRUPT;
    uint64_t new_cap = bh->capacity + BHSET_CHUNK;
    uint64_t count = bh->count;
    uint64_t old_arr = bh->array_offset;
    uint64_t new_off = heap_alloc(h, new_cap * sizeof(BHEntry));
    if (new_off == OFFSET_NULL) return SHM_ERR_NOMEM;

    bh = bh_hdr(h, bh_off);
    memcpy(OFF2PTR(h, new_off), OFF2PTR(h, old_arr), count * sizeof(BHEntry));
    memset((BHEntry *)OFF2PTR(h, new_off) + count, 0,
           (new_cap - count) * sizeof(BHEntry));
    bh->array_offset = new_off;
    bh->capacity = new_cap;
    heap_free(h, old_arr);
    return SHM_OK;
}

static int bh_create_locked(MRedisHandle *h, BucketEntry *bk,
                            const void *key, uint32_t klen, uint64_t *out)
{
    uint64_t hdr_off = heap_alloc(h, sizeof(BHHeader));
    if (hdr_off == OFFSET_NULL) return SHM_ERR_NOMEM;

    BHHeader *bh = bh_hdr(h, hdr_off);
    memset(bh, 0, sizeof(BHHeader));
    if (bh_mutex_init(h, hdr_off) != SHM_OK)
    {
        heap_free(h, hdr_off);
        return SHM_ERR;
    }
    bh->schema_offset = OFFSET_NULL;
    bh->schema_bytes = 0;
    bh->nschema = 0;

    uint64_t arr_off = heap_alloc(h, BHSET_CHUNK * sizeof(BHEntry));
    if (arr_off == OFFSET_NULL)
    {
        pthread_mutex_destroy(&bh_hdr(h, hdr_off)->mutex);
        heap_free(h, hdr_off);
        return SHM_ERR_NOMEM;
    }
    bh = bh_hdr(h, hdr_off);
    memset(OFF2PTR(h, arr_off), 0, BHSET_CHUNK * sizeof(BHEntry));
    bh->array_offset = arr_off;
    bh->count = 0;
    bh->capacity = BHSET_CHUNK;

    uint64_t ne_off = nameentry_alloc(h, key, klen, ENTRY_BHSET, hdr_off);
    if (ne_off == OFFSET_NULL)
    {
        bh = bh_hdr(h, hdr_off);
        heap_free(h, arr_off);
        pthread_mutex_destroy(&bh->mutex);
        heap_free(h, hdr_off);
        return SHM_ERR_NOMEM;
    }
    CONTAINER_HOOK("BHSET_LOOKUP", h, hdr_off);
    int rc = bh_lock(h, hdr_off);
    if (rc != SHM_OK)
    {
        nameentry_free(h, ne_off);
        heap_free(h, arr_off);
        pthread_mutex_destroy(&bh_hdr(h, hdr_off)->mutex);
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
int bhset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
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
        rc = bh_create_locked(h, bk, key, klen, out);
        bucket_unlock(h, idx);
        if (rc == SHM_OK) CONTAINER_HOOK("BHSET_READY", h, *out);
        return rc;
    }
    if (rc == SHM_OK && ne == OFFSET_NULL) rc = SHM_ERR_NOT_FOUND;
    if (rc == SHM_OK)
    {
        NameEntry *entry = (NameEntry *)OFF2PTR(h, ne);
        if (entry->type != ENTRY_BHSET) rc = SHM_ERR_TYPE;
        else
        {
            *out = entry->data_offset;
            CONTAINER_HOOK("BHSET_LOOKUP", h, *out);
            rc = bh_lock(h, *out);
        }
    }
    bucket_unlock(h, idx);
    if (rc == SHM_OK) CONTAINER_HOOK("BHSET_READY", h, *out);
    return rc;
}

void bhset_release(MRedisHandle *h, uint64_t off)
{
    bh_unlock(h, off);
}

/* ── BHSET ───────────────────────────────────────────────── */
s_replyObject *cmd_bhset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 5 || ((argc - 3) % 2) != 0) return reply_error(h, SHM_ERR_ARGC, "usage: BHSET key score field value [field value ...]");

    const char *key = args[1]->ptr;
    uint32_t klen = args[1]->len;
    uint64_t score;
    if (mredis_arg_u64(args[2], &score)) return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");

    uint32_t npairs = (argc - 3) / 2;
    if (npairs > BHSET_MAX_FIELD) return reply_error(h, SHM_ERR_ARGC, "too many fields (max 256)");

    for (uint32_t i = 0; i < npairs; i++)
        if (args[3 + i * 2]->len == 0) return reply_error(h, SHM_ERR_INVAL, "field 이름이 비어있음");

    uint64_t bh_off;
    int err = bhset_acquire(h, key, klen, 1, &bh_off);
    if (err != SHM_OK) return reply_error(h, err, mredis_strerror(err));

    /* field → id (스키마 intern). 값은 나중에 row_merge 에서 복사 */
    RowPair adds[BHSET_MAX_FIELD];
    for (uint32_t i = 0; i < npairs; i++)
    {
        int id = schema_intern(h, bh_off,
                               args[3 + i * 2]->ptr, args[3 + i * 2]->len);
        if (id < 0)
        {
            bh_unlock(h, bh_off);
            return reply_error(h, id == SHM_ERR_CORRUPT ? id : SHM_ERR_NOMEM, "invalid or full field schema");
        }
        adds[i].id = (uint32_t)id;
        adds[i].vptr = args[3 + i * 2 + 1]->ptr;
        adds[i].vlen = args[3 + i * 2 + 1]->len;
    }

    for (int try = 0; try < 4; try++)
    {
        uint64_t cnt = 0, cap = 0;
        BHEntry *arr = arr_checked(h, bh_off, &cnt, &cap);
        if (!arr)
        {
            bh_unlock(h, bh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "bhset array invalid");
        }
        BHHeader *bh = bh_hdr(h, bh_off);
        uint64_t pos = lower_bound(arr, cnt, score);

        if (pos < cnt && arr[pos].score == score)
        {
            uint64_t old_row = arr[pos].row_offset;
            uint32_t old_bytes = arr[pos].row_bytes;
            uint32_t nbytes = 0, np = 0;
            int merge_rc;
            uint64_t nrow = row_merge(h, old_row, old_bytes, adds, npairs,
                                      &nbytes, &np, &merge_rc);
            if (nrow == OFFSET_NULL)
            {
                bh_unlock(h, bh_off);
                return reply_error(h, merge_rc, mredis_strerror(merge_rc));
            }
            arr = arr_checked(h, bh_off, &cnt, &cap);
            if (!arr || pos >= cnt)
            {
                if (nrow != old_row) heap_free(h, nrow);
                bh_unlock(h, bh_off);
                return reply_error(h, SHM_ERR_CORRUPT, "bhset array invalid");
            }
            arr[pos].row_offset = nrow;
            arr[pos].row_bytes = nbytes;
            arr[pos].npairs = np;
            if (old_row != OFFSET_NULL && old_row != nrow) heap_free(h, old_row);
            bh_unlock(h, bh_off);
            return reply_integer(h, 0);
        }

        if (cnt >= cap)
        {
            int grow_rc = bh_grow(h, bh_off);
            if (grow_rc != SHM_OK)
            {
                bh_unlock(h, bh_off);
                return reply_error(h, grow_rc, mredis_strerror(grow_rc));
            }
            continue;
        }

        uint32_t nbytes = 0, np = 0;
        int merge_rc;
        uint64_t nrow = row_merge(h, OFFSET_NULL, 0, adds, npairs, &nbytes, &np, &merge_rc);
        if (nrow == OFFSET_NULL)
        {
            bh_unlock(h, bh_off);
            return reply_error(h, merge_rc, mredis_strerror(merge_rc));
        }
        arr = arr_checked(h, bh_off, &cnt, &cap);
        if (!arr || cnt >= cap)
        {
            heap_free(h, nrow);
            bh_unlock(h, bh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "bhset array invalid");
        }
        bh = bh_hdr(h, bh_off);
        if (pos < cnt) memmove(&arr[pos + 1], &arr[pos], (cnt - pos) * sizeof(BHEntry));
        arr[pos].score = score;
        arr[pos].row_offset = nrow;
        arr[pos].row_bytes = nbytes;
        arr[pos].npairs = np;
        bh->count = cnt + 1;
        bh_unlock(h, bh_off);
        return reply_integer(h, 1);
    }

    bh_unlock(h, bh_off);
    return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
}

/* ── BHRANGE / BHREVRANGE 공통 ───────────────────────────────
 * reverse=0: score 오름차순 [lo, hi)
 * reverse=1: score 내림차순 hi-1 → lo
 * lim_off / lim_cnt: lim_cnt < 0 이면 제한 없음 (매칭 결과 기준)
 * FILTER field value : 해당 field 값이 value 인 행만 포함 (AND)
 * EXCLUDE field value: 해당 field 값이 value 인 행 제외
 * out_fields: 응답에 포함할 field (0이면 전체)
 */
typedef struct
{
    const char *fname;
    uint32_t flen;
    const char *vname;
    uint32_t vlen;
    int id; /* schema id, -1 if unknown */
} BhCond;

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
                       const BhCond *filters, uint32_t nfilt,
                       const BhCond *excludes, uint32_t nexcl)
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

static s_replyObject *bh_range_query(MRedisHandle *h,
                                     const void *key, uint32_t klen,
                                     uint64_t mn, uint64_t mx,
                                     int reverse,
                                     int64_t lim_off, int64_t lim_cnt,
                                     BhCond *filters, uint32_t nfilt,
                                     BhCond *excludes, uint32_t nexcl,
                                     string_t **out_fields, uint32_t nout)
{
    READ_SNAPSHOT(snapshot);
    if (mn > mx) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));

    uint64_t bh_off;
    int rc = bhset_acquire(h, key, klen, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));

    SchField schema[BHSET_MAX_FIELD];
    uint32_t nsch = 0;
    rc = schema_load(h, bh_off, schema, BHSET_MAX_FIELD, &nsch);
    if (rc != SHM_OK)
    {
        bh_unlock(h, bh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    }

    /* resolve condition field ids under lock */
    for (uint32_t i = 0; i < nfilt; i++)
        filters[i].id = rs_field_id(schema, nsch, filters[i].fname, filters[i].flen);
    for (uint32_t i = 0; i < nexcl; i++)
        excludes[i].id = rs_field_id(schema, nsch, excludes[i].fname, excludes[i].flen);

    uint64_t cnt = 0;
    BHEntry *arr = arr_checked(h, bh_off, &cnt, NULL);
    if (!arr)
    {
        int has_entries = bh_hdr(h, bh_off)->count != 0;
        bh_unlock(h, bh_off);
        if (has_entries) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "BHSET invalid entry array"));
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }
    uint64_t lo = lower_bound(arr, cnt, mn);
    uint64_t hi = upper_bound(arr, cnt, mx);
    if (lo >= hi)
    {
        bh_unlock(h, bh_off);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }


    READ_SNAPSHOT(packed);
    ReadPacked *rows = NULL, **tail = &rows;
    if (rs_schema_copy(&packed, schema, nsch) != SHM_OK)
    {
        bh_unlock(h, bh_off);
        return reply_error(h, SHM_ERR_NOMEM, "schema snapshot allocation failed");
    }
    int64_t skipped = 0, collected = 0;
    for (uint64_t k = 0; k < (hi > lo ? hi - lo : 0) && (lim_cnt < 0 || collected < lim_cnt); k++)
    {
        uint64_t i = reverse ? hi - 1 - k : lo + k;
        if (!mredis_data_range_valid(h, arr[i].row_offset, arr[i].row_bytes))
        {
            bh_unlock(h, bh_off);
            return rs_finish(h, &packed, rs_error(&packed, SHM_ERR_CORRUPT, "BHSET row outside mapped heap"));
        }
        if (nfilt || nexcl)
        {
            RowPair pairs[FS_MAX_FIELD];
            uint32_t np = 0;
            rc = fs_read_row(h, arr[i].row_offset, arr[i].row_bytes, pairs, FS_MAX_FIELD, &np);
            if (rc != SHM_OK)
            {
                bh_unlock(h, bh_off);
                return rs_finish(h, &packed, rs_error(&packed, rc, mredis_strerror(rc)));
            }
            if (!row_matches(pairs, np, filters, nfilt, excludes, nexcl)) continue;
        }
        if (skipped < lim_off)
        {
            skipped++;
            continue;
        }
        ReadPacked *row = rs_packed_add(&packed, arr[i].score, NULL, 0, arr[i].row_bytes ? OFF2PTR(h, arr[i].row_offset) : "", arr[i].row_bytes);
        if (!row) break;
        *tail = row;
        tail = &row->next;
        collected++;
    }
    bh_unlock(h, bh_off);
    return rs_packed_reply(h, &packed, rows, (size_t)collected, 0, schema, nsch, out_fields, nout);
}

/* 옵션 파서: LIMIT / FILTER / EXCLUDE / 나머지=출력 field */
static int bh_parse_range_opts(string_t *args[], uint32_t argc, uint32_t start,
                               int64_t *lim_off, int64_t *lim_cnt,
                               BhCond *filters, uint32_t *nfilt,
                               BhCond *excludes, uint32_t *nexcl,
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
            if (*nfilt >= BHSET_MAX_FIELD) return -3;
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
            if (*nexcl >= BHSET_MAX_FIELD) return -5;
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

/* ── BHRANGE key min max [LIMIT …] [FILTER …] [EXCLUDE …] [field …] */
s_replyObject *cmd_bhrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: BHRANGE key min max [LIMIT off cnt] " "[FILTER field value …] [EXCLUDE field value …] [field …]");

    uint64_t mn, mx;
    if (mredis_arg_u64(args[2], &mn) || mredis_arg_u64(args[3], &mx)) return reply_error(h, SHM_ERR_PARSE, "invalid score");

    int64_t lim_off = 0, lim_cnt = -1;
    BhCond filters[BHSET_MAX_FIELD], excludes[BHSET_MAX_FIELD];
    uint32_t nfilt = 0, nexcl = 0, nout = 0;
    string_t **outf = NULL;
    int pr = bh_parse_range_opts(args, argc, 4,
                                 &lim_off, &lim_cnt,
                                 filters, &nfilt, excludes, &nexcl,
                                 &outf, &nout);
    if (pr != 0) return reply_error(h, SHM_ERR_ARGC, "BHRANGE option parse error " "(LIMIT/FILTER/EXCLUDE need enough args)");

    return bh_range_query(h, args[1]->ptr, args[1]->len,
                          mn, mx, 0, lim_off, lim_cnt,
                          filters, nfilt, excludes, nexcl, outf, nout);
}

/* ── BHREVRANGE key max min [LIMIT …] [FILTER …] [EXCLUDE …] [field …] */
s_replyObject *cmd_bhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: BHREVRANGE key max min [LIMIT off cnt] " "[FILTER field value …] [EXCLUDE field value …] [field …]");

    uint64_t mx, mn;
    if (mredis_arg_u64(args[2], &mx) || mredis_arg_u64(args[3], &mn)) return reply_error(h, SHM_ERR_PARSE, "invalid score");

    int64_t lim_off = 0, lim_cnt = -1;
    BhCond filters[BHSET_MAX_FIELD], excludes[BHSET_MAX_FIELD];
    uint32_t nfilt = 0, nexcl = 0, nout = 0;
    string_t **outf = NULL;
    int pr = bh_parse_range_opts(args, argc, 4,
                                 &lim_off, &lim_cnt,
                                 filters, &nfilt, excludes, &nexcl,
                                 &outf, &nout);
    if (pr != 0) return reply_error(h, SHM_ERR_ARGC, "BHREVRANGE option parse error " "(LIMIT/FILTER/EXCLUDE need enough args)");

    return bh_range_query(h, args[1]->ptr, args[1]->len,
                          mn, mx, 1, lim_off, lim_cnt,
                          filters, nfilt, excludes, nexcl, outf, nout);
}

/* ── BHGET key score [field …]  단일 score 조회 ───────────
 * 없음 → nil
 * field 없음 → [f1 v1 f2 v2 …]
 * field 지정 → [f1 v_or_nil f2 …]
 */
s_replyObject *cmd_bhget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 3) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: BHGET key score [field …]"));

    uint64_t score;
    if (mredis_arg_u64(args[2], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    uint32_t nout = (argc > 3) ? (argc - 3) : 0;

    uint64_t bh_off;
    int rc = bhset_acquire(h, args[1]->ptr, args[1]->len, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_nil(&snapshot));
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));

    SchField schema[BHSET_MAX_FIELD];
    uint32_t nsch = 0;
    rc = schema_load(h, bh_off, schema, BHSET_MAX_FIELD, &nsch);
    if (rc != SHM_OK)
    {
        bh_unlock(h, bh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    }

    uint64_t cnt = 0;
    BHEntry *arr = arr_checked(h, bh_off, &cnt, NULL);
    if (!arr)
    {
        bh_unlock(h, bh_off);
        return rs_finish(h, &snapshot, rs_nil(&snapshot));
    }
    uint64_t pos = lower_bound(arr, cnt, score);
    if (pos >= cnt || arr[pos].score != score)
    {
        bh_unlock(h, bh_off);
        return rs_finish(h, &snapshot, rs_nil(&snapshot));
    }

    RowPair pairs[BHSET_MAX_FIELD];
    uint32_t np = 0;
    rc = fs_read_row(h, arr[pos].row_offset, arr[pos].row_bytes, pairs, BHSET_MAX_FIELD, &np);
    if (rc != SHM_OK)
    {
        bh_unlock(h, bh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    }

    s_replyObject *fv = rs_array(&snapshot, nout ? nout * 2 : np * 2);
    if (!fv)
    {
        bh_unlock(h, bh_off);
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
                        rs_append(&snapshot, fv,
                                           rs_string(&snapshot, pairs[j].vptr, pairs[j].vlen));
                        found = 1;
                        break;
                    }
                }
            }
            if (!found) rs_append(&snapshot, fv, rs_nil(&snapshot));
        }
    }

    bh_unlock(h, bh_off);
    return rs_finish(h, &snapshot, fv);
}

/* ── BHDEL ───────────────────────────────────────────────── */
s_replyObject *cmd_bhdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: BHDEL key score [field ...]");

    uint64_t score;
    if (mredis_arg_u64(args[2], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    uint64_t bh_off;
    int rc = bhset_acquire(h, args[1]->ptr, args[1]->len, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    uint64_t cnt = 0, cap = 0;
    BHEntry *arr = arr_checked(h, bh_off, &cnt, &cap);
    if (!arr)
    {
        bh_unlock(h, bh_off);
        return reply_integer(h, 0);
    }
    uint64_t pos = lower_bound(arr, cnt, score);
    if (pos >= cnt || arr[pos].score != score)
    {
        bh_unlock(h, bh_off);
        return reply_integer(h, 0);
    }

    if (argc == 3)
    {
        uint64_t row = arr[pos].row_offset;
        BHHeader *bh = bh_hdr(h, bh_off);
        if (pos + 1 < cnt) memmove(&arr[pos], &arr[pos + 1], (cnt - pos - 1) * sizeof(BHEntry));
        bh->count = cnt - 1;
        bh_unlock(h, bh_off);
        heap_free(h, row);
        return reply_integer(h, 1);
    }

    /* field id 목록 */
    int del_ids[BHSET_MAX_FIELD];
    uint32_t ndel = 0;
    for (uint32_t a = 3; a < argc && ndel < BHSET_MAX_FIELD; a++)
    {
        int id = schema_find(h, bh_off, args[a]->ptr, args[a]->len);
        if (id >= 0) del_ids[ndel++] = id;
    }

    RowPair pairs[BHSET_MAX_FIELD];
    uint32_t np = 0;
    rc = fs_read_row(h, arr[pos].row_offset, arr[pos].row_bytes, pairs, BHSET_MAX_FIELD, &np);
    if (rc != SHM_OK)
    {
        bh_unlock(h, bh_off);
        return reply_error(h, rc, mredis_strerror(rc));
    }

    RowPair keep[BHSET_MAX_FIELD];
    uint32_t nk = 0;
    int removed = 0;
    for (uint32_t i = 0; i < np; i++)
    {
        int del = 0;
        for (uint32_t d = 0; d < ndel; d++)
        {
            if ((int)pairs[i].id == del_ids[d])
            {
                del = 1;
                removed++;
                break;
            }
        }
        if (!del) keep[nk++] = pairs[i];
    }

    uint64_t old_row = arr[pos].row_offset;
    if (nk == 0)
    {
        BHHeader *bh = bh_hdr(h, bh_off);
        if (pos + 1 < cnt) memmove(&arr[pos], &arr[pos + 1], (cnt - pos - 1) * sizeof(BHEntry));
        bh->count = cnt - 1;
        bh_unlock(h, bh_off);
        heap_free(h, old_row);
        return reply_integer(h, removed);
    }

    size_t tsz = 0;
    for (uint32_t i = 0; i < nk; i++)
    {
        if (keep[i].vlen > SIZE_MAX - tsz)
        {
            bh_unlock(h, bh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "invalid row size");
        }
        tsz += keep[i].vlen;
    }
    char *tmp = (char *)malloc(tsz ? tsz : 1);
    if (!tmp)
    {
        bh_unlock(h, bh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    char *tp = tmp;
    RowPair copy[BHSET_MAX_FIELD];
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
    uint32_t nbytes = 0;
    uint64_t nrow = row_pack(h, copy, nk, &nbytes, OFFSET_NULL, 0);
    free(tmp);
    if (nrow == OFFSET_NULL)
    {
        bh_unlock(h, bh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    arr = arr_checked(h, bh_off, &cnt, &cap);
    if (!arr || pos >= cnt)
    {
        heap_free(h, nrow);
        bh_unlock(h, bh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "bhset array invalid");
    }
    arr[pos].row_offset = nrow;
    arr[pos].row_bytes = nbytes;
    arr[pos].npairs = nk;
    bh_unlock(h, bh_off);
    heap_free(h, old_row);
    return reply_integer(h, removed);
}

s_replyObject *cmd_bhcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: BHCARD key");
    uint64_t bh_off;
    int rc = bhset_acquire(h, args[1]->ptr, args[1]->len, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    int64_t c = (int64_t)bh_hdr(h, bh_off)->count;
    bh_unlock(h, bh_off);
    return reply_integer(h, c);
}

int drop_bhset(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx = mredis_hash(key, klen) %
                   ((MRedisHeader *)(h->base))->hash_table_size;
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_BHSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t bh_off = ne->data_offset;
    int rc = bh_lock(h, bh_off);
    if (rc != SHM_OK)
    {
        bucket_unlock(h, idx);
        return rc;
    }
    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    bucket_unlock(h, idx);

    uint64_t cnt = 0;
    BHEntry *arr = arr_checked(h, bh_off, &cnt, NULL);
    if (arr)
    {
        for (uint64_t i = 0; i < cnt; i++)
            if (arr[i].row_offset != OFFSET_NULL) heap_free(h, arr[i].row_offset);
    }
    BHHeader *bh = bh_hdr(h, bh_off);
    uint64_t arr_off = bh->array_offset;
    uint64_t sch_off = bh->schema_offset;
    bh_unlock(h, bh_off);
    pthread_mutex_destroy(&bh->mutex);
    if (arr_off != OFFSET_NULL) heap_free(h, arr_off);
    if (sch_off != OFFSET_NULL && sch_off != 0) heap_free(h, sch_off);
    heap_free(h, bh_off);
    nameentry_free(h, ne_off);
    return SHM_OK;
}

/* ── field 정보 관리 어댑터 (FIELDS / FIELDREFS / FIELDDEL / FIELDPRUNE) ── */
static int bh_fs_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                         uint64_t *hdr)
{
    int rc = bhset_acquire(h, key, klen, 0, hdr);
    return rc == SHM_ERR_TYPE ? SHM_ERR_NOT_FOUND : rc;
}

static void bh_fs_release(MRedisHandle *h, uint64_t hdr)
{
    bh_unlock(h, hdr);
}

static void bh_fs_schema(MRedisHandle *h, uint64_t hdr,
                         uint64_t **off, uint32_t **bytes, uint32_t **cnt)
{
    BHHeader *bh = bh_hdr(h, hdr);
    *off = &bh->schema_offset;
    *bytes = &bh->schema_bytes;
    *cnt = &bh->nschema;
}

static int bh_fs_rows(MRedisHandle *h, uint64_t hdr, FsRowFn fn, void *ctx)
{
    uint64_t cnt = 0;
    BHEntry *arr = arr_checked(h, hdr, &cnt, NULL);
    if (!arr) return SHM_ERR_CORRUPT;
    for (uint64_t i = 0; i < cnt; i++)
    {
        if (arr[i].row_bytes < 4 || !mredis_data_range_valid(h, arr[i].row_offset, arr[i].row_bytes)) return SHM_ERR_CORRUPT;
        fn(OFF2PTR(h, arr[i].row_offset), arr[i].row_bytes, ctx);
    }
    return SHM_OK;
}

static const FsAdapter g_bh_fs = {
    "BHSET", bh_fs_acquire, bh_fs_release, bh_fs_schema, bh_fs_rows};

const FsAdapter *bhset_fs_adapter(void)
{
    return &g_bh_fs;
}

/* BHFIELDS key : 스키마에 등록된 field 이름 목록 (id 순서) */
s_replyObject *cmd_bhfields(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return fs_command(&g_bh_fs, h, args, argc, FS_OP_LIST);
}

s_replyObject *cmd_bhdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: BHDROP key");
    int r = drop_bhset(h, args[1]->ptr, args[1]->len);
    if (r == SHM_OK) return reply_integer(h, 1);
    if (r == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    return reply_error(h, r, mredis_strerror(r));
}

/* Only the final sorted-array entry is read; no score/range search. */

static s_replyObject *bhmax_fields_snapshot(ReadSnapshot *snapshot, MRedisHandle *h, const SchField *schema, uint32_t nsch,
                                  const RowPair *pairs, uint32_t np, string_t **fields, uint32_t nout)
{
    (void)h;
    s_replyObject *out = rs_array(snapshot, (nout ? nout : np) * 2);
    if (!out) return NULL;
    for (uint32_t i = 0; i < (nout ? nout : np); i++)
    {
        const char *name;
        uint32_t length;
        int id;
        if (nout)
        {
            name = fields[i]->ptr;
            length = fields[i]->len;
            id = -1;
            for (uint32_t j = 0; length && j < nsch; j++) if (schema[j].len == length && !memcmp(schema[j].name, name, length))
            {
                id = (int)j;
                break;
            }
        }
        else
        {
            id = (int)pairs[i].id;
            name = id >= 0 && (uint32_t)id < nsch ? schema[id].name : "?";
            length = id >= 0 && (uint32_t)id < nsch ? schema[id].len : 1;
        }
        const RowPair *value = nout ? NULL : &pairs[i];
        if (nout) for (uint32_t j = 0; id >= 0 && j < np; j++) if (pairs[j].id == (uint32_t)id)
        {
            value = &pairs[j];
            break;
        }
        s_replyObject *n = rs_string(snapshot, name, length);
        s_replyObject *v = value ? rs_string(snapshot, value->vptr, value->vlen) : rs_nil(snapshot);
        if (!n || !v || rs_append(snapshot, out, n) != SHM_OK)
        {
            rs_discard(n);
            rs_discard(v);
            rs_discard(out);
            return NULL;
        }
        if (rs_append(snapshot, out, v) != SHM_OK)
        {
            rs_discard(v);
            rs_discard(out);
            return NULL;
        }
    }
    return out;
}
s_replyObject *cmd_bhmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 2 || argc - 2 > BHSET_MAX_FIELD) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: BHMAX key [field ...] (max 256 fields)"));
    uint64_t hdr;
    int rc = bhset_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        bh_unlock(h, hdr);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "store mapping refresh failed"));
    }
    if (!bh_hdr(h, hdr)->count)
    {
        bh_unlock(h, hdr);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }
    uint64_t count = 0;
    BHEntry *entries = arr_checked(h, hdr, &count, NULL);
    if (!entries || !count)
    {
        bh_unlock(h, hdr);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "BHSET array is invalid"));
    }
    const BHEntry entry = entries[count - 1];
    SchField schema[BHSET_MAX_FIELD];
    RowPair pairs[BHSET_MAX_FIELD];
    uint32_t nsch = 0, np = 0;
    if (schema_load(h, hdr, schema, BHSET_MAX_FIELD, &nsch) != SHM_OK ||
        fs_read_row(h, entry.row_offset, entry.row_bytes, pairs, BHSET_MAX_FIELD, &np) != SHM_OK)
    {
        bh_unlock(h, hdr);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "BHSET maximum row is invalid"));
    }
    char text[32];
    int length = snprintf(text, sizeof text, "%llu", (unsigned long long)entry.score);
    s_replyObject *out = rs_array(&snapshot, 2);
    s_replyObject *score = rs_string(&snapshot, text, (size_t)length);
    s_replyObject *fields = bhmax_fields_snapshot(&snapshot, h, schema, nsch, pairs, np, argc > 2 ? &args[2] : NULL, argc - 2);
    if (!out || !score || !fields || rs_append(&snapshot, out, score) != SHM_OK)
    {
        rs_discard(out);
        rs_discard(score);
        rs_discard(fields);
        out = rs_error(&snapshot, SHM_ERR_NOMEM, "BHMAX reply allocation failed");
    }
    else if (rs_append(&snapshot, out, fields) != SHM_OK)
    {
        rs_discard(fields);
        rs_discard(out);
        out = rs_error(&snapshot, SHM_ERR_NOMEM, "BHMAX reply allocation failed");
    }
    bh_unlock(h, hdr);
    return rs_finish(h, &snapshot, out);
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


static s_replyObject *bhremrange(MRedisHandle *h, string_t **args, uint32_t argc, int by_rank)
{
    RRemSpec spec;
    int rc = rr_parse(args, argc, by_rank, &spec);
    if (rc != SHM_OK) return reply_error(h, rc, by_rank ? "usage: BHREMRANGEBYRANK key start stop" : "usage: BHREMRANGEBYSCORE key min max");
    uint64_t offset;
    rc = bhset_acquire(h, args[1]->ptr, args[1]->len, 0, &offset);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    uint64_t count = 0, write = 0;
    BHEntry *entries = arr_checked(h, offset, &count, NULL);
    rc = entries ? rr_limits(&spec, count) : SHM_ERR_CORRUPT;
    if (rc > 0) for (uint64_t i = 0; i < count; i++)
    {
        if (rr_selected(&spec, i, entries[i].score)) heap_free(h, entries[i].row_offset);
        else entries[write++] = entries[i];
    }
    if (rc > 0) bh_hdr(h, offset)->count = write;
    bh_unlock(h, offset);
    return rc < 0 ? reply_error(h, rc, mredis_strerror(rc)) : reply_integer(h, rc ? (int64_t)(count - write) : 0);
}

s_replyObject *cmd_bhremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bhremrange(h, args, argc, 1);
}

s_replyObject *cmd_bhremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bhremrange(h, args, argc, 0);
}
