#include <errno.h>
#include <strings.h>
#include "cmd_mlhset.h"

#define HD(off) ((MLHHeader *)OFF2PTR(h, (off)))
#define ROW(off) ((MLHRow *)OFF2PTR(h, (off)))
static s_replyObject *err(MRedisHandle *h, int rc)
{
    return reply_error(h, rc, mredis_strerror(rc));
}
static int eq(const string_t *s, const char *kw)
{
    size_t n = strlen(kw);
    return s->len == n && !strncasecmp(s->ptr, kw, n);
}
static int cmp(const void *a, uint32_t al, const void *b, uint32_t bl)
{
    uint32_t n = al < bl ? al : bl;
    int c = n ? memcmp(a, b, n) : 0;
    return c ? c : (al > bl) - (al < bl);
}
static inline int mlh_mapped(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    return off != OFFSET_NULL && mredis_data_range_valid(h, off, bytes);
}
static inline int mlh_row_valid(MRedisHandle *h, uint64_t roff)
{
    if (!mlh_mapped(h, roff, sizeof(MLHRow))) return 0;
    const MLHRow *r = ROW(roff);
    return !r->id_len || mlh_mapped(h, r->id_offset, r->id_len);
}
static inline int mlh_row_score_valid(MRedisHandle *h, const MLHRow *r, uint32_t idx)
{
    if (idx >= MLH_MAX_INDEX || r->score_offset[idx] == OFFSET_NULL) return 0;
    return !r->score_len[idx] || mlh_mapped(h, r->score_offset[idx], r->score_len[idx]);
}
static int lock_header(MRedisHandle *h, uint64_t off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    if (off == OFFSET_NULL || off % 8 || off < start || !mlh_mapped(h, off, sizeof(MLHHeader))) return mredis_lock_failure();
    MLHHeader *hd = HD(off);
    int rc = pthread_mutex_lock(&hd->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&hd->mutex);
        return mredis_lock_failure();
    }
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&HD(off)->mutex);
        return mredis_lock_failure();
    }
    hd = HD(off);
    if (hd->format_version == MLH_FORMAT_VERSION)
    {
        if (hd->nindex > MLH_MAX_INDEX || hd->count > hd->capacity ||
            (hd->count && (hd->capacity > UINT64_MAX / sizeof(uint64_t) || !mlh_mapped(h, hd->rows_offset, hd->count * sizeof(uint64_t)))))
        {
            pthread_mutex_unlock(&hd->mutex);
            return mredis_lock_failure();
        }
    }
    return SHM_OK;
}
int mlhset_acquire(MRedisHandle *h, const void *key, uint32_t len, int create, uint64_t *out)
{
    if (!len) return SHM_ERR_INVAL;
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    uint32_t b = (uint32_t)(mredis_hash(key, len) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, b);
    uint64_t ne, off = OFFSET_NULL;
    if (bucket_lock_find(h, b, key, len, 0, NULL, &ne) != SHM_OK) return SHM_ERR_CORRUPT;
    int rc = SHM_OK, created = 0;
    if (ne != OFFSET_NULL)
    {
        NameEntry *e = OFF2PTR(h, ne);
        if (create == 2) rc = SHM_ERR_KEY_EXISTS;
        else if (e->type != ENTRY_MLHSET) rc = SHM_ERR_TYPE;
        else off = e->data_offset;
    }
    else if (!create) rc = SHM_ERR_NOT_FOUND;
    else
    {
        off = heap_alloc(h, sizeof(MLHHeader));
        if (off == OFFSET_NULL) rc = SHM_ERR_NOMEM;
        else
        {
            MLHHeader *hd = HD(off);
            memset(hd, 0, sizeof(*hd));
            hd->rows_offset = hd->schema_offset = OFFSET_NULL;
            hd->format_version = MLH_FORMAT_VERSION;
            for (uint32_t i = 0; i < MLH_MAX_INDEX; i++)
                hd->index[i].name_offset = hd->index[i].array_offset = OFFSET_NULL;
            pthread_mutexattr_t ma;
            int mrc = pthread_mutexattr_init(&ma);
            if (mrc == 0)
            {
                mrc = pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
                if (mrc == 0) mrc = pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
                if (mrc == 0) mrc = pthread_mutex_init(&hd->mutex, &ma);
                pthread_mutexattr_destroy(&ma);
            }
            if (mrc)
            {
                heap_free(h, off);
                rc = SHM_ERR;
            }
            else
            {
                ne = nameentry_alloc(h, key, len, ENTRY_MLHSET, off);
                if (ne == OFFSET_NULL)
                {
                    pthread_mutex_destroy(&HD(off)->mutex);
                    heap_free(h, off);
                    rc = SHM_ERR_NOMEM;
                }
                else created = 1;
            }
        }
    }
    if (rc == SHM_OK)
    {
        rc = lock_header(h, off);
        if (rc != SHM_OK && created)
        {
            nameentry_free(h, ne);
            pthread_mutex_destroy(&HD(off)->mutex);
            heap_free(h, off);
        }
        else if (rc == SHM_OK && created)
        {
            bk = core_get_bucket(h, b);
            ((NameEntry *)OFF2PTR(h, ne))->next_offset = bk->head_offset;
            bk->head_offset = ne;
        }
    }
    bucket_unlock(h, b);
    if (rc == SHM_OK)
    {
        if (HD(off)->format_version != MLH_FORMAT_VERSION)
        {
            mlhset_release(h, off);
            return SHM_ERR_TYPE;
        }
        *out = off;
    }
    return rc;
}
void mlhset_release(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&HD(off)->mutex);
}

static int find_row_checked(MRedisHandle *h, MLHHeader *hd, const string_t *id, uint64_t *pos, uint64_t *out_row)
{
    *out_row = OFFSET_NULL;
    *pos = 0;
    if (!hd->count) return SHM_OK;
    if (hd->count > UINT64_MAX / sizeof(uint64_t) || !mlh_mapped(h, hd->rows_offset, hd->count * sizeof(uint64_t))) return SHM_ERR_CORRUPT;
    uint64_t lo = 0, hi = hd->count, *a = OFF2PTR(h, hd->rows_offset);
    while (lo < hi)
    {
        uint64_t m = lo + (hi - lo) / 2;
        if (!mlh_row_valid(h, a[m])) return SHM_ERR_CORRUPT;
        MLHRow *r = ROW(a[m]);
        if (cmp(r->id_len ? OFF2PTR(h, r->id_offset) : "", r->id_len, id->ptr, id->len) < 0) lo = m + 1;
        else hi = m;
    }
    *pos = lo;
    if (lo == hd->count) return SHM_OK;
    if (!mlh_row_valid(h, a[lo])) return SHM_ERR_CORRUPT;
    MLHRow *r = ROW(a[lo]);
    if (cmp(r->id_len ? OFF2PTR(h, r->id_offset) : "", r->id_len, id->ptr, id->len) == 0) *out_row = a[lo];
    return SHM_OK;
}
static int find_index(MRedisHandle *h, const MLHHeader *hd, const string_t *name)
{
    for (uint32_t i = 0; i < hd->nindex; i++)
    {
        if (hd->index[i].name_len && !mlh_mapped(h, hd->index[i].name_offset, hd->index[i].name_len)) continue;
        if (hd->index[i].name_len == name->len && (!name->len || !memcmp(OFF2PTR(h, hd->index[i].name_offset), name->ptr, name->len))) return (int)i;
    }
    return -1;
}
typedef struct
{
    uint32_t id, len;
    const char *value;
} Pair;
static int unpack(MRedisHandle *h, const MLHRow *r, Pair *pairs, uint32_t *n)
{
    *n = 0;
    if (r->values_offset == OFFSET_NULL) return r->npairs ? SHM_ERR_CORRUPT : SHM_OK;
    if (r->values_bytes < 4 || !mlh_mapped(h, r->values_offset, r->values_bytes)) return SHM_ERR_CORRUPT;
    const uint8_t *p = OFF2PTR(h, r->values_offset), *end = p + r->values_bytes;
    uint32_t count;
    memcpy(&count, p, 4);
    p += 4;
    if (count > FS_MAX_FIELD || count != r->npairs) return SHM_ERR_CORRUPT;
    for (uint32_t i = 0; i < count; i++)
    {
        if ((size_t)(end - p) < 8) return SHM_ERR_CORRUPT;
        memcpy(&pairs[i].id, p, 4);
        memcpy(&pairs[i].len, p + 4, 4);
        p += 8;
        if (pairs[i].len > (size_t)(end - p)) return SHM_ERR_CORRUPT;
        pairs[i].value = (const char *)p;
        p += pairs[i].len;
    }
    if (p != end) return SHM_ERR_CORRUPT;
    *n = count;
    return SHM_OK;
}
typedef struct
{
    uint64_t owned[128];
    uint32_t n;
} Txn;
static uint64_t alloc(MRedisHandle *h, Txn *t, uint64_t len)
{
    if (t->n >= sizeof(t->owned) / sizeof(t->owned[0])) return OFFSET_NULL;
    uint64_t off = heap_alloc(h, len ? len : 1);
    if (off != OFFSET_NULL) t->owned[t->n++] = off;
    return off;
}
static void abort_txn(MRedisHandle *h, Txn *t)
{
    while (t->n)
        heap_free(h, t->owned[--t->n]);
}
static uint64_t copy_bytes(MRedisHandle *h, Txn *t, const void *p, uint32_t len)
{
    uint64_t off = alloc(h, t, len);
    if (off != OFFSET_NULL && len) memcpy(OFF2PTR(h, off), p, len);
    return off;
}
static uint64_t pack(MRedisHandle *h, Txn *t, const Pair *pairs, uint32_t n, uint32_t *bytes)
{
    uint64_t need = 4;
    for (uint32_t i = 0; i < n; i++)
        need += 8ULL + pairs[i].len;
    if (need > UINT32_MAX) return OFFSET_NULL;
    uint64_t off = alloc(h, t, need);
    if (off == OFFSET_NULL) return off;
    uint8_t *p = OFF2PTR(h, off);
    memcpy(p, &n, 4);
    p += 4;
    for (uint32_t i = 0; i < n; i++)
    {
        memcpy(p, &pairs[i].id, 4);
        memcpy(p + 4, &pairs[i].len, 4);
        p += 8;
        if (pairs[i].len) memcpy(p, pairs[i].value, pairs[i].len);
        p += pairs[i].len;
    }
    *bytes = (uint32_t)need;
    return off;
}
static int schema_id(FsEnt *f, uint32_t *n, const string_t *name)
{
    int hole = -1;
    for (uint32_t i = 0; i < *n; i++)
    {
        if (!f[i].len)
        {
            if (hole < 0) hole = (int)i;
        }
        else if (f[i].len == name->len && !memcmp(f[i].name, name->ptr, name->len)) return (int)i;
    }
    if (hole < 0)
    {
        if (*n == FS_MAX_FIELD) return -1;
        hole = (int)(*n)++;
    }
    f[hole] = (FsEnt){name->ptr, name->len};
    return hole;
}
static int row_cmp(MRedisHandle *h, const MLHRow *a, const MLHRow *b, uint32_t idx)
{
    const void *sa = a->score_len[idx] ? OFF2PTR(h, a->score_offset[idx]) : "";
    const void *sb = b->score_len[idx] ? OFF2PTR(h, b->score_offset[idx]) : "";
    int c = cmp(sa, a->score_len[idx], sb, b->score_len[idx]);
    if (c) return c;
    const void *ia = a->id_len ? OFF2PTR(h, a->id_offset) : "";
    const void *ib = b->id_len ? OFF2PTR(h, b->id_offset) : "";
    return cmp(ia, a->id_len, ib, b->id_len);
}

s_replyObject *cmd_mlhset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 5) return err(h, SHM_ERR_ARGC);
    const string_t *names[MLH_MAX_INDEX], *scores[MLH_MAX_INDEX];
    uint32_t ni = 0, first = argc;
    for (uint32_t i = 2; i < argc;)
    {
        if (eq(args[i], "FIELDS"))
        {
            first = i + 1;
            break;
        }
        if (!eq(args[i], "INDEX") || i + 2 >= argc || ni == MLH_MAX_INDEX || !args[i + 1]->len) return err(h, SHM_ERR_ARGC);
        for (uint32_t j = 0; j < ni; j++)
            if (names[j]->len == args[i + 1]->len && !memcmp(names[j]->ptr, args[i + 1]->ptr, names[j]->len)) return err(h, SHM_ERR_INVAL);
        names[ni] = args[i + 1];
        scores[ni++] = args[i + 2];
        i += 3;
    }
    uint32_t nf = (argc - first) / 2;
    if ((argc - first) % 2 || nf > FS_MAX_FIELD || !ni) return err(h, SHM_ERR_ARGC);
    for (uint32_t i = first; i < argc; i += 2)
        if (!args[i]->len) return err(h, SHM_ERR_INVAL);
    uint64_t hdr;
    int rc = mlhset_acquire(h, args[1]->ptr, args[1]->len, 1, &hdr);
    if (rc != SHM_OK) return err(h, rc);
    MLHHeader *hd = HD(hdr);
    if (hd->nindex && find_index(h, hd, names[0]) != 0)
    {
        mlhset_release(h, hdr);
        return reply_error(h, SHM_ERR_INVAL, "first INDEX must name the key's primary index");
    }
    const string_t *primary = scores[0];
    uint64_t pos = 0, roff = OFFSET_NULL;
    rc = find_row_checked(h, hd, primary, &pos, &roff);
    if (rc != SHM_OK)
    {
        mlhset_release(h, hdr);
        return err(h, rc);
    }
    int fresh = roff == OFFSET_NULL;
    if (fresh && !nf)
    {
        mlhset_release(h, hdr);
        return err(h, SHM_ERR_ARGC);
    }
    MLHRow next;
    if (fresh)
    {
        memset(&next, 0, sizeof(next));
        next.id_offset = next.values_offset = OFFSET_NULL;
        for (uint32_t i = 0; i < MLH_MAX_INDEX; i++)
            next.score_offset[i] = OFFSET_NULL;
    }
    else next = *ROW(roff);
    Txn tx = {0};
    MLHIndex indexes[MLH_MAX_INDEX];
    memcpy(indexes, hd->index, sizeof(indexes));
    uint32_t nindex = hd->nindex;
    int changed[MLH_MAX_INDEX] = {0};
    uint64_t oldscore[MLH_MAX_INDEX];
    memcpy(oldscore, next.score_offset, sizeof(oldscore));
    if (fresh)
    {
        roff = alloc(h, &tx, sizeof(MLHRow));
        next.id_len = primary->len;
        next.id_offset = copy_bytes(h, &tx, primary->ptr, primary->len);
        if (roff == OFFSET_NULL || next.id_offset == OFFSET_NULL) goto oom;
    }
    for (uint32_t i = 0; i < ni; i++)
    {
        if (!fresh && i == 0) continue; /* Primary score is the immutable row identity. */
        int idx = -1;
        for (uint32_t j = 0; j < nindex; j++)
        {
            if (indexes[j].name_len && !mlh_mapped(h, indexes[j].name_offset, indexes[j].name_len))
            {
                rc = SHM_ERR_CORRUPT;
                goto fail;
            }
            if (indexes[j].name_len == names[i]->len && !memcmp(OFF2PTR(h, indexes[j].name_offset), names[i]->ptr, names[i]->len))
            {
                idx = (int)j;
                break;
            }
        }
        if (idx < 0)
        {
            if (nindex == MLH_MAX_INDEX)
            {
                rc = SHM_ERR_OVERFLOW;
                goto fail;
            }
            idx = (int)nindex++;
            indexes[idx].name_len = names[i]->len;
            indexes[idx].name_offset = copy_bytes(h, &tx, names[i]->ptr, names[i]->len);
            if (indexes[idx].name_offset == OFFSET_NULL) goto oom;
        }
        changed[idx] = 1;
        next.score_len[idx] = scores[i]->len;
        next.score_offset[idx] = copy_bytes(h, &tx, scores[i]->ptr, scores[i]->len);
        if (next.score_offset[idx] == OFFSET_NULL) goto oom;
    }
    FsEnt fields[FS_MAX_FIELD];
    uint32_t nfields = 0, np = 0;
    Pair pairs[FS_MAX_FIELD];
    rc = fs_parse(mlhset_fs_adapter(), h, hdr, fields, FS_MAX_FIELD, &nfields);
    if (rc != SHM_OK) goto fail;
    rc = unpack(h, &next, pairs, &np);
    if (rc != SHM_OK) goto fail;
    hd = HD(hdr);
    uint64_t schema = hd->schema_offset;
    uint32_t schema_bytes = hd->schema_bytes;
    if (nf)
    {
        for (uint32_t i = first; i < argc; i += 2)
        {
            int id = schema_id(fields, &nfields, args[i]);
            if (id < 0)
            {
                rc = SHM_ERR_OVERFLOW;
                goto fail;
            }
            uint32_t p = 0;
            while (p < np && pairs[p].id != (uint32_t)id)
                p++;
            if (p == np)
            {
                if (np >= FS_MAX_FIELD)
                {
                    rc = SHM_ERR_OVERFLOW;
                    goto fail;
                }
                np++;
            }
            pairs[p] = (Pair){(uint32_t)id, args[i + 1]->len, args[i + 1]->ptr};
        }
        next.values_offset = pack(h, &tx, pairs, np, &next.values_bytes);
        next.npairs = np;
        if (next.values_offset == OFFSET_NULL) goto oom;
        uint64_t need = 4;
        for (uint32_t i = 0; i < nfields; i++)
            need += 4ULL + fields[i].len;
        if (need > UINT32_MAX)
        {
            rc = SHM_ERR_OVERFLOW;
            goto fail;
        }
        schema = alloc(h, &tx, need);
        if (schema == OFFSET_NULL) goto oom;
        uint8_t *p = OFF2PTR(h, schema);
        memcpy(p, &nfields, 4);
        p += 4;
        for (uint32_t i = 0; i < nfields; i++)
        {
            memcpy(p, &fields[i].len, 4);
            p += 4;
            if (fields[i].len) memcpy(p, fields[i].name, fields[i].len);
            p += fields[i].len;
        }
        schema_bytes = (uint32_t)need;
    }
    for (uint32_t i = 0; i < nindex; i++)
        if (changed[i])
        {
            MLHIndex *ix = &indexes[i];
            if (ix->count == UINT64_MAX)
            {
                rc = SHM_ERR_OVERFLOW;
                goto fail;
            }
            if (ix->count && (ix->count > UINT64_MAX / sizeof(uint64_t) || !mlh_mapped(h, ix->array_offset, ix->count * sizeof(uint64_t))))
            {
                rc = SHM_ERR_CORRUPT;
                goto fail;
            }
            uint64_t count = ix->count + (oldscore[i] == OFFSET_NULL), cap = ix->capacity;
            if (cap < count)
            {
                if (cap > UINT64_MAX / 2u / sizeof(uint64_t))
                {
                    rc = SHM_ERR_OVERFLOW;
                    goto fail;
                }
                cap = cap ? cap * 2 : 16;
            }
            if (cap > UINT64_MAX / sizeof(uint64_t))
            {
                rc = SHM_ERR_OVERFLOW;
                goto fail;
            }
            uint64_t aoff = alloc(h, &tx, cap * sizeof(uint64_t));
            if (aoff == OFFSET_NULL) goto oom;
            uint64_t *to = OFF2PTR(h, aoff), *from = ix->count ? OFF2PTR(h, ix->array_offset) : NULL, n = 0;
            for (uint64_t j = 0; j < ix->count; j++)
            {
                if (from[j] != roff)
                {
                    if (!mlh_row_valid(h, from[j]) || !mlh_row_score_valid(h, ROW(from[j]), i))
                    {
                        rc = SHM_ERR_CORRUPT;
                        goto fail;
                    }
                    to[n++] = from[j];
                }
            }
            uint64_t lo = 0, hi = n;
            while (lo < hi)
            {
                uint64_t m = lo + (hi - lo) / 2;
                if (row_cmp(h, ROW(to[m]), &next, i) < 0) lo = m + 1;
                else hi = m;
            }
            memmove(&to[lo + 1], &to[lo], (n - lo) * sizeof(uint64_t));
            to[lo] = roff;
            ix->array_offset = aoff;
            ix->capacity = cap;
            ix->count = n + 1;
        }
    hd = HD(hdr);
    uint64_t rows = hd->rows_offset, capacity = hd->capacity;
    if (fresh && hd->count == capacity)
    {
        if (capacity > UINT64_MAX / 2u / sizeof(uint64_t))
        {
            rc = SHM_ERR_OVERFLOW;
            goto fail;
        }
        capacity = capacity ? capacity * 2 : 16;
        rows = alloc(h, &tx, capacity * sizeof(uint64_t));
        if (rows == OFFSET_NULL) goto oom;
        hd = HD(hdr);
        if (hd->count) memcpy(OFF2PTR(h, rows), OFF2PTR(h, hd->rows_offset), hd->count * sizeof(uint64_t));
    }
    /* All allocations succeeded. Publish new state BEFORE freeing replaced blocks. */
    hd = HD(hdr);
    uint64_t old_values = (nf && !fresh) ? ROW(roff)->values_offset : OFFSET_NULL;
    uint64_t old_schema = nf ? hd->schema_offset : OFFSET_NULL;
    uint64_t old_rows = (rows != hd->rows_offset) ? hd->rows_offset : OFFSET_NULL;
    uint64_t old_arr[MLH_MAX_INDEX];
    for (uint32_t i = 0; i < nindex; i++)
        old_arr[i] = changed[i] ? hd->index[i].array_offset : OFFSET_NULL;

    *ROW(roff) = next;
    if (fresh)
    {
        uint64_t *a = OFF2PTR(h, rows);
        memmove(&a[pos + 1], &a[pos], (hd->count - pos) * sizeof(uint64_t));
        a[pos] = roff;
        hd->count++;
    }
    hd->rows_offset = rows;
    hd->capacity = capacity;
    hd->schema_offset = schema;
    hd->schema_bytes = schema_bytes;
    hd->nschema = nfields;
    hd->nindex = nindex;
    memcpy(hd->index, indexes, sizeof(indexes));

    if (old_values != OFFSET_NULL) heap_free(h, old_values);
    if (old_schema != OFFSET_NULL) heap_free(h, old_schema);
    for (uint32_t i = 0; i < nindex; i++)
        if (changed[i])
        {
            if (old_arr[i] != OFFSET_NULL) heap_free(h, old_arr[i]);
            if (oldscore[i] != OFFSET_NULL) heap_free(h, oldscore[i]);
        }
    if (old_rows != OFFSET_NULL) heap_free(h, old_rows);

    mlhset_release(h, hdr);
    return reply_integer(h, fresh);
oom:
    rc = SHM_ERR_NOMEM;
fail:
    abort_txn(h, &tx);
    mlhset_release(h, hdr);
    return err(h, rc);
}

static int add(s_replyObject *a, s_replyObject *child)
{
    if (!child) return -1;
    if (reply_array_append(a, child) != SHM_OK)
    {
        reply_free(child);
        return -1;
    }
    return 0;
}
static int field_id(const FsEnt *f, uint32_t n, const string_t *name)
{
    for (uint32_t i = 0; i < n; i++)
        if (f[i].len == name->len && f[i].len && !memcmp(f[i].name, name->ptr, name->len)) return (int)i;
    return -1;
}
static s_replyObject *row_reply(MRedisHandle *h, uint64_t hdr, const MLHRow *r, string_t **out, uint32_t nout, int *out_rc)
{
    FsEnt f[FS_MAX_FIELD];
    uint32_t nf = 0, np = 0;
    Pair p[FS_MAX_FIELD];
    int rc = fs_parse(mlhset_fs_adapter(), h, hdr, f, FS_MAX_FIELD, &nf);
    if (rc == SHM_OK) rc = unpack(h, r, p, &np);
    if (rc != SHM_OK)
    {
        *out_rc = rc;
        return NULL;
    }
    *out_rc = SHM_ERR_NOMEM;
    s_replyObject *a = reply_array(h, nout ? (size_t)nout * 2u : (size_t)np * 2u);
    if (!a) return NULL;
    if (nout) for (uint32_t i = 0; i < nout; i++)
    {
        int id = field_id(f, nf, out[i]), found = 0;
        s_replyObject *v = NULL;
        for (uint32_t j = 0; j < np; j++)
            if ((int)p[j].id == id)
            {
                found = 1;
                v = reply_string(h, p[j].value, p[j].len);
                break;
            }
        if (!found) v = reply_nil(h);
        if (!v) goto fail;
        if (add(a, reply_string(h, out[i]->ptr, out[i]->len)))
        {
            reply_free(v);
            goto fail;
        }
        if (add(a, v)) goto fail;
    }
    else for (uint32_t i = 0; i < np; i++)
    {
        if (p[i].id >= nf || !f[p[i].id].len)
        {
            *out_rc = SHM_ERR_CORRUPT;
            goto fail;
        }
        if (add(a, reply_string(h, f[p[i].id].name, f[p[i].id].len)) || add(a, reply_string(h, p[i].value, p[i].len))) goto fail;
    }
    *out_rc = SHM_OK;
    return a;
fail:
    reply_free(a);
    return NULL;
}
static s_replyObject *range_cmd(MRedisHandle *, string_t *[], uint32_t, int, int, uint32_t);
s_replyObject *cmd_mlhget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return err(h, SHM_ERR_ARGC);
    /* Explicit INDEX form shares exact-match lookup, including duplicate scores.
     * Short forms retain primary-score lookup, even for a score named INDEX. */
    if (argc >= 5 && eq(args[2], "INDEX")) return range_cmd(h, args, argc, 0, 1, 3);
    uint64_t hd, pos = 0, row = OFFSET_NULL;
    int rc = mlhset_acquire(h, args[1]->ptr, args[1]->len, 0, &hd);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return err(h, rc);
    rc = find_row_checked(h, HD(hd), args[2], &pos, &row);
    if (rc != SHM_OK)
    {
        mlhset_release(h, hd);
        return err(h, rc);
    }
    int reply_rc = SHM_OK;
    s_replyObject *r = row == OFFSET_NULL ? reply_nil(h) : row_reply(h, hd, ROW(row), &args[3], argc - 3, &reply_rc);
    mlhset_release(h, hd);
    return r ? r : err(h, reply_rc == SHM_OK ? SHM_ERR_NOMEM : reply_rc);
}
typedef struct
{
    int id;
    string_t *value;
    int exclude;
} Cond;
static int matches(MRedisHandle *h, const MLHRow *r, const Cond *c, uint32_t n)
{
    Pair p[FS_MAX_FIELD];
    uint32_t np = 0;
    if (unpack(h, r, p, &np) != SHM_OK) return -1;
    for (uint32_t i = 0; i < n; i++)
    {
        int found = 0;
        for (uint32_t j = 0; j < np; j++)
            if ((int)p[j].id == c[i].id && p[j].len == c[i].value->len &&
                (!p[j].len || !memcmp(p[j].value, c[i].value->ptr, p[j].len)))
            {
                found = 1;
                break;
            }
        if (found == c[i].exclude) return 0;
    }
    return 1;
}
static int parse_i64(const string_t *s, int64_t *v)
{
    char b[32], *end;
    if (!s->len || s->len >= sizeof(b)) return -1;
    memcpy(b, s->ptr, s->len);
    b[s->len] = 0;
    errno = 0;
    *v = strtoll(b, &end, 10);
    return errno || end != b + s->len || end == b ? -1 : 0;
}
typedef struct
{
    string_t text;
    int exclusive, unbounded;
} Bound;
static Bound bound(const string_t *s, int exact)
{
    Bound b = {*s, 0, 0};
    if (!exact)
    {
        if (s->len == 1 && (s->ptr[0] == '-' || s->ptr[0] == '+')) b.unbounded = s->ptr[0] == '-' ? -1 : 1;
        else if (s->len && (s->ptr[0] == '[' || s->ptr[0] == '('))
        {
            b.exclusive = s->ptr[0] == '(';
            b.text.ptr++;
            b.text.len--;
        }
    }
    return b;
}
static int bound_cmp(MRedisHandle *h, const MLHRow *r, uint32_t idx, Bound b)
{
    const void *sp = r->score_len[idx] ? OFF2PTR(h, r->score_offset[idx]) : "";
    return b.unbounded ? -b.unbounded : cmp(sp, r->score_len[idx], b.text.ptr, b.text.len);
}
static s_replyObject *range_cmd(MRedisHandle *h, string_t *args[], uint32_t argc, int reverse, int exact, uint32_t index_arg)
{
    uint32_t start = index_arg + (exact ? 2 : 3);
    if (argc < start) return err(h, SHM_ERR_ARGC);
    Bound min = bound(args[index_arg + (reverse ? 2 : 1)], exact), max = exact ? min : bound(args[index_arg + (reverse ? 1 : 2)], 0);
    int64_t skip = 0, limit = -1;
    uint32_t opt = start, ncond = 0, nout = 0;
    string_t **out = NULL;
    Cond c[FS_MAX_FIELD];
    string_t *fn[FS_MAX_FIELD];
    while (opt < argc)
    {
        if (!exact && eq(args[opt], "LIMIT"))
        {
            if (opt + 2 >= argc || parse_i64(args[opt + 1], &skip) || parse_i64(args[opt + 2], &limit) || skip < 0 || limit < -1) return err(h, SHM_ERR_PARSE);
            opt += 3;
        }
        else if (!exact && (eq(args[opt], "FILTER") || eq(args[opt], "EXCLUDE")))
        {
            if (opt + 2 >= argc || ncond == FS_MAX_FIELD) return err(h, SHM_ERR_ARGC);
            fn[ncond] = args[opt + 1];
            c[ncond] = (Cond){-1, args[opt + 2], eq(args[opt], "EXCLUDE")};
            ncond++;
            opt += 3;
        }
        else
        {
            out = &args[opt];
            nout = argc - opt;
            break;
        }
    }
    uint64_t hdr;
    int rc = mlhset_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return err(h, rc);
    MLHHeader *hd = HD(hdr);
    int idx = find_index(h, hd, args[index_arg]);
    s_replyObject *a = reply_array(h, 0);
    if (!a)
    {
        mlhset_release(h, hdr);
        return err(h, SHM_ERR_NOMEM);
    }
    if (idx < 0 || !limit) goto done;
    FsEnt f[FS_MAX_FIELD];
    uint32_t nf = 0;
    if (fs_parse(mlhset_fs_adapter(), h, hdr, f, FS_MAX_FIELD, &nf) != SHM_OK)
    {
        rc = SHM_ERR_CORRUPT;
        goto fail;
    }
    for (uint32_t i = 0; i < ncond; i++)
        c[i].id = field_id(f, nf, fn[i]);
    MLHIndex *ix = &hd->index[idx];
    if (ix->count && (ix->count > UINT64_MAX / sizeof(uint64_t) || !mlh_mapped(h, ix->array_offset, ix->count * sizeof(uint64_t))))
    {
        rc = SHM_ERR_CORRUPT;
        goto fail;
    }
    uint64_t *rows = ix->count ? OFF2PTR(h, ix->array_offset) : NULL;
    uint64_t lo = 0, hi = ix->count;
    /* Binary search selects the first candidate rather than scanning unrelated scores. */
    while (lo < hi)
    {
        uint64_t m = lo + (hi - lo) / 2;
        if (!mlh_row_valid(h, rows[m]) || !mlh_row_score_valid(h, ROW(rows[m]), (uint32_t)idx))
        {
            rc = SHM_ERR_CORRUPT;
            goto fail;
        }
        int x = bound_cmp(h, ROW(rows[m]), (uint32_t)idx, reverse ? max : min);
        if (reverse ? (x < 0 || (x == 0 && !max.exclusive)) : (x < 0 || (x == 0 && min.exclusive))) lo = m + 1;
        else hi = m;
    }
    uint64_t p = lo;
    int64_t emitted = 0;
    while (reverse ? p > 0 : p < ix->count)
    {
        uint64_t off = rows[reverse ? --p : p++];
        if (!mlh_row_valid(h, off) || !mlh_row_score_valid(h, ROW(off), (uint32_t)idx))
        {
            rc = SHM_ERR_CORRUPT;
            goto fail;
        }
        MLHRow *r = ROW(off);
        int l = bound_cmp(h, r, (uint32_t)idx, min), u = bound_cmp(h, r, (uint32_t)idx, max);
        if (reverse ? (l < 0 || (!l && min.exclusive)) : (u > 0 || (!u && max.exclusive))) break;
        int match = matches(h, r, c, ncond);
        if (match < 0)
        {
            rc = SHM_ERR_CORRUPT;
            goto fail;
        }
        if (!match) continue;
        if (skip)
        {
            skip--;
            continue;
        }
        if (limit >= 0 && emitted >= limit) break;
        int row_rc = SHM_OK;
        s_replyObject *sc_obj = reply_string(h, r->score_len[idx] ? OFF2PTR(h, r->score_offset[idx]) : "", r->score_len[idx]);
        s_replyObject *id_obj = sc_obj ? reply_string(h, r->id_len ? OFF2PTR(h, r->id_offset) : "", r->id_len) : NULL;
        s_replyObject *rr = id_obj ? row_reply(h, hdr, r, out, nout, &row_rc) : NULL;
        if (!sc_obj || !id_obj || !rr)
        {
            reply_free(sc_obj);
            reply_free(id_obj);
            reply_free(rr);
            rc = (row_rc != SHM_OK) ? row_rc : SHM_ERR_NOMEM;
            goto fail;
        }
        if (add(a, sc_obj))
        {
            reply_free(id_obj);
            reply_free(rr);
            rc = SHM_ERR_NOMEM;
            goto fail;
        }
        if (add(a, id_obj))
        {
            reply_free(rr);
            rc = SHM_ERR_NOMEM;
            goto fail;
        }
        if (add(a, rr))
        {
            rc = SHM_ERR_NOMEM;
            goto fail;
        }
        emitted++;
    }
done:
    mlhset_release(h, hdr);
    return a;
fail:
    mlhset_release(h, hdr);
    reply_free(a);
    return err(h, rc);
}
s_replyObject *cmd_mlhrange(MRedisHandle *h, string_t *a[], uint32_t n)
{
    return range_cmd(h, a, n, 0, 0, 2);
}
s_replyObject *cmd_mlhrevrange(MRedisHandle *h, string_t *a[], uint32_t n)
{
    return range_cmd(h, a, n, 1, 0, 2);
}
s_replyObject *cmd_mlhlookup(MRedisHandle *h, string_t *a[], uint32_t n)
{
    return range_cmd(h, a, n, 0, 1, 2);
}

static void remove_index_row(MRedisHandle *h, MLHHeader *hd, uint64_t off, uint32_t idx)
{
    MLHIndex *ix = &hd->index[idx];
    if (!ix->count || ix->count > UINT64_MAX / sizeof(uint64_t) || !mlh_mapped(h, ix->array_offset, ix->count * sizeof(uint64_t))) return;
    uint64_t *a = OFF2PTR(h, ix->array_offset), lo = 0, hi = ix->count;
    while (lo < hi)
    {
        uint64_t m = lo + (hi - lo) / 2;
        if (!mlh_row_valid(h, a[m]) || !mlh_row_score_valid(h, ROW(a[m]), idx)) return;
        if (row_cmp(h, ROW(a[m]), ROW(off), idx) < 0) lo = m + 1;
        else hi = m;
    }
    if (lo < ix->count && a[lo] == off)
    {
        memmove(&a[lo], &a[lo + 1], (ix->count - lo - 1) * sizeof(uint64_t));
        ix->count--;
    }
}
static void free_row(MRedisHandle *h, MLHHeader *hd, uint64_t off, uint64_t pos)
{
    MLHRow *r = ROW(off);
    for (uint32_t i = 0; i < hd->nindex; i++)
        if (r->score_offset[i] != OFFSET_NULL)
        {
            remove_index_row(h, hd, off, i);
            heap_free(h, r->score_offset[i]);
        }
    if (r->values_offset != OFFSET_NULL) heap_free(h, r->values_offset);
    heap_free(h, r->id_offset);
    heap_free(h, off);
    uint64_t *a = OFF2PTR(h, hd->rows_offset);
    memmove(&a[pos], &a[pos + 1], (hd->count - pos - 1) * sizeof(uint64_t));
    hd->count--;
}
s_replyObject *cmd_mlhdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return err(h, SHM_ERR_ARGC);
    uint64_t hdr, pos = 0, off = OFFSET_NULL;
    int rc = mlhset_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return err(h, rc);
    MLHHeader *hd = HD(hdr);
    rc = find_row_checked(h, hd, args[2], &pos, &off);
    if (rc != SHM_OK) goto fail;
    int64_t removed = 0;
    if (off == OFFSET_NULL) goto done;
    if (argc == 3)
    {
        free_row(h, hd, off, pos);
        removed = 1;
        goto done;
    }
    FsEnt f[FS_MAX_FIELD];
    Pair p[FS_MAX_FIELD];
    uint32_t nf = 0, np = 0, nk = 0;
    rc = fs_parse(mlhset_fs_adapter(), h, hdr, f, FS_MAX_FIELD, &nf);
    if (rc != SHM_OK) goto fail;
    rc = unpack(h, ROW(off), p, &np);
    if (rc != SHM_OK) goto fail;
    for (uint32_t i = 0; i < np; i++)
    {
        int del = 0;
        for (uint32_t j = 3; j < argc; j++)
            if ((int)p[i].id == field_id(f, nf, args[j]))
            {
                del = 1;
                break;
            }
        if (del) removed++;
        else p[nk++] = p[i];
    }
    if (!removed) goto done;
    if (!nk)
    {
        free_row(h, hd, off, pos);
        goto done;
    }
    Txn tx = {0};
    uint32_t bytes;
    uint64_t val = pack(h, &tx, p, nk, &bytes);
    if (val == OFFSET_NULL)
    {
        rc = SHM_ERR_NOMEM;
        goto fail;
    }
    MLHRow *r = ROW(off);
    uint64_t old_val = r->values_offset;
    r->values_offset = val;
    r->values_bytes = bytes;
    r->npairs = nk;
    if (old_val != OFFSET_NULL) heap_free(h, old_val);
done:
    mlhset_release(h, hdr);
    return reply_integer(h, removed);
fail:
    mlhset_release(h, hdr);
    return err(h, rc);
}
s_replyObject *cmd_mlhindexdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return err(h, SHM_ERR_ARGC);
    uint64_t hdr, pos = 0, off = OFFSET_NULL;
    int rc = mlhset_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return err(h, rc);
    MLHHeader *hd = HD(hdr);
    rc = find_row_checked(h, hd, args[2], &pos, &off);
    if (rc != SHM_OK)
    {
        mlhset_release(h, hdr);
        return err(h, rc);
    }
    int64_t n = 0;
    /* Validate all names first, so a forbidden primary deletion cannot leave
     * earlier secondary deletions partially applied. */
    for (uint32_t i = 3; i < argc; i++)
        if (hd->nindex && find_index(h, hd, args[i]) == 0)
        {
            mlhset_release(h, hdr);
            return reply_error(h, SHM_ERR_INVAL, "primary INDEX cannot be removed; use MLHDEL to delete the row");
        }
    if (off != OFFSET_NULL) for (uint32_t i = 3; i < argc; i++)
    {
        int idx = find_index(h, hd, args[i]);
        MLHRow *r = ROW(off);
        if (idx < 0 || r->score_offset[idx] == OFFSET_NULL) continue;
        remove_index_row(h, hd, off, (uint32_t)idx);
        uint64_t old_sc = r->score_offset[idx];
        r->score_offset[idx] = OFFSET_NULL;
        r->score_len[idx] = 0;
        heap_free(h, old_sc);
        n++;
    }
    mlhset_release(h, hdr);
    return reply_integer(h, n);
}
s_replyObject *cmd_mlhindices(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2 || argc > 3) return err(h, SHM_ERR_ARGC);
    uint64_t hdr, pos = 0, off = OFFSET_NULL;
    int rc = mlhset_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return argc == 3 ? reply_nil(h) : reply_array(h, 0);
    if (rc != SHM_OK) return err(h, rc);
    MLHHeader *hd = HD(hdr);
    if (argc == 3)
    {
        rc = find_row_checked(h, hd, args[2], &pos, &off);
        if (rc != SHM_OK)
        {
            mlhset_release(h, hdr);
            return err(h, rc);
        }
        if (off == OFFSET_NULL)
        {
            mlhset_release(h, hdr);
            return reply_nil(h);
        }
    }
    s_replyObject *a = reply_array(h, (size_t)hd->nindex * 2u);
    if (!a)
    {
        rc = SHM_ERR_NOMEM;
        goto fail;
    }
    for (uint32_t i = 0; i < hd->nindex; i++)
    {
        if (argc == 3 && ROW(off)->score_offset[i] == OFFSET_NULL) continue;
        if (hd->index[i].name_len && !mlh_mapped(h, hd->index[i].name_offset, hd->index[i].name_len))
        {
            rc = SHM_ERR_CORRUPT;
            goto fail;
        }
        if (argc == 3 && !mlh_row_score_valid(h, ROW(off), i))
        {
            rc = SHM_ERR_CORRUPT;
            goto fail;
        }
        if (add(a, reply_string(h, hd->index[i].name_len ? OFF2PTR(h, hd->index[i].name_offset) : "", hd->index[i].name_len)))
        {
            rc = SHM_ERR_NOMEM;
            goto fail;
        }
        if (argc == 3 && add(a, reply_string(h, ROW(off)->score_len[i] ? OFF2PTR(h, ROW(off)->score_offset[i]) : "", ROW(off)->score_len[i])))
        {
            rc = SHM_ERR_NOMEM;
            goto fail;
        }
    }
    mlhset_release(h, hdr);
    return a;
fail:
    reply_free(a);
    mlhset_release(h, hdr);
    return err(h, rc);
}
s_replyObject *cmd_mlhcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2 || argc > 3) return err(h, SHM_ERR_ARGC);
    uint64_t hdr;
    int rc = mlhset_acquire(h, args[1]->ptr, args[1]->len, 0, &hdr);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return err(h, rc);
    MLHHeader *hd = HD(hdr);
    int idx = argc == 3 ? find_index(h, hd, args[2]) : -1;
    int64_t n = (int64_t)(argc == 2 ? hd->count : idx < 0 ? 0
                                                          : hd->index[idx].count);
    mlhset_release(h, hdr);
    return reply_integer(h, n);
}
static int fs_acquire(MRedisHandle *h, const void *key, uint32_t len, uint64_t *hdr)
{
    return mlhset_acquire(h, key, len, 0, hdr);
}
static void fs_schema(MRedisHandle *h, uint64_t off, uint64_t **so, uint32_t **sb, uint32_t **sn)
{
    *so = &HD(off)->schema_offset;
    *sb = &HD(off)->schema_bytes;
    *sn = &HD(off)->nschema;
}
static int fs_rows(MRedisHandle *h, uint64_t off, FsRowFn fn, void *ctx)
{
    MLHHeader *hd = HD(off);
    if (hd->count && (hd->count > UINT64_MAX / sizeof(uint64_t) || !mlh_mapped(h, hd->rows_offset, hd->count * sizeof(uint64_t)))) return SHM_ERR_CORRUPT;
    uint64_t *a = hd->count ? OFF2PTR(h, hd->rows_offset) : NULL;
    for (uint64_t i = 0; i < hd->count; i++)
    {
        if (!mlh_row_valid(h, a[i])) return SHM_ERR_CORRUPT;
        MLHRow *r = ROW(a[i]);
        Pair p[FS_MAX_FIELD];
        uint32_t n;
        if (unpack(h, r, p, &n) != SHM_OK) return SHM_ERR_CORRUPT;
        if (r->values_offset != OFFSET_NULL) fn(OFF2PTR(h, r->values_offset), r->values_bytes, ctx);
    }
    return SHM_OK;
}
static const FsAdapter adapter = {"MLHSET", fs_acquire, mlhset_release, fs_schema, fs_rows};
const FsAdapter *mlhset_fs_adapter(void)
{
    return &adapter;
}
s_replyObject *cmd_mlhfields(MRedisHandle *h, string_t *a[], uint32_t n)
{
    return fs_command(&adapter, h, a, n, FS_OP_LIST);
}
int drop_mlhset(MRedisHandle *h, const void *key, uint32_t len)
{
    if (!len) return SHM_ERR_INVAL;
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    uint32_t b = (uint32_t)(mredis_hash(key, len) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, b);
    uint64_t prev = OFFSET_NULL, ne;
    if (bucket_lock_find(h, b, key, len, ENTRY_MLHSET, &prev, &ne) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne == OFFSET_NULL)
    {
        bucket_unlock(h, b);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *e = OFF2PTR(h, ne);
    uint64_t hdr = e->data_offset;
    int rc = lock_header(h, hdr);
    if (rc != SHM_OK)
    {
        bucket_unlock(h, b);
        return rc;
    }
    if (prev == OFFSET_NULL) bk->head_offset = e->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = e->next_offset;
    nameentry_free(h, ne);
    bucket_unlock(h, b);
    MLHHeader *hd = HD(hdr);
    uint64_t *a = (hd->count && hd->count <= UINT64_MAX / sizeof(uint64_t) && mlh_mapped(h, hd->rows_offset, hd->count * sizeof(uint64_t)))
                      ? OFF2PTR(h, hd->rows_offset)
                      : NULL;
    for (uint64_t i = 0; a && i < hd->count; i++)
    {
        if (!mlh_mapped(h, a[i], sizeof(MLHRow))) continue;
        MLHRow *r = ROW(a[i]);
        for (uint32_t j = 0; j < hd->nindex; j++)
            if (r->score_offset[j] != OFFSET_NULL) heap_free(h, r->score_offset[j]);
        if (r->values_offset != OFFSET_NULL) heap_free(h, r->values_offset);
        heap_free(h, r->id_offset);
        heap_free(h, a[i]);
    }
    for (uint32_t i = 0; i < hd->nindex; i++)
    {
        heap_free(h, hd->index[i].name_offset);
        if (hd->index[i].array_offset != OFFSET_NULL) heap_free(h, hd->index[i].array_offset);
    }
    if (hd->rows_offset != OFFSET_NULL) heap_free(h, hd->rows_offset);
    if (hd->schema_offset != OFFSET_NULL) heap_free(h, hd->schema_offset);
    mlhset_release(h, hdr);
    pthread_mutex_destroy(&HD(hdr)->mutex);
    heap_free(h, hdr);
    return SHM_OK;
}
s_replyObject *cmd_mlhdrop(MRedisHandle *h, string_t *a[], uint32_t n)
{
    if (n != 2) return err(h, SHM_ERR_ARGC);
    int rc = drop_mlhset(h, a[1]->ptr, a[1]->len);
    return rc == SHM_OK ? reply_integer(h, 1) : rc == SHM_ERR_NOT_FOUND ? reply_integer(h, 0)
                                                                        : err(h, rc);
}
