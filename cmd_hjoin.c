/* Multi-key score merge. No persistent layout or source row is modified.
 * Lock all distinct buckets in ascending order, then the row headers, before
 * releasing buckets. Never acquire a bucket while holding a row header.
 * Only selected result fields enter the private snapshot; output allocation
 * happens after every shared lock has been released. */
#include "cmd_hjoin.h"
#include "cmd_bhset.h"
#include "cmd_chset.h"
#include "read_snapshot.h"
#include <errno.h>
#include <strings.h>

typedef struct
{
    string_t *key;
    string_t **fields;
    uint32_t nfields, specified, type, bucket, nschema;
    uint64_t header, chunk, position;
    int locked, valid;
    uint64_t score, row;
    uint32_t row_bytes;
    FsEnt schema[FS_MAX_FIELD];
    int ids[FS_MAX_FIELD];
} JoinKey;

typedef struct
{
    JoinKey *keys;
    uint32_t count;
    uint64_t min, max, after, offset, limit;
    int reverse, mode, has_after;
} Join;

static int word(const string_t *s, const char *text)
{
    size_t n = strlen(text);
    return s->len == n && !strncasecmp(s->ptr, text, n);
}

static int number(const string_t *s, uint64_t *out)
{
    uint64_t n = 0;
    if (!s->len || s->len > 20) return 0;
    for (uint32_t i = 0; i < s->len; i++)
    {
        unsigned c = (unsigned char)s->ptr[i];
        if (c < '0' || c > '9' || n > (UINT64_MAX - (c - '0')) / 10) return 0;
        n = n * 10 + c - '0';
    }
    *out = n;
    return 1;
}

static int same(const string_t *a, const string_t *b)
{
    return a->len == b->len && !memcmp(a->ptr, b->ptr, a->len);
}

static int parse(Join *j, string_t **args, uint32_t argc)
{
    uint64_t n;
    if (argc < 7 || !word(args[1], "KEYS") || !number(args[2], &n) || n < 2 || n > argc - 5) return SHM_ERR_ARGC;
    j->count = (uint32_t)n;
    j->keys = calloc(j->count, sizeof(*j->keys));
    if (!j->keys) return SHM_ERR_NOMEM;
    for (uint32_t k = 0; k < j->count; k++)
    {
        j->keys[k].key = args[3 + k];
        if (!args[3 + k]->len) return SHM_ERR_INVAL;
        for (uint32_t p = 0; p < k; p++)
        {
            if (same(args[3 + k], j->keys[p].key)) return SHM_ERR_INVAL;
        }
    }
    uint32_t i = 3 + j->count;
    if (word(args[i], "SCORE"))
    {
        if (i + 1 >= argc || !number(args[i + 1], &j->min)) return SHM_ERR_PARSE;
        j->max = j->min;
        i += 2;
    }
    else if (word(args[i], "RANGE"))
    {
        uint64_t first, second;
        if (i + 2 >= argc || !number(args[i + 1], &first) || !number(args[i + 2], &second)) return SHM_ERR_PARSE;
        j->min = j->reverse ? second : first;
        j->max = j->reverse ? first : second;
        i += 3;
    }
    else return SHM_ERR_PARSE;
    unsigned seen = 0;
    j->limit = UINT64_MAX;
    while (i < argc)
    {
        if (word(args[i], "TYPE"))
        {
            if ((seen & 1) || i + 1 >= argc) return SHM_ERR_PARSE;
            seen |= 1;
            if (word(args[i + 1], "INNER")) j->mode = 0;
            else if (word(args[i + 1], "LEFT")) j->mode = 1;
            else if (word(args[i + 1], "FULL")) j->mode = 2;
            else return SHM_ERR_PARSE;
            i += 2;
        }
        else if (word(args[i], "AFTER"))
        {
            if (j->has_after || i + 1 >= argc || !number(args[i + 1], &j->after)) return SHM_ERR_PARSE;
            j->has_after = 1;
            i += 2;
        }
        else if (word(args[i], "LIMIT"))
        {
            if ((seen & 2) || i + 2 >= argc || !number(args[i + 1], &j->offset) || !number(args[i + 2], &j->limit)) return SHM_ERR_PARSE;
            seen |= 2;
            i += 3;
        }
        else if (word(args[i], "FIELDS"))
        {
            if (i + 2 >= argc || !number(args[i + 2], &n) || !n || n > FS_MAX_FIELD || n > argc - i - 3) return SHM_ERR_PARSE;
            uint32_t k = 0;
            while (k < j->count && !same(j->keys[k].key, args[i + 1])) k++;
            if (k == j->count || j->keys[k].specified) return SHM_ERR_INVAL;
            JoinKey *key = &j->keys[k];
            key->specified = 1;
            key->nfields = (uint32_t)n;
            key->fields = &args[i + 3];
            for (uint32_t p = 0; p < n; p++)
            {
                if (!key->fields[p]->len) return SHM_ERR_INVAL;
            }
            i += 3 + (uint32_t)n;
        }
        else return SHM_ERR_PARSE;
    }
    return SHM_OK;
}

static int compare_bucket(const void *a, const void *b)
{
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}

static int region(MRedisHandle *h, uint64_t off, uint64_t size)
{
    return off != OFFSET_NULL && off <= h->size && size <= h->size - off;
}

static pthread_mutex_t *header_mutex(MRedisHandle *h, JoinKey *k)
{
    if (k->type == ENTRY_CHSET) return &((CHHeader *)OFF2PTR(h, k->header))->mutex;
    return &((BHHeader *)OFF2PTR(h, k->header))->mutex;
}

static void unlock_headers(MRedisHandle *h, Join *j)
{
    for (uint32_t i = j->count; i > 0; i--)
    {
        JoinKey *k = &j->keys[i - 1];
        if (k->locked) pthread_mutex_unlock(header_mutex(h, k));
        k->locked = 0;
    }
}

static int lock_keys(MRedisHandle *h, Join *j)
{
    uint32_t *buckets = calloc(j->count, sizeof(*buckets));
    if (!buckets) return SHM_ERR_NOMEM;
    uint32_t count = 0, held = 0;
    int rc = SHM_OK;
    for (uint32_t i = 0; i < j->count; i++)
    {
        JoinKey *k = &j->keys[i];
        k->header = OFFSET_NULL;
        k->bucket = mredis_hash(k->key->ptr, k->key->len) % core_mredis_hdr(h)->hash_table_size;
        buckets[i] = k->bucket;
    }
    qsort(buckets, j->count, sizeof(*buckets), compare_bucket);
    for (uint32_t i = 0; i < j->count; i++)
    {
        if (!count || buckets[i] != buckets[count - 1]) buckets[count++] = buckets[i];
    }
    for (; held < count; held++)
    {
        rc = bucket_lock_mapped(h, buckets[held]);
        if (rc != SHM_OK) goto done;
    }
    if (h->backend == MREDIS_BACKEND_FILE && mredis_resync_mapping(h) != SHM_OK)
    {
        rc = SHM_ERR_CORRUPT;
        goto done;
    }
    for (uint32_t i = 0; i < j->count; i++)
    {
        JoinKey *k = &j->keys[i];
        uint64_t off;
        rc = bucket_lookup_locked(h, k->bucket, k->key->ptr, k->key->len, 0, NULL, &off);
        if (rc != SHM_OK) goto done;
        if (off == OFFSET_NULL) continue;
        if (!region(h, off, sizeof(NameEntry)))
        {
            rc = SHM_ERR_CORRUPT;
            goto done;
        }
        NameEntry *entry = OFF2PTR(h, off);
        k->type = entry->type;
        k->header = entry->data_offset;
        if (k->type != ENTRY_CHSET && k->type != ENTRY_BHSET)
        {
            rc = SHM_ERR_TYPE;
            goto done;
        }
        if (!region(h, k->header, k->type == ENTRY_CHSET ? sizeof(CHHeader) : sizeof(BHHeader)))
        {
            rc = SHM_ERR_CORRUPT;
            goto done;
        }
        /* Distinct names must not make us lock the same header twice. */
        for (uint32_t p = 0; p < i; p++)
        {
            if (j->keys[p].locked && j->keys[p].header == k->header)
            {
                rc = SHM_ERR_CORRUPT;
                goto done;
            }
        }
        int err = pthread_mutex_lock(header_mutex(h, k));
        if (err)
        {
            if (err == EOWNERDEAD) pthread_mutex_unlock(header_mutex(h, k));
            rc = SHM_ERR_CORRUPT;
            goto done;
        }
        k->locked = 1;
    }
done:
    while (held) bucket_unlock(h, buckets[--held]);
    free(buckets);
    return rc;
}

/* Seek monotonically from the current position. BH uses binary search;
 * CH skips whole chunks then uses binary search inside the matching chunk.
 * Initial reverse seeks start at the tail, never at the head. */
static int seek(MRedisHandle *h, JoinKey *k, uint64_t target, int reverse)
{
    k->valid = 0;
    if (k->header == OFFSET_NULL) return SHM_OK;
    if (k->type == ENTRY_BHSET)
    {
        BHHeader *hd = OFF2PTR(h, k->header);
        if (hd->count > hd->capacity || hd->count > UINT64_MAX / sizeof(BHEntry)) return SHM_ERR_CORRUPT;
        if (!hd->count) return SHM_OK;
        if (!region(h, hd->array_offset, hd->count * sizeof(BHEntry))) return SHM_ERR_CORRUPT;
        BHEntry *e = OFF2PTR(h, hd->array_offset);
        uint64_t lo = reverse ? 0 : k->position;
        uint64_t hi = reverse ? k->position : hd->count;
        while (lo < hi)
        {
            uint64_t mid = lo + (hi - lo) / 2;
            if (e[mid].score < target || (reverse && e[mid].score == target)) lo = mid + 1;
            else hi = mid;
        }
        k->position = lo;
        if (reverse && !lo) return SHM_OK;
        if (!reverse && lo == hd->count) return SHM_OK;
        BHEntry *row = &e[reverse ? lo - 1 : lo];
        k->score = row->score;
        k->row = row->row_offset;
        k->row_bytes = row->row_bytes;
        k->valid = 1;
        return SHM_OK;
    }
    CHHeader *hd = OFF2PTR(h, k->header);
    uint64_t visited = 0;
    while (k->chunk != OFFSET_NULL)
    {
        if (++visited > hd->chunk_count || !region(h, k->chunk, sizeof(CHChunk))) return SHM_ERR_CORRUPT;
        CHChunk *ck = OFF2PTR(h, k->chunk);
        if (!ck->count || ck->count > CHSET_CHUNK) return SHM_ERR_CORRUPT;
        uint32_t lo = 0, hi = ck->count;
        while (lo < hi)
        {
            uint32_t mid = lo + (hi - lo) / 2;
            if (ck->e[mid].score < target || (reverse && ck->e[mid].score == target)) lo = mid + 1;
            else hi = mid;
        }
        if ((!reverse && lo < ck->count) || (reverse && lo))
        {
            CHEntry *row = &ck->e[reverse ? lo - 1 : lo];
            k->score = row->score;
            k->row = row->row_offset;
            k->row_bytes = row->row_bytes;
            k->valid = 1;
            k->position = reverse ? lo - 1 : lo;
            return SHM_OK;
        }
        k->chunk = reverse ? ck->prev_offset : ck->next_offset;
    }
    return SHM_OK;
}

/* Equal-score rows advance in O(1), rather than running another binary search.
 * Seek is reserved for initial positioning and gaps between source scores. */
static int advance(MRedisHandle *h, JoinKey *k, int reverse)
{
    k->valid = 0;
    if (k->type == ENTRY_BHSET)
    {
        BHHeader *hd = OFF2PTR(h, k->header);
        if (reverse)
        {
            if (k->position <= 1) return SHM_OK;
            k->position--;
        }
        else
        {
            k->position++;
            if (k->position >= hd->count) return SHM_OK;
        }
        BHEntry *entries = OFF2PTR(h, hd->array_offset);
        BHEntry *row = &entries[reverse ? k->position - 1 : k->position];
        k->score = row->score;
        k->row = row->row_offset;
        k->row_bytes = row->row_bytes;
        k->valid = 1;
        return SHM_OK;
    }
    CHChunk *ck = OFF2PTR(h, k->chunk);
    if ((!reverse && k->position + 1 < ck->count) || (reverse && k->position))
    {
        if (reverse) k->position--;
        else k->position++;
        CHEntry *row = &ck->e[k->position];
        k->score = row->score;
        k->row = row->row_offset;
        k->row_bytes = row->row_bytes;
        k->valid = 1;
        return SHM_OK;
    }
    k->chunk = reverse ? ck->prev_offset : ck->next_offset;
    return seek(h, k, reverse ? k->score - 1 : k->score + 1, reverse);
}

static int initialize(MRedisHandle *h, Join *j)
{
    for (uint32_t i = 0; i < j->count; i++)
    {
        JoinKey *k = &j->keys[i];
        k->chunk = OFFSET_NULL;
        if (k->header != OFFSET_NULL)
        {
            const FsAdapter *a = k->type == ENTRY_CHSET ? chset_fs_adapter() : bhset_fs_adapter();
            int rc = fs_parse(a, h, k->header, k->schema, FS_MAX_FIELD, &k->nschema);
            if (rc != SHM_OK) return rc;
            if (k->type == ENTRY_CHSET)
            {
                CHHeader *hd = OFF2PTR(h, k->header);
                k->chunk = j->reverse ? hd->chunk_tail : hd->chunk_head;
            }
            else if (j->reverse) k->position = ((BHHeader *)OFF2PTR(h, k->header))->count;
        }
        for (uint32_t f = 0; f < k->nfields; f++)
        {
            k->ids[f] = rs_field_id(k->schema, k->nschema, k->fields[f]->ptr, k->fields[f]->len);
        }
        int rc = seek(h, k, j->reverse ? j->max : j->min, j->reverse);
        if (rc != SHM_OK) return rc;
    }
    return SHM_OK;
}

static int before(uint64_t a, uint64_t b, int reverse)
{
    return reverse ? a > b : a < b;
}

static int in_range(const Join *j, const JoinKey *k)
{
    return k->valid && k->score >= j->min && k->score <= j->max;
}

static int append_fields(ReadSnapshot *s, MRedisHandle *h, JoinKey *k, uint64_t score, s_replyObject *out)
{
    const char *values[FS_MAX_FIELD] = {0};
    uint32_t lengths[FS_MAX_FIELD] = {0};
    if (k->valid && k->score == score)
    {
        if (k->row_bytes < 4 || !region(h, k->row, k->row_bytes)) return SHM_ERR_CORRUPT;
        const unsigned char *p = OFF2PTR(h, k->row);
        const unsigned char *end = p + k->row_bytes;
        uint32_t np;
        memcpy(&np, p, 4);
        p += 4;
        if (np > FS_MAX_FIELD) return SHM_ERR_CORRUPT;
        for (uint32_t f = 0; f < np; f++)
        {
            if ((size_t)(end - p) < 8) return SHM_ERR_CORRUPT;
            uint32_t id, len;
            memcpy(&id, p, 4);
            memcpy(&len, p + 4, 4);
            p += 8;
            if (id >= k->nschema || !k->schema[id].len || len > (size_t)(end - p)) return SHM_ERR_CORRUPT;
            values[id] = (const char *)p;
            lengths[id] = len;
            p += len;
        }
        if (p != end) return SHM_ERR_CORRUPT;
    }
    for (uint32_t f = 0; f < (k->specified ? k->nfields : k->nschema); f++)
    {
        int id = k->specified ? k->ids[f] : (int)f;
        const char *name = k->specified ? k->fields[f]->ptr : k->schema[f].name;
        size_t len = k->specified ? k->fields[f]->len : k->schema[f].len;
        if (!len) continue;
        size_t size = (size_t)k->key->len + 1 + len;
        if (size < len) return SHM_ERR_NOMEM;
        char *qualified = rs_alloc(s, size);
        if (!qualified) return SHM_ERR_NOMEM;
        memcpy(qualified, k->key->ptr, k->key->len);
        qualified[k->key->len] = '.';
        memcpy(qualified + k->key->len + 1, name, len);
        rs_append(s, out, rs_string(s, qualified, size));
        rs_append(s, out, id >= 0 && values[id] ? rs_string(s, values[id], lengths[id]) : rs_nil(s));
        if (s->failed) return SHM_ERR_NOMEM;
    }
    return SHM_OK;
}

static int collect(MRedisHandle *h, Join *j, ReadSnapshot *s, s_replyObject *out)
{
    uint64_t returned = 0, skipped = 0;
    while (returned < j->limit)
    {
        uint64_t target = 0;
        int found = 0;
        if (j->mode == 1)
        {
            if (!in_range(j, &j->keys[0])) break;
            target = j->keys[0].score;
            found = 1;
        }
        else
        {
            for (uint32_t i = 0; i < j->count; i++)
            {
                JoinKey *k = &j->keys[i];
                if (!in_range(j, k))
                {
                    if (!j->mode) return SHM_OK;
                    continue;
                }
                if (!found || (j->mode == 2 ? before(k->score, target, j->reverse) : before(target, k->score, j->reverse))) target = k->score;
                found = 1;
            }
        }
        if (!found) break;
        if (j->mode != 2)
        {
            int aligned = 1;
            for (uint32_t i = 0; i < j->count; i++)
            {
                JoinKey *k = &j->keys[i];
                if (k->valid && before(k->score, target, j->reverse))
                {
                    int rc = seek(h, k, target, j->reverse);
                    if (rc != SHM_OK) return rc;
                }
                if (!j->mode && (!in_range(j, k) || k->score != target)) aligned = 0;
            }
            if (!aligned) continue;
        }
        if (skipped < j->offset) skipped++;
        else
        {
            char text[32];
            int len = snprintf(text, sizeof(text), "%llu", (unsigned long long)target);
            s_replyObject *fields = rs_array(s, 0);
            rs_append(s, out, rs_string(s, text, (size_t)len));
            rs_append(s, out, fields);
            if (s->failed) return SHM_ERR_NOMEM;
            for (uint32_t i = 0; i < j->count; i++)
            {
                int rc = append_fields(s, h, &j->keys[i], target, fields);
                if (rc != SHM_OK) return rc;
            }
            returned++;
            if (returned == j->limit) break;
        }
        if ((!j->reverse && target == UINT64_MAX) || (j->reverse && !target)) break;
        for (uint32_t i = 0; i < j->count; i++)
        {
            JoinKey *k = &j->keys[i];
            if (k->valid && k->score == target)
            {
                int rc = advance(h, k, j->reverse);
                if (rc != SHM_OK) return rc;
            }
        }
    }
    return SHM_OK;
}

static s_replyObject *run(MRedisHandle *h, string_t **args, uint32_t argc, int reverse)
{
    Join j = {.reverse = reverse};
    READ_SNAPSHOT(snapshot);
    s_replyObject *out = rs_array(&snapshot, 0);
    int rc = parse(&j, args, argc);
    if (rc != SHM_OK) goto done;
    int empty = j.min > j.max || !j.limit;
    if (j.has_after)
    {
        if ((!reverse && j.after == UINT64_MAX) || (reverse && !j.after)) empty = 1;
        else if (reverse && j.after <= j.max) j.max = j.after - 1;
        else if (!reverse && j.after >= j.min) j.min = j.after + 1;
        if (j.min > j.max) empty = 1;
    }
    rc = lock_keys(h, &j);
    if (rc != SHM_OK) goto done;
    /* Another process may have grown FILE storage before we got the locks. */
    if (h->backend == MREDIS_BACKEND_FILE && mredis_resync_mapping(h) != SHM_OK)
    {
        rc = SHM_ERR_CORRUPT;
        goto done;
    }
    if (!empty)
    {
        rc = initialize(h, &j);
        if (rc == SHM_OK) rc = collect(h, &j, &snapshot, out);
    }
done:
    if (j.keys) unlock_headers(h, &j);
    free(j.keys);
    if (rc != SHM_OK) out = rs_error(&snapshot, rc, mredis_strerror(rc));
    return rs_finish(h, &snapshot, out);
}

s_replyObject *cmd_hjoin(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return run(h, args, argc, 0);
}

s_replyObject *cmd_hrevjoin(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return run(h, args, argc, 1);
}
