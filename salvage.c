/* Offline v7 reader. Never enter a mutex or follow a free-list link in the
 * source. Only exact starts of physically validated live blocks are usable. */
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <signal.h>
#include <sys/syscall.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include "cmd_hash.h"
#include "cmd_kv.h"
#include "cmd_cset.h"
#include "cmd_set.h"
#include "cmd_zhset.h"
#include "cmd_bset.h"
#include "cmd_lset.h"
#include "cmd_bhset.h"
#include "cmd_lhset.h"
#include "cmd_chset.h"
#include "cmd_mlhset.h"

#include "hash_field_dict.h"
#include "mredis_command.h"

typedef struct {
    uint64_t off, size;
    unsigned seen;
    uint64_t zh_owner; /* Pending match between ordered and hash indexes. */
} Block;

typedef struct {
    const NameEntry *entry;
    const char *key;
    int bad;
} Candidate;

typedef struct {
    unsigned char *bytes;
    Block *blocks;
    size_t count, capacity;
    Candidate *names;
    size_t keys;
    unsigned long lost_buckets;
} Image;

static int block_order(const void *key, const void *row)
{
    uint64_t off = *(const uint64_t *)key;
    const Block *b = row;
    return (off > b->off) - (off < b->off);
}

static Block *block(Image *s, uint64_t off, uint64_t len)
{
    Block *b = bsearch(&off, s->blocks, s->count, sizeof(*b), block_order);
    if (!b || b->size < len) return NULL;
    b->seen = 1;
    return b;
}

static const void *span(Image *s, uint64_t off, uint64_t len)
{
    return block(s, off, len) ? s->bytes + off : NULL;
}

static int index_heap(Image *s, uint64_t bytes)
{
    if (bytes < sizeof(MRedisHeader)) return -1;
    const MRedisHeader *h = (const void *)s->bytes;
    uint64_t bo = (sizeof(*h) + 7u) & ~UINT64_C(7);
    uint64_t ho = bo + (uint64_t)h->hash_table_size * sizeof(BucketEntry);
    uint64_t start = (ho + sizeof(HeapHeader) + 7u) & ~UINT64_C(7);
    if (h->version != MREDIS_FORMAT_VERSION || h->initialized != 1 || !h->hash_table_size ||
        (h->backend != MREDIS_BACKEND_SHM && h->backend != MREDIS_BACKEND_FILE) ||
        h->bucket_offset != bo || h->heap_header_offset != ho || start > h->mredis_size || h->mredis_size > bytes) return -1;
    const HeapHeader *hh = (const void *)(s->bytes + ho);
    uint64_t size = hh->heap_size;
    if (heap_rebuild_pending(hh)) size &= ~HEAP_REBUILD_PENDING;
    if (hh->heap_start != start || size < BLK_OVERHEAD + HEAP_MIN_BLOCK || size > bytes - start) return -1;
    uint64_t end = start + size;
    for (uint64_t off = start; off < end; )
    {
        if (end - off < BLK_OVERHEAD) return -1;
        BlockHeader head;
        memcpy(&head, s->bytes + off, sizeof(head));
        uint64_t n = blk_hdr_size(head);
        if (!blk_hdr_valid(head) || n < HEAP_MIN_BLOCK || n % 8 || n > end - off - BLK_OVERHEAD) return -1;
        if (blk_hdr_used(head))
        {
            if (off >= h->mredis_size || (n + BLK_OVERHEAD) > h->mredis_size - off) return -1;
            BlockFooter foot;
            memcpy(&foot, s->bytes + off + sizeof(head) + n, sizeof(foot));
            if (!blk_ftr_valid(foot) || blk_ftr_size(foot) != n) return -1;
            if (s->count == s->capacity)
            {
                if (s->capacity > SIZE_MAX / sizeof(Block) / 2) return -1;
                size_t cap = s->capacity ? s->capacity * 2 : 128;
                Block *new_blocks = realloc(s->blocks, cap * sizeof(Block));
                if (!new_blocks) return -1;
                s->blocks = new_blocks;
                s->capacity = cap;
            }
            s->blocks[s->count++] = (Block){.off = off + sizeof(head), .size = n};
        }
        off += n + BLK_OVERHEAD;
    }
    return s->count ? 0 : -1;
}

static int key_order(const void *left, const void *right)
{
    const Candidate *a = left, *b = right;
    uint32_t x = a->entry->key_len, y = b->entry->key_len;
    if (x != y) return (x > y) - (x < y);
    return memcmp(a->key, b->key, x);
}

static int body_order(const void *left, const void *right)
{
    const Candidate *a = left, *b = right;
    uint64_t x = a->entry->data_offset, y = b->entry->data_offset;
    return (x > y) - (x < y);
}

static int collect_names(Image *s)
{
    const MRedisHeader *h = (const void *)s->bytes;
    const BucketEntry *buckets = (const void *)(s->bytes + h->bucket_offset);
    s->names = calloc(s->count, sizeof(*s->names));
    if (!s->names) return -1;
    for (uint32_t i = 0; i < h->hash_table_size; i++)
    {
        size_t begin = s->keys;
        uint64_t off = buckets[i].head_offset;
        MRedisChainGuard cycle = {0};
        while (off != OFFSET_NULL)
        {
            const NameEntry *e = span(s, off, sizeof(*e));
            if (!e || !e->key_len || !mredis_chain_step(&cycle, off) || s->keys >= s->count) break;
            const char *key = span(s, e->key_offset, e->key_len);
            if (!key || mredis_hash(key, e->key_len) % h->hash_table_size != i) break;
            s->names[s->keys++] = (Candidate){e, key, 0};
            off = e->next_offset;
        }
        if (off != OFFSET_NULL)
        {
            fprintf(stderr, "quarantined_bucket=%u invalid_name_offset=%" PRIu64 "\n", i, off);
            s->lost_buckets++;
            for (size_t k = begin; k < s->keys; k++) s->names[k].bad = 1;
        }
    }
    qsort(s->names, s->keys, sizeof(Candidate), key_order);
    for (size_t i = 1; i < s->keys; i++) if (!key_order(s->names+i-1, s->names+i))
    {
        s->names[i-1].bad = 1;
        s->names[i].bad = 1;
    }
    qsort(s->names, s->keys, sizeof(Candidate), body_order);
    return 0;
}

/* 0 copied, 1 ambiguous input, -1 destination/resource error. */
static int command(MRedisHandle *h, const char *cmd, const Candidate *key, const void *a, size_t na, const void *b, size_t nb, int unique)
{
    const char *argv[] = {cmd, key->key, a, b};
    size_t lens[] = {strlen(cmd), key->entry->key_len, na, nb};
    s_replyObject *r = mredisCommandArgv(h, b ? 4 : a ? 3 : 2, argv, lens);
    int rc = !r || r->type == REPLY_ERROR ? -1 : 0;
    if (!rc && unique && (r->type != REPLY_INTEGER || r->integer != 1)) rc = 1;
    reply_free(r);
    return rc;
}

static int copy_hash(Image *s, MRedisHandle *dst, const Candidate *key)
{
    uint64_t body = key->entry->data_offset;
    const HashHeader *hh = span(s, body, sizeof(*hh));
    if (!hh || !hh->n_buckets || !span(s, body, sizeof(*hh)+(uint64_t)hh->n_buckets*8)) return 1;
    int rc = command(dst, "HCREATE", key, NULL, 0, NULL, 0, 0);
    if (rc) return rc;
    const uint64_t *buckets = (const void *)(hh+1);
    size_t fields = 0;
    for (uint32_t i = 0; i < hh->n_buckets; i++)
    {
        MRedisChainGuard cycle = {0};
        for (uint64_t off = buckets[i]; off != OFFSET_NULL; )
        {
            const FieldEntry *f = span(s, off, sizeof(*f));
            if (!f || !mredis_chain_step(&cycle, off) || ++fields > s->count || !f->field_len) return 1;
            const void *name = span(s, f->field_offset, f->field_len);
            const void *value = span(s, f->val_offset, f->val_len);
            if (!name || !value || mredis_field_hash(name, f->field_len, hh->n_buckets) != i) return 1;
            rc = command(dst, "HSET", key, name, f->field_len, value, f->val_len, 1);
            if (rc) return rc;
            off = f->next_offset;
        }
    }
    if (hh->field_count != fields) fprintf(stderr, "rebuilt_hash_count body=%" PRIu64 "\n", body);
    return 0;
}

static int copy_cset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const CSetHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h || h->chunk_head == OFFSET_NULL) return 1;
    uint64_t prev = OFFSET_NULL, score = 0, live = 0, chunks = 0;
    MRedisChainGuard cycle = {0};
    for (uint64_t off = h->chunk_head; off != OFFSET_NULL; )
    {
        const CSetChunk *c = span(s, off, sizeof(*c));
        if (!c || c->count > CSET_CHUNK || c->prev_off != prev || !mredis_chain_step(&cycle, off)) return 1;
        chunks++;
        for (uint32_t i = 0; i < c->count; i++)
        {
            if (CS_DEL_GET(c,i)) continue;
            const CSetEntry *e = c->entries+i;
            const void *value = span(s, e->offset, e->vlen);
            if (!value || (live && e->score <= score)) return 1;
            score = e->score;
            char text[32];
            int n = snprintf(text, sizeof(text), "%" PRIu64, score);
            int rc = command(dst, "CSET", key, text, n, value, e->vlen, 1);
            if (rc) return rc;
            live++;
        }
        prev = off;
        off = c->next_off;
    }
    if (prev != h->chunk_tail) return 1;
    if (chunks != h->chunk_count || live != h->total_count) fprintf(stderr, "rebuilt_cset_counts body=%" PRIu64 "\n", key->entry->data_offset);
    if (!live)
    {
        if (command(dst, "CSET", key, "0", 1, "", 0, 1)) return -1;
        return command(dst, "CDEL", key, "0", 1, NULL, 0, 1);
    }
    return 0;
}

static const void *array_span(Image *s, uint64_t off, uint64_t count, uint64_t cap, size_t width)
{
    if (count > cap || cap > UINT64_MAX / width) return NULL;
    return span(s, off, cap * width);
}

static int copy_set(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const SetHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h || !h->n_buckets || h->n_buckets > SET_BUCKETS) return 1;
    uint64_t count = 0;
    for (unsigned b = 0; b < h->n_buckets; b++)
    {
        MRedisChainGuard cycle = {0};
        for (uint64_t off = h->buckets[b]; off != OFFSET_NULL; )
        {
            const SetEntry *e = span(s, off, sizeof(*e));
            const void *member = e ? span(s, e->member_offset, e->member_len) : NULL;
            if (!member || !mredis_chain_step(&cycle, off) || ++count > s->count ||
                mredis_field_hash(member, e->member_len, h->n_buckets) != b) return 1;
            int rc = command(dst, "SADD", key, member, e->member_len, NULL, 0, 1);
            if (rc) return rc;
            off = e->next_offset;
        }
    }
    if (count != h->member_count) return 1;
    if (count) return 0;
    int rc = command(dst, "SADD", key, "x", 1, NULL, 0, 1);
    if (rc) return rc;
    return command(dst, "SREM", key, "x", 1, NULL, 0, 1);
}

static int copy_zset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const ZSetHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    const SkipNode *head = h ? span(s, h->head_offset, sizeof(*head)) : NULL;
    if (!head) return 1;
    int rc = command(dst, "ZCREATE", key, NULL, 0, NULL, 0, 0);
    if (rc) return rc;
    uint64_t prev = h->head_offset, count = 0;
    for (uint64_t off = head->forward[0]; off != OFFSET_NULL; )
    {
        const SkipNode *n = span(s, off, sizeof(*n));
        const void *member = n ? span(s, n->member_offset, n->member_len) : NULL;
        if (!member || n->backward_offset != prev || ++count > s->count || n->score != n->score) return 1;
        char score[32];
        int len = snprintf(score, sizeof(score), "%.17g", n->score);
        rc = command(dst, "ZADD", key, score, len, member, n->member_len, 1);
        if (rc) return rc;
        prev = off;
        off = n->forward[0];
    }
    return count != h->length || h->tail_offset != (count ? prev : OFFSET_NULL);
}

static int write_zhfield(MRedisHandle *dst, const Candidate *key, double score,
                         const char *field, uint32_t flen, const char *value, uint32_t vlen)
{
    char text[32];
    int n = snprintf(text, sizeof(text), "%.17g", score);
    if (n <= 0 || (size_t)n >= sizeof(text)) return -1;
    const char *argv[] = {"ZHSET", key->key, text, field, value};
    size_t lens[] = {5, key->entry->key_len, (size_t)n, flen, vlen};
    s_replyObject *r = mredisCommandArgv(dst, 5, argv, lens);
    int rc = !r || r->type == REPLY_ERROR ? -1 : r->type != REPLY_INTEGER || r->integer != 1;
    reply_free(r);
    return rc;
}

static int copy_zhset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    uint64_t body = key->entry->data_offset;
    const ZHHeader *h = span(s, body, sizeof(*h));
    if (!h || !h->cur_level || h->cur_level > SL_MAX_LEVEL || h->length > s->count ||
        !h->n_buckets || h->n_buckets > ZHSET_MAX_BUCKETS || (h->n_buckets & (h->n_buckets - 1))) return 1;
    const uint64_t *buckets = span(s, h->bucket_offset, (uint64_t)h->n_buckets * sizeof(*buckets));
    uint64_t next[SL_MAX_LEVEL];
    const ZHNode *head = span(s, h->head_offset, sizeof(*head) + sizeof(next));
    if (!head || head->level_count != SL_MAX_LEVEL || !buckets) return 1;
    memcpy(next, head->forward, sizeof(next));
    uint64_t prev = OFFSET_NULL, count = 0;
    const ZHNode *last = NULL;
    while (next[0] != OFFSET_NULL)
    {
        uint64_t off = next[0];
        Block *b = block(s, off, sizeof(ZHNode));
        if (!b || off == h->head_offset || ++count > h->length) return 1;
        const ZHNode *n = (const void *)(s->bytes + off);
        if (!n->level_count || n->level_count > h->cur_level || n->backward_offset != prev ||
            b->size < sizeof(*n) + n->level_count * sizeof(uint64_t) || !n->field_len || n->score != n->score) return 1;
        const char *field = span(s, n->data_offset, (uint64_t)n->field_len + n->val_len);
        if (!field || (last && sl_cmp(last->score, s->bytes + last->data_offset, last->field_len,
                                      n->score, field, n->field_len) >= 0)) return 1;
        uint64_t hash = mredis_hash(field, n->field_len);
        if (n->hash != (uint32_t)(hash ^ (hash >> 32))) return 1;
        for (unsigned level = 0; level < n->level_count; level++)
        {
            if (next[level] != off) return 1;
            next[level] = n->forward[level];
        }
        b->zh_owner = body;
        last = n;
        prev = off;
    }
    if (prev != h->tail_offset || count != h->length) return 1;
    for (unsigned level = 0; level < SL_MAX_LEVEL; level++) if (next[level] != OFFSET_NULL) return 1;

    /* Every ordered node must occur exactly once in its field hash bucket. */
    for (uint32_t i = 0; i < h->n_buckets; i++)
    {
        for (uint64_t off = buckets[i]; off != OFFSET_NULL; )
        {
            Block *b = block(s, off, sizeof(ZHNode));
            if (!b || b->zh_owner != body) return 1;
            const ZHNode *n = (const void *)(s->bytes + off);
            if ((n->hash & (h->n_buckets - 1)) != i) return 1;
            b->zh_owner = 0;
            count--;
            off = n->hnext_offset;
        }
    }
    if (count) return 1;
    if (!h->length)
    {
        int rc = write_zhfield(dst, key, 0, "x", 1, "", 0);
        if (rc) return rc;
        return command(dst, "ZHDEL", key, "x", 1, NULL, 0, 1);
    }
    for (uint64_t off = head->forward[0]; off != OFFSET_NULL; )
    {
        const ZHNode *n = (const void *)(s->bytes + off);
        const char *field = (const char *)s->bytes + n->data_offset;
        int rc = write_zhfield(dst, key, n->score, field, n->field_len, field + n->field_len, n->val_len);
        if (rc) return rc;
        off = n->forward[0];
    }
    return 0;
}

typedef struct {
    const char *argv[4 + MLH_MAX_INDEX * 3 + FS_MAX_FIELD * 2];
    size_t lens[4 + MLH_MAX_INDEX * 3 + FS_MAX_FIELD * 2];
    unsigned n;
} RowArgs;

static void append_arg(RowArgs *a, const void *bytes, size_t len)
{
    a->argv[a->n] = bytes;
    a->lens[a->n++] = len;
}

static int take_u32(const unsigned char **p, const unsigned char *end, uint32_t *out)
{
    if ((size_t)(end - *p) < 4) return 0;
    memcpy(out, *p, 4);
    *p += 4;
    return 1;
}

static int read_schema(Image *s, uint64_t off, uint32_t bytes, uint32_t count, FsEnt *fields)
{
    if (off == OFFSET_NULL) return bytes || count;
    const unsigned char *p = span(s, off, bytes);
    if (!p || count > FS_MAX_FIELD) return 1;
    const unsigned char *end = p + bytes;
    uint32_t n;
    if (!take_u32(&p, end, &n) || n != count) return 1;
    for (unsigned i = 0; i < n; i++)
    {
        uint32_t len;
        if (!take_u32(&p, end, &len) || len > (size_t)(end - p)) return 1;
        for (unsigned j = 0; len && j < i; j++) if (fields[j].len == len && !memcmp(p, fields[j].name, len)) return 1;
        fields[i] = (FsEnt){.name = (const char *)p, .len = len};
        p += len;
    }
    return p != end;
}

static int write_row(Image *s, MRedisHandle *dst, RowArgs *args, const FsEnt *fields, unsigned nf,
                     uint64_t off, unsigned bytes, unsigned pairs)
{
    const unsigned char *p = span(s, off, bytes);
    if (!p || !pairs || pairs > nf) return 1;
    const unsigned char *end = p + bytes;
    uint32_t n;
    unsigned char seen[FS_MAX_FIELD] = {0};
    if (!take_u32(&p, end, &n) || n != pairs) return 1;
    for (unsigned i = 0; i < pairs; i++)
    {
        uint32_t id, len;
        if (!take_u32(&p, end, &id) || id >= nf || seen[id] || !fields[id].len ||
            !take_u32(&p, end, &len) || len > (size_t)(end - p)) return 1;
        seen[id] = 1;
        append_arg(args, fields[id].name, fields[id].len);
        append_arg(args, p, len);
        p += len;
    }
    if (p != end) return 1;
    s_replyObject *r = mredisCommandArgv(dst, args->n, args->argv, args->lens);
    int rc = !r || r->type == REPLY_ERROR ? -1 : r->type != REPLY_INTEGER || r->integer != 1;
    reply_free(r);
    return rc;
}

static int copy_bset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const BSetHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h) return 1;
    uint64_t dest;
    if (bset_acquire(dst, key->key, key->entry->key_len, 1, &dest) != SHM_OK) return -1;
    bset_release(dst, dest);
    const BSetEntry *array = array_span(s, h->array_offset, h->count, h->capacity, sizeof(*array));
    if (h->count && !array) return 1;
    for (uint64_t i = 0; i < h->count; i++)
    {
        const BSetEntry *e = array + i;
        char score[32];
        int len = snprintf(score, sizeof(score), "%" PRIu64, e->score);
        const void *value = span(s, e->offset, e->vlen);
        if (!value) return 1;
        int rc = command(dst, "BSET", key, score, len, value, e->vlen, 1);
        if (rc) return rc;
    }
    return 0;
}

static int copy_lset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const LSetHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h) return 1;
    uint64_t dest;
    if (lset_acquire(dst, key->key, key->entry->key_len, 1, &dest) != SHM_OK) return -1;
    lset_release(dst, dest);
    const LSetEntry *array = array_span(s, h->array_offset, h->count, h->capacity, sizeof(*array));
    if (h->count && !array) return 1;
    for (uint64_t i = 0; i < h->count; i++)
    {
        const LSetEntry *e = array + i;
        const char *score = span(s, e->score_offset, e->score_len);
        if (!score) return 1;
        uint32_t len = e->score_len;
        const void *value = span(s, e->val_offset, e->vlen);
        if (!value) return 1;
        int rc = command(dst, "LSET", key, score, len, value, e->vlen, 1);
        if (rc) return rc;
    }
    return 0;
}

static int copy_schema(Image *s, MRedisHandle *dst, uint64_t src, uint32_t bytes, uint32_t count,
                       uint64_t *offset, uint32_t *size, uint32_t *fields)
{
    if (!bytes) return 0;
    uint64_t off = heap_alloc(dst, bytes);
    if (off == OFFSET_NULL) return -1;
    memcpy(OFF2PTR(dst, off), s->bytes + src, bytes);
    *offset = off;
    *size = bytes;
    *fields = count;
    return 0;
}

static int copy_bhset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const BHHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h) return 1;
    FsEnt fields[FS_MAX_FIELD];
    if (read_schema(s, h->schema_offset, h->schema_bytes, h->nschema, fields)) return 1;
    uint64_t dest;
    if (bhset_acquire(dst, key->key, key->entry->key_len, 1, &dest) != SHM_OK) return -1;
    BHHeader *out = OFF2PTR(dst, dest);
    if (copy_schema(s, dst, h->schema_offset, h->schema_bytes, h->nschema,
                    &out->schema_offset, &out->schema_bytes, &out->nschema))
    {
        bhset_release(dst, dest);
        return -1;
    }
    bhset_release(dst, dest);
    const BHEntry *array = array_span(s, h->array_offset, h->count, h->capacity, sizeof(*array));
    if (h->count && !array) return 1;
    for (uint64_t i = 0; i < h->count; i++)
    {
        const BHEntry *e = array + i;
        char score[32];
        int len = snprintf(score, sizeof(score), "%" PRIu64, e->score);
        RowArgs args = {.argv = {"BHSET", key->key}, .lens = {5, key->entry->key_len}, .n = 2};
        append_arg(&args, score, len);
        int rc = write_row(s, dst, &args, fields, h->nschema, e->row_offset, e->row_bytes, e->npairs);
        if (rc) return rc;
    }
    return 0;
}

static int copy_lhset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const LHHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h) return 1;
    FsEnt fields[FS_MAX_FIELD];
    if (read_schema(s, h->schema_offset, h->schema_bytes, h->nschema, fields)) return 1;
    uint64_t dest;
    if (lhset_acquire(dst, key->key, key->entry->key_len, 1, &dest) != SHM_OK) return -1;
    LHHeader *out = OFF2PTR(dst, dest);
    if (copy_schema(s, dst, h->schema_offset, h->schema_bytes, h->nschema,
                    &out->schema_offset, &out->schema_bytes, &out->nschema))
    {
        lhset_release(dst, dest);
        return -1;
    }
    lhset_release(dst, dest);
    const LHEntry *array = array_span(s, h->array_offset, h->count, h->capacity, sizeof(*array));
    if (h->count && !array) return 1;
    for (uint64_t i = 0; i < h->count; i++)
    {
        const LHEntry *e = array + i;
        const char *score = span(s, e->score_offset, e->score_len);
        if (!score) return 1;
        uint32_t len = e->score_len;
        RowArgs args = {.argv = {"LHSET", key->key}, .lens = {5, key->entry->key_len}, .n = 2};
        append_arg(&args, score, len);
        int rc = write_row(s, dst, &args, fields, h->nschema, e->row_offset, e->row_bytes, e->npairs);
        if (rc) return rc;
    }
    return 0;
}

static int copy_chset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const CHHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h) return 1;
    FsEnt fields[FS_MAX_FIELD];
    if (read_schema(s, h->schema_offset, h->schema_bytes, h->nschema, fields)) return 1;
    uint64_t dest;
    if (chset_acquire(dst, key->key, key->entry->key_len, 1, &dest) != SHM_OK) return -1;
    CHHeader *out = OFF2PTR(dst, dest);
    if (copy_schema(s, dst, h->schema_offset, h->schema_bytes, h->nschema,
                    &out->schema_offset, &out->schema_bytes, &out->nschema))
    {
        chset_release(dst, dest);
        return -1;
    }
    chset_release(dst, dest);
    uint64_t prev = OFFSET_NULL, chunks = 0, count = 0;
    for (uint64_t off = h->chunk_head; off != OFFSET_NULL; )
    {
        const CHChunk *chunk = span(s, off, sizeof(*chunk));
        if (!chunk || !chunk->count || chunk->count > CHSET_CHUNK || chunk->prev_offset != prev || ++chunks > s->count) return 1;
        count += chunk->count;
        prev = off;
        off = chunk->next_offset;
        for (unsigned i = 0; i < chunk->count; i++)
        {
            const CHEntry *e = chunk->e + i;
            char score[32];
            int len = snprintf(score, sizeof(score), "%" PRIu64, e->score);
            RowArgs args = {.argv = {"CHSET", key->key}, .lens = {5, key->entry->key_len}, .n = 2};
            append_arg(&args, score, len);
            int rc = write_row(s, dst, &args, fields, h->nschema, e->row_offset, e->row_bytes, e->npairs);
            if (rc) return rc;
        }
    }
    return chunks != h->chunk_count || count != h->count || prev != h->chunk_tail;
}

static int copy_mlhset(Image *s, MRedisHandle *dst, const Candidate *key)
{
    const MLHHeader *h = span(s, key->entry->data_offset, sizeof(*h));
    if (!h) return 1;
    FsEnt fields[FS_MAX_FIELD];
    if (read_schema(s, h->schema_offset, h->schema_bytes, h->nschema, fields)) return 1;
    uint64_t dest;
    if (mlhset_acquire(dst, key->key, key->entry->key_len, 1, &dest) != SHM_OK) return -1;
    MLHHeader *out = OFF2PTR(dst, dest);
    if (copy_schema(s, dst, h->schema_offset, h->schema_bytes, h->nschema,
                    &out->schema_offset, &out->schema_bytes, &out->nschema))
    {
        mlhset_release(dst, dest);
        return -1;
    }
    int setup = 0;
    if (h->format_version != MLH_FORMAT_VERSION || h->nindex > MLH_MAX_INDEX || (h->count && !h->nindex)) setup = 1;
    for (unsigned j = 0; !setup && j < h->nindex; j++)
    {
        const MLHIndex *ix = &h->index[j];
        const char *name = span(s, ix->name_offset, ix->name_len);
        if (!name || !ix->name_len)
        {
            setup = 1;
            break;
        }
        for (unsigned k = 0; k < j; k++) if (h->index[k].name_len == ix->name_len &&
            !memcmp(name, s->bytes + h->index[k].name_offset, ix->name_len)) setup = 1;
        if (setup) break;
        uint64_t off = heap_alloc(dst, ix->name_len);
        if (off == OFFSET_NULL)
        {
            setup = -1;
            break;
        }
        memcpy(OFF2PTR(dst, off), name, ix->name_len);
        out->index[j].name_offset = off;
        out->index[j].name_len = ix->name_len;
        out->nindex++;
    }
    mlhset_release(dst, dest);
    if (setup) return setup;
    const uint64_t *array = array_span(s, h->rows_offset, h->count, h->capacity, sizeof(*array));
    if (h->count && !array) return 1;
    for (uint64_t i = 0; i < h->count; i++)
    {
        const MLHRow *e = span(s, array[i], sizeof(*e));
        if (!e) return 1;
        RowArgs args = {.argv = {"MLHSET", key->key}, .lens = {6, key->entry->key_len}, .n = 2};
        const void *id = span(s, e->id_offset, e->id_len);
        if (!id || e->score_offset[0] == OFFSET_NULL) return 1;
        for (unsigned j = 0; j < h->nindex; j++)
        {
            if (e->score_offset[j] == OFFSET_NULL) continue;
            const char *score = span(s, e->score_offset[j], e->score_len[j]);
            if (!score || (!j && (e->id_len != e->score_len[j] || memcmp(id, score, e->id_len)))) return 1;
            append_arg(&args, "INDEX", 5);
            append_arg(&args, s->bytes + h->index[j].name_offset, h->index[j].name_len);
            append_arg(&args, score, e->score_len[j]);
        }
        append_arg(&args, "FIELDS", 6);
        int rc = write_row(s, dst, &args, fields, h->nschema, e->values_offset, e->values_bytes, e->npairs);
        if (rc) return rc;
    }
    return 0;
}

static int copy_body(Image *s, MRedisHandle *dst, Candidate *key)
{
    const NameEntry *e = key->entry;
    if (e->type == ENTRY_HASH) return copy_hash(s, dst, key);
    if (e->type == ENTRY_CSET) return copy_cset(s, dst, key);
    if (e->type == ENTRY_SET) return copy_set(s, dst, key);
    if (e->type == ENTRY_ZHSET) return copy_zhset(s, dst, key);
    if (e->type == ENTRY_ZSET) return copy_zset(s, dst, key);
    if (e->type == ENTRY_BSET) return copy_bset(s, dst, key);
    if (e->type == ENTRY_LSET) return copy_lset(s, dst, key);
    if (e->type == ENTRY_BHSET) return copy_bhset(s, dst, key);
    if (e->type == ENTRY_LHSET) return copy_lhset(s, dst, key);
    if (e->type == ENTRY_CHSET) return copy_chset(s, dst, key);
    if (e->type == ENTRY_MLHSET) return copy_mlhset(s, dst, key);
    if (e->type != ENTRY_KV) return 1;
    const KVNode *kv = span(s, e->data_offset, sizeof(*kv));
    const void *value = kv ? span(s, kv->val_offset, kv->val_len) : NULL;
    if (!value) return 1;
    return command(dst, "SET", key, value, kv->val_len, NULL, 0, 0);
}

static int64_t reconstruct(Image *s, MRedisHandle *dst, int *partial)
{
    int64_t kept = 0;
    for (size_t i = 0; i < s->keys; )
    {
        Candidate *k = s->names+i;
        size_t end = i+1;
        while (end < s->keys && !body_order(k,s->names+end)) end++;
        int bad = end-i > 1 && k->entry->type != ENTRY_HASH;
        for (size_t j=i; j<end; j++) if (s->names[j].bad || s->names[j].entry->type != k->entry->type) bad = 1;
        int rc = bad ? 1 : copy_body(s,dst,k);
        if (rc < 0) return -1;
        if (rc)
        {
            if (!bad && command(dst,"DEL",k,NULL,0,NULL,0,0)) return -1;
            *partial = 1;
        }
        else
        {
            for (size_t j=i+1; j<end; j++)
                if (command(dst,"HALIAS",k,s->names[j].key,s->names[j].entry->key_len,NULL,0,0)) return -1;
            kept += end-i;
        }
        for (size_t j=i; j<end; j++)
        {
            const Candidate *name = s->names+j;
            fprintf(stderr,"%s type=%u body=%" PRIu64 " key_hex=",rc ? "quarantined" : "copied",name->entry->type,name->entry->data_offset);
            for (uint32_t n=0; n<name->entry->key_len; n++) fprintf(stderr,"%02x",(unsigned char)name->key[n]);
            fputc('\n',stderr);
        }
        i=end;
    }
    size_t unseen=0;
    for (size_t i=0; i<s->count; i++) if (!s->blocks[i].seen) unseen++;
    fprintf(stderr,"quarantined_buckets=%lu unclassified_live_blocks=%zu command_completion=unknown\n",s->lost_buckets,unseen);
    if (s->lost_buckets) *partial=1;
    return kept;
}

typedef struct {
    int fd;
    Image image;
    uint64_t size;
} Snapshot;

/* Direct lease-break notifications to this short-lived, signal-blocked reader.
 * F_GETLEASE detects a break requested while the bytes were being copied. */
static void *snapshot_read(void *arg)
{
    Snapshot *snapshot = arg;
    int fd = snapshot->fd;
    struct stat st;
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGIO);
    struct f_owner_ex owner = {.type = F_OWNER_TID, .pid = (pid_t)syscall(SYS_gettid)};
    if (pthread_sigmask(SIG_BLOCK, &mask, NULL) || fcntl(fd, F_SETOWN_EX, &owner) < 0 ||
        fcntl(fd, F_SETLEASE, F_RDLCK) < 0 || fstat(fd, &st) || !S_ISREG(st.st_mode)) return NULL;
    MRedisHeader header;
    ssize_t got;
    do
    {
        got = pread(fd, &header, sizeof(header), 0);
    } while (got < 0 && errno == EINTR);
    if (got != sizeof(header) || header.initialized != 1 || header.version != MREDIS_FORMAT_VERSION) goto done;
    uint64_t logical_size = header.mredis_size;
    if (logical_size < sizeof(header) || logical_size > SIZE_MAX || st.st_size < 0 ||
        logical_size > (uint64_t)st.st_size) goto done;
    uint64_t ho = header.heap_header_offset;
    uint64_t expected = ((sizeof(header) + 7u) & ~UINT64_C(7)) + (uint64_t)header.hash_table_size * sizeof(BucketEntry);
    HeapHeader heap;
    if (ho != expected || ho > logical_size || sizeof(heap) > logical_size - ho ||
        pread(fd, &heap, sizeof(heap), (off_t)ho) != sizeof(heap)) goto done;
    uint64_t start = (ho + sizeof(heap) + 7u) & ~UINT64_C(7);
    uint64_t size = heap.heap_size;
    if (heap_rebuild_pending(&heap)) size &= ~HEAP_REBUILD_PENDING;
    if (heap.heap_start != start || start > logical_size || size > (uint64_t)st.st_size - start) goto done;
    if (size > logical_size - start)
    {
        if (header.backend != MREDIS_BACKEND_FILE || (start + size) % (uint64_t)sysconf(_SC_PAGESIZE)) goto done;
        logical_size = start + size;
    }
    snapshot->image.bytes = malloc((size_t)logical_size);
    if (!snapshot->image.bytes) goto done;
    for (uint64_t pos = 0; pos < logical_size; )
    {
        size_t n = logical_size - pos > (1 << 20) ? (1 << 20) : (size_t)(logical_size - pos);
        got = pread(fd, snapshot->image.bytes + pos, n, (off_t)pos);
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) goto done;
        pos += got;
    }
    if (fcntl(fd,F_GETLEASE) != F_RDLCK || fcntl(fd,F_SETLEASE,F_UNLCK) < 0) goto done;
    snapshot->size = logical_size;
done:
    return NULL;
}

int64_t mredis_salvage(const char *source, MRedisHandle *dst, int *partial)
{
    if (!source || !dst || !partial) return -1;
    *partial = 0;
    Snapshot snapshot = {.fd = open(source, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
    if (snapshot.fd < 0) return -1;
    pthread_t reader;
    if (!pthread_create(&reader, NULL, snapshot_read, &snapshot)) pthread_join(reader, NULL);
    close(snapshot.fd);
    Image *s = &snapshot.image;
    int64_t keys = -1;
    if (snapshot.size && !index_heap(s, snapshot.size) && !collect_names(s)) keys = reconstruct(s, dst, partial);
    free(s->names);
    free(s->blocks);
    free(s->bytes);
    return keys;
}
