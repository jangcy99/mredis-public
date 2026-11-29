/* Offline v7 and clean v8 reader. Never enter a mutex or follow a free-list link in the
 * source. Only exact starts of physically validated live blocks are usable. */
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include "cmd_hash.h"
#include "cmd_kv.h"
#include "cmd_cset.h"
#include "hash_field_dict.h"
#include "mredis_command.h"

typedef struct {
    uint64_t off, size;
    unsigned seen;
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
    if ((h->version != MREDIS_FORMAT_VERSION && h->version != MREDIS_JOURNAL_VERSION) ||
        (h->version == MREDIS_JOURNAL_VERSION && (h->journal_epoch & 1)) || h->initialized != 1 || !h->hash_table_size ||
        (h->backend != MREDIS_BACKEND_SHM && h->backend != MREDIS_BACKEND_FILE) ||
        h->bucket_offset != bo || h->heap_header_offset != ho || start > h->mredis_size || h->mredis_size > bytes) return -1;
    const HeapHeader *hh = (const void *)(s->bytes + ho);
    uint64_t size = hh->heap_size;
    if (heap_rebuild_pending(hh)) size &= ~HEAP_REBUILD_PENDING;
    if (hh->heap_start != start || size < BLK_OVERHEAD + HEAP_MIN_BLOCK || size > h->mredis_size - start) return -1;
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
            s->blocks[s->count++] = (Block){off + sizeof(head), n, 0};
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

static int copy_body(Image *s, MRedisHandle *dst, Candidate *key)
{
    const NameEntry *e = key->entry;
    if (e->type == ENTRY_HASH) return copy_hash(s, dst, key);
    if (e->type == ENTRY_CSET) return copy_cset(s, dst, key);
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

int64_t mredis_salvage(const char *source, MRedisHandle *dst, int *partial)
{
    int fd = open(source, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return -1;
    Image s = {0};
    int64_t keys = -1;
    struct stat st;
    /* Linux read lease excludes existing writable mappings and write opens.
     * Copy before interpreting offsets, then release the lease immediately. */
    struct sigaction ignore = {.sa_handler = SIG_IGN}, previous;
    sigemptyset(&ignore.sa_mask);
    if (sigaction(SIGIO,&ignore,&previous))
    {
        close(fd);
        return -1;
    }
    if (fcntl(fd, F_SETLEASE, F_RDLCK) < 0 || fstat(fd, &st) || !S_ISREG(st.st_mode)) goto done;
    MRedisHeader header;
    ssize_t got;
    do
    {
        got = pread(fd, &header, sizeof(header), 0);
    } while (got < 0 && errno == EINTR);
    if (got != sizeof(header) || header.initialized != 1 ||
        (header.version != MREDIS_FORMAT_VERSION && header.version != MREDIS_JOURNAL_VERSION) ||
        (header.version == MREDIS_JOURNAL_VERSION && (header.journal_epoch & 1))) goto done;
    uint64_t logical_size = header.mredis_size;
    if (logical_size < sizeof(header) || logical_size > SIZE_MAX || st.st_size < 0 ||
        logical_size > (uint64_t)st.st_size) goto done;
    /* A clean journal may still have an untrimmed tail after process exit. */
    s.bytes = malloc((size_t)logical_size);
    if (!s.bytes) goto done;
    for (uint64_t pos = 0; pos < logical_size; )
    {
        size_t n = logical_size - pos > (1 << 20) ? (1 << 20) : (size_t)(logical_size - pos);
        got = pread(fd, s.bytes + pos, n, (off_t)pos);
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) goto done;
        pos += got;
    }
    if (fcntl(fd,F_GETLEASE) != F_RDLCK || fcntl(fd,F_SETLEASE,F_UNLCK) < 0) goto done;
    if (index_heap(&s, logical_size) || collect_names(&s)) goto done;
    keys = reconstruct(&s,dst,partial);
done:
    close(fd);
    sigaction(SIGIO,&previous,NULL);
    free(s.names);
    free(s.blocks);
    free(s.bytes);
    return keys;
}
