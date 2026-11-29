#ifndef READ_SNAPSHOT_H
#define READ_SNAPSHOT_H
/* Private reply snapshots. Shared pointers are copied while the key is locked;
 * normal reply/output allocation runs only after unlock. No persistent layout. */
#include "mredis_types.h"
#include "field_schema.h"

typedef struct ReadBlock
{
    struct ReadBlock *next;
    size_t used, capacity;
    max_align_t alignment;
    unsigned char data[];
} ReadBlock;
typedef struct
{
    ReadBlock *blocks;
    int failed;
} ReadSnapshot;

static inline int rs_field_id(const FsEnt *schema, uint32_t count, const char *name, uint32_t length)
{
    if (!length) return -1;
    for (uint32_t i = 0; i < count; i++)
        if (schema[i].len == length && !memcmp(schema[i].name, name, length)) return (int)i;
    return -1;
}

static inline void read_snapshot_destroy(ReadSnapshot *s)
{
    while (s->blocks)
    {
        ReadBlock *next = s->blocks->next;
        free(s->blocks);
        s->blocks = next;
    }
}
#define READ_SNAPSHOT(name) ReadSnapshot name __attribute__((cleanup(read_snapshot_destroy))) = {0}

static inline void *rs_alloc(ReadSnapshot *s, size_t bytes)
{
    size_t alignment = _Alignof(max_align_t);
    if (bytes > SIZE_MAX - alignment) goto fail;
    bytes = (bytes + alignment - 1) / alignment * alignment;
    ReadBlock *b = s->blocks;
    if (!b || bytes > b->capacity - b->used)
    {
        size_t capacity = bytes > 65536 ? bytes : 65536;
        if (capacity > SIZE_MAX - sizeof(*b)) goto fail;
        b = malloc(sizeof(*b) + capacity);
        if (!b) goto fail;
        b->next = s->blocks;
        b->used = 0;
        b->capacity = capacity;
        s->blocks = b;
    }
    void *p = b->data + b->used;
    b->used += bytes;
    return p;
fail:
    s->failed = 1;
    return NULL;
}
static inline s_replyObject *rs_node(ReadSnapshot *s, int type)
{
    s_replyObject *r = rs_alloc(s, sizeof(*r));
    if (r)
    {
        memset(r, 0, sizeof(*r));
        r->type = type;
    }
    return r;
}
static inline s_replyObject *rs_string(ReadSnapshot *s, const char *p, size_t n)
{
    s_replyObject *r = rs_node(s, REPLY_STRING);
    if (!r || n == SIZE_MAX)
    {
        s->failed = 1;
        return NULL;
    }
    r->ptr = rs_alloc(s, n + 1);
    if (!r->ptr) return NULL;
    if (n) memcpy(r->ptr, p, n);
    ((char *)r->ptr)[n] = 0;
    r->len = n;
    return r;
}
static inline s_replyObject *rs_error(ReadSnapshot *s, int rc, const char *message)
{
    s_replyObject *r = rs_string(s, message, strlen(message));
    if (r)
    {
        r->type = REPLY_ERROR;
        r->integer = rc;
    }
    return r;
}
static inline s_replyObject *rs_nil(ReadSnapshot *s)
{
    return rs_node(s, REPLY_NIL);
}
static inline s_replyObject *rs_integer(ReadSnapshot *s, int64_t value)
{
    s_replyObject *r = rs_node(s, REPLY_INTEGER);
    if (r) r->integer = value;
    return r;
}
static inline s_replyObject *rs_array(ReadSnapshot *s, size_t hint)
{
    (void)hint; /* Grow only for collected rows, never for the full score span. */
    return rs_node(s, REPLY_ARRAY);
}
static inline int rs_append(ReadSnapshot *s, s_replyObject *a, s_replyObject *child)
{
    if (!a || !child)
    {
        s->failed = 1;
        return SHM_ERR_NOMEM;
    }
    if (a->elements == a->capacity)
    {
        if (a->capacity > SIZE_MAX / 2 / sizeof(*a->element))
        {
            s->failed = 1;
            return SHM_ERR_NOMEM;
        }
        size_t cap = a->capacity ? a->capacity * 2 : 8;
        s_replyObject **p = rs_alloc(s, cap * sizeof(*p));
        if (!p) return SHM_ERR_NOMEM;
        if (a->elements) memcpy(p, a->element, a->elements * sizeof(*p));
        a->element = p;
        a->capacity = cap;
    }
    a->element[a->elements++] = child;
    return SHM_OK;
}
static inline void rs_discard(s_replyObject *r)
{
    (void)r; /* All nodes belong to the snapshot arena. */
}
static inline s_replyObject *rs_clone(MRedisHandle *h, const s_replyObject *r)
{
    if (!r) return NULL;
    if (r->type == REPLY_STRING) return reply_string(h, r->ptr, r->len);
    if (r->type == REPLY_ERROR) return reply_error(h, (int)r->integer, r->ptr);
    if (r->type == REPLY_NIL) return reply_nil(h);
    if (r->type == REPLY_INTEGER) return reply_integer(h, r->integer);
    if (r->type != REPLY_ARRAY) return NULL;
    s_replyObject *out = reply_array(h, r->elements);
    if (!out) return NULL;
    for (size_t i = 0; i < r->elements; i++)
    {
        s_replyObject *child = rs_clone(h, r->element[i]);
        if (!child || reply_array_append(out, child) != SHM_OK)
        {
            reply_free(child);
            reply_free(out);
            return NULL;
        }
    }
    return out;
}
static inline s_replyObject *rs_finish(MRedisHandle *h, ReadSnapshot *s, s_replyObject *r)
{
    s_replyObject *out = s->failed ? NULL : rs_clone(h, r);
    return out ? out : reply_error(h, SHM_ERR_NOMEM, "read snapshot allocation failed");
}

/* Packed sparse rows avoid a snapshot node and pointer slot for every field. */
typedef struct ReadPacked
{
    struct ReadPacked *next;
    uint64_t number;
    uint32_t score_len, row_len;
    unsigned char data[];
} ReadPacked;

static inline int rs_schema_copy(ReadSnapshot *s, FsEnt *schema, uint32_t count)
{
    for (uint32_t i = 0; i < count; i++)
    {
        char *name = rs_alloc(s, schema[i].len ? schema[i].len : 1);
        if (!name) return SHM_ERR_NOMEM;
        if (schema[i].len) memcpy(name, schema[i].name, schema[i].len);
        schema[i].name = name;
    }
    return SHM_OK;
}
static inline ReadPacked *rs_packed_add(ReadSnapshot *s, uint64_t number,
                                       const void *score, uint32_t score_len,
                                       const void *row, uint32_t row_len)
{
    size_t size = sizeof(ReadPacked) + (size_t)score_len;
    if (row_len > SIZE_MAX - size)
    {
        s->failed = 1;
        return NULL;
    }
    ReadPacked *out = rs_alloc(s, size + row_len);
    if (!out) return NULL;
    out->next = NULL;
    out->number = number;
    out->score_len = score_len;
    out->row_len = row_len;
    if (score_len) memcpy(out->data, score, score_len);
    if (row_len) memcpy(out->data + score_len, row, row_len);
    return out;
}
static inline int rs_output_add(s_replyObject *out, s_replyObject *child)
{
    if (!child) return SHM_ERR_NOMEM;
    if (reply_array_append(out, child) == SHM_OK) return SHM_OK;
    reply_free(child);
    return SHM_ERR_NOMEM;
}
static inline s_replyObject *rs_packed_fields(MRedisHandle *h, const ReadPacked *row,
                                              const FsEnt *schema, uint32_t count,
                                              string_t **fields, uint32_t nout)
{
    FsRowPair pairs[FS_MAX_FIELD];
    uint32_t got;
    if (fs_decode_row(row->data + row->score_len, row->row_len, pairs, FS_MAX_FIELD, &got) != SHM_OK)
    {
        return reply_error(h, SHM_ERR_CORRUPT, "invalid packed row");
    }
    s_replyObject *out = reply_array(h, (nout ? (size_t)nout : got) * 2);
    if (!out) return NULL;
    for (uint32_t i = 0; i < (nout ? nout : got); i++)
    {
        int id = nout ? rs_field_id(schema, count, fields[i]->ptr, fields[i]->len) : (int)pairs[i].id;
        const char *name = nout ? fields[i]->ptr : id >= 0 && (uint32_t)id < count ? schema[id].name : "?";
        size_t length = nout ? fields[i]->len : id >= 0 && (uint32_t)id < count ? schema[id].len : 1;
        if (rs_output_add(out, reply_string(h, name, length)) != SHM_OK) goto fail;
        uint32_t j = nout ? 0 : i;
        if (nout) while (j < got && (id < 0 || pairs[j].id != (uint32_t)id)) j++;
        s_replyObject *value = j < got ? reply_string(h, pairs[j].vptr, pairs[j].vlen) : reply_nil(h);
        if (rs_output_add(out, value) != SHM_OK) goto fail;
    }
    return out;
fail:
    reply_free(out);
    return NULL;
}
static inline s_replyObject *rs_packed_reply(MRedisHandle *h, ReadSnapshot *s,
                                             const ReadPacked *rows, size_t collected,
                                             int lexical, const FsEnt *schema, uint32_t count,
                                             string_t **fields, uint32_t nout)
{
    s_replyObject *out = s->failed ? NULL : reply_array(h, collected * 2);
    if (!out) goto fail;
    for (const ReadPacked *row = rows; row; row = row->next)
    {
        char text[32];
        int length = lexical ? 0 : snprintf(text, sizeof text, "%llu", (unsigned long long)row->number);
        s_replyObject *score = lexical ? reply_string(h, (const char *)row->data, row->score_len) : reply_string(h, text, (size_t)length);
        if (rs_output_add(out, score) != SHM_OK) goto fail;
        s_replyObject *values = rs_packed_fields(h, row, schema, count, fields, nout);
        if (values && values->type == REPLY_ERROR)
        {
            reply_free(out);
            return values;
        }
        if (rs_output_add(out, values) != SHM_OK) goto fail;
    }
    return out;
fail:
    reply_free(out);
    return reply_error(h, SHM_ERR_NOMEM, "packed read snapshot allocation failed");
}
static inline s_replyObject *rs_plain_reply(MRedisHandle *h, ReadSnapshot *s,
                                            const ReadPacked *rows, size_t count)
{
    s_replyObject *out = s->failed ? NULL : reply_array(h, count * 2);
    if (!out) goto fail;
    for (const ReadPacked *row = rows; row; row = row->next)
    {
        char text[32];
        int n = snprintf(text, sizeof text, "%llu", (unsigned long long)row->number);
        if (rs_output_add(out, reply_string(h, text, (size_t)n)) != SHM_OK) goto fail;
        if (rs_output_add(out, reply_string(h, (const char *)row->data, row->row_len)) != SHM_OK) goto fail;
    }
    return out;
fail:
    reply_free(out);
    return reply_error(h, SHM_ERR_NOMEM, "value snapshot allocation failed");
}
#endif
