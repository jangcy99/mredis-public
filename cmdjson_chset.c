/* CHSET packed snapshots -> a single JSON bulk reply, outside the key lock. */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include "cmdjson_chset.h"
#include "cmdjson_bhset.h"

typedef struct
{
    char *data;
    size_t len, capacity;
} JsonBuf;
static int json_put(JsonBuf *b, const void *data, size_t len)
{
    if (len > SIZE_MAX - b->len) return SHM_ERR_NOMEM;
    size_t need = b->len + len;
    if (need > b->capacity)
    {
        size_t capacity = b->capacity ? b->capacity : 4096;
        while (capacity < need)
        {
            if (capacity > SIZE_MAX / 2)
            {
                capacity = need;
                break;
            }
            capacity *= 2;
        }
        char *p = realloc(b->data, capacity);
        if (!p) return SHM_ERR_NOMEM;
        b->data = p;
        b->capacity = capacity;
    }
    if (len) memcpy(b->data + b->len, data, len);
    b->len = need;
    return SHM_OK;
}

static int json_string(JsonBuf *b, const char *text, size_t len)
{
    static const char hex[] = "0123456789abcdef";
    if (json_put(b, "\"", 1) != SHM_OK) return SHM_ERR_NOMEM;
    size_t start = 0;
    for (size_t i = 0; i < len; i++)
    {
        unsigned char c = (unsigned char)text[i];
        if (c >= 0x20 && c != '"' && c != '\\') continue;
        if (json_put(b, text + start, i - start) != SHM_OK) return SHM_ERR_NOMEM;
        char escaped[6] = {'\\', 'u', '0', '0', hex[c >> 4], hex[c & 15]};
        size_t count = 6;
        if (c == '"' || c == '\\')
        {
            escaped[1] = (char)c;
            count = 2;
        }
        if (json_put(b, escaped, count) != SHM_OK) return SHM_ERR_NOMEM;
        start = i + 1;
    }
    if (json_put(b, text + start, len - start) != SHM_OK) return SHM_ERR_NOMEM;
    return json_put(b, "\"", 1);
}

s_replyObject *chset_json_range_reply(MRedisHandle *h, const ChPackedRow *rows,
                                      const FsEnt *schema, uint32_t nsch,
                                      string_t **fields, uint32_t nout)
{
    JsonBuf b = {0};
    int *ids = nout ? calloc(nout, sizeof(*ids)) : NULL;
    int rc = SHM_ERR_NOMEM;
    if (nout && !ids) goto done;
    for (uint32_t i = 0; i < nout; i++)
    {
        ids[i] = -1;
        for (uint32_t j = 0; fields[i]->len && j < nsch; j++)
            if (fields[i]->len == schema[j].len && !memcmp(fields[i]->ptr, schema[j].name, schema[j].len))
            {
                ids[i] = (int)j;
                break;
            }
    }
    if (json_put(&b, "[", 1) != SHM_OK) goto done;
    int first = 1;
    for (const ChPackedRow *row = rows; row; row = row->next)
    {
        FsRowPair pairs[CHSET_MAX_FIELD];
        uint32_t np;
        rc = fs_decode_row(row->data, row->bytes, pairs, FS_MAX_FIELD, &np);
        if (rc != SHM_OK) goto done;
        rc = SHM_ERR_NOMEM;
        if (!first && json_put(&b, ",", 1) != SHM_OK) goto done;
        first = 0;
        char score[32];
        int length = snprintf(score, sizeof score, "%llu", (unsigned long long)row->score);
        if (json_put(&b, "{\"score\":", 9) != SHM_OK) goto done;
        if (json_string(&b, score, (size_t)length) != SHM_OK) goto done;
        for (uint32_t i = 0; i < (nout ? nout : np); i++)
        {
            int id = nout ? ids[i] : (int)pairs[i].id;
            const char *name = nout ? fields[i]->ptr : id >= 0 && (uint32_t)id < nsch ? schema[id].name : "?";
            size_t len = nout ? fields[i]->len : id >= 0 && (uint32_t)id < nsch ? schema[id].len : 1;
            if (json_put(&b, ",", 1) != SHM_OK || json_string(&b, name, len) != SHM_OK || json_put(&b, ":", 1) != SHM_OK) goto done;
            uint32_t j = nout ? 0 : i;
            if (nout) while (j < np && (id < 0 || pairs[j].id != (uint32_t)id)) j++;
            if (j < np)
            {
                if (json_string(&b, pairs[j].vptr, pairs[j].vlen) != SHM_OK) goto done;
            }
            else if (json_put(&b, "null", 4) != SHM_OK) goto done;
        }
        if (json_put(&b, "}", 1) != SHM_OK) goto done;
    }
    if (json_put(&b, "]", 1) != SHM_OK) goto done;
    rc = SHM_OK;
done:
    free(ids);
    s_replyObject *out = rc == SHM_OK ? reply_string(h, b.data, b.len) : NULL;
    free(b.data);
    if (!out) return reply_error(h, rc == SHM_OK ? SHM_ERR_NOMEM : rc, mredis_strerror(rc == SHM_OK ? SHM_ERR_NOMEM : rc));
    return out;
}

s_replyObject *cmdjson_chrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return chset_range_json(h, args, argc, 0);
}
s_replyObject *cmdjson_chrevrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    return chset_range_json(h, args, argc, 1);
}
s_replyObject *cmdjson_chparse(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return cmdjson_bhparse(h, args, argc);
}
