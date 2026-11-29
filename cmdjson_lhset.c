#include "mredis_command.h"
/*
 * cmdjson_lhset.c — LHSET range → s_replyObject (REPLY_STRING = JSON)
 *
 * JSON: [ {"score":"1000","name":"alice","city":"seoul"}, ... ]
 */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <limits.h>
#include <strings.h>
#include <stdint.h>
#include <stddef.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "read_snapshot.h"
#include "cmd_lhset.h"
#include "cmdjson_lhset.h"
#include "jsmn.h"

typedef struct
{
    char *buf;
    size_t len, cap;
} JsonBuf;
typedef FsEnt SchField;
typedef FsRowPair RowPair;

static inline LHHeader *ljh_hdr(MRedisHandle *h, uint64_t off)
{
    return (LHHeader *)OFF2PTR(h, off);
}

static LHEntry *ljh_arr(MRedisHandle *h, uint64_t bh_off, uint64_t *out_count)
{
    if (h->backend == MREDIS_BACKEND_FILE && core_mredis_hdr(h)->mredis_size > h->size) if (mredis_resync_mapping(h) != SHM_OK) return NULL;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (bh_off > mapped || sizeof(LHHeader) > mapped - bh_off) return NULL;
    LHHeader *bh = ljh_hdr(h, bh_off);
    if (!bh || bh->array_offset == OFFSET_NULL || !bh->array_offset) return NULL;
    if (!bh->capacity || bh->count > bh->capacity || bh->capacity > UINT64_MAX / sizeof(LHEntry)) return NULL;
    uint64_t bytes = bh->capacity * sizeof(LHEntry);
    if (bh->array_offset % _Alignof(LHEntry) || !mredis_data_range_valid(h, bh->array_offset, bytes))
    {
        if (h->backend == MREDIS_BACKEND_FILE)
        {
            if (mredis_resync_mapping(h) != SHM_OK) return NULL;
            bh = ljh_hdr(h, bh_off);
            if (bh->array_offset % _Alignof(LHEntry) || !mredis_data_range_valid(h, bh->array_offset, bytes)) return NULL;
        }
        else return NULL;
    }
    if (out_count) *out_count = bh->count;
    return (LHEntry *)OFF2PTR(h, bh->array_offset);
}

static int sc_cmp(const void *a, uint32_t alen, const void *b, uint32_t blen)
{
    uint32_t n = alen < blen ? alen : blen;
    int c = (n && a && b) ? memcmp(a, b, n) : 0;
    if (c) return c;
    if (alen < blen) return -1;
    if (alen > blen) return 1;
    return 0;
}

static int jb_grow(JsonBuf *b, size_t need)
{
    if (need > SIZE_MAX - b->len) return -1;
    size_t total = b->len + need;
    if (total <= b->cap) return 0;
    size_t ncap = b->cap ? b->cap : 4096;
    while (ncap < total)
    {
        if (ncap > SIZE_MAX / 2)
        {
            ncap = total;
            break;
        }
        ncap *= 2;
    }
    char *p = (char *)realloc(b->buf, ncap);
    if (!p) return -1;
    b->buf = p;
    b->cap = ncap;
    return 0;
}
static int jb_put(JsonBuf *b, const char *s, size_t n)
{
    if (!n) return 0;
    if (jb_grow(b, n)) return -1;
    memcpy(b->buf + b->len, s, n);
    b->len += n;
    return 0;
}
static int jb_putc(JsonBuf *b, char c)
{
    return jb_put(b, &c, 1);
}

static int jb_put_json_str(JsonBuf *b, const void *p, uint32_t n)
{
    const unsigned char *s = (const unsigned char *)(p ? p : "");
    if (jb_putc(b, '"')) return -1;
    for (uint32_t i = 0; i < n; i++)
    {
        unsigned char c = s[i];
        if (c == '"' || c == '\\')
        {
            char e[2] = {'\\', (char)c};
            if (jb_put(b, e, 2)) return -1;
        }
        else if (c == '\n')
        {
            if (jb_put(b, "\\n", 2)) return -1;
        }
        else if (c == '\r')
        {
            if (jb_put(b, "\\r", 2)) return -1;
        }
        else if (c == '\t')
        {
            if (jb_put(b, "\\t", 2)) return -1;
        }
        else if (c < 0x20)
        {
            char u[8];
            int k = snprintf(u, sizeof u, "\\u%04x", c);
            if (k < 0 || jb_put(b, u, (size_t)k)) return -1;
        }
        else if (jb_putc(b, (char)c)) return -1;
    }
    return jb_putc(b, '"');
}

static void jb_free(JsonBuf *b)
{
    free(b->buf);
    b->buf = NULL;
    b->len = b->cap = 0;
}

static s_replyObject *jb_to_reply(MRedisHandle *h, JsonBuf *b)
{
    if (!b->buf) return reply_string(h, "[]", 2);
    if (jb_grow(b, 1))
    {
        jb_free(b);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    b->buf[b->len] = '\0';
    s_replyObject *r = reply_string(h, b->buf, b->len);
    jb_free(b);
    return r ? r : reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
}

static int jb_append_row(JsonBuf *b, const ReadPacked *row,
                         const SchField *schema, uint32_t nsch, int *first)
{
    RowPair pairs[LHSET_MAX_FIELD];
    uint32_t np = 0;
    if (fs_decode_row(row->data + row->score_len, row->row_len, pairs, LHSET_MAX_FIELD, &np) != SHM_OK) return SHM_ERR_CORRUPT;

    if (!*first && jb_putc(b, ',')) return SHM_ERR_NOMEM;
    *first = 0;

    /* {"score":"<str>","name":"...","city":"...", ...} */
    if (jb_put(b, "{\"score\":", 9)) return SHM_ERR_NOMEM;
    if (jb_put_json_str(b, row->data, row->score_len)) return SHM_ERR_NOMEM;

    for (uint32_t j = 0; j < np; j++)
    {
        uint32_t id = pairs[j].id;
        if (id >= nsch) continue;
        if (jb_putc(b, ',')) return SHM_ERR_NOMEM;
        if (jb_put_json_str(b, schema[id].name, schema[id].len)) return SHM_ERR_NOMEM;
        if (jb_putc(b, ':')) return SHM_ERR_NOMEM;
        if (jb_put_json_str(b, pairs[j].vptr, pairs[j].vlen)) return SHM_ERR_NOMEM;
    }
    if (jb_putc(b, '}')) return SHM_ERR_NOMEM;
    return SHM_OK;
}

static s_replyObject *do_lhrange(MRedisHandle *h, const void *key, uint32_t klen,
                                 const void *min, uint32_t min_len,
                                 const void *max, uint32_t max_len,
                                 int reverse,
                                 int64_t limit_off, int64_t limit_cnt)
{
    READ_SNAPSHOT(packed);
    if (sc_cmp(min, min_len, max, max_len) > 0) return reply_string(h, "[]", 2);

    uint64_t lh_off = OFFSET_NULL;
    int rc = lhset_acquire(h, key, klen, 0, &lh_off);
    if (rc == SHM_ERR_NOT_FOUND || rc == SHM_ERR_TYPE) return reply_string(h, "[]", 2);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    SchField schema[LHSET_MAX_FIELD];
    uint32_t nsch = 0;
    rc = fs_parse(lhset_fs_adapter(), h, lh_off, schema, LHSET_MAX_FIELD, &nsch);
    if (rc != SHM_OK)
    {
        lhset_release(h, lh_off);
        return reply_error(h, rc, mredis_strerror(rc));
    }
    if (rs_schema_copy(&packed, schema, nsch) != SHM_OK)
    {
        lhset_release(h, lh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    uint64_t cnt = 0;
    LHEntry *arr = ljh_arr(h, lh_off, &cnt);
    if (!arr)
    {
        int has_entries = ((LHHeader *)OFF2PTR(h, lh_off))->count != 0;
        lhset_release(h, lh_off);
        if (has_entries) return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
        return reply_string(h, "[]", 2);
    }

    uint64_t lo, hi;
    if (lhset_range_bound(h, arr, cnt, min, min_len, 0, &lo) != SHM_OK ||
        lhset_range_bound(h, arr, cnt, max, max_len, 1, &hi) != SHM_OK)
    {
        lhset_release(h, lh_off);
        return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
    }
    ReadPacked *rows = NULL, **tail = &rows;
    int64_t skipped = 0, collected = 0;

    for (uint64_t k = 0; k < (hi > lo ? hi - lo : 0) && (limit_cnt < 0 || collected < limit_cnt); k++)
    {
        uint64_t i = reverse ? hi - 1 - k : lo + k;
        if (skipped < limit_off)
        {
            skipped++;
            continue;
        }
        uint32_t slen = arr[i].score_len;
        const void *sptr = "";
        if (slen > 0)
        {
            if (!mredis_data_range_valid(h, arr[i].score_offset, slen))
            {
                lhset_release(h, lh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            sptr = OFF2PTR(h, arr[i].score_offset);
        }
        uint32_t rlen = arr[i].row_bytes;
        const void *rptr = "";
        if (rlen > 0)
        {
            if (!mredis_data_range_valid(h, arr[i].row_offset, rlen))
            {
                lhset_release(h, lh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            rptr = OFF2PTR(h, arr[i].row_offset);
        }
        ReadPacked *row = rs_packed_add(&packed, 0, sptr, slen, rptr, rlen);
        if (!row)
        {
            lhset_release(h, lh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        *tail = row;
        tail = &row->next;
        collected++;
    }
    lhset_release(h, lh_off);

    JsonBuf jb = {0};
    if (jb_putc(&jb, '['))
    {
        jb_free(&jb);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    int first = 1;
    for (const ReadPacked *row = rows; row; row = row->next)
    {
        int rrc = jb_append_row(&jb, row, schema, nsch, &first);
        if (rrc != SHM_OK)
        {
            jb_free(&jb);
            return reply_error(h, rrc, mredis_strerror(rrc));
        }
    }
    if (jb_putc(&jb, ']'))
    {
        jb_free(&jb);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    return jb_to_reply(h, &jb);
}

s_replyObject *cmdjson_lhrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: CMD key min max [LIMIT off cnt]");
    int64_t loff = 0, lcnt = -1;
    if (mredis_arg_limit(args, argc, &loff, &lcnt)) return reply_error(h, SHM_ERR_PARSE, "invalid LIMIT");
    return do_lhrange(h, args[1]->ptr, args[1]->len,
                      args[2]->ptr, args[2]->len,
                      args[3]->ptr, args[3]->len,
                      0, loff, lcnt);
}

s_replyObject *cmdjson_lhrevrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args) return reply_error(h, SHM_ERR_INVAL, mredis_strerror(SHM_ERR_INVAL));
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: CMD key max min [LIMIT off cnt]");
    int64_t loff = 0, lcnt = -1;
    if (mredis_arg_limit(args, argc, &loff, &lcnt)) return reply_error(h, SHM_ERR_PARSE, "invalid LIMIT");
    return do_lhrange(h, args[1]->ptr, args[1]->len,
                      args[3]->ptr, args[3]->len,
                      args[2]->ptr, args[2]->len,
                      1, loff, lcnt);
}

/*
 * parse: [ {"score":"...","name":"...", ...}, ... ]
 * returns flat ARRAY: score, field, value, field, value, ... (per object)
 */
s_replyObject *cmdjson_lhparse(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!args || argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: CMD json_text");
    const char *json = args[1]->ptr;
    size_t json_len = args[1]->len;
    if (json_len > (size_t)INT_MAX / 2) return reply_error(h, SHM_ERR_INVAL, "json too large");

    size_t tok_cap = json_len / 2 + 128;
    if (tok_cap < 64) tok_cap = 64;
    if (tok_cap > (size_t)UINT_MAX || tok_cap > SIZE_MAX / sizeof(jsmntok_t)) return reply_error(h, SHM_ERR_OVERFLOW, mredis_strerror(SHM_ERR_OVERFLOW));
    jsmntok_t *tok = (jsmntok_t *)malloc(sizeof(jsmntok_t) * tok_cap);
    if (!tok) return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));

    jsmn_parser p;
    jsmn_init(&p);
    int ntok = jsmn_parse(&p, json, json_len, tok, (unsigned int)tok_cap);
    if (ntok == JSMN_ERROR_NOMEM)
    {
        free(tok);
        if (tok_cap > (size_t)UINT_MAX / 2 || tok_cap > SIZE_MAX / 2 / sizeof(jsmntok_t)) return reply_error(h, SHM_ERR_OVERFLOW, mredis_strerror(SHM_ERR_OVERFLOW));
        tok_cap *= 2;
        tok = (jsmntok_t *)malloc(sizeof(jsmntok_t) * tok_cap);
        if (!tok) return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        jsmn_init(&p);
        ntok = jsmn_parse(&p, json, json_len, tok, (unsigned int)tok_cap);
    }
    if (ntok < 1 || tok[0].type != JSMN_ARRAY)
    {
        free(tok);
        return reply_error(h, SHM_ERR_INVAL, "invalid json array");
    }

    s_replyObject *arr = reply_array(h, 64);
    if (!arr)
    {
        free(tok);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    int i = 1;
    for (int ai = 0; ai < tok[0].size && i < ntok; ai++)
    {
        if (tok[i].type != JSMN_OBJECT)
        {
            reply_free(arr);
            free(tok);
            return reply_error(h, SHM_ERR_INVAL, "expected object");
        }
        int obj_size = tok[i].size;
        i++;

        const char *sp = NULL;
        size_t slen = 0;
        typedef struct
        {
            const char *k;
            size_t kl;
            const char *v;
            size_t vl;
        } KV;
        KV kvs[LHSET_MAX_FIELD];
        int nkv = 0;

        for (int k = 0; k < obj_size; k++)
        {
            if (i + 1 >= ntok)
            {
                reply_free(arr);
                free(tok);
                return reply_error(h, SHM_ERR_INVAL, "bad object key");
            }
            jsmntok_t *key = &tok[i];
            jsmntok_t *val = &tok[i + 1];
            if (key->type != JSMN_STRING || key->size != 1)
            {
                reply_free(arr);
                free(tok);
                return reply_error(h, SHM_ERR_INVAL, "bad object key");
            }
            int kn = key->end - key->start;
            const char *kp = json + key->start;

            if (val->type != JSMN_STRING)
            {
                if (val->type == JSMN_OBJECT || val->type == JSMN_ARRAY)
                {
                    int skip_end = val->end;
                    i += 2;
                    while (i < ntok && tok[i].start < skip_end) i++;
                }
                else
                {
                    i += 2;
                }
                continue;
            }

            if (kn == 5 && memcmp(kp, "score", 5) == 0)
            {
                sp = json + val->start;
                slen = (size_t)(val->end - val->start);
            }
            else if (nkv < (int)LHSET_MAX_FIELD)
            {
                kvs[nkv].k = kp;
                kvs[nkv].kl = (size_t)kn;
                kvs[nkv].v = json + val->start;
                kvs[nkv].vl = (size_t)(val->end - val->start);
                nkv++;
            }
            i += 2;
        }

        s_replyObject *rs = reply_string(h, sp ? sp : "", slen);
        if (!rs || reply_array_append(arr, rs) != SHM_OK)
        {
            reply_free(rs);
            reply_free(arr);
            free(tok);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }

        for (int j = 0; j < nkv; j++)
        {
            s_replyObject *rf = reply_string(h, kvs[j].k, kvs[j].kl);
            s_replyObject *rv = reply_string(h, kvs[j].v, kvs[j].vl);
            if (!rf || !rv || reply_array_append(arr, rf) != SHM_OK)
            {
                reply_free(rf);
                reply_free(rv);
                reply_free(arr);
                free(tok);
                return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
            }
            if (reply_array_append(arr, rv) != SHM_OK)
            {
                reply_free(rv);
                reply_free(arr);
                free(tok);
                return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
            }
        }
    }
    free(tok);
    return arr;
}
