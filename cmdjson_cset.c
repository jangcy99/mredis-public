/*
 * cmdjson_cset.c  —  CSET range → s_replyObject (REPLY_STRING = JSON)
 * score = uint64_t, chunk 체인 + deleted_bits 스킵
 */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <limits.h>
#include <strings.h>
#include <stdint.h>
#include <stddef.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_cset.h"
#include "cmdjson_cset.h"
#include "jsmn.h"

typedef struct
{
    char *buf;
    size_t len, cap;
} JsonBuf;

static int jb_grow(JsonBuf *b, size_t need)
{
    if (need > SIZE_MAX - b->len) return -1;
    if (b->len + need <= b->cap) return 0;
    size_t ncap = b->cap ? b->cap : 4096;
    while (ncap < b->len + need)
    {
        if (ncap > SIZE_MAX / 2) return -1;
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

static int jb_put_json_str(JsonBuf *b, const void *p, size_t n, int short_escapes)
{
    const unsigned char *s = (const unsigned char *)(p ? p : "");
    if (jb_putc(b, '"')) return -1;
    for (size_t i = 0; i < n; i++)
    {
        unsigned char c = s[i];
        if (c == '"' || c == '\\')
        {
            char e[2] = {'\\', (char)c};
            if (jb_put(b, e, 2)) return -1;
        }
        else if (short_escapes && (c == '\b' || c == '\f'))
        {
            if (jb_put(b, c == '\b' ? "\\b" : "\\f", 2)) return -1;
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

/* The range command owns its result and has already released its locks. */
s_replyObject *cmdjson_encode_pairs(MRedisHandle *h, s_replyObject *array, int short_escapes)
{
    if (!array || array->type == REPLY_ERROR) return array;
    JsonBuf buffer = {0};
    int failed = jb_putc(&buffer, '[');
    for (size_t i = 0; !failed && i + 1 < array->elements; i += 2)
    {
        s_replyObject *score = array->element[i];
        s_replyObject *value = array->element[i + 1];
        if (i) failed = jb_putc(&buffer, ',');
        if (!failed) failed = jb_put(&buffer, "{\"s\":", 5);
        if (!failed) failed = jb_put_json_str(&buffer, score->ptr, score->len, short_escapes);
        if (!failed) failed = jb_put(&buffer, ",\"v\":", 5);
        if (!failed) failed = jb_put_json_str(&buffer, value->ptr, value->len, short_escapes);
        if (!failed) failed = jb_putc(&buffer, '}');
    }
    if (!failed) failed = jb_putc(&buffer, ']');
    reply_free(array);
    if (failed)
    {
        jb_free(&buffer);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    return jb_to_reply(h, &buffer);
}
s_replyObject *cmdjson_crange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return cmdjson_encode_pairs(h, cmd_crange(h, args, argc), 0);
}
s_replyObject *cmdjson_crangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return cmdjson_encode_pairs(h, cmd_crangebyscore(h, args, argc), 0);
}

s_replyObject *cmdjson_cparse(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    (void)h;
    if (!args || argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: CMD json_text");
    const char *json = args[1]->ptr;
    size_t json_len = args[1]->len;
    if (json_len > INT_MAX) return reply_error(h, SHM_ERR_INVAL, "json too large");
    unsigned int tok_cap = (unsigned int)(json_len / 2 + 64);
    if (tok_cap < 32) tok_cap = 32;
    if ((uint64_t)tok_cap * sizeof(jsmntok_t) > SIZE_MAX) return reply_error(h, SHM_ERR_NOMEM, "json too large");
    jsmntok_t *tok = (jsmntok_t *)malloc(sizeof(jsmntok_t) * tok_cap);
    if (!tok) return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    jsmn_parser p;
    jsmn_init(&p);
    int ntok = jsmn_parse(&p, json, json_len, tok, tok_cap);
    if (ntok == JSMN_ERROR_NOMEM)
    {
        free(tok);
        if ((uint64_t)tok_cap * 2 * sizeof(jsmntok_t) > SIZE_MAX) return reply_error(h, SHM_ERR_NOMEM, "json too large");
        tok_cap *= 2;
        tok = (jsmntok_t *)malloc(sizeof(jsmntok_t) * tok_cap);
        if (!tok) return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        jsmn_init(&p);
        ntok = jsmn_parse(&p, json, json_len, tok, tok_cap);
    }
    if (ntok < 1 || tok[0].type != JSMN_ARRAY)
    {
        free(tok);
        return reply_error(h, SHM_ERR_INVAL, "invalid json array");
    }
    s_replyObject *arr = reply_array(h, (size_t)tok[0].size * 2);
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
        const char *vp = NULL;
        size_t vlen = 0;
        for (int k = 0; k < obj_size && i + 1 < ntok; k++)
        {
            jsmntok_t *key = &tok[i], *val = &tok[i + 1];
            if (key->type == JSMN_STRING && val->type == JSMN_STRING)
            {
                int kn = key->end - key->start;
                if (kn == 1 && json[key->start] == 's')
                {
                    sp = json + val->start;
                    slen = (size_t)(val->end - val->start);
                }
                else if (kn == 1 && json[key->start] == 'v')
                {
                    vp = json + val->start;
                    vlen = (size_t)(val->end - val->start);
                }
            }
            i += 2;
            while (i < ntok && tok[i].start < val->end) i++;
        }
        s_replyObject *rs = reply_string(h, sp ? sp : "", slen);
        s_replyObject *rv = reply_string(h, vp ? vp : "", vlen);
        if (!rs || !rv || reply_array_append(arr, rs) != SHM_OK)
        {
            reply_free(rs);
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
    free(tok);
    return arr;
}
