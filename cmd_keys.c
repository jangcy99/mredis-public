/*
 * cmd_keys.c KEYS pattern / SCAN / TYPE / EXISTS / DBSIZE
 *
 * 버그 수정:
 * [FIX-1] 각 버킷을 순회할 때 bucket->mutex 잠금으로 동시 수정 보호.
 * [FIX-2] KEYS / SCAN 공통 NameEntry·key_offset 경계·순환 가드 통일.
 */
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_keys.h"
#include "pubsub_bus.h"

/* 한 패턴 토큰을 바이트 단위로 비교한다. 저장소 키와 string_t는
 * NUL 종료를 보장하지 않으므로 strlen/fnmatch로 접근하지 않는다. */
static int match_token(const unsigned char *pattern, size_t length,
                       unsigned char value, size_t *consumed)
{
    *consumed = 1;
    if (pattern[0] == '?') return 1;
    if (pattern[0] == '\\' && length > 1)
    {
        *consumed = 2;
        return pattern[1] == value;
    }
    if (pattern[0] != '[') return pattern[0] == value;

    size_t end = 1;
    int negate = end < length && (pattern[end] == '^' || pattern[end] == '!');
    if (negate) end++;
    size_t begin = end;
    if (end < length && pattern[end] == ']') end++;
    while (end < length && pattern[end] != ']')
    {
        if (pattern[end] == '\\' && end + 1 < length) end++;
        end++;
    }
    if (end == length) return value == '[';

    int matched = 0;
    size_t pos = begin;
    while (pos < end)
    {
        unsigned char first = pattern[pos++];
        if (first == '\\' && pos < end) first = pattern[pos++];
        if (pos + 1 < end && pattern[pos] == '-')
        {
            pos++;
            unsigned char last = pattern[pos++];
            if (last == '\\' && pos < end) last = pattern[pos++];
            if (first <= value && value <= last) matched = 1;
        }
        else if (first == value) matched = 1;
    }
    *consumed = end + 1;
    return negate ? !matched : matched;
}

/* 마지막 *에서의 재시도 위치만 보관하여 재귀와 임시 키 복사를 피한다. */
int mredis_key_matches(const string_t *pattern, const void *key, size_t key_length)
{
    const unsigned char *p = (const unsigned char *)pattern->ptr;
    const unsigned char *k = key;
    size_t pi = 0;
    size_t ki = 0;
    size_t star_pattern = SIZE_MAX;
    size_t star_key = 0;
    while (ki < key_length)
    {
        if (pi < pattern->len && p[pi] == '*')
        {
            while (pi < pattern->len && p[pi] == '*')
                pi++;
            star_pattern = pi;
            star_key = ki;
            if (pi == pattern->len) return 1;
            continue;
        }
        size_t consumed;
        if (pi < pattern->len && match_token(p + pi, pattern->len - pi, k[ki], &consumed))
        {
            pi += consumed;
            ki++;
            continue;
        }
        if (star_pattern == SIZE_MAX) return 0;
        pi = star_pattern;
        ki = ++star_key;
    }
    while (pi < pattern->len && p[pi] == '*')
        pi++;
    return pi == pattern->len;
}

s_replyObject *cmd_keys(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: KEYS pattern");

    MRedisHeader *s = core_mredis_hdr(h);
    s_replyObject *arr = reply_array(h, 0);
    if (!arr) return reply_error(h, SHM_ERR_NOMEM, "메모리 부족");

    uint64_t heap_start = core_heap_hdr(h)->heap_start;
    for (uint32_t i = 0; i < s->hash_table_size; i++)
    {
        BucketEntry *bk = core_get_bucket(h, i);

        /* [FIX-1] 버킷 잠금으로 동시 수정 보호 */
        if (bucket_lock(h, i) != SHM_OK)
        {
            reply_free(arr);
            return reply_error(h, SHM_ERR_CORRUPT, "store lock failed; offline recovery required");
        }

        uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
        uint64_t limit = mapped / sizeof(NameEntry);
        uint64_t walked = 0;
        uint64_t offset = bk->head_offset;
        while (offset != OFFSET_NULL)
        {
            if (walked++ >= limit || (offset % 8) != 0 || offset < heap_start || offset > mapped || sizeof(NameEntry) > mapped - offset)
            {
                pthread_mutex_unlock(&bk->mutex);
                reply_free(arr);
                return reply_error(h, mredis_lock_failure(), "store scan failed");
            }
            NameEntry *entry = (NameEntry *)OFF2PTR(h, offset);
            if (entry->key_len > 0 && (entry->key_offset == OFFSET_NULL || entry->key_offset < heap_start || entry->key_offset > mapped || entry->key_len > mapped - entry->key_offset))
            {
                pthread_mutex_unlock(&bk->mutex);
                reply_free(arr);
                return reply_error(h, mredis_lock_failure(), "store scan failed");
            }
            const void *key = entry->key_len ? OFF2PTR(h, entry->key_offset) : "";
            if (!mredis_pubsub_internal_key(entry->type, key, entry->key_len) && mredis_key_matches(args[1], key, entry->key_len))
            {
                s_replyObject *item = reply_string(h, (const char *)key, entry->key_len);
                if (!item || reply_array_append(arr, item) != SHM_OK)
                {
                    reply_free(item);
                    pthread_mutex_unlock(&bk->mutex);
                    reply_free(arr);
                    return reply_error(h, SHM_ERR_NOMEM, "메모리 부족");
                }
            }
            offset = entry->next_offset;
        }
        pthread_mutex_unlock(&bk->mutex);
    }
    return arr;
}

/* Redis-compatible metadata. Custom containers retain their actual type. */
const char *mredis_entry_type_name(uint32_t type)
{
    switch (type)
    {
    case ENTRY_KV: return "string";
    case ENTRY_ZSET: return "zset";
    case ENTRY_HASH: return "hash";
    case ENTRY_SET: return "set";
    case ENTRY_BSET: return "bset";
    case ENTRY_CSET: return "cset";
    case ENTRY_BHSET: return "bhset";
    case ENTRY_CHSET: return "chset";
    case ENTRY_LSET: return "lset";
    case ENTRY_LHSET: return "lhset";
    case ENTRY_ZHSET: return "zhset";
    case ENTRY_MLHSET: return "mlhset";
    case ENTRY_PUBSUB: return "pubsub";
    default: return "none";
    }
}
int mredis_key_type(MRedisHandle *h, const string_t *key, uint32_t *type)
{
    *type = 0;
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    uint32_t bucket = (uint32_t)(mredis_hash(key->ptr, key->len) % core_mredis_hdr(h)->hash_table_size);
    uint64_t off;
    int rc = bucket_lock_find(h, bucket, key->ptr, key->len, 0, NULL, &off);
    if (rc != SHM_OK) return rc;
    if (off != OFFSET_NULL)
    {
        NameEntry *entry = OFF2PTR(h, off);
        if (!mredis_pubsub_internal_key(entry->type, key->ptr, key->len)) *type = entry->type;
    }
    bucket_unlock(h, bucket);
    return rc;
}
s_replyObject *cmd_type(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc != 2) return reply_error(h, SHM_ERR_ARGC, "usage: TYPE key");
    uint32_t type;
    int rc = mredis_key_type(h, args[1], &type);
    if (rc != SHM_OK) return reply_error(h, rc, "store lock failed");
    const char *name = mredis_entry_type_name(type);
    return reply_status(h, name, strlen(name));
}
s_replyObject *cmd_exists(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: EXISTS key [key ...]");
    int64_t count = 0;
    for (uint32_t i = 1; i < argc; i++)
    {
        uint32_t type;
        int rc = mredis_key_type(h, args[i], &type);
        if (rc != SHM_OK) return reply_error(h, rc, "store lock failed");
        if (type) count++;
    }
    return reply_integer(h, count);
}
static int scan_number(const string_t *arg, uint64_t *value)
{
    *value = 0;
    if (!arg->len) return -1;
    for (uint32_t i = 0; i < arg->len; i++)
    {
        unsigned char digit = (unsigned char)arg->ptr[i];
        if (digit < '0' || digit > '9' || *value > (UINT64_MAX - (digit - '0')) / 10) return -1;
        *value = *value * 10 + digit - '0';
    }
    return 0;
}
static int scan_word(const string_t *arg, const char *word)
{
    return arg->len == strlen(word) && !strncasecmp(arg->ptr, word, arg->len);
}
s_replyObject *cmd_scan(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t cursor, count = 10;
    string_t all = STR_LIT("*"), *pattern = &all, *type_filter = NULL;
    if (argc < 2 || scan_number(args[1], &cursor)) return reply_error(h, SHM_ERR_PARSE, "invalid SCAN cursor");
    int have_match = 0, have_count = 0;
    for (uint32_t i = 2; i < argc; i += 2)
    {
        if (i + 1 >= argc) return reply_error(h, SHM_ERR_ARGC, "usage: SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]");
        if (scan_word(args[i], "MATCH") && !have_match)
        {
            pattern = args[i + 1];
            have_match = 1;
        }
        else if (scan_word(args[i], "COUNT") && !have_count)
        {
            if (scan_number(args[i + 1], &count) || !count || count > 10000) return reply_error(h, SHM_ERR_PARSE, "COUNT must be 1..10000");
            have_count = 1;
        }
        else if (scan_word(args[i], "TYPE") && !type_filter) type_filter = args[i + 1];
        else return reply_error(h, SHM_ERR_INVAL, "invalid SCAN option");
    }
    uint64_t bucket = cursor, budget = count;
    uint32_t buckets = core_mredis_hdr(h)->hash_table_size;
    uint64_t heap_start = core_heap_hdr(h)->heap_start;
    s_replyObject *keys = reply_array(h, 0), *result = NULL;
    if (!keys) goto memory_error;
    while (bucket < buckets && budget)
    {
        if (bucket_lock(h, (uint32_t)bucket) != SHM_OK) goto store_error;
        int rc = mredis_resync_mapping(h);
        uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
        uint64_t off = core_get_bucket(h, (uint32_t)bucket)->head_offset, index = 0;
        uint64_t limit = mapped / sizeof(NameEntry);
        /* Complete each fixed bucket under one lock. Concurrent deletion of a
         * preceding chain node cannot shift an unchanged key past the cursor.
         * COUNT is a work hint, so a populated bucket may return more keys. */
        while (rc == SHM_OK && off != OFFSET_NULL)
        {
            if (index >= limit || off % 8 || off < heap_start || off > mapped || sizeof(NameEntry) > mapped - off)
            {
                rc = SHM_ERR_CORRUPT;
                break;
            }
            NameEntry *entry = OFF2PTR(h, off);
            if (budget) budget--;
            if (entry->key_len > 0 && (entry->key_offset == OFFSET_NULL || entry->key_offset < heap_start || entry->key_offset > mapped || entry->key_len > mapped - entry->key_offset))
            {
                rc = SHM_ERR_CORRUPT;
                break;
            }
            const void *key = entry->key_len ? OFF2PTR(h, entry->key_offset) : "";
            if (!mredis_pubsub_internal_key(entry->type, key, entry->key_len) &&
                (!type_filter || scan_word(type_filter, mredis_entry_type_name(entry->type))) && mredis_key_matches(pattern, key, entry->key_len))
            {
                s_replyObject *item = reply_string(h, (const char *)key, entry->key_len);
                if (!item || reply_array_append(keys, item) != SHM_OK)
                {
                    reply_free(item);
                    rc = SHM_ERR_NOMEM;
                    break;
                }
            }
            index++;
            off = entry->next_offset;
        }
        bucket_unlock(h, (uint32_t)bucket);
        if (rc == SHM_ERR_NOMEM) goto memory_error;
        if (rc != SHM_OK) goto store_error;
        bucket++;
        if (!index && budget) budget--; /* Bound work for an empty database. */
    }
    cursor = bucket >= buckets ? 0 : bucket;
    char text[32];
    int size = snprintf(text, sizeof(text), "%llu", (unsigned long long)cursor);
    s_replyObject *next = reply_string(h, text, (size_t)size);
    result = reply_array(h, 2);
    if (!next || !result || reply_array_append(result, next) != SHM_OK)
    {
        reply_free(next);
        goto memory_error;
    }
    if (reply_array_append(result, keys) != SHM_OK) goto memory_error;
    return result;
store_error:
    reply_free(keys);
    return reply_error(h, mredis_lock_failure(), "store scan failed");
memory_error:
    reply_free(keys);
    reply_free(result);
    return reply_error(h, SHM_ERR_NOMEM, "out of memory");
}
s_replyObject *cmd_dbsize(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    (void)args;
    if (argc != 1) return reply_error(h, SHM_ERR_ARGC, "usage: DBSIZE");
    uint32_t buckets = core_mredis_hdr(h)->hash_table_size;
    int64_t total = 0;
    for (uint32_t b = 0; b < buckets; b++)
    {
        int rc = bucket_lock_mapped(h, b);
        if (rc != SHM_OK) return reply_error(h, rc, "store scan failed");
        MRedisChainGuard guard = {0};
        uint64_t remaining = atomic_load_explicit(&h->size, memory_order_acquire) / sizeof(NameEntry);
        uint64_t off = core_get_bucket(h, b)->head_offset;
        while (off != OFFSET_NULL)
        {
            if (!remaining-- || !mredis_chain_step(&guard, off) || off % _Alignof(NameEntry) ||
                !mredis_data_range_valid(h, off, sizeof(NameEntry)))
            {
                rc = mredis_lock_failure();
                break;
            }
            const NameEntry *entry = OFF2PTR(h, off);
            if (!mredis_data_range_valid(h, entry->key_offset, entry->key_len))
            {
                rc = mredis_lock_failure();
                break;
            }
            const void *key = entry->key_len ? OFF2PTR(h, entry->key_offset) : "";
            if (!mredis_pubsub_internal_key(entry->type, key, entry->key_len))
            {
                if (total == INT64_MAX)
                {
                    rc = SHM_ERR_OVERFLOW;
                    break;
                }
                total++;
            }
            off = entry->next_offset;
        }
        bucket_unlock(h, b);
        if (rc == SHM_ERR_OVERFLOW) return reply_error(h, rc, "key count overflow");
        if (rc != SHM_OK) return reply_error(h, rc, "store scan failed");
    }
    return reply_integer(h, total);
}
