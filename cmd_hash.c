/*
 * cmd_hash.c  -  Hash Map (offset-safe for FILE mmap remap)
 */
#include "journal.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <time.h>
#include <math.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_hash.h"
#include "hash_field_dict.h"
#include "read_snapshot.h"

static inline HashHeader *hh_hdr(MRedisHandle *h, uint64_t hh_off)
{
    return (HashHeader *)OFF2PTR(h, hh_off);
}

#ifdef MREDIS_HASH_TEST_HOOKS
extern void mredis_hash_test_hook(int point, MRedisHandle *h, uint64_t offset);
extern int mredis_hash_test_append(s_replyObject *array, s_replyObject *child);
#define HASH_APPEND(array, child) mredis_hash_test_append(array, child)
#define HASH_HOOK(point, h, offset) mredis_hash_test_hook(point, h, offset)
#else
#define HASH_APPEND(array, child) reply_array_append(array, child)
#define HASH_HOOK(point, h, offset) do { } while (0)
#endif

static int hash_chains_valid(MRedisHandle *h, HashHeader *hh, uint32_t first, uint32_t end)
{
    uint64_t count = 0;
    for (uint32_t b = first; b < end; b++)
    {
        MRedisChainGuard guard = {0};
        for (uint64_t off = hh_field_buckets(hh)[b]; off != OFFSET_NULL; )
        {
            if (++count > hh->field_count || !mredis_chain_step(&guard, off) ||
                off % _Alignof(FieldEntry) || !mredis_data_range_valid(h, off, sizeof(FieldEntry))) return 0;
            FieldEntry *field = OFF2PTR(h, off);
            if (!field->field_len || !mredis_data_range_valid(h, field->field_offset, field->field_len) ||
                !mredis_data_range_valid(h, field->val_offset, field->val_len) ||
                (field->val_offset != OFFSET_NULL && !mredis_data_range_valid(h, field->val_offset, 1))) return 0;
            if (mredis_field_hash(OFF2PTR(h, field->field_offset), field->field_len, hh->n_buckets) != b) return 0;
            off = field->next_offset;
        }
    }
    return first != 0 || end != hh->n_buckets || count == hh->field_count;
}

static int hh_lock(MRedisHandle *h, uint64_t hh_off, int scan_all)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    if (hh_off == OFFSET_NULL || hh_off % 8 || hh_off < start ||
        hh_off > h->size || sizeof(HashHeader) > h->size - hh_off) return mredis_lock_failure();
    HashHeader *hh = hh_hdr(h, hh_off);
    HASH_HOOK(HASH_HOOK_HEADER_WAIT, h, hh_off);
    int rc = pthread_mutex_lock(&hh->mutex);
    if (rc != 0)
    {
        /* Ownership is granted by EOWNERDEAD, but consistency is not. */
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&hh->mutex);
        LOG_ERR("HASH header lock failed rc=%d; offline recovery required", rc);
        return mredis_lock_failure();
    }
    /* The previous owner may have grown FILE while this process waited.
     * base is reserved/fixed: refresh its mapped tail before following offsets. */
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&hh_hdr(h, hh_off)->mutex);
        return mredis_lock_failure();
    }
    hh = hh_hdr(h, hh_off);
    if (!hh->refcount || !hh->n_buckets ||
        hh->n_buckets > (h->size - hh_off - sizeof(HashHeader)) / sizeof(uint64_t) || (scan_all && !hash_chains_valid(h, hh, 0, hh->n_buckets)))
    {
        pthread_mutex_unlock(&hh->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static int hh_unlock(MRedisHandle *h, uint64_t hh_off)
{
    return pthread_mutex_unlock(&hh_hdr(h, hh_off)->mutex) == 0 ? SHM_OK : mredis_lock_failure();
}

static inline uint64_t hh_alloc_size(uint32_t nb)
{
    return (uint64_t)sizeof(HashHeader) + (uint64_t)nb * sizeof(uint64_t);
}

static uint64_t hashheader_new(MRedisHandle *h, uint32_t nb, int *error)
{
    uint64_t off = heap_alloc(h, hh_alloc_size(nb));
    *error = SHM_ERR_NOMEM;
    if (off == OFFSET_NULL) return OFFSET_NULL;
    HashHeader *hh = hh_hdr(h, off);
    hh->field_count = 0;
    hh->n_buckets = nb;
    hh->refcount = 1;
    pthread_mutexattr_t attributes;
    int rc = pthread_mutexattr_init(&attributes);
    if (rc == 0)
    {
        rc = pthread_mutexattr_setpshared(&attributes, PTHREAD_PROCESS_SHARED);
        if (rc == 0) rc = pthread_mutexattr_setrobust(&attributes, PTHREAD_MUTEX_ROBUST);
        if (rc == 0) rc = pthread_mutex_init(&hh->mutex, &attributes);
        pthread_mutexattr_destroy(&attributes);
    }
    if (rc != 0)
    {
        LOG_ERR("HASH mutex initialization failed rc=%d", rc);
        heap_free(h, off);
        *error = SHM_ERR;
        return OFFSET_NULL;
    }
    uint64_t *buckets = hh_field_buckets(hh);
    for (uint32_t i = 0; i < nb; i++) buckets[i] = OFFSET_NULL;
    *error = SHM_OK;
    return off;
}

static int hash_discard_header(MRedisHandle *h, uint64_t off)
{
    if (pthread_mutex_destroy(&hh_hdr(h, off)->mutex) != 0) return mredis_lock_failure();
    return heap_free(h, off);
}

static uint64_t field_find_locked(MRedisHandle *h, uint64_t hh_off,
                                  const void *field, uint32_t flen,
                                  uint64_t *out_prev)
{
    HashHeader *hh = hh_hdr(h, hh_off);
    uint64_t *bkts = hh_field_buckets(hh);
    uint32_t bi = mredis_field_hash(field, flen, hh->n_buckets);
    uint64_t prev = OFFSET_NULL, cur = bkts[bi];
    while (cur != OFFSET_NULL)
    {
        FieldEntry *fe = (FieldEntry *)OFF2PTR(h, cur);
        if (fe->field_len == flen &&
            memcmp(OFF2PTR(h, fe->field_offset), field, flen) == 0)
        {
            if (out_prev) *out_prev = prev;
            return cur;
        }
        prev = cur;
        cur = fe->next_offset;
    }
    if (out_prev) *out_prev = prev;
    return OFFSET_NULL;
}

/* Success owns the HASH header mutex. A live name protects the body until
 * this handoff is complete; no unlocked NameEntry or header offset escapes. */
static int hash_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                         int create, uint64_t *out, string_t **fields, uint32_t nargs, uint32_t stride)
{
    *out = OFFSET_NULL;
    if (!klen) return create ? SHM_ERR_INVAL : SHM_ERR_NOT_FOUND;
    uint32_t index = mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size;

    uint64_t name = OFFSET_NULL, body = OFFSET_NULL;
    int created = 0;
    int rc = bucket_lock_find(h, index, key, klen, 0, NULL, &name);
    if (rc != SHM_OK) return rc;
    if (name != OFFSET_NULL)
    {
        NameEntry *entry = OFF2PTR(h, name);
        if (entry->type != ENTRY_HASH)
        {
            rc = create ? SHM_ERR_KEY_EXISTS : SHM_ERR_NOT_FOUND;
            goto done;
        }
        body = entry->data_offset;
    }
    else
    {
        if (!create)
        {
            rc = SHM_ERR_NOT_FOUND;
            goto done;
        }
        body = hashheader_new(h, HASH_FIELD_BUCKETS, &rc);
        if (body == OFFSET_NULL) goto done;
        name = nameentry_alloc(h, key, klen, ENTRY_HASH, body);
        if (name == OFFSET_NULL)
        {
            rc = hash_discard_header(h, body) == SHM_OK ? SHM_ERR_NOMEM : SHM_ERR_CORRUPT;
            goto done;
        }
        created = 1;
    }
    HASH_HOOK(HASH_HOOK_ACQUIRE_LOOKUP, h, body);
    rc = hh_lock(h, body, !fields && nargs);
    if (rc != SHM_OK)
    {
        if (created)
        {
            nameentry_free(h, name);
            hash_discard_header(h, body);
        }
        goto done;
    }
    if (created)
    {
        BucketEntry *bucket = core_get_bucket(h, index);
        ((NameEntry *)OFF2PTR(h, name))->next_offset = bucket->head_offset;
        bucket->head_offset = name;
    }
    HASH_HOOK(HASH_HOOK_ACQUIRE_LOCKED, h, body);
    if (fields)
    {
        HashHeader *header = hh_hdr(h, body);
        uint64_t checked = 0;
        for (uint32_t i = 0; i < nargs; i += stride)
        {
            uint32_t b = mredis_field_hash(fields[i]->ptr, fields[i]->len, header->n_buckets);
            uint64_t bit = b < 64 ? UINT64_C(1) << b : 0;
            if (checked & bit) continue;
            if (!hash_chains_valid(h, header, b, b + 1))
            {
                hh_unlock(h, body);
                rc = mredis_lock_failure();
                goto done;
            }
            checked |= bit;
        }
    }
    *out = body;
done:
    bucket_unlock(h, index);
    if (rc == SHM_OK) HASH_HOOK(HASH_HOOK_ACQUIRE_READY, h, body);
    return rc;
}

static void hash_drop_fields_locked(MRedisHandle *h, uint64_t hh_off)
{
    HashHeader *hh = hh_hdr(h, hh_off);
    uint32_t n_buckets = hh->n_buckets;
    for (uint32_t i = 0; i < n_buckets; i++)
    {
        hh = hh_hdr(h, hh_off);
        uint64_t *bkts = hh_field_buckets(hh);
        uint64_t cur = bkts[i];
        while (cur != OFFSET_NULL)
        {
            FieldEntry *fe = (FieldEntry *)OFF2PTR(h, cur);
            uint64_t nxt = fe->next_offset;
            uint64_t fo = fe->field_offset;
            uint32_t flen = fe->field_len;
            uint64_t vo = fe->val_offset;
            hash_field_detach(h, fo, flen);
            heap_free(h, vo);
            heap_free(h, cur);
            cur = nxt;
        }
        hh = hh_hdr(h, hh_off);
        hh_field_buckets(hh)[i] = OFFSET_NULL;
    }
    hh = hh_hdr(h, hh_off);
    hh->field_count = 0;
}

s_replyObject *cmd_hcreate(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: HCREATE key");
    uint64_t body;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 1, &body, NULL, 0, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    hh_unlock(h, body);
    return reply_ok(h);
}

/* Delete acquires bucket -> header before removing the name. The last body
 * cannot have a reader waiting on its mutex: such a reader still owns a bucket
 * containing a live reference and therefore prevents this last-name removal. */
static int hash_drop_name(MRedisHandle *h, const void *key, uint32_t klen)
{
    if (!klen) return SHM_ERR_NOT_FOUND;
    uint32_t index = mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size;
    uint64_t name, previous;
    int rc = bucket_lock_find(h, index, key, klen, ENTRY_HASH, &previous, &name);
    if (rc != SHM_OK) return rc;
    if (name == OFFSET_NULL)
    {
        rc = SHM_ERR_NOT_FOUND;
        goto done;
    }
    uint64_t body = ((NameEntry *)OFF2PTR(h, name))->data_offset;
    rc = hh_lock(h, body, 1);
    if (rc != SHM_OK) goto done;
    HASH_HOOK(HASH_HOOK_DROP_LOCKED, h, body);
    NameEntry *entry = OFF2PTR(h, name);
    if (previous == OFFSET_NULL) core_get_bucket(h, index)->head_offset = entry->next_offset;
    else ((NameEntry *)OFF2PTR(h, previous))->next_offset = entry->next_offset;
    nameentry_free(h, name);
    HashHeader *header = hh_hdr(h, body);
    header->refcount--;
    uint32_t remaining = header->refcount;
    if (!remaining) hash_drop_fields_locked(h, body);
    rc = hh_unlock(h, body);
    if (rc == SHM_OK && !remaining) rc = hash_discard_header(h, body);
done:
    bucket_unlock(h, index);
    return rc;
}

s_replyObject *cmd_hdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: HDROP key");
    int rc = hash_drop_name(h, args[1]->ptr, args[1]->len);
    return rc == SHM_OK ? reply_ok(h) : reply_error(h, rc, mredis_strerror(rc));
}

/* ── HALIAS source alias ───────────────────────────────────
 *  source 의 Hash 본문을 alias 키에서도 사용.
 *  예: HALIAS KR7005930003 A005930
 *  이후 HSET/HGET 을 어느 키로 해도 동일 데이터.
 */
s_replyObject *cmd_halias(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: HALIAS source_key alias_key");
    const string_t *source = args[1], *alias = args[2];
    if (!source->len || !alias->len) return reply_error(h, SHM_ERR_INVAL, "key is empty");
    if (source->len == alias->len && !memcmp(source->ptr, alias->ptr, source->len)) return reply_error(h, SHM_ERR_INVAL, "source and alias are identical");
    uint32_t count = core_mredis_hdr(h)->hash_table_size;
    uint32_t source_index = mredis_hash(source->ptr, source->len) % count;
    uint32_t alias_index = mredis_hash(alias->ptr, alias->len) % count;
    uint32_t first = source_index < alias_index ? source_index : alias_index;
    uint32_t second = source_index < alias_index ? alias_index : source_index;
    if (bucket_lock_mapped(h, first) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "HALIAS bucket lock failed");
    if (second != first && bucket_lock_mapped(h, second) != SHM_OK)
    {
        bucket_unlock(h, first);
        return reply_error(h, SHM_ERR_CORRUPT, "HALIAS bucket lock failed");
    }
    int rc = mredis_resync_mapping(h);
    uint64_t body = OFFSET_NULL;
    int owned = 0;
    if (rc != SHM_OK) goto done;
    uint64_t source_name;
    rc = bucket_lookup_locked(h, source_index, source->ptr, source->len, ENTRY_HASH, NULL, &source_name);
    if (rc != SHM_OK) goto done;
    if (source_name == OFFSET_NULL)
    {
        rc = SHM_ERR_NOT_FOUND;
        goto done;
    }
    body = ((NameEntry *)OFF2PTR(h, source_name))->data_offset;
    rc = hh_lock(h, body, 0);
    if (rc != SHM_OK) goto done;
    owned = 1;
    uint64_t existing;
    rc = bucket_lookup_locked(h, alias_index, alias->ptr, alias->len, 0, NULL, &existing);
    if (rc != SHM_OK) goto done;
    if (existing != OFFSET_NULL)
    {
        NameEntry *entry = OFF2PTR(h, existing);
        rc = entry->type == ENTRY_HASH && entry->data_offset == body ? SHM_OK : SHM_ERR_KEY_EXISTS;
        goto done;
    }
    if (hh_hdr(h, body)->refcount == UINT32_MAX)
    {
        rc = SHM_ERR_OVERFLOW;
        goto done;
    }
    uint64_t name = nameentry_alloc(h, alias->ptr, alias->len, ENTRY_HASH, body);
    if (name == OFFSET_NULL)
    {
        rc = SHM_ERR_NOMEM;
        goto done;
    }
    hh_hdr(h, body)->refcount++;
    HASH_HOOK(HASH_HOOK_ALIAS_RESERVED, h, body);
    BucketEntry *bucket = core_get_bucket(h, alias_index);
    ((NameEntry *)OFF2PTR(h, name))->next_offset = bucket->head_offset;
    bucket->head_offset = name;
    HASH_HOOK(HASH_HOOK_ALIAS_LINKED, h, body);
done:
    if (owned && hh_unlock(h, body) != SHM_OK) rc = SHM_ERR_CORRUPT;
    if (second != first) bucket_unlock(h, second);
    bucket_unlock(h, first);
    return rc == SHM_OK ? reply_ok(h) : reply_error(h, rc, mredis_strerror(rc));
}

/* HALIASES key: the protected input name pins its HASH body without changing
 * refcount or shared layout. Only one additional bucket is held at a time.
 * Lower-numbered buckets use trylock so sorted multi-key locks cannot deadlock.
 * On contention discard the partial snapshot and retry, never return half a list. */
static int halias_region(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    return off != OFFSET_NULL && off >= core_heap_hdr(h)->heap_start &&
           off <= h->size && bytes <= h->size - off;
}

static int halias_entry(MRedisHandle *h, uint64_t off, NameEntry **entry)
{
    if (off % 8 || !halias_region(h, off, sizeof(NameEntry))) return SHM_ERR_CORRUPT;
    NameEntry *ne = OFF2PTR(h, off);
    if (!halias_region(h, ne->key_offset, ne->key_len)) return SHM_ERR_CORRUPT;
    *entry = ne;
    return SHM_OK;
}

static int halias_name_order(const void *left, const void *right)
{
    const s_replyObject *a = *(const s_replyObject *const *)left;
    const s_replyObject *b = *(const s_replyObject *const *)right;
    size_t length = a->len < b->len ? a->len : b->len;
    int result = memcmp(a->ptr, b->ptr, length);
    return result ? result : (a->len > b->len) - (a->len < b->len);
}

s_replyObject *cmd_haliases(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc != 2) return reply_error(h, SHM_ERR_ARGC, "usage: HALIASES key");
    if (!args[1]->len) return reply_error(h, SHM_ERR_INVAL, "key is empty");
    uint32_t buckets = core_mredis_hdr(h)->hash_table_size;
    uint32_t source = mredis_hash(args[1]->ptr, args[1]->len) % buckets;
    for (unsigned attempt = 0; attempt < 3; attempt++)
    {
        READ_SNAPSHOT(snapshot);
        s_replyObject *names = rs_array(&snapshot, 0);
        if (!names) return rs_finish(h, &snapshot, names);
        if (bucket_lock(h, source) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "HALIASES source lock failed");
        int rc = mredis_resync_mapping(h);
        uint64_t body = OFFSET_NULL;
        uint64_t cursor = rc == SHM_OK ? core_get_bucket(h, source)->head_offset : OFFSET_NULL;
        uint64_t walked = 0, limit = h->size / sizeof(NameEntry);
        while (rc == SHM_OK && cursor != OFFSET_NULL)
        {
            NameEntry *entry;
            if (walked++ >= limit || halias_entry(h, cursor, &entry) != SHM_OK)
            {
                rc = SHM_ERR_CORRUPT;
                break;
            }
            if (entry->key_len == args[1]->len && !memcmp(OFF2PTR(h, entry->key_offset), args[1]->ptr, entry->key_len))
            {
                if (entry->type != ENTRY_HASH) rc = SHM_ERR_TYPE;
                else if (entry->data_offset % 8 || !halias_region(h, entry->data_offset, sizeof(HashHeader))) rc = SHM_ERR_CORRUPT;
                else body = entry->data_offset;
                break;
            }
            cursor = entry->next_offset;
        }
        for (uint32_t index = 0; rc == SHM_OK && body != OFFSET_NULL && index < buckets; index++)
        {
            if (index != source)
            {
                if (index < source)
                {
                    int locked = pthread_mutex_trylock(&core_get_bucket(h, index)->mutex);
                    if (locked == EBUSY)
                    {
                        rc = EBUSY;
                        break;
                    }
                    if (locked != 0)
                    {
                        if (locked == EOWNERDEAD) pthread_mutex_unlock(&core_get_bucket(h, index)->mutex);
                        rc = SHM_ERR_CORRUPT;
                        break;
                    }
                }
                else if (bucket_lock(h, index) != SHM_OK)
                {
                    rc = SHM_ERR_CORRUPT;
                    break;
                }
            }
            rc = mredis_resync_mapping(h);
            cursor = rc == SHM_OK ? core_get_bucket(h, index)->head_offset : OFFSET_NULL;
            walked = 0;
            limit = h->size / sizeof(NameEntry);
            while (rc == SHM_OK && cursor != OFFSET_NULL)
            {
                NameEntry *entry;
                if (walked++ >= limit || halias_entry(h, cursor, &entry) != SHM_OK)
                {
                    rc = SHM_ERR_CORRUPT;
                    break;
                }
                if (entry->type == ENTRY_HASH && entry->data_offset == body)
                {
                    s_replyObject *name = rs_string(&snapshot, OFF2PTR(h, entry->key_offset), entry->key_len);
                    if (rs_append(&snapshot, names, name) != SHM_OK)
                    {
                        rc = SHM_ERR_NOMEM;
                        break;
                    }
                }
                cursor = entry->next_offset;
            }
            if (index != source) bucket_unlock(h, index);
        }
        bucket_unlock(h, source);
        if (rc == SHM_OK)
        {
            if (names->elements > 1) qsort(names->element, names->elements, sizeof(*names->element), halias_name_order);
            return rs_finish(h, &snapshot, names);
        }
        if (rc != EBUSY) return reply_error(h, rc, rc == SHM_ERR_TYPE ? "HALIASES requires a HASH key" : "HALIASES cannot read the store");
        if (attempt < 2)
        {
            struct timespec pause = {0, 1000000};
            nanosleep(&pause, NULL);
        }
    }
    return reply_error(h, SHM_ERR, "HALIASES store is busy; retry the command");
}

s_replyObject *cmd_hset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4 || (argc - 2) % 2 != 0) return reply_error(h, SHM_ERR_ARGC, "usage: HSET key field value [field value …]");

    const void *key = args[1]->ptr;
    uint32_t klen = args[1]->len;
    if (klen == 0) return reply_error(h, SHM_ERR_INVAL, "key 비어있음");

    uint64_t hh_off;
    int err = hash_acquire(h, key, klen, 1, &hh_off, args + 2, argc - 2, 2);
    if (err != SHM_OK) return reply_error(h, err, mredis_strerror(err));

    int64_t added = 0;
    for (uint32_t i = 2; i + 1 < argc; i += 2)
    {
        const void *field = args[i]->ptr;
        uint32_t flen = args[i]->len;
        const void *val = args[i + 1]->ptr;
        uint32_t vlen = args[i + 1]->len;
        if (flen == 0) continue;

        uint64_t fe_off = field_find_locked(h, hh_off, field, flen, NULL);

        if (fe_off != OFFSET_NULL)
        {
            FieldEntry *fe = (FieldEntry *)OFF2PTR(h, fe_off);
            if (vlen <= fe->val_len)
            {
                if (vlen > 0) memmove(OFF2PTR(h, fe->val_offset), val, vlen);
                fe->val_len = vlen;
                continue;
            }
            uint64_t old_vo = fe->val_offset;
            uint64_t nvo = heap_alloc(h, vlen);
            if (nvo == OFFSET_NULL)
            {
                hh_unlock(h, hh_off);
                return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
            }
            if (vlen > 0) memcpy(OFF2PTR(h, nvo), val, vlen);
            fe = (FieldEntry *)OFF2PTR(h, fe_off);
            fe->val_offset = nvo;
            fe->val_len = vlen;
            heap_free(h, old_vo);
        }
        else
        {
            uint64_t foff = hash_field_attach(h, field, flen);
            uint64_t voff = heap_alloc(h, vlen > 0 ? vlen : 1);
            uint64_t eoff = heap_alloc(h, sizeof(FieldEntry));
            if (foff == OFFSET_NULL || voff == OFFSET_NULL || eoff == OFFSET_NULL)
            {
                if (foff != OFFSET_NULL) hash_field_detach(h, foff, flen);
                if (voff != OFFSET_NULL) heap_free(h, voff);
                if (eoff != OFFSET_NULL) heap_free(h, eoff);
                hh_unlock(h, hh_off);
                return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
            }
            if (vlen > 0) memcpy(OFF2PTR(h, voff), val, vlen);

            FieldEntry *fe = (FieldEntry *)OFF2PTR(h, eoff);
            fe->field_offset = foff;
            fe->field_len = flen;
            fe->val_offset = voff;
            fe->val_len = vlen;

            HashHeader *hh = hh_hdr(h, hh_off);
            uint64_t *bkts = hh_field_buckets(hh);
            uint32_t bi = mredis_field_hash(field, flen, hh->n_buckets);
            fe->next_offset = bkts[bi];
            bkts[bi] = eoff;
            hh->field_count++;
            added++;
        }
    }
    hh_unlock(h, hh_off);
    return reply_integer(h, added);
}

s_replyObject *cmd_hget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: HGET key field");
    uint64_t hh_off;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &hh_off, args + 2, 1, 1);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    uint64_t fe_off = field_find_locked(h, hh_off, args[2]->ptr, args[2]->len, NULL);
    if (fe_off == OFFSET_NULL)
    {
        hh_unlock(h, hh_off);
        return reply_nil(h);
    }
    FieldEntry *fe = (FieldEntry *)OFF2PTR(h, fe_off);
    const char *vp = fe->val_len > 0 ? (const char *)OFF2PTR(h, fe->val_offset) : "";
    s_replyObject *r = reply_string(h, vp, fe->val_len);
    hh_unlock(h, hh_off);
    return r ? r : reply_error(h, SHM_ERR_NOMEM, "hash reply allocation failed");
}

s_replyObject *cmd_hdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: HDEL key field [field …]");
    uint64_t hh_off;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &hh_off, args + 2, argc - 2, 1);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    int64_t deleted = 0;
    for (uint32_t a = 2; a < argc; a++)
    {
        const void *field = args[a]->ptr;
        uint32_t flen = args[a]->len;
        if (flen == 0) continue;

        HashHeader *hh = hh_hdr(h, hh_off);
        uint64_t *bkts = hh_field_buckets(hh);
        uint32_t bi = mredis_field_hash(field, flen, hh->n_buckets);
        uint64_t prev = OFFSET_NULL, cur = bkts[bi];
        while (cur != OFFSET_NULL)
        {
            FieldEntry *fe = (FieldEntry *)OFF2PTR(h, cur);
            if (fe->field_len == flen &&
                memcmp(OFF2PTR(h, fe->field_offset), field, flen) == 0)
            {
                uint64_t nxt = fe->next_offset;
                uint64_t fo = fe->field_offset;
                uint64_t vo = fe->val_offset;
                if (prev == OFFSET_NULL)
                {
                    hh = hh_hdr(h, hh_off);
                    hh_field_buckets(hh)[bi] = nxt;
                }
                else
                {
                    ((FieldEntry *)OFF2PTR(h, prev))->next_offset = nxt;
                }
                hash_field_detach(h, fo, flen);
                heap_free(h, vo);
                heap_free(h, cur);
                hh = hh_hdr(h, hh_off);
                hh->field_count--;
                deleted++;
                break;
            }
            prev = cur;
            cur = fe->next_offset;
        }
    }
    hh_unlock(h, hh_off);
    return reply_integer(h, deleted);
}

s_replyObject *cmd_hexists(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: HEXISTS key field");
    uint64_t hh_off;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &hh_off, args + 2, 1, 1);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    int exists = (field_find_locked(h, hh_off, args[2]->ptr, args[2]->len, NULL) != OFFSET_NULL) ? 1 : 0;
    hh_unlock(h, hh_off);
    return reply_integer(h, exists);
}

s_replyObject *cmd_hlen(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: HLEN key");
    uint64_t hh_off;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &hh_off, NULL, 0, 0);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    int64_t cnt = (int64_t)hh_hdr(h, hh_off)->field_count;
    hh_unlock(h, hh_off);
    return reply_integer(h, cnt);
}

static s_replyObject *hash_scan(MRedisHandle *h, uint64_t hh_off, int mode, int *error)
{
    HashHeader *hh = hh_hdr(h, hh_off);
    size_t width = mode == 0 ? 2 : 1;
    *error = SHM_ERR_NOMEM;
    if (hh->field_count > SIZE_MAX / sizeof(s_replyObject *) / width)
    {
        *error = SHM_ERR_OVERFLOW;
        return NULL;
    }
    size_t cap = (size_t)hh->field_count * width;
    s_replyObject *arr = reply_array(h, cap);
    if (!arr) return NULL;

    uint32_t n_buckets = hh->n_buckets;
    for (uint32_t i = 0; i < n_buckets; i++)
    {
        hh = hh_hdr(h, hh_off);
        uint64_t cur = hh_field_buckets(hh)[i];
        while (cur != OFFSET_NULL)
        {
            FieldEntry *fe = (FieldEntry *)OFF2PTR(h, cur);
            uint64_t nxt = fe->next_offset;
            if (mode == 0 || mode == 1)
            {
                s_replyObject *fobj = reply_string(h, (const char *)OFF2PTR(h, fe->field_offset), fe->field_len);
                if (!fobj)
                {
                    reply_free(arr);
                    return NULL;
                }
                int rc = HASH_APPEND(arr, fobj);
                if (rc != SHM_OK)
                {
                    reply_free(fobj);
                    reply_free(arr);
                    *error = rc;
                    return NULL;
                }
            }
            if (mode == 0 || mode == 2)
            {
                const char *vp = fe->val_len > 0
                                     ? (const char *)OFF2PTR(h, fe->val_offset)
                                     : "";
                s_replyObject *vobj = reply_string(h, vp, fe->val_len);
                if (!vobj)
                {
                    reply_free(arr);
                    return NULL;
                }
                int rc = HASH_APPEND(arr, vobj);
                if (rc != SHM_OK)
                {
                    reply_free(vobj);
                    reply_free(arr);
                    *error = rc;
                    return NULL;
                }
            }
            cur = nxt;
        }
    }
    return arr;
}

s_replyObject *cmd_hgetall(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: HGETALL key");
    uint64_t hh_off;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &hh_off, NULL, 1, 0);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    s_replyObject *r = hash_scan(h, hh_off, 0, &rc);
    hh_unlock(h, hh_off);
    return r ? r : reply_error(h, rc, mredis_strerror(rc));
}
s_replyObject *cmd_hkeys(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: HKEYS key");
    uint64_t hh_off;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &hh_off, NULL, 1, 0);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    s_replyObject *r = hash_scan(h, hh_off, 1, &rc);
    hh_unlock(h, hh_off);
    return r ? r : reply_error(h, rc, mredis_strerror(rc));
}
s_replyObject *cmd_hvals(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: HVALS key");
    uint64_t hh_off;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &hh_off, NULL, 1, 0);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    s_replyObject *r = hash_scan(h, hh_off, 2, &rc);
    hh_unlock(h, hh_off);
    return r ? r : reply_error(h, rc, mredis_strerror(rc));
}

/* Parse exactly the supplied bytes without overflow or NUL termination assumptions. */
static int parse_hash_integer(const void *data, uint32_t length, int64_t *value)
{
    const unsigned char *text = data;
    if (!length) return SHM_ERR_PARSE;
    uint32_t pos = 0;
    int negative = text[0] == '-';
    if (negative || text[0] == '+') pos++;
    if (pos == length) return SHM_ERR_PARSE;
    uint64_t limit = negative ? (uint64_t)INT64_MAX + 1 : (uint64_t)INT64_MAX;
    uint64_t magnitude = 0;
    for (; pos < length; pos++)
    {
        if (text[pos] < '0' || text[pos] > '9') return SHM_ERR_PARSE;
        unsigned digit = text[pos] - '0';
        if (magnitude > (limit - digit) / 10) return SHM_ERR_OVERFLOW;
        magnitude = magnitude * 10 + digit;
    }
    if (negative && magnitude == (uint64_t)INT64_MAX + 1) *value = INT64_MIN;
    else if (negative) *value = -(int64_t)magnitude;
    else *value = (int64_t)magnitude;
    return SHM_OK;
}

static int hfield_read_int(MRedisHandle *h, uint64_t hh_off, const void *field, uint32_t flen, int64_t *value)
{
    uint64_t fe_off = field_find_locked(h, hh_off, field, flen, NULL);
    if (fe_off == OFFSET_NULL)
    {
        *value = 0;
        return SHM_OK;
    }
    FieldEntry *fe = (FieldEntry *)OFF2PTR(h, fe_off);
    return parse_hash_integer(OFF2PTR(h, fe->val_offset), fe->val_len, value);
}

/* Strict decimal grammar, bounded by the supplied byte length (including NUL). */
static int parse_hash_float(const void *data, uint32_t length, double *value)
{
    const unsigned char *text = data;
    if (!length) return SHM_ERR_PARSE;
    uint32_t pos = 0, digits = 0;
    if (text[pos] == '+' || text[pos] == '-') pos++;
    while (pos < length && text[pos] >= '0' && text[pos] <= '9')
    {
        pos++;
        digits++;
    }
    if (pos < length && text[pos] == '.')
    {
        pos++;
        while (pos < length && text[pos] >= '0' && text[pos] <= '9')
        {
            pos++;
            digits++;
        }
    }
    if (!digits) return SHM_ERR_PARSE;
    if (pos < length && (text[pos] == 'e' || text[pos] == 'E'))
    {
        pos++;
        if (pos < length && (text[pos] == '+' || text[pos] == '-')) pos++;
        uint32_t exponent = pos;
        while (pos < length && text[pos] >= '0' && text[pos] <= '9') pos++;
        if (pos == exponent) return SHM_ERR_PARSE;
    }
    if (pos != length) return SHM_ERR_PARSE;
    if ((uint64_t)length + 1 > SIZE_MAX) return SHM_ERR_OVERFLOW;
    char local[128];
    char *buffer = length < sizeof(local) ? local : malloc((size_t)length + 1);
    if (!buffer) return SHM_ERR_NOMEM;
    memcpy(buffer, text, length);
    buffer[length] = '\0';
    errno = 0;
    char *end;
    double number = strtod(buffer, &end);
    int range_error = errno == ERANGE;
    int complete = end == buffer + length;
    if (buffer != local) free(buffer);
    if (!complete) return SHM_ERR_PARSE;
    if (range_error || !isfinite(number)) return SHM_ERR_OVERFLOW;
    *value = number;
    return SHM_OK;
}

static int hfield_read_float(MRedisHandle *h, uint64_t hh_off,
                             const void *field, uint32_t flen, double *value)
{
    uint64_t fe_off = field_find_locked(h, hh_off, field, flen, NULL);
    if (fe_off == OFFSET_NULL)
    {
        *value = 0.0;
        return SHM_OK;
    }
    FieldEntry *fe = (FieldEntry *)OFF2PTR(h, fe_off);
    return parse_hash_float(OFF2PTR(h, fe->val_offset), fe->val_len, value);
}

static int hfield_write_str(MRedisHandle *h, uint64_t hh_off,
                            const void *field, uint32_t flen,
                            const char *sval, uint32_t slen)
{
    uint64_t fe_off = field_find_locked(h, hh_off, field, flen, NULL);
    if (fe_off != OFFSET_NULL)
    {
        FieldEntry *fe = (FieldEntry *)OFF2PTR(h, fe_off);
        uint64_t old_vo = fe->val_offset;
        uint64_t nvo = heap_alloc(h, slen > 0 ? slen : 1);
        if (nvo == OFFSET_NULL) return SHM_ERR_NOMEM;
        if (slen > 0) memcpy(OFF2PTR(h, nvo), sval, slen);
        fe = (FieldEntry *)OFF2PTR(h, fe_off);
        fe->val_offset = nvo;
        fe->val_len = slen;
        heap_free(h, old_vo);
        return SHM_OK;
    }
    uint64_t foff = hash_field_attach(h, field, flen);
    uint64_t voff = heap_alloc(h, slen > 0 ? slen : 1);
    uint64_t eoff = heap_alloc(h, sizeof(FieldEntry));
    if (foff == OFFSET_NULL || voff == OFFSET_NULL || eoff == OFFSET_NULL)
    {
        if (foff != OFFSET_NULL) hash_field_detach(h, foff, flen);
        if (voff != OFFSET_NULL) heap_free(h, voff);
        if (eoff != OFFSET_NULL) heap_free(h, eoff);
        return SHM_ERR_NOMEM;
    }
    if (slen > 0) memcpy(OFF2PTR(h, voff), sval, slen);

    FieldEntry *fe = (FieldEntry *)OFF2PTR(h, eoff);
    fe->field_offset = foff;
    fe->field_len = flen;
    fe->val_offset = voff;
    fe->val_len = slen;

    HashHeader *hh = hh_hdr(h, hh_off);
    uint64_t *bkts = hh_field_buckets(hh);
    uint32_t bi = mredis_field_hash(field, flen, hh->n_buckets);
    fe->next_offset = bkts[bi];
    bkts[bi] = eoff;
    hh->field_count++;
    return SHM_OK;
}

s_replyObject *cmd_hincrby(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: HINCRBY key field delta");
    if (!args[2]->len) return reply_error(h, SHM_ERR_INVAL, "empty HASH field");
    int64_t delta;
    int parsed = parse_hash_integer(args[3]->ptr, args[3]->len, &delta);
    if (parsed != SHM_OK) return reply_error(h, parsed, "delta is not a valid signed 64-bit integer");

    uint64_t hh_off;
    int err = hash_acquire(h, args[1]->ptr, args[1]->len, 1, &hh_off, args + 2, 1, 1);
    if (err != SHM_OK) return reply_error(h, err, mredis_strerror(err));

    int64_t cur_val;
    parsed = hfield_read_int(h, hh_off, args[2]->ptr, args[2]->len, &cur_val);
    if (parsed != SHM_OK)
    {
        hh_unlock(h, hh_off);
        return reply_error(h, parsed, "HASH value is not a valid signed 64-bit integer");
    }
    if ((delta > 0 && cur_val > INT64_MAX - delta) || (delta < 0 && cur_val < INT64_MIN - delta))
    {
        hh_unlock(h, hh_off);
        return reply_error(h, SHM_ERR_OVERFLOW, "HINCRBY signed integer overflow");
    }
    int64_t new_val = cur_val + delta;
    char sbuf[32];
    int slen = snprintf(sbuf, sizeof(sbuf), "%lld", (long long)new_val);
    int r = hfield_write_str(h, hh_off, args[2]->ptr, args[2]->len, sbuf, (uint32_t)slen);
    hh_unlock(h, hh_off);
    if (r != SHM_OK) return reply_error(h, r, mredis_strerror(r));
    return reply_integer(h, new_val);
}

s_replyObject *cmd_hincrbyfloat(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: HINCRBYFLOAT key field delta");
    if (!args[2]->len) return reply_error(h, SHM_ERR_INVAL, "empty HASH field");
    double delta;
    int parsed = parse_hash_float(args[3]->ptr, args[3]->len, &delta);
    if (parsed != SHM_OK) return reply_error(h, parsed, "delta is not a finite decimal number within range");

    uint64_t hh_off;
    int err = hash_acquire(h, args[1]->ptr, args[1]->len, 1, &hh_off, args + 2, 1, 1);
    if (err != SHM_OK) return reply_error(h, err, mredis_strerror(err));

    double cur_val;
    parsed = hfield_read_float(h, hh_off, args[2]->ptr, args[2]->len, &cur_val);
    if (parsed != SHM_OK)
    {
        hh_unlock(h, hh_off);
        return reply_error(h, parsed, "HASH value is not a finite decimal number within range");
    }
    double new_val = cur_val + delta;
    if (!isfinite(new_val))
    {
        hh_unlock(h, hh_off);
        return reply_error(h, SHM_ERR_OVERFLOW, "HINCRBYFLOAT result is not finite");
    }
    char sbuf[64];
    int slen = snprintf(sbuf, sizeof(sbuf), "%.17g", new_val);
    int r = hfield_write_str(h, hh_off, args[2]->ptr, args[2]->len, sbuf, (uint32_t)slen);
    hh_unlock(h, hh_off);
    if (r != SHM_OK) return reply_error(h, r, mredis_strerror(r));
    return reply_string(h, sbuf, (size_t)slen);
}

int drop_hash(MRedisHandle *h, const void *key, uint32_t klen)
{
    return hash_drop_name(h, key, klen);
}
/* ── HMGET key field [field …] ─────────────────────────────
 * Redis 호환: 키 없거나 field 없으면 해당 자리에 nil.
 */
s_replyObject *cmd_hmget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: HMGET key field [field ...]");
    uint64_t body;
    int rc = hash_acquire(h, args[1]->ptr, args[1]->len, 0, &body, args + 2, argc - 2, 1);
    if (rc != SHM_OK && rc != SHM_ERR_NOT_FOUND) return reply_error(h, rc, mredis_strerror(rc));
    int owned = rc == SHM_OK;
    s_replyObject *array = reply_array(h, argc - 2);
    if (!array) goto memory_error;
    for (uint32_t i = 2; i < argc; i++)
    {
        uint64_t field = owned ? field_find_locked(h, body, args[i]->ptr, args[i]->len, NULL) : OFFSET_NULL;
        s_replyObject *value;
        if (field == OFFSET_NULL) value = reply_nil(h);
        else
        {
            FieldEntry *entry = OFF2PTR(h, field);
            value = reply_string(h, entry->val_len ? OFF2PTR(h, entry->val_offset) : "", entry->val_len);
        }
        if (!value || reply_array_append(array, value) != SHM_OK)
        {
            reply_free(value);
            goto memory_error;
        }
    }
    if (owned) hh_unlock(h, body);
    return array;
memory_error:
    if (owned) hh_unlock(h, body);
    reply_free(array);
    return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
}

/* Offline, retryable conversion. Aliases share FieldEntry objects and therefore
 * are counted once. Already converted fields are skipped on retry. */
int hash_fields_migrate(MRedisHandle *h, uint64_t *converted)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return SHM_ERR_CORRUPT;
    if (!h || !converted) return SHM_ERR_INVAL;
    *converted = 0;
    int rc = hash_field_dict_init(h);
    if (rc != SHM_OK) return rc;
    uint32_t buckets = core_mredis_hdr(h)->hash_table_size;
    for (uint32_t i = 0; i < buckets; i++)
    {
        if (bucket_lock(h, i) != SHM_OK) return SHM_ERR_CORRUPT;
        if (mredis_resync_mapping(h) != SHM_OK)
        {
            bucket_unlock(h, i);
            return SHM_ERR_CORRUPT;
        }
        uint64_t off = core_get_bucket(h, i)->head_offset;
        while (off != OFFSET_NULL)
        {
            NameEntry *ne = OFF2PTR(h, off);
            uint64_t next = ne->next_offset;
            if (ne->type == ENTRY_HASH)
            {
                uint64_t hh_off = ne->data_offset;
                if (mredis_resync_mapping(h) != SHM_OK || hh_lock(h, hh_off, 1) != SHM_OK)
                {
                    bucket_unlock(h, i);
                    return SHM_ERR_CORRUPT;
                }
                uint32_t fields = hh_hdr(h, hh_off)->n_buckets;
                for (uint32_t j = 0; j < fields; j++)
                {
                    uint64_t field_off = hh_field_buckets(hh_hdr(h, hh_off))[j];
                    while (field_off != OFFSET_NULL)
                    {
                        FieldEntry *fe = OFF2PTR(h, field_off);
                        uint64_t old_name = fe->field_offset;
                        uint32_t length = fe->field_len;
                        int shared = hash_field_is_shared(h, old_name, length);
                        if (shared < 0) rc = SHM_ERR_CORRUPT;
                        else if (!shared)
                        {
                            uint64_t name = hash_field_attach(h, OFF2PTR(h, old_name), length);
                            if (name == OFFSET_NULL) rc = SHM_ERR_NOMEM;
                            else
                            {
                                fe = OFF2PTR(h, field_off);
                                fe->field_offset = name;
                                heap_free(h, old_name);
                                (*converted)++;
                            }
                        }
                        if (rc != SHM_OK)
                        {
                            hh_unlock(h, hh_off);
                            bucket_unlock(h, i);
                            return rc;
                        }
                        fe = OFF2PTR(h, field_off);
                        field_off = fe->next_offset;
                    }
                }
                hh_unlock(h, hh_off);
            }
            off = next;
        }
        bucket_unlock(h, i);
    }
    return SHM_OK;
}
