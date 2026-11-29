#include "journal.h"
#include "latest_record.h"
#include "pubsub_bus.h"
#include <stdatomic.h>
#include <strings.h>

#define RECORD_MAGIC UINT64_C(0x4d524c4154455302)
#define LATEST_MAX_CAPACITY ((LATEST_PAYLOAD + 4095u) & ~4095u)

void latest_close(void) {}

static inline int latest_mapped(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    return off != OFFSET_NULL && mredis_data_range_valid(h, off, bytes);
}

static LatestRecord *record_at(MRedisHandle *h, uint64_t entry)
{
    if (entry == OFFSET_NULL || !latest_mapped(h, entry, sizeof(NameEntry))) return NULL;
    uint64_t off = ((NameEntry *)OFF2PTR(h, entry))->data_offset;
    uint64_t start = core_heap_hdr(h)->heap_start;
    if (off == OFFSET_NULL || (off % 8) != 0 || off < start || !latest_mapped(h, off, sizeof(LatestRecord))) return NULL;
    LatestRecord *record = OFF2PTR(h, off);
    if (record->magic != RECORD_MAGIC) return NULL;
    if (record->key_length > sizeof(record->key)) return NULL;
    if (record->fixed > (int32_t)LATEST_PAYLOAD) return NULL;
    if (record->capacity > LATEST_MAX_CAPACITY) return NULL;
    if (record->length > record->capacity || record->length > LATEST_PAYLOAD) return NULL;
    if (record->capacity > 0 && !latest_mapped(h, record->payload_offset, record->capacity)) return NULL;
    if (record->length > 0 && !latest_mapped(h, record->payload_offset, record->length)) return NULL;
    return record;
}

static int word(const string_t *arg, const char *value)
{
    return arg && arg->len == strlen(value) && !strncasecmp(arg->ptr, value, arg->len);
}
static int length_value(const string_t *arg, uint32_t *out)
{
    uint64_t value = 0;
    if (!arg->len) return -1;
    for (uint32_t i = 0; i < arg->len; i++)
    {
        unsigned char digit = (unsigned char)arg->ptr[i];
        if (digit < '0' || digit > '9') return -1;
        value = value * 10 + digit - '0';
        if (value > LATEST_PAYLOAD) return -1;
    }
    *out = (uint32_t)value;
    return 0;
}
int latest_options(string_t **args, uint32_t argc, int publishing, LatestOptions *out)
{
    memset(out, 0, sizeof(*out));
    if (argc < (publishing ? 3u : 2u) || !args[1]->len || args[1]->len > 256) return -1;
    uint32_t end = publishing ? argc - 1 : argc, start = 2;
    if (publishing) out->payload = args[argc - 1];
    /* Preserve the old channel/key/payload form except reserved option words. */
    if (publishing && argc == 4 && !word(args[2], "LATEST") && !word(args[2], "FIFO") && !word(args[2], "PAYLOAD") && !word(args[2], "RECORDLEN") && !word(args[2], "KEY"))
    {
        out->key = args[2];
        start = end;
    }
    int mode_set = 0;
    for (uint32_t i = start; i < end; i++)
    {
        if (word(args[i], "LATEST") || word(args[i], "FIFO"))
        {
            if (mode_set) return -1;
            mode_set = 1;
            out->latest = word(args[i], "LATEST");
        }
        else if (word(args[i], "RECORDLEN"))
        {
            if (out->length_set || ++i >= end || length_value(args[i], &out->record_length)) return -1;
            out->length_set = 1;
        }
        else if (publishing && word(args[i], "KEY"))
        {
            if (out->key || ++i >= end) return -1;
            out->key = args[i];
        }
        else if (!publishing || !word(args[i], "PAYLOAD") || i + 1 != end) return -1;
    }
    if (out->key && (!out->key->len || out->key->len > 256)) return -1;
    if (publishing && out->payload->len > LATEST_PAYLOAD) return -1;
    return 0;
}
static void info(const LatestRecord *record, LatestInfo *out)
{
    memset(out, 0, sizeof(*out));
    out->record_length = -1;
    if (!record) return;
    int valid = atomic_load(&record->valid);
    out->latest = record->latest;
    out->record_length = record->fixed;
    out->generation = valid ? record->generation : 0;
    out->length = valid ? record->length : 0;
    out->key_length = valid ? record->key_length : 0;
    out->capacity = record->capacity;
}

/* Bucket protects record/configuration and payload for the entire operation. */
static int locate(MRedisHandle *h, const void *channel, uint32_t length, uint32_t *bucket, uint64_t *entry)
{
    char name[384];
    int prefix = mredis_pubsub_channel(name, sizeof name, "record");
    if (!h || !channel || !length || length > 256 || prefix < 0) return -1;
    memcpy(name + prefix, channel, length);
    uint32_t size = (uint32_t)prefix + length;
    if (mredis_resync_mapping(h)) return -1;
    *bucket = (uint32_t)(mredis_hash(name, size) % core_mredis_hdr(h)->hash_table_size);
    if (bucket_lock_find(h, *bucket, name, size, ENTRY_PUBSUBX_RECORD, NULL, entry) != SHM_OK) return -1;
    return prefix;
}

static int configure(MRedisHandle *h, const void *channel, uint32_t length, const LatestOptions *options, int writing, LatestInfo *out)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return -1;
    if (!options || (options->length_set && options->record_length > LATEST_PAYLOAD)) return -1;
    if (writing && (!options->payload || options->payload->len > LATEST_PAYLOAD)) return -1;
    if (options->key && options->key->len > 256u) return -1;
    uint32_t bucket;
    uint64_t entry;
    int prefix = locate(h, channel, length, &bucket, &entry);
    if (prefix < 0) return -1;
    LatestRecord *record = NULL;
    if (entry != OFFSET_NULL)
    {
        record = record_at(h, entry);
        if (!record)
        {
            mredis_lock_failure();
            goto error;
        }
    }
    int valid = record ? atomic_load(&record->valid) : 0;
    int fixed = record ? record->fixed : -1;
    if (options->length_set)
    {
        if ((fixed >= 0 && fixed != (int)options->record_length) || (record && valid && record->length != options->record_length)) goto error;
        fixed = (int)options->record_length;
    }
    if (writing && fixed >= 0 && options->payload->len != (uint32_t)fixed) goto error;
    int latest = options->latest || (record && record->latest);
    if (record && writing && latest && record->generation == INT64_MAX) goto error;
    uint32_t need = latest ? (fixed >= 0 ? (uint32_t)fixed : writing ? options->payload->len : 0) : 0;
    uint32_t capacity = record ? record->capacity : 0;
    uint64_t replacement = OFFSET_NULL;
    if (need > capacity)
    {
        capacity = (need + 4095u) & ~4095u;
        replacement = heap_alloc(h, capacity);
        if (replacement == OFFSET_NULL) goto error;
        if (record && valid && record->length) memcpy(OFF2PTR(h, replacement), OFF2PTR(h, record->payload_offset), record->length);
    }
    if (!record && (latest || options->length_set))
    {
        uint64_t off = heap_alloc(h, sizeof(LatestRecord));
        if (off == OFFSET_NULL)
        {
            if (replacement != OFFSET_NULL) heap_free(h, replacement);
            goto error;
        }
        char name[384];
        mredis_pubsub_channel(name, sizeof name, "record");
        memcpy(name + prefix, channel, length);
        uint64_t ne = nameentry_alloc(h, name, (uint32_t)prefix + length, ENTRY_PUBSUBX_RECORD, off);
        if (ne == OFFSET_NULL)
        {
            heap_free(h, off);
            if (replacement != OFFSET_NULL) heap_free(h, replacement);
            goto error;
        }
        record = OFF2PTR(h, off);
        memset(record, 0, sizeof(*record));
        record->magic = RECORD_MAGIC;
        record->payload_offset = OFFSET_NULL;
        NameEntry *created = OFF2PTR(h, ne);
        BucketEntry *b = core_get_bucket(h, bucket);
        created->next_offset = b->head_offset;
        b->head_offset = ne;
    }
    if (record)
    {
        if (replacement != OFFSET_NULL)
        {
            uint64_t old = record->payload_offset;
            record->payload_offset = replacement;
            if (old != OFFSET_NULL) heap_free(h, old);
        }
        record->fixed = fixed;
        record->latest = latest;
        record->capacity = capacity;
        if (writing && latest)
        {
            atomic_store(&record->valid, 0);
            if (options->payload->len) memcpy(OFF2PTR(h, record->payload_offset), options->payload->ptr, options->payload->len);
            record->length = options->payload->len;
            record->key_length = options->key ? options->key->len : 0;
            if (options->key && options->key->len) memcpy(record->key, options->key->ptr, options->key->len);
            record->generation++;
            atomic_store(&record->valid, 1);
        }
    }
    info(record, out);
    bucket_unlock(h, bucket);
    return 0;
error:
    bucket_unlock(h, bucket);
    return -1;
}
int latest_config(MRedisHandle *h, const void *channel, uint32_t length, const LatestOptions *options, LatestInfo *out)
{
    return configure(h, channel, length, options, 0, out);
}
int latest_write(MRedisHandle *h, const void *channel, uint32_t length, const LatestOptions *options, LatestInfo *out)
{
    return configure(h, channel, length, options, 1, out);
}
int latest_read(MRedisHandle *h, const void *channel, uint32_t length, LatestInfo *out, unsigned char **key, unsigned char **payload)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return -1;
    if (key) *key = NULL;
    if (payload) *payload = NULL;
    uint32_t bucket;
    uint64_t entry;
    if (locate(h, channel, length, &bucket, &entry) < 0) return -1;
    LatestRecord *record = NULL;
    if (entry != OFFSET_NULL)
    {
        record = record_at(h, entry);
        if (!record)
        {
            mredis_lock_failure();
            bucket_unlock(h, bucket);
            return -1;
        }
    }
    info(record, out);
    if (record && atomic_load(&record->valid) && key && payload)
    {
        *key = malloc((size_t)record->key_length + record->length + 1);
        if (!*key)
        {
            bucket_unlock(h, bucket);
            return -1;
        }
        *payload = *key + record->key_length;
        if (record->key_length) memcpy(*key, record->key, record->key_length);
        if (record->length) memcpy(*payload, OFF2PTR(h, record->payload_offset), record->length);
    }
    bucket_unlock(h, bucket);
    return 0;
}
int latest_info(MRedisHandle *h, const void *channel, uint32_t length, LatestInfo *out)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return -1;
    return latest_read(h, channel, length, out, NULL, NULL);
}
