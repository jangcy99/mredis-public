#include <errno.h>
#include "hash_field_dict.h"

static HashFieldDictionary *dictionary(MRedisHandle *h)
{
    MRedisHeader *header = core_mredis_hdr(h);
    if (header->version < MREDIS_FORMAT_VERSION || !header->pad) return NULL;
    return OFF2PTR(h, header->pad);
}

static int lock_dictionary(MRedisHandle *h)
{
    HashFieldDictionary *dict = dictionary(h);
    if (!dict) return SHM_ERR_INVAL;
    uint64_t off = core_mredis_hdr(h)->pad;
    if (off % _Alignof(HashFieldDictionary) || !mredis_data_range_valid(h, off, sizeof(*dict))) return mredis_lock_failure();
    int rc = pthread_mutex_lock(&dict->mutex);
    /* An interrupted attach/detach cannot be repaired by a count alone. */
    if (rc)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&dict->mutex);
        return mredis_lock_failure();
    }
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&dict->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static void unlock_dictionary(MRedisHandle *h)
{
    pthread_mutex_unlock(&dictionary(h)->mutex);
}

int hash_field_dict_init(MRedisHandle *h)
{
    if (dictionary(h)) return SHM_OK;
    uint64_t offset = heap_alloc(h, sizeof(HashFieldDictionary));
    if (offset == OFFSET_NULL) return SHM_ERR_NOMEM;
    if (offset > UINT32_MAX)
    {
        heap_free(h, offset);
        return SHM_ERR_OVERFLOW;
    }
    HashFieldDictionary *dict = OFF2PTR(h, offset);
    memset(dict, 0, sizeof(*dict));
    pthread_mutexattr_t attr;
    int rc = pthread_mutexattr_init(&attr);
    if (rc)
    {
        heap_free(h, offset);
        return SHM_ERR;
    }
    rc = pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    if (!rc) rc = pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);
    if (!rc) rc = pthread_mutex_init(&dict->mutex, &attr);
    pthread_mutexattr_destroy(&attr);
    if (rc)
    {
        heap_free(h, offset);
        return SHM_ERR;
    }
    for (uint32_t i = 0; i < HASH_FIELD_DICT_BUCKETS; i++)
        dict->buckets[i] = OFFSET_NULL;
    core_mredis_hdr(h)->pad = (uint32_t)offset;
    core_mredis_hdr(h)->version = MREDIS_FORMAT_VERSION;
    return SHM_OK;
}

static int dict_chain_valid(MRedisHandle *h, uint32_t bucket)
{
    HashFieldDictionary *dict = dictionary(h);
    MRedisChainGuard guard = {0};
    uint64_t count = 0;
    for (uint64_t off = dict->buckets[bucket]; off != OFFSET_NULL; )
    {
        if (++count > dict->count || !mredis_chain_step(&guard, off) || off % _Alignof(HashFieldName) ||
            !mredis_data_range_valid(h, off, sizeof(HashFieldName))) return 0;
        HashFieldName *node = OFF2PTR(h, off);
        if (!node->attach_count || !node->name_len || !mredis_data_range_valid(h, node->name_offset, node->name_len)) return 0;
        off = node->next_offset;
    }
    return 1;
}

uint64_t hash_field_attach(MRedisHandle *h, const void *name, uint32_t length)
{
    if (!length) return OFFSET_NULL;
    if (!dictionary(h))
    {
        uint64_t offset = heap_alloc(h, length);
        if (offset != OFFSET_NULL) memcpy(OFF2PTR(h, offset), name, length);
        return offset;
    }
    if (lock_dictionary(h) != SHM_OK) return OFFSET_NULL;
    uint32_t bucket = mredis_field_hash(name, length, HASH_FIELD_DICT_BUCKETS);
    if (!dict_chain_valid(h, bucket))
    {
        unlock_dictionary(h);
        mredis_lock_failure();
        return OFFSET_NULL;
    }
    uint64_t current = dictionary(h)->buckets[bucket];
    while (current != OFFSET_NULL)
    {
        HashFieldName *entry = OFF2PTR(h, current);
        if (entry->name_len == length && !memcmp(OFF2PTR(h, entry->name_offset), name, length))
        {
            if (entry->attach_count == UINT64_MAX)
            {
                unlock_dictionary(h);
                return OFFSET_NULL;
            }
            entry->attach_count++;
            uint64_t offset = entry->name_offset;
            unlock_dictionary(h);
            return offset;
        }
        current = entry->next_offset;
    }
    uint64_t name_offset = heap_alloc(h, length);
    uint64_t node_offset = name_offset == OFFSET_NULL ? OFFSET_NULL : heap_alloc(h, sizeof(HashFieldName));
    if (node_offset == OFFSET_NULL)
    {
        if (name_offset != OFFSET_NULL) heap_free(h, name_offset);
        unlock_dictionary(h);
        return OFFSET_NULL;
    }
    memcpy(OFF2PTR(h, name_offset), name, length);
    HashFieldName *entry = OFF2PTR(h, node_offset);
    entry->name_offset = name_offset;
    entry->name_len = length;
    entry->attach_count = 1;
    entry->reserved = 0;
    entry->next_offset = dictionary(h)->buckets[bucket];
    dictionary(h)->buckets[bucket] = node_offset;
    dictionary(h)->count++;
    unlock_dictionary(h);
    return name_offset;
}

void hash_field_detach(MRedisHandle *h, uint64_t offset, uint32_t length)
{
    if (!dictionary(h))
    {
        heap_free(h, offset);
        return;
    }
    if (lock_dictionary(h) != SHM_OK) return;
    if (!length || !mredis_data_range_valid(h, offset, length))
    {
        unlock_dictionary(h);
        mredis_lock_failure();
        return;
    }
    uint32_t bucket = mredis_field_hash(OFF2PTR(h, offset), length, HASH_FIELD_DICT_BUCKETS);
    if (!dict_chain_valid(h, bucket))
    {
        unlock_dictionary(h);
        mredis_lock_failure();
        return;
    }
    uint64_t previous = OFFSET_NULL;
    uint64_t current = dictionary(h)->buckets[bucket];
    while (current != OFFSET_NULL)
    {
        HashFieldName *entry = OFF2PTR(h, current);
        if (entry->name_offset == offset && entry->name_len == length)
        {
            if (--entry->attach_count == 0)
            {
                uint64_t next = entry->next_offset;
                if (previous == OFFSET_NULL) dictionary(h)->buckets[bucket] = next;
                else
                    ((HashFieldName *)OFF2PTR(h, previous))->next_offset = next;
                dictionary(h)->count--;
                heap_free(h, offset);
                heap_free(h, current);
            }
            unlock_dictionary(h);
            return;
        }
        previous = current;
        current = entry->next_offset;
    }
    /* A v6 private field in an interrupted/retryable offline migration. */
    heap_free(h, offset);
    unlock_dictionary(h);
}

uint64_t hash_field_attach_count(MRedisHandle *h, const void *name, uint32_t length)
{
    if (lock_dictionary(h) != SHM_OK) return 0;
    uint32_t bucket = mredis_field_hash(name, length, HASH_FIELD_DICT_BUCKETS);
    if (!dict_chain_valid(h, bucket))
    {
        unlock_dictionary(h);
        mredis_lock_failure();
        return 0;
    }
    uint64_t count = 0;
    for (uint64_t off = dictionary(h)->buckets[bucket]; off != OFFSET_NULL; )
    {
        HashFieldName *entry = OFF2PTR(h, off);
        if (entry->name_len == length && !memcmp(OFF2PTR(h, entry->name_offset), name, length))
        {
            count = entry->attach_count;
            break;
        }
        off = entry->next_offset;
    }
    unlock_dictionary(h);
    return count;
}

uint64_t hash_field_dictionary_count(MRedisHandle *h)
{
    if (lock_dictionary(h) != SHM_OK) return 0;
    uint64_t count = dictionary(h)->count;
    unlock_dictionary(h);
    return count;
}

int hash_field_is_shared(MRedisHandle *h, uint64_t offset, uint32_t length)
{
    int rc = lock_dictionary(h);
    if (rc != SHM_OK) return dictionary(h) ? -1 : 0;
    if (!length || !mredis_data_range_valid(h, offset, length))
    {
        unlock_dictionary(h);
        return -1;
    }
    uint32_t bucket = mredis_field_hash(OFF2PTR(h, offset), length, HASH_FIELD_DICT_BUCKETS);
    if (!dict_chain_valid(h, bucket))
    {
        unlock_dictionary(h);
        mredis_lock_failure();
        return -1;
    }
    int found = 0;
    for (uint64_t off = dictionary(h)->buckets[bucket]; off != OFFSET_NULL; )
    {
        HashFieldName *entry = OFF2PTR(h, off);
        if (entry->name_offset == offset && entry->name_len == length)
        {
            found = 1;
            break;
        }
        off = entry->next_offset;
    }
    unlock_dictionary(h);
    return found;
}
