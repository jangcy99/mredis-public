#ifndef HASH_FIELD_DICT_H
#define HASH_FIELD_DICT_H
#include "mredis_core.h"

#define HASH_FIELD_DICT_BUCKETS 256U
#define MREDIS_FORMAT_VERSION 7U

typedef struct
{
    pthread_mutex_t mutex;
    uint64_t count;
    uint64_t buckets[HASH_FIELD_DICT_BUCKETS];
} HashFieldDictionary;

typedef struct
{
    uint64_t next_offset;
    uint64_t name_offset;
    uint64_t attach_count;
    uint32_t name_len;
    uint32_t reserved;
} HashFieldName;

/* Header.pad stores the dictionary root offset, which must fit in 32 bits.
 * Names and nodes use full 64-bit heap offsets. v6 fields remain private. */
int hash_field_dict_init(MRedisHandle *h);
uint64_t hash_field_attach(MRedisHandle *h, const void *name, uint32_t length);
void hash_field_detach(MRedisHandle *h, uint64_t offset, uint32_t length);
uint64_t hash_field_attach_count(MRedisHandle *h, const void *name, uint32_t length);
uint64_t hash_field_dictionary_count(MRedisHandle *h);
int hash_field_is_shared(MRedisHandle *h, uint64_t offset, uint32_t length);
int hash_fields_migrate(MRedisHandle *h, uint64_t *converted);
#endif
