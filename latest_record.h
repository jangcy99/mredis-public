#ifndef MREDIS_LATEST_RECORD_H
#define MREDIS_LATEST_RECORD_H
#include "mredis_types.h"
#include <stdatomic.h>

/* One store/UID/channel record, allocated only inside the command store. */
typedef struct
{
    uint64_t magic, payload_offset, generation;
    uint32_t key_length, length, capacity;
    int32_t latest, fixed;
    atomic_int valid;
    unsigned char key[256];
} LatestRecord;
#define LATEST_CHANNELS 4096u
#define LATEST_PAYLOAD (1u << 20)
typedef struct
{
    int latest;
    int64_t record_length;
    uint64_t generation;
    uint32_t length, capacity, key_length;
} LatestInfo;
typedef struct
{
    int latest, length_set;
    uint32_t record_length;
    string_t *key, *payload;
} LatestOptions;
int latest_options(string_t **, uint32_t, int, LatestOptions *);
int latest_config(MRedisHandle *, const void *, uint32_t, const LatestOptions *, LatestInfo *);
int latest_write(MRedisHandle *, const void *, uint32_t, const LatestOptions *, LatestInfo *);
int latest_read(MRedisHandle *, const void *, uint32_t, LatestInfo *, unsigned char **, unsigned char **);
int latest_info(MRedisHandle *, const void *, uint32_t, LatestInfo *);
/* Compatibility no-op: records belong to the caller's store. */
void latest_close(void);
#endif
