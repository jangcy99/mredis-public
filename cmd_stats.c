#include <math.h>
#include <stdarg.h>
#include <stdio.h>
#include <strings.h>
#include "mredis_core.h"
#include "cmd_stats.h"

/* All shared locks are released before allocating the reply. */
static int option(const string_t *arg, const char *name)
{
    return arg && arg->len == strlen(name) && !strncasecmp(arg->ptr, name, arg->len);
}

static int append(char *buf, size_t capacity, size_t *used, const char *format, ...)
{
    va_list ap;
    va_start(ap, format);
    int n = vsnprintf(buf + *used, capacity - *used, format, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= capacity - *used) return SHM_ERR_OVERFLOW;
    *used += (size_t)n;
    return SHM_OK;
}

s_replyObject *cmd_info(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc > 2) return reply_error(h, SHM_ERR_ARGC, "usage: INFO [ALL|SERVER|MEMORY]");
    int all = argc == 1 || option(args[1], "ALL") || option(args[1], "DEFAULT");
    int server = all || option(args[1], "SERVER");
    int memory = all || option(args[1], "MEMORY");
    if (!server && !memory) return reply_error(h, SHM_ERR_INVAL, "usage: INFO [ALL|SERVER|MEMORY]");
    MRedisMemoryStats s;
    if (mredis_memory_stats(h, &s) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "cannot read heap statistics; retry or check store integrity");
    const char *name = h->name ? h->name : "";
    size_t name_len = strlen(name);
    if (name_len > SIZE_MAX - 4096) return reply_error(h, SHM_ERR_OVERFLOW, "database name too long");
    size_t capacity = name_len + 4096;
    char *buf = malloc(capacity);
    if (!buf) return reply_error(h, SHM_ERR_NOMEM, "out of memory");
    size_t used = 0;
    int rc = SHM_OK;
    if (server) rc = append(buf, capacity, &used,
        "# Server\r\nmredis_version:%u\r\ndb_file:%s\r\ndb_backend:%s\r\nhash_table_size:%u\r\ngrow_threshold_pct:%u\r\ngrow_step_pct:%u\r\n",
        s.version, name, h->backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM", s.buckets, s.grow_threshold_pct, s.grow_step_pct);
    if (memory && rc == SHM_OK) rc = append(buf, capacity, &used,
        "%s# Memory\r\nmredis_size:%llu\r\nheap_size:%llu\r\nused_bytes:%llu\r\nfree_bytes:%llu\r\n"
        "used_memory_pct:%.6f\r\nfree_memory_pct:%.6f\r\nmetadata_bytes:%llu\r\n"
        "total_alloc:%llu\r\ntotal_free:%llu\r\nalloc_count:%llu\r\nfree_count:%llu\r\n"
        "free_blocks:%llu\r\nfree_payload_bytes:%llu\r\nlargest_free_block:%llu\r\nfragmentation_pct:%.6f\r\n",
        server ? "\r\n" : "", (unsigned long long)s.store_size, (unsigned long long)s.heap_size,
        (unsigned long long)s.used_bytes, (unsigned long long)(s.heap_size - s.used_bytes),
        s.heap_size ? 100.0 * s.used_bytes / s.heap_size : 0.0,
        s.heap_size ? 100.0 * (s.heap_size - s.used_bytes) / s.heap_size : 0.0,
        (unsigned long long)(s.store_size - s.heap_size),
        (unsigned long long)s.total_alloc, (unsigned long long)s.total_free,
        (unsigned long long)s.total_alloc, (unsigned long long)s.total_free,
        (unsigned long long)s.free_blocks, (unsigned long long)s.free_payload_bytes,
        (unsigned long long)s.largest_free_block,
        s.free_payload_bytes ? 100.0 * (1.0 - (double)s.largest_free_block / s.free_payload_bytes) : 0.0);
    s_replyObject *reply = rc == SHM_OK ? reply_string(h, buf, used) : reply_error(h, rc, "statistics output overflow");
    free(buf);
    return reply;
}

s_replyObject *cmd_buckets(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc > 2) return reply_error(h, SHM_ERR_ARGC, "usage: BUCKETS [SUMMARY|HISTOGRAM]");
    int histogram = argc == 1 || option(args[1], "HISTOGRAM");
    if (!histogram && !option(args[1], "SUMMARY")) return reply_error(h, SHM_ERR_INVAL, "usage: BUCKETS [SUMMARY|HISTOGRAM]");
    uint32_t buckets = core_mredis_hdr(h)->hash_table_size;
    uint64_t bins[65] = {0};
    uint64_t entries = 0, occupied = 0, maximum = 0;
    uint32_t max_index = 0;
    long double mean = 0, m2 = 0;
    for (uint32_t i = 0; i < buckets; i++)
    {
        if (bucket_lock(h, i) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "bucket lock failed");
        /* A writer may have grown the file before releasing this bucket. */
        int rc = mredis_resync_mapping(h);
        uint64_t count = 0;
        uint64_t off = core_get_bucket(h, i)->head_offset;
        uint64_t limit = h->size / sizeof(NameEntry);
        while (rc == SHM_OK && off != OFFSET_NULL)
        {
            if (++count > limit || off % 8 || off < core_heap_hdr(h)->heap_start || off > h->size || h->size - off < sizeof(NameEntry))
            {
                rc = SHM_ERR_CORRUPT;
                break;
            }
            off = ((NameEntry *)OFF2PTR(h, off))->next_offset;
        }
        bucket_unlock(h, i);
        if (rc != SHM_OK) return reply_error(h, rc, "cannot scan bucket chain; check store integrity");
        if (UINT64_MAX - entries < count) return reply_error(h, SHM_ERR_OVERFLOW, "entry count overflow");
        entries += count;
        if (count) occupied++;
        if (count > maximum)
        {
            maximum = count;
            max_index = i;
        }
        unsigned bin = 0;
        for (uint64_t n = count; n; n >>= 1) bin++;
        bins[bin]++;
        long double delta = (long double)count - mean;
        mean += delta / ((uint64_t)i + 1);
        m2 += delta * ((long double)count - mean);
    }
    long double variance = buckets ? m2 / buckets : 0;
    double deviation = sqrt((double)(variance > 0 ? variance : 0));
    char buf[16384];
    size_t used = 0;
    int rc = append(buf, sizeof(buf), &used,
        "# Buckets\r\nsnapshot:per_bucket\r\nscope:all_name_entries\r\n"
        "bucket_count:%u\r\nentry_count:%llu\r\nempty_buckets:%llu\r\noccupied_buckets:%llu\r\n"
        "occupied_pct:%.6f\r\nmax_chain_length:%llu\r\nmax_bucket_index:%u\r\n"
        "avg_chain_length:%.6Lf\r\navg_nonempty_chain_length:%.6f\r\n"
        "collision_entries:%llu\r\ncollision_pct:%.6f\r\nstddev_chain_length:%.6f\r\n"
        "coefficient_of_variation:%.6f\r\nvariance_to_mean:%.6Lf\r\nmax_to_mean_ratio:%.6Lf\r\n",
        buckets, (unsigned long long)entries, (unsigned long long)(buckets - occupied),
        (unsigned long long)occupied, buckets ? 100.0 * occupied / buckets : 0.0,
        (unsigned long long)maximum, max_index, mean, occupied ? (double)entries / occupied : 0.0,
        (unsigned long long)(entries - occupied), entries ? 100.0 * (entries - occupied) / entries : 0.0,
        deviation, mean ? deviation / (double)mean : 0.0,
        mean ? variance / mean : 0.0L, mean ? maximum / mean : 0.0L);
    if (histogram && rc == SHM_OK) rc = append(buf, sizeof(buf), &used, "\r\n# Histogram (chain_length:bucket_count)\r\nchain_0:%llu\r\n", (unsigned long long)bins[0]);
    if (histogram) for (unsigned i = 1; i < 65 && rc == SHM_OK; i++)
    {
        uint64_t low = UINT64_C(1) << (i - 1);
        uint64_t high = i == 64 ? UINT64_MAX : (UINT64_C(1) << i) - 1;
        if (i > 1 && low > maximum) break;
        rc = append(buf, sizeof(buf), &used, "chain_%llu_%llu:%llu\r\n", (unsigned long long)low, (unsigned long long)high, (unsigned long long)bins[i]);
    }
    return rc == SHM_OK ? reply_string(h, buf, used) : reply_error(h, rc, "statistics output overflow");
}
