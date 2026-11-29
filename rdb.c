/*
 * rdb.c RDB Snapshot 저장
 *
 * tmp 파일 + fdatasync + rename 으로 기존 스냅샷을 보존한다.
 * 잠금/직렬화 실패는 저장 전체 실패로 처리한다. key_count 는 실제 기록 수다.
 * CRC 를 먼저 검증한 뒤 복원하며, 명령 실패는 오류로 반환한다.
 * BGSAVE 는 공유 매핑을 순회한다 (fork 로 시점 스냅샷이 생기지는 않는다).
 *
 * on-disk 직렬화 레이아웃
 * ------------------------------------------------------------
 * [RdbFileHeader 36B]
 * 반복 레코드:
 *   [uint8_t  type      ]
 *   [uint32_t klen      ]
 *   [char     key[klen] ]
 *   payload:
 *     KV  : [uint32_t vlen][char val[vlen]]
 *     ZSET: [uint64_t cnt] [cnt 회 (double score, uint32_t mlen, char m[mlen])]
 *     HASH: [uint64_t cnt] [cnt 회 (uint32_t flen, char f[flen],
 *                                   uint32_t vlen, char v[vlen])]
 * [uint8_t ENTRY_EOF]
 * [uint32_t crc32]  EOF 바이트까지 전체 CRC
 */

#include "journal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdatomic.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <time.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <pthread.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "container_lock_hooks.h"
#include "cmd_kv.h"
#include "cmd_zset.h"
#include "cmd_hash.h"
#include "cmd_bset.h"
#include "cmd_cset.h"
#include "cmd_set.h"
#include "cmd_bhset.h"
#include "cmd_zhset.h"
#include "cmd_chset.h"
#include "cmd_lset.h"
#include "cmd_lhset.h"
#include "cmd_mlhset.h"
#include "field_schema.h"
#include "skiplist.h"
#include "cmd_dispatch.h"
#include "rdb.h"

static _Atomic uint64_t g_rdb_tmp_seq;

/* ============================================================
 * 1. CRC-32 (IEEE 802.3)
 * ============================================================ */
static const uint32_t crc32_table[256] = {
    0x00000000, 0x77073096, 0xEE0E612C, 0x990951BA, 0x076DC419, 0x706AF48F,
    0xE963A535, 0x9E6495A3, 0x0EDB8832, 0x79DCB8A4, 0xE0D5E91B, 0x97D2D988,
    0x09B64C2B, 0x7EB17CBF, 0xE7B82D09, 0x90BF1D3D, 0x1DB71064, 0x6AB020F2,
    0xF3B97148, 0x84BE41DE, 0x1ADAD47D, 0x6DDDE4EB, 0xF4D4B551, 0x83D385C7,
    0x136C9856, 0x646BA8C0, 0xFD62F97A, 0x8A65C9EC, 0x14015C4F, 0x63066CD9,
    0xFA0F3D63, 0x8D080DF5, 0x3B6E20C8, 0x4C69105E, 0xD56041E4, 0xA2677172,
    0x3C03E4D1, 0x4B04D447, 0xD20D85FD, 0xA50AB56B, 0x35B5A8FA, 0x42B2986C,
    0xDBBBC9D6, 0xACBCF940, 0x32D86CE3, 0x45DF5C75, 0xDCD60DCF, 0xABD13D59,
    0x26D930AC, 0x51DE003A, 0xC8D75180, 0xBFD06116, 0x21B4F4B5, 0x56B3C423,
    0xCFBA9599, 0xB8BDA50F, 0x2802B89E, 0x5F058808, 0xC60CD9B2, 0xB10BE924,
    0x2F6F7C87, 0x58684C11, 0xC1611DAB, 0xB6662D3D, 0x76DC4190, 0x01DB7106,
    0x98D220BC, 0xEFD5102A, 0x71B18589, 0x06B6B51F, 0x9FBFE4A5, 0xE8B8D433,
    0x7807C9A2, 0x0F00F934, 0x9609A88E, 0xE10E9818, 0x7F6A0DBB, 0x086D3D2D,
    0x91646C97, 0xE6635C01, 0x6B6B51F4, 0x1C6C6162, 0x856530D8, 0xF262004E,
    0x6C0695ED, 0x1B01A57B, 0x8208F4C1, 0xF50FC457, 0x65B0D9C6, 0x12B7E950,
    0x8BBEB8EA, 0xFCB9887C, 0x62DD1D7F, 0x15DA2D49, 0x8CD37CF3, 0xFBD44C65,
    0x4DB26158, 0x3AB551CE, 0xA3BC0074, 0xD4BB30E2, 0x4ADFA541, 0x3DD895D7,
    0xA4D1C46D, 0xD3D6F4FB, 0x4369E96A, 0x346ED9FC, 0xAD678846, 0xDA60B8D0,
    0x44042D73, 0x33031DE5, 0xAA0A4C5F, 0xDD0D7CC9, 0x5005713C, 0x270241AA,
    0xBE0B1010, 0xC90C2086, 0x5768B525, 0x206F85B3, 0xB966D409, 0xCE61E49F,
    0x5EDEF90E, 0x29D9C998, 0xB0D09822, 0xC7D7A8B4, 0x59B33D17, 0x2EB40D81,
    0xB7BD5C3B, 0xC0BA6CAD, 0xEDB88320, 0x9ABFB3B6, 0x03B6E20C, 0x74B1D29A,
    0xEAD54739, 0x9DD277AF, 0x04DB2615, 0x73DC1683, 0xE3630B12, 0x94643B84,
    0x0D6D6A3E, 0x7A6A5AA8, 0xE40ECF0B, 0x9309FF9D, 0x0A00AE27, 0x7D079EB1,
    0xF00F9344, 0x8708A3D2, 0x1E01F268, 0x6906C2FE, 0xF762575D, 0x806567CB,
    0x196C3671, 0x6E6B06E7, 0xFED41B76, 0x89D32BE0, 0x10DA7A5A, 0x67DD4ACC,
    0xF9B9DF6F, 0x8EBEEFF9, 0x17B7BE43, 0x60B08ED5, 0xD6D6A3E8, 0xA1D1937E,
    0x38D8C2C4, 0x4FDFF252, 0xD1BB67F1, 0xA6BC5767, 0x3FB506DD, 0x48B2364B,
    0xD80D2BDA, 0xAF0A1B4C, 0x36034AF6, 0x41047A60, 0xDF60EFC3, 0xA8670955,
    0x316658EF, 0x465D6879, 0xB40BBE37, 0xC30C8EA1, 0x5A05DF1B, 0x2D02EF8D};

uint32_t rdb_crc32(const void *data, size_t len, uint32_t crc)
{
    const uint8_t *p = (const uint8_t *)data;
    crc = ~crc;
    while (len--)
        crc = crc32_table[(crc ^ *p++) & 0xFF] ^ (crc >> 8);
    return ~crc;
}

/* ============================================================
 * 2. 바이너리 출력 Writer (파일 디스크립터 기반, CRC 누적)
 * ============================================================ */
typedef struct
{
    int fd;
    uint32_t crc;
    int err;
    uint64_t bytes;
} RdbWriter;

static void rw_init(RdbWriter *w, int fd)
{
    w->fd = fd;
    w->crc = 0;
    w->err = 0;
    w->bytes = 0;
}

static int rdb_mapped(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    return off != OFFSET_NULL && mredis_data_range_valid(h, off, bytes);
}

static int rdb_header_valid(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    return off != OFFSET_NULL && (off % 8) == 0 && off >= start && rdb_mapped(h, off, bytes);
}

static void rw_raw(RdbWriter *w, const void *buf, size_t n)
{
    if (w->err || n == 0) return;
    w->crc = rdb_crc32(buf, n, w->crc);
    const uint8_t *p = (const uint8_t *)buf;
    size_t rem = n;
    while (rem > 0)
    {
        ssize_t written = write(w->fd, p, rem);
        if (written < 0)
        {
            if (errno == EINTR) continue;
            fprintf(stderr, "RDB: 쓰기 실패: %s\n", strerror(errno));
            w->err = -1;
            return;
        }
        if (written == 0)
        {
            fprintf(stderr, "RDB: 쓰기 실패: short write\n");
            w->err = -1;
            return;
        }
        p += (size_t)written;
        rem -= (size_t)written;
        w->bytes += (uint64_t)written;
    }
}

#define RW_U8(w, v)             \
    do                          \
    {                           \
        uint8_t _v = (uint8_t)(v); \
        rw_raw(w, &_v, 1);      \
    } while (0)
#define RW_U32(w, v)              \
    do                            \
    {                             \
        uint32_t _v = (uint32_t)(v); \
        rw_raw(w, &_v, 4);        \
    } while (0)
#define RW_U64(w, v)              \
    do                            \
    {                             \
        uint64_t _v = (uint64_t)(v); \
        rw_raw(w, &_v, 8);        \
    } while (0)
#define RW_DBL(w, v)                \
    do                              \
    {                               \
        double _v = (double)(v);    \
        rw_raw(w, &_v, sizeof(double)); \
    } while (0)
#define RW_STR(w, p, n)    \
    do                     \
    {                      \
        RW_U32(w, n);      \
        rw_raw(w, p, n);   \
    } while (0)

/* ============================================================
 * 3. 바이너리 입력 Reader (FILE* 기반, CRC 누적)
 * ============================================================ */
typedef struct
{
    FILE *fp;
    uint32_t crc;
    int err;
    uint64_t remaining;
} RdbReader;

static void rr_init(RdbReader *r, FILE *fp)
{
    struct stat st;
    r->fp = fp;
    r->crc = 0;
    r->err = 0;
    r->remaining = 0;
    if (fstat(fileno(fp), &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 4) r->err = -1;
    else r->remaining = (uint64_t)st.st_size - 4;
}

static void rr_raw(RdbReader *r, void *buf, size_t n)
{
    if (r->err || n == 0) return;
    if (n > r->remaining)
    {
        r->err = -1;
        return;
    }
    if (fread(buf, 1, n, r->fp) != n)
    {
        if (!feof(r->fp)) fprintf(stderr, "RDB: 읽기 실패: %s\n", strerror(errno));
        r->err = -1;
        return;
    }
    r->crc = rdb_crc32(buf, n, r->crc);
    r->remaining -= n;
}

static int rr_raw_nocrc(RdbReader *r, void *buf, size_t n)
{
    return fread(buf, 1, n, r->fp) == n ? 0 : -1;
}

static uint8_t rr_u8(RdbReader *r)
{
    uint8_t v = 0;
    rr_raw(r, &v, 1);
    return v;
}
static uint32_t rr_u32(RdbReader *r)
{
    uint32_t v = 0;
    rr_raw(r, &v, 4);
    return v;
}
static uint64_t rr_u64(RdbReader *r)
{
    uint64_t v = 0;
    rr_raw(r, &v, 8);
    return v;
}
static double rr_dbl(RdbReader *r)
{
    double v = 0;
    rr_raw(r, &v, sizeof(v));
    return v;
}

static char *rr_str(RdbReader *r, uint32_t *out_len)
{
    uint32_t len = rr_u32(r);
    if (r->err) return NULL;
    if (len > r->remaining)
    {
        r->err = -1;
        return NULL;
    }
    char *buf = (char *)malloc((size_t)len + 1);
    if (!buf)
    {
        r->err = -1;
        return NULL;
    }
    rr_raw(r, buf, len);
    if (r->err)
    {
        free(buf);
        return NULL;
    }
    buf[len] = '\0';
    *out_len = len;
    return buf;
}

/* ============================================================
 * 4. 타입별 키 직렬화 (저장한 키 수는 호출자가 집계)
 * ============================================================ */
/* A timeout or dead owner is a save failure, never permission to omit data. */
static int rdb_lock(pthread_mutex_t *mutex)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 5;
    int rc = pthread_mutex_timedlock(mutex, &ts);
    if (rc == EOWNERDEAD) pthread_mutex_unlock(mutex);
    return rc;
}

static int rdb_container_lock(MRedisHandle *h, pthread_mutex_t *mutex, const char *point)
{
    CONTAINER_HOOK(point, h, PTR2OFF(h, mutex));
    (void)point;
    int rc = rdb_lock(mutex);
    if (rc) return rc;
    CONTAINER_HOOK("RDB_LOCKED", h, PTR2OFF(h, mutex));
    rc = mredis_resync_mapping(h);
    if (rc != SHM_OK) pthread_mutex_unlock(mutex);
    if (rc == SHM_OK) CONTAINER_HOOK("RDB_READY", h, PTR2OFF(h, mutex));
    return rc;
}

static int rdb_apply(RdbReader *r, MRedisHandle *h, string_t *args[], uint32_t argc)
{
    s_replyObject *rep = cmd_dispatch(h, args, argc);
    if (!rep || rep->type == REPLY_ERROR) r->err = -1;
    reply_free(rep);
    return r->err ? -1 : 0;
}

static void save_kv(MRedisHandle *h, RdbWriter *w,
                    const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(KVNode)))
    {
        w->err = -1;
        return;
    }
    KVNode *kv = (KVNode *)OFF2PTR(h, ne->data_offset);
    if (kv->val_len > 0 && !rdb_mapped(h, kv->val_offset, kv->val_len))
    {
        w->err = -1;
        return;
    }
    RW_U8(w, ENTRY_KV);
    RW_STR(w, key, klen);
    if (kv->val_len > 0) RW_STR(w, (const char *)OFF2PTR(h, kv->val_offset), kv->val_len);
    else RW_STR(w, "", 0);
}

static void save_zset(MRedisHandle *h, RdbWriter *w,
                      const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(ZSetHeader)))
    {
        w->err = -1;
        return;
    }
    ZSetHeader *zsh = (ZSetHeader *)OFF2PTR(h, ne->data_offset);
    if (rdb_container_lock(h, &zsh->mutex, "RDB_ZSET_WAIT"))
    {
        w->err = -1;
        return;
    }
    if (!rdb_mapped(h, zsh->head_offset, sizeof(SkipNode)))
    {
        w->err = -1;
        pthread_mutex_unlock(&zsh->mutex);
        return;
    }
    RW_U8(w, ENTRY_ZSET);
    RW_STR(w, key, klen);
    RW_U64(w, zsh->length);
    uint64_t written = 0;
    uint64_t cur = core_sn(h, zsh->head_offset)->forward[0];
    while (cur != OFFSET_NULL && !w->err)
    {
        if (written >= zsh->length || !rdb_mapped(h, cur, sizeof(SkipNode)))
        {
            w->err = -1;
            break;
        }
        SkipNode *sn = core_sn(h, cur);
        if (sn->member_len > 0 && !rdb_mapped(h, sn->member_offset, sn->member_len))
        {
            w->err = -1;
            break;
        }
        RW_DBL(w, sn->score);
        RW_STR(w, sn->member_len ? (const char *)OFF2PTR(h, sn->member_offset) : "", sn->member_len);
        written++;
        cur = sn->forward[0];
    }
    if (!w->err && written != zsh->length) w->err = -1;
    pthread_mutex_unlock(&zsh->mutex);
}

static void save_hash(MRedisHandle *h, RdbWriter *w,
                      const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(HashHeader)))
    {
        w->err = -1;
        return;
    }
    HashHeader *hh = (HashHeader *)OFF2PTR(h, ne->data_offset);
    if (rdb_container_lock(h, &hh->mutex, "RDB_HASH_WAIT") != 0)
    {
        w->err = -1;
        return;
    }
    if (!hh->n_buckets ||
        !rdb_mapped(h, ne->data_offset, sizeof(HashHeader) + (uint64_t)hh->n_buckets * sizeof(uint64_t)))
    {
        w->err = -1;
        pthread_mutex_unlock(&hh->mutex);
        return;
    }
    uint64_t *bkts = hh_field_buckets(hh);
    RW_U8(w, ENTRY_HASH);
    RW_STR(w, key, klen);
    RW_U64(w, hh->field_count);
    uint64_t written = 0;
    for (uint32_t i = 0; i < hh->n_buckets && !w->err; i++)
    {
        uint64_t cur = bkts[i];
        while (cur != OFFSET_NULL && !w->err)
        {
            if (written >= hh->field_count || !rdb_mapped(h, cur, sizeof(FieldEntry)))
            {
                w->err = -1;
                break;
            }
            FieldEntry *fe = (FieldEntry *)OFF2PTR(h, cur);
            if ((fe->field_len > 0 && !rdb_mapped(h, fe->field_offset, fe->field_len)) ||
                (fe->val_len > 0 && !rdb_mapped(h, fe->val_offset, fe->val_len)))
            {
                w->err = -1;
                break;
            }
            RW_STR(w, fe->field_len ? (const char *)OFF2PTR(h, fe->field_offset) : "", fe->field_len);
            if (fe->val_len > 0) RW_STR(w, (const char *)OFF2PTR(h, fe->val_offset), fe->val_len);
            else RW_STR(w, "", 0);
            written++;
            cur = fe->next_offset;
        }
    }
    if (!w->err && written != hh->field_count) w->err = -1;
    pthread_mutex_unlock(&hh->mutex);
}

/* BSET 레코드의 저장 및 복원 */

/* BSET 저장 */
static void save_bset(MRedisHandle *h, RdbWriter *w,
                      const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(BSetHeader)))
    {
        w->err = -1;
        return;
    }
    BSetHeader *bsh = (BSetHeader *)OFF2PTR(h, ne->data_offset);

    if (rdb_container_lock(h, &bsh->mutex, "RDB_BSET_WAIT") != 0)
    {
        w->err = -1;
        return;
    }

    if (bsh->count > bsh->capacity || bsh->capacity > UINT64_MAX / sizeof(BSetEntry) ||
        (bsh->count && !rdb_mapped(h, bsh->array_offset, bsh->capacity * sizeof(BSetEntry))))
    {
        w->err = -1;
        pthread_mutex_unlock(&bsh->mutex);
        return;
    }
    RW_U8(w, ENTRY_BSET);
    RW_STR(w, key, klen);
    RW_U64(w, bsh->count);

    BSetEntry *entries = bsh->count ? (BSetEntry *)OFF2PTR(h, bsh->array_offset) : NULL;

    for (uint64_t i = 0; i < bsh->count && !w->err; i++)
    {
        if (entries[i].vlen > 0 && !rdb_mapped(h, entries[i].offset, entries[i].vlen))
        {
            w->err = -1;
            break;
        }
        RW_U64(w, entries[i].score);
        if (entries[i].vlen > 0) RW_STR(w, (const char *)OFF2PTR(h, entries[i].offset), entries[i].vlen);
        else RW_STR(w, "", 0);
    }

    pthread_mutex_unlock(&bsh->mutex);
}

/* BSET 복원 */
static int load_bset(RdbReader *r, MRedisHandle *h,
                     const char *key, uint32_t klen)
{
    uint64_t count = rr_u64(r);
    if (r->err) return -1;

    if (count == 0)
    {
        uint64_t off = OFFSET_NULL;
        if (bset_acquire(h, key, klen, 1, &off) != SHM_OK)
        {
            r->err = -1;
            return -1;
        }
        bset_release(h, off);
        return 0;
    }

    string_t skey = {(char *)key, klen};

    for (uint64_t i = 0; i < count && !r->err; i++)
    {
        uint64_t score = rr_u64(r);
        uint32_t vlen;
        char *value = rr_str(r, &vlen);
        if (r->err || !value)
        {
            free(value);
            return -1;
        }

        char score_str[32];
        snprintf(score_str, sizeof(score_str), "%llu", (unsigned long long)score);

        string_t scmd = {"BSET", 4};
        string_t sscore = {score_str, (uint32_t)strlen(score_str)};
        string_t svalue = {value, vlen};

        string_t *set_args[4] = {&scmd, &skey, &sscore, &svalue};
        s_replyObject *rep = cmd_dispatch(h, set_args, 4);
        if (!rep || rep->type == REPLY_ERROR) r->err = -1;
        reply_free(rep);
        free(value);
    }
    return r->err ? -1 : 0;
}

/* ============================================================
 * CSET save / load
 * ============================================================ */
static void save_cset(MRedisHandle *h, RdbWriter *w,
                      const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(CSetHeader)))
    {
        w->err = -1;
        return;
    }
    CSetHeader *csh = (CSetHeader *)OFF2PTR(h, ne->data_offset);

    /* rdb_save owns this key's bucket through serialization. */
    CONTAINER_HOOK("RDB_CSET_WAIT", h, ne->data_offset);
    CONTAINER_HOOK("RDB_LOCKED", h, ne->data_offset);
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        w->err = -1;
        return;
    }
    CONTAINER_HOOK("RDB_READY", h, ne->data_offset);

    RW_U8(w, ENTRY_CSET);
    RW_STR(w, key, klen);
    RW_U64(w, csh->total_count);

    uint64_t written = 0, chunks = 0;
    uint64_t cur = csh->chunk_head;
    while (cur != OFFSET_NULL && !w->err)
    {
        if (++chunks > csh->chunk_count || !rdb_mapped(h, cur, sizeof(CSetChunk)))
        {
            w->err = -1;
            break;
        }
        CSetChunk *chunk = (CSetChunk *)OFF2PTR(h, cur);
        if (chunk->count > CSET_CHUNK)
        {
            w->err = -1;
            break;
        }
        for (uint32_t i = 0; i < chunk->count && !w->err; i++)
        {
            if (CS_DEL_GET(chunk, i)) continue;
            if (written >= csh->total_count)
            {
                w->err = -1;
                break;
            }
            CSetEntry *e = &chunk->entries[i];
            if (e->vlen > 0 && !rdb_mapped(h, e->offset, e->vlen))
            {
                w->err = -1;
                break;
            }
            RW_U64(w, e->score);
            if (e->vlen > 0) RW_STR(w, (const char *)OFF2PTR(h, e->offset), e->vlen);
            else RW_STR(w, "", 0);
            written++;
        }
        cur = chunk->next_off;
    }
    if (!w->err && written != csh->total_count) w->err = -1;
}

static int load_cset(RdbReader *r, MRedisHandle *h,
                     const char *key, uint32_t klen)
{
    uint64_t count = rr_u64(r);
    if (r->err) return -1;

    if (count == 0)
    {
        CSET_GUARD(guard);
        uint64_t off = OFFSET_NULL;
        if (cset_acquire(h, key, klen, 1, &off, &guard) != SHM_OK)
        {
            r->err = -1;
            return -1;
        }
        cset_release(&guard);
        return 0;
    }

    string_t skey = {(char *)key, klen};

    for (uint64_t i = 0; i < count && !r->err; i++)
    {
        uint64_t score = rr_u64(r);
        uint32_t vlen;
        char *value = rr_str(r, &vlen);
        if (r->err || !value)
        {
            free(value);
            return -1;
        }

        char score_str[32];
        snprintf(score_str, sizeof(score_str), "%llu", (unsigned long long)score);

        string_t scmd = {"CSET", 4};
        string_t sscore = {score_str, (uint32_t)strlen(score_str)};
        string_t svalue = {value, vlen};

        string_t *set_args[4] = {&scmd, &skey, &sscore, &svalue};
        s_replyObject *rep = cmd_dispatch(h, set_args, 4);
        if (!rep || rep->type == REPLY_ERROR) r->err = -1;
        reply_free(rep);
        free(value);
    }
    return r->err ? -1 : 0;
}

/* ============================================================
 * SET save / load
 * ============================================================ */
static void save_set(MRedisHandle *h, RdbWriter *w,
                     const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(SetHeader)))
    {
        w->err = -1;
        return;
    }
    SetHeader *sh = (SetHeader *)OFF2PTR(h, ne->data_offset);

    if (rdb_container_lock(h, &sh->mutex, "RDB_SET_WAIT") != 0)
    {
        w->err = -1;
        return;
    }
    if (!sh->n_buckets || sh->n_buckets > SET_BUCKETS)
    {
        w->err = -1;
        pthread_mutex_unlock(&sh->mutex);
        return;
    }

    RW_U8(w, ENTRY_SET);
    RW_STR(w, key, klen);
    RW_U64(w, sh->member_count);

    uint64_t written = 0;
    for (uint32_t i = 0; i < sh->n_buckets && !w->err; i++)
    {
        uint64_t cur = sh->buckets[i];
        while (cur != OFFSET_NULL && !w->err)
        {
            if (written >= sh->member_count || !rdb_mapped(h, cur, sizeof(SetEntry)))
            {
                w->err = -1;
                break;
            }
            SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
            if (se->member_len > 0 && !rdb_mapped(h, se->member_offset, se->member_len))
            {
                w->err = -1;
                break;
            }
            RW_STR(w, se->member_len ? (const char *)OFF2PTR(h, se->member_offset) : "", se->member_len);
            written++;
            cur = se->next_offset;
        }
    }
    if (!w->err && written != sh->member_count) w->err = -1;

    pthread_mutex_unlock(&sh->mutex);
}

static int load_set(RdbReader *r, MRedisHandle *h,
                    const char *key, uint32_t klen)
{
    uint64_t count = rr_u64(r);
    if (r->err) return -1;

    string_t skey = {(char *)key, klen};

    if (count == 0)
    {
        string_t cmd = STR_LIT("SADD"), dummy = STR_LIT("_");
        string_t *args[] = {&cmd, &skey, &dummy};
        if (!rdb_apply(r, h, args, 3))
        {
            cmd = STR_LIT("SREM");
            rdb_apply(r, h, args, 3);
        }
        return r->err ? -1 : 0;
    }

    for (uint64_t i = 0; i < count && !r->err; i++)
    {
        uint32_t mlen;
        char *member = rr_str(r, &mlen);
        if (r->err || !member)
        {
            free(member);
            return -1;
        }

        string_t scmd = {"SADD", 4};
        string_t smember = {member, mlen};
        string_t *args[3] = {&scmd, &skey, &smember};
        s_replyObject *rep = cmd_dispatch(h, args, 3);
        if (!rep || rep->type == REPLY_ERROR) r->err = -1;
        reply_free(rep);
        free(member);
    }
    return r->err ? -1 : 0;
}

/* ============================================================
 * BHSET save / load
 * Schema on-disk: nschema(u32) then for each field: flen(u32)+name
 * Then for each entry: score(u64), npairs(u32), then npairs * (id:u32, vlen:u32, value)
 * ============================================================ */
/* Schema containers share the existing v1 wire format. LHSET uses a
 * length-prefixed byte string instead of u64 for its score. */
static int schema_acquire(MRedisHandle *h, uint32_t type, const char *key,
                          uint32_t klen, int create, uint64_t *off)
{
    switch (type)
    {
    case ENTRY_BHSET:
        return bhset_acquire(h, key, klen, create, off);
    case ENTRY_LHSET:
        return lhset_acquire(h, key, klen, create, off);
    case ENTRY_CHSET:
        return chset_acquire(h, key, klen, create, off);
    default:
        return SHM_ERR_TYPE;
    }
}

static const FsAdapter *rdb_adapter(uint32_t type)
{
    switch (type)
    {
    case ENTRY_BHSET:
        return bhset_fs_adapter();
    case ENTRY_LHSET:
        return lhset_fs_adapter();
    default:
        return chset_fs_adapter();
    }
}

static uint32_t blob_u32(const uint8_t *p)
{
    uint32_t n;
    memcpy(&n, p, 4);
    return n;
}

static void save_schema_row(MRedisHandle *h, RdbWriter *w, uint64_t off,
                            uint32_t bytes, uint32_t npairs)
{
    if (npairs > FS_MAX_FIELD || off == OFFSET_NULL || bytes < 4 || !rdb_mapped(h, off, bytes))
    {
        w->err = -1;
        return;
    }
    const uint8_t *p = OFF2PTR(h, off), *end = p + bytes;
    if (blob_u32(p) != npairs)
    {
        w->err = -1;
        return;
    }
    p += 4;
    RW_U32(w, npairs);
    for (uint32_t j = 0; j < npairs; j++)
    {
        if ((size_t)(end - p) < 8)
        {
            w->err = -1;
            return;
        }
        uint32_t id = blob_u32(p), len = blob_u32(p + 4);
        p += 8;
        if (len > (size_t)(end - p))
        {
            w->err = -1;
            return;
        }
        RW_U32(w, id);
        RW_STR(w, p, len);
        p += len;
    }
    if (p != end) w->err = -1;
}

/* Caller holds the bucket mutex, which pins NameEntry and its header. */
static void save_schema_set(MRedisHandle *h, RdbWriter *w,
                            const char *key, uint32_t klen, NameEntry *ne)
{
    uint64_t hdr = ne->data_offset;
    uint64_t hdr_size = ne->type == ENTRY_CHSET ? sizeof(CHHeader)
                        : ne->type == ENTRY_LHSET ? sizeof(LHHeader)
                                                  : sizeof(BHHeader);
    if (!rdb_header_valid(h, hdr, hdr_size))
    {
        w->err = -1;
        return;
    }
    const FsAdapter *a = rdb_adapter(ne->type);
    /* All three schema headers start with their mutex. */
    pthread_mutex_t *mutex = OFF2PTR(h, hdr);
    if (rdb_container_lock(h, mutex, "RDB_SCHEMA_WAIT") != 0)
    {
        w->err = -1;
        return;
    }
    uint64_t count = ne->type == ENTRY_CHSET ? ((CHHeader *)OFF2PTR(h, hdr))->count : ne->type == ENTRY_LHSET ? ((LHHeader *)OFF2PTR(h, hdr))->count
                                                                                                              : ((BHHeader *)OFF2PTR(h, hdr))->count;
    uint64_t *so;
    uint32_t *sb, *sn;
    a->schema(h, hdr, &so, &sb, &sn);
    FsEnt fields[FS_MAX_FIELD];
    uint32_t n = 0;
    if (fs_parse(a, h, hdr, fields, FS_MAX_FIELD, &n) != SHM_OK || n != *sn)
    {
        w->err = -1;
        goto done;
    }
    RW_U8(w, ne->type);
    RW_STR(w, key, klen);
    RW_U64(w, count);
    RW_U32(w, n);
    for (uint32_t i = 0; i < n; i++)
        RW_STR(w, fields[i].name, fields[i].len);
    if (ne->type == ENTRY_CHSET)
    {
        CHHeader *hd = OFF2PTR(h, hdr);
        uint64_t total = 0, chunks = 0, cur = hd->chunk_head;
        while (cur != OFFSET_NULL && !w->err)
        {
            if (++chunks > hd->chunk_count || !rdb_mapped(h, cur, sizeof(CHChunk)))
            {
                w->err = -1;
                break;
            }
            CHChunk *ck = OFF2PTR(h, cur);
            if (!ck->count || ck->count > CHSET_CHUNK || ck->count > count - total)
            {
                w->err = -1;
                break;
            }
            for (uint32_t i = 0; i < ck->count && !w->err; i++)
            {
                RW_U64(w, ck->e[i].score);
                save_schema_row(h, w, ck->e[i].row_offset,
                                ck->e[i].row_bytes, ck->e[i].npairs);
            }
            total += ck->count;
            cur = ck->next_offset;
        }
        if (total != count) w->err = -1;
    }
    else if (ne->type == ENTRY_LHSET)
    {
        LHHeader *hd = OFF2PTR(h, hdr);
        if (count > hd->capacity || hd->capacity > UINT64_MAX / sizeof(LHEntry) ||
            (count && !rdb_mapped(h, hd->array_offset, hd->capacity * sizeof(LHEntry))))
        {
            w->err = -1;
            goto done;
        }
        LHEntry *e = count ? OFF2PTR(h, hd->array_offset) : NULL;
        for (uint64_t i = 0; i < count && !w->err; i++)
        {
            if (e[i].score_len && !rdb_mapped(h, e[i].score_offset, e[i].score_len))
            {
                w->err = -1;
                break;
            }
            RW_STR(w, e[i].score_len ? OFF2PTR(h, e[i].score_offset) : "", e[i].score_len);
            save_schema_row(h, w, e[i].row_offset, e[i].row_bytes, e[i].npairs);
        }
    }
    else
    {
        BHHeader *hd = OFF2PTR(h, hdr);
        if (count > hd->capacity || hd->capacity > UINT64_MAX / sizeof(BHEntry) ||
            (count && !rdb_mapped(h, hd->array_offset, hd->capacity * sizeof(BHEntry))))
        {
            w->err = -1;
            goto done;
        }
        BHEntry *e = count ? OFF2PTR(h, hd->array_offset) : NULL;
        for (uint64_t i = 0; i < count && !w->err; i++)
        {
            RW_U64(w, e[i].score);
            save_schema_row(h, w, e[i].row_offset, e[i].row_bytes, e[i].npairs);
        }
    }
done:
    pthread_mutex_unlock(mutex);
}

static int load_schema_set(RdbReader *r, MRedisHandle *h,
                           const char *key, uint32_t klen, uint32_t type)
{
    uint64_t count = rr_u64(r), hdr = OFFSET_NULL;
    uint32_t n = rr_u32(r), lens[FS_MAX_FIELD] = {0};
    char *names[FS_MAX_FIELD] = {0};
    int created = 0;
    size_t bytes = 4;
    if (r->err || n > FS_MAX_FIELD)
    {
        r->err = -1;
        return -1;
    }
    for (uint32_t i = 0; i < n; i++)
    {
        names[i] = rr_str(r, &lens[i]);
        if (!names[i] || r->err) goto fail;
        bytes += 4 + lens[i];
        if (bytes > UINT32_MAX)
        {
            r->err = -1;
            goto fail;
        }
        for (uint32_t j = 0; lens[i] && j < i; j++)
        {
            if (lens[j] == lens[i] && !memcmp(names[j], names[i], lens[i]))
            {
                r->err = -1;
                goto fail;
            }
        }
    }
    if (schema_acquire(h, type, key, klen, 2, &hdr) != SHM_OK)
    {
        r->err = -1;
        goto fail;
    }
    created = 1;
    const FsAdapter *a = rdb_adapter(type);
    uint64_t off = n ? heap_alloc(h, bytes) : OFFSET_NULL;
    if (n && off == OFFSET_NULL)
    {
        a->release(h, hdr);
        r->err = -1;
        goto fail;
    }
    if (n)
    {
        uint8_t *p = OFF2PTR(h, off);
        memcpy(p, &n, 4);
        p += 4;
        for (uint32_t i = 0; i < n; i++)
        {
            memcpy(p, &lens[i], 4);
            p += 4;
            memcpy(p, names[i], lens[i]);
            p += lens[i];
        }
    }
    uint64_t *so;
    uint32_t *sb, *sn;
    a->schema(h, hdr, &so, &sb, &sn);
    *so = off;
    *sb = n ? (uint32_t)bytes : 0;
    *sn = n;
    a->release(h, hdr);
    for (uint64_t i = 0; i < count && !r->err; i++)
    {
        char scorebuf[32];
        uint32_t slen = 0;
        char *lex = NULL;
        if (type == ENTRY_LHSET) lex = rr_str(r, &slen);
        else
        {
            uint64_t score = rr_u64(r);
            slen = (uint32_t)snprintf(scorebuf, sizeof(scorebuf), "%llu",
                                      (unsigned long long)score);
        }
        uint32_t np = rr_u32(r);
        if (r->err || !np || np > FS_MAX_FIELD)
        {
            free(lex);
            r->err = -1;
            break;
        }
        string_t cmd = type == ENTRY_BHSET ? STR_LIT("BHSET") : type == ENTRY_LHSET ? STR_LIT("LHSET")
                                                                                    : STR_LIT("CHSET");
        string_t skey = {key, klen}, score = {lex ? lex : scorebuf, slen};
        string_t fields[FS_MAX_FIELD], vals[FS_MAX_FIELD];
        string_t *args[3 + 2 * FS_MAX_FIELD] = {&cmd, &skey, &score};
        char *values[FS_MAX_FIELD] = {0};
        for (uint32_t j = 0; j < np && !r->err; j++)
        {
            uint32_t id = rr_u32(r), len = 0;
            values[j] = rr_str(r, &len);
            if (r->err || id >= n || !lens[id])
            {
                r->err = -1;
                break;
            }
            fields[j] = (string_t){names[id], lens[id]};
            vals[j] = (string_t){values[j], len};
            args[3 + 2 * j] = &fields[j];
            args[4 + 2 * j] = &vals[j];
        }
        if (!r->err)
        {
            s_replyObject *rep = cmd_dispatch(h, args, 3 + 2 * np);
            /* A duplicate score is an invalid record, too. */
            if (!rep || rep->type != REPLY_INTEGER || rep->integer != 1) r->err = -1;
            reply_free(rep);
        }
        for (uint32_t j = 0; j < np; j++)
            free(values[j]);
        free(lex);
    }
fail:
    for (uint32_t i = 0; i < n; i++)
        free(names[i]);
    if (r->err && created)
    {
        if (type == ENTRY_BHSET) drop_bhset(h, key, klen);
        else if (type == ENTRY_LHSET) drop_lhset(h, key, klen);
        else drop_chset(h, key, klen);
    }
    return r->err ? -1 : 0;
}

/* MLHSET primary format: magic, format version, count, schema catalogue,
 * index catalogue, then primary score, sparse fields and index memberships.
 * Sorted arrays are rebuilt during load; catalogue order and empty indexes survive. */
static void save_mlhset(MRedisHandle *h, RdbWriter *w,
                        const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(MLHHeader)))
    {
        w->err = -1;
        return;
    }
    MLHHeader *hd = OFF2PTR(h, ne->data_offset);
    if (rdb_container_lock(h, &hd->mutex, "RDB_MLHSET_WAIT"))
    {
        w->err = -1;
        return;
    }
    FsEnt fields[FS_MAX_FIELD];
    uint32_t n = 0;
    if (hd->format_version != MLH_FORMAT_VERSION || hd->nindex > MLH_MAX_INDEX ||
        fs_parse(mlhset_fs_adapter(), h, ne->data_offset, fields, FS_MAX_FIELD, &n) != SHM_OK)
    {
        w->err = -1;
        goto done;
    }
    RW_U8(w, ENTRY_MLHSET);
    RW_STR(w, key, klen);
    RW_U64(w, MLH_RDB_MAGIC);
    RW_U32(w, MLH_FORMAT_VERSION);
    RW_U64(w, hd->count);
    RW_U32(w, n);
    for (uint32_t i = 0; i < n; i++)
        RW_STR(w, fields[i].name, fields[i].len);
    RW_U32(w, hd->nindex);
    for (uint32_t i = 0; i < hd->nindex && !w->err; i++)
    {
        if (hd->index[i].name_len && !rdb_mapped(h, hd->index[i].name_offset, hd->index[i].name_len))
        {
            w->err = -1;
            goto done;
        }
        RW_STR(w, hd->index[i].name_len ? OFF2PTR(h, hd->index[i].name_offset) : "", hd->index[i].name_len);
    }
    if (hd->count && (hd->count > UINT64_MAX / sizeof(uint64_t) || !rdb_mapped(h, hd->rows_offset, hd->count * sizeof(uint64_t))))
    {
        w->err = -1;
        goto done;
    }
    uint64_t *rows = hd->count ? OFF2PTR(h, hd->rows_offset) : NULL;
    for (uint64_t i = 0; i < hd->count && !w->err; i++)
    {
        if (!rdb_mapped(h, rows[i], sizeof(MLHRow)))
        {
            w->err = -1;
            break;
        }
        MLHRow *row = OFF2PTR(h, rows[i]);
        if (row->id_len && !rdb_mapped(h, row->id_offset, row->id_len))
        {
            w->err = -1;
            break;
        }
        RW_STR(w, row->id_len ? OFF2PTR(h, row->id_offset) : "", row->id_len);
        save_schema_row(h, w, row->values_offset, row->values_bytes, row->npairs);
        uint32_t memberships = 0;
        for (uint32_t j = 0; j < hd->nindex; j++)
            memberships += row->score_offset[j] != OFFSET_NULL;
        RW_U32(w, memberships);
        for (uint32_t j = 0; j < hd->nindex && !w->err; j++)
            if (row->score_offset[j] != OFFSET_NULL)
            {
                if (row->score_len[j] && !rdb_mapped(h, row->score_offset[j], row->score_len[j]))
                {
                    w->err = -1;
                    break;
                }
                RW_U32(w, j);
                RW_STR(w, row->score_len[j] ? OFF2PTR(h, row->score_offset[j]) : "", row->score_len[j]);
            }
    }
done:
    pthread_mutex_unlock(&hd->mutex);
}

static int load_mlhset(RdbReader *r, MRedisHandle *h, const char *key, uint32_t klen)
{
    uint64_t magic = rr_u64(r), hdr = OFFSET_NULL;
    uint32_t version = rr_u32(r);
    if (r->err || magic != MLH_RDB_MAGIC || version != MLH_FORMAT_VERSION)
    {
        r->err = -1;
        return -1;
    }
    uint64_t count = rr_u64(r);
    uint32_t n = rr_u32(r), ni = 0, flen[FS_MAX_FIELD] = {0}, ilen[MLH_MAX_INDEX] = {0};
    char *fields[FS_MAX_FIELD] = {0}, *indices[MLH_MAX_INDEX] = {0};
    uint64_t bytes = 4;
    int created = 0;
    if (r->err || n > FS_MAX_FIELD)
    {
        r->err = -1;
        return -1;
    }
    for (uint32_t i = 0; i < n; i++)
    {
        fields[i] = rr_str(r, &flen[i]);
        bytes += 4ULL + flen[i];
        if (!fields[i] || r->err || bytes > UINT32_MAX) goto fail;
        for (uint32_t j = 0; flen[i] && j < i; j++)
            if (flen[i] == flen[j] && !memcmp(fields[i], fields[j], flen[i])) goto fail;
    }
    ni = rr_u32(r);
    if (r->err || ni > MLH_MAX_INDEX || (count && !ni))
    {
        ni = 0;
        goto fail;
    }
    for (uint32_t i = 0; i < ni; i++)
    {
        indices[i] = rr_str(r, &ilen[i]);
        if (!indices[i] || r->err || !ilen[i]) goto fail;
        for (uint32_t j = 0; j < i; j++)
            if (ilen[i] == ilen[j] && !memcmp(indices[i], indices[j], ilen[i])) goto fail;
    }
    if (mlhset_acquire(h, key, klen, 2, &hdr) != SHM_OK) goto fail;
    created = 1;
    MLHHeader *hd = OFF2PTR(h, hdr);
    if (n)
    {
        uint64_t off = heap_alloc(h, bytes);
        if (off == OFFSET_NULL)
        {
            mlhset_release(h, hdr);
            goto fail;
        }
        hd->schema_offset = off;
        hd->schema_bytes = (uint32_t)bytes;
        hd->nschema = n;
        uint8_t *p = OFF2PTR(h, off);
        memcpy(p, &n, 4);
        p += 4;
        for (uint32_t i = 0; i < n; i++)
        {
            memcpy(p, &flen[i], 4);
            p += 4;
            memcpy(p, fields[i], flen[i]);
            p += flen[i];
        }
    }
    for (uint32_t i = 0; i < ni; i++)
    {
        uint64_t off = heap_alloc(h, ilen[i]);
        if (off == OFFSET_NULL)
        {
            mlhset_release(h, hdr);
            goto fail;
        }
        memcpy(OFF2PTR(h, off), indices[i], ilen[i]);
        hd->index[i].name_offset = off;
        hd->index[i].name_len = ilen[i];
        hd->nindex++;
    }
    mlhset_release(h, hdr);
    for (uint64_t row = 0; row < count; row++)
    {
        uint32_t idlen = 0, np, nm = 0, ac = 2;
        char *id = rr_str(r, &idlen), *values[FS_MAX_FIELD] = {0}, *scores[MLH_MAX_INDEX] = {0};
        string_t b[4 + 2 * FS_MAX_FIELD + 3 * MLH_MAX_INDEX], *args[4 + 2 * FS_MAX_FIELD + 3 * MLH_MAX_INDEX];
        b[0] = STR_LIT("MLHSET");
        b[1] = (string_t){key, klen};
        np = rr_u32(r);
        if (r->err || !id || !np || np > FS_MAX_FIELD)
        {
            np = 0;
            r->err = -1;
            goto row_done;
        }
        uint32_t ids[FS_MAX_FIELD] = {0};
        b[ac++] = STR_LIT("FIELDS");
        for (uint32_t j = 0; j < np && !r->err; j++)
        {
            uint32_t fid = rr_u32(r), len = 0;
            values[j] = rr_str(r, &len);
            if (r->err || !values[j] || fid >= n || !flen[fid])
            {
                r->err = -1;
                break;
            }
            for (uint32_t k = 0; k < j; k++)
                if (ids[k] == fid) r->err = -1;
            ids[j] = fid;
            b[ac++] = (string_t){fields[fid], flen[fid]};
            b[ac++] = (string_t){values[j], len};
        }
        nm = rr_u32(r);
        if (r->err || !nm || nm > ni)
        {
            nm = 0;
            r->err = -1;
            goto row_done;
        }
        /* Insert INDEX clauses before FIELDS; the field/value pairs remain opaque. */
        memmove(&b[2 + 3 * nm], &b[2], (ac - 2) * sizeof(b[0]));
        uint32_t used = 0;
        for (uint32_t j = 0; j < nm && !r->err; j++)
        {
            uint32_t ix = rr_u32(r), len = 0;
            scores[j] = rr_str(r, &len);
            if (r->err || !scores[j] || ix >= ni || (used & (1u << ix)))
            {
                r->err = -1;
                break;
            }
            if (j == 0 && (ix != 0 || len != idlen || (len && memcmp(scores[j], id, len))))
            {
                r->err = -1;
                break;
            }
            used |= 1u << ix;
            b[2 + 3 * j] = STR_LIT("INDEX");
            b[3 + 3 * j] = (string_t){indices[ix], ilen[ix]};
            b[4 + 3 * j] = (string_t){scores[j], len};
        }
        ac += 3 * nm;
        if (!r->err)
        {
            for (uint32_t j = 0; j < ac; j++)
                args[j] = &b[j];
            s_replyObject *rep = cmd_dispatch(h, args, ac);
            if (!rep || rep->type != REPLY_INTEGER || rep->integer != 1) r->err = -1;
            reply_free(rep);
        }
    row_done:
        free(id);
        for (uint32_t j = 0; j < np; j++)
            free(values[j]);
        for (uint32_t j = 0; j < nm; j++)
            free(scores[j]);
        if (r->err) goto fail;
    }
    for (uint32_t i = 0; i < n; i++)
        free(fields[i]);
    for (uint32_t i = 0; i < ni; i++)
        free(indices[i]);
    return 0;
fail:
    r->err = -1;
    for (uint32_t i = 0; i < n; i++)
        free(fields[i]);
    for (uint32_t i = 0; i < ni; i++)
        free(indices[i]);
    if (created) drop_mlhset(h, key, klen);
    return -1;
}

static void save_lset(MRedisHandle *h, RdbWriter *w,
                      const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(LSetHeader)))
    {
        w->err = -1;
        return;
    }
    LSetHeader *hd = OFF2PTR(h, ne->data_offset);
    if (rdb_container_lock(h, &hd->mutex, "RDB_LSET_WAIT") != 0)
    {
        w->err = -1;
        return;
    }
    if (hd->count > hd->capacity || hd->capacity > UINT64_MAX / sizeof(LSetEntry) ||
        (hd->count && !rdb_mapped(h, hd->array_offset, hd->capacity * sizeof(LSetEntry))))
    {
        w->err = -1;
        pthread_mutex_unlock(&hd->mutex);
        return;
    }
    RW_U8(w, ENTRY_LSET);
    RW_STR(w, key, klen);
    RW_U64(w, hd->count);
    LSetEntry *e = hd->count ? OFF2PTR(h, hd->array_offset) : NULL;
    for (uint64_t i = 0; i < hd->count && !w->err; i++)
    {
        if ((e[i].score_len && !rdb_mapped(h, e[i].score_offset, e[i].score_len)) ||
            (e[i].vlen && !rdb_mapped(h, e[i].val_offset, e[i].vlen)))
        {
            w->err = -1;
            break;
        }
        RW_STR(w, e[i].score_len ? OFF2PTR(h, e[i].score_offset) : "", e[i].score_len);
        RW_STR(w, e[i].vlen ? OFF2PTR(h, e[i].val_offset) : "", e[i].vlen);
    }
    pthread_mutex_unlock(&hd->mutex);
}

static int load_lset(RdbReader *r, MRedisHandle *h, const char *key, uint32_t klen)
{
    uint64_t count = rr_u64(r);
    string_t cmd = STR_LIT("LSET"), skey = {key, klen};
    for (uint64_t i = 0; i < count && !r->err; i++)
    {
        uint32_t slen = 0, vlen = 0;
        char *sc = rr_str(r, &slen), *val = rr_str(r, &vlen);
        if (!r->err)
        {
            string_t score = {sc, slen}, value = {val, vlen};
            string_t *args[] = {&cmd, &skey, &score, &value};
            rdb_apply(r, h, args, 4);
        }
        free(sc);
        free(val);
    }
    /* LSET has no CREATE command: create an empty key using an empty score,
     * then remove that score. This also preserves empty LSET containers. */
    if (!count && !r->err)
    {
        string_t empty = STR_LIT("");
        string_t *args[] = {&cmd, &skey, &empty, &empty};
        if (!rdb_apply(r, h, args, 4))
        {
            cmd = STR_LIT("LDEL");
            rdb_apply(r, h, args, 3);
        }
    }
    return r->err ? -1 : 0;
}

static void save_zhset(MRedisHandle *h, RdbWriter *w,
                       const char *key, uint32_t klen, NameEntry *ne)
{
    if (!rdb_header_valid(h, ne->data_offset, sizeof(ZHHeader)))
    {
        w->err = -1;
        return;
    }
    ZHHeader *zh = (ZHHeader *)OFF2PTR(h, ne->data_offset);
    uint64_t cur;
    if (rdb_container_lock(h, &zh->mutex, "RDB_ZHSET_WAIT") != 0)
    {
        w->err = -1;
        return;
    }

    if (!rdb_mapped(h, zh->head_offset, sizeof(ZHNode) + sizeof(uint64_t)))
    {
        w->err = -1;
        pthread_mutex_unlock(&zh->mutex);
        return;
    }
    RW_U8(w, ENTRY_ZHSET);
    RW_STR(w, key, klen);
    RW_U64(w, zh->length);
    uint64_t written = 0;
    cur = ((ZHNode *)OFF2PTR(h, zh->head_offset))->forward[0];
    while (cur != OFFSET_NULL && !w->err)
    {
        if (written >= zh->length || !rdb_mapped(h, cur, sizeof(ZHNode) + sizeof(uint64_t)))
        {
            w->err = -1;
            break;
        }
        ZHNode *n = (ZHNode *)OFF2PTR(h, cur);
        uint64_t dlen = (uint64_t)n->field_len + (uint64_t)n->val_len;
        if (dlen > 0 && !rdb_mapped(h, n->data_offset, dlen))
        {
            w->err = -1;
            break;
        }
        const char *f = dlen ? (const char *)OFF2PTR(h, n->data_offset) : "";
        RW_DBL(w, n->score);
        RW_STR(w, f, n->field_len);
        RW_STR(w, f + n->field_len, n->val_len);
        written++;
        cur = n->forward[0];
    }
    if (!w->err && written != zh->length) w->err = -1;
    pthread_mutex_unlock(&zh->mutex);
}

static int load_zhset(RdbReader *r, MRedisHandle *h,
                      const char *key, uint32_t klen)
{
    uint64_t count = rr_u64(r);
    if (r->err) return -1;

    string_t skey = {(char *)key, klen};

    if (count == 0)
    {
        string_t cmd = STR_LIT("ZHSET"), zero = STR_LIT("0"), dummy = STR_LIT("_"), empty = STR_LIT("");
        string_t *add_args[] = {&cmd, &skey, &zero, &dummy, &empty};
        if (!rdb_apply(r, h, add_args, 5))
        {
            string_t del = STR_LIT("ZHDEL");
            string_t *del_args[] = {&del, &skey, &dummy};
            rdb_apply(r, h, del_args, 3);
        }
        return r->err ? -1 : 0;
    }

    for (uint64_t i = 0; i < count && !r->err; i++)
    {
        double score = rr_dbl(r);
        uint32_t flen = 0, vlen = 0;
        char *field = rr_str(r, &flen);
        char *value = field ? rr_str(r, &vlen) : NULL;
        if (r->err || !field || !value)
        {
            free(field);
            free(value);
            return -1;
        }

        char score_str[64];
        snprintf(score_str, sizeof(score_str), "%.17g", score);

        string_t scmd = {"ZHSET", 5};
        string_t sscore = {score_str, (uint32_t)strlen(score_str)};
        string_t sfield = {field, flen};
        string_t svalue = {value, vlen};
        string_t *set_args[5] = {&scmd, &skey, &sscore, &sfield, &svalue};
        s_replyObject *rep = cmd_dispatch(h, set_args, 5);
        if (!rep || rep->type == REPLY_ERROR) r->err = -1;
        reply_free(rep);
        free(field);
        free(value);
    }
    return r->err ? -1 : 0;
}

/* ============================================================
 * CHSET save / load
 * on-disk: count(u64), nschema(u32), 스키마 (flen(u32)+name; 삭제된 슬롯은 flen=0),
 *          count 회 (score:u64, npairs:u32, npairs 회 (id:u32, vlen:u32, bytes))
 * load 는 CHSET 커맨드로 재삽입하므로 field id 는 처음 쓰인 순서로 다시 배정되고,
 * 어떤 행도 참조하지 않는 field 정보는 복원되지 않는다.
 * ============================================================ */
/* 힙의 행/스키마 blob 은 4바이트 정렬이 보장되지 않으므로 memcpy 로 읽는다 */
int rdb_save(RdbHandle *rdb, MRedisHandle *shm)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(shm, &admission, 0)) return -1;
    if (!rdb || !shm || !rdb->path) return SHM_ERR;
    rdb->last_status = -1;
    if (shm->backend == MREDIS_BACKEND_FILE && mredis_resync_mapping(shm) != SHM_OK) return SHM_ERR;

    /* 기존 스냅샷을 보존하기 위한 임시 파일 경로 (O_EXCL|O_CLOEXEC 으로 충돌·심링크 차단) */
    char tmp[1024];
    uint64_t seq = atomic_fetch_add_explicit(&g_rdb_tmp_seq, 1, memory_order_relaxed);
    int tn = snprintf(tmp, sizeof(tmp), "%s%s.%ld.%lu.%llu", rdb->path, RDB_TMP_SUFFIX,
                      (long)getpid(), (unsigned long)pthread_self(), (unsigned long long)seq);
    if (tn < 0 || (size_t)tn >= sizeof(tmp)) return SHM_ERR;

    int fd = open(tmp, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0)
    {
        fprintf(stderr, "RDB: 임시 파일 열기 실패 (%s): %s\n", tmp, strerror(errno));
        return SHM_ERR;
    }

    /* (1) 실제로 저장한 키 수를 집계 */
    uint64_t key_count = 0;

    /* (2) 파일 헤더를 초기화하고 기록 */
    RdbFileHeader fhdr;
    memset(&fhdr, 0, sizeof(fhdr));
    memcpy(fhdr.magic, RDB_MAGIC, RDB_MAGIC_LEN);
    fhdr.version = RDB_VERSION;
    fhdr.created_at = (uint64_t)time(NULL);
    fhdr.key_count = key_count; /* 직렬화가 끝난 뒤 실제 키 수로 갱신 */

    RdbWriter w;
    rw_init(&w, fd);
    rw_raw(&w, &fhdr, sizeof(fhdr)); /* 헤더를 포함해 CRC 누적 */

    /* (3) 각 버킷의 지속성 레코드를 직렬화 */
    MRedisHeader *shdr = core_mredis_hdr(shm);
    for (uint32_t i = 0; i < shdr->hash_table_size; i++)
    {
        BucketEntry *bk = core_get_bucket(shm, i);
        CONTAINER_HOOK("RDB_BUCKET_WAIT", shm, i);
        if (rdb_lock(&bk->mutex) != 0)
        {
            w.err = -1;
            break;
        }
        if (mredis_resync_mapping(shm) != SHM_OK)
        {
            w.err = -1;
            pthread_mutex_unlock(&bk->mutex);
            break;
        }
        uint64_t mapped = atomic_load_explicit(&shm->size, memory_order_acquire);
        uint64_t limit = mapped / sizeof(NameEntry);
        uint64_t walked = 0;
        uint64_t cur = bk->head_offset;
        while (cur != OFFSET_NULL && !w.err)
        {
            if (walked++ >= limit || !rdb_header_valid(shm, cur, sizeof(NameEntry)))
            {
                w.err = -1;
                break;
            }
            NameEntry *ne = (NameEntry *)OFF2PTR(shm, cur);
            if (ne->key_len > 0 && !rdb_mapped(shm, ne->key_offset, ne->key_len))
            {
                w.err = -1;
                break;
            }
            const char *key = ne->key_len ? (const char *)OFF2PTR(shm, ne->key_offset) : "";
            uint32_t klen = ne->key_len;
            switch (ne->type)
            {
            case ENTRY_KV:
                save_kv(shm, &w, key, klen, ne);
                break;
            case ENTRY_ZSET:
                save_zset(shm, &w, key, klen, ne);
                break;
            case ENTRY_HASH:
                save_hash(shm, &w, key, klen, ne);
                break;
            case ENTRY_BSET:
                save_bset(shm, &w, key, klen, ne);
                break;
            case ENTRY_CSET:
                save_cset(shm, &w, key, klen, ne);
                break;
            case ENTRY_SET:
                save_set(shm, &w, key, klen, ne);
                break;
            case ENTRY_BHSET:
                save_schema_set(shm, &w, key, klen, ne);
                break;
            case ENTRY_ZHSET:
                save_zhset(shm, &w, key, klen, ne);
                break;
            case ENTRY_CHSET:
                save_schema_set(shm, &w, key, klen, ne);
                break;
            case ENTRY_LSET:
                save_lset(shm, &w, key, klen, ne);
                break;
            case ENTRY_LHSET:
                save_schema_set(shm, &w, key, klen, ne);
                break;
            case ENTRY_MLHSET:
                save_mlhset(shm, &w, key, klen, ne);
                break;
            case ENTRY_PUBSUBX_RECORD:
            case ENTRY_PUBSUB:
                break; /* Runtime subscriptions are not persistent. */
            default:
                w.err = -1;
                break;
            }
            if (!w.err && ne->type != ENTRY_PUBSUB && ne->type != ENTRY_PUBSUBX_RECORD) key_count++;
            cur = ne->next_offset;
        }
        pthread_mutex_unlock(&bk->mutex);
        if (w.err) break;
    }

    /* (4) 레코드 종료를 나타내는 EOF 마커 기록 */
    RW_U8(&w, ENTRY_EOF);

    if (w.err)
    {
        close(fd);
        unlink(tmp);
        fprintf(stderr, "RDB: 레코드 직렬화 또는 파일 쓰기 실패\n");
        return SHM_ERR;
    }

    /* (5) 헤더의 키 수를 갱신하고 파일 전체의 CRC를 다시 계산해 기록 */
    fhdr.key_count = key_count;
    {
        const uint8_t *hp = (const uint8_t *)&fhdr;
        size_t hrem = sizeof(fhdr);
        off_t hoff = 0;
        while (hrem > 0)
        {
            ssize_t pw = pwrite(fd, hp, hrem, hoff);
            if (pw < 0)
            {
                if (errno == EINTR) continue;
                close(fd);
                unlink(tmp);
                return SHM_ERR;
            }
            if (pw == 0)
            {
                close(fd);
                unlink(tmp);
                return SHM_ERR;
            }
            hp += (size_t)pw;
            hrem -= (size_t)pw;
            hoff += pw;
        }
    }
    uint32_t final_crc = 0;
    uint8_t crcbuf[16384];
    for (uint64_t pos = 0; pos < w.bytes;)
    {
        size_t len = w.bytes - pos < sizeof(crcbuf) ? (size_t)(w.bytes - pos) : sizeof(crcbuf);
        ssize_t got = pread(fd, crcbuf, len, (off_t)pos);
        if (got < 0)
        {
            if (errno == EINTR) continue;
            close(fd);
            unlink(tmp);
            return SHM_ERR;
        }
        if (got == 0)
        {
            close(fd);
            unlink(tmp);
            return SHM_ERR;
        }
        final_crc = rdb_crc32(crcbuf, (size_t)got, final_crc);
        pos += (uint64_t)got;
    }
    {
        const uint8_t *cp = (const uint8_t *)&final_crc;
        size_t crem = 4;
        while (crem > 0)
        {
            ssize_t cw = write(fd, cp, crem);
            if (cw < 0)
            {
                if (errno == EINTR) continue;
                close(fd);
                unlink(tmp);
                return SHM_ERR;
            }
            if (cw == 0)
            {
                close(fd);
                unlink(tmp);
                return SHM_ERR;
            }
            cp += (size_t)cw;
            crem -= (size_t)cw;
        }
    }

    if (fdatasync(fd) != 0)
    {
        close(fd);
        unlink(tmp);
        return SHM_ERR;
    }
    if (close(fd) != 0)
    {
        unlink(tmp);
        return SHM_ERR;
    }

    /* (6) atomic rename */
    if (rename(tmp, rdb->path) < 0)
    {
        fprintf(stderr, "RDB: 스냅샷 파일 교체 실패: %s\n", strerror(errno));
        unlink(tmp);
        return SHM_ERR;
    }

    /* 저장 결과와 파일 통계 갱신 */
    struct stat st;
    rdb->last_save = time(NULL);
    rdb->last_status = 0;
    rdb->save_count++;
    rdb->key_count = key_count;
    rdb->file_size = (stat(rdb->path, &st) == 0) ? (uint64_t)st.st_size : 0;

    fprintf(stderr, "RDB: 저장 완료: 키 %llu개, %llu bytes, 경로 %s\n",
            (unsigned long long)key_count,
            (unsigned long long)(w.bytes + 4),
            rdb->path);
    return SHM_OK;
}

/* ============================================================
 * 7. 타입별 레코드 복원 (Reader에서 공유 저장소로 적재)
 * ============================================================ */
static int load_kv(RdbReader *r, MRedisHandle *shm,
                   const char *key, uint32_t klen)
{
    uint32_t vlen;
    char *val = rr_str(r, &vlen);
    if (r->err || !val)
    {
        free(val);
        return -1;
    }
    string_t sk = {key, klen}, sv = {val, vlen}, scmd = {"SET", 3};
    string_t *args[] = {&scmd, &sk, &sv};
    s_replyObject *rep = cmd_dispatch(shm, args, 3);
    if (!rep || rep->type == REPLY_ERROR) r->err = -1;
    reply_free(rep);
    free(val);
    return r->err ? -1 : 0;
}

static int load_zset(RdbReader *r, MRedisHandle *shm,
                     const char *key, uint32_t klen)
{
    uint64_t cnt = rr_u64(r);
    if (r->err) return -1;

    /* ZCREATE key */
    string_t sk = {key, klen}, scrt = {"ZCREATE", 7};
    string_t *cargs[] = {&scrt, &sk};
    s_replyObject *rep = cmd_dispatch(shm, cargs, 2);
    if (!rep || rep->type == REPLY_ERROR) r->err = -1;
    reply_free(rep);

    char sc_buf[64];
    for (uint64_t i = 0; i < cnt && !r->err; i++)
    {
        double sc = rr_dbl(r);
        uint32_t mlen;
        char *mem = rr_str(r, &mlen);
        if (r->err || !mem)
        {
            free(mem);
            return -1;
        }
        int sl = snprintf(sc_buf, sizeof(sc_buf), "%.17g", sc);
        string_t ssc = {sc_buf, (uint32_t)(sl > 0 ? sl : 0)}, sm = {mem, mlen};
        string_t scmd = {"ZADD", 4};
        string_t *args[] = {&scmd, &sk, &ssc, &sm};
        rep = cmd_dispatch(shm, args, 4);
        if (!rep || rep->type == REPLY_ERROR) r->err = -1;
        reply_free(rep);
        free(mem);
    }
    return r->err ? -1 : 0;
}

static int load_hash(RdbReader *r, MRedisHandle *shm,
                     const char *key, uint32_t klen)
{
    uint64_t cnt = rr_u64(r);
    if (r->err) return -1;

    /* HCREATE key */
    string_t sk = {key, klen}, scrt = {"HCREATE", 7};
    string_t *cargs[] = {&scrt, &sk};
    s_replyObject *rep = cmd_dispatch(shm, cargs, 2);
    if (!rep || rep->type == REPLY_ERROR) r->err = -1;
    reply_free(rep);

    for (uint64_t i = 0; i < cnt && !r->err; i++)
    {
        uint32_t flen;
        char *field = rr_str(r, &flen);
        uint32_t vlen;
        char *val = rr_str(r, &vlen);
        if (r->err || !field || !val)
        {
            free(field);
            free(val);
            return -1;
        }
        string_t sf = {field, flen}, sv = {val, vlen};
        string_t scmd = {"HSET", 4};
        string_t *args[] = {&scmd, &sk, &sf, &sv};
        rep = cmd_dispatch(shm, args, 4);
        if (!rep || rep->type == REPLY_ERROR) r->err = -1;
        reply_free(rep);
        free(field);
        free(val);
    }
    return r->err ? -1 : 0;
}

/* ============================================================
 * 8. rdb_load: 스냅샷 검증 및 복원
 * ============================================================ */
static int64_t rdb_load_file(RdbHandle *rdb, MRedisHandle *shm, int required)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(shm, &admission, 1)) return -1;
    if (!rdb || !shm || !rdb->path) return -1;

    int fd = open(rdb->path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    FILE *fp = fd < 0 ? NULL : fdopen(fd, "rb");
    if (!fp)
    {
        if (fd >= 0) close(fd);
        if (!required && fd < 0 && errno == ENOENT)
        {
            fprintf(stderr, "RDB: 스냅샷 파일이 없어 복원을 건너뜁니다\n");
            return 0;
        }
        fprintf(stderr, "RDB: 스냅샷 파일 열기 실패: %s\n", strerror(errno));
        return -1;
    }

    struct stat st;
    if (fstat(fileno(fp), &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < (off_t)(sizeof(RdbFileHeader) + 5))
    {
        fprintf(stderr, "RDB: 스냅샷 파일이 최소 형식 크기보다 작거나 유효하지 않습니다\n");
        fclose(fp);
        return -1;
    }

    uint32_t expected = 0, crc = 0;
    uint8_t buf[16384];
    uint64_t remaining = (uint64_t)st.st_size - 4;
    while (remaining)
    {
        size_t len = remaining < sizeof(buf) ? (size_t)remaining : sizeof(buf);
        if (fread(buf, 1, len, fp) != len)
        {
            fclose(fp);
            return -1;
        }
        crc = rdb_crc32(buf, len, crc);
        remaining -= len;
    }
    if (fread(&expected, 1, 4, fp) != 4 || crc != expected)
    {
        fprintf(stderr, "RDB: checksum mismatch\n");
        fclose(fp);
        return -1;
    }
    rewind(fp);
    RdbReader rr;
    rr_init(&rr, fp);

    /* 파일 헤더 읽기 및 형식 검증 */
    RdbFileHeader fhdr;
    rr_raw(&rr, &fhdr, sizeof(fhdr));
    if (rr.err)
    {
        fclose(fp);
        return -1;
    }

    if (memcmp(fhdr.magic, RDB_MAGIC, RDB_MAGIC_LEN) != 0)
    {
        fprintf(stderr, "RDB: 파일 매직 값이 올바르지 않습니다\n");
        fclose(fp);
        return -1;
    }
    if (fhdr.version == 0 || fhdr.version > RDB_VERSION || fhdr.key_count > (uint64_t)INT64_MAX)
    {
        fprintf(stderr, "RDB: 지원하지 않는 파일 형식 버전 또는 키 수: ver=%u\n", fhdr.version);
        fclose(fp);
        return -1;
    }
    {
        time_t _ct = (time_t)fhdr.created_at;
        char ts[64] = "-";
        struct tm tm_buf;
        if (localtime_r(&_ct, &tm_buf)) strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", &tm_buf);
        fprintf(stderr, "RDB: 복원 시작 (ver=%u, keys=%llu, created=%s)\n",
                fhdr.version, (unsigned long long)fhdr.key_count, ts);
    }

    /* 파일에 기록된 레코드를 순서대로 복원 */
    int64_t loaded = 0;
    while (!rr.err)
    {
        uint8_t type = rr_u8(&rr);
        if (rr.err) break;
        if (type == ENTRY_EOF) break;

        uint32_t klen;
        char *key = rr_str(&rr, &klen);
        if (rr.err || !key || !klen)
        {
            free(key);
            rr.err = -1;
            break;
        }

        int rc = 0;
        switch (type)
        {
        case ENTRY_KV:
            rc = load_kv(&rr, shm, key, klen);
            break;
        case ENTRY_ZSET:
            rc = load_zset(&rr, shm, key, klen);
            break;
        case ENTRY_HASH:
            rc = load_hash(&rr, shm, key, klen);
            break;
        case ENTRY_BSET:
            rc = load_bset(&rr, shm, key, klen);
            break;
        case ENTRY_CSET:
            rc = load_cset(&rr, shm, key, klen);
            break;
        case ENTRY_SET:
            rc = load_set(&rr, shm, key, klen);
            break;
        case ENTRY_BHSET:
            rc = load_schema_set(&rr, shm, key, klen, ENTRY_BHSET);
            break;
        case ENTRY_ZHSET:
            rc = load_zhset(&rr, shm, key, klen);
            break;
        case ENTRY_CHSET:
            rc = load_schema_set(&rr, shm, key, klen, ENTRY_CHSET);
            break;
        case ENTRY_LSET:
            rc = load_lset(&rr, shm, key, klen);
            break;
        case ENTRY_LHSET:
            rc = load_schema_set(&rr, shm, key, klen, ENTRY_LHSET);
            break;
        case ENTRY_MLHSET:
            rc = load_mlhset(&rr, shm, key, klen);
            break;
        default:
            fprintf(stderr, "RDB: 지원하지 않는 레코드 타입: 0x%02x\n", type);
            free(key);
            fclose(fp);
            return -1;
        }
        free(key);
        if (rc < 0)
        {
            rr.err = -1;
            break;
        }
        loaded++;
    }

    /* CRC, 파일 끝 및 복원한 키 수 검증 */
    uint32_t stored_crc = 0;
    if (rr_raw_nocrc(&rr, &stored_crc, 4) != 0 || stored_crc != rr.crc || fgetc(fp) != EOF || loaded != (int64_t)fhdr.key_count) rr.err = -1;

    fclose(fp);
    fprintf(stderr, "RDB: 복원 처리 종료: 키 %lld개\n", (long long)loaded);
    return rr.err ? -1 : loaded;
}

int64_t rdb_load(RdbHandle *rdb, MRedisHandle *shm)
{
    return rdb_load_file(rdb, shm, 0);
}

int64_t rdb_load_required(RdbHandle *rdb, MRedisHandle *shm)
{
    return rdb_load_file(rdb, shm, 1);
}

/* ============================================================
 * 9. BGSAVE: 백그라운드 스냅샷 저장
 * ============================================================ */
typedef struct RdbBgJob
{
    RdbHandle *rdb;
    char *store_name;
    char *rdb_path;
    int backend;
} RdbBgJob;

/* fork() 대신 독립 MRedisHandle을 여는 전용 스레드로 실행해 멀티스레드 락 데드락을 방지 */
static void *rdb_bg_worker(void *arg)
{
    RdbBgJob *job = (RdbBgJob *)arg;
    RdbHandle *rdb = job->rdb;
    int result = -1;
    uint64_t saved_keys = 0;

    MRedisHandle *worker_h = mredis_open(job->store_name, job->backend);
    if (worker_h)
    {
        RdbHandle local = {0};
        local.path = job->rdb_path;
        local.enabled = 1;
        local.bg_child = -1;
        if (rdb_save(&local, worker_h) == SHM_OK)
        {
            saved_keys = local.key_count;
            result = 1;
        }
        mredis_close_nosync(worker_h);
    }

    rdb->bg_key_count = saved_keys;
    atomic_store_explicit(&rdb->bg_state, result, memory_order_release);
    free(job->store_name);
    free(job->rdb_path);
    free(job);
    return NULL;
}

/* Coordinates public handle/thread ownership; the worker publishes its result
 * independently, so completion or close may safely join while holding this lock. */
static pthread_mutex_t rdb_lifecycle_mutex = PTHREAD_MUTEX_INITIALIZER;

static int rdb_save_bg_locked(RdbHandle *rdb, MRedisHandle *shm)
{
    if (!rdb || !shm || !shm->name || !rdb->path) return SHM_ERR;
    if (rdb->saving || rdb->bg_active)
    {
        fprintf(stderr, "RDB: BGSAVE가 이미 진행 중입니다\n");
        return SHM_ERR;
    }

    RdbBgJob *job = (RdbBgJob *)calloc(1, sizeof(RdbBgJob));
    if (!job) return SHM_ERR;
    job->rdb = rdb;
    job->store_name = strdup(shm->name);
    job->rdb_path = strdup(rdb->path);
    job->backend = shm->backend;
    if (!job->store_name || !job->rdb_path)
    {
        free(job->store_name);
        free(job->rdb_path);
        free(job);
        return SHM_ERR;
    }

    rdb->bg_child = -1;
    rdb->bg_key_count = 0;
    atomic_store_explicit(&rdb->bg_state, 0, memory_order_release);
    if (pthread_create(&rdb->bg_thread, NULL, rdb_bg_worker, job) != 0)
    {
        fprintf(stderr, "RDB: BGSAVE 워커 스레드 생성 실패: %s\n", strerror(errno));
        free(job->store_name);
        free(job->rdb_path);
        free(job);
        return SHM_ERR;
    }
    rdb->bg_active = 1;
    rdb->saving = 1;
    fprintf(stderr, "RDB: BGSAVE 시작 (worker thread)\n");
    return SHM_OK;
}

int rdb_save_bg(RdbHandle *rdb, MRedisHandle *shm)
{
    if (!rdb) return SHM_ERR;
    pthread_mutex_lock(&rdb_lifecycle_mutex);
    int rc = rdb_save_bg_locked(rdb, shm);
    pthread_mutex_unlock(&rdb_lifecycle_mutex);
    return rc;
}

static int rdb_save_check_locked(RdbHandle *rdb)
{
    if (!rdb || !rdb->saving || !rdb->bg_active) return 0;
    int st = atomic_load_explicit(&rdb->bg_state, memory_order_acquire);
    if (st == 0) return 0;

    pthread_join(rdb->bg_thread, NULL);
    rdb->bg_active = 0;
    rdb->saving = 0;
    rdb->bg_child = -1;
    if (st == 1)
    {
        rdb->last_save = time(NULL);
        rdb->last_status = 0;
        rdb->save_count++;
        rdb->key_count = rdb->bg_key_count;
        struct stat sb;
        rdb->file_size = (stat(rdb->path, &sb) == 0) ? (uint64_t)sb.st_size : 0;
        fprintf(stderr, "RDB: BGSAVE 완료\n");
        return 1;
    }
    rdb->last_status = -1;
    fprintf(stderr, "RDB: BGSAVE 실패\n");
    return -1;
}

int rdb_save_check(RdbHandle *rdb)
{
    if (!rdb) return 0;
    pthread_mutex_lock(&rdb_lifecycle_mutex);
    int rc = rdb_save_check_locked(rdb);
    pthread_mutex_unlock(&rdb_lifecycle_mutex);
    return rc;
}

/* ============================================================
 * 10. RDB 핸들 생성 및 해제 / 통계 조회
 * ============================================================ */
RdbHandle *rdb_open(const char *path)
{
    if (!path) path = RDB_DEFAULT_PATH;
    RdbHandle *rdb = (RdbHandle *)calloc(1, sizeof(RdbHandle));
    if (!rdb) return NULL;
    rdb->path = strdup(path);
    rdb->enabled = 1;
    rdb->bg_child = -1;
    rdb->last_save = 0;
    if (!rdb->path)
    {
        free(rdb);
        return NULL;
    }
    fprintf(stderr, "RDB: 핸들 생성: 경로 %s\n", rdb->path);
    return rdb;
}

void rdb_close(RdbHandle *rdb)
{
    if (!rdb) return;
    pthread_mutex_lock(&rdb_lifecycle_mutex);
    if (rdb->bg_active)
    {
        pthread_join(rdb->bg_thread, NULL);
        rdb->bg_active = 0;
        rdb->saving = 0;
    }
    pthread_mutex_unlock(&rdb_lifecycle_mutex);
    free(rdb->path);
    free(rdb);
}

static void rdb_stats_locked(RdbHandle *rdb, char *buf, size_t blen)
{
    if (!rdb)
    {
        snprintf(buf, blen, "RDB: 핸들이 없습니다\n");
        return;
    }
    char ts[64] = "-";
    if (rdb->last_save > 0)
    {
        time_t t = (time_t)rdb->last_save;
        struct tm tm_buf;
        if (localtime_r(&t, &tm_buf)) strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", &tm_buf);
    }
    snprintf(buf, blen,
             "RDB 통계\n"
             "  파일 경로     : %s\n"
             "  저장 횟수     : %llu\n"
             "  마지막 저장   : %s\n"
             "  마지막 결과   : %s\n"
             "  저장된 키 수  : %llu\n"
             "  파일 크기     : %llu bytes\n"
             "  BGSAVE        : %s\n",
             rdb->path,
             (unsigned long long)rdb->save_count,
             ts,
             rdb->last_status == 0 ? "OK" : "FAIL",
             (unsigned long long)rdb->key_count,
             (unsigned long long)rdb->file_size,
             rdb->saving ? "진행 중" : "대기 중");
}

void rdb_stats(RdbHandle *rdb, char *buf, size_t blen)
{
    if (!rdb)
    {
        rdb_stats_locked(NULL, buf, blen);
        return;
    }
    pthread_mutex_lock(&rdb_lifecycle_mutex);
    rdb_stats_locked(rdb, buf, blen);
    pthread_mutex_unlock(&rdb_lifecycle_mutex);
}
