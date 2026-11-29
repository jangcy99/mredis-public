#ifndef SHM_TYPES_H
#define SHM_TYPES_H
/* pthread_rwlock_t 등 POSIX 확장 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

/*
 * mredis_types.h  -  공통 타입 정의 (v5)
 *
 *  ┌──────────────────────────────────────────────────────────────┐
 *  │  모든 cmd_*() 함수의 반환 타입 = s_replyObject *             │
 *  │  모든 cmd_*() 함수의 시그니처:                               │
 *  │    s_replyObject *cmd_XXX(MRedisHandle *h,                      │
 *  │                           string_t   *args[],                │
 *  │                           uint32_t    argc);                 │
 *  │                                                              │
 *  │  args[0] = 커맨드 이름  (예: "SET", "ZADD", "HGET")         │
 *  │  args[1] = 첫 번째 인자 (보통 key)                          │
 *  │  args[2~] = 나머지 인자                                      │
 *  └──────────────────────────────────────────────────────────────┘
 *
 *  s_replyObject.type 코드 (hiredis 호환)
 *    REPLY_STRING   = 1   단일 문자열  (ptr / len)
 *    REPLY_ARRAY    = 2   배열         (element / elements)
 *    REPLY_INTEGER  = 3   정수         (integer)
 *    REPLY_NIL      = 4   null
 *    REPLY_STATUS   = 5   상태 문자열  (ptr / len, 예: "OK")
 *    REPLY_ERROR    = 6   에러 문자열  (ptr / len)
 *    REPLY_DOUBLE   = 7   부동소수     (dval)
 */

#include <stdint.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <pthread.h>

/* ============================================================
 *  컴파일 타임 파라미터
 * ============================================================ */
#define SHM_DEFAULT_NAME "/mredis_hashtable"

#ifndef HASH_TABLE_SIZE
#define HASH_TABLE_SIZE 0x1000000ULL /* 16M 버킷 (4GB 운영) */
#endif

#ifndef HASH_FIELD_BUCKETS
#define HASH_FIELD_BUCKETS 16U
#endif

#define HEAP_MIN_BLOCK 16 /* FreeLinks(prev+next=16B) 수용 최솟값 */
#define OFFSET_NULL UINT64_MAX

/* ============================================================
 *  에러 코드
 * ============================================================ */
#define SHM_OK 0
#define SHM_ERR (-1)
#define SHM_ERR_KEY_EXISTS (-2)
#define SHM_ERR_NOT_FOUND (-3)
#define SHM_ERR_NOMEM (-4)
#define SHM_ERR_INVAL (-5)
#define SHM_ERR_OVERFLOW (-6)
#define SHM_ERR_CORRUPT (-7)
#define SHM_ERR_TYPE (-8)
#define SHM_ERR_ARGC (-9)
#define SHM_ERR_PARSE (-10)

/* ============================================================
 *  디버그 레벨
 * ============================================================ */
#define DBG_NONE 0
#define DBG_ERROR 1
#define DBG_WARN 2
#define DBG_INFO 3
#define DBG_TRACE 4

#ifndef SHM_DEBUG_LEVEL
#define SHM_DEBUG_LEVEL DBG_INFO
#endif

/* ============================================================
 *  백엔드 종류 (SHM ↔ 파일)
 * ============================================================ */
#define MREDIS_BACKEND_SHM 0u  /* POSIX 공유메모리 (shm_open, tmpfs, 휘발성) */
#define MREDIS_BACKEND_FILE 1u /* 일반 디스크 파일 (open, 영속, 자동 확장 지원) */

/* NameEntry 타입 — mredis_types.h 한 곳에서만 정의 */
#define ENTRY_KV 1u
#define ENTRY_ZSET 2u
#define ENTRY_HASH 3u
#define ENTRY_BSET 4u
#define ENTRY_CSET 5u
#define ENTRY_SET 6u
#define ENTRY_PUBSUB 7u
#define ENTRY_BHSET 8u
#define ENTRY_LSET 9u
#define ENTRY_LHSET 10u
#define ENTRY_ZHSET 11u
#define ENTRY_CHSET 12u
#define ENTRY_MLHSET 13u
#define ENTRY_PUBSUBX_RECORD 14u /* internal transient LATEST state */

/* ============================================================
 *  string_t  -  길이 포함 바이트열
 * ============================================================ */
#ifndef MREDIS_STRING_T_DEFINED
#define MREDIS_STRING_T_DEFINED
typedef struct
{
    const char *ptr;
    uint32_t len;
} string_t;
#endif

/* 힙 할당 string_t (ptr 이 구조체 뒤에 인라인) */
static inline string_t *string_new(const char *p, uint32_t l)
{
    string_t *s = (string_t *)malloc(sizeof(string_t) + l + 1);
    if (!s) return NULL;
    char *buf = (char *)(s + 1);
    if (l > 0 && p) memcpy(buf, p, l);
    buf[l] = '\0';
    s->ptr = buf;
    s->len = l;
    return s;
}
static inline void string_del(string_t *s)
{
    free(s);
}

/* C 문자열 리터럴에서 스택 string_t 초기화 */
#define STR_LIT(s) ((string_t){.ptr = (s), .len = (uint32_t)(sizeof(s) - 1)})

/* ============================================================
 *  s_replyObject  -  모든 커맨드의 반환 타입
 * ============================================================ */

/* type 코드 (hiredis 호환) */
#define REPLY_STRING 1
#define REPLY_ARRAY 2
#define REPLY_INTEGER 3
#define REPLY_NIL 4
#define REPLY_STATUS 5
#define REPLY_ERROR 6
#define REPLY_DOUBLE 7

typedef struct MRedisHandle MRedisHandle;
typedef struct MRedisOutputBlock MRedisOutputBlock;
typedef struct s_replyObject
{
    int32_t type;
    int64_t integer;
    double dval;
    size_t len;
    void *ptr; /* borrowed handle output storage; never free directly */
    size_t elements;
    struct s_replyObject **element;
    size_t capacity;
    MRedisHandle *owner;
    MRedisOutputBlock *storage; /* lease on ptr/element, released by reply_free */
} s_replyObject;

/* Every reply constructor takes its output owner explicitly. NULL creates
 * a standalone reply, used by utilities without an MRedisHandle.
 * Replies remain valid until reply_free; release them before closing h.
 */
s_replyObject *reply_ok(MRedisHandle *h);
s_replyObject *reply_nil(MRedisHandle *h);
s_replyObject *reply_integer(MRedisHandle *h, int64_t value);
s_replyObject *reply_double(MRedisHandle *h, double value);
s_replyObject *reply_string(MRedisHandle *h, const char *data, size_t length);
s_replyObject *reply_status(MRedisHandle *h, const char *data, size_t length);
s_replyObject *reply_error(MRedisHandle *h, int code, const char *message);
s_replyObject *reply_array(MRedisHandle *h, size_t capacity);
int reply_array_append(s_replyObject *, s_replyObject *);
void reply_free(s_replyObject *);

/* 출력 (디버그/테스트용) */
static inline void reply_print(const s_replyObject *r, int indent)
{
    if (!r)
    {
        printf("%*s(null)\n", indent, "");
        return;
    }
    switch (r->type)
    {
    case REPLY_STATUS:
        printf("%*s+%s\n", indent, "", r->ptr ? (char *)r->ptr : "");
        break;
    case REPLY_ERROR:
        printf("%*s-%s\n", indent, "", r->ptr ? (char *)r->ptr : "");
        break;
    case REPLY_INTEGER:
        printf("%*s:%lld\n", indent, "", (long long)r->integer);
        break;
    case REPLY_DOUBLE:
        printf("%*s,%.17g\n", indent, "", r->dval);
        break;
    case REPLY_STRING:
        printf("%*s$%zu \"%.*s\"\n", indent, "", r->len,
               (int)r->len, r->ptr ? (char *)r->ptr : "");
        break;
    case REPLY_NIL:
        printf("%*s(nil)\n", indent, "");
        break;
    case REPLY_ARRAY:
        printf("%*s*%zu\n", indent, "", r->elements);
        for (size_t i = 0; i < r->elements; i++)
            reply_print(r->element[i], indent + 2);
        break;
    default:
        printf("%*s(unknown type %d)\n", indent, "", r->type);
        break;
    }
}

/* ============================================================
 *  SHM 내부 구조체
 * ============================================================ */
typedef struct
{
    pthread_mutex_t mutex;
    uint64_t head_offset;
} BucketEntry;

typedef struct
{
    uint64_t next_offset;
    uint64_t key_offset;
    uint32_t key_len;
    uint32_t type;
    uint64_t data_offset;
} NameEntry;

/* ============================================================
 *  힙 블록 레이아웃 (v6)
 *
 *  BlockHeader: uint64_t 1개 (8 bytes)
 *    [63]    used  (1 bit)  : 1=할당, 0=free
 *    [62:56] bin   (7 bits) : bin 인덱스 (0~63)
 *    [55:48] magic (8 bits) : HDR_MAGIC (0xBE) - 항상 유효
 *    [47:0]  size  (48 bits): 페이로드 크기, 최대 0xFFFFFFFFFFFF
 *
 *  free 블록 전용: BlockHeader 직후에 FreeLinks 위치
 *    prev_off (uint64_t, 8B) - free list 이전 블록 오프셋
 *    next_off (uint64_t, 8B) - free list 다음 블록 오프셋
 *
 *  BlockFooter: uint64_t 1개 (8 bytes)
 *    [63:48] magic (16 bits): FTR_MAGIC (0xDEAD)
 *    [47:0]  size  (48 bits): 페이로드 크기 (헤더의 size 와 동일)
 *
 *  물리 블록 전체 크기 = sizeof(BlockHeader) + size + sizeof(BlockFooter)
 *                      = 8 + size + 8  (오버헤드 16 bytes)
 * ============================================================ */

/* 매직 상수 */
#define HDR_MAGIC ((uint8_t)0xBE)
#define FTR_MAGIC ((uint16_t)0xDEAD)

/* BlockHeader 비트 필드 */
#define HDR_SIZE_MASK 0x0000FFFFFFFFFFFFULL /* [47:0]  */
#define HDR_MAGIC_SHIFT 48
#define HDR_MAGIC_MASK 0x00FF000000000000ULL /* [55:48] */
#define HDR_BIN_SHIFT 56
#define HDR_BIN_MASK 0x7F00000000000000ULL /* [62:56] */
#define HDR_USED_SHIFT 63
#define HDR_USED_MASK 0x8000000000000000ULL /* [63]    */

/* BlockFooter 비트 필드 */
#define FTR_SIZE_MASK 0x0000FFFFFFFFFFFFULL /* [47:0]  */
#define FTR_MAGIC_SHIFT 48
#define FTR_MAGIC_MASK 0xFFFF000000000000ULL /* [63:48] */

/* 최대 페이로드 크기 (48비트) */
#define HEAP_MAX_PAYLOAD 0x0000FFFFFFFFFFFFULL

/* 타입 별칭 */
typedef uint64_t BlockHeader;
typedef uint64_t BlockFooter;

/* free 블록 전용 링크 (BlockHeader 직후) */
typedef struct
{
    uint64_t prev_off;
    uint64_t next_off;
} FreeLinks;

/* 블록 오버헤드 */
#define BLK_OVERHEAD (sizeof(BlockHeader) + sizeof(BlockFooter))

/* ── BlockHeader 인라인 헬퍼 ─────────────────────────────── */
static inline BlockHeader blk_hdr_pack(uint64_t size, uint8_t bin, int used)
{
    return ((uint64_t)(used ? 1 : 0) << HDR_USED_SHIFT) | ((uint64_t)bin << HDR_BIN_SHIFT) | ((uint64_t)HDR_MAGIC << HDR_MAGIC_SHIFT) | (size & HDR_SIZE_MASK);
}
static inline uint64_t blk_hdr_size(BlockHeader h)
{
    return h & HDR_SIZE_MASK;
}
static inline uint8_t blk_hdr_magic(BlockHeader h)
{
    return (uint8_t)((h & HDR_MAGIC_MASK) >> HDR_MAGIC_SHIFT);
}
static inline uint8_t blk_hdr_bin(BlockHeader h)
{
    return (uint8_t)((h & HDR_BIN_MASK) >> HDR_BIN_SHIFT);
}
static inline int blk_hdr_used(BlockHeader h)
{
    return (int)((h & HDR_USED_MASK) >> HDR_USED_SHIFT);
}
static inline int blk_hdr_valid(BlockHeader h)
{
    return blk_hdr_magic(h) == HDR_MAGIC;
}

static inline BlockHeader blk_hdr_set_used(BlockHeader h, int used)
{
    return used ? (h | HDR_USED_MASK) : (h & ~HDR_USED_MASK);
}
static inline BlockHeader blk_hdr_set_bin(BlockHeader h, uint8_t bin)
{
    return (h & ~HDR_BIN_MASK) | ((uint64_t)bin << HDR_BIN_SHIFT);
}

/* ── BlockFooter 인라인 헬퍼 ─────────────────────────────── */
static inline BlockFooter blk_ftr_pack(uint64_t size)
{
    return ((uint64_t)FTR_MAGIC << FTR_MAGIC_SHIFT) | (size & FTR_SIZE_MASK);
}
static inline uint64_t blk_ftr_size(BlockFooter f)
{
    return f & FTR_SIZE_MASK;
}
static inline uint16_t blk_ftr_magic(BlockFooter f)
{
    return (uint16_t)((f & FTR_MAGIC_MASK) >> FTR_MAGIC_SHIFT);
}
static inline int blk_ftr_valid(BlockFooter f)
{
    return blk_ftr_magic(f) == FTR_MAGIC;
}

/* ── bin 수 및 bin 인덱스 산출 ───────────────────────────── */
#define BIN_COUNT 64

static inline uint8_t blk_size_to_bin(uint64_t size)
{
    if (size <= 256) return (uint8_t)((size + 15) / 16 - 1); /* 0..15  */
    if (size <= 1024) return (uint8_t)(16 + (size - 256 + 63) / 64); /* 16..27 */
    uint8_t bin = 28;
    uint64_t s = 1024;
    while (s < size && bin < 63)
    {
        s <<= 1;
        bin++;
    }
    return bin;
}

typedef struct
{
    pthread_mutex_t heap_mutex;
    uint64_t heap_start;
    _Atomic uint64_t heap_size;
    uint64_t free_bins[BIN_COUNT]; /* ← Segregated first-fit bins */
    uint64_t total_alloc;
    uint64_t total_free;
    uint64_t used_bytes;
} HeapHeader;

/* A published file extent fits in signed off_t. The high bit therefore closes
 * the heap to legacy extent checks. Bin zero is disposable during a rebuild. */
#define HEAP_REBUILD_PENDING (UINT64_C(1) << 63)
#define HEAP_REBUILD_COOKIE UINT64_C(0x4d5245434f564552)

static inline int heap_rebuild_pending(const HeapHeader *hh)
{
    return (hh->heap_size & HEAP_REBUILD_PENDING) && hh->free_bins[0] == HEAP_REBUILD_COOKIE;
}


typedef struct
{
    _Atomic uint64_t mredis_size;
    uint64_t bucket_offset;
    uint64_t heap_header_offset;
    uint32_t initialized;
    uint32_t version;
    uint32_t hash_table_size;
    uint32_t backend;            /* MREDIS_BACKEND_SHM / MREDIS_BACKEND_FILE */
    _Atomic uint32_t grow_threshold_pct; /* 파일 백엔드 전용: 힙 사용률(%)이 이 값 이상이면 자동 확장 (기본 80) */
    _Atomic uint32_t grow_step_pct;      /* 파일 백엔드 전용: 확장 시 증가 비율(%) (기본 50 → 1.5배) */
    uint32_t pad; /* v7: shared HASH field dictionary root offset; v6: reserved. */
    _Atomic uint32_t journal_epoch; /* v8 commit marker, previously tail padding */
} MRedisHeader;
#define MREDIS_JOURNAL_VERSION 8U
_Static_assert(offsetof(MRedisHeader, journal_epoch) == 52, "persistent commit marker");

/* Persistent v7 layout must remain compatible with existing FILE/SHM stores.
 * Shared atomics must be lock-free (no process-private runtime locks). */
_Static_assert(sizeof(_Atomic uint64_t) == sizeof(uint64_t), "atomic u64 layout");
_Static_assert(_Alignof(_Atomic uint64_t) == _Alignof(uint64_t), "atomic u64 alignment");
_Static_assert(sizeof(_Atomic uint32_t) == sizeof(uint32_t), "atomic u32 layout");
_Static_assert(__atomic_always_lock_free(8, 0), "shared u64 must be lock-free");
_Static_assert(__atomic_always_lock_free(4, 0), "shared u32 must be lock-free");
_Static_assert(sizeof(MRedisHeader) == 56 && offsetof(MRedisHeader, pad) == 48, "persistent header layout");

/* VA 예약 크기: 최초 PROT_NONE mmap 후 필요 구간만 MAP_FIXED 로 활성화.
 * base 주소가 고정되므로 grow 시 mremap 불필요. */
#ifndef MREDIS_VA_RESERVE
#define MREDIS_VA_RESERVE (4ULL << 40) /* 4 TiB */
#endif

struct MRedisHandle
{
    char *name; /* shared memory 이름 또는 파일 경로 */
    void *base; /* VA 예약 시작 (= 활성 매핑 시작) */
    int fd;
    _Atomic uint64_t size; /* 현재 활성(PROT_RW) 매핑 크기 */
    uint64_t reserve_size; /* PROT_NONE 예약 전체 크기 */
    int backend;
    /* map_lock: grow/resync 등 매핑 확장 직렬화 (프로세스 사설) */
    pthread_mutex_t map_lock;
    /* Private output pool, not SHM. Stable buffers are reused after reply_free;
     * backing allocations are freed only by mredis_close. outptr is the first
     * output block; later blocks remain linked in out_blocks (no realloc).
     */
    char *outptr;
    size_t out_capacity;
    MRedisOutputBlock *out_blocks;
    pthread_mutex_t out_lock;
    int journaled;
    int journal_allocated;
    uint64_t journal_requested;
};

#endif /* SHM_TYPES_H */
