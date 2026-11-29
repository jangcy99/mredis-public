#ifndef SHM_CORE_H
#define SHM_CORE_H

#include "mredis_types.h"

/* ============================================================
 * 로그 매크로
 * ============================================================ */
#include "mredis_log.h"
extern int g_mredis_dbg;
#define LOG_ERR(...) do { if (g_mredis_dbg >= DBG_ERROR) mredis_log_write("ERROR", __VA_ARGS__); } while (0)
#define LOG_WARN(...) do { if (g_mredis_dbg >= DBG_WARN) mredis_log_write("WARN", __VA_ARGS__); } while (0)
#define LOG_INFO(...) do { if (g_mredis_dbg >= DBG_INFO) mredis_log_write("INFO", __VA_ARGS__); } while (0)
#define LOG_TRACE(...) do { if (g_mredis_dbg >= DBG_TRACE) mredis_log_write("TRACE", __VA_ARGS__); } while (0)

/* ============================================================
 * 오프셋 ↔ 포인터 변환 매크로
 * ============================================================ */
#define SHM_BASE(h) ((uint8_t *)(h)->base)
#define OFF2PTR(h, off) ((void *)(SHM_BASE(h) + (off)))
#define PTR2OFF(h, ptr) ((uint64_t)((uint8_t *)(ptr) - SHM_BASE(h)))

/* ============================================================
 * 내부 구조체 접근자 함수
 * ============================================================ */
static inline MRedisHeader *core_mredis_hdr(MRedisHandle *h)
{
    return (MRedisHeader *)SHM_BASE(h);
}
static inline BucketEntry *core_get_bucket(MRedisHandle *h, uint32_t i)
{
    return (BucketEntry *)(SHM_BASE(h) + core_mredis_hdr(h)->bucket_offset) + i;
}
static inline HeapHeader *core_heap_hdr(MRedisHandle *h)
{
    return (HeapHeader *)(SHM_BASE(h) + core_mredis_hdr(h)->heap_header_offset);
}

/* Brent cycle detection for offset chains, requiring constant auxiliary space. */
typedef struct
{
    uint64_t checkpoint, steps, interval;
} MRedisChainGuard;

static inline int mredis_chain_step(MRedisChainGuard *guard, uint64_t offset)
{
    if (guard->interval && offset == guard->checkpoint) return 0;
    if (guard->steps == guard->interval)
    {
        guard->checkpoint = offset;
        guard->interval = guard->interval ? guard->interval * 2 : 1;
        guard->steps = 0;
    }
    guard->steps++;
    return 1;
}

/* Validate nonempty payloads before forming a pointer; subtraction cannot wrap. */
static inline int mredis_data_range_valid(MRedisHandle *h, uint64_t offset, uint64_t bytes)
{
    if (!bytes) return 1;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    return offset != OFFSET_NULL && offset >= core_heap_hdr(h)->heap_start &&
           offset <= mapped && bytes <= mapped - offset;
}

/* ============================================================
 * SHM/파일 공용 API 선언
 *
 * backend 인자는 MREDIS_BACKEND_SHM(SHM) / MREDIS_BACKEND_FILE(일반 파일)
 * 중 하나이며, name 은 backend 가 SHM 이면 shm_open 이름, FILE 이면
 * 디스크 파일 경로로 해석된다.
 * ============================================================ */
MRedisHandle *mredis_create(const char *name, uint64_t size, uint32_t hash_table_size, int backend);
MRedisHandle *mredis_create_format(const char *name, uint64_t size, uint32_t hash_table_size, int backend, unsigned version);
MRedisHandle *mredis_open(const char *name, int backend);
void mredis_close(MRedisHandle *h);
void mredis_close_nosync(MRedisHandle *h);
void mredis_destroy(const char *name, int backend);
void mredis_set_debug_level(int level);
void mredis_dump_stats(MRedisHandle *h);
/* Private snapshot; no persistent storage layout changes. */
typedef struct
{
    uint64_t store_size, heap_size, used_bytes, total_alloc, total_free;
    uint64_t free_payload_bytes, largest_free_block, free_blocks;
    uint32_t version, buckets, grow_threshold_pct, grow_step_pct;
} MRedisMemoryStats;
int mredis_memory_stats(MRedisHandle *h, MRedisMemoryStats *stats);
const char *mredis_strerror(int err);

/* 파일 백엔드 전용: 매핑된 페이지를 디스크로 flush.
 * async=0 이면 MS_SYNC(동기), 1이면 MS_ASYNC(비동기). SHM 백엔드는 무시(OK 반환). */
int mredis_sync(MRedisHandle *h, int async);

/* 파일 백엔드 전용: 힙 사용률이 threshold_pct(%) 이상이면 자동으로
 * step_pct(%) 만큼 파일/힙을 확장하도록 정책을 설정한다.
 * 헤더에 영속 저장되므로 mredis_open 으로 재오픈해도 유지된다.
 * SHM 백엔드에서 호출하면 경고만 남기고 무시한다. */
void mredis_set_grow_policy(MRedisHandle *h, uint32_t threshold_pct, uint32_t step_pct);

/* 파일 백엔드 전용: 힙(및 파일)을 new_size 바이트로 수동 확장한다.
 * new_size 는 현재 h->size 보다 커야 하며, 최소 한 개의 유효 free
 * 블록을 형성할 수 있는 크기 차이가 필요하다. 내부에서 heap_mutex 를
 * 직접 잠그므로 호출자는 락을 잡지 않은 상태에서 호출해야 한다.
 * heap_alloc()/nameentry_alloc() 은 임계치 초과 또는 할당 실패 시
 * 이 함수를 자동으로 호출한다. */
void mredis_check_file_growth(MRedisHandle *h);
int mredis_grow(MRedisHandle *h, uint64_t new_size);

/* 파일 백엔드 전용: 다른 프로세스가 mredis_grow() 로 파일을 확장한 뒤,
 * 이 핸들의 로컬 매핑 크기가 헤더의 mredis_size 보다 작아진 경우
 * 고정 base의 꼬리 매핑을 최신 크기로 갱신한다.
 * 실패 시 오류를 반환하며 프로세스를 종료하지 않는다. 호출자는 실패 후
 * 새 오프셋을 역참조하지 않고 작업을 중단해야 한다. */
int mredis_resync_mapping(MRedisHandle *h);

uint64_t mredis_hash(const void *key, uint32_t klen);
uint32_t mredis_field_hash(const void *f, uint32_t flen, uint32_t nbuckets);

uint64_t heap_alloc(MRedisHandle *h, uint64_t size);
int heap_free(MRedisHandle *h, uint64_t off);
int ex_heap_free_locked(MRedisHandle *h, uint64_t data_off);
int mredis_heap_validate_integrity(MRedisHandle *h);
int mredis_recover_and_audit(MRedisHandle *h, int mutex_rc);

/* Returns with ownership only on SHM_OK. Owner death fails closed. */
/* Multi-key readers acquire mapped buckets in index order, then use checked lookups. */
int bucket_lock_mapped(MRedisHandle *h, uint32_t idx);
int bucket_lookup_locked(MRedisHandle *h, uint32_t idx, const void *key, uint32_t len, uint32_t type, uint64_t *prev, uint64_t *entry);
int bucket_lock_find(MRedisHandle *h, uint32_t idx, const void *key, uint32_t len, uint32_t type, uint64_t *prev, uint64_t *entry);
int bucket_lock(MRedisHandle *h, uint32_t idx);
/* Per-thread error propagation for pointer-only legacy lookup helpers. */
int mredis_lock_failure(void);
int mredis_take_lock_error(void);
void bucket_unlock(MRedisHandle *h, uint32_t idx);

uint64_t bucket_find_locked(MRedisHandle *h, BucketEntry *bk, const void *key, uint32_t klen, uint32_t type_filter, uint64_t *out_prev);
uint64_t bucket_find(MRedisHandle *h, uint32_t idx, const void *key, uint32_t klen, uint32_t type_filter, uint64_t *out_prev);

uint64_t nameentry_alloc(MRedisHandle *h, const void *key, uint32_t klen, uint32_t type, uint64_t data_off);
void nameentry_free(MRedisHandle *h, uint64_t ne_off);

int mredis_audit_lock_heap(MRedisHandle *h);
void mredis_audit_unlock_heap(MRedisHandle *h);
void mredis_heap_audit_missing(MRedisHandle *h, int verbose);
#endif /* SHM_CORE_H */
