/*
 * mredis_core.c  -  SHM/파일 엔진 (힙, 버킷, 구조적 안정성 커널 최적화 버전)
 *
 * backend 플래그(MREDIS_BACKEND_SHM / MREDIS_BACKEND_FILE)로 SHM과 일반
 * 디스크 파일을 동일한 힙/버킷/네임엔트리 로직 위에서 분기 처리한다.
 * 힙 오프셋 산술(OFF2PTR 기준)은 백엔드에 무관하므로 create/open/close/
 * destroy 의 시스템콜 선택과, 파일 전용 자동 확장(mredis_grow) 로직만
 * 추가되었다.
 *
 * mremap/posix_fallocate 사용을 위해 _GNU_SOURCE 를 정의한다(파일 헤더
 * 최상단, 다른 include 이전이어야 함).
 */
#include "journal.h"
#include "journal_view.h"
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <time.h>
#include <math.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <pthread.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "hash_field_dict.h"
/* Internal: only handle teardown may free output backing blocks. */
extern void mredis_output_destroy(MRedisHandle *);

#ifdef MREDIS_TEST_FAULTS
extern void mredis_test_heap_fault(const char *point);
#define HEAP_FAULT(point) mredis_test_heap_fault(point)
#else
#define HEAP_FAULT(point) ((void)0)
#endif
static _Thread_local int command_lock_error;
int mredis_lock_failure(void)
{
    command_lock_error = SHM_ERR_CORRUPT;
    return SHM_ERR_CORRUPT;
}
int mredis_take_lock_error(void)
{
    int result = command_lock_error;
    command_lock_error = SHM_OK;
    return result;
}
int g_mredis_dbg = SHM_DEBUG_LEVEL;
void mredis_set_debug_level(int l)
{
    g_mredis_dbg = l;
}

/* 전방 선언 */
int mredis_recover_and_audit(MRedisHandle *h, int mutex_rc);

/* ============================================================
 * 락: 백엔드 공통 robust pthread_mutex / pthread_rwlock
 * (FILE 도 mmap 공유 영역 위 PROCESS_SHARED+ROBUST 사용)
 *
 * VA: 최초 PROT_NONE 4TiB 예약 후 필요 크기만 MAP_FIXED|MAP_SHARED
 *     → base 고정, grow 시 mremap 불필요
 * ============================================================ */

static int robust_mutex_init(pthread_mutex_t *mu)
{
    pthread_mutexattr_t a;
    if (pthread_mutexattr_init(&a) != 0) return SHM_ERR;
    int rc = pthread_mutexattr_setpshared(&a, PTHREAD_PROCESS_SHARED);
    if (rc == 0) rc = pthread_mutexattr_setrobust(&a, PTHREAD_MUTEX_ROBUST);
    if (rc == 0) rc = pthread_mutex_init(mu, &a);
    pthread_mutexattr_destroy(&a);
    return rc == 0 ? SHM_OK : SHM_ERR;
}

static int refresh_file_mapping_locked(MRedisHandle *h);

static int heap_extent_valid(MRedisHandle *h, const HeapHeader *hh, uint64_t mapped);

/* FILE callers hold map_lock. A local I/O failure may defer an abandoned
 * heap, but no normal allocator operation is allowed before a full rebuild. */
static int heap_lock_mapped(MRedisHandle *h, int refresh)
{
    HeapHeader *hh = core_heap_hdr(h);
    int rc = pthread_mutex_lock(&hh->heap_mutex);
    if (rc != 0 && rc != EOWNERDEAD) return mredis_lock_failure();
    int pending = heap_rebuild_pending(hh);
    if ((rc == EOWNERDEAD || refresh || pending) && h->backend == MREDIS_BACKEND_FILE)
    {
        int status = refresh_file_mapping_locked(h);
        if (status != SHM_OK)
        {
            if (rc == EOWNERDEAD && status == SHM_ERR)
            {
                uint64_t published = atomic_load_explicit(&core_mredis_hdr(h)->mredis_size, memory_order_acquire);
                if (!pending && heap_extent_valid(h, hh, published))
                {
                    hh->free_bins[0] = HEAP_REBUILD_COOKIE;
                    atomic_fetch_or_explicit(&hh->heap_size, HEAP_REBUILD_PENDING, memory_order_release);
                    pending = 1;
                }
                if (!pending || pthread_mutex_consistent(&hh->heap_mutex)) status = mredis_lock_failure();
            }
            pthread_mutex_unlock(&hh->heap_mutex);
            return status;
        }
    }
    if (mredis_recover_and_audit(h, rc) != SHM_OK)
    {
        if (rc == 0 || rc == EOWNERDEAD) pthread_mutex_unlock(&hh->heap_mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static int heap_lock(MRedisHandle *h)
{
    if (h->backend != MREDIS_BACKEND_FILE) return heap_lock_mapped(h, 1);
    if (pthread_mutex_lock(&h->map_lock)) return mredis_lock_failure();
    int rc = heap_lock_mapped(h, 1);
    pthread_mutex_unlock(&h->map_lock);
    return rc;
}

static void heap_unlock(MRedisHandle *h)
{
    HeapHeader *hh = core_heap_hdr(h);
    pthread_mutex_unlock(&hh->heap_mutex);
}

/* ── VA 예약 + 활성 매핑 ─────────────────────────────────── */
static uint64_t page_size(void)
{
    long v = sysconf(_SC_PAGESIZE);
    return (v > 0) ? (uint64_t)v : 4096ULL;
}
static uint64_t page_align_up(uint64_t n)
{
    uint64_t ps = page_size();
    return (n + ps - 1) & ~(ps - 1);
}

static void *va_reserve_and_map(int fd, uint64_t *inout_size, uint64_t *out_reserve)
{
    uint64_t size = page_align_up(*inout_size);
    *inout_size = size;

    uint64_t reserve = size > MREDIS_VA_RESERVE ? size : MREDIS_VA_RESERVE;
    void *base = mmap(NULL, reserve, PROT_NONE,
                      MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (base == MAP_FAILED)
    {
        /* 4TiB 실패 시 실제 크기만 (확장 시 mremap 폴백 없음 - 예약 재시도) */
        LOG_WARN("VA 예약(%lu TiB) 실패: %s ? 실크기 mmap",
                 (unsigned long)(reserve >> 40), strerror(errno));
        base = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (base == MAP_FAILED) return MAP_FAILED;
        *out_reserve = size;
        return base;
    }
    void *mapped = mmap(base, size, PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_FIXED, fd, 0);
    if (mapped == MAP_FAILED)
    {
        LOG_ERR("MAP_FIXED 활성 매핑 실패: %s", strerror(errno));
        munmap(base, reserve);
        return MAP_FAILED;
    }
    *out_reserve = reserve;
    return mapped;
}

/* base 고정 확장: [base+old, base+new) 를 MAP_FIXED 로 덮어씀 */
static int va_extend_map(MRedisHandle *h, uint64_t new_size)
{
    uint64_t ps = page_size();
    if (new_size > UINT64_MAX - (ps - 1)) return SHM_ERR_OVERFLOW;
    new_size = page_align_up(new_size);
    uint64_t local = atomic_load_explicit(&h->size, memory_order_acquire);
    if (new_size <= local) return SHM_OK;
    if (new_size > h->reserve_size)
    {
        LOG_ERR("va_extend: new_size %lu > reserve %lu",
                (unsigned long)new_size, (unsigned long)h->reserve_size);
        return SHM_ERR;
    }
    /* 이미 매핑된 구간은 건너뛰고 꼬리만 MAP_FIXED
     * (h->size 는 항상 페이지 정렬) */
    void *at = (uint8_t *)h->base + local;
    uint64_t len = new_size - local;
    void *m = mmap(at, len, PROT_READ | PROT_WRITE,
                   MAP_SHARED | MAP_FIXED, h->fd, (off_t)local);
    if (m == MAP_FAILED)
    {
        LOG_ERR("va_extend mmap FIXED 실패 (at=%p len=%lu off=%lu): %s",
                at, (unsigned long)len, (unsigned long)local, strerror(errno));
        return SHM_ERR;
    }
    atomic_store_explicit(&h->size, new_size, memory_order_release);
    return SHM_OK;
}

const char *mredis_strerror(int e)
{
    switch (e)
    {
    case SHM_OK:
        return "OK";
    case SHM_ERR:
        return "일반 에러";
    case SHM_ERR_KEY_EXISTS:
        return "키가 다른 타입으로 이미 존재";
    case SHM_ERR_NOT_FOUND:
        return "키/필드 없음";
    case SHM_ERR_NOMEM:
        return "메모리 부족";
    case SHM_ERR_INVAL:
        return "잘못된 인자";
    case SHM_ERR_OVERFLOW:
        return "크기 overflow";
    case SHM_ERR_CORRUPT:
        return "메모리 손상";
    case SHM_ERR_TYPE:
        return "타입 불일치";
    case SHM_ERR_ARGC:
        return "인자 수 오류";
    case SHM_ERR_PARSE:
        return "파싱 실패";
    default:
        return "알 수 없는 에러";
    }
}

/* ──────────────────── 해시 ──────────────────────────────── */
uint64_t mredis_hash(const void *key, uint32_t klen)
{
    if (klen == 0 || !key) return 0; // 명시적 방어 코드 추가
    const uint8_t *p = (const uint8_t *)key;
    uint64_t h = 14695981039346656037ULL;
    for (uint32_t i = 0; i < klen; i++)
    {
        h ^= p[i];
        h *= 1099511628211ULL;
    }
    return h;
}
uint32_t mredis_field_hash(const void *f, uint32_t flen, uint32_t nb)
{
    if (flen == 0 || !f || nb == 0) return 0;
    const uint8_t *p = (const uint8_t *)f;
    uint64_t h = 14695981039346656037ULL;
    for (uint32_t i = 0; i < flen; i++)
    {
        h ^= p[i];
        h *= 1099511628211ULL;
    }
    return (uint32_t)(h % (uint64_t)nb);
}

/* ============================================================
 * Packed-Header Heap (v6)
 *
 *  BlockHeader : uint64_t  [63]=used [62:56]=bin [55:48]=magic(0xBE) [47:0]=size
 *  BlockFooter : uint64_t  [63:48]=magic(0xDEAD) [47:0]=size
 *  free 블록만 : BlockHeader 직후에 FreeLinks { prev_off, next_off }
 *
 *  오버헤드   : 8 + 8 = 16 bytes (기존 32+16 → 절반)
 *  최대 size  : 0xFFFFFFFFFFFF (48bit, ~256TB)
 * ============================================================ */

#define ALIGN_SIZE 8

/* ── 힙 기저 포인터 ─────────────────────────────────────── */
/* heap_start 는 SHM 전체 기준 오프셋이므로 OFF2PTR 그대로 사용 */

/* hoff : heap_start 기준 오프셋  (SHM off = heap_start + hoff)
 * 단, 기존 코드와 동일하게 SHM 절대 오프셋(off)을 사용한다.
 * heap_alloc 반환 / heap_free 인자 모두 SHM 절대 오프셋(payload 시작). */

#define BLK_HDR_PTR(h, off) ((BlockHeader *)OFF2PTR(h, off))
#define BLK_FTR_PTR(h, off, sz) \
    ((BlockFooter *)((uint8_t *)OFF2PTR(h, off) + sizeof(BlockHeader) + (sz)))
#define BLK_LINKS_PTR(h, off) \
    ((FreeLinks *)((uint8_t *)OFF2PTR(h, off) + sizeof(BlockHeader)))

/* 물리 블록 전체 크기 */
#define BLK_FULL_SIZE(sz) ((sz) + BLK_OVERHEAD)

/* 다음 인접 블록 SHM 오프셋 */
#define BLK_NEXT_OFF(off, sz) ((off) + BLK_FULL_SIZE(sz))

/* ── free list 조작 ─────────────────────────────────────── */

static void bin_remove(MRedisHandle *h, uint8_t bin, uint64_t off)
{
    if (off == OFFSET_NULL) return;
    HeapHeader *hh = core_heap_hdr(h);
    FreeLinks *lk = BLK_LINKS_PTR(h, off);
    uint64_t prv = lk->prev_off;
    uint64_t nxt = lk->next_off;

    if (prv != OFFSET_NULL) BLK_LINKS_PTR(h, prv)->next_off = nxt;
    else
        hh->free_bins[bin] = nxt; /* 헤드였음 */

    if (nxt != OFFSET_NULL) BLK_LINKS_PTR(h, nxt)->prev_off = prv;

    lk->prev_off = OFFSET_NULL;
    lk->next_off = OFFSET_NULL;
}

static void bin_push_front(MRedisHandle *h, uint8_t bin, uint64_t off)
{
    if (off == OFFSET_NULL || bin >= BIN_COUNT) return;
    HeapHeader *hh = core_heap_hdr(h);
    FreeLinks *lk = BLK_LINKS_PTR(h, off);
    uint64_t head = hh->free_bins[bin];

    lk->prev_off = OFFSET_NULL;
    lk->next_off = head;
    if (head != OFFSET_NULL) BLK_LINKS_PTR(h, head)->prev_off = off;
    hh->free_bins[bin] = off;
}

/* 블록 헤더+풋터 동시 기록 */
static void blk_write(MRedisHandle *h, uint64_t off,
                      uint64_t sz, uint8_t bin, int used)
{
    *BLK_FTR_PTR(h, off, sz) = blk_ftr_pack(sz);
    HEAP_FAULT("block_footer");
    __atomic_store_n(BLK_HDR_PTR(h, off), blk_hdr_pack(sz, bin, used), __ATOMIC_RELEASE);
    HEAP_FAULT("block_header");
}

/* ── coalescing ─────────────────────────────────────────── */

/* Validate boundary tags and every link that unlinking a free block will modify. */
static int heap_extent_valid(MRedisHandle *h, const HeapHeader *hh, uint64_t mapped)
{
    uint64_t base = core_mredis_hdr(h)->heap_header_offset;
    uint64_t header_bytes = (sizeof(*hh) + ALIGN_SIZE - 1) & ~(uint64_t)(ALIGN_SIZE - 1);
    return base <= mapped && header_bytes <= mapped - base &&
           hh->heap_start == base + header_bytes && hh->heap_size >= BLK_OVERHEAD + HEAP_MIN_BLOCK &&
           hh->heap_size <= mapped - hh->heap_start;
}

int mredis_audit_lock_heap(MRedisHandle *h)
{
    int lock_status = heap_lock(h);
    if (lock_status != SHM_OK) return lock_status;
    if (heap_extent_valid(h, core_heap_hdr(h), h->size)) return SHM_OK;
    heap_unlock(h);
    return SHM_ERR_CORRUPT;
}

void mredis_audit_unlock_heap(MRedisHandle *h)
{
    heap_unlock(h);
}

static int heap_block_valid(MRedisHandle *h, uint64_t off, uint64_t end)
{
    if (off % ALIGN_SIZE || off < core_heap_hdr(h)->heap_start || off > end || end - off < BLK_OVERHEAD) return 0;
    BlockHeader hdr = *BLK_HDR_PTR(h, off);
    uint64_t size = blk_hdr_size(hdr);
    if (!blk_hdr_valid(hdr) || size < HEAP_MIN_BLOCK || size % ALIGN_SIZE ||
        size > end - off - BLK_OVERHEAD || blk_hdr_bin(hdr) != blk_size_to_bin(size)) return 0;
    BlockFooter footer = *BLK_FTR_PTR(h, off, size);
    return blk_ftr_valid(footer) && blk_ftr_size(footer) == size;
}

static int free_node_valid(MRedisHandle *h, uint64_t off, uint8_t bin, uint64_t end)
{
    if (!heap_block_valid(h, off, end)) return 0;
    BlockHeader hdr = *BLK_HDR_PTR(h, off);
    return !blk_hdr_used(hdr) && blk_hdr_bin(hdr) == bin;
}

static int bin_head_valid(MRedisHandle *h, uint8_t bin, uint64_t end)
{
    uint64_t head = core_heap_hdr(h)->free_bins[bin];
    return head == OFFSET_NULL || (free_node_valid(h, head, bin, end) && BLK_LINKS_PTR(h, head)->prev_off == OFFSET_NULL);
}

static int bin_links_valid(MRedisHandle *h, uint64_t off, uint8_t bin, uint64_t end)
{
    if (!free_node_valid(h, off, bin, end)) return 0;
    FreeLinks *links = BLK_LINKS_PTR(h, off);
    uint64_t prev = links->prev_off, next = links->next_off;
    if (prev == off || next == off || (prev != OFFSET_NULL && prev == next)) return 0;
    if (prev == OFFSET_NULL)
    {
        if (core_heap_hdr(h)->free_bins[bin] != off) return 0;
    }
    else if (!free_node_valid(h, prev, bin, end) || BLK_LINKS_PTR(h, prev)->next_off != off) return 0;
    return next == OFFSET_NULL || (free_node_valid(h, next, bin, end) && BLK_LINKS_PTR(h, next)->prev_off == off);
}

/* The caller owns the heap mutex. A new extent can also be inserted at its old end. */
static int coalesce_free_block(MRedisHandle *h, uint64_t off, uint64_t size, uint64_t end)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t left = OFFSET_NULL, right = OFFSET_NULL;
    uint64_t first = off, after = off + BLK_FULL_SIZE(size);
    if (off != start)
    {
        if (off < start || off - start < BLK_OVERHEAD) return SHM_ERR_CORRUPT;
        BlockFooter footer = *(BlockFooter *)OFF2PTR(h, off - sizeof(BlockFooter));
        uint64_t previous_size = blk_ftr_size(footer);
        if (!blk_ftr_valid(footer) || previous_size > off - start - BLK_OVERHEAD) return SHM_ERR_CORRUPT;
        uint64_t prev = off - BLK_FULL_SIZE(previous_size);
        if (!heap_block_valid(h, prev, end) || blk_hdr_size(*BLK_HDR_PTR(h, prev)) != previous_size) return SHM_ERR_CORRUPT;
        if (!blk_hdr_used(*BLK_HDR_PTR(h, prev))) first = left = prev;
    }
    if (after < end)
    {
        if (!heap_block_valid(h, after, end)) return SHM_ERR_CORRUPT;
        if (!blk_hdr_used(*BLK_HDR_PTR(h, after)))
        {
            right = after;
            after += BLK_FULL_SIZE(blk_hdr_size(*BLK_HDR_PTR(h, right)));
        }
    }
    uint64_t merged = after - first - BLK_OVERHEAD;
    uint8_t bin = blk_size_to_bin(merged);
    if (merged > HEAP_MAX_PAYLOAD || !bin_head_valid(h, bin, end)) return SHM_ERR_CORRUPT;
    if (left != OFFSET_NULL && !bin_links_valid(h, left, blk_hdr_bin(*BLK_HDR_PTR(h, left)), end)) return SHM_ERR_CORRUPT;
    if (right != OFFSET_NULL && !bin_links_valid(h, right, blk_hdr_bin(*BLK_HDR_PTR(h, right)), end)) return SHM_ERR_CORRUPT;
    /* Commit a standalone free block first so owner-death recovery can walk
     * either the old physical layout or the final merged layout. */
    blk_write(h, off, size, blk_size_to_bin(size), 0);
    HeapHeader *hh = core_heap_hdr(h);
    if (off == start + hh->heap_size) __atomic_store_n(&hh->heap_size, end - start, __ATOMIC_RELEASE);
    if (left != OFFSET_NULL) bin_remove(h, blk_hdr_bin(*BLK_HDR_PTR(h, left)), left);
    if (right != OFFSET_NULL) bin_remove(h, blk_hdr_bin(*BLK_HDR_PTR(h, right)), right);
    HEAP_FAULT("coalesce_unlinked");
    blk_write(h, first, merged, bin, 0);
    bin_push_front(h, bin, first);
    HEAP_FAULT("coalesce_linked");
    return SHM_OK;
}

/* ── 내부 alloc / free (mutex 외부에서 호출 금지) ──────── */

static int heap_alloc_locked(MRedisHandle *h, uint64_t req, uint64_t *out)
{
    *out = OFFSET_NULL;
    if (req > HEAP_MAX_PAYLOAD) return SHM_ERR_OVERFLOW;
    if (req == 0) req = 8;
    /* 8바이트 정렬, FreeLinks 수용 최솟값 보장 */
    if (req < HEAP_MIN_BLOCK) req = HEAP_MIN_BLOCK;
    req = (req + ALIGN_SIZE - 1) & ~(uint64_t)(ALIGN_SIZE - 1);
    if (req > HEAP_MAX_PAYLOAD) return SHM_ERR_OVERFLOW;

    HeapHeader *hh = core_heap_hdr(h);
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (!heap_extent_valid(h, hh, mapped)) return SHM_ERR_CORRUPT;
    if (hh->used_bytes > hh->heap_size) return SHM_ERR_CORRUPT;
    uint8_t bin = blk_size_to_bin(req);

    for (uint8_t b = bin; b < BIN_COUNT; b++)
    {
        uint64_t cur = hh->free_bins[b];
        uint64_t best = OFFSET_NULL;
        uint64_t best_sz = 0;
        uint64_t remaining = hh->heap_size / (BLK_OVERHEAD + HEAP_MIN_BLOCK) + 1;
        /* Segregated first-fit: stop on the first usable block instead of
         * searching the entire bin for a marginally smaller candidate. */
        while (cur != OFFSET_NULL)
        {
            if (!remaining-- || !free_node_valid(h, cur, b, hh->heap_start + hh->heap_size)) return SHM_ERR_CORRUPT;
            HEAP_FAULT("bin_visit");
            BlockHeader hdr = *BLK_HDR_PTR(h, cur);
            if (!blk_hdr_valid(hdr) || blk_hdr_used(hdr)) return SHM_ERR_CORRUPT;
            uint64_t sz = blk_hdr_size(hdr);
            if (sz < HEAP_MIN_BLOCK || sz > mapped - cur - BLK_OVERHEAD) return SHM_ERR_CORRUPT;
            if (sz >= req)
            {
                best = cur;
                best_sz = sz;
                break;
            }
            cur = BLK_LINKS_PTR(h, cur)->next_off;
        }
        if (best == OFFSET_NULL) continue;

        uint64_t end = hh->heap_start + hh->heap_size;
        if (!bin_links_valid(h, best, b, end)) return SHM_ERR_CORRUPT;
        if (best_sz - req >= BLK_OVERHEAD + HEAP_MIN_BLOCK &&
            !bin_head_valid(h, blk_size_to_bin(best_sz - req - BLK_OVERHEAD), end)) return SHM_ERR_CORRUPT;
        uint64_t consumed = best_sz - req >= BLK_OVERHEAD + HEAP_MIN_BLOCK ? req : best_sz;
        if (BLK_FULL_SIZE(consumed) > hh->heap_size - hh->used_bytes) return SHM_ERR_CORRUPT;
        bin_remove(h, b, best);

        /* 분할: 남은 공간이 오버헤드 + 최솟값 이상이면 split */
        uint64_t leftover = best_sz - req;
        if (leftover >= BLK_OVERHEAD + HEAP_MIN_BLOCK)
        {
            uint8_t abin = blk_size_to_bin(req);
            /* Write an interior remainder header and allocation footer before
             * committing the leading header. Recovery walks committed headers.
             * The old tail footer MUST receive the new remainder size. */
            uint64_t rem_off = BLK_NEXT_OFF(best, req);
            uint64_t rem_sz = leftover - BLK_OVERHEAD;
            uint8_t rbin = blk_size_to_bin(rem_sz);
            __atomic_store_n(BLK_HDR_PTR(h, rem_off), blk_hdr_pack(rem_sz, rbin, 0), __ATOMIC_RELAXED);
            HEAP_FAULT("split_remainder");
            *BLK_FTR_PTR(h, best, req) = blk_ftr_pack(req);
            HEAP_FAULT("split_footer");
            __atomic_store_n(BLK_HDR_PTR(h, best), blk_hdr_pack(req, abin, 1), __ATOMIC_RELEASE);
            HEAP_FAULT("split_commit");
            *BLK_FTR_PTR(h, rem_off, rem_sz) = blk_ftr_pack(rem_sz);
            HEAP_FAULT("split_tail_footer");
            BLK_LINKS_PTR(h, rem_off)->prev_off = OFFSET_NULL;
            BLK_LINKS_PTR(h, rem_off)->next_off = OFFSET_NULL;
            bin_push_front(h, rbin, rem_off);
        }
        else
        {
            /* 분할 불가: 블록 전체 사용 */
            req = best_sz;
            uint8_t abin = blk_size_to_bin(req);
            blk_write(h, best, req, abin, 1);
        }

        hh->used_bytes += BLK_FULL_SIZE(req);
        hh->total_alloc++;
        *out = best + sizeof(BlockHeader); /* payload SHM offset */
        return SHM_OK;
    }
    return SHM_ERR_NOMEM;
}

static int heap_free_mapped_locked(MRedisHandle *h, uint64_t data_off, uint64_t mapped)
{
    if (data_off == OFFSET_NULL) return SHM_OK;

    HeapHeader *hh = core_heap_hdr(h);
    if (!heap_extent_valid(h, hh, mapped)) return SHM_ERR_CORRUPT;
    uint64_t heap_end = hh->heap_start + hh->heap_size;
    if (hh->heap_size < BLK_OVERHEAD + HEAP_MIN_BLOCK || data_off < hh->heap_start + sizeof(BlockHeader) || data_off > heap_end - sizeof(BlockFooter))
    {
        LOG_ERR("heap_free: offset 0x%lx outside heap [0x%lx, 0x%lx)",
                (unsigned long)data_off, (unsigned long)hh->heap_start, (unsigned long)heap_end);
        return SHM_ERR_CORRUPT;
    }
    uint64_t blk_off = data_off - sizeof(BlockHeader);
    if ((blk_off % ALIGN_SIZE) != 0)
    {
        LOG_ERR("heap_free: unaligned block offset 0x%lx", (unsigned long)blk_off);
        return SHM_ERR_CORRUPT;
    }
    BlockHeader hdr = *BLK_HDR_PTR(h, blk_off);

    if (!blk_hdr_valid(hdr))
    {
        LOG_ERR("heap_free: Invalid magic at 0x%lx", (unsigned long)blk_off);
        return SHM_ERR_CORRUPT;
    }
    if (!blk_hdr_used(hdr))
    {
        LOG_WARN("heap_free: Double free at 0x%lx", (unsigned long)blk_off);
        return SHM_ERR;
    }

    uint64_t sz = blk_hdr_size(hdr);
    if (sz < HEAP_MIN_BLOCK || (sz % ALIGN_SIZE) != 0 || sz > heap_end - blk_off - BLK_OVERHEAD)
    {
        LOG_ERR("heap_free: Corrupt block size at 0x%lx (size=%lu)", (unsigned long)blk_off, (unsigned long)sz);
        return SHM_ERR_CORRUPT;
    }
    uint64_t freed_full = BLK_FULL_SIZE(sz);

    if (!heap_block_valid(h, blk_off, heap_end) || hh->used_bytes < freed_full) return SHM_ERR_CORRUPT;
    int rc = coalesce_free_block(h, blk_off, sz, heap_end);
    if (rc != SHM_OK) return rc;
    hh->used_bytes -= freed_full;
    hh->total_free++;
    return SHM_OK;
}

static int heap_free_locked(MRedisHandle *h, uint64_t data_off)
{
    return heap_free_mapped_locked(h, data_off, atomic_load_explicit(&h->size, memory_order_acquire));
}

int ex_heap_free_locked(MRedisHandle *h, uint64_t data_off)
{
    return heap_free_locked(h, data_off);
}

/* ── 파일 백엔드 전용: 힙 확장 ──────────────────────────────
 * heap_mutex 를 호출자(mredis_grow)가 이미 잡고 있는 상태에서 호출된다.
 * 힙 물리 영역은 [heap_start, heap_start+heap_size) 를 항상 블록으로
 * 빈틈없이 타일링하는 불변식을 유지하므로(boundary-tag 방식), 새로
 * 늘어난 [old_heap_end, new_heap_end) 구간을 하나의 새 free 블록으로
 * 기록한 뒤 직전 마지막 블록과 병합을 시도하는 것만으로 충분하다. */
static int heap_extend_locked(MRedisHandle *h, uint64_t add_bytes)
{
    HeapHeader *hh = core_heap_hdr(h);
    uint64_t old_end = hh->heap_start + hh->heap_size;
    int rc = coalesce_free_block(h, old_end, add_bytes - BLK_OVERHEAD, old_end + add_bytes);
    if (rc != SHM_OK) return rc;
    return SHM_OK;
}

/* 파일 백엔드에서 힙 사용률이 임계치 이상이거나(threshold), force 가
 * 참(할당 실패 등으로 즉시 확장이 필요)일 때 mredis_grow() 를 호출한다.
 * heap_mutex 를 호출자가 잡지 않은 상태에서 호출해야 한다
 * (mredis_grow 내부에서 자체적으로 heap_mutex 를 잠근다). */
static int mredis_grow_locked(MRedisHandle *h, uint64_t new_size);

static int maybe_grow_file_backend(MRedisHandle *h, int force)
{
    if (h->backend != MREDIS_BACKEND_FILE) return SHM_ERR_INVAL;
    if (pthread_mutex_lock(&h->map_lock)) return SHM_ERR;
    int lock_status = heap_lock_mapped(h, 0);
    if (lock_status != SHM_OK)
    {
        pthread_mutex_unlock(&h->map_lock);
        return lock_status;
    }
    MRedisHeader *s = core_mredis_hdr(h);
    HeapHeader *hh = core_heap_hdr(h);
    uint64_t current = atomic_load_explicit(&s->mredis_size, memory_order_acquire);
    uint64_t local = atomic_load_explicit(&h->size, memory_order_acquire);
    uint32_t threshold = s->grow_threshold_pct;
    uint32_t step = s->grow_step_pct;
    int rc = SHM_OK;
    if (current < sizeof(MRedisHeader) || current > h->reserve_size || hh->used_bytes > hh->heap_size) rc = mredis_lock_failure();
    else if (force && current > local)
    {
        struct stat st;
        if (fstat(h->fd, &st) || st.st_size < 0 || (uint64_t)st.st_size < current) rc = SHM_ERR;
        else rc = va_extend_map(h, current);
    }
    else if (force || (hh->heap_size && (__uint128_t)hh->used_bytes * 100 / hh->heap_size >= threshold))
    {
        __uint128_t add = (__uint128_t)current * (step ? step : 50) / 100;
        if (add < BLK_OVERHEAD + HEAP_MIN_BLOCK) add = BLK_OVERHEAD + HEAP_MIN_BLOCK;
        if (add > h->reserve_size - current) rc = SHM_ERR_NOMEM;
        else
        {
            HEAP_FAULT("file_grow_attempt");
            rc = mredis_grow_locked(h, current + add);
        }
    }
    heap_unlock(h);
    pthread_mutex_unlock(&h->map_lock);
    return rc;
}
/* Protected commands allocate in an isolated view. Apply the configured FILE
 * growth policy once outside that view after a successful commit. */
void mredis_check_file_growth(MRedisHandle *h)
{
    if (h->backend == MREDIS_BACKEND_FILE) maybe_grow_file_backend(h, 0);
}

/**
 * @brief Robust Mutex 복구 및 힙 상태 사후 감사(Audit)
 * @param h MRedis 엔진 핸들
 * @param mutex_rc pthread_mutex_lock의 리턴 값
 * @return int 복구 및 검증 성공 시 SHM_OK, 실패 시 SHM_ERR_CORRUPT
 */
/* Called with heap_mutex owned and FILE map_lock held by heap_lock_mapped.
 * The mapping has been refreshed after acquiring the possibly abandoned lock.
 * No map/bucket locks may be acquired here.
 * The physical header partition is authoritative after an interrupted commit.
 * Rebuild succeeds only after validating the complete physical partition. */
static int heap_rebuild_locked(MRedisHandle *h)
{
    HeapHeader *hh = core_heap_hdr(h);
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    uint64_t base = core_mredis_hdr(h)->heap_header_offset;
    uint64_t header_bytes = (sizeof(*hh) + ALIGN_SIZE - 1) & ~(uint64_t)(ALIGN_SIZE - 1);
    uint64_t size = hh->heap_size;
    if (heap_rebuild_pending(hh)) size &= ~HEAP_REBUILD_PENDING;
    if (base > mapped || header_bytes > mapped - base || hh->heap_start != base + header_bytes ||
        size < BLK_OVERHEAD + HEAP_MIN_BLOCK || size > mapped - hh->heap_start || hh->used_bytes > size) return SHM_ERR_CORRUPT;
    uint64_t end = hh->heap_start + size;
    uint64_t used = 0;
    /* Validate before changing any free list or footer. Used block footers
     * cannot be interrupted by our commit order and must already match. */
    for (uint64_t off = hh->heap_start; off < end; )
    {
        if (end - off < BLK_OVERHEAD || off % ALIGN_SIZE) return SHM_ERR_CORRUPT;
        BlockHeader header = __atomic_load_n(BLK_HDR_PTR(h, off), __ATOMIC_ACQUIRE);
        uint64_t size = blk_hdr_size(header);
        if (!blk_hdr_valid(header) || size < HEAP_MIN_BLOCK || size % ALIGN_SIZE || size > end - off - BLK_OVERHEAD) return SHM_ERR_CORRUPT;
        if (blk_hdr_used(header))
        {
            BlockFooter footer = *BLK_FTR_PTR(h, off, size);
            if (!blk_ftr_valid(footer) || blk_ftr_size(footer) != size) return SHM_ERR_CORRUPT;
            used += BLK_FULL_SIZE(size);
        }
        off += BLK_FULL_SIZE(size);
    }
    /* After this point an interruption is an ordinary owner death. */
    hh->heap_size = size;
    for (int i = 0; i < BIN_COUNT; i++) hh->free_bins[i] = OFFSET_NULL;
    for (uint64_t off = hh->heap_start; off < end; )
    {
        BlockHeader header = *BLK_HDR_PTR(h, off);
        uint64_t size = blk_hdr_size(header);
        uint8_t bin = blk_size_to_bin(size);
        if (!blk_hdr_used(header))
        {
            blk_write(h, off, size, bin, 0);
            BLK_LINKS_PTR(h, off)->prev_off = OFFSET_NULL;
            BLK_LINKS_PTR(h, off)->next_off = OFFSET_NULL;
            bin_push_front(h, bin, off);
        }
        off += BLK_FULL_SIZE(size);
    }
    hh->used_bytes = used;
    return SHM_OK;
}
int mredis_recover_and_audit(MRedisHandle *h, int mutex_rc)
{
    if (mutex_rc == 0 && !heap_rebuild_pending(core_heap_hdr(h))) return SHM_OK;
    if (mutex_rc != 0 && mutex_rc != EOWNERDEAD) return SHM_ERR_CORRUPT;
    if (heap_rebuild_locked(h) != SHM_OK)
    {
        LOG_ERR("heap recovery failed: refusing corrupted heap; offline recovery required");
        return SHM_ERR_CORRUPT;
    }
    if (mutex_rc == EOWNERDEAD && pthread_mutex_consistent(&core_heap_hdr(h)->heap_mutex)) return SHM_ERR_CORRUPT;
    LOG_WARN("heap owner died: validated physical partition and rebuilt free bins");
    return SHM_OK;
}

/**
 * @brief 힙 전체 메모리 블록 유효성 전수 검증 (Heap Walker)
 * @param h MRedis 엔진 핸들
 * @return int 무결성 통과 시 SHM_OK, 파손 감지 시 SHM_ERR_CORRUPT
 */
int mredis_heap_validate_integrity(MRedisHandle *h)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return SHM_ERR_CORRUPT;
    if (!h) return SHM_ERR_INVAL;
    const int max_try = (h->backend == MREDIS_BACKEND_FILE) ? 8 : 1;
    int locked = 0;
    for (int attempt = 0; attempt < max_try; attempt++)
    {
        if (h->backend == MREDIS_BACKEND_FILE && mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
        if (heap_lock(h) != SHM_OK)
        {
            LOG_ERR("MREDIS [INTEGRITY]: heap 락 획득 실패");
            return SHM_ERR;
        }
        if (h->backend == MREDIS_BACKEND_FILE && core_mredis_hdr(h)->mredis_size > h->size)
        {
            heap_unlock(h);
            continue;
        }
        locked = 1;
        break;
    }
    if (!locked) return SHM_ERR_CORRUPT;

    HeapHeader *hh = core_heap_hdr(h);
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (!heap_extent_valid(h, hh, mapped))
    {
        heap_unlock(h);
        return SHM_ERR_CORRUPT;
    }

    uint64_t current_off = hh->heap_start;
    uint64_t heap_end = hh->heap_start + hh->heap_size;
    uint64_t calculated_used_bytes = 0;
    uint64_t block_count = 0;

    LOG_INFO("MREDIS [INTEGRITY]: 힙 메모리 블록 전수 무결성 검사 시작...");

    uint32_t alive = 0;
    while (current_off < heap_end)
    {
        block_count++;

        if (heap_end - current_off < BLK_OVERHEAD || (current_off % ALIGN_SIZE) != 0)
        {
            LOG_ERR("MREDIS [CORRUPTION DETECTED]: 블록 [%lu] 헤더가 힙 경계를 벗어남. (Offset: %lu)",
                    (unsigned long)block_count, (unsigned long)current_off);
            heap_unlock(h);
            return SHM_ERR_CORRUPT;
        }

        // 1. 블록 헤더 읽기 및 매직 검증
        BlockHeader hdr = *(BlockHeader *)OFF2PTR(h, current_off);

        if (!blk_hdr_valid(hdr))
        {
            LOG_ERR("MREDIS [CORRUPTION DETECTED]: 블록 [%lu] 헤더 매직 파손! (Offset: %lu, raw=0x%016llX)",
                    (unsigned long)block_count, (unsigned long)current_off, (unsigned long long)hdr);
            heap_unlock(h);
            return SHM_ERR_CORRUPT;
        }

        uint64_t blk_sz = blk_hdr_size(hdr);

        // 블록 사이즈 상한선 가드
        if (blk_sz < HEAP_MIN_BLOCK || (blk_sz % ALIGN_SIZE) != 0 || blk_sz > heap_end - current_off - BLK_OVERHEAD)
        {
            LOG_ERR("MREDIS [CORRUPTION DETECTED]: 블록 [%lu] 크기 이상. (Offset: %lu, Size: %lu)",
                    (unsigned long)block_count, (unsigned long)current_off, (unsigned long)blk_sz);
            heap_unlock(h);
            return SHM_ERR_CORRUPT;
        }

        // 2. 풋터 매직 및 대칭성 검사
        BlockFooter ftr = *BLK_FTR_PTR(h, current_off, blk_sz);

        if (!blk_ftr_valid(ftr))
        {
            LOG_ERR("MREDIS [CORRUPTION DETECTED]: 블록 [%lu] 풋터 매직 파손! (Offset: %lu, raw=0x%016llX)",
                    (unsigned long)block_count, (unsigned long)current_off, (unsigned long long)ftr);
            heap_unlock(h);
            return SHM_ERR_CORRUPT;
        }

        if (blk_sz != blk_ftr_size(ftr))
        {
            LOG_ERR("MREDIS [CORRUPTION DETECTED]: 블록 [%lu] 헤더-풋터 크기 불일치. (Header: %lu, Footer: %lu)",
                    (unsigned long)block_count, (unsigned long)blk_sz, (unsigned long)blk_ftr_size(ftr));
            heap_unlock(h);
            return SHM_ERR_CORRUPT;
        }

        // 3. 통계 누적 및 bin 인덱스 유효성
        if (blk_hdr_used(hdr))
        {
            calculated_used_bytes += BLK_FULL_SIZE(blk_sz);
            alive++;
        }
        else
        {
            uint8_t bin_idx = blk_hdr_bin(hdr);
            if (bin_idx >= BIN_COUNT)
            {
                LOG_ERR("MREDIS [CORRUPTION DETECTED]: 프리 블록 [%lu] Bin 인덱스 범위 초과. (Bin: %u)",
                        (unsigned long)block_count, bin_idx);
                heap_unlock(h);
                return SHM_ERR_CORRUPT;
            }
        }

        current_off += BLK_FULL_SIZE(blk_sz);
    }

    // 4. 최종 누적 실측치와 헤더 메타데이터 비교 검증
    if (hh->used_bytes != calculated_used_bytes)
    {
        LOG_WARN("MREDIS [INTEGRITY WARN]: 힙 헤더의 사용량 필드 불일치. (Header: %lu, 실측치: %lu) -> 동기화 수행.",
                 (unsigned long)hh->used_bytes, (unsigned long)calculated_used_bytes);
        hh->used_bytes = calculated_used_bytes;
    }

    LOG_INFO("MREDIS [INTEGRITY PASS]: 총 %lu개 물리 블록 검증 완료. 오염 없음.[ALIVE:%u]", (unsigned long)block_count, alive);
    heap_unlock(h);
    return SHM_OK;
}

/* ── 공개 heap API (SHM: robust mutex / FILE: robust pthread) ── */
/* FILE: 헤더 mredis_size 가 로컬 매핑보다 크면 stale → unlock 후 resync */
static int file_mapping_stale_locked(MRedisHandle *h)
{
    if (h->backend != MREDIS_BACKEND_FILE) return 0;
    uint64_t need = atomic_load_explicit(&core_mredis_hdr(h)->mredis_size, memory_order_acquire);
    uint64_t local = atomic_load_explicit(&h->size, memory_order_acquire);
    if (need > local) return 1;
    return 0;
}

uint64_t heap_alloc(MRedisHandle *h, uint64_t size)
{
#ifdef MREDIS_TEST_FAULTS
    HEAP_FAULT("allocation_request");
    if (command_lock_error == SHM_ERR_NOMEM) return OFFSET_NULL;
#endif
    /* FILE: resync → lock → (stale 이면 unlock+재시도) 로
     * 다른 프로세스 grow 와의 레이스 창을 닫는다.
     * lock 보유 중 map_lock 을 잡지 않아 grow 와 데드락 없음. */
    const int max_try = (h->backend == MREDIS_BACKEND_FILE) ? 8 : 1;
    uint64_t off = OFFSET_NULL;

    for (int attempt = 0; attempt < max_try; attempt++)
    {
        if (h->backend == MREDIS_BACKEND_FILE && mredis_resync_mapping(h) != SHM_OK) return OFFSET_NULL;

        if (heap_lock(h) != SHM_OK) return OFFSET_NULL;

        if (file_mapping_stale_locked(h))
        {
            heap_unlock(h);
            continue;
        }

        /* The heap lock pins this mapping throughout allocation and rollback. */
        uint64_t alloc_mapped = atomic_load_explicit(&h->size, memory_order_acquire);
        int rc = heap_alloc_locked(h, size, &off);
        if (rc != SHM_OK && rc != SHM_ERR_NOMEM)
        {
            heap_unlock(h);
            if (rc == SHM_ERR_CORRUPT) mredis_lock_failure();
            return OFFSET_NULL;
        }
        if (rc == SHM_ERR_NOMEM && h->fd == -1 && size > h->journal_requested) h->journal_requested = size;
        if (rc == SHM_OK && h->fd == -1) h->journal_allocated = 1;
        if (rc == SHM_OK) HEAP_FAULT("allocation_commit");
        uint64_t return_mapped = atomic_load_explicit(&h->size, memory_order_acquire);
        if (off != OFFSET_NULL && (off > return_mapped || size > return_mapped - off))
        {
            if (heap_free_mapped_locked(h, off, alloc_mapped) != SHM_OK) mredis_lock_failure();
            heap_unlock(h);
            return OFFSET_NULL;
        }
        HeapHeader *hh = core_heap_hdr(h);
        int proactive = off != OFFSET_NULL && h->backend == MREDIS_BACKEND_FILE && hh->heap_size &&
                        (__uint128_t)hh->used_bytes * 100 / hh->heap_size >= core_mredis_hdr(h)->grow_threshold_pct;
        heap_unlock(h);

        if (off != OFFSET_NULL)
        {
            /* The committed allocation remains valid if speculative growth fails. */
            if (proactive) maybe_grow_file_backend(h, 0);
            HEAP_FAULT("allocation_return");
            return off;
        }

        /* Only a valid but exhausted heap may trigger FILE growth. */
        if (rc != SHM_ERR_NOMEM || h->backend != MREDIS_BACKEND_FILE) break;

        if (maybe_grow_file_backend(h, 1) != SHM_OK) break;
    }
    return off;
}

int heap_free(MRedisHandle *h, uint64_t data)
{
    if (data == OFFSET_NULL) return SHM_OK;

    const int max_try = (h->backend == MREDIS_BACKEND_FILE) ? 8 : 1;
    int mapping_rc = SHM_OK;
    int prior_error = command_lock_error;
    for (int attempt = 0; attempt < max_try; attempt++)
    {
        if (h->backend == MREDIS_BACKEND_FILE)
        {
            mapping_rc = mredis_resync_mapping(h);
            if (mapping_rc == SHM_ERR_CORRUPT) return mredis_lock_failure();
            if (mapping_rc != SHM_OK) continue;
        }
        int lock_status = heap_lock(h);
        if (lock_status != SHM_OK) return lock_status;

        if (file_mapping_stale_locked(h))
        {
            heap_unlock(h);
            continue;
        }

        /* free 대상이 매핑 밖이면 포기 (언더플로·손상 오프셋 방어) */
        uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
        if (data < sizeof(BlockHeader) || data >= mapped)
        {
            heap_unlock(h);
            LOG_ERR("heap_free: offset 0x%lx outside mapping size 0x%lx",
                    (unsigned long)data, (unsigned long)mapped);
            return SHM_ERR_INVAL;
        }

        int ret = heap_free_locked(h, data);
        heap_unlock(h);
        if (ret == SHM_ERR_CORRUPT) return mredis_lock_failure();
        if (ret == SHM_OK) command_lock_error = prior_error;
        return ret;
    }
    return mapping_rc != SHM_OK ? mapping_rc : SHM_ERR;
}

/* ── 레이아웃 계산 ───────────────────────────────────────── */
static void calc_layout(uint64_t sz, uint32_t hash_table_size, uint64_t *ob, uint64_t *ohh,
                        uint64_t *ohs, uint64_t *ohsz)
{
    uint64_t off = (sizeof(MRedisHeader) + 7ULL) & ~7ULL;
    *ob = off;
    off += (uint64_t)hash_table_size * sizeof(BucketEntry);
    off = (off + 7ULL) & ~7ULL;
    *ohh = off;
    off += sizeof(HeapHeader);
    off = (off + 7ULL) & ~7ULL;
    *ohs = off;
    *ohsz = (off < sz) ? (sz - off) : 0;
    LOG_INFO("레이아웃: bucket=0x%lx heap_hdr=0x%lx heap=%lu MB",
             (unsigned long)*ob, (unsigned long)*ohh, (unsigned long)((*ohsz) >> 20));
}

static int heap_init_region(MRedisHandle *h, uint64_t hs, uint64_t hsz)
{
    HeapHeader *hh = core_heap_hdr(h);

    /* SHM: robust pthread / FILE: robust pthread - 통합 래퍼 */
    if (robust_mutex_init(&hh->heap_mutex) != SHM_OK) return SHM_ERR;

    for (int i = 0; i < BIN_COUNT; i++)
        hh->free_bins[i] = OFFSET_NULL;

    hh->heap_start = hs;
    hh->heap_size = hsz;
    hh->total_alloc = hh->total_free = hh->used_bytes = 0;

    /* 힙 전체를 하나의 free 블록으로 */
    uint64_t payload = hsz - BLK_OVERHEAD;
    uint8_t bin = blk_size_to_bin(payload);

    *BLK_HDR_PTR(h, hs) = blk_hdr_pack(payload, bin, 0);
    *BLK_FTR_PTR(h, hs, payload) = blk_ftr_pack(payload);
    BLK_LINKS_PTR(h, hs)->prev_off = OFFSET_NULL;
    BLK_LINKS_PTR(h, hs)->next_off = OFFSET_NULL;
    hh->free_bins[bin] = hs;

    LOG_INFO("Packed-Header Heap 초기화 완료 (%lu MB, overhead=%zuB/blk)", (unsigned long)(hsz >> 20), BLK_OVERHEAD);
    return SHM_OK;
}

/* mutex_attr_ps_robust 는 mredis_mtx_init 으로 통합됨 */

MRedisHandle *mredis_create(const char *name, uint64_t size, uint32_t hash_table_size, int backend)
{
    return mredis_create_format(name, size, hash_table_size, backend, MREDIS_FORMAT_VERSION);
}

MRedisHandle *mredis_create_format(const char *name, uint64_t size, uint32_t hash_table_size, int backend, unsigned version)
{
    if (version != MREDIS_FORMAT_VERSION && version != MREDIS_JOURNAL_VERSION) return NULL;
    if (!name || !name[0] || hash_table_size == 0) return NULL;
    if (backend != MREDIS_BACKEND_SHM && backend != MREDIS_BACKEND_FILE) return NULL;
    LOG_INFO("mredis_create: %s %lu MB hashcnt(0x%X) backend=%s", name, (unsigned long)(size >> 20), hash_table_size,
             backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM");
    uint64_t ps = page_size();
    if (size > (uint64_t)INT64_MAX - ps) return NULL;
    if (size < (16ULL << 20)) size = 16ULL << 20;
    size = page_align_up(size);

    uint64_t bo, hho, hs, hsz;
    calc_layout(size, hash_table_size, &bo, &hho, &hs, &hsz);
    if (hsz < BLK_OVERHEAD + HEAP_MIN_BLOCK)
    {
        LOG_ERR("mredis_create: size %lu too small for hash_table_size=%u", (unsigned long)size, hash_table_size);
        errno = EINVAL;
        return NULL;
    }

    int fd;
    if (backend == MREDIS_BACKEND_FILE)
    {
        fd = open(name, O_CREAT | O_EXCL | O_RDWR, 0644);
        if (fd < 0)
        {
            LOG_ERR("open: %s", strerror(errno));
            return NULL;
        }
        /* 디스크 블록 실제 확보. tmpfs 기반 SHM 과 달리 일반 파일시스템은
         * 스파스 홀 상태로 남겨두면 이후 쓰기 시점에 단편화/지연 ENOSPC 가
         * 발생할 수 있어 posix_fallocate 로 미리 실블록을 할당한다.
         * 일부 파일시스템(NFS 등)은 미지원이므로 ftruncate 로 폴백한다. */
        int alloc_err = posix_fallocate(fd, 0, (off_t)size);
        if (alloc_err != 0)
        {
            LOG_WARN("posix_fallocate 실패, ftruncate 로 폴백: %s", strerror(alloc_err));
            if (ftruncate(fd, (off_t)size) < 0)
            {
                LOG_ERR("ftruncate: %s", strerror(errno));
                close(fd);
                unlink(name);
                return NULL;
            }
        }
    }
    else
    {
        fd = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0666);
        if (fd < 0)
        {
            LOG_ERR("shm_open: %s", strerror(errno));
            return NULL;
        }
        if (ftruncate(fd, (off_t)size) < 0)
        {
            close(fd);
            shm_unlink(name);
            return NULL;
        }
    }

    uint64_t reserve_size = 0;
    uint64_t map_size = size;
    void *base = va_reserve_and_map(fd, &map_size, &reserve_size);
    if (base == MAP_FAILED)
    {
        close(fd);
        if (backend == MREDIS_BACKEND_FILE) unlink(name);
        else shm_unlink(name);
        return NULL;
    }
    size = map_size;
    memset(base, 0, size);

    MRedisHandle *h = (MRedisHandle *)calloc(1, sizeof(MRedisHandle));
    if (!h)
    {
        munmap(base, reserve_size);
        close(fd);
        if (backend == MREDIS_BACKEND_FILE) unlink(name);
        else shm_unlink(name);
        return NULL;
    }
    h->base = base;
    h->fd = fd;
    h->size = size;
    h->reserve_size = reserve_size;
    h->backend = backend;
    h->name = strdup(name);
    if (!h->name || pthread_mutex_init(&h->map_lock, NULL) != 0)
    {
        free(h->name);
        free(h);
        munmap(base, reserve_size);
        close(fd);
        if (backend == MREDIS_BACKEND_FILE) unlink(name);
        else shm_unlink(name);
        return NULL;
    }
    if (pthread_mutex_init(&h->out_lock, NULL) != 0)
    {
        pthread_mutex_destroy(&h->map_lock);
        free(h->name);
        free(h);
        munmap(base, reserve_size);
        close(fd);
        if (backend == MREDIS_BACKEND_FILE) unlink(name);
        else shm_unlink(name);
        return NULL;
    }

    calc_layout(size, hash_table_size, &bo, &hho, &hs, &hsz);
    if (hsz < BLK_OVERHEAD + HEAP_MIN_BLOCK)
    {
        mredis_close_nosync(h);
        mredis_destroy(name, backend);
        return NULL;
    }

    MRedisHeader *s = (MRedisHeader *)base;
    s->mredis_size = size;
    s->bucket_offset = bo;
    s->heap_header_offset = hho;
    s->hash_table_size = (uint32_t)hash_table_size;
    s->version = MREDIS_FORMAT_VERSION;
    s->backend = (uint32_t)backend;
    s->grow_threshold_pct = 80;
    s->grow_step_pct = 50;
    s->initialized = 0;

    BucketEntry *bk = (BucketEntry *)((uint8_t *)base + bo);
    for (uint32_t i = 0; i < (uint32_t)hash_table_size; i++)
    {
        bk[i].head_offset = OFFSET_NULL;
        if (robust_mutex_init(&bk[i].mutex) != SHM_OK)
        {
            for (uint32_t j = 0; j < i; j++) pthread_mutex_destroy(&bk[j].mutex);
            mredis_close_nosync(h);
            mredis_destroy(name, backend);
            return NULL;
        }
    }

    if (heap_init_region(h, hs, hsz) != SHM_OK || hash_field_dict_init(h) != SHM_OK)
    {
        mredis_close_nosync(h);
        mredis_destroy(name, backend);
        return NULL;
    }
    s = core_mredis_hdr(h);
    s->version = version;
    h->journaled = version == MREDIS_JOURNAL_VERSION;
    if (h->journaled && journal_view_probe(h))
    {
        LOG_ERR("mredis_create: journal admission or private page copy unavailable");
        mredis_close_nosync(h);
        mredis_destroy(name, backend);
        return NULL;
    }
    s->initialized = 1;

    /* SHM(tmpfs)과 달리 실제 디스크 파일이므로, 크래시로 인한 초기
     * 레이아웃 유실 방지를 위해 생성 직후 동기 flush 한다. */
    if (backend == MREDIS_BACKEND_FILE) msync(base, size, MS_SYNC);

    LOG_INFO("mredis_create 완료 ver=%u backend=%s", s->version, backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM");
    return h;
}

MRedisHandle *mredis_open(const char *name, int backend)
{
    if (!name || !name[0]) return NULL;
    if (backend != MREDIS_BACKEND_SHM && backend != MREDIS_BACKEND_FILE) return NULL;
    int fd = (backend == MREDIS_BACKEND_FILE)
                 ? open(name, O_RDWR, 0644)
                 : shm_open(name, O_RDWR, 0666);
    if (fd < 0)
    {
        LOG_ERR("mredis_open: %s", strerror(errno));
        return NULL;
    }
    JOURNAL_GUARD(admission);
    if (journal_enter_fd(fd, &admission, 0))
    {
        close(fd);
        return NULL;
    }
    struct stat st;
    if (fstat(fd, &st) < 0)
    {
        LOG_ERR("fstat: %s", strerror(errno));
        close(fd);
        return NULL;
    }
    if (!S_ISREG(st.st_mode) || st.st_size < (off_t)sizeof(MRedisHeader))
    {
        close(fd);
        return NULL;
    }
    uint64_t size = (uint64_t)st.st_size;
    uint32_t format;
    if (pread(fd, &format, sizeof(format), offsetof(MRedisHeader, version)) != sizeof(format))
    {
        close(fd);
        return NULL;
    }
    if (format == MREDIS_JOURNAL_VERSION)
    {
        uint64_t logical;
        if (pread(fd, &logical, sizeof(logical), 0) != sizeof(logical) || logical > size ||
            logical < sizeof(MRedisHeader) || logical % page_size())
        {
            close(fd);
            return NULL;
        }
        size = logical;
    }
    uint64_t reserve_size = 0;
    void *base = va_reserve_and_map(fd, &size, &reserve_size);
    if (base == MAP_FAILED)
    {
        close(fd);
        return NULL;
    }
    MRedisHeader *opened = (MRedisHeader *)base;
    uint64_t hdr_size = atomic_load_explicit(&opened->mredis_size, memory_order_acquire);
    if (opened->initialized != 1 || (opened->version != 6 && opened->version != MREDIS_FORMAT_VERSION && opened->version != MREDIS_JOURNAL_VERSION) ||
        opened->backend != (uint32_t)backend || opened->hash_table_size == 0 ||
        hdr_size < sizeof(MRedisHeader) || hdr_size > reserve_size)
    {
        munmap(base, reserve_size);
        close(fd);
        return NULL;
    }
    uint64_t exp_bo = (sizeof(MRedisHeader) + 7ULL) & ~7ULL;
    uint64_t exp_hho = (exp_bo + (uint64_t)opened->hash_table_size * sizeof(BucketEntry) + 7ULL) & ~7ULL;
    uint64_t exp_hs = (exp_hho + sizeof(HeapHeader) + 7ULL) & ~7ULL;
    if (opened->bucket_offset != exp_bo || opened->heap_header_offset != exp_hho ||
        hdr_size < exp_hs + BLK_OVERHEAD + HEAP_MIN_BLOCK)
    {
        munmap(base, reserve_size);
        close(fd);
        return NULL;
    }
    /* 헤더에 기록된 mredis_size 가 파일보다 크면 (다른 프로세스가 grow) 확장 매핑 */
    if (hdr_size > size)
    {
        if (fstat(fd, &st) || st.st_size < 0 || (uint64_t)st.st_size < hdr_size)
        {
            munmap(base, reserve_size);
            close(fd);
            return NULL;
        }
        uint64_t ps = page_size();
        if (hdr_size > UINT64_MAX - (ps - 1))
        {
            munmap(base, reserve_size);
            close(fd);
            return NULL;
        }
        uint64_t ext_size = page_align_up(hdr_size);
        if (ext_size > reserve_size)
        {
            munmap(base, reserve_size);
            close(fd);
            return NULL;
        }
        void *at = (uint8_t *)base + size;
        if (ext_size > size && mmap(at, ext_size - size, PROT_READ | PROT_WRITE,
                 MAP_SHARED | MAP_FIXED, fd, (off_t)size) == MAP_FAILED)
        {
            LOG_ERR("open: 확장분 MAP_FIXED 실패");
            munmap(base, reserve_size);
            close(fd);
            return NULL;
        }
        size = ext_size;
    }
    if (opened->version >= MREDIS_FORMAT_VERSION &&
        (!opened->pad || opened->pad % _Alignof(HashFieldDictionary) || (uint64_t)opened->pad < exp_hs || (uint64_t)opened->pad > size || sizeof(HashFieldDictionary) > size - (uint64_t)opened->pad))
    {
        munmap(base, reserve_size);
        close(fd);
        return NULL;
    }
    MRedisHandle *h = (MRedisHandle *)calloc(1, sizeof(MRedisHandle));
    if (!h)
    {
        munmap(base, reserve_size);
        close(fd);
        return NULL;
    }
    h->journaled = opened->version == MREDIS_JOURNAL_VERSION;
    h->base = base;
    h->fd = fd;
    h->size = size;
    h->reserve_size = reserve_size;
    h->backend = backend;
    h->name = strdup(name);
    if (!h->name || pthread_mutex_init(&h->map_lock, NULL) != 0)
    {
        free(h->name);
        free(h);
        munmap(base, reserve_size);
        close(fd);
        return NULL;
    }
    if (pthread_mutex_init(&h->out_lock, NULL) != 0)
    {
        pthread_mutex_destroy(&h->map_lock);
        free(h->name);
        free(h);
        munmap(base, reserve_size);
        close(fd);
        return NULL;
    }
    if (heap_lock(h) != SHM_OK)
    {
        mredis_close_nosync(h);
        return NULL;
    }
    HeapHeader *hh = core_heap_hdr(h);
    int valid_heap = hh->heap_start == exp_hs && hh->heap_size >= BLK_OVERHEAD + HEAP_MIN_BLOCK &&
                     hh->heap_size <= h->size - exp_hs;
    heap_unlock(h);
    if (!valid_heap)
    {
        mredis_close_nosync(h);
        return NULL;
    }
    LOG_INFO("mredis_open: %s %lu MB backend=%s reserve=%lu TiB",
             name, (unsigned long)(size >> 20), backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM",
             (unsigned long)(reserve_size >> 40));
    return h;
}

void mredis_close_nosync(MRedisHandle *h)
{
    if (h)
    {
        if (h->name) free(h->name);
        mredis_output_destroy(h);
        pthread_mutex_destroy(&h->map_lock);
        if (h->base && h->reserve_size) munmap(h->base, h->reserve_size);
        close(h->fd);
        free(h);
    }
}

void mredis_close(MRedisHandle *h)
{
    if (h)
    {
        if (h->backend == MREDIS_BACKEND_FILE && h->base && h->size)
        {
            if (msync(h->base, h->size, MS_SYNC) < 0) LOG_WARN("mredis_close: msync 실패: %s", strerror(errno));
        }
        mredis_close_nosync(h);
    }
}
void mredis_destroy(const char *name, int backend)
{
    if (backend == MREDIS_BACKEND_FILE) unlink(name);
    else
        shm_unlink(name);
}

int mredis_sync(MRedisHandle *h, int async)
{
    if (!h || !h->base) return SHM_ERR_INVAL;
    if (h->backend != MREDIS_BACKEND_FILE)
    {
        LOG_WARN("mredis_sync: SHM 백엔드는 명시적 flush 대상이 아님 (무시)");
        return SHM_OK;
    }
    if (msync(h->base, h->size, async ? MS_ASYNC : MS_SYNC) < 0)
    {
        LOG_ERR("mredis_sync: msync 실패: %s", strerror(errno));
        return SHM_ERR;
    }
    return SHM_OK;
}

void mredis_set_grow_policy(MRedisHandle *h, uint32_t threshold_pct, uint32_t step_pct)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return;
    if (!h) return;
    if (h->backend != MREDIS_BACKEND_FILE)
    {
        LOG_WARN("mredis_set_grow_policy: SHM 백엔드는 자동 확장 대상이 아님 (무시)");
        return;
    }
    if (threshold_pct == 0 || threshold_pct > 100) threshold_pct = 80;
    if (step_pct == 0) step_pct = 50;

    MRedisHeader *s = core_mredis_hdr(h);
    if (heap_lock(h) != SHM_OK) return;
    s->grow_threshold_pct = threshold_pct;
    s->grow_step_pct = step_pct;
    heap_unlock(h);
    LOG_INFO("mredis_set_grow_policy: threshold=%u%% step=%u%%", threshold_pct, step_pct);
}

/* 파일을 new_size 로 확장. base 고정 - MAP_FIXED 로 꼬리만 활성 매핑.
 * 호출자는 heap 락을 잡지 않은 상태에서 호출.
 */
/* map_lock -> heap_mutex are held by both manual and automatic growth. */
static int mredis_grow_locked(MRedisHandle *h, uint64_t new_size)
{
    MRedisHeader *s = core_mredis_hdr(h);
    uint64_t target = new_size;
    if (s->mredis_size > target) target = s->mredis_size;

    HeapHeader *hh = core_heap_hdr(h);
    if (!heap_extent_valid(h, hh, s->mredis_size)) return mredis_lock_failure();

    if (target <= s->mredis_size && target <= h->size)
    {
        return SHM_OK;
    }

    if (target > h->reserve_size)
    {
        LOG_ERR("mredis_grow: target %lu > VA reserve %lu",
                (unsigned long)target, (unsigned long)h->reserve_size);
        return SHM_ERR;
    }

    uint64_t alignment = page_size();
    if (target > UINT64_MAX - (alignment - 1)) return SHM_ERR_OVERFLOW;
    target = page_align_up(target);
    if (target > h->reserve_size) return SHM_ERR_NOMEM;
    int allocation_error = posix_fallocate(h->fd, 0, (off_t)target);
    if (allocation_error != 0)
    {
        LOG_WARN("mredis_grow: posix_fallocate 실패, ftruncate 폴백: %s", strerror(allocation_error));
        if (ftruncate(h->fd, (off_t)target) < 0)
        {
            LOG_ERR("mredis_grow: ftruncate 실패: %s", strerror(errno));
            return SHM_ERR;
        }
    }

    uint64_t old_file_size = s->mredis_size;

    /* 1) 로컬 매핑 확장 - 아직 헤더 mredis_size 는 올리지 않음.
	 *    다른 프로세스가 미완성 grow 를 보지 않도록 publish 는 맨 마지막. */
    if (va_extend_map(h, target) != SHM_OK)
    {
        return SHM_ERR;
    }

    /* 2) 힙 free-list / heap_size 를 새 구간에 맞춤 */
    uint64_t cur_heap_end = hh->heap_start + hh->heap_size;
    if (cur_heap_end < target)
    {
        uint64_t add_bytes = target - cur_heap_end;
        if (add_bytes >= BLK_OVERHEAD + HEAP_MIN_BLOCK && heap_extend_locked(h, add_bytes) != SHM_OK) return mredis_lock_failure();
    }

    /* 3) 로컬 페이지 반영 후, 공유 헤더에 크기 publish
	 *    (이 시점부터 타 프로세스 resync 가 새 구간을 신뢰할 수 있음) */
    msync(h->base, h->size, MS_ASYNC);
    s = core_mredis_hdr(h);
    atomic_store_explicit(&s->mredis_size, target, memory_order_release);

    LOG_INFO("mredis_grow: %lu MB -> %lu MB (+%lu MB)",
             old_file_size >> 20, target >> 20,
             (target > old_file_size ? (target - old_file_size) : 0) >> 20);

    return SHM_OK;
}


int mredis_grow(MRedisHandle *h, uint64_t new_size)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return SHM_ERR_CORRUPT;
    if (!h || h->backend != MREDIS_BACKEND_FILE) return SHM_ERR_INVAL;
    if (pthread_mutex_lock(&h->map_lock)) return SHM_ERR;
    int lock_status = heap_lock_mapped(h, 0);
    if (lock_status != SHM_OK)
    {
        pthread_mutex_unlock(&h->map_lock);
        return lock_status;
    }
    uint64_t current = h->size;
    int rc;
    if (new_size <= current || new_size - current < BLK_OVERHEAD + HEAP_MIN_BLOCK) rc = SHM_ERR_INVAL;
    else
        rc = mredis_grow_locked(h, new_size);
    heap_unlock(h);
    pthread_mutex_unlock(&h->map_lock);
    return rc;
}

static int mapping_failure(int rc, const char *message)
{
    LOG_ERR("mredis_resync_mapping: %s", message);
    command_lock_error = rc;
    return rc;
}

/* Caller owns map_lock; heap ownership is optional. Never acquire heap here. */
static int refresh_file_mapping_locked(MRedisHandle *h)
{
    uint64_t need = atomic_load_explicit(&core_mredis_hdr(h)->mredis_size, memory_order_acquire);
    if (need < sizeof(MRedisHeader) || need > INT64_MAX) return mapping_failure(SHM_ERR_CORRUPT, "invalid shared mapping size");
    if (need <= atomic_load_explicit(&h->size, memory_order_acquire)) return SHM_OK;
    struct stat st;
    int rc;
    do {
        rc = fstat(h->fd, &st);
    } while (rc < 0 && errno == EINTR);
    if (rc < 0) return mapping_failure(SHM_ERR, "cannot stat backing file");
    if (st.st_size < 0 || (uint64_t)st.st_size < need) return mapping_failure(SHM_ERR_CORRUPT, "backing file smaller than published mapping");
    if (need > h->reserve_size) return mapping_failure(SHM_ERR, "local address reservation exhausted");
    if (va_extend_map(h, need) != SHM_OK) return mapping_failure(SHM_ERR, "mapping extension failed");
    return SHM_OK;
}

/* Atomic acquire observes fully initialized heap pages published by grow.
 * map_lock serializes local MAP_FIXED extensions; base never moves.
 * Every caller must stop before following offsets if resync fails. */
int mredis_resync_mapping(MRedisHandle *h)
{
    if (!h) return SHM_ERR_INVAL;
    if (h->backend != MREDIS_BACKEND_FILE) return SHM_OK;
    HEAP_FAULT("resync_enter");
    uint64_t local = atomic_load_explicit(&h->size, memory_order_acquire);
    if (!h->base || local < sizeof(MRedisHeader)) return mapping_failure(SHM_ERR_CORRUPT, "invalid local mapping");
    uint64_t need = atomic_load_explicit(&core_mredis_hdr(h)->mredis_size, memory_order_acquire);
    if (need < sizeof(MRedisHeader) || need > INT64_MAX) return mapping_failure(SHM_ERR_CORRUPT, "invalid shared mapping size");
    if (need <= local) return SHM_OK;
    if (pthread_mutex_lock(&h->map_lock)) return mapping_failure(SHM_ERR, "map lock failed");
    int rc = refresh_file_mapping_locked(h);
    pthread_mutex_unlock(&h->map_lock);
    return rc;
}

int mredis_memory_stats(MRedisHandle *h, MRedisMemoryStats *stats)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return SHM_ERR_CORRUPT;
    if (!h || !stats) return SHM_ERR_INVAL;
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR;
    int lock_status = heap_lock(h);
    if (lock_status != SHM_OK) return lock_status;
    MRedisHeader *s = core_mredis_hdr(h);
    HeapHeader *hh = core_heap_hdr(h);
    int rc = SHM_ERR_CORRUPT;
    memset(stats, 0, sizeof(*stats));
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (!heap_extent_valid(h, hh, mapped) || hh->used_bytes > hh->heap_size) goto done;
    stats->store_size = s->mredis_size;
    stats->heap_size = hh->heap_size;
    stats->used_bytes = hh->used_bytes;
    stats->total_alloc = hh->total_alloc;
    stats->total_free = hh->total_free;
    stats->version = s->version;
    stats->buckets = s->hash_table_size;
    stats->grow_threshold_pct = s->grow_threshold_pct;
    stats->grow_step_pct = s->grow_step_pct;
    uint64_t end = hh->heap_start + hh->heap_size;
    uint64_t remaining = hh->heap_size / (BLK_OVERHEAD + HEAP_MIN_BLOCK) + 1;
    for (unsigned i = 0; i < BIN_COUNT; i++)
    {
        uint64_t off = hh->free_bins[i];
        while (off != OFFSET_NULL)
        {
            if (!remaining-- || off < hh->heap_start || off % ALIGN_SIZE || off > end || end - off < BLK_OVERHEAD) goto done;
            BlockHeader block = *BLK_HDR_PTR(h, off);
            uint64_t size = blk_hdr_size(block);
            if (!blk_hdr_valid(block) || blk_hdr_used(block) || blk_hdr_bin(block) != i || size < HEAP_MIN_BLOCK || size > end - off - BLK_OVERHEAD) goto done;
            if (stats->free_payload_bytes > hh->heap_size - size) goto done;
            stats->free_payload_bytes += size;
            stats->free_blocks++;
            if (size > stats->largest_free_block) stats->largest_free_block = size;
            off = BLK_LINKS_PTR(h, off)->next_off;
        }
    }
    if (stats->free_blocks > (hh->heap_size - hh->used_bytes) / BLK_OVERHEAD || stats->free_payload_bytes != hh->heap_size - hh->used_bytes - stats->free_blocks * BLK_OVERHEAD) goto done;
    rc = SHM_OK;
done:
    heap_unlock(h);
    return rc;
}

void mredis_dump_stats(MRedisHandle *h)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return;
    if (!h) return;
    if (heap_lock(h) != SHM_OK) return;
    MRedisHeader *s = core_mredis_hdr(h);
    HeapHeader *hh = core_heap_hdr(h);
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (!heap_extent_valid(h, hh, mapped) || hh->used_bytes > hh->heap_size)
    {
        heap_unlock(h);
        mredis_lock_failure();
        return;
    }
    fprintf(stderr,
            "=== MREDIS 통계 (ver%u, backend=%s) ===\n  크기=%lu MB  버킷=0x%x\n"
            "  힙=%lu MB  사용=%lu KB  잔여=%lu MB\n  alloc/free=%lu/%lu\n"
            "  자동확장(파일전용): threshold=%u%% step=%u%%\n",
            s->version, s->backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM",
            s->mredis_size >> 20, s->hash_table_size,
            hh->heap_size >> 20, hh->used_bytes >> 10,
            (hh->heap_size - hh->used_bytes) >> 20,
            hh->total_alloc, hh->total_free,
            s->grow_threshold_pct, s->grow_step_pct);
    fprintf(stderr, "Free Memory Status(HeapOffset:%lu) (HeapSize:%lu)\n", hh->heap_start, hh->heap_size);
    uint64_t end = hh->heap_start + hh->heap_size;
    uint64_t remaining = hh->heap_size / (BLK_OVERHEAD + HEAP_MIN_BLOCK) + 1;
    for (int i = 0; i < BIN_COUNT; i++)
    {
        uint64_t offset = hh->free_bins[i];
        while (offset != OFFSET_NULL)
        {
            if (!remaining-- || offset < hh->heap_start || offset % ALIGN_SIZE || offset > end || end - offset < BLK_OVERHEAD) goto corrupt;
            BlockHeader hdr = *BLK_HDR_PTR(h, offset);
            uint64_t size = blk_hdr_size(hdr);
            if (!blk_hdr_valid(hdr) || blk_hdr_used(hdr) || blk_hdr_bin(hdr) != i || size < HEAP_MIN_BLOCK || size > end - offset - BLK_OVERHEAD) goto corrupt;
            fprintf(stderr, "\toffset : %8lu size : %6lu\n",
                    offset, blk_hdr_size(hdr));
            offset = BLK_LINKS_PTR(h, offset)->next_off;
        }
    }
    heap_unlock(h);
    return;
corrupt:
    heap_unlock(h);
    mredis_lock_failure();
}

/* ── 버킷 ────────────────────────────────────────────────── */
static int bucket_chain_valid(MRedisHandle *h, BucketEntry *bk)
{
    uint64_t cur = bk->head_offset;
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || cur % _Alignof(NameEntry) ||
            !mredis_data_range_valid(h, cur, sizeof(NameEntry))) return 0;
        NameEntry *entry = OFF2PTR(h, cur);
        if (!mredis_data_range_valid(h, entry->key_offset, entry->key_len)) return 0;
        cur = entry->next_offset;
    }
    return 1;
}

int bucket_lock_mapped(MRedisHandle *h, uint32_t idx)
{
    if (!h || idx >= core_mredis_hdr(h)->hash_table_size) return SHM_ERR_INVAL;
    BucketEntry *bk = core_get_bucket(h, idx);
    int rc = pthread_mutex_lock(&bk->mutex);
    if (!rc)
    {
        int mapping_rc = mredis_resync_mapping(h);
        if (mapping_rc != SHM_OK) pthread_mutex_unlock(&bk->mutex);
        return mapping_rc;
    }
    if (rc == EOWNERDEAD)
    {
        /* A linked NameEntry does not prove that its typed data finished
         * updating. Without a transaction log, never guess consistency. */
        pthread_mutex_unlock(&bk->mutex);
        LOG_ERR("bucket[%u] owner died: offline recovery required", idx);
    }
    else LOG_ERR("bucket[%u] lock failed rc=%d", idx, rc);
    return mredis_lock_failure();
}

int bucket_lock(MRedisHandle *h, uint32_t idx)
{
    int rc = bucket_lock_mapped(h, idx);
    if (rc != SHM_OK) return rc;
    if (bucket_chain_valid(h, core_get_bucket(h, idx))) return SHM_OK;
    bucket_unlock(h, idx);
    return mredis_lock_failure();
}

void bucket_unlock(MRedisHandle *h, uint32_t idx)
{
    BucketEntry *bk = core_get_bucket(h, idx);
    pthread_mutex_unlock(&bk->mutex);
}

static uint64_t bucket_search(MRedisHandle *h, BucketEntry *bk, const void *key, uint32_t klen, uint32_t tf, uint64_t *op, int *rc)
{
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t limit = mapped / sizeof(NameEntry);
    uint64_t walked = 0;
    MRedisChainGuard guard = {0};
    uint64_t prev = OFFSET_NULL, cur = bk->head_offset;
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || walked++ >= limit || (cur % ALIGN_SIZE) != 0 || cur < start || cur > mapped || sizeof(NameEntry) > mapped - cur)
        {
            *rc = mredis_lock_failure();
            if (op) *op = OFFSET_NULL;
            return OFFSET_NULL;
        }
        NameEntry *ne = (NameEntry *)OFF2PTR(h, cur);
        if (ne->next_offset == cur || (ne->next_offset != OFFSET_NULL && (ne->next_offset % ALIGN_SIZE ||
            !mredis_data_range_valid(h, ne->next_offset, sizeof(NameEntry)))) ||
            (ne->key_len > 0 && (ne->key_offset == OFFSET_NULL || ne->key_offset < start || ne->key_offset > mapped || ne->key_len > mapped - ne->key_offset)))
        {
            *rc = mredis_lock_failure();
            if (op) *op = OFFSET_NULL;
            return OFFSET_NULL;
        }
        if (ne->key_len == klen &&
            (klen == 0 || memcmp(OFF2PTR(h, ne->key_offset), key, klen) == 0) &&
            (tf == 0 || ne->type == tf))
        {
            if (op) *op = prev;
            return cur;
        }
        prev = cur;
        cur = ne->next_offset;
    }
    if (op) *op = prev;
    return OFFSET_NULL;
}

uint64_t bucket_find_locked(MRedisHandle *h, BucketEntry *bk, const void *key, uint32_t len, uint32_t type, uint64_t *prev)
{
    int rc = SHM_OK;
    return bucket_search(h, bk, key, len, type, prev, &rc);
}

int bucket_lookup_locked(MRedisHandle *h, uint32_t idx, const void *key, uint32_t len,
                         uint32_t type, uint64_t *prev, uint64_t *entry)
{
    int rc = SHM_OK;
    *entry = bucket_search(h, core_get_bucket(h, idx), key, len, type, prev, &rc);
    return rc;
}

/* A successful search, including a miss, leaves the bucket locked.
 * A damaged chain releases the bucket before a caller can create a key. */
int bucket_lock_find(MRedisHandle *h, uint32_t idx, const void *key, uint32_t len,
                     uint32_t type, uint64_t *prev, uint64_t *entry)
{
    int rc = bucket_lock_mapped(h, idx);
    if (rc != SHM_OK) return rc;
    rc = bucket_lookup_locked(h, idx, key, len, type, prev, entry);
    if (rc != SHM_OK) bucket_unlock(h, idx);
    return rc;
}

uint64_t bucket_find(MRedisHandle *h, uint32_t idx,
                     const void *key, uint32_t klen,
                     uint32_t tf, uint64_t *op)
{
    uint64_t ne;
    if (bucket_lock_find(h, idx, key, klen, tf, op, &ne) != SHM_OK) return OFFSET_NULL;
    bucket_unlock(h, idx);
    return ne;
}

/* heap_alloc handles FILE resync/growth. If allocating the key fails, return
 * the already allocated NameEntry to the heap; no caller-held heap lock. */
uint64_t nameentry_alloc(MRedisHandle *h, const void *key, uint32_t klen,
                         uint32_t type, uint64_t data_off)
{
    if (klen == 0) return OFFSET_NULL;

    /* heap_alloc() 이 FILE resync·grow 재시도를 담당 */
    uint64_t ne_off = heap_alloc(h, sizeof(NameEntry));
    if (ne_off == OFFSET_NULL) return OFFSET_NULL;
    uint64_t ko = heap_alloc(h, klen);
    if (ko == OFFSET_NULL)
    {
        heap_free(h, ne_off);
        return OFFSET_NULL;
    }

    memcpy(OFF2PTR(h, ko), key, klen);
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    ne->next_offset = OFFSET_NULL;
    ne->key_offset = ko;
    ne->key_len = klen;
    ne->type = type;
    ne->data_offset = data_off;
    return ne_off;
}

void nameentry_free(MRedisHandle *h, uint64_t ne_off)
{
    if (ne_off == OFFSET_NULL) return;
    int prior_error = command_lock_error;
    int attempts = h->backend == MREDIS_BACKEND_FILE ? 8 : 1;
    for (int attempt = 0; attempt < attempts; attempt++)
    {
        /* Coalescing may touch a peer's newly grown tail even for an old key. */
        int rc = mredis_resync_mapping(h);
        if (rc == SHM_ERR_CORRUPT) return;
        if (rc != SHM_OK) continue;
        if (heap_lock(h) != SHM_OK) return;
        if (file_mapping_stale_locked(h))
        {
            heap_unlock(h);
            continue;
        }
        uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
        uint64_t start = core_heap_hdr(h)->heap_start;
        if (ne_off < start || (ne_off % ALIGN_SIZE) != 0 || ne_off > mapped || sizeof(NameEntry) > mapped - ne_off)
        {
            heap_unlock(h);
            mredis_lock_failure();
            return;
        }
        NameEntry *ne = OFF2PTR(h, ne_off);
        rc = ne->key_offset == OFFSET_NULL ? SHM_OK : heap_free_locked(h, ne->key_offset);
        if (rc == SHM_OK) rc = heap_free_locked(h, ne_off);
        heap_unlock(h);
        if (rc == SHM_OK) command_lock_error = prior_error;
        else mredis_lock_failure();
        return;
    }
}
