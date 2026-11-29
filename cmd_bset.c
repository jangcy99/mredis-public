#include "read_snapshot.h"
#include <strings.h>
/*
 * cmd_bset.c - Binary Sorted Set (BSET).
 * Reads and writes own the process-shared robust container mutex.
 * Acquire bucket -> container, then release bucket while the body stays pinned.
 * Refresh FILE mappings after lock waits before following shared offsets.
 * Read replies are copied under the body mutex. The mapping base never moves.
 */

#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "mredis_command.h"
#include "container_lock_hooks.h"
#include "cmd_bset.h"

/* ============================================================
 *  §1  공유 robust mutex 헬퍼 (SHM / FILE 공통)
 * ============================================================ */
/* 오프셋 → 헤더 재해석 (mremap/mmap 교체 후에도 안전) */
static inline BSetHeader *bs_hdr(MRedisHandle *h, uint64_t bh_off)
{
    return (BSetHeader *)OFF2PTR(h, bh_off);
}

/* robust mutex - 프로세스 사망 시 EOWNERDEAD 복구 가능 (rwlock 은 불가/불안정) */
static inline int bs_mutex_init_off(MRedisHandle *h, uint64_t bh_off)
{
    BSetHeader *bh = bs_hdr(h, bh_off);
    pthread_mutexattr_t a;
    if (pthread_mutexattr_init(&a) != 0) return SHM_ERR;
    int rc = pthread_mutexattr_setpshared(&a, PTHREAD_PROCESS_SHARED);
    if (rc == 0) rc = pthread_mutexattr_setrobust(&a, PTHREAD_MUTEX_ROBUST);
    if (rc == 0) rc = pthread_mutex_init(&bh->mutex, &a);
    pthread_mutexattr_destroy(&a);
    return rc == 0 ? SHM_OK : SHM_ERR;
}

static inline int bs_lock_off(MRedisHandle *h, uint64_t bh_off)
{
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    uint64_t start = core_heap_hdr(h)->heap_start;
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (bh_off == OFFSET_NULL || bh_off % 8 || bh_off < start ||
        bh_off > mapped || sizeof(BSetHeader) > mapped - bh_off) return mredis_lock_failure();
    BSetHeader *bh = bs_hdr(h, bh_off);
    CONTAINER_HOOK("BSET_WAIT", h, bh_off);
    int rc = pthread_mutex_lock(&bh->mutex);
    if (!rc)
    {
        CONTAINER_HOOK("BSET_LOCKED", h, bh_off);
        rc = mredis_resync_mapping(h);
        if (rc != SHM_OK) pthread_mutex_unlock(&bh->mutex);
        return rc;
    }
    if (rc == EOWNERDEAD) pthread_mutex_unlock(&bh->mutex);
    return mredis_lock_failure();
}

static inline void bs_unlock_off(MRedisHandle *h, uint64_t bh_off)
{
    BSetHeader *bh = bs_hdr(h, bh_off);
    pthread_mutex_unlock(&bh->mutex);
}

static inline void bs_mutex_destroy_off(MRedisHandle *h, uint64_t bh_off)
{
    BSetHeader *bh = bs_hdr(h, bh_off);
    pthread_mutex_destroy(&bh->mutex);
}

/* Read and write operations both require exclusive ownership. */
static inline int bs_rdlock_off(MRedisHandle *h, uint64_t bh_off)
{
    return bs_lock_off(h, bh_off);
}
static inline int bs_wrlock_off(MRedisHandle *h, uint64_t bh_off)
{
    return bs_lock_off(h, bh_off);
}
static inline void bs_rwlock_destroy_off(MRedisHandle *h, uint64_t bh_off)
{
    bs_mutex_destroy_off(h, bh_off);
}

static inline int bs_rdlock(MRedisHandle *h, BSetHeader *bh)
{
    return bs_lock_off(h, PTR2OFF(h, bh));
}
static inline int bs_wrlock(MRedisHandle *h, BSetHeader *bh)
{
    return bs_lock_off(h, PTR2OFF(h, bh));
}
static inline void bs_unlock(MRedisHandle *h, BSetHeader *bh)
{
    bs_unlock_off(h, PTR2OFF(h, bh));
}

/* ============================================================
 *  §2  BSetEntry 배열 접근자 / 이진 탐색
 * ============================================================ */
static inline BSetEntry *bs_arr(MRedisHandle *h, BSetHeader *bh)
{
    return (BSetEntry *)OFF2PTR(h, bh->array_offset);
}

/* 배열 포인터 안전 확보: 매핑 stale / count 손상 방어
 * 호출 전 BSET mutex 보유 권장. 실패 시 NULL. */
static BSetEntry *bs_arr_checked(MRedisHandle *h, uint64_t bh_off,
                                 uint64_t *out_count, uint64_t *out_cap)
{
    /* A peer may grow unrelated regions. Refresh only regions we will use. */
    if (bh_off > h->size || sizeof(BSetHeader) > h->size - bh_off)
    {
        if (mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (bh_off > h->size || sizeof(BSetHeader) > h->size - bh_off) return NULL;
    }

    BSetHeader *bh = bs_hdr(h, bh_off);
    if (!bh) return NULL;
    if (bh->array_offset == OFFSET_NULL || bh->array_offset == 0) return NULL;
    if (bh->capacity == 0 || bh->count > bh->capacity) return NULL;

    if (bh->capacity > SIZE_MAX / sizeof(BSetEntry) || bh->array_offset % _Alignof(BSetEntry)) return NULL;
    uint64_t bytes = bh->capacity * sizeof(BSetEntry);
    if (!mredis_data_range_valid(h, bh->array_offset, bytes))
    {
        if (h->backend != MREDIS_BACKEND_FILE || mredis_resync_mapping(h) != SHM_OK) return NULL;
        if (!mredis_data_range_valid(h, bh->array_offset, bytes)) return NULL;
    }
    if (out_count) *out_count = bh->count;
    if (out_cap) *out_cap = bh->capacity;
    return (BSetEntry *)OFF2PTR(h, bh->array_offset);
}

/* score 보다 크거나 같은 첫 번째 인덱스 (arr==NULL 또는 n==0 안전) */
static uint64_t bs_lower_bound(const BSetEntry *arr, uint64_t n,
                               uint64_t score)
{
    if (!arr || n == 0) return 0;
    uint64_t lo = 0, hi = n;
    while (lo < hi)
    {
        uint64_t mid = lo + (hi - lo) / 2;
        if (arr[mid].score < score) lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* score 보다 큰 첫 번째 인덱스 */
static uint64_t bs_upper_bound(const BSetEntry *arr, uint64_t n,
                               uint64_t score)
{
    if (!arr || n == 0) return 0;
    uint64_t lo = 0, hi = n;
    while (lo < hi)
    {
        uint64_t mid = lo + (hi - lo) / 2;
        if (arr[mid].score <= score) lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* ============================================================
 *  §3  BSetHeader 생명주기
 * ============================================================ */
static int bset_create_locked(MRedisHandle *h, BucketEntry *bk,
                              const void *key, uint32_t klen, uint64_t *out)
{
    uint64_t bh_off = heap_alloc(h, sizeof(BSetHeader));
    if (bh_off == OFFSET_NULL) return SHM_ERR_NOMEM;

    BSetHeader *bh = bs_hdr(h, bh_off);
    memset(bh, 0, sizeof(BSetHeader));
    int rc = bs_mutex_init_off(h, bh_off);
    if (rc != SHM_OK)
    {
        heap_free(h, bh_off);
        return rc;
    }

    uint64_t arr_off = heap_alloc(h, BSET_CHUNK * sizeof(BSetEntry));
    if (arr_off == OFFSET_NULL)
    {
        bs_rwlock_destroy_off(h, bh_off);
        heap_free(h, bh_off);
        return SHM_ERR_NOMEM;
    }
    /* heap_alloc 이 매핑을 바꿨을 수 있음 → 재해석 */
    bh = bs_hdr(h, bh_off);
    memset(OFF2PTR(h, arr_off), 0, BSET_CHUNK * sizeof(BSetEntry));
    bh->array_offset = arr_off;
    bh->count = 0;
    bh->capacity = BSET_CHUNK;

    uint64_t ne_off = nameentry_alloc(h, key, klen, ENTRY_BSET, bh_off);
    if (ne_off == OFFSET_NULL)
    {
        bh = bs_hdr(h, bh_off);
        heap_free(h, arr_off);
        bs_rwlock_destroy_off(h, bh_off);
        heap_free(h, bh_off);
        return SHM_ERR_NOMEM;
    }
    CONTAINER_HOOK("BSET_LOOKUP", h, bh_off);
    rc = bs_lock_off(h, bh_off);
    if (rc != SHM_OK)
    {
        nameentry_free(h, ne_off);
        heap_free(h, arr_off);
        bs_rwlock_destroy_off(h, bh_off);
        heap_free(h, bh_off);
        return rc;
    }
    ((NameEntry *)OFF2PTR(h, ne_off))->next_offset = bk->head_offset;
    bk->head_offset = ne_off;
    *out = bh_off;
    return SHM_OK;
}

/* The bucket pins the NameEntry and body until the body mutex is owned.
 * Synchronize again after each potentially blocking lock before following offsets. */
int bset_acquire(MRedisHandle *h, const void *key, uint32_t klen, int create, uint64_t *out)
{
    if (!h || !out || !key || !klen) return SHM_ERR_INVAL;
    *out = OFFSET_NULL;
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    uint32_t index = mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size;
    uint64_t entry;
    BucketEntry *bucket = core_get_bucket(h, index);
    int rc = bucket_lock_find(h, index, key, klen, 0, NULL, &entry);
    if (rc != SHM_OK) return rc;
    if (entry == OFFSET_NULL && create)
    {
        rc = bset_create_locked(h, bucket, key, klen, out);
        bucket_unlock(h, index);
        if (rc == SHM_OK) CONTAINER_HOOK("BSET_READY", h, *out);
        return rc;
    }
    if (entry == OFFSET_NULL) rc = SHM_ERR_NOT_FOUND;
    if (rc == SHM_OK)
    {
        NameEntry *name = OFF2PTR(h, entry);
        if (name->type != ENTRY_BSET) rc = SHM_ERR_KEY_EXISTS;
        else
        {
            *out = name->data_offset;
            CONTAINER_HOOK("BSET_LOOKUP", h, *out);
            rc = bs_lock_off(h, *out);
        }
    }
    bucket_unlock(h, index);
    if (rc == SHM_OK) CONTAINER_HOOK("BSET_READY", h, *out);
    return rc;
}

void bset_release(MRedisHandle *h, uint64_t offset)
{
    bs_unlock_off(h, offset);
}

/* Borrowed diagnostic pointer only. Command paths use bset_acquire instead. */
BSetHeader *core_bset_get(MRedisHandle *h, const void *key, uint32_t klen)
{
    if (mredis_resync_mapping(h) != SHM_OK) return NULL;
    uint32_t index = mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size;
    uint64_t entry;
    if (bucket_lock_find(h, index, key, klen, ENTRY_BSET, NULL, &entry) != SHM_OK) return NULL;
    BSetHeader *body = entry != OFFSET_NULL ? bs_hdr(h, ((NameEntry *)OFF2PTR(h, entry))->data_offset) : NULL;
    bucket_unlock(h, index);
    return body;
}

/* ============================================================
 *  §4  배열 확장 / 축소 (wrlock 구간 내 호출)
 * ============================================================ */
static int bs_grow(MRedisHandle *h, uint64_t bh_off)
{
    BSetHeader *bh = bs_hdr(h, bh_off);
    if (!bs_arr_checked(h, bh_off, NULL, NULL) ||
        bh->capacity > SIZE_MAX / sizeof(BSetEntry) - BSET_CHUNK) return SHM_ERR_CORRUPT;
    uint64_t new_cap = bh->capacity + BSET_CHUNK;
    uint64_t count = bh->count;
    uint64_t old_arr = bh->array_offset;
    uint64_t new_off = heap_alloc(h, new_cap * sizeof(BSetEntry));
    if (new_off == OFFSET_NULL) return SHM_ERR_NOMEM;

    bh = bs_hdr(h, bh_off);
    memcpy(OFF2PTR(h, new_off), OFF2PTR(h, old_arr), count * sizeof(BSetEntry));
    memset((BSetEntry *)OFF2PTR(h, new_off) + count, 0,
           (new_cap - count) * sizeof(BSetEntry));

    bh->array_offset = new_off;
    bh->capacity = new_cap;
    heap_free(h, old_arr);
    return SHM_OK;
}

static void bs_shrink_if_needed(MRedisHandle *h, uint64_t bh_off)
{
    BSetHeader *bh = bs_hdr(h, bh_off);
    if (bh->capacity <= BSET_CHUNK) return;
    if (bh->count >= bh->capacity / 2) return;

    if (!bs_arr_checked(h, bh_off, NULL, NULL)) return;
    uint64_t new_cap = bh->capacity / 2;
    if (new_cap < BSET_CHUNK) new_cap = BSET_CHUNK;
    if (new_cap <= bh->count) return;

    uint64_t count = bh->count;
    uint64_t old_arr = bh->array_offset;
    uint64_t new_off = heap_alloc(h, new_cap * sizeof(BSetEntry));
    if (new_off == OFFSET_NULL) return;

    bh = bs_hdr(h, bh_off);
    memcpy(OFF2PTR(h, new_off), OFF2PTR(h, old_arr),
           count * sizeof(BSetEntry));
    bh->array_offset = new_off;
    bh->capacity = new_cap;
    heap_free(h, old_arr);
}

/* ============================================================
 *  §5  단일 score 삽입/갱신 (wrlock 구간 내 호출)
 *
 *  [전략 2] Append Fast-Path:
 *    조건: count > 0  &&  score > arr[count-1].score
 *    → 배열 끝에 바로 추가, memmove 없음, O(1)
 *    시계열 단조 증가 입력에서 memmove 비용 완전 제거.
 *
 *  일반 경로: lower_bound 탐색 + memmove
 *
 *  반환: 1=신규, 0=갱신, 음수=에러
 * ============================================================ */
/* The header mutex pins the array; grow can replace its offset. */
static int bs_insert_one(MRedisHandle *h, uint64_t bh_off,
                         uint64_t score,
                         const void *val, uint32_t vlen)
{
    uint64_t cnt = 0, cap = 0;
    BSetEntry *arr = bs_arr_checked(h, bh_off, &cnt, &cap);
    if (!arr) return SHM_ERR_CORRUPT;
    BSetHeader *bh = bs_hdr(h, bh_off);

    /* ── 동일 score 존재 확인 (fast check: 마지막 원소) ── */
    if (cnt > 0 && arr[cnt - 1].score == score)
    {
        uint64_t old_vo = arr[cnt - 1].offset;
        uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
        if (vo == OFFSET_NULL) return SHM_ERR_NOMEM;
        if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
        arr = bs_arr_checked(h, bh_off, &cnt, &cap);
        if (!arr)
        {
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        arr[cnt - 1].offset = vo;
        arr[cnt - 1].vlen = vlen;
        heap_free(h, old_vo);
        return 0;
    }

    /* ── [전략 2] Append Fast-Path ── */
    if (cnt == 0 || score > arr[cnt - 1].score)
    {
        if (cnt >= cap)
        {
            int r = bs_grow(h, bh_off);
            if (r != SHM_OK) return r;
            arr = bs_arr_checked(h, bh_off, &cnt, &cap);
            if (!arr) return SHM_ERR_CORRUPT;
        }
        uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
        if (vo == OFFSET_NULL) return SHM_ERR_NOMEM;
        if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
        arr = bs_arr_checked(h, bh_off, &cnt, &cap);
        if (!arr || cnt >= cap)
        {
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        bh = bs_hdr(h, bh_off);
        arr[cnt].score = score;
        arr[cnt].offset = vo;
        arr[cnt].vlen = vlen;
        bh->count = cnt + 1;
        return 1;
    }

    /* ── 일반 경로: 이진 탐색 + memmove ── */
    uint64_t pos = bs_lower_bound(arr, cnt, score);

    if (pos < cnt && arr[pos].score == score)
    {
        uint64_t old_vo = arr[pos].offset;
        uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
        if (vo == OFFSET_NULL) return SHM_ERR_NOMEM;
        if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
        arr = bs_arr_checked(h, bh_off, &cnt, &cap);
        if (!arr || pos >= cnt)
        {
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        arr[pos].offset = vo;
        arr[pos].vlen = vlen;
        heap_free(h, old_vo);
        return 0;
    }

    if (cnt >= cap)
    {
        int r = bs_grow(h, bh_off);
        if (r != SHM_OK) return r;
        arr = bs_arr_checked(h, bh_off, &cnt, &cap);
        if (!arr) return SHM_ERR_CORRUPT;
    }
    uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
    if (vo == OFFSET_NULL) return SHM_ERR_NOMEM;
    if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);
    arr = bs_arr_checked(h, bh_off, &cnt, &cap);
    if (!arr || cnt >= cap)
    {
        heap_free(h, vo);
        return SHM_ERR_CORRUPT;
    }
    bh = bs_hdr(h, bh_off);

    if (pos < cnt) memmove(&arr[pos + 1], &arr[pos], (cnt - pos) * sizeof(BSetEntry));
    arr[pos].score = score;
    arr[pos].offset = vo;
    arr[pos].vlen = vlen;
    bh->count = cnt + 1;
    return 1;
}

/* ============================================================
 *  §6  응답 배열 빌더 (rdlock / wrlock 구간 모두 사용)
 * ============================================================ */

static int bs_append_pair_snapshot(ReadSnapshot *snapshot, MRedisHandle *h, s_replyObject *arr,
                                   const BSetEntry *e)
{
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (e->vlen > 0 && (e->offset == OFFSET_NULL || e->offset > mapped || e->vlen > mapped - e->offset)) return SHM_ERR_CORRUPT;
    char sbuf[24];
    int sl = snprintf(sbuf, sizeof(sbuf), "%llu",
                      (unsigned long long)e->score);
    s_replyObject *rs = rs_string(snapshot, sbuf, (size_t)(sl > 0 ? sl : 0));
    const char *vp = (e->vlen > 0)
                         ? (const char *)OFF2PTR(h, e->offset)
                         : "";
    s_replyObject *rv = rs_string(snapshot, vp, e->vlen);
    if (!rs || !rv || rs_append(snapshot, arr, rs) != SHM_OK || rs_append(snapshot, arr, rv) != SHM_OK)
    {
        rs_discard(rs);
        rs_discard(rv);
        return SHM_ERR_NOMEM;
    }
    return SHM_OK;
}

/* ============================================================
 *  §7  BSET  key score value [score value …]
 *  [wrlock] 신규=1, 갱신=0 per pair
 * ============================================================ */
s_replyObject *cmd_bset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4 || (argc - 2) % 2 != 0) return reply_error(h, SHM_ERR_ARGC, "usage: BSET key score value [score value ...]");

    const void *key = args[1]->ptr;
    uint32_t klen = args[1]->len;
    if (klen == 0) return reply_error(h, SHM_ERR_INVAL, "key 비어있음");

    uint64_t score = 0;
    for (size_t i = 2; i < argc; i += 2)
        if (mredis_arg_u64(args[i], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");

    uint64_t bh_off;
    int rc = bset_acquire(h, key, klen, 1, &bh_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));

    int64_t added = 0;
    for (uint32_t i = 2; i + 1 < argc; i += 2)
    {
        mredis_arg_u64(args[i], &score);
        int r = bs_insert_one(h, bh_off, score,
                              args[i + 1]->ptr, args[i + 1]->len);
        if (r < 0)
        {
            bs_unlock_off(h, bh_off);
            return reply_error(h, r, mredis_strerror(r));
        }
        if (r == 1) added++;
    }

    bs_unlock_off(h, bh_off);
    return reply_integer(h, added);
}

/* ============================================================
 *  §8  BGET  key score
 *  [rdlock] 복수 독자 동시 진입 가능
 * ============================================================ */
/* Returns a pinned read header; caller releases the container lock. */
static BSetHeader *bs_read_acquire(MRedisHandle *h, const void *key, uint32_t len)
{
    uint64_t offset;
    int rc = bset_acquire(h, key, len, 0, &offset);
    if (rc != SHM_OK)
    {
        if (rc != SHM_ERR_NOT_FOUND && rc != SHM_ERR_KEY_EXISTS) mredis_lock_failure();
        return NULL;
    }
    return OFF2PTR(h, offset);
}

s_replyObject *cmd_bget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 3) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: BGET key score"));

    uint64_t score;
    if (mredis_arg_u64(args[2], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    BSetHeader *bh = bs_read_acquire(h, args[1]->ptr, args[1]->len);
    if (!bh) return rs_finish(h, &snapshot, rs_nil(&snapshot));

    uint64_t bh_off = PTR2OFF(h, bh);
    uint64_t cnt = 0;
    BSetEntry *arr = bs_arr_checked(h, bh_off, &cnt, NULL);
    if (!arr)
    {
        bs_unlock_off(h, bh_off);
        return rs_finish(h, &snapshot, rs_nil(&snapshot));
    }
    uint64_t pos = bs_lower_bound(arr, cnt, score);
    if (pos >= cnt || arr[pos].score != score)
    {
        bs_unlock_off(h, bh_off);
        return rs_finish(h, &snapshot, rs_nil(&snapshot));
    }
    BSetEntry *found = &arr[pos];
    uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
    if (found->vlen > 0 && (found->offset == OFFSET_NULL || found->offset > mapped || found->vlen > mapped - found->offset))
    {
        bs_unlock_off(h, bh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "bset value outside store"));
    }
    const char *vp = found->vlen > 0
                         ? (const char *)OFF2PTR(h, found->offset)
                         : "";
    s_replyObject *rep = rs_string(&snapshot, vp, found->vlen);
    bs_unlock_off(h, bh_off);
    return rs_finish(h, &snapshot, rep);
}

/* ============================================================
 *  §9  BDEL  key score [score …]
 *  [wrlock]
 * ============================================================ */
s_replyObject *cmd_bdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: BDEL key score [score ...]");

    uint64_t score = 0;
    for (size_t i = 2; i < argc; i += 1)
        if (mredis_arg_u64(args[i], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");

    uint64_t bh_off;
    int rc = bset_acquire(h, args[1]->ptr, args[1]->len, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    int64_t removed = 0;

    for (uint32_t a = 2; a < argc; a++)
    {
        mredis_arg_u64(args[a], &score);
        uint64_t cnt = 0, cap = 0;
        BSetEntry *arr = bs_arr_checked(h, bh_off, &cnt, &cap);
        if (!arr)
        {
            bs_unlock_off(h, bh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "bset array invalid");
        }
        uint64_t pos = bs_lower_bound(arr, cnt, score);
        if (pos >= cnt || arr[pos].score != score) continue;

        uint64_t vo = arr[pos].offset;
        heap_free(h, vo);

        arr = bs_arr_checked(h, bh_off, &cnt, &cap);
        if (!arr)
        {
            bs_unlock_off(h, bh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "bset array invalid after free");
        }
        BSetHeader *bh = bs_hdr(h, bh_off);
        if (pos + 1 < cnt) memmove(&arr[pos], &arr[pos + 1], (cnt - pos - 1) * sizeof(BSetEntry));
        bh->count = cnt - 1;
        removed++;
    }

    bs_shrink_if_needed(h, bh_off);
    bs_unlock_off(h, bh_off);
    return reply_integer(h, removed);
}

/* ============================================================
 *  §10  BRANGE  key start stop
 *  [rdlock] 스냅샷 후 lock-free 탐색, 복사
 * ============================================================ */
s_replyObject *bset_rank_range(MRedisHandle *h, string_t *args[], uint32_t argc, int strict_type)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 4) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: BRANGE key start stop"));

    int64_t start, stop;
    if (mredis_arg_i64(args[2], &start) || mredis_arg_i64(args[3], &stop)) return reply_error(h, SHM_ERR_PARSE, "invalid rank");

    uint64_t bh_off;
    int rc = bset_acquire(h, args[1]->ptr, args[1]->len, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND || (!strict_type && rc == SHM_ERR_KEY_EXISTS)) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    BSetHeader *bh = bs_hdr(h, bh_off);

    uint64_t cnt_r = 0;
    BSetEntry *earr = bs_arr_checked(h, bh_off, &cnt_r, NULL);
    if (!earr)
    {
        bs_unlock(h, bh);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "invalid sorted set array"));
    }
    if (cnt_r == 0)
    {
        bs_unlock(h, bh);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }

    int64_t len = (int64_t)cnt_r;
    if (start < 0) start = len + start;
    if (stop < 0) stop = len + stop;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop)
    {
        bs_unlock(h, bh);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }

    int64_t need = stop - start + 1;
    s_replyObject *arr = rs_array(&snapshot, (size_t)(need * 2));
    if (!arr)
    {
        bs_unlock(h, bh);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM)));
    }

    for (int64_t i = start; i <= stop; i++)
    {
        int pair_rc = bs_append_pair_snapshot(&snapshot, h, arr, &earr[i]);
        if (pair_rc != SHM_OK)
        {
            rs_discard(arr);
            bs_unlock(h, bh);
            return rs_finish(h, &snapshot, rs_error(&snapshot, pair_rc, mredis_strerror(pair_rc)));
        }
    }
    bs_unlock(h, bh);
    return rs_finish(h, &snapshot, arr);
}

/* ============================================================
 *  §11  BRANGEBYSCORE  key min max [LIMIT offset count]
 *  [rdlock] 스냅샷 후 lock-free 탐색
 * ============================================================ */
s_replyObject *bset_score_range(MRedisHandle *h, string_t *args[], uint32_t argc, int reverse, int strict_type)
{
    READ_SNAPSHOT(snapshot);
    if (argc < 4) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: BRANGEBYSCORE key min max [LIMIT offset count]"));

    uint64_t mn, mx;
    if (mredis_arg_u64(args[reverse ? 3 : 2], &mn) || mredis_arg_u64(args[reverse ? 2 : 3], &mx)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    int64_t loff = 0, lcnt = -1;
    if (mredis_arg_limit(args, argc, &loff, &lcnt)) return reply_error(h, SHM_ERR_PARSE, "invalid LIMIT");

    if (mn > mx) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    uint64_t bh_off;
    int rc = bset_acquire(h, args[1]->ptr, args[1]->len, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND || (!strict_type && rc == SHM_ERR_KEY_EXISTS)) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    BSetHeader *bh = bs_hdr(h, bh_off);

    uint64_t cnt = 0;
    BSetEntry *earr = bs_arr_checked(h, bh_off, &cnt, NULL);
    if (!earr)
    {
        bs_unlock_off(h, bh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "invalid sorted set array"));
    }
    uint64_t lo = bs_lower_bound(earr, cnt, mn);
    uint64_t hi = bs_upper_bound(earr, cnt, mx);
    if (lo >= hi)
    {
        bs_unlock_off(h, bh_off);
        return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    }

    uint64_t skip = loff > 0 ? (uint64_t)loff : 0;
    uint64_t take = hi - lo > skip ? hi - lo - skip : 0;
    if (lcnt >= 0 && take > (uint64_t)lcnt) take = (uint64_t)lcnt;
    s_replyObject *arr = rs_array(&snapshot, (size_t)take * 2);
    if (!arr)
    {
        bs_unlock_off(h, bh_off);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM)));
    }

    for (uint64_t j = 0; j < take; j++)
    {
        uint64_t i = reverse ? hi - 1 - skip - j : lo + skip + j;
        int pair_rc = bs_append_pair_snapshot(&snapshot, h, arr, &earr[i]);
        if (pair_rc != SHM_OK)
        {
            rs_discard(arr);
            bs_unlock(h, bh);
            return rs_finish(h, &snapshot, rs_error(&snapshot, pair_rc, mredis_strerror(pair_rc)));
        }
    }
    bs_unlock(h, bh);
    return rs_finish(h, &snapshot, arr);
}

s_replyObject *cmd_brange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bset_rank_range(h, args, argc, 0);
}

s_replyObject *cmd_brangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bset_score_range(h, args, argc, 0, 0);
}

s_replyObject *cmd_brevrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bset_score_range(h, args, argc, 1, 0);
}

/* ============================================================
 *  §12  BCARD  key
 *  [rdlock] count 단순 읽기 - 스냅샷 후 즉시 unlock
 * ============================================================ */
s_replyObject *cmd_bcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: BCARD key");
    BSetHeader *bh = bs_read_acquire(h, args[1]->ptr, args[1]->len);
    if (!bh) return reply_integer(h, 0);
    int64_t cnt = (int64_t)bh->count;
    bs_unlock(h, bh);
    return reply_integer(h, cnt);
}

/* ============================================================
 *  §13  BRANK  key score
 *  [rdlock] 스냅샷 후 lock-free 이진 탐색
 * ============================================================ */
s_replyObject *cmd_brank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: BRANK key score");

    uint64_t score;
    if (mredis_arg_u64(args[2], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    BSetHeader *bh = bs_read_acquire(h, args[1]->ptr, args[1]->len);
    if (!bh) return reply_nil(h);

    uint64_t bh_off = PTR2OFF(h, bh);
    uint64_t cnt = 0;
    BSetEntry *arr = bs_arr_checked(h, bh_off, &cnt, NULL);
    if (!arr)
    {
        bs_unlock_off(h, bh_off);
        return reply_nil(h);
    }
    uint64_t pos = bs_lower_bound(arr, cnt, score);
    int found = (pos < cnt && arr[pos].score == score);
    bs_unlock_off(h, bh_off);
    return found ? reply_integer(h, (int64_t)pos) : reply_nil(h);
}

/* ============================================================
 *  §14  BCOUNT  key min max
 *  [rdlock] 스냅샷 후 lock-free 이진 탐색
 * ============================================================ */
s_replyObject *cmd_bcount(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: BCOUNT key min max");

    uint64_t mn, mx;
    if (mredis_arg_u64(args[2], &mn) || mredis_arg_u64(args[3], &mx)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    if (mn > mx) return reply_integer(h, 0);

    BSetHeader *bh = bs_read_acquire(h, args[1]->ptr, args[1]->len);
    if (!bh) return reply_integer(h, 0);

    uint64_t bh_off = PTR2OFF(h, bh);
    uint64_t cnt = 0;
    BSetEntry *arr = bs_arr_checked(h, bh_off, &cnt, NULL);
    if (!arr)
    {
        bs_unlock_off(h, bh_off);
        return reply_integer(h, 0);
    }
    uint64_t lo = bs_lower_bound(arr, cnt, mn);
    uint64_t hi = bs_upper_bound(arr, cnt, mx);
    bs_unlock_off(h, bh_off);
    return reply_integer(h, (int64_t)(hi >= lo ? hi - lo : 0));
}

/* ============================================================
 *  §15  BPOPMIN / BPOPMAX  key [count]
 *  [wrlock]
 * ============================================================ */
static s_replyObject *bpop_impl(MRedisHandle *h, string_t *args[],
                                uint32_t argc, int from_min)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, from_min ? "usage: BPOPMIN key [count]" : "usage: BPOPMAX key [count]");

    int64_t count = 1;
    if (argc >= 3)
    {
        if (mredis_arg_i64(args[2], &count)) return reply_error(h, SHM_ERR_PARSE, "invalid count");
        if (count <= 0) return reply_error(h, SHM_ERR_INVAL, "count > 0 필요");
    }

    uint64_t bh_off;
    int rc = bset_acquire(h, args[1]->ptr, args[1]->len, 0, &bh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    uint64_t cnt = 0;
    BSetEntry *earr = bs_arr_checked(h, bh_off, &cnt, NULL);
    if (!earr)
    {
        bs_unlock_off(h, bh_off);
        return reply_error(h, SHM_ERR_CORRUPT, "bset array invalid");
    }
    if ((uint64_t)count > cnt) count = (int64_t)cnt;
    if ((uint64_t)count > SIZE_MAX / 2 / sizeof(s_replyObject *))
    {
        bs_unlock_off(h, bh_off);
        return reply_error(h, SHM_ERR_OVERFLOW, "pop reply too large");
    }

    s_replyObject *arr = reply_array(h, (size_t)(count * 2));
    if (!arr)
    {
        bs_unlock_off(h, bh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    /* Build the entire response before deleting any selected value. */
    for (int64_t i = 0; i < count; i++)
    {
        uint64_t idx = from_min ? (uint64_t)i : cnt - 1 - (uint64_t)i;
        uint64_t mapped = atomic_load_explicit(&h->size, memory_order_acquire);
        if (earr[idx].vlen && (earr[idx].offset == OFFSET_NULL ||
            earr[idx].offset > mapped || earr[idx].vlen > mapped - earr[idx].offset))
        {
            reply_free(arr);
            bs_unlock_off(h, bh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "bset value invalid");
        }
        char sbuf[24];
        int sl = snprintf(sbuf, sizeof(sbuf), "%llu",
                          (unsigned long long)earr[idx].score);
        s_replyObject *rs = reply_string(h, sbuf, (size_t)(sl > 0 ? sl : 0));
        const char *vp = earr[idx].vlen > 0
                             ? (const char *)OFF2PTR(h, earr[idx].offset)
                             : "";
        s_replyObject *rv = reply_string(h, vp, earr[idx].vlen);
        if (!rs || !rv || reply_array_append(arr, rs) != SHM_OK)
        {
            reply_free(rs);
            reply_free(rv);
            reply_free(arr);
            bs_unlock_off(h, bh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        if (reply_array_append(arr, rv) != SHM_OK)
        {
            reply_free(rv);
            reply_free(arr);
            bs_unlock_off(h, bh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
    }
    for (int64_t i = 0; i < count; i++)
    {
        uint64_t idx = from_min ? (uint64_t)i : cnt - 1 - (uint64_t)i;
        heap_free(h, earr[idx].offset);
    }
    if (from_min && cnt > (uint64_t)count) memmove(earr, earr + count, (cnt - (uint64_t)count) * sizeof(BSetEntry));
    bs_hdr(h, bh_off)->count = cnt - (uint64_t)count;
    bs_shrink_if_needed(h, bh_off);
    bs_unlock_off(h, bh_off);
    return arr;
}

s_replyObject *cmd_bpopmin(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bpop_impl(h, args, argc, 1);
}
s_replyObject *cmd_bpopmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bpop_impl(h, args, argc, 0);
}

/* ============================================================
 *  §16  BDROP  key
 *  [bucket -> container, then unlink]
 * ============================================================ */
s_replyObject *cmd_bdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: BDROP key");
    const void *key = args[1]->ptr;
    uint32_t klen = args[1]->len;

    uint32_t idx = mredis_hash(key, klen) % ((MRedisHeader *)(h->base))->hash_table_size;
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_BSET, &prev, &ne_off) != SHM_OK) return reply_error(h, SHM_ERR_CORRUPT, "store lock failed; offline recovery required");
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return reply_error(h, SHM_ERR_NOT_FOUND, mredis_strerror(SHM_ERR_NOT_FOUND));
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t bh_off = ne->data_offset;

    if (bs_wrlock_off(h, bh_off) != SHM_OK)
    {
        bucket_unlock(h, idx);
        return reply_error(h, SHM_ERR_CORRUPT, "BSET lock failed; offline recovery required");
    }

    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else
        ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    {
        uint64_t cnt = 0;
        BSetEntry *arr = bs_arr_checked(h, bh_off, &cnt, NULL);
        BSetHeader *bh = bs_hdr(h, bh_off);
        uint64_t arr_off = bh->array_offset;
        if (arr)
        {
            for (uint64_t i = 0; i < cnt; i++)
            {
                if (arr[i].offset != OFFSET_NULL) heap_free(h, arr[i].offset);
            }
        }
        if (arr_off != OFFSET_NULL && arr_off != 0) heap_free(h, arr_off);
    }
    bs_unlock_off(h, bh_off);
    bs_rwlock_destroy_off(h, bh_off);
    heap_free(h, bh_off);
    return reply_ok(h);
}

/* ── ENTRY_BSET drop ────────────────────────────────────────
 *  ① bucket lock → NameEntry 제거 → bucket unlock
 *  ② BSetHeader.mutex lock → 모든 BSetEntry value 해제 → unlock
 *  ③ BSetHeader + 배열 힙 해제
 * ─────────────────────────────────────────────────────────── */
int drop_bset(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx = mredis_hash(key, klen) % ((MRedisHeader *)(h->base))->hash_table_size;
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_BSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t bh_off = ne->data_offset;

    if (bs_wrlock_off(h, bh_off) != SHM_OK)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }

    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else
        ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    {
        uint64_t cnt = 0;
        BSetEntry *arr = bs_arr_checked(h, bh_off, &cnt, NULL);
        BSetHeader *bh = bs_hdr(h, bh_off);
        uint64_t arr_off = bh->array_offset;
        if (arr)
        {
            for (uint64_t i = 0; i < cnt; i++)
            {
                if (arr[i].offset != OFFSET_NULL) heap_free(h, arr[i].offset);
            }
        }
        if (arr_off != OFFSET_NULL && arr_off != 0) heap_free(h, arr_off);
    }
    bs_unlock_off(h, bh_off);
    bs_rwlock_destroy_off(h, bh_off);
    heap_free(h, bh_off);

    LOG_TRACE("DEL(BSET): '%.*s'", klen, (const char *)key);
    return SHM_OK;
}

/* Non-destructive maximum-score lookup. */

static s_replyObject *bmax_pair_snapshot(ReadSnapshot *snapshot, MRedisHandle *h, uint64_t score, uint64_t offset, uint32_t length)
{
    if (length && !mredis_data_range_valid(h, offset, length)) return rs_error(snapshot, SHM_ERR_CORRUPT, "maximum record value is outside the store");
    char text[32];
    int count = snprintf(text, sizeof text, "%llu", (unsigned long long)score);
    s_replyObject *result = rs_array(snapshot, 2);
    if (!result) return NULL;
    s_replyObject *number = rs_string(snapshot, text, (size_t)count);
    s_replyObject *value = rs_string(snapshot, length ? OFF2PTR(h, offset) : "", length);
    if (!number || !value || rs_append(snapshot, result, number) != SHM_OK)
    {
        rs_discard(number);
        rs_discard(value);
        rs_discard(result);
        return rs_error(snapshot, SHM_ERR_NOMEM, "maximum record reply allocation failed");
    }
    if (rs_append(snapshot, result, value) != SHM_OK)
    {
        rs_discard(value);
        rs_discard(result);
        return rs_error(snapshot, SHM_ERR_NOMEM, "maximum record reply allocation failed");
    }
    return result;
}
/* Keep the bucket pinned until the container lock is held, so a concurrent
 * DEL/BDROP/CDROP cannot free the container between lookup and locking. */
static int bmax_find_locked(MRedisHandle *h, string_t *key, uint32_t type, uint32_t *bucket, uint64_t *offset)
{
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    *bucket = (uint32_t)(mredis_hash(key->ptr, key->len) % core_mredis_hdr(h)->hash_table_size);
    uint64_t entry;
    if (bucket_lock_find(h, *bucket, key->ptr, key->len, 0, NULL, &entry) != SHM_OK) return SHM_ERR_CORRUPT;
    if (entry == OFFSET_NULL)
    {
        bucket_unlock(h, *bucket);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *name = OFF2PTR(h, entry);
    if (name->type != type)
    {
        bucket_unlock(h, *bucket);
        return SHM_ERR_TYPE;
    }
    *offset = name->data_offset;
    uint64_t bytes = sizeof(BSetHeader);
    if (*offset % 8 || !mredis_data_range_valid(h, *offset, bytes))
    {
        bucket_unlock(h, *bucket);
        return SHM_ERR_CORRUPT;
    }
    return SHM_OK;
}
s_replyObject *cmd_bmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc != 2) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: BMAX key"));
    uint32_t bucket;
    uint64_t offset;
    int rc = bmax_find_locked(h, args[1], ENTRY_BSET, &bucket, &offset);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    BSetHeader *header = OFF2PTR(h, offset);
    rc = bs_lock_off(h, offset);
    bucket_unlock(h, bucket);
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    s_replyObject *result;
    if (!header->capacity || header->array_offset % _Alignof(BSetEntry) || header->count > header->capacity || header->capacity > UINT64_MAX / sizeof(BSetEntry) ||
        !mredis_data_range_valid(h, header->array_offset, header->capacity * sizeof(BSetEntry)))
    {
        result = rs_error(&snapshot, SHM_ERR_CORRUPT, "BSET array is invalid");
    }
    else if (!header->count) result = rs_array(&snapshot, 0);
    else
    {
        BSetEntry *entries = OFF2PTR(h, header->array_offset);
        BSetEntry *entry = &entries[header->count - 1];
        result = bmax_pair_snapshot(&snapshot, h, entry->score, entry->offset, entry->vlen);
    }
    pthread_mutex_unlock(&header->mutex);
    return rs_finish(h, &snapshot, result);
}

/* ── 구간 삭제: 인자를 모두 검증한 뒤 해당 key 의 쓰기 락으로 처리 ── */
typedef struct
{
    uint64_t value;
    int infinity, exclusive;
} RRemBound;
typedef struct
{
    int by_rank;
    int64_t start, stop;
    uint64_t first, last;
    RRemBound min, max;
} RRemSpec;
static int rr_bound(const string_t *arg, RRemBound *out)
{
    string_t value = *arg;
    memset(out, 0, sizeof(*out));
    if (value.len && (value.ptr[0] == '(' || value.ptr[0] == '['))
    {
        out->exclusive = value.ptr[0] == '(';
        value.ptr++;
        value.len--;
    }
    if ((value.len == 4 && !strncasecmp(value.ptr, "-inf", 4)) ||
        (value.len == 4 && !strncasecmp(value.ptr, "+inf", 4)) ||
        (value.len == 3 && !strncasecmp(value.ptr, "inf", 3)))
    {
        out->infinity = value.ptr[0] == '-' ? -1 : 1;
        return SHM_OK;
    }

    if (!value.len) return SHM_ERR_PARSE;
    uint64_t number = 0;
    for (uint32_t i = 0; i < value.len; i++)
    {
        unsigned char digit = (unsigned char)value.ptr[i];
        if (digit < '0' || digit > '9' || number > (UINT64_MAX - (digit - '0')) / 10) return SHM_ERR_PARSE;
        number = number * 10 + digit - '0';
    }
    out->value = number;
    return SHM_OK;
}
static int rr_parse(string_t **args, uint32_t argc, int by_rank, RRemSpec *spec)
{
    memset(spec, 0, sizeof(*spec));
    if (argc != 4) return SHM_ERR_ARGC;
    if (!args[1]->len) return SHM_ERR_INVAL;
    spec->by_rank = by_rank;
    if (by_rank)
    {
        if (mredis_arg_i64(args[2], &spec->start) != SHM_OK || mredis_arg_i64(args[3], &spec->stop) != SHM_OK) return SHM_ERR_PARSE;
    }
    else if (rr_bound(args[2], &spec->min) != SHM_OK || rr_bound(args[3], &spec->max) != SHM_OK) return SHM_ERR_PARSE;
    return SHM_OK;
}
static int rr_limits(RRemSpec *spec, uint64_t count)
{
    if (count > INT64_MAX) return SHM_ERR_CORRUPT;
    if (!count) return 0;
    if (!spec->by_rank) return 1;
    int64_t length = (int64_t)count;
    int64_t first = spec->start < 0 ? length + spec->start : spec->start;
    int64_t last = spec->stop < 0 ? length + spec->stop : spec->stop;
    if (first < 0) first = 0;
    if (last >= length) last = length - 1;
    if (first > last || first >= length || last < 0) return 0;
    spec->first = (uint64_t)first;
    spec->last = (uint64_t)last;
    return 1;
}
static int rr_selected(const RRemSpec *spec, uint64_t rank, uint64_t score)
{
    if (spec->by_rank) return rank >= spec->first && rank <= spec->last;
    int lo = spec->min.infinity ? -spec->min.infinity : (score > spec->min.value) - (score < spec->min.value);
    int hi = spec->max.infinity ? -spec->max.infinity : (score > spec->max.value) - (score < spec->max.value);

    return (lo > 0 || (!lo && !spec->min.exclusive)) && (hi < 0 || (!hi && !spec->max.exclusive));
}

static s_replyObject *bremrange(MRedisHandle *h, string_t **args, uint32_t argc, int by_rank)
{
    RRemSpec spec;
    int rc = rr_parse(args, argc, by_rank, &spec);
    if (rc != SHM_OK) return reply_error(h, rc, by_rank ? "usage: BREMRANGEBYRANK key start stop" : "usage: BREMRANGEBYSCORE key min max");
    uint32_t bucket;
    uint64_t offset;
    rc = bmax_find_locked(h, args[1], ENTRY_BSET, &bucket, &offset);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    rc = bs_wrlock_off(h, offset);
    bucket_unlock(h, bucket);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    uint64_t count = 0, write = 0;
    BSetEntry *entries = bs_arr_checked(h, offset, &count, NULL);
    rc = entries ? rr_limits(&spec, count) : SHM_ERR_CORRUPT;
    if (rc > 0) for (uint64_t i = 0; i < count; i++)
    {
        if (rr_selected(&spec, i, entries[i].score)) heap_free(h, entries[i].offset);
        else entries[write++] = entries[i];
    }
    if (rc > 0)
    {
        bs_hdr(h, offset)->count = write;
        bs_shrink_if_needed(h, offset);
    }
    bs_unlock_off(h, offset);
    return rc < 0 ? reply_error(h, rc, mredis_strerror(rc)) : reply_integer(h, rc ? (int64_t)(count - write) : 0);
}

s_replyObject *cmd_bremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bremrange(h, args, argc, 1);
}

s_replyObject *cmd_bremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return bremrange(h, args, argc, 0);
}
