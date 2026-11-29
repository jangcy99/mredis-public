#include "mredis_command.h"
#include "read_snapshot.h"
#include <strings.h>
/*
 * cmd_cset.c    Chunk Sorted Set (CSET) 구현
 */
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_cset.h"
#include "container_lock_hooks.h"

/* §2 청크 포인터 헬퍼 */
static inline CSetChunk *cs_chunk(MRedisHandle *h, uint64_t off)
{
    return (off == OFFSET_NULL) ? NULL : (CSetChunk *)OFF2PTR(h, off);
}
static uint64_t cs_chunk_alloc(MRedisHandle *h)
{
    uint64_t off = heap_alloc(h, sizeof(CSetChunk));
    if (off == OFFSET_NULL) return OFFSET_NULL;
    CSetChunk *c = cs_chunk(h, off);
    memset(c, 0, sizeof(CSetChunk));
    c->prev_off = OFFSET_NULL;
    c->next_off = OFFSET_NULL;
    return off;
}

/* §3 청크 내 이진 탐색 */
static uint32_t cs_lb(const CSetChunk *c, uint64_t score)
{
    uint32_t lo = 0, hi = c->count;
    while (lo < hi)
    {
        uint32_t mid = lo + (hi - lo) / 2;
        if (c->entries[mid].score < score) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}
static uint32_t cs_ub(const CSetChunk *c, uint64_t score) __attribute__((unused));
static uint32_t cs_ub(const CSetChunk *c, uint64_t score)
{
    uint32_t lo = 0, hi = c->count;
    while (lo < hi)
    {
        uint32_t mid = lo + (hi - lo) / 2;
        if (c->entries[mid].score <= score) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}

/* §4 BSetHeader 생명주기 */
static int cset_create_locked(MRedisHandle *h, BucketEntry *bk,
                              const void *key, uint32_t klen)
{
    uint64_t bh_off = heap_alloc(h, sizeof(CSetHeader));
    if (bh_off == OFFSET_NULL) return SHM_ERR_NOMEM;
    CSetHeader *bh = (CSetHeader *)OFF2PTR(h, bh_off);
    memset(bh, 0, sizeof(CSetHeader));
    bh->chunk_head = bh->chunk_tail = OFFSET_NULL;

    uint64_t c0 = cs_chunk_alloc(h);
    if (c0 == OFFSET_NULL)
    {
        heap_free(h, bh_off);
        return SHM_ERR_NOMEM;
    }
    bh->chunk_head = bh->chunk_tail = c0;
    bh->chunk_count = 1;

    uint64_t ne = nameentry_alloc(h, key, klen, ENTRY_CSET, bh_off);
    if (ne == OFFSET_NULL)
    {
        heap_free(h, c0);
        heap_free(h, bh_off);
        return SHM_ERR_NOMEM;
    }
    ((NameEntry *)OFF2PTR(h, ne))->next_offset = bk->head_offset;
    bk->head_offset = ne;
    return SHM_OK;
}

/* The bucket mutex pins the name, header and chunks for the entire operation. */
void cset_release(CSetGuard *guard)
{
    if (!guard->handle) return;
    bucket_unlock(guard->handle, guard->bucket);
    guard->handle = NULL;
}
static int cs_value_valid(MRedisHandle *h, const CSetEntry *entry)
{
    if (entry->offset == OFFSET_NULL) return !entry->vlen;
    return entry->offset % _Alignof(uint64_t) == 0 && mredis_data_range_valid(h, entry->offset, entry->vlen ? entry->vlen : 1);
}

static int cs_chunk_valid(MRedisHandle *h, uint64_t off)
{
    if (off % _Alignof(CSetChunk) || !mredis_data_range_valid(h, off, sizeof(CSetChunk))) return 0;
    CSetChunk *c = cs_chunk(h, off);
    if (c->count > CSET_CHUNK || c->live > c->count) return 0;
    uint32_t dead = 0;
    for (uint32_t j = 0; j < c->count; j += 64)
    {
        uint64_t bits = c->deleted_bits[j / 64];
        if (c->count - j < 64) bits &= (UINT64_C(1) << (c->count - j)) - 1;
        dead += (uint32_t)__builtin_popcountll(bits);
    }
    return c->live == c->count - dead;
}

/* Merging may unlink the next chunk and rewrite its successor's backlink. */
static int cs_merge_links_valid(MRedisHandle *h, const CSetHeader *bh, uint64_t off)
{
    if (!cs_chunk_valid(h, off)) return 0;
    const CSetChunk *c = cs_chunk(h, off);
    if ((c->prev_off == OFFSET_NULL) != (off == bh->chunk_head) ||
        (c->next_off == OFFSET_NULL) != (off == bh->chunk_tail)) return 0;
    if (c->prev_off != OFFSET_NULL && (!cs_chunk_valid(h, c->prev_off) ||
        cs_chunk(h, c->prev_off)->next_off != off)) return 0;
    uint64_t next = c->next_off;
    if (next == OFFSET_NULL) return 1;
    if (!cs_chunk_valid(h, next) || cs_chunk(h, next)->prev_off != off) return 0;
    uint64_t after = cs_chunk(h, next)->next_off;
    if (after == OFFSET_NULL) return next == bh->chunk_tail;
    return after != off && cs_chunk_valid(h, after) && cs_chunk(h, after)->prev_off == next;
}

static int cs_header_valid(MRedisHandle *h, uint64_t off)
{
    if (off % _Alignof(CSetHeader) || !mredis_data_range_valid(h, off, sizeof(CSetHeader))) return 0;
    CSetHeader *bh = OFF2PTR(h, off);
    if (!bh->chunk_count || bh->chunk_count > h->size / sizeof(CSetChunk) ||
        bh->total_count > bh->chunk_count * CSET_CHUNK) return 0;
    return (bh->chunk_count == 1) == (bh->chunk_head == bh->chunk_tail) &&
           cs_chunk_valid(h, bh->chunk_head) && cs_chunk_valid(h, bh->chunk_tail) &&
           cs_chunk(h, bh->chunk_head)->prev_off == OFFSET_NULL &&
           cs_chunk(h, bh->chunk_tail)->next_off == OFFSET_NULL;
}

static int cs_chain_valid(MRedisHandle *h, uint64_t header, int check_values)
{
    if (header % _Alignof(CSetHeader) || !mredis_data_range_valid(h, header, sizeof(CSetHeader))) return 0;
    const CSetHeader *bh = OFF2PTR(h, header);
    uint64_t prev = OFFSET_NULL, chunks = 0, total = 0;
    for (uint64_t off = bh->chunk_head; off != OFFSET_NULL; )
    {
        if (++chunks > bh->chunk_count || !cs_chunk_valid(h, off)) return 0;
        const CSetChunk *c = cs_chunk(h, off);
        if (c->prev_off != prev) return 0;
        if (check_values) for (uint32_t i = 0; i < c->count; i++)
            if (!CS_DEL_GET(c, i) && !cs_value_valid(h, &c->entries[i])) return 0;
        total += c->live;
        prev = off;
        off = c->next_off;
    }
    return chunks && chunks == bh->chunk_count && total == bh->total_count && prev == bh->chunk_tail;
}

static int cs_acquire(MRedisHandle *h, const void *key, uint32_t klen, int create,
                 uint64_t *offset, CSetGuard *guard, int full)
{
    *offset = OFFSET_NULL;
    if (!klen) return create ? SHM_ERR_INVAL : SHM_ERR_NOT_FOUND;
    uint32_t bucket = mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size;
    CONTAINER_HOOK("CSET_WAIT", h, bucket);
    uint64_t ne;
    int rc = bucket_lock_find(h, bucket, key, klen, 0, NULL, &ne);
    if (rc != SHM_OK) return rc;
    guard->handle = h;
    guard->bucket = bucket;
    CONTAINER_HOOK("CSET_LOCKED", h, bucket);
    if (rc == SHM_OK && ne == OFFSET_NULL && create)
    {
        rc = cset_create_locked(h, core_get_bucket(h, bucket), key, klen);
        if (rc == SHM_OK) ne = bucket_find_locked(h, core_get_bucket(h, bucket), key, klen, ENTRY_CSET, NULL);
    }
    if (rc == SHM_OK && ne == OFFSET_NULL) rc = SHM_ERR_NOT_FOUND;
    if (rc == SHM_OK)
    {
        NameEntry *name = OFF2PTR(h, ne);
        if (name->type != ENTRY_CSET) rc = create ? SHM_ERR_KEY_EXISTS : SHM_ERR_NOT_FOUND;
        else
        {
            uint64_t off = name->data_offset;
            if (!cs_header_valid(h, off) || (full && !cs_chain_valid(h, off, 0))) rc = mredis_lock_failure();
            else *offset = off;
        }
    }
    if (rc != SHM_OK) cset_release(guard);
    else CONTAINER_HOOK("CSET_READY", h, *offset);
    return rc;
}

int cset_acquire(MRedisHandle *h, const void *key, uint32_t klen, int create,
                 uint64_t *offset, CSetGuard *guard)
{
    return cs_acquire(h, key, klen, create, offset, guard, 1);
}

CSetHeader *core_cset_get(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx = mredis_hash(key, klen) % ((MRedisHeader *)(h->base))->hash_table_size;
    uint64_t ne = bucket_find(h, idx, key, klen, ENTRY_CSET, NULL);
    if (ne == OFFSET_NULL) return NULL;
    return (CSetHeader *)OFF2PTR(h, ((NameEntry *)OFF2PTR(h, ne))->data_offset);
}

/*
 * §5  cs_bits_insert   deleted_bits 를 pos 위치에서 오른쪽으로 1칸 shift
 *
 * [FIX-B6] int32_t 루프  uint32_t w==0 언더플로 방지
 * [FIX-B6+] pos >= CSET_CHUNK 경계 방어  pw >= CSET_DEL_WORDS 방지
 *
 * 동작:
 *   pos 이후의 모든 비트를 오른쪽으로 1칸 밀어 빈 슬롯을 만든다.
 *   마지막으로 CS_DEL_CLR 으로 삽입 위치 비트를 0(live)으로 초기화.
 */
static void cs_bits_insert(CSetChunk *c, uint32_t pos)
{
    /* [B6+] pos 는 반드시 0 ~ CSET_CHUNK-1 범위여야 함 */
    if (pos >= CSET_CHUNK) return;

    int32_t words = (int32_t)CSET_DEL_WORDS; /* 16 */
    int32_t pw = (int32_t)(pos / 64);        /* 0 ~ 15 */

    /* [B6] int32_t 루프  w==0 일 때 w-- 가 -1 이 되어 루프 종료 (uint32_t UINT32_MAX wrap 방지) */
    for (int32_t w = words - 1; w > pw; w--)
        c->deleted_bits[w] = (c->deleted_bits[w] << 1) | (c->deleted_bits[w - 1] >> 63);

    /* pw 에 해당하는 word 내부 shift: pos%64 위치에서 상위 비트를 1칸 이동 */
    uint64_t mask = (1ULL << (pos % 64)) - 1;
    uint64_t hi = c->deleted_bits[pw] & ~mask;
    c->deleted_bits[pw] = (c->deleted_bits[pw] & mask) | (hi << 1);

    CS_DEL_CLR(c, pos); /* 삽입 위치 = live(0) */
}

/*
 * §6 청크 병합 (bucket mutex 구간 내)
 *
 * [B1]  병합 조건: dst->count + src->live <= CSET_CHUNK
 *       (live 합만 보면 dst dead 슬롯 때문에 배열 경계 초과 가능)
 * [B1+] 루프 내 dst->count 상한 방어 (continue)
 * [B2]  dst dead 슬롯 재활성 시: src 원소가 이동 + dst dead 부활
 *       → net 효과: total_count 는 이동 전 그대로 (src에서 -1, dst에서 +1 = 0)
 *       → B2 경로에서 total_count 변경 불필요 (기존 +1 은 오류)
 * [B3]  pos >= dst->count 분기를 명확한 {} 블록으로 작성
 * [B4]  src heap_free 전 total_count -= src->live
 *       (src live 원소들이 dst로 이동하면 src 청크가 사라지므로)
 *       단, B2 dead 재활성 경로에서는 dst 원소 수가 증가하지 않으므로
 *       total_count 에서 src->live 를 차감해야 정확함
 *       → 최종: total_count -= src->live (모든 이동 원소 차감)
 *                total_count += B2_activated (dst dead 재활성 수)
 * [B5]  CSetEntry 값 복사(by value)  memmove 후 stale 포인터 방지
 * [B7]  min/max_score 갱신을 루프 완료 후 수행
 */
static void cs_try_merge(MRedisHandle *h, CSetHeader *bh, uint64_t c_off)
{
    CSetChunk *c = cs_chunk(h, c_off);
    if (!c || c->live >= CSET_MERGE_THRESH) return;

    CSetChunk *prev = cs_chunk(h, c->prev_off);
    CSetChunk *next = cs_chunk(h, c->next_off);

    /* Empty edge chunks must not block POP on the remaining live chain. */
    if (!c->live)
    {
        if (bh->chunk_count > 1)
        {
            if (prev) prev->next_off = c->next_off;
            else bh->chunk_head = c->next_off;
            if (next) next->prev_off = c->prev_off;
            else bh->chunk_tail = c->prev_off;
            heap_free(h, c_off);
            bh->chunk_count--;
        }
        else
        {
            c->count = 0;
            c->min_score = 0;
            c->max_score = 0;
            memset(c->deleted_bits, 0, sizeof(c->deleted_bits));
        }
        return;
    }

    /* [B1] 병합 조건: dst->count(dead 포함) + src->live <= CSET_CHUNK
     *         → dst 에 src live 원소가 들어갈 슬롯이 있어야 함
     *
     * prev 방향: src=c, dst=prev → dst(prev)->count + src(c)->live <= CHUNK
     * next 방향: src=next, dst=c → dst(c)->count + src(next)->live <= CHUNK
     *
     * [B1 FIX] next 방향 조건 수정:
     *   기존: next->count + c->live   (src의 count + dst의 live → 잘못된 방향)
     *   수정: c->count    + next->live (dst의 count + src의 live → 올바른 방향)
     *
     * 또한 live=0 인 청크가 dst 가 되면 dead 슬롯으로 꽉 찬 경우
     * 공간 = CSET_CHUNK - dst->count 이므로 조건에 포함됨.
     */
    uint64_t src_off = OFFSET_NULL, dst_off = OFFSET_NULL;
    if (prev && (prev->count + c->live) <= CSET_CHUNK)
    {
        /* src=c(작은쪽), dst=prev → prev 에 c 흡수 */
        src_off = c_off;
        dst_off = c->prev_off;
    }
    else if (next && (c->count + next->live) <= CSET_CHUNK)
    {
        /* src=next, dst=c → c 에 next 흡수: c->count(dead포함) + next->live */
        src_off = c->next_off;
        dst_off = c_off;
    }
    if (src_off == OFFSET_NULL) return;

    CSetChunk *src = cs_chunk(h, src_off);
    CSetChunk *dst = cs_chunk(h, dst_off);

    for (uint32_t i = 0; i < src->count; i++)
    {
        if (CS_DEL_GET(src, i)) continue;

        /* [B5] 포인터가 아닌 값 복사  memmove 후 stale 방지 */
        CSetEntry e = src->entries[i];

        uint32_t pos = cs_lb(dst, e.score);

        if (pos < dst->count && dst->entries[pos].score == e.score)
        {
            if (!CS_DEL_GET(dst, pos))
            {
                /* 살아있는 슬롯: value 교체 */
                heap_free(h, dst->entries[pos].offset);
                dst->entries[pos].offset = e.offset;
                dst->entries[pos].vlen = e.vlen;
            }
            else
            {
                /* [B2] dead 슬롯 재활성
                 *  src 원소(이미 total_count에 포함) → dst dead 슬롯 덮어씀
                 *  dst dead 슬롯은 이전 CDEL 로 total_count-- 됐던 원소
                 *  net 효과: src -1 (B4에서 처리) + dst +1 = 0 → total_count 변화 없음
                 *  여기서는 dst->live++ 만 수행 */
                CS_DEL_CLR(dst, pos);
                dst->entries[pos].offset = e.offset;
                dst->entries[pos].vlen = e.vlen;
                dst->live++;
                /* total_count 변경 없음: src->live 차감은 B4(아래)에서 일괄 처리 */
            }
        }
        else
        {
            /* [B3] 명확한 분기 블록 + [B1+] 배열 경계 최종 방어 */
            if (dst->count >= CSET_CHUNK)
            {
                /* dst 가 꽉 찬 경우  이론상 B1 조건에서 막혀야 하지만
                 * 연속 병합 시 누적될 수 있으므로 방어적으로 건너뜀 */
                continue;
            }
            if (pos < dst->count)
            {
                memmove(&dst->entries[pos + 1], &dst->entries[pos],
                        (dst->count - pos) * sizeof(CSetEntry));
                cs_bits_insert(dst, pos);
            }
            else
            {
                /* pos == dst->count: 끝에 추가, 해당 비트는 이미 0 */
                CS_DEL_CLR(dst, pos);
            }
            dst->entries[pos] = e;
            dst->count++;
            dst->live++;
        }
    }

    /* [B7] min/max 갱신은 루프 완료 후 한 번만 */
    if (dst->count > 0)
    {
        dst->min_score = dst->entries[0].score;
        dst->max_score = dst->entries[dst->count - 1].score;
    }

    /* src 체인에서 제거
     * [B4] cs_try_merge 는 원소를 삭제하지 않고 청크 간에 이동하므로
     *      total_count 변경 없음. total_count 는 CSET(+1)/CDEL(-1)/CPOP(-1) 만으로 관리.
     *      B2(dead 재활성) 도 마찬가지: src 원소가 dst dead 슬롯을 덮으면
     *      dst dead 는 이미 CDEL 로 --됐으므로 재활성으로 +1 해야 하지만,
     *      src 원소가 사라지므로 -1 → net 0 → total_count 변화 없음 */

    CSetChunk *sp = cs_chunk(h, src->prev_off);
    CSetChunk *sn = cs_chunk(h, src->next_off);
    if (sp) sp->next_off = src->next_off;
    else bh->chunk_head = src->next_off;
    if (sn) sn->prev_off = src->prev_off;
    else bh->chunk_tail = src->prev_off;
    heap_free(h, src_off);
    bh->chunk_count--;
}

/* §7 단일 삽입 (bucket mutex 내) */
static int cs_insert_one(MRedisHandle *h, CSetHeader *bh,
                         uint64_t score, const void *val, uint32_t vlen)
{
    uint64_t vo = heap_alloc(h, vlen > 0 ? vlen : 1);
    if (vo == OFFSET_NULL) return SHM_ERR_NOMEM;
    if (vlen > 0) memcpy(OFF2PTR(h, vo), val, vlen);

    /* Fast-Path: tail 끝 추가 */
    CSetChunk *tail = cs_chunk(h, bh->chunk_tail);
    if (tail && (tail->count == 0 || score > tail->max_score))
    {
        if (tail->count < CSET_CHUNK)
        {
            uint32_t idx = tail->count;
            tail->entries[idx].score = score;
            tail->entries[idx].offset = vo;
            tail->entries[idx].vlen = vlen;
            CS_DEL_CLR(tail, idx);
            tail->count++;
            tail->live++;
            tail->max_score = score;
            if (tail->count == 1) tail->min_score = score;
            bh->total_count++;
            return 1;
        }
        /* 새 청크 */
        uint64_t nc_off = cs_chunk_alloc(h);
        if (nc_off == OFFSET_NULL)
        {
            heap_free(h, vo);
            return SHM_ERR_NOMEM;
        }
        CSetChunk *nc = cs_chunk(h, nc_off);
        nc->entries[0].score = score;
        nc->entries[0].offset = vo;
        nc->entries[0].vlen = vlen;
        nc->count = 1;
        nc->live = 1;
        nc->min_score = nc->max_score = score;
        nc->prev_off = bh->chunk_tail;
        nc->next_off = OFFSET_NULL;
        tail->next_off = nc_off;
        bh->chunk_tail = nc_off;
        bh->chunk_count++;
        bh->total_count++;
        return 1;
    }

    /* 일반: 청크 탐색 */
    uint64_t cur_off = bh->chunk_head;
    CSetChunk *cur = NULL;
    uint64_t previous = OFFSET_NULL;
    while (cur_off != OFFSET_NULL)
    {
        if (!cs_chunk_valid(h, cur_off) || cs_chunk(h, cur_off)->prev_off != previous)
        {
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        previous = cur_off;
        cur = cs_chunk(h, cur_off);
        if (score <= cur->max_score || cur->next_off == OFFSET_NULL) break;
        cur_off = cur->next_off;
    }
    if (!cur)
    {
        heap_free(h, vo);
        return SHM_ERR_NOMEM;
    }

    if (cur->next_off != OFFSET_NULL &&
        (!cs_chunk_valid(h, cur->next_off) || cs_chunk(h, cur->next_off)->prev_off != cur_off))
    {
        heap_free(h, vo);
        return SHM_ERR_CORRUPT;
    }
    uint32_t pos = cs_lb(cur, score);

    /* 동일 score */
    if (pos < cur->count && cur->entries[pos].score == score)
    {
        if (CS_DEL_GET(cur, pos))
        {
            CS_DEL_CLR(cur, pos);
            cur->entries[pos].offset = vo;
            cur->entries[pos].vlen = vlen;
            cur->live++;
            bh->total_count++;
            return 1;
        }
        if (!cs_value_valid(h, &cur->entries[pos]))
        {
            heap_free(h, vo);
            return SHM_ERR_CORRUPT;
        }
        uint64_t old = cur->entries[pos].offset;
        cur->entries[pos].offset = vo;
        cur->entries[pos].vlen = vlen;
        return heap_free(h, old);
    }

    /* 청크가 물리 슬롯으로 꽉 찼으나 dead 슬롯이 있으면 먼저 in-place 컴팩션 */
    if (cur->count >= CSET_CHUNK && cur->live < CSET_CHUNK)
    {
        uint32_t wr = 0;
        for (uint32_t rd = 0; rd < cur->count; rd++)
        {
            if (CS_DEL_GET(cur, rd)) continue;
            if (wr != rd) cur->entries[wr] = cur->entries[rd];
            wr++;
        }
        memset(cur->deleted_bits, 0, sizeof(cur->deleted_bits));
        cur->count = wr;
        cur->live = wr;
        if (wr > 0)
        {
            cur->min_score = cur->entries[0].score;
            cur->max_score = cur->entries[wr - 1].score;
        }
        else
        {
            cur->min_score = 0;
            cur->max_score = 0;
        }
        pos = cs_lb(cur, score);
    }

    /* 청크 꽉 참 → 분할 */
    if (cur->count >= CSET_CHUNK)
    {
        uint64_t nc_off = cs_chunk_alloc(h);
        if (nc_off == OFFSET_NULL)
        {
            heap_free(h, vo);
            return SHM_ERR_NOMEM;
        }
        CSetChunk *nc = cs_chunk(h, nc_off);
        uint32_t half = CSET_CHUNK / 2;
        memcpy(nc->entries, &cur->entries[half], half * sizeof(CSetEntry));
        for (uint32_t i = 0; i < half; i++)
        {
            if (CS_DEL_GET(cur, half + i)) CS_DEL_SET(nc, i);
            else CS_DEL_CLR(nc, i);
        }
        nc->count = half;
        nc->live = 0;
        for (uint32_t i = 0; i < half; i++)
            if (!CS_DEL_GET(nc, i)) nc->live++;
        /* cur 뒤 절반 초기화 */
        for (uint32_t i = half; i < CSET_CHUNK; i++)
            CS_DEL_CLR(cur, i);
        cur->count = half;
        cur->live = 0;
        for (uint32_t i = 0; i < half; i++)
            if (!CS_DEL_GET(cur, i)) cur->live++;
        cur->max_score = cur->entries[cur->count - 1].score;
        nc->min_score = nc->entries[0].score;
        nc->max_score = nc->entries[nc->count - 1].score;
        nc->prev_off = cur_off;
        nc->next_off = cur->next_off;
        if (cur->next_off != OFFSET_NULL) cs_chunk(h, cur->next_off)->prev_off = nc_off;
        else bh->chunk_tail = nc_off;
        cur->next_off = nc_off;
        bh->chunk_count++;
        if (score >= nc->min_score)
        {
            cur_off = nc_off;
            cur = nc;
            pos = cs_lb(cur, score);
        }
    }

    /* memmove + 비트 shift */
    if (pos < cur->count)
    {
        memmove(&cur->entries[pos + 1], &cur->entries[pos], (cur->count - pos) * sizeof(CSetEntry));
        cs_bits_insert(cur, pos);
    }
    else CS_DEL_CLR(cur, pos);
    cur->entries[pos].score = score;
    cur->entries[pos].offset = vo;
    cur->entries[pos].vlen = vlen;
    cur->count++;
    cur->live++;
    if (cur->count == 1 || score < cur->min_score) cur->min_score = score;
    if (score > cur->max_score) cur->max_score = score;
    bh->total_count++;
    return 1;
}

/* §8 스캔 공통 헬퍼 */
typedef struct
{
    int use_index;
    int64_t start_idx, stop_idx;
    uint64_t score_min, score_max;
    int64_t limit_off, limit_cnt;
} CScanParam;

/* Returns a pinned read header; caller releases the bucket mutex. */
static CSetHeader *cs_read_acquire(MRedisHandle *h, const void *key, uint32_t len, CSetGuard *guard)
{
    uint64_t offset;
    int rc = cs_acquire(h, key, len, 0, &offset, guard, 0);
    if (rc != SHM_OK)
    {
        if (rc != SHM_ERR_NOT_FOUND) mredis_lock_failure();
        return NULL;
    }
    return OFF2PTR(h, offset);
}

static s_replyObject *cs_scan(MRedisHandle *h, CSetHeader *bh, CScanParam *p, CSetGuard *guard)
{
    READ_SNAPSHOT(snapshot);
    uint64_t snap_head = bh->chunk_head;

    ReadPacked *rows = NULL, **tail = &rows;

    int64_t global_idx = 0, skipped = 0, collected = 0;
    uint64_t cur_off = snap_head;
    uint64_t remaining = bh->chunk_count;
    uint64_t previous = OFFSET_NULL;
    while (cur_off != OFFSET_NULL)
    {
        if (!cs_chunk_valid(h, cur_off) || cs_chunk(h, cur_off)->prev_off != previous)
        {
            goto corrupt;
        }
        previous = cur_off;
        if (!remaining--) goto corrupt;
        CSetChunk *c = cs_chunk(h, cur_off);
        if (c->count > CSET_CHUNK || c->live > c->count) goto corrupt;
        if (!p->use_index && p->limit_cnt >= 0 && collected >= p->limit_cnt) break;
        if (!p->use_index && c->count > 0 && c->min_score > p->score_max) break;
        if ((!p->use_index && c->max_score < p->score_min) ||
            (p->use_index && global_idx + (int64_t)c->live <= p->start_idx))
        {
            if (p->use_index) global_idx += c->live;
            cur_off = c->next_off;
            continue;
        }
        for (uint32_t i = 0; i < c->count; i++)
        {
            if (CS_DEL_GET(c, i)) continue;
            CSetEntry *e = &c->entries[i];
            if (p->use_index)
            {
                if (global_idx > p->stop_idx) goto done;
                if (global_idx >= p->start_idx)
                {
                    if (!mredis_data_range_valid(h, e->offset, e->vlen)) goto corrupt;
                    ReadPacked *row = rs_packed_add(&snapshot, e->score, NULL, 0, e->vlen ? OFF2PTR(h, e->offset) : "", e->vlen);
                    if (!row) goto done;
                    *tail = row;
                    tail = &row->next;
                    collected++;
                }
                global_idx++;
            }
            else
            {
                if (e->score < p->score_min) continue;
                if (e->score > p->score_max) goto done;
                if (skipped < p->limit_off)
                {
                    skipped++;
                    continue;
                }
                if (p->limit_cnt >= 0 && collected >= p->limit_cnt) goto done;
                if (!mredis_data_range_valid(h, e->offset, e->vlen)) goto corrupt;
                ReadPacked *row = rs_packed_add(&snapshot, e->score, NULL, 0, e->vlen ? OFF2PTR(h, e->offset) : "", e->vlen);
                if (!row) goto done;
                *tail = row;
                tail = &row->next;
                collected++;
            }
        }
        cur_off = c->next_off;
    }
done:
    cset_release(guard);
    return rs_plain_reply(h, &snapshot, rows, (size_t)collected);
corrupt:
    cset_release(guard);
    return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "CSET range contains an invalid chunk or value"));
}

/* §9 커맨드 구현 */

s_replyObject *cmd_cset(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 4 || (argc - 2) % 2 != 0) return reply_error(h, SHM_ERR_ARGC, "usage: CSET key score value [score value ...]");
    uint64_t score = 0;
    for (size_t i = 2; i < argc; i += 2)
        if (mredis_arg_u64(args[i], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    uint64_t offset;
    int err = cs_acquire(h, args[1]->ptr, args[1]->len, 1, &offset, &guard, 0);
    if (err != SHM_OK) return reply_error(h, err, mredis_strerror(err));
    CSetHeader *bh = OFF2PTR(h, offset);
    int64_t added = 0;
    for (uint32_t i = 2; i + 1 < argc; i += 2)
    {
        mredis_arg_u64(args[i], &score);
        int r = cs_insert_one(h, bh, score, args[i + 1]->ptr, args[i + 1]->len);
        if (r < 0)
        {
            cset_release(&guard);
            return reply_error(h, r, mredis_strerror(r));
        }
        if (r == 1) added++;
    }
    cset_release(&guard);
    return reply_integer(h, added);
}

s_replyObject *cmd_cget(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    READ_SNAPSHOT(snapshot);
    if (argc < 3) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: CGET key score"));
    uint64_t score;
    if (mredis_arg_u64(args[2], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    CSetHeader *bh = cs_read_acquire(h, args[1]->ptr, args[1]->len, &guard);
    if (!bh) return rs_finish(h, &snapshot, rs_nil(&snapshot));
    uint64_t snap = bh->chunk_head;
    uint64_t cur_off = snap;
    uint64_t previous = OFFSET_NULL;
    while (cur_off != OFFSET_NULL)
    {
        if (!cs_chunk_valid(h, cur_off) || cs_chunk(h, cur_off)->prev_off != previous)
        {
            return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "invalid CSET chunk"));
        }
        previous = cur_off;
        CSetChunk *c = cs_chunk(h, cur_off);
        if (c->count > 0 && score < c->min_score) break;
        if (c->count > 0 && score > c->max_score)
        {
            cur_off = c->next_off;
            continue;
        }
        uint32_t pos = cs_lb(c, score);
        if (pos < c->count && c->entries[pos].score == score)
        {
            if (CS_DEL_GET(c, pos)) break;
            if (c->entries[pos].vlen && !mredis_data_range_valid(h, c->entries[pos].offset, c->entries[pos].vlen))
            {
                cset_release(&guard);
                return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "CSET value outside store"));
            }
            const char *vp = c->entries[pos].vlen > 0 ? (const char *)OFF2PTR(h, c->entries[pos].offset) : "";
            s_replyObject *value = rs_string(&snapshot, vp, c->entries[pos].vlen);
            cset_release(&guard);
            return rs_finish(h, &snapshot, value);
        }
        cur_off = c->next_off;
    }
    cset_release(&guard);
    return rs_finish(h, &snapshot, rs_nil(&snapshot));
}

s_replyObject *cmd_cdel(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: CDEL key score [score ...]");
    uint64_t score = 0;
    for (size_t i = 2; i < argc; i += 1)
        if (mredis_arg_u64(args[i], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    uint64_t offset;
    int rc = cs_acquire(h, args[1]->ptr, args[1]->len, 0, &offset, &guard, 0);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    CSetHeader *bh = OFF2PTR(h, offset);
    int64_t removed = 0;
    for (uint32_t a = 2; a < argc; a++)
    {
        mredis_arg_u64(args[a], &score);
        uint64_t cur_off = bh->chunk_head;
        uint64_t previous = OFFSET_NULL;
        while (cur_off != OFFSET_NULL)
        {
            if (!cs_chunk_valid(h, cur_off) || cs_chunk(h, cur_off)->prev_off != previous) goto corrupt;
            previous = cur_off;
            CSetChunk *c = cs_chunk(h, cur_off);
            if (c->count > 0 && score > c->max_score)
            {
                cur_off = c->next_off;
                continue;
            }
            if (c->count > 0 && score < c->min_score) break;
            uint32_t pos = cs_lb(c, score);
            if (pos < c->count && c->entries[pos].score == score && !CS_DEL_GET(c, pos))
            {
                if (!bh->total_count || !cs_value_valid(h, &c->entries[pos]) || !cs_merge_links_valid(h, bh, cur_off)) goto corrupt;
                CS_DEL_SET(c, pos);
                heap_free(h, c->entries[pos].offset);
                c->entries[pos].offset = OFFSET_NULL;
                c->live--;
                bh->total_count--;
                removed++;
                cs_try_merge(h, bh, cur_off);
            }
            break;
        }
    }
    cset_release(&guard);
    return reply_integer(h, removed);
corrupt:
    cset_release(&guard);
    return reply_error(h, SHM_ERR_CORRUPT, "invalid CSET chunk or value");
}

s_replyObject *cmd_crange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: CRANGE key start stop");
    int64_t start, stop;
    if (mredis_arg_i64(args[2], &start) || mredis_arg_i64(args[3], &stop)) return reply_error(h, SHM_ERR_PARSE, "invalid rank");
    CSetHeader *bh = cs_read_acquire(h, args[1]->ptr, args[1]->len, &guard);
    if (!bh) return reply_array(h, 0);
    int64_t len = (int64_t)bh->total_count;
    if (len == 0)
    {
        cset_release(&guard);
        return reply_array(h, 0);
    }
    if (start < 0) start = len + start;
    if (stop < 0) stop = len + stop;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop)
    {
        cset_release(&guard);
        return reply_array(h, 0);
    }
    CScanParam p = {0};
    p.use_index = 1;
    p.start_idx = start;
    p.stop_idx = stop;
    return cs_scan(h, bh, &p, &guard);
}

s_replyObject *cmd_crangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: CRANGEBYSCORE key min max [LIMIT offset count]");
    CScanParam p = {0};
    p.use_index = 0;
    if (mredis_arg_u64(args[2], &p.score_min) || mredis_arg_u64(args[3], &p.score_max)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    p.limit_cnt = -1;
    if (mredis_arg_limit(args, argc, &p.limit_off, &p.limit_cnt)) return reply_error(h, SHM_ERR_PARSE, "invalid LIMIT");
    if (p.score_min > p.score_max) return reply_array(h, 0);
    CSetHeader *bh = cs_read_acquire(h, args[1]->ptr, args[1]->len, &guard);
    if (!bh) return reply_array(h, 0);
    return cs_scan(h, bh, &p, &guard);
}

s_replyObject *cmd_ccard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: CCARD key");
    CSetHeader *bh = cs_read_acquire(h, args[1]->ptr, args[1]->len, &guard);
    if (!bh) return reply_integer(h, 0);
    int64_t cnt = (int64_t)bh->total_count;
    cset_release(&guard);
    return reply_integer(h, cnt);
}

s_replyObject *cmd_crank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: CRANK key score");
    uint64_t score;
    if (mredis_arg_u64(args[2], &score)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    CSetHeader *bh = cs_read_acquire(h, args[1]->ptr, args[1]->len, &guard);
    if (!bh) return reply_nil(h);
    uint64_t snap = bh->chunk_head;
    int64_t rank = 0;
    uint64_t cur_off = snap;
    uint64_t previous = OFFSET_NULL;
    while (cur_off != OFFSET_NULL)
    {
        if (!cs_chunk_valid(h, cur_off) || cs_chunk(h, cur_off)->prev_off != previous)
        {
            return reply_error(h, SHM_ERR_CORRUPT, "invalid CSET chunk");
        }
        previous = cur_off;
        CSetChunk *c = cs_chunk(h, cur_off);
        if (c->count > 0 && score < c->min_score) break;
        for (uint32_t i = 0; i < c->count; i++)
        {
            if (CS_DEL_GET(c, i)) continue;
            if (c->entries[i].score == score)
            {
                cset_release(&guard);
                return reply_integer(h, rank);
            }
            if (c->entries[i].score < score) rank++;
            else goto not_found;
        }
        cur_off = c->next_off;
    }
not_found:
    cset_release(&guard);
    return reply_nil(h);
}

s_replyObject *cmd_ccount(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: CCOUNT key min max");
    uint64_t mn, mx;
    if (mredis_arg_u64(args[2], &mn) || mredis_arg_u64(args[3], &mx)) return reply_error(h, SHM_ERR_PARSE, "invalid score");
    if (mn > mx) return reply_integer(h, 0);
    CSetHeader *bh = cs_read_acquire(h, args[1]->ptr, args[1]->len, &guard);
    if (!bh) return reply_integer(h, 0);
    uint64_t snap = bh->chunk_head;
    int64_t cnt = 0;
    uint64_t cur_off = snap;
    uint64_t previous = OFFSET_NULL;
    while (cur_off != OFFSET_NULL)
    {
        if (!cs_chunk_valid(h, cur_off) || cs_chunk(h, cur_off)->prev_off != previous)
        {
            return reply_error(h, SHM_ERR_CORRUPT, "invalid CSET chunk");
        }
        previous = cur_off;
        CSetChunk *c = cs_chunk(h, cur_off);
        if (c->count > 0 && c->min_score > mx) break;
        if (c->count && mn <= c->min_score && mx >= c->max_score)
        {
            cnt += c->live;
            cur_off = c->next_off;
            continue;
        }
        if (c->max_score < mn)
        {
            cur_off = c->next_off;
            continue;
        }
        for (uint32_t i = 0; i < c->count; i++)
        {
            if (CS_DEL_GET(c, i)) continue;
            if (c->entries[i].score >= mn && c->entries[i].score <= mx) cnt++;
        }
        cur_off = c->next_off;
    }
    cset_release(&guard);
    return reply_integer(h, cnt);
}

static s_replyObject *cpop_impl(MRedisHandle *h, string_t *args[], uint32_t argc, int from_min)
{
    CSET_GUARD(guard);
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, from_min ? "usage: CPOPMIN key [count]" : "usage: CPOPMAX key [count]");
    int64_t count = 1;
    if (argc >= 3)
    {
        if (mredis_arg_i64(args[2], &count)) return reply_error(h, SHM_ERR_PARSE, "invalid count");
        if (count <= 0) return reply_error(h, SHM_ERR_INVAL, "count>0 필요");
    }
    uint64_t offset;
    int rc = cs_acquire(h, args[1]->ptr, args[1]->len, 0, &offset, &guard, 0);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    CSetHeader *bh = OFF2PTR(h, offset);
    if ((uint64_t)count > bh->total_count) count = (int64_t)bh->total_count;
    if (count == 0)
    {
        cset_release(&guard);
        return reply_array(h, 0);
    }
    if ((uint64_t)count > SIZE_MAX / 2 / sizeof(s_replyObject *))
    {
        cset_release(&guard);
        return reply_error(h, SHM_ERR_OVERFLOW, "pop reply too large");
    }
    typedef struct
    {
        uint64_t chunk_off;
        uint32_t slot;
    } CSetPopSel;
    if ((uint64_t)count > SIZE_MAX / sizeof(CSetPopSel)) return reply_error(h, SHM_ERR_OVERFLOW, "pop selection too large");
    CSetPopSel *sel = malloc((size_t)count * sizeof(*sel));
    s_replyObject *arr = sel ? reply_array(h, (size_t)count * 2) : NULL;
    const char *error = "pop reply allocation failed";
    rc = SHM_ERR_NOMEM;
    if (!arr) goto fail;

    int64_t selected = 0;
    uint64_t remaining = bh->chunk_count;
    uint64_t cur_off = from_min ? bh->chunk_head : bh->chunk_tail;
    uint64_t previous = OFFSET_NULL;
    while (cur_off != OFFSET_NULL && selected < count)
    {
        if (!remaining-- || !cs_merge_links_valid(h, bh, cur_off)) goto corrupt;
        CSetChunk *c = cs_chunk(h, cur_off);
        if (c->count > CSET_CHUNK || c->live > c->count || (from_min ? c->prev_off : c->next_off) != previous) goto corrupt;
        uint32_t live_seen = 0;
        for (uint32_t k = 0; k < c->count && selected < count; k++)
        {
            uint32_t slot = from_min ? k : c->count - 1 - k;
            if (CS_DEL_GET(c, slot)) continue;
            if (++live_seen > c->live) goto corrupt;
            CSetEntry *e = &c->entries[slot];
            if (!cs_value_valid(h, e)) goto corrupt;
            char sb[24];
            int sl = snprintf(sb, sizeof(sb), "%llu", (unsigned long long)e->score);
            s_replyObject *score = reply_string(h, sb, (size_t)sl);
            if (!score || reply_array_append(arr, score) != SHM_OK)
            {
                reply_free(score);
                goto fail;
            }
            s_replyObject *value = reply_string(h, e->vlen ? OFF2PTR(h, e->offset) : "", e->vlen);
            if (!value || reply_array_append(arr, value) != SHM_OK)
            {
                reply_free(value);
                goto fail;
            }
            sel[selected++] = (CSetPopSel){cur_off, slot};
        }
        if (selected < count && live_seen != c->live) goto corrupt;
        previous = cur_off;
        cur_off = from_min ? c->next_off : c->prev_off;
    }
    if (selected != count) goto corrupt;

    /* 전체 응답 조립 성공 후 일괄 삭제 */
    for (int64_t i = 0; i < selected; i++)
    {
        CSetChunk *c = cs_chunk(h, sel[i].chunk_off);
        CSetEntry *e = &c->entries[sel[i].slot];
        CS_DEL_SET(c, sel[i].slot);
        heap_free(h, e->offset);
        e->offset = OFFSET_NULL;
        c->live--;
        bh->total_count--;
    }
    free(sel);
    sel = NULL;

    /* 앞/뒤쪽에서 빈 청크·저밀도 청크 정리 */
    while (bh->chunk_count)
    {
        uint64_t edge = from_min ? bh->chunk_head : bh->chunk_tail;
        if (!cs_merge_links_valid(h, bh, edge)) goto corrupt;
        CSetChunk *ec = cs_chunk(h, edge);
        if (!ec || ec->live >= CSET_MERGE_THRESH) break;
        uint64_t before_cnt = bh->chunk_count;
        cs_try_merge(h, bh, edge);
        if (bh->chunk_count == before_cnt) break;
    }
    cset_release(&guard);
    return arr;

corrupt:
    rc = SHM_ERR_CORRUPT;
    error = "CSET pop encountered an invalid chunk or value";
fail:
    free(sel);
    reply_free(arr);
    cset_release(&guard);
    return reply_error(h, rc, error);
}
s_replyObject *cmd_cpopmin(MRedisHandle *h, string_t *a[], uint32_t n)
{
    return cpop_impl(h, a, n, 1);
}
s_replyObject *cmd_cpopmax(MRedisHandle *h, string_t *a[], uint32_t n)
{
    return cpop_impl(h, a, n, 0);
}

s_replyObject *cmd_cdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: CDROP key");
    int rc = drop_cset(h, args[1]->ptr, args[1]->len);
    return rc == SHM_OK ? reply_ok(h) : reply_error(h, rc, mredis_strerror(rc));
}

s_replyObject *cmd_ccompact(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    CSET_GUARD(guard);
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: CCOMPACT key");
    uint64_t offset;
    int rc = cset_acquire(h, args[1]->ptr, args[1]->len, 0, &offset, &guard);
    if (rc == SHM_ERR_NOT_FOUND) return reply_error(h, SHM_ERR_NOT_FOUND, mredis_strerror(SHM_ERR_NOT_FOUND));
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    CSetHeader *bh = OFF2PTR(h, offset);
    int64_t removed = 0;
    uint64_t cur_off = bh->chunk_head;
    while (cur_off != OFFSET_NULL)
    {
        CSetChunk *c = cs_chunk(h, cur_off);
        uint64_t nxt = c->next_off;
        if (c->count == c->live)
        {
            cur_off = nxt;
            continue;
        }
        uint32_t wr = 0;
        for (uint32_t rd = 0; rd < c->count; rd++)
        {
            if (CS_DEL_GET(c, rd))
            {
                removed++;
                continue;
            }
            if (wr != rd) c->entries[wr] = c->entries[rd];
            wr++;
        }
        memset(c->deleted_bits, 0, sizeof(c->deleted_bits));
        c->count = wr;
        c->live = wr;
        if (wr > 0)
        {
            c->min_score = c->entries[0].score;
            c->max_score = c->entries[wr - 1].score;
        }
        if (c->count == 0 && bh->chunk_count > 1)
        {
            uint64_t p_off = c->prev_off, n_off = c->next_off;
            CSetChunk *pc = cs_chunk(h, p_off), *nc = cs_chunk(h, n_off);
            if (pc) pc->next_off = n_off;
            else bh->chunk_head = n_off;
            if (nc) nc->prev_off = p_off;
            else bh->chunk_tail = p_off;
            heap_free(h, cur_off);
            bh->chunk_count--;
        }
        cur_off = nxt;
    }
    if (bh->chunk_head == OFFSET_NULL)
    {
        uint64_t nc = cs_chunk_alloc(h);
        if (nc != OFFSET_NULL)
        {
            bh->chunk_head = bh->chunk_tail = nc;
            bh->chunk_count = 1;
        }
    }
    cset_release(&guard);
    return reply_integer(h, removed);
}

/* ── ENTRY_CSET drop ────────────────────────────────────────
 *  청크 체인 전체 해제 (삭제 비트 무시, 모든 live offset heap_free)
 * ─────────────────────────────────────────────────────────── */
int drop_cset(MRedisHandle *h, const void *key, uint32_t klen)
{
    uint32_t idx = mredis_hash(key, klen) % ((MRedisHeader *)(h->base))->hash_table_size;
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_CSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        pthread_mutex_unlock(&bk->mutex);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t bh_off = ne->data_offset;
    if (!cs_chain_valid(h, bh_off, 1))
    {
        bucket_unlock(h, idx);
        return mredis_lock_failure();
    }
    CSetHeader *bh = (CSetHeader *)OFF2PTR(h, bh_off);

    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);

    uint64_t cur_off = bh->chunk_head;
    while (cur_off != OFFSET_NULL)
    {
        CSetChunk *c = (CSetChunk *)OFF2PTR(h, cur_off);
        uint64_t nxt = c->next_off;
        for (uint32_t i = 0; i < c->count; i++)
            if (!CS_DEL_GET(c, i) && c->entries[i].offset != OFFSET_NULL) heap_free(h, c->entries[i].offset);
        heap_free(h, cur_off);
        cur_off = nxt;
    }
    heap_free(h, bh_off);
    bucket_unlock(h, idx);
    LOG_TRACE("DEL(CSET): '%.*s'", klen, (const char *)key);
    return SHM_OK;
}

/* Non-destructive maximum-score lookup. */
static int cmax_mapped(MRedisHandle *h, uint64_t offset, uint64_t bytes)
{
    return offset != OFFSET_NULL && offset <= h->size && bytes <= h->size - offset;
}

static s_replyObject *cmax_pair_snapshot(ReadSnapshot *snapshot, MRedisHandle *h, uint64_t score, uint64_t offset, uint32_t length)
{
    if (length && !cmax_mapped(h, offset, length)) return rs_error(snapshot, SHM_ERR_CORRUPT, "maximum record value is outside the store");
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
static int cmax_find_locked(MRedisHandle *h, string_t *key, uint32_t type, uint32_t *bucket, uint64_t *offset)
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
    if (!cs_header_valid(h, *offset))
    {
        bucket_unlock(h, *bucket);
        return SHM_ERR_CORRUPT;
    }
    CONTAINER_HOOK("CSET_READY", h, *offset);
    return SHM_OK;
}
s_replyObject *cmd_cmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    READ_SNAPSHOT(snapshot);
    if (argc != 2) return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_ARGC, "usage: CMAX key"));
    uint32_t bucket;
    uint64_t offset;
    int rc = cmax_find_locked(h, args[1], ENTRY_CSET, &bucket, &offset);
    if (rc == SHM_ERR_NOT_FOUND) return rs_finish(h, &snapshot, rs_array(&snapshot, 0));
    if (rc != SHM_OK) return rs_finish(h, &snapshot, rs_error(&snapshot, rc, mredis_strerror(rc)));
    CSetHeader *header = OFF2PTR(h, offset);
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        bucket_unlock(h, bucket);
        return rs_finish(h, &snapshot, rs_error(&snapshot, SHM_ERR_CORRUPT, "store mapping refresh failed"));
    }
    s_replyObject *result = NULL;
    if (!header->total_count) result = rs_array(&snapshot, 0);
    else
    {
        uint64_t cur = header->chunk_tail;
        uint64_t limit = header->chunk_count + 1;
        while (cur != OFFSET_NULL && limit--)
        {
            if (!cs_chunk_valid(h, cur)) break;
            const CSetChunk *part = OFF2PTR(h, cur);
            if (part->count > CSET_CHUNK || part->live > part->count) break;
            if (!part->live || !part->count)
            {
                cur = part->prev_off;
                continue;
            }
            /* The common case reads exactly the physical last slot. Deleted
             * trailing slots use at most 16 bitmap words, never score search. */
            uint32_t last = part->count - 1;
            if (!CS_DEL_GET(part, last))
            {
                const CSetEntry *entry = &part->entries[last];
                result = cmax_pair_snapshot(&snapshot, h, entry->score, entry->offset, entry->vlen);
            }
            else for (uint32_t word = (last >> 6) + 1; word > 0; word--)
            {
                uint32_t index = word - 1;
                uint64_t live = ~part->deleted_bits[index];
                if (index == (last >> 6)) live &= UINT64_MAX >> (63u - (last & 63u));
                if (!live) continue;
                uint32_t slot = index * 64u + 63u - (uint32_t)__builtin_clzll(live);
                const CSetEntry *entry = &part->entries[slot];
                result = cmax_pair_snapshot(&snapshot, h, entry->score, entry->offset, entry->vlen);
                break;
            }
            break;
        }
    }
    if (!result) result = rs_error(&snapshot, SHM_ERR_CORRUPT, "CSET has no valid maximum record");
    bucket_unlock(h, bucket);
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
static int rr_i64(const string_t *arg, int64_t *out)
{
    char text[32], *end;
    if (!arg->len || arg->len >= sizeof(text)) return SHM_ERR_PARSE;
    for (uint32_t i = 0; i < arg->len; i++)
        if ((arg->ptr[i] < '0' || arg->ptr[i] > '9') && (i || (arg->ptr[i] != '-' && arg->ptr[i] != '+'))) return SHM_ERR_PARSE;
    memcpy(text, arg->ptr, arg->len);
    text[arg->len] = 0;
    errno = 0;
    long long value = strtoll(text, &end, 10);
    if (errno == ERANGE || end != text + arg->len || end == text) return SHM_ERR_PARSE;
    *out = (int64_t)value;
    return SHM_OK;
}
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
        if (rr_i64(args[2], &spec->start) != SHM_OK || rr_i64(args[3], &spec->stop) != SHM_OK) return SHM_ERR_PARSE;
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


static s_replyObject *cremrange(MRedisHandle *h, string_t **args, uint32_t argc, int by_rank)
{
    RRemSpec spec;
    int rc = rr_parse(args, argc, by_rank, &spec);
    if (rc != SHM_OK) return reply_error(h, rc, by_rank ? "usage: CREMRANGEBYRANK key start stop" : "usage: CREMRANGEBYSCORE key min max");
    uint32_t bucket;
    uint64_t offset;
    rc = cmax_find_locked(h, args[1], ENTRY_CSET, &bucket, &offset);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    CSetHeader *header = OFF2PTR(h, offset);
    rc = cs_chain_valid(h, offset, 1) ? SHM_OK : SHM_ERR_CORRUPT;
    if (rc == SHM_OK) rc = rr_limits(&spec, header->total_count);
    uint64_t rank = 0, removed = 0;
    /* Preserve one empty chunk, so subsequent CSET can reuse this key. */
    if (rc > 0) for (uint64_t off = header->chunk_head; off != OFFSET_NULL; )
    {
        CSetChunk *part = cs_chunk(h, off);
        uint64_t next = part->next_off;
        for (uint32_t i = 0; i < part->count; i++)
        {
            if (CS_DEL_GET(part, i)) continue;
            if (rr_selected(&spec, rank, part->entries[i].score))
            {
                CS_DEL_SET(part, i);
                heap_free(h, part->entries[i].offset);
                part->entries[i].offset = OFFSET_NULL;
                part->live--;
                header->total_count--;
                removed++;
            }
            rank++;
        }
        if (!part->live)
        {
            if (header->chunk_count > 1)
            {
                CSetChunk *prev_part = cs_chunk(h, part->prev_off);
                CSetChunk *next_part = cs_chunk(h, next);
                if (prev_part) prev_part->next_off = next;
                else header->chunk_head = next;
                if (next_part) next_part->prev_off = part->prev_off;
                else header->chunk_tail = part->prev_off;
                header->chunk_count--;
                heap_free(h, off);
            }
            else
            {
                memset(part->deleted_bits, 0, sizeof(part->deleted_bits));
                part->count = 0;
                part->min_score = 0;
                part->max_score = 0;
            }
        }
        off = next;
    }
    bucket_unlock(h, bucket);
    return rc < 0 ? reply_error(h, rc, mredis_strerror(rc)) : reply_integer(h, (int64_t)removed);
}

s_replyObject *cmd_cremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return cremrange(h, args, argc, 1);
}

s_replyObject *cmd_cremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return cremrange(h, args, argc, 0);
}
