#include "mredis_types.h"
#include "mredis_core.h"
#include "skiplist.h"

/* ── Skip List ───────────────────────────────────────────── */
uint32_t sl_random_level(void)
{
    static __thread uint32_t rng = 0;
    if (!rng)
    {
        struct timespec ts;
        clock_gettime(CLOCK_MONOTONIC, &ts);
        rng = (uint32_t)(ts.tv_nsec ^ (uintptr_t)&rng) | 1u;
    }
    uint32_t lv = 1;
    while (lv < SL_MAX_LEVEL)
    {
        rng ^= rng << 13;
        rng ^= rng >> 17;
        rng ^= rng << 5;
        if ((rng & 0xFFFF) < (uint32_t)(0xFFFF * SL_P)) lv++;
        else break;
    }
    return lv;
}

int sl_cmp(double s1, const void *m1, uint32_t ml1,
           double s2, const void *m2, uint32_t ml2)
{
    if (s1 < s2) return -1;
    if (s1 > s2) return 1;
    uint32_t mn = ml1 < ml2 ? ml1 : ml2;
    int r = (m1 && m2) ? memcmp(m1, m2, mn) : 0;
    if (r) return r;
    return (ml1 < ml2) ? -1 : (ml1 > ml2) ? 1
                                          : 0;
}

int sl_node_valid(MRedisHandle *h, uint64_t off)
{
    if (off % _Alignof(SkipNode) || !mredis_data_range_valid(h, off, sizeof(SkipNode))) return 0;
    SkipNode *node = core_sn(h, off);
    return node->level_count && node->level_count <= SL_MAX_LEVEL &&
           node->member_offset % _Alignof(uint64_t) == 0 &&
           mredis_data_range_valid(h, node->member_offset, node->member_len ? node->member_len : 1);
}

static int sl_header_valid(MRedisHandle *h, const ZSetHeader *z)
{
    return z->cur_level && z->cur_level <= SL_MAX_LEVEL &&
           !(z->head_offset % _Alignof(SkipNode)) && mredis_data_range_valid(h, z->head_offset, sizeof(SkipNode));
}

uint64_t sl_find_update(MRedisHandle *h, ZSetHeader *zsh,
                        double sc, const void *m, uint32_t ml,
                        uint64_t upd[SL_MAX_LEVEL])
{
    if (!sl_header_valid(h, zsh)) return SL_INVALID_OFFSET;
    uint64_t x = zsh->head_offset;
    for (int i = (int)zsh->cur_level - 1; i >= 0; i--)
    {
        MRedisChainGuard guard = {0};
        SkipNode *sn = core_sn(h, x);
        while (sn->forward[i] != OFFSET_NULL)
        {
            uint64_t next = sn->forward[i];
            if (!mredis_chain_step(&guard, next) || !sl_node_valid(h, next) || core_sn(h, next)->level_count <= (uint32_t)i) return SL_INVALID_OFFSET;
            SkipNode *nx = core_sn(h, sn->forward[i]);
            void *nm = (nx->member_offset != OFFSET_NULL)
                           ? OFF2PTR(h, nx->member_offset)
                           : NULL;
            if (sl_cmp(nx->score, nm, nx->member_len, sc, m, ml) < 0)
            {
                x = sn->forward[i];
                sn = nx;
            }
            else break;
        }
        upd[i] = x;
    }
    return core_sn(h, x)->forward[0];
}

uint64_t sl_find_member(MRedisHandle *h, ZSetHeader *zsh,
                        const void *m, uint32_t ml)
{
    if (!sl_header_valid(h, zsh)) return SL_INVALID_OFFSET;
    uint64_t cur = core_sn(h, zsh->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur)) return SL_INVALID_OFFSET;
        SkipNode *sn = core_sn(h, cur);
        if (sn->member_len == ml && memcmp(OFF2PTR(h, sn->member_offset), m, ml) == 0) return cur;
        cur = sn->forward[0];
    }
    return OFFSET_NULL;
}

uint64_t sl_node_alloc(MRedisHandle *h, double sc,
                       const void *m, uint32_t ml, uint32_t lv)
{
    uint64_t n = heap_alloc(h, sizeof(SkipNode));
    uint64_t mo = heap_alloc(h, ml > 0 ? ml : 1);
    if (n == OFFSET_NULL || mo == OFFSET_NULL)
    {
        if (n != OFFSET_NULL) heap_free(h, n);
        if (mo != OFFSET_NULL) heap_free(h, mo);
        return OFFSET_NULL;
    }
    if (ml > 0) memcpy(OFF2PTR(h, mo), m, ml);
    SkipNode *sn = core_sn(h, n);
    sn->score = sc;
    sn->member_offset = mo;
    sn->member_len = ml;
    sn->level_count = lv;
    sn->backward_offset = OFFSET_NULL;
    for (int i = 0; i < SL_MAX_LEVEL; i++)
        sn->forward[i] = OFFSET_NULL;
    return n;
}

void sl_node_free(MRedisHandle *h, uint64_t n)
{
    if (n == OFFSET_NULL) return;
    if (!sl_node_valid(h, n))
    {
        mredis_lock_failure();
        return;
    }
    heap_free(h, core_sn(h, n)->member_offset);
    heap_free(h, n);
}

int sl_unlink(MRedisHandle *h, ZSetHeader *zsh,
               uint64_t n_off, uint64_t upd[SL_MAX_LEVEL])
{
    if (!sl_header_valid(h, zsh) || !sl_node_valid(h, n_off)) return SHM_ERR_CORRUPT;
    SkipNode *sn = core_sn(h, n_off);
    if (sn->level_count > zsh->cur_level || sn->backward_offset != upd[0]) return SHM_ERR_CORRUPT;
    for (uint32_t i = 0; i < zsh->cur_level; i++)
    {
        if (upd[i] != zsh->head_offset && !sl_node_valid(h, upd[i])) return SHM_ERR_CORRUPT;
        if ((core_sn(h, upd[i])->forward[i] == n_off) != (i < sn->level_count)) return SHM_ERR_CORRUPT;
        if (i >= sn->level_count) continue;
        uint64_t next = sn->forward[i];
        if (next != OFFSET_NULL && (next == n_off || !sl_node_valid(h, next) ||
            core_sn(h, next)->level_count <= i)) return SHM_ERR_CORRUPT;
    }
    if (sn->forward[0] != OFFSET_NULL && core_sn(h, sn->forward[0])->backward_offset != n_off) return SHM_ERR_CORRUPT;
    for (int i = 0; i < (int)zsh->cur_level; i++)
        if (core_sn(h, upd[i])->forward[i] == n_off) core_sn(h, upd[i])->forward[i] = sn->forward[i];

    if (sn->forward[0] != OFFSET_NULL) core_sn(h, sn->forward[0])->backward_offset = upd[0];
    else zsh->tail_offset = (upd[0] == zsh->head_offset) ? OFFSET_NULL : upd[0]; /* 빈 리스트 시 sentinel 가리킴 방지 */

    while (zsh->cur_level > 1 &&
           core_sn(h, zsh->head_offset)->forward[zsh->cur_level - 1] == OFFSET_NULL)
        zsh->cur_level--;
    return SHM_OK;
}

int sl_move_path(MRedisHandle *h, ZSetHeader *z, uint64_t off, double score, uint64_t update[SL_MAX_LEVEL])
{
    if (!sl_node_valid(h, off)) return SHM_ERR_CORRUPT;
    SkipNode *node = core_sn(h, off);
    const void *member = OFF2PTR(h, node->member_offset);
    uint64_t old[SL_MAX_LEVEL];
    if (sl_find_update(h, z, node->score, member, node->member_len, old) != off ||
        sl_find_update(h, z, score, member, node->member_len, update) == SL_INVALID_OFFSET) return SHM_ERR_CORRUPT;
    for (uint32_t i = 0; i < z->cur_level; i++)
        if (update[i] == off) update[i] = old[i];
    return sl_unlink(h, z, off, old);
}
