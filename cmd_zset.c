#include <strings.h>
/*
 * cmd_zset.c Sorted Set 커맨드 구현
 *
 * 버그 수정:
 * [FIX-1] cmd_zincrby: score 조회와 ZADD 사이에 mutex 를 연속으로 잡지 않아
 *         TOCTOU 발생 가능. → 단일 mutex 구간으로 묶어 atomic INCR 보장.
 * [FIX-2] cmd_zrange REV: 표준 Redis(ZREVRANGE)와 동일하게 tail_offset 기준
 *         상위 score 역순(0 = 최고 score)으로 인덱싱하도록 수정.
 * [FIX-3] cmd_zadd / cmd_zincrby: sl_node_alloc() 성공 확인 후에만
 *         zsh->cur_level 을 갱신해 OOM 시 빈 상위 레벨 오염 차단.
 * [FIX-4] zs_mapped / zs_lock 헤더·head_offset 검증 및 길이 기반 파싱·
 *         배열 크기 오버플로 가드 추가.
 * [FIX-5] zpop_impl: 전체 응답 조립 성공 후 일괄 삭제.
 * [FIX-6] zset_acquire: Lock-Before-Publish 및 pthread_mutexattr_* 반환값 검사.
 */
#include <stdlib.h>
#include <errno.h>
#include <string.h>
#include <stdio.h>
#include <math.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "container_lock_hooks.h"
#include "skiplist.h"
#include "cmd_zset.h"

/* ── 매핑 / 파싱 헬퍼 ───────────────────────────────────── */
static inline int zs_mapped(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    return off != OFFSET_NULL && mredis_data_range_valid(h, off, bytes);
}

static inline ZSetHeader *zs_hdr(MRedisHandle *h, uint64_t off)
{
    return (ZSetHeader *)OFF2PTR(h, off);
}

static int zs_arg_eq(const string_t *a, const char *kw)
{
    size_t n = strlen(kw);
    return a && a->ptr && a->len == n && strncasecmp(a->ptr, kw, n) == 0;
}

/* Numeric arguments can be binary slices without a trailing NUL. */
static int zs_parse_number(const string_t *s, double *score, int64_t *integer)
{
    char local[64], *end;
    if (!s || !s->ptr || !s->len || (size_t)s->len + 1 == 0) return SHM_ERR_PARSE;
    char *text = s->len < sizeof(local) ? local : malloc((size_t)s->len + 1);
    if (!text) return SHM_ERR_NOMEM;
    memcpy(text, s->ptr, s->len);
    text[s->len] = '\0';
    int valid;
    if (score)
    {
        *score = strtod(text, &end);
        valid = !isnan(*score);
    }
    else
    {
        errno = 0;
        *integer = strtoll(text, &end, 10);
        valid = errno != ERANGE;
    }
    valid = valid && end == text + s->len;
    if (text != local) free(text);
    return valid ? SHM_OK : SHM_ERR_PARSE;
}

static int zs_parse_bound(const string_t *s, double *out, int *excl)
{
    if (!s || !s->ptr) return SHM_ERR_PARSE;
    string_t t = *s;
    *excl = 0;
    if (t.len > 0 && (t.ptr[0] == '(' || t.ptr[0] == '['))
    {
        *excl = (t.ptr[0] == '(');
        t.ptr++;
        t.len--;
    }
    return zs_parse_number(&t, out, NULL);
}

static int zs_lock(MRedisHandle *h, uint64_t off)
{
    uint64_t start = core_heap_hdr(h)->heap_start;
    if (off == OFFSET_NULL || off % 8 || off < start || !zs_mapped(h, off, sizeof(ZSetHeader))) return mredis_lock_failure();
    ZSetHeader *zsh = zs_hdr(h, off);
    CONTAINER_HOOK("ZSET_WAIT", h, off);
    int rc = pthread_mutex_lock(&zsh->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&zsh->mutex);
        return mredis_lock_failure();
    }
    CONTAINER_HOOK("ZSET_LOCKED", h, off);
    if (mredis_resync_mapping(h) != SHM_OK)
    {
        pthread_mutex_unlock(&zs_hdr(h, off)->mutex);
        return mredis_lock_failure();
    }
    zsh = zs_hdr(h, off);
    if (zsh->cur_level == 0 || zsh->cur_level > SL_MAX_LEVEL || zsh->head_offset % _Alignof(SkipNode) || !zs_mapped(h, zsh->head_offset, sizeof(SkipNode)))
    {
        pthread_mutex_unlock(&zsh->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}

static void zs_unlock(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&zs_hdr(h, off)->mutex);
}

/* 버킷 락 보유 중 ZSetHeader.mutex를 획득한 뒤 버킷 언락 (동시 ZDROP/DEL UAF 차단) */
int zset_acquire(MRedisHandle *h, const void *key, uint32_t klen,
                 int create, uint64_t *out_off)
{
    *out_off = OFFSET_NULL;
    if (!klen) return create ? SHM_ERR_INVAL : SHM_ERR_NOT_FOUND;

    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    uint64_t ne_off = OFFSET_NULL, zsh_off = OFFSET_NULL, hd_off = OFFSET_NULL;
    int created = 0;
    int rc = bucket_lock_find(h, idx, key, klen, 0, NULL, &ne_off);
    if (rc != SHM_OK) return rc;
    if (ne_off != OFFSET_NULL)
    {
        NameEntry *nep = (NameEntry *)OFF2PTR(h, ne_off);
        if (nep->type != ENTRY_ZSET)
        {
            rc = create ? SHM_ERR_KEY_EXISTS : SHM_ERR_NOT_FOUND;
            goto done;
        }
        zsh_off = nep->data_offset;
    }
    else
    {
        if (!create)
        {
            rc = SHM_ERR_NOT_FOUND;
            goto done;
        }
        zsh_off = heap_alloc(h, sizeof(ZSetHeader));
        if (zsh_off == OFFSET_NULL)
        {
            rc = SHM_ERR_NOMEM;
            goto done;
        }
        ZSetHeader *zsh = zs_hdr(h, zsh_off);
        memset(zsh, 0, sizeof(ZSetHeader));
        zsh->length = 0;
        zsh->cur_level = 1;
        zsh->tail_offset = OFFSET_NULL;

        pthread_mutexattr_t ma;
        int mrc = pthread_mutexattr_init(&ma);
        if (mrc == 0)
        {
            mrc = pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
            if (mrc == 0) mrc = pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
            if (mrc == 0) mrc = pthread_mutex_init(&zsh->mutex, &ma);
            pthread_mutexattr_destroy(&ma);
        }
        if (mrc != 0)
        {
            heap_free(h, zsh_off);
            rc = SHM_ERR;
            goto done;
        }

        hd_off = heap_alloc(h, sizeof(SkipNode));
        if (hd_off == OFFSET_NULL)
        {
            pthread_mutex_destroy(&zs_hdr(h, zsh_off)->mutex);
            heap_free(h, zsh_off);
            rc = SHM_ERR_NOMEM;
            goto done;
        }
        SkipNode *hd = core_sn(h, hd_off);
        hd->score = -__builtin_inf();
        hd->member_offset = OFFSET_NULL;
        hd->member_len = 0;
        hd->level_count = SL_MAX_LEVEL;
        hd->backward_offset = OFFSET_NULL;
        for (int i = 0; i < SL_MAX_LEVEL; i++) hd->forward[i] = OFFSET_NULL;
        zs_hdr(h, zsh_off)->head_offset = hd_off;

        ne_off = nameentry_alloc(h, key, klen, ENTRY_ZSET, zsh_off);
        if (ne_off == OFFSET_NULL)
        {
            heap_free(h, hd_off);
            pthread_mutex_destroy(&zs_hdr(h, zsh_off)->mutex);
            heap_free(h, zsh_off);
            rc = SHM_ERR_NOMEM;
            goto done;
        }
        created = 1;
    }

    rc = zs_lock(h, zsh_off);
    if (rc != SHM_OK)
    {
        if (created)
        {
            nameentry_free(h, ne_off);
            heap_free(h, hd_off);
            pthread_mutex_destroy(&zs_hdr(h, zsh_off)->mutex);
            heap_free(h, zsh_off);
        }
        goto done;
    }

    if (created)
    {
        BucketEntry *bk = core_get_bucket(h, idx);
        ((NameEntry *)OFF2PTR(h, ne_off))->next_offset = bk->head_offset;
        bk->head_offset = ne_off;
    }
    *out_off = zsh_off;
done:
    bucket_unlock(h, idx);
    return rc;
}

/* ── ZCREATE ─────────────────────────────────────────────── */
s_replyObject *cmd_zcreate(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: ZCREATE key");
    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 1, &zsh_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    zs_unlock(h, zsh_off);
    return reply_ok(h);
}

/* ── ZDROP ───────────────────────────────────────────────── */
s_replyObject *cmd_zdrop(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: ZDROP key");
    int rc = drop_zset(h, args[1]->ptr, args[1]->len);
    return rc == SHM_OK ? reply_ok(h) : reply_error(h, rc, mredis_strerror(rc));
}

/* ── ZADD ────────────────────────────────────────────────── */
s_replyObject *cmd_zadd(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZADD key score member");
    const void *key = args[1]->ptr;
    uint32_t klen = args[1]->len;

    int flags = ZADD_NONE;
    uint32_t pos = 2;
    for (; pos < argc; pos++)
    {
        if (zs_arg_eq(args[pos], "NX")) flags |= ZADD_NX;
        else if (zs_arg_eq(args[pos], "XX")) flags |= ZADD_XX;
        else if (zs_arg_eq(args[pos], "GT")) flags |= ZADD_GT;
        else if (zs_arg_eq(args[pos], "LT")) flags |= ZADD_LT;
        else if (zs_arg_eq(args[pos], "CH")) flags |= ZADD_CH;
        else break;
    }
    if (pos >= argc || (argc - pos) % 2 != 0) return reply_error(h, SHM_ERR_ARGC, "ZADD: score/member 쌍 필요");

    /* 사전 검증: 부분 삽입 전 모든 score/member 형식 검사 */
    for (uint32_t i = pos; i + 1 < argc; i += 2)
    {
        double tmp;
        if (zs_parse_number(args[i], &tmp, NULL) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");
        if (!args[i + 1]->len) return reply_error(h, SHM_ERR_INVAL, "member 비어있음");
    }

    uint64_t zsh_off;
    int rc = zset_acquire(h, key, klen, 1, &zsh_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);

    int64_t total_added = 0, total_changed = 0;
    for (uint32_t i = pos; i + 1 < argc; i += 2)
    {
        double score;
        if (zs_parse_number(args[i], &score, NULL) != SHM_OK)
        {
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_PARSE, "score 변환 실패");
        }
        const void *member = args[i + 1]->ptr;
        uint32_t mlen = args[i + 1]->len;

        uint64_t update[SL_MAX_LEVEL];
        uint64_t exist_off = sl_find_member(h, zsh, member, mlen);
        if (exist_off == SL_INVALID_OFFSET) goto corrupt;
        SkipNode *existing = (exist_off != OFFSET_NULL) ? core_sn(h, exist_off) : NULL;

        if (existing)
        {
            if (flags & ZADD_NX) continue;
            double old = existing->score;
            int doit = 1;
            if ((flags & ZADD_GT) && score <= old) doit = 0;
            if ((flags & ZADD_LT) && score >= old) doit = 0;
            if (doit && score != old)
            {
                if (sl_move_path(h, zsh, exist_off, score, update) != SHM_OK) goto corrupt;
                uint32_t lv = sl_random_level();
                if (lv > zsh->cur_level)
                {
                    for (uint32_t li = zsh->cur_level; li < lv; li++) update[li] = zsh->head_offset;
                    zsh->cur_level = lv;
                }
                existing->score = score;
                existing->level_count = lv;
                for (uint32_t li = 0; li < lv; li++)
                {
                    existing->forward[li] = core_sn(h, update[li])->forward[li];
                    core_sn(h, update[li])->forward[li] = exist_off;
                }
                for (uint32_t li = lv; li < SL_MAX_LEVEL; li++) existing->forward[li] = OFFSET_NULL;
                if (existing->forward[0] != OFFSET_NULL) core_sn(h, existing->forward[0])->backward_offset = exist_off;
                else zsh->tail_offset = exist_off;
                existing->backward_offset = update[0];
                total_changed++;
            }
        }
        else
        {
            if (flags & ZADD_XX) continue;
            uint32_t lv = sl_random_level();
            /* 노드 할당 성공 후에만 cur_level 갱신 (OOM 시 빈 레벨 오염 차단) */
            uint64_t n = sl_node_alloc(h, score, member, mlen, lv);
            if (n == OFFSET_NULL)
            {
                zs_unlock(h, zsh_off);
                return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
            }
            zsh = zs_hdr(h, zsh_off);
            if (sl_find_update(h, zsh, score, member, mlen, update) == SL_INVALID_OFFSET)
            {
                sl_node_free(h, n);
                goto corrupt;
            }
            if (lv > zsh->cur_level)
            {
                for (uint32_t li = zsh->cur_level; li < lv; li++) update[li] = zsh->head_offset;
                zsh->cur_level = lv;
            }
            SkipNode *sn = core_sn(h, n);
            for (uint32_t li = 0; li < lv; li++)
            {
                sn->forward[li] = core_sn(h, update[li])->forward[li];
                core_sn(h, update[li])->forward[li] = n;
            }
            sn->backward_offset = update[0];
            if (sn->forward[0] != OFFSET_NULL) core_sn(h, sn->forward[0])->backward_offset = n;
            else zsh->tail_offset = n;
            zsh->length++;
            total_added++;
        }
    }
    zs_unlock(h, zsh_off);
    return reply_integer(h, (flags & ZADD_CH) ? (total_added + total_changed) : total_added);
corrupt:
    zs_unlock(h, zsh_off);
    return reply_error(h, SHM_ERR_CORRUPT, "invalid ZSET path");
}

/* ── ZREM ────────────────────────────────────────────────── */
s_replyObject *cmd_zrem(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: ZREM key member");
    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);
    int64_t removed = 0;
    for (uint32_t i = 2; i < argc; i++)
    {
        uint64_t n = sl_find_member(h, zsh, args[i]->ptr, args[i]->len);
        if (n == SL_INVALID_OFFSET) goto corrupt;
        if (n == OFFSET_NULL) continue;
        uint64_t upd[SL_MAX_LEVEL];
        SkipNode *sn = core_sn(h, n);
        if (sl_find_update(h, zsh, sn->score, OFF2PTR(h, sn->member_offset), sn->member_len, upd) != n ||
            sl_unlink(h, zsh, n, upd) != SHM_OK) goto corrupt;
        sl_node_free(h, n);
        zsh->length--;
        removed++;
    }
    zs_unlock(h, zsh_off);
    return reply_integer(h, removed);
corrupt:
    zs_unlock(h, zsh_off);
    return reply_error(h, SHM_ERR_CORRUPT, "invalid ZSET path");
}

/* ── ZSCORE ──────────────────────────────────────────────── */
s_replyObject *cmd_zscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, "usage: ZSCORE key member");
    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);
    uint64_t n = sl_find_member(h, zsh, args[2]->ptr, args[2]->len);
    if (n == SL_INVALID_OFFSET) goto corrupt;
    if (n == OFFSET_NULL)
    {
        zs_unlock(h, zsh_off);
        return reply_nil(h);
    }
    double sc = core_sn(h, n)->score;
    zs_unlock(h, zsh_off);
    char buf[64];
    int bl = snprintf(buf, sizeof(buf), "%.17g", sc);
    s_replyObject *r = reply_string(h, buf, (size_t)(bl > 0 ? bl : 0));
    return r ? r : reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
corrupt:
    zs_unlock(h, zsh_off);
    return reply_error(h, SHM_ERR_CORRUPT, "invalid ZSET path");
}

/* ── ZINCRBY ─────────────────────────────────────────────
 * [FIX-1] 조회 + 삽입을 동일 mutex 구간으로 묶어 TOCTOU 제거.
 * ─────────────────────────────────────────────────────── */
s_replyObject *cmd_zincrby(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZINCRBY key delta member");
    double delta;
    if (zs_parse_number(args[2], &delta, NULL) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "delta 변환 실패");
    const void *member = args[3]->ptr;
    uint32_t mlen = args[3]->len;
    if (!mlen) return reply_error(h, SHM_ERR_INVAL, "member 비어있음");

    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 1, &zsh_off);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);

    double new_sc = delta;
    uint64_t exist_off = sl_find_member(h, zsh, member, mlen);
    if (exist_off == SL_INVALID_OFFSET) goto corrupt;
    if (exist_off != OFFSET_NULL) new_sc = core_sn(h, exist_off)->score + delta;
    if (isnan(new_sc))
    {
        zs_unlock(h, zsh_off);
        return reply_error(h, SHM_ERR_INVAL, "결과 score 가 NaN");
    }

    uint64_t update[SL_MAX_LEVEL];
    if (exist_off != OFFSET_NULL)
    {
        SkipNode *sn = core_sn(h, exist_off);
        if (sl_move_path(h, zsh, exist_off, new_sc, update) != SHM_OK) goto corrupt;
        uint32_t lv = sl_random_level();
        if (lv > zsh->cur_level)
        {
            for (uint32_t li = zsh->cur_level; li < lv; li++) update[li] = zsh->head_offset;
            zsh->cur_level = lv;
        }
        sn->score = new_sc;
        sn->level_count = lv;
        for (uint32_t li = 0; li < lv; li++)
        {
            sn->forward[li] = core_sn(h, update[li])->forward[li];
            core_sn(h, update[li])->forward[li] = exist_off;
        }
        for (uint32_t li = lv; li < SL_MAX_LEVEL; li++) sn->forward[li] = OFFSET_NULL;
        if (sn->forward[0] != OFFSET_NULL) core_sn(h, sn->forward[0])->backward_offset = exist_off;
        else zsh->tail_offset = exist_off;
        sn->backward_offset = update[0];
    }
    else
    {
        uint32_t lv = sl_random_level();
        /* 노드 할당 성공 후에만 cur_level 갱신 */
        uint64_t n = sl_node_alloc(h, new_sc, member, mlen, lv);
        if (n == OFFSET_NULL)
        {
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        zsh = zs_hdr(h, zsh_off);
        if (sl_find_update(h, zsh, new_sc, member, mlen, update) == SL_INVALID_OFFSET)
        {
            sl_node_free(h, n);
            goto corrupt;
        }
        if (lv > zsh->cur_level)
        {
            for (uint32_t li = zsh->cur_level; li < lv; li++) update[li] = zsh->head_offset;
            zsh->cur_level = lv;
        }
        SkipNode *sn = core_sn(h, n);
        for (uint32_t li = 0; li < lv; li++)
        {
            sn->forward[li] = core_sn(h, update[li])->forward[li];
            core_sn(h, update[li])->forward[li] = n;
        }
        sn->backward_offset = update[0];
        if (sn->forward[0] != OFFSET_NULL) core_sn(h, sn->forward[0])->backward_offset = n;
        else zsh->tail_offset = n;
        zsh->length++;
    }

    zs_unlock(h, zsh_off);
    char rbuf[64];
    int rl = snprintf(rbuf, sizeof(rbuf), "%.17g", new_sc);
    s_replyObject *r = reply_string(h, rbuf, (size_t)(rl > 0 ? rl : 0));
    return r ? r : reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
corrupt:
    zs_unlock(h, zsh_off);
    return reply_error(h, SHM_ERR_CORRUPT, "invalid ZSET path");
}

/* ── ZRANK / ZREVRANK ────────────────────────────────────── */
static s_replyObject *zrank_impl(MRedisHandle *h, string_t *args[],
                                 uint32_t argc, int rev)
{
    if (argc < 3) return reply_error(h, SHM_ERR_ARGC, rev ? "usage: ZREVRANK key member" : "usage: ZRANK key member");
    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_nil(h);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);
    int64_t rank = 0, found = -1;
    uint64_t cur = core_sn(h, zsh->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur))
        {
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
        }
        SkipNode *sn = core_sn(h, cur);
        if (sn->member_len == args[2]->len &&
            (sn->member_len == 0 || (zs_mapped(h, sn->member_offset, sn->member_len) && !memcmp(OFF2PTR(h, sn->member_offset), args[2]->ptr, args[2]->len))))
        {
            found = rank;
            break;
        }
        rank++;
        cur = sn->forward[0];
    }
    int64_t len = (int64_t)zsh->length;
    zs_unlock(h, zsh_off);
    if (found < 0) return reply_nil(h);
    return reply_integer(h, rev ? len - 1 - found : found);
}
s_replyObject *cmd_zrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zrank_impl(h, args, argc, 0);
}
s_replyObject *cmd_zrevrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zrank_impl(h, args, argc, 1);
}

/* ── ZCARD ───────────────────────────────────────────────── */
s_replyObject *cmd_zcard(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "usage: ZCARD key");
    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    int64_t len = (int64_t)zs_hdr(h, zsh_off)->length;
    zs_unlock(h, zsh_off);
    return reply_integer(h, len);
}

/* ── ZCOUNT ──────────────────────────────────────────────── */
s_replyObject *cmd_zcount(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZCOUNT key min max");
    double mn, mx;
    int mnx = 0, mxx = 0;
    if (zs_parse_bound(args[2], &mn, &mnx) != SHM_OK || zs_parse_bound(args[3], &mx, &mxx) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "min/max 변환 실패");
    if (mn > mx || (mn == mx && (mnx || mxx))) return reply_integer(h, 0);
    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);
    int64_t cnt = 0;
    uint64_t cur = core_sn(h, zsh->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur))
        {
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
        }
        SkipNode *sn = core_sn(h, cur);
        if (mxx ? (sn->score >= mx) : (sn->score > mx)) break;
        if (mnx ? (sn->score > mn) : (sn->score >= mn)) cnt++;
        cur = sn->forward[0];
    }
    zs_unlock(h, zsh_off);
    return reply_integer(h, cnt);
}

/* ── 범위 결과 → ARRAY 변환 ─────────────────────────────── */
static s_replyObject *build_zrange_reply(MRedisHandle *h,
                                         uint64_t *nodes, int64_t count, int *out_rc)
{
    *out_rc = SHM_ERR_NOMEM;
    if (count < 0 || (uint64_t)count > SIZE_MAX / 2u / sizeof(s_replyObject *))
    {
        *out_rc = SHM_ERR_OVERFLOW;
        return NULL;
    }
    s_replyObject *arr = reply_array(h, (size_t)count * 2u);
    if (!arr) return NULL;
    for (int64_t i = 0; i < count; i++)
    {
        if (!zs_mapped(h, nodes[i], sizeof(SkipNode)))
        {
            *out_rc = SHM_ERR_CORRUPT;
            reply_free(arr);
            return NULL;
        }
        SkipNode *sn = core_sn(h, nodes[i]);
        if (sn->member_len && !zs_mapped(h, sn->member_offset, sn->member_len))
        {
            *out_rc = SHM_ERR_CORRUPT;
            reply_free(arr);
            return NULL;
        }
        s_replyObject *mem = reply_string(h, sn->member_len ? (const char *)OFF2PTR(h, sn->member_offset) : "", sn->member_len);
        char sbuf[64];
        int sl = snprintf(sbuf, sizeof(sbuf), "%.17g", sn->score);
        s_replyObject *sc = reply_string(h, sbuf, (size_t)(sl > 0 ? sl : 0));
        if (!mem || !sc || reply_array_append(arr, mem) != SHM_OK)
        {
            reply_free(mem);
            reply_free(sc);
            reply_free(arr);
            return NULL;
        }
        if (reply_array_append(arr, sc) != SHM_OK)
        {
            reply_free(sc);
            reply_free(arr);
            return NULL;
        }
    }
    *out_rc = SHM_OK;
    return arr;
}

/* ── ZRANGE (표준 Redis 기준: REV 시 0 = 최고 score 역순) ─── */
s_replyObject *cmd_zrange(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZRANGE key start stop [REV]");
    int64_t start, stop;
    if (zs_parse_number(args[2], NULL, &start) != SHM_OK || zs_parse_number(args[3], NULL, &stop) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "start/stop 변환 실패");
    int rev = 0;
    if (argc >= 5)
    {
        if (argc > 5 || !zs_arg_eq(args[4], "REV")) return reply_error(h, SHM_ERR_PARSE, "알 수 없는 옵션");
        rev = 1;
    }

    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);

    if (zsh->length > (uint64_t)INT64_MAX)
    {
        zs_unlock(h, zsh_off);
        return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
    }
    int64_t len = (int64_t)zsh->length;
    if (len == 0)
    {
        zs_unlock(h, zsh_off);
        return reply_array(h, 0);
    }
    if (start < 0) start = len + start;
    if (stop < 0) stop = len + stop;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop)
    {
        zs_unlock(h, zsh_off);
        return reply_array(h, 0);
    }

    uint64_t need = (uint64_t)(stop - start) + 1u;
    if (need > SIZE_MAX / sizeof(uint64_t) || need > SIZE_MAX / 2u / sizeof(s_replyObject *))
    {
        zs_unlock(h, zsh_off);
        return reply_error(h, SHM_ERR_OVERFLOW, mredis_strerror(SHM_ERR_OVERFLOW));
    }
    uint64_t *nodes = (uint64_t *)malloc((size_t)need * sizeof(uint64_t));
    if (!nodes)
    {
        zs_unlock(h, zsh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }
    int64_t filled = 0;

    if (!rev)
    {
        int64_t i = 0;
        uint64_t cur = core_sn(h, zsh->head_offset)->forward[0];
        MRedisChainGuard guard = {0};
        while (cur != OFFSET_NULL && i <= stop)
        {
            if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur))
            {
                free(nodes);
                zs_unlock(h, zsh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            if (i >= start) nodes[filled++] = cur;
            cur = core_sn(h, cur)->forward[0];
            i++;
        }
    }
    else
    {
        int64_t ri = 0;
        uint64_t cur = zsh->tail_offset;
        MRedisChainGuard guard = {0};
        while (cur != OFFSET_NULL && cur != zsh->head_offset && ri <= stop)
        {
            if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur))
            {
                free(nodes);
                zs_unlock(h, zsh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            if (ri >= start) nodes[filled++] = cur;
            SkipNode *sn = core_sn(h, cur);
            if (sn->backward_offset == OFFSET_NULL || sn->backward_offset == zsh->head_offset) break;
            if (!zs_mapped(h, sn->backward_offset, sizeof(SkipNode)))
            {
                free(nodes);
                zs_unlock(h, zsh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            if (core_sn(h, sn->backward_offset)->member_offset == OFFSET_NULL) break;
            cur = sn->backward_offset;
            ri++;
        }
    }
    int build_rc = SHM_OK;
    s_replyObject *arr = build_zrange_reply(h, nodes, filled, &build_rc);
    free(nodes);
    zs_unlock(h, zsh_off);
    return arr ? arr : reply_error(h, build_rc, mredis_strerror(build_rc));
}

/* ── ZRANGEBYSCORE ───────────────────────────────────────── */
s_replyObject *cmd_zrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (argc < 4) return reply_error(h, SHM_ERR_ARGC, "usage: ZRANGEBYSCORE key min max [REV] [LIMIT offset count]");
    double mn, mx;
    int mnx = 0, mxx = 0;
    if (zs_parse_bound(args[2], &mn, &mnx) != SHM_OK || zs_parse_bound(args[3], &mx, &mxx) != SHM_OK) return reply_error(h, SHM_ERR_PARSE, "min/max 변환 실패");
    int rev = 0;
    int64_t loff = 0, lcnt = -1;
    for (uint32_t i = 4; i < argc; i++)
    {
        if (zs_arg_eq(args[i], "REV")) rev = 1;
        else if (zs_arg_eq(args[i], "LIMIT") && i + 2 < argc)
        {
            if (zs_parse_number(args[i + 1], NULL, &loff) != SHM_OK || zs_parse_number(args[i + 2], NULL, &lcnt) != SHM_OK || loff < 0) return reply_error(h, SHM_ERR_PARSE, "LIMIT 변환 실패");
            i += 2;
        }
        else return reply_error(h, SHM_ERR_PARSE, "알 수 없는 옵션");
    }
    if (mn > mx || (mn == mx && (mnx || mxx))) return reply_array(h, 0);

    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);

    int64_t cap = 16, filled = 0, skipped = 0;
    uint64_t *nodes = (uint64_t *)malloc((size_t)cap * sizeof(uint64_t));
    if (!nodes)
    {
        zs_unlock(h, zsh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    if (!rev)
    {
        uint64_t cur = core_sn(h, zsh->head_offset)->forward[0];
        MRedisChainGuard guard = {0};
        while (cur != OFFSET_NULL)
        {
            if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur))
            {
                free(nodes);
                zs_unlock(h, zsh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            SkipNode *sn = core_sn(h, cur);
            if (mxx ? (sn->score >= mx) : (sn->score > mx)) break;
            if (mnx ? (sn->score > mn) : (sn->score >= mn))
            {
                if (skipped < loff)
                {
                    skipped++;
                }
                else
                {
                    if (lcnt >= 0 && filled >= lcnt) break;
                    if (filled >= cap)
                    {
                        if (cap > INT64_MAX / 2 || (uint64_t)cap > SIZE_MAX / 2u / sizeof(uint64_t))
                        {
                            free(nodes);
                            zs_unlock(h, zsh_off);
                            return reply_error(h, SHM_ERR_OVERFLOW, mredis_strerror(SHM_ERR_OVERFLOW));
                        }
                        cap *= 2;
                        uint64_t *t = (uint64_t *)realloc(nodes, (size_t)cap * sizeof(uint64_t));
                        if (!t)
                        {
                            free(nodes);
                            zs_unlock(h, zsh_off);
                            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
                        }
                        nodes = t;
                    }
                    nodes[filled++] = cur;
                }
            }
            cur = sn->forward[0];
        }
    }
    else
    {
        uint64_t cur = zsh->tail_offset;
        MRedisChainGuard guard = {0};
        while (cur != OFFSET_NULL && cur != zsh->head_offset)
        {
            if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur))
            {
                free(nodes);
                zs_unlock(h, zsh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            SkipNode *sn = core_sn(h, cur);
            if (mnx ? (sn->score <= mn) : (sn->score < mn)) break;
            if (mxx ? (sn->score < mx) : (sn->score <= mx))
            {
                if (skipped < loff)
                {
                    skipped++;
                }
                else
                {
                    if (lcnt >= 0 && filled >= lcnt) break;
                    if (filled >= cap)
                    {
                        if (cap > INT64_MAX / 2 || (uint64_t)cap > SIZE_MAX / 2u / sizeof(uint64_t))
                        {
                            free(nodes);
                            zs_unlock(h, zsh_off);
                            return reply_error(h, SHM_ERR_OVERFLOW, mredis_strerror(SHM_ERR_OVERFLOW));
                        }
                        cap *= 2;
                        uint64_t *t = (uint64_t *)realloc(nodes, (size_t)cap * sizeof(uint64_t));
                        if (!t)
                        {
                            free(nodes);
                            zs_unlock(h, zsh_off);
                            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
                        }
                        nodes = t;
                    }
                    nodes[filled++] = cur;
                }
            }
            if (sn->backward_offset == OFFSET_NULL || sn->backward_offset == zsh->head_offset) break;
            if (!zs_mapped(h, sn->backward_offset, sizeof(SkipNode)))
            {
                free(nodes);
                zs_unlock(h, zsh_off);
                return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
            }
            if (core_sn(h, sn->backward_offset)->member_offset == OFFSET_NULL) break;
            cur = sn->backward_offset;
        }
    }
    int build_rc = SHM_OK;
    s_replyObject *arr = build_zrange_reply(h, nodes, filled, &build_rc);
    free(nodes);
    zs_unlock(h, zsh_off);
    return arr ? arr : reply_error(h, build_rc, mredis_strerror(build_rc));
}

/* ── ZPOPMIN / ZPOPMAX ───────────────────────────────────── */
static s_replyObject *zpop_impl(MRedisHandle *h, string_t *args[],
                                uint32_t argc, int from_min)
{
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, from_min ? "usage: ZPOPMIN key [count]" : "usage: ZPOPMAX key [count]");
    int64_t count = 1;
    if (argc >= 3 && (zs_parse_number(args[2], NULL, &count) != SHM_OK || count <= 0)) return reply_error(h, SHM_ERR_INVAL, "count > 0 필요");

    uint64_t zsh_off;
    int rc = zset_acquire(h, args[1]->ptr, args[1]->len, 0, &zsh_off);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *zsh = zs_hdr(h, zsh_off);
    if ((uint64_t)count > zsh->length) count = (int64_t)zsh->length;
    if (count == 0)
    {
        zs_unlock(h, zsh_off);
        return reply_array(h, 0);
    }
    if ((uint64_t)count > SIZE_MAX / 2 / sizeof(s_replyObject *) || (uint64_t)count > SIZE_MAX / sizeof(uint64_t))
    {
        zs_unlock(h, zsh_off);
        return reply_error(h, SHM_ERR_OVERFLOW, "pop reply too large");
    }

    uint64_t *nodes = (uint64_t *)malloc((size_t)count * sizeof(uint64_t));
    s_replyObject *arr = nodes ? reply_array(h, (size_t)(count * 2)) : NULL;
    if (!nodes || !arr)
    {
        free(nodes);
        reply_free(arr);
        zs_unlock(h, zsh_off);
        return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
    }

    int64_t filled = 0;
    uint64_t cur = from_min ? core_sn(h, zsh->head_offset)->forward[0] : zsh->tail_offset;
    uint64_t previous = from_min ? zsh->head_offset : OFFSET_NULL;
    MRedisChainGuard guard = {0};
    while (cur != OFFSET_NULL && cur != zsh->head_offset && filled < count)
    {
        if (!mredis_chain_step(&guard, cur) || !sl_node_valid(h, cur))
        {
            free(nodes);
            reply_free(arr);
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "zset node outside store");
        }
        SkipNode *sn = core_sn(h, cur);
        if ((from_min ? sn->backward_offset : sn->forward[0]) != previous) goto corrupt;
        previous = cur;
        if (sn->member_len && !zs_mapped(h, sn->member_offset, sn->member_len))
        {
            free(nodes);
            reply_free(arr);
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_CORRUPT, "zset member outside store");
        }
        s_replyObject *mem = reply_string(h, sn->member_len ? (const char *)OFF2PTR(h, sn->member_offset) : "", sn->member_len);
        char sbuf[64];
        int sl = snprintf(sbuf, sizeof(sbuf), "%.17g", sn->score);
        s_replyObject *sc = reply_string(h, sbuf, (size_t)(sl > 0 ? sl : 0));
        if (!mem || !sc || reply_array_append(arr, mem) != SHM_OK)
        {
            reply_free(mem);
            reply_free(sc);
            reply_free(arr);
            free(nodes);
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        if (reply_array_append(arr, sc) != SHM_OK)
        {
            reply_free(sc);
            reply_free(arr);
            free(nodes);
            zs_unlock(h, zsh_off);
            return reply_error(h, SHM_ERR_NOMEM, mredis_strerror(SHM_ERR_NOMEM));
        }
        nodes[filled++] = cur;
        cur = from_min ? sn->forward[0] : sn->backward_offset;
    }

    if (filled != count) goto corrupt;
    for (int64_t i = 0; i < filled; i++)
    {
        uint64_t n = nodes[i];
        SkipNode *sn = core_sn(h, n);
        uint64_t upd[SL_MAX_LEVEL];
        if (sl_find_update(h, zsh, sn->score, OFF2PTR(h, sn->member_offset), sn->member_len, upd) != n ||
            sl_unlink(h, zsh, n, upd) != SHM_OK) goto corrupt;
        sl_node_free(h, n);
        zsh->length--;
    }
    free(nodes);
    zs_unlock(h, zsh_off);
    return arr;
corrupt:
    free(nodes);
    reply_free(arr);
    zs_unlock(h, zsh_off);
    return reply_error(h, SHM_ERR_CORRUPT, "invalid POP selection");
}
s_replyObject *cmd_zpopmin(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zpop_impl(h, args, argc, 1);
}
s_replyObject *cmd_zpopmax(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zpop_impl(h, args, argc, 0);
}

/* ── ENTRY_ZSET drop ────────────────────────────────────────
 * ① bucket lock → ZSetHeader.mutex lock → NameEntry 체인에서 제거 → bucket unlock
 * ② 모든 SkipNode 해제 → unlock → mutex destroy → ZSetHeader 힙 해제
 * ─────────────────────────────────────────────────────────── */
int drop_zset(MRedisHandle *h, const void *key, uint32_t klen)
{
    if (!klen) return SHM_ERR_NOT_FOUND;
    uint32_t idx = (uint32_t)(mredis_hash(key, klen) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *bk = core_get_bucket(h, idx);
    uint64_t prev = OFFSET_NULL;
    uint64_t ne_off;
    if (bucket_lock_find(h, idx, key, klen, ENTRY_ZSET, &prev, &ne_off) != SHM_OK) return SHM_ERR_CORRUPT;
    if (ne_off == OFFSET_NULL)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *ne = (NameEntry *)OFF2PTR(h, ne_off);
    uint64_t zsh_off = ne->data_offset;
    /* 버킷 락 보유 중 헤더 뮤텍스 확보 -> 동시 커맨드 UAF 차단 */
    if (zs_lock(h, zsh_off) != SHM_OK)
    {
        bucket_unlock(h, idx);
        return SHM_ERR_CORRUPT;
    }

    ZSetHeader *zsh = zs_hdr(h, zsh_off);
    uint64_t seen = 0, last = zsh->head_offset;
    for (uint64_t off = core_sn(h, last)->forward[0]; off != OFFSET_NULL; off = core_sn(h, off)->forward[0])
    {
        if (++seen > zsh->length || !sl_node_valid(h, off) || core_sn(h, off)->backward_offset != last) goto corrupt;
        last = off;
    }
    if (seen != zsh->length || (seen && last != zsh->tail_offset)) goto corrupt;
    if (prev == OFFSET_NULL) bk->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, prev))->next_offset = ne->next_offset;
    nameentry_free(h, ne_off);
    bucket_unlock(h, idx);

    uint64_t cur = core_sn(h, zsh->head_offset)->forward[0];
    while (cur != OFFSET_NULL)
    {
        if (!zs_mapped(h, cur, sizeof(SkipNode))) break;
        uint64_t nx = core_sn(h, cur)->forward[0];
        sl_node_free(h, cur);
        cur = nx;
    }
    heap_free(h, zsh->head_offset);
    zs_unlock(h, zsh_off);
    pthread_mutex_destroy(&zs_hdr(h, zsh_off)->mutex);
    heap_free(h, zsh_off);

    LOG_TRACE("DEL(ZSET): '%.*s'", klen, (const char *)key);
    return SHM_OK;
corrupt:
    zs_unlock(h, zsh_off);
    bucket_unlock(h, idx);
    return SHM_ERR_CORRUPT;
}

/* ── 구간 삭제: 인자를 모두 검증한 뒤 해당 key 의 쓰기 락으로 처리 ── */
typedef struct
{
    double value;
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

    char text[128], *end;
    if (!value.len || value.len >= sizeof(text)) return SHM_ERR_PARSE;
    for (uint32_t i = 0; i < value.len; i++)
        if ((unsigned char)value.ptr[i] <= ' ' || (unsigned char)value.ptr[i] == 127) return SHM_ERR_PARSE;
    memcpy(text, value.ptr, value.len);
    text[value.len] = 0;
    errno = 0;
    double number = strtod(text, &end);
    if (errno == ERANGE || end != text + value.len || end == text || !isfinite(number)) return SHM_ERR_PARSE;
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
static int rr_selected(const RRemSpec *spec, uint64_t rank, double score)
{
    if (spec->by_rank) return rank >= spec->first && rank <= spec->last;
    int lo = spec->min.infinity ? -spec->min.infinity : (score > spec->min.value) - (score < spec->min.value);
    int hi = spec->max.infinity ? -spec->max.infinity : (score > spec->max.value) - (score < spec->max.value);
    if (spec->min.infinity && isinf(score) && ((score < 0) ? -1 : 1) == spec->min.infinity) lo = 0;
    if (spec->max.infinity && isinf(score) && ((score < 0) ? -1 : 1) == spec->max.infinity) hi = 0;
    return (lo > 0 || (!lo && !spec->min.exclusive)) && (hi < 0 || (!hi && !spec->max.exclusive));
}

/* Pin NameEntry until the ZSET mutex is held; missing/wrong-type never creates. */
static int zrange_acquire(MRedisHandle *h, const string_t *key, uint64_t *offset)
{
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    uint32_t bucket = (uint32_t)(mredis_hash(key->ptr, key->len) % core_mredis_hdr(h)->hash_table_size);
    uint64_t entry;
    if (bucket_lock_find(h, bucket, key->ptr, key->len, 0, NULL, &entry) != SHM_OK) return SHM_ERR_CORRUPT;
    if (entry == OFFSET_NULL)
    {
        bucket_unlock(h, bucket);
        return SHM_ERR_NOT_FOUND;
    }
    NameEntry *name = OFF2PTR(h, entry);
    if (name->type != ENTRY_ZSET)
    {
        bucket_unlock(h, bucket);
        return SHM_ERR_TYPE;
    }
    *offset = name->data_offset;
    int rc = zs_lock(h, *offset);
    bucket_unlock(h, bucket);
    return rc;
}
static s_replyObject *zremrange(MRedisHandle *h, string_t **args, uint32_t argc, int by_rank)
{
    RRemSpec spec;
    int rc = rr_parse(args, argc, by_rank, &spec);
    if (rc != SHM_OK) return reply_error(h, rc, by_rank ? "usage: ZREMRANGEBYRANK key start stop" : "usage: ZREMRANGEBYSCORE key min max");
    uint64_t offset;
    rc = zrange_acquire(h, args[1], &offset);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *header = OFF2PTR(h, offset);
    rc = rr_limits(&spec, header->length);
    uint64_t rank = 0, removed = 0;
    uint64_t current = core_sn(h, header->head_offset)->forward[0];
    MRedisChainGuard guard = {0};
    if (rc > 0) while (current != OFFSET_NULL)
    {
        if (!mredis_chain_step(&guard, current) || !sl_node_valid(h, current))
        {
            rc = SHM_ERR_CORRUPT;
            break;
        }
        SkipNode *node = core_sn(h, current);
        uint64_t next = node->forward[0];
        if (rr_selected(&spec, rank, node->score))
        {
            uint64_t update[SL_MAX_LEVEL];
            if (sl_find_update(h, header, node->score, OFF2PTR(h, node->member_offset), node->member_len, update) != current ||
                sl_unlink(h, header, current, update) != SHM_OK)
            {
                rc = SHM_ERR_CORRUPT;
                break;
            }
            sl_node_free(h, current);
            header->length--;
            removed++;
        }
        current = next;
        rank++;
    }
    pthread_mutex_unlock(&header->mutex);
    return rc < 0 ? reply_error(h, rc, mredis_strerror(rc)) : reply_integer(h, (int64_t)removed);
}
s_replyObject *cmd_zrevrange(MRedisHandle *h, string_t **args, uint32_t argc)
{
    RRemSpec spec;
    int rc = rr_parse(args, argc, 1, &spec);
    if (rc != SHM_OK) return reply_error(h, rc, "usage: ZREVRANGE key start stop");
    uint64_t offset;
    rc = zrange_acquire(h, args[1], &offset);
    if (rc == SHM_ERR_NOT_FOUND) return reply_array(h, 0);
    if (rc != SHM_OK) return reply_error(h, rc, mredis_strerror(rc));
    ZSetHeader *header = OFF2PTR(h, offset);
    rc = rr_limits(&spec, header->length);
    if (rc <= 0)
    {
        pthread_mutex_unlock(&header->mutex);
        return rc < 0 ? reply_error(h, rc, mredis_strerror(rc)) : reply_array(h, 0);
    }
    uint64_t need = spec.last - spec.first + 1;
    if (need > SIZE_MAX / sizeof(uint64_t) || need > SIZE_MAX / 2u / sizeof(s_replyObject *))
    {
        pthread_mutex_unlock(&header->mutex);
        return reply_error(h, SHM_ERR_OVERFLOW, "range reply size overflow");
    }
    uint64_t *nodes = malloc((size_t)need * sizeof(uint64_t));
    if (!nodes)
    {
        pthread_mutex_unlock(&header->mutex);
        return reply_error(h, SHM_ERR_NOMEM, "range reply allocation failed");
    }
    uint64_t rank = 0, filled = 0, current = header->tail_offset;
    MRedisChainGuard guard = {0};
    while (current != OFFSET_NULL && current != header->head_offset && rank <= spec.last)
    {
        if (!mredis_chain_step(&guard, current) || !sl_node_valid(h, current))
        {
            free(nodes);
            pthread_mutex_unlock(&header->mutex);
            return reply_error(h, SHM_ERR_CORRUPT, mredis_strerror(SHM_ERR_CORRUPT));
        }
        SkipNode *node = core_sn(h, current);
        if (rank >= spec.first) nodes[filled++] = current;
        current = node->backward_offset;
        rank++;
    }
    int build_rc = SHM_OK;
    s_replyObject *result = build_zrange_reply(h, nodes, (int64_t)filled, &build_rc);
    free(nodes);
    pthread_mutex_unlock(&header->mutex);
    return result ? result : reply_error(h, build_rc, mredis_strerror(build_rc));
}

s_replyObject *cmd_zremrangebyrank(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zremrange(h, args, argc, 1);
}

s_replyObject *cmd_zremrangebyscore(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return zremrange(h, args, argc, 0);
}

void zset_release(MRedisHandle *h, uint64_t off)
{
    pthread_mutex_unlock(&((ZSetHeader *)OFF2PTR(h, off))->mutex);
}
