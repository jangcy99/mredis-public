#include "journal.h"
#include "latest_record.h"
/* A complete audit holds the namespace and heap stable and only inspects
 * containers whose mutex it can acquire immediately. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "hash_field_dict.h"

#include "cmd_bset.h"
#include "cmd_cset.h"
#include "cmd_del.h"
#include "cmd_dispatch.h"
#include "cmd_hash.h"
#include "cmd_hiset.h"
#include "cmd_keys.h"
#include "cmd_kv.h"
#include "cmd_pubsub.h"
#include "cmd_set.h"
#include "cmd_zset.h"
#include "cmd_zhset.h"
#include "cmd_chset.h"
#include "cmd_lhset.h"
#include "cmd_lset.h"
#include "cmd_bhset.h"
#include "cmd_mlhset.h"
#include "skiplist.h"

#define BLK_HDR_PTR(h, off) ((BlockHeader *)OFF2PTR(h, off))
/* 물리 블록 전체 크기 */
#define BLK_FULL_SIZE(sz) ((sz) + BLK_OVERHEAD)

/* 다음 인접 블록 SHM 오프셋 */
#define BLK_NEXT_OFF(off, sz) ((off) + BLK_FULL_SIZE(sz))
/* ============================================================
 *  HashSet for collected offsets (간단한 linear probe)
 * ============================================================ */
#define AUDIT_SET_SIZE 131072 /* 더 큰 prime */

typedef struct OffsetSet
{
    struct OffsetSet *allocated;
    uint64_t *slots;
    uint32_t capacity;
    uint32_t count;
    int oom;
    int invalid;
} OffsetSet;

static OffsetSet *offset_set_create(void)
{
    OffsetSet *set = (OffsetSet *)calloc(1, sizeof(OffsetSet));
    if (!set) return NULL;
    set->capacity = AUDIT_SET_SIZE;
    set->slots = (uint64_t *)calloc(set->capacity, sizeof(uint64_t));
    if (!set->slots)
    {
        free(set);
        return NULL;
    }
    return set;
}

static void offset_set_destroy(OffsetSet *set)
{
    if (set)
    {
        free(set->slots);
        free(set);
    }
}

static uint32_t offset_hash(uint64_t off, uint32_t cap)
{
    return (uint32_t)((off ^ (off >> 32)) % cap);
}

static int offset_set_grow(OffsetSet *set)
{
    if (set->capacity > UINT32_MAX / 2) return 0;
    uint32_t new_cap = set->capacity * 2;
    uint64_t *new_slots = (uint64_t *)calloc(new_cap, sizeof(uint64_t));
    if (!new_slots) return 0;
    for (uint32_t i = 0; i < set->capacity; i++)
    {
        uint64_t v = set->slots[i];
        if (!v) continue;
        uint32_t idx = offset_hash(v, new_cap);
        for (uint32_t k = 0; k < new_cap; k++)
        {
            uint32_t pos = (idx + k) % new_cap;
            if (new_slots[pos] == 0)
            {
                new_slots[pos] = v;
                break;
            }
        }
    }
    free(set->slots);
    set->slots = new_slots;
    set->capacity = new_cap;
    return 1;
}

static int offset_set_insert(OffsetSet *set, uint64_t off)
{
    if (!set || off == OFFSET_NULL) return 0;
    if (off == 0)
    {
        set->invalid = 1;
        return 0;
    }
    if ((uint64_t)(set->count + 1) * 10ULL >= (uint64_t)set->capacity * 7ULL)
    {
        if (!offset_set_grow(set)) set->oom = 1;
    }
    uint32_t idx = offset_hash(off, set->capacity);
    for (uint32_t i = 0; i < set->capacity; i++)
    {
        uint32_t pos = (idx + i) % set->capacity;
        if (set->slots[pos] == 0 || set->slots[pos] == off)
        {
            if (set->slots[pos] == 0) set->count++;
            set->slots[pos] = off;
            return 1;
        }
    }
    set->oom = 1;
    return 0; /* full */
}

static int offset_set_contains(OffsetSet *set, uint64_t off)
{
    if (!set || off == OFFSET_NULL) return 0;
    uint32_t idx = offset_hash(off, set->capacity);
    for (uint32_t i = 0; i < set->capacity; i++)
    {
        uint32_t pos = (idx + i) % set->capacity;
        if (set->slots[pos] == 0) return 0;
        if (set->slots[pos] == off) return 1;
    }
    return 0;
}

/* ============================================================
 *  참조 offset 수집 (더 철저하게)
 * ============================================================ */

/* allocated is built from verified boundary tags while holding heap_mutex. */
static uint64_t audit_bytes(MRedisHandle *h, OffsetSet *set, uint64_t off)
{
    if (!offset_set_contains(set->allocated, off)) return 0;
    return blk_hdr_size(*BLK_HDR_PTR(h, off - sizeof(BlockHeader)));
}

static int audit_array(MRedisHandle *h, OffsetSet *set, uint64_t off, uint64_t count, size_t width)
{
    return !count || count <= audit_bytes(h, set, off) / width;
}

static int audit_trylock(pthread_mutex_t *mutex)
{
    int rc = pthread_mutex_trylock(mutex);
    if (rc == EOWNERDEAD) pthread_mutex_unlock(mutex);
    return rc == 0;
}

static int collect_body(MRedisHandle *h, OffsetSet *set, const NameEntry *ne)
{
    switch (ne->type)
    {
    case ENTRY_PUBSUBX_RECORD:
    {
        LatestRecord *record = OFF2PTR(h, ne->data_offset);
        if (record->payload_offset != OFFSET_NULL) offset_set_insert(set, record->payload_offset);
        break;
    }
    case ENTRY_PUBSUB:
    {
        PublishHeader *p = OFF2PTR(h, ne->data_offset);
        if (p->format_version != PUBSUB_FORMAT_VERSION || p->subscriber_count > p->subscriber_capacity) return 0;
        offset_set_insert(set, p->channel_offset);
        offset_set_insert(set, p->subscriber_offset);
        if (!audit_array(h, set, p->subscriber_offset, p->subscriber_count, sizeof(PubSubSubscriber))) return 0;
        PubSubSubscriber *subs = p->subscriber_count ? OFF2PTR(h, p->subscriber_offset) : NULL;
        for (uint32_t i = 0; i < p->subscriber_count; i++)
        {
            uint64_t off = subs[i].head_offset;
            MRedisChainGuard guard = {0};
            while (off != OFFSET_NULL)
            {
                if (!mredis_chain_step(&guard, off) || !audit_array(h, set, off, 1, sizeof(PublishEntry))) return 0;
                PublishEntry *e = OFF2PTR(h, off);
                offset_set_insert(set, off);
                offset_set_insert(set, e->data_offset);
                off = e->next_offset;
            }
        }
        break;
    }
    case ENTRY_MLHSET:
    {
        MLHHeader *hd = OFF2PTR(h, ne->data_offset);
        if (hd->schema_offset != OFFSET_NULL) offset_set_insert(set, hd->schema_offset);
        if (hd->rows_offset != OFFSET_NULL) offset_set_insert(set, hd->rows_offset);
        if (hd->nindex > MLH_MAX_INDEX || !audit_array(h, set, hd->rows_offset, hd->count, sizeof(uint64_t))) return 0;
        uint64_t *a = hd->count ? OFF2PTR(h, hd->rows_offset) : NULL;
        for (uint64_t i = 0; i < hd->count; i++)
        {
            if (!audit_array(h, set, a[i], 1, sizeof(MLHRow))) return 0;
            MLHRow *r = OFF2PTR(h, a[i]);
            offset_set_insert(set, a[i]);
            offset_set_insert(set, r->id_offset);
            if (r->values_offset != OFFSET_NULL) offset_set_insert(set, r->values_offset);
            for (uint32_t j = 0; j < hd->nindex; j++)
                if (r->score_offset[j] != OFFSET_NULL) offset_set_insert(set, r->score_offset[j]);
        }
        for (uint32_t i = 0; i < hd->nindex; i++)
        {
            offset_set_insert(set, hd->index[i].name_offset);
            if (hd->index[i].array_offset != OFFSET_NULL) offset_set_insert(set, hd->index[i].array_offset);
        }
        break;
    }
    case ENTRY_KV:
    {
        KVNode *kv = (KVNode *)OFF2PTR(h, ne->data_offset);
        if (kv->val_offset != OFFSET_NULL) offset_set_insert(set, kv->val_offset);
        break;
    }
    case ENTRY_ZSET:
    {
        ZSetHeader *zh = (ZSetHeader *)OFF2PTR(h, ne->data_offset);
        uint64_t cur = zh->head_offset;
        MRedisChainGuard guard = {0};
        while (cur != OFFSET_NULL)
        {
            if (!mredis_chain_step(&guard, cur) || !audit_array(h, set, cur, 1, sizeof(SkipNode))) return 0;
            SkipNode *sn = (SkipNode *)OFF2PTR(h, cur);
            offset_set_insert(set, cur); /* SkipNode */
            if (sn->member_offset != OFFSET_NULL) offset_set_insert(set, sn->member_offset);
            cur = sn->forward[0];
        }
        break;
    }
    case ENTRY_HASH:
    {
        HashHeader *hh = (HashHeader *)OFF2PTR(h, ne->data_offset);
        if (!hh->n_buckets || audit_bytes(h, set, ne->data_offset) < sizeof(*hh) + (uint64_t)hh->n_buckets * sizeof(uint64_t)) return 0;
        uint64_t *bkts = hh_field_buckets(hh);
        for (uint32_t i = 0; i < hh->n_buckets; i++)
        {
            uint64_t fcur = bkts[i];
            MRedisChainGuard guard = {0};
            while (fcur != OFFSET_NULL)
            {
                if (!mredis_chain_step(&guard, fcur) || !audit_array(h, set, fcur, 1, sizeof(FieldEntry))) return 0;
                FieldEntry *fe = (FieldEntry *)OFF2PTR(h, fcur);
                offset_set_insert(set, fcur);
                if (fe->field_offset != OFFSET_NULL) offset_set_insert(set, fe->field_offset);
                if (fe->val_offset != OFFSET_NULL) offset_set_insert(set, fe->val_offset);
                fcur = fe->next_offset;
            }
        }
        break;
    }
    case ENTRY_BSET:
    {
        BSetHeader *bh = (BSetHeader *)OFF2PTR(h, ne->data_offset);
        offset_set_insert(set, bh->array_offset);
        if (!audit_array(h, set, bh->array_offset, bh->count, sizeof(BSetEntry))) return 0;
        BSetEntry *arr = bh->count ? OFF2PTR(h, bh->array_offset) : NULL;
        for (uint64_t i = 0; i < bh->count; i++)
        {
            if (arr[i].offset != OFFSET_NULL) offset_set_insert(set, arr[i].offset);
        }
        break;
    }
    case ENTRY_ZHSET:
    {
        ZHHeader *zh = (ZHHeader *)OFF2PTR(h, ne->data_offset);
        if (zh->bucket_offset != OFFSET_NULL) offset_set_insert(set, zh->bucket_offset); /* field hash 배열 */
        uint64_t cur = zh->head_offset;
        MRedisChainGuard guard = {0};
        while (cur != OFFSET_NULL)
        {
            if (!mredis_chain_step(&guard, cur) || !audit_array(h, set, cur, 1, sizeof(ZHNode) + sizeof(uint64_t))) return 0;
            ZHNode *zn = (ZHNode *)OFF2PTR(h, cur);
            offset_set_insert(set, cur); /* ZHNode (sentinel 포함) */
            if (zn->data_offset != OFFSET_NULL) offset_set_insert(set, zn->data_offset); /* [field][value] */
            cur = zn->forward[0];
        }
        break;
    }
    case ENTRY_CHSET:
    {
        CHHeader *ch = (CHHeader *)OFF2PTR(h, ne->data_offset);
        if (ch->schema_offset != OFFSET_NULL && ch->schema_offset != 0) offset_set_insert(set, ch->schema_offset); /* 스키마 blob */
        uint64_t cur = ch->chunk_head;
        MRedisChainGuard guard = {0};
        while (cur != OFFSET_NULL)
        {
            if (!mredis_chain_step(&guard, cur) || !audit_array(h, set, cur, 1, sizeof(CHChunk))) return 0;
            CHChunk *c = (CHChunk *)OFF2PTR(h, cur);
            if (c->count > CHSET_CHUNK) return 0;
            offset_set_insert(set, cur); /* 청크 */
            for (uint32_t i = 0; i < c->count; i++)
                if (c->e[i].row_offset != OFFSET_NULL) offset_set_insert(set, c->e[i].row_offset); /* 행 */
            cur = c->next_offset;
        }
        break;
    }
    case ENTRY_CSET:
    {
        CSetHeader *ch = (CSetHeader *)OFF2PTR(h, ne->data_offset);
        uint64_t c_off = ch->chunk_head;
        MRedisChainGuard guard = {0};
        while (c_off != OFFSET_NULL)
        {
            if (!mredis_chain_step(&guard, c_off) || !audit_array(h, set, c_off, 1, sizeof(CSetChunk))) return 0;
            CSetChunk *c = (CSetChunk *)OFF2PTR(h, c_off);
            if (c->count > CSET_CHUNK) return 0;
            offset_set_insert(set, c_off);
            for (uint32_t i = 0; i < c->count; i++)
            {
                if (!CS_DEL_GET(c, i) && c->entries[i].offset != OFFSET_NULL) offset_set_insert(set, c->entries[i].offset);
            }
            c_off = c->next_off;
        }
        break;
    }
    case ENTRY_SET:
    {
        SetHeader *sh = (SetHeader *)OFF2PTR(h, ne->data_offset);
        if (!sh->n_buckets || sh->n_buckets > SET_BUCKETS) return 0;
        uint32_t nb = sh->n_buckets;
        for (uint32_t i = 0; i < nb; i++)
        {
            uint64_t cur = sh->buckets[i];
            MRedisChainGuard guard = {0};
            while (cur != OFFSET_NULL)
            {
                if (!mredis_chain_step(&guard, cur) || !audit_array(h, set, cur, 1, sizeof(SetEntry))) return 0;
                SetEntry *se = (SetEntry *)OFF2PTR(h, cur);
                offset_set_insert(set, cur);
                if (se->member_offset != OFFSET_NULL) offset_set_insert(set, se->member_offset);
                cur = se->next_offset;
            }
        }
        break;
    }
    case ENTRY_BHSET:
    {
        BHHeader *bh = (BHHeader *)OFF2PTR(h, ne->data_offset);
        if (bh->schema_offset != OFFSET_NULL && bh->schema_offset != 0) offset_set_insert(set, bh->schema_offset);
        if (!audit_array(h, set, bh->array_offset, bh->count, sizeof(BHEntry))) return 0;
        if (bh->array_offset != OFFSET_NULL && bh->array_offset != 0)
        {
            offset_set_insert(set, bh->array_offset);
            BHEntry *arr = bh->count ? OFF2PTR(h, bh->array_offset) : NULL;
            for (uint64_t i = 0; i < bh->count; i++)
                if (arr[i].row_offset != OFFSET_NULL) offset_set_insert(set, arr[i].row_offset);
        }
        break;
    }
    case ENTRY_LSET:
    {
        LSetHeader *lh = (LSetHeader *)OFF2PTR(h, ne->data_offset);
        if (!audit_array(h, set, lh->array_offset, lh->count, sizeof(LSetEntry))) return 0;
        if (lh->array_offset != OFFSET_NULL && lh->array_offset != 0)
        {
            offset_set_insert(set, lh->array_offset);
            LSetEntry *arr = lh->count ? OFF2PTR(h, lh->array_offset) : NULL;
            for (uint64_t i = 0; i < lh->count; i++)
            {
                if (arr[i].score_offset != OFFSET_NULL) offset_set_insert(set, arr[i].score_offset);
                if (arr[i].val_offset != OFFSET_NULL) offset_set_insert(set, arr[i].val_offset);
            }
        }
        break;
    }
    case ENTRY_LHSET:
    {
        LHHeader *lh = (LHHeader *)OFF2PTR(h, ne->data_offset);
        if (lh->schema_offset != OFFSET_NULL && lh->schema_offset != 0) offset_set_insert(set, lh->schema_offset);
        if (!audit_array(h, set, lh->array_offset, lh->count, sizeof(LHEntry))) return 0;
        if (lh->array_offset != OFFSET_NULL && lh->array_offset != 0)
        {
            offset_set_insert(set, lh->array_offset);
            LHEntry *arr = lh->count ? OFF2PTR(h, lh->array_offset) : NULL;
            for (uint64_t i = 0; i < lh->count; i++)
            {
                if (arr[i].score_offset != OFFSET_NULL) offset_set_insert(set, arr[i].score_offset);
                if (arr[i].row_offset != OFFSET_NULL) offset_set_insert(set, arr[i].row_offset);
            }
        }
        break;
    }
    default:
        return 0;
    }
    return !set->oom && !set->invalid;
}

static int collect_nameentry(MRedisHandle *h, OffsetSet *set, const NameEntry *ne)
{
    pthread_mutex_t *mutex = NULL;
    size_t size;
    size_t mutex_offset = SIZE_MAX;
    switch (ne->type)
    {
    case ENTRY_PUBSUBX_RECORD:
        size = sizeof(LatestRecord);
        break;
    case ENTRY_PUBSUB:
        size = sizeof(PublishHeader);
        mutex_offset = offsetof(PublishHeader, mutex);
        break;
    case ENTRY_MLHSET:
        size = sizeof(MLHHeader);
        mutex_offset = offsetof(MLHHeader, mutex);
        break;
    case ENTRY_KV:
        size = sizeof(KVNode);
        break;
    case ENTRY_ZSET:
        size = sizeof(ZSetHeader);
        mutex_offset = offsetof(ZSetHeader, mutex);
        break;
    case ENTRY_HASH:
        size = sizeof(HashHeader);
        mutex_offset = offsetof(HashHeader, mutex);
        break;
    case ENTRY_BSET:
        size = sizeof(BSetHeader);
        mutex_offset = offsetof(BSetHeader, mutex);
        break;
    case ENTRY_ZHSET:
        size = sizeof(ZHHeader);
        mutex_offset = offsetof(ZHHeader, mutex);
        break;
    case ENTRY_CHSET:
        size = sizeof(CHHeader);
        mutex_offset = offsetof(CHHeader, mutex);
        break;
    case ENTRY_CSET:
        size = sizeof(CSetHeader);
        break;
    case ENTRY_SET:
        size = sizeof(SetHeader);
        mutex_offset = offsetof(SetHeader, mutex);
        break;
    case ENTRY_BHSET:
        size = sizeof(BHHeader);
        mutex_offset = offsetof(BHHeader, mutex);
        break;
    case ENTRY_LSET:
        size = sizeof(LSetHeader);
        mutex_offset = offsetof(LSetHeader, mutex);
        break;
    case ENTRY_LHSET:
        size = sizeof(LHHeader);
        mutex_offset = offsetof(LHHeader, mutex);
        break;
    default:
        return 0;
    }
    if (audit_bytes(h, set, ne->data_offset) < size || !audit_array(h, set, ne->key_offset, ne->key_len, 1)) return 0;
    offset_set_insert(set, ne->key_offset);
    offset_set_insert(set, ne->data_offset);
    if (mutex_offset != SIZE_MAX)
    {
        mutex = OFF2PTR(h, ne->data_offset + mutex_offset);
        if (!audit_trylock(mutex)) return 0;
    }
    int ok = collect_body(h, set, ne);
    if (mutex) pthread_mutex_unlock(mutex);
    return ok;
}

static int collect_dictionary(MRedisHandle *h, OffsetSet *set, uint64_t root)
{
    if (!audit_array(h, set, root, 1, sizeof(HashFieldDictionary))) return 0;
    HashFieldDictionary *dict = OFF2PTR(h, root);
    if (!audit_trylock(&dict->mutex)) return 0;
    int ok = offset_set_insert(set, root);
    for (uint32_t i = 0; ok && i < HASH_FIELD_DICT_BUCKETS; i++)
    {
        MRedisChainGuard guard = {0};
        for (uint64_t off = dict->buckets[i]; off != OFFSET_NULL; )
        {
            if (!mredis_chain_step(&guard, off) || !audit_array(h, set, off, 1, sizeof(HashFieldName)))
            {
                ok = 0;
                break;
            }
            HashFieldName *entry = OFF2PTR(h, off);
            if (!entry->name_len || !audit_array(h, set, entry->name_offset, entry->name_len, 1))
            {
                ok = 0;
                break;
            }
            offset_set_insert(set, off);
            offset_set_insert(set, entry->name_offset);
            off = entry->next_offset;
        }
    }
    pthread_mutex_unlock(&dict->mutex);
    return ok && !set->oom;
}

void mredis_heap_audit_missing(MRedisHandle *h, int verbose)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return;
    if (!h || mredis_resync_mapping(h) != SHM_OK) return;
    MRedisHeader *hdr = core_mredis_hdr(h);
    uint64_t mapped = h->size;
    uint64_t buckets = hdr->bucket_offset, heap = hdr->heap_header_offset;
    uint32_t count = hdr->hash_table_size, held = 0;
    int locked = 0, complete = 0;
    OffsetSet *used = offset_set_create();
    OffsetSet *ref = offset_set_create();
    if (!used || !ref || !count || buckets != ((sizeof(*hdr) + 7u) & ~(size_t)7u) ||
        heap != buckets + (uint64_t)count * sizeof(BucketEntry) || heap > mapped || sizeof(HeapHeader) > mapped - heap) goto done;
    ref->allocated = used;
    for (; held < count; held++)
        if (!audit_trylock(&core_get_bucket(h, held)->mutex)) goto done;
    if (mredis_audit_lock_heap(h) != SHM_OK) goto done;
    locked = 1;
    HeapHeader *hh = core_heap_hdr(h);
    uint64_t end = hh->heap_start + hh->heap_size;
    for (uint64_t off = hh->heap_start; off < end; )
    {
        if (end - off < BLK_OVERHEAD) goto done;
        BlockHeader block = *BLK_HDR_PTR(h, off);
        uint64_t bytes = blk_hdr_size(block);
        if (!blk_hdr_valid(block) || bytes < HEAP_MIN_BLOCK || bytes % 8 || bytes > end - off - BLK_OVERHEAD) goto done;
        uint64_t payload = off + sizeof(BlockHeader);
        BlockFooter footer = *(BlockFooter *)OFF2PTR(h, payload + bytes);
        if (!blk_ftr_valid(footer) || blk_ftr_size(footer) != bytes) goto done;
        if (blk_hdr_used(block) && !offset_set_insert(used, payload)) goto done;
        off += bytes + BLK_OVERHEAD;
    }
    if (used->oom) goto done;
    for (uint32_t i = 0; i < count; i++)
    {
        MRedisChainGuard guard = {0};
        for (uint64_t off = core_get_bucket(h, i)->head_offset; off != OFFSET_NULL; )
        {
            if (!mredis_chain_step(&guard, off) || !audit_array(h, ref, off, 1, sizeof(NameEntry))) goto done;
            NameEntry *ne = OFF2PTR(h, off);
            offset_set_insert(ref, off);
            if (!collect_nameentry(h, ref, ne)) goto done;
            off = ne->next_offset;
        }
    }
    if (hdr->version == MREDIS_FORMAT_VERSION && hdr->pad && !collect_dictionary(h, ref, hdr->pad)) goto done;
    if (ref->oom || ref->invalid) goto done;
    for (uint32_t i = 0; i < ref->capacity; i++)
        if (ref->slots[i] && !offset_set_contains(used, ref->slots[i])) goto done;
    complete = 1;
done:
    if (locked) mredis_audit_unlock_heap(h);
    while (held) bucket_unlock(h, --held);
    if (complete)
    {
        uint64_t missing = 0;
        for (uint32_t i = 0; i < used->capacity; i++)
        {
            uint64_t off = used->slots[i];
            if (!off || offset_set_contains(ref, off)) continue;
            missing++;
            if (verbose || missing <= 30) fprintf(stderr, "[MISSING] payload=0x%lx\n", off);
        }
        fprintf(stderr, "=== Audit Done: %lu unreferenced allocations ===\n", missing);
    }
    else fprintf(stderr, "Audit incomplete: busy store, invalid metadata or insufficient memory\n");
    offset_set_destroy(ref);
    offset_set_destroy(used);
}
