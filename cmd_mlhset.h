#ifndef CMD_MLHSET_H
#define CMD_MLHSET_H
#include "mredis_types.h"
#include "mredis_core.h"
#include "field_schema.h"

/* Multi-index LHSET: one shared value row, up to 32 named lexical indexes.
 * First INDEX fixes the primary index name for the key. Its score identifies
 * the row and is unique; secondary scores may repeat (ties use primary score).
 * MLHSET key INDEX primary score [INDEX name score ...] [FIELDS field value ...]
 * Unspecified indexes/fields survive updates. INDEX may be repeated, names may not.
 * A new row requires at least one field/value pair. Returns 1 for insert, 0 for update.
 * MLHGET key primary_score [field ...]                 -> [field,value,...]|nil
 * MLHGET key INDEX index score [field ...]             -> [score,primary_score,[fv],...]
 * MLHLOOKUP key index score [field ...]                -> [score,primary_score,[fv],...]
 * MLHRANGE key index min max [LIMIT off count] [FILTER f v]
 *          [EXCLUDE f v] [field ...]                   -> [score,primary_score,[fv],...]
 * MLHREVRANGE key index max min [same options]
 * Bounds: [inclusive, (exclusive; -/+ mean unbounded (range only).
 * MLHDEL key primary_score [field ...]                 -> removed rows/fields
 * MLHINDEXDEL key primary_score index [index ...]      -> removed secondary memberships
 * MLHINDICES key [primary_score]                      -> names / [name,score,...]
 * Primary membership cannot be removed. To change primary score, delete/reinsert.
 * MLHCARD key [index]                                 -> row/index cardinality
 * MLHFIELDS key; FIELDS/FIELDREFS/FIELDDEL/FIELDPRUNE also work.
 * MLHDROP key; DEL/UNLINK also work. Scores, ids and values are binary safe.
 * Sorted arrays give O(log n) search; updates cost O(n) per changed index.
 * Failed allocation leaves existing rows and indexes unchanged.
 */
#define MLH_MAX_INDEX 32u
#define MLH_FORMAT_VERSION 1u
#define MLH_RDB_MAGIC UINT64_C(0x4d4c485052494d31)
typedef struct
{
    uint64_t name_offset, array_offset, count, capacity;
    uint32_t name_len, _pad;
} MLHIndex;
typedef struct
{
    pthread_mutex_t mutex;
    uint64_t rows_offset, count, capacity;
    uint64_t schema_offset;
    uint32_t schema_bytes, nschema, nindex, format_version;
    MLHIndex index[MLH_MAX_INDEX];
} MLHHeader;
typedef struct
{
    uint64_t id_offset, values_offset;
    uint32_t id_len, values_bytes, npairs, _pad;
    uint64_t score_offset[MLH_MAX_INDEX];
    uint32_t score_len[MLH_MAX_INDEX];
} MLHRow;

int mlhset_acquire(MRedisHandle *, const void *, uint32_t, int, uint64_t *);
void mlhset_release(MRedisHandle *, uint64_t);
int drop_mlhset(MRedisHandle *, const void *, uint32_t);
const FsAdapter *mlhset_fs_adapter(void);
s_replyObject *cmd_mlhset(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhget(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhlookup(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhrange(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhrevrange(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhdel(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhindexdel(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhindices(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhcard(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhfields(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_mlhdrop(MRedisHandle *, string_t *[], uint32_t);
#endif
