#ifndef CMDJSON_CHSET_H
#define CMDJSON_CHSET_H
#include "cmd_chset.h"
#include "field_schema.h"

/* JSONCHRANGE/JSONCHREVRANGE support the normal CHSET range options.
 * JSONCHPARSE uses the existing JSONBHPARSE flat-array parser semantics. */
s_replyObject *cmdjson_chrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_chrevrange(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmdjson_chparse(MRedisHandle *h, string_t *args[], uint32_t argc);

/* Internal, owned packed snapshot shared with cmd_chset.c. The formatter runs
 * after unlocking and may not retain these pointers beyond its return. */
typedef struct ChPackedRow
{
    struct ChPackedRow *next;
    uint64_t score;
    uint32_t bytes;
    unsigned char data[];
} ChPackedRow;
s_replyObject *chset_json_range_reply(MRedisHandle *h, const ChPackedRow *rows,
                                      const FsEnt *schema, uint32_t nsch,
                                      string_t **fields, uint32_t nout);
#endif
