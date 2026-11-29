#ifndef FIELD_SCHEMA_H
#define FIELD_SCHEMA_H
/*
 * field_schema.h - 스키마형 타입(BHSET / LHSET / CHSET) 공통 field 정보 관리
 *
 * 스키마 blob : [n:u32][flen:u32][name]...        (field id = 0..n-1)
 * 행          : [np:u32][id:u32][vlen:u32][value]...
 *
 * 삭제된 field 슬롯(tombstone)은 flen == 0 으로 표시한다. id 는 행이 참조하므로
 * 슬롯 번호를 바꾸지 않고 그대로 비워 두며, 새 field 가 등록될 때 재사용한다.
 * 맨 끝의 tombstone 은 blob 에서 잘라낸다.
 * 따라서 빈 field 이름은 스키마형 타입에서 허용하지 않는다.
 *
 * 커맨드 (cmd_fields.c 가 타입을 판별해 이 모듈로 위임)
 *   FIELDS     key                 등록된 field 이름 목록 (id 순서)
 *   FIELDREFS  key                 [field, 참조 행 수, ...]
 *   FIELDDEL   key field [...]     참조 행이 0 인 field 의 정보만 삭제 (삭제 수)
 *                                  하나라도 참조 중이면 ERROR, 아무것도 지우지 않음
 *   FIELDPRUNE key                 참조 행이 0 인 field 정보를 모두 삭제 (삭제한 이름 목록)
 *   행/값은 건드리지 않는다.
 */
#include "mredis_types.h"
#include "mredis_core.h"

#define FS_MAX_FIELD 256

typedef struct
{
    const char *name;
    uint32_t len;
} FsEnt; /* len==0 : 삭제된 슬롯 */

typedef struct
{
    uint32_t id;
    const char *vptr;
    uint32_t vlen;
} FsRowPair;

int fs_decode_row(const uint8_t *row, uint32_t bytes, FsRowPair *out, uint32_t capacity, uint32_t *count);
int fs_read_row(MRedisHandle *h, uint64_t offset, uint32_t bytes, FsRowPair *out, uint32_t capacity, uint32_t *count);

typedef void (*FsRowFn)(const uint8_t *row, uint32_t row_bytes, void *ctx);

typedef struct FsAdapter
{
    const char *label;
    /* key 의 헤더를 찾아 mutex 를 잡은 채로 반환. 없으면 SHM_ERR_NOT_FOUND */
    int (*acquire)(MRedisHandle *h, const void *key, uint32_t klen, uint64_t *hdr);
    void (*release)(MRedisHandle *h, uint64_t hdr);
    /* 헤더의 스키마 필드 3개를 가리킨다 (heap_alloc 후 재호출 필요) */
    void (*schema)(MRedisHandle *h, uint64_t hdr,
                   uint64_t **offset, uint32_t **bytes, uint32_t **count);
    /* 모든 행을 순회 (헤더 mutex 보유 상태) */
    int (*each_row)(MRedisHandle *h, uint64_t hdr, FsRowFn fn, void *ctx);
} FsAdapter;

enum
{
    FS_OP_LIST = 0,
    FS_OP_REFS,
    FS_OP_DEL,
    FS_OP_PRUNE
};

/* 헤더 mutex 보유 상태에서 사용 */
int fs_parse(const FsAdapter *a, MRedisHandle *h, uint64_t hdr,
             FsEnt *out, uint32_t max, uint32_t *n);
int fs_intern(const FsAdapter *a, MRedisHandle *h, uint64_t hdr,
              const char *name, uint32_t nlen); /* id 또는 -1 */

/* 커맨드 본체 (key = args[1]) */
s_replyObject *fs_command(const FsAdapter *a, MRedisHandle *h,
                          string_t *args[], uint32_t argc, int op);

/* 타입별 어댑터 (각 cmd_*.c 가 정의) */
const FsAdapter *bhset_fs_adapter(void);
const FsAdapter *lhset_fs_adapter(void);
const FsAdapter *chset_fs_adapter(void);

#endif /* FIELD_SCHEMA_H */
