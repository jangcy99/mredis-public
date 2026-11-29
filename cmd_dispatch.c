/*
 * cmd_dispatch.c - 커맨드 디스패치 테이블
 */
#include "journal.h"
#include <string.h>
#include <strings.h>
#include <stdio.h>
#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_kv.h"
#include "cmd_zset.h"
#include "cmd_hash.h"
#include "cmd_keys.h"
#include "cmd_del.h"
#include "cmd_set.h"
#include "cmd_bset.h"
#include "cmd_cset.h"
#include "cmd_hiset.h"
#include "cmd_bhset.h"
#include "cmd_lset.h"
#include "cmd_lhset.h"
#include "cmd_zhset.h"
#include "cmd_fields.h"
#include "cmd_chset.h"
#include "cmd_hjoin.h"
#include "cmd_mlhset.h"
#include "cmd_pubsub.h"
#include "cmdjson_lset.h"
#include "cmdjson_bset.h"
#include "cmdjson_cset.h"
#include "cmdjson_bhset.h"
#include "cmdjson_chset.h"
#include "cmdjson_lhset.h"
#include "cmd_dispatch.h"
#include "cmd_stats.h"
#include "cmd_help.h"
#include "direct_pubsub.h"
#include "subscribex_internal.h"

static const CmdEntry g_cmd_table[] = {
    {"HELPX", cmd_help, 1, "HELPX [command | MATCH pattern]"},
    {"HJOIN", cmd_hjoin, 7, "HJOIN KEYS n key ... SCORE score|RANGE min max [TYPE INNER|LEFT|FULL] [AFTER score] [FIELDS key n field ...] [LIMIT offset count]"},
    {"HREVJOIN", cmd_hrevjoin, 7, "HREVJOIN KEYS n key ... SCORE score|RANGE max min [TYPE INNER|LEFT|FULL] [AFTER score] [FIELDS key n field ...] [LIMIT offset count]"},
    {"INFO", cmd_info, 1, "INFO [ALL|SERVER|MEMORY]"},
    {"SCAN", cmd_scan, 2, "SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]"},
    {"TYPE", cmd_type, 2, "TYPE key"},
    {"EXISTS", cmd_exists, 2, "EXISTS key [key ...]"},
    {"DBSIZE", cmd_dbsize, 1, "DBSIZE"},
    {"BUCKETS", cmd_buckets, 1, "BUCKETS [SUMMARY|HISTOGRAM]"},
    {"SUBSCRIBEX", cmd_subscribex, 2, "SUBSCRIBEX channel [FIFO|LATEST] [RECORDLEN bytes]"},
    {"UNSUBSCRIBEX", cmd_unsubscribex, 1, "UNSUBSCRIBEX [channel]"},
    {"PUBSUBX", cmd_pubsubx, 2, "PUBSUBX ID|LIMIT|STATS|CHANNEL channel"},
    {"PUBLISHX", cmd_publishx_direct, 3, "PUBLISHX channel [LATEST|FIFO] [RECORDLEN bytes] [KEY key] [PAYLOAD] payload"},
    {"PUBLISH", cmd_publish, 3, "PUBLISH channel message"},
    {"SUBSCRIBE", cmd_subscribe, 2, "SUBSCRIBE channel [channel ...]"},
    {"UNSUBSCRIBE", cmd_unsubscribe, 1, "UNSUBSCRIBE [channel ...]"},
    {"MLHSET", cmd_mlhset, 5, "MLHSET key INDEX primary score [INDEX name score ...] [FIELDS field value ...]"},
    {"UNLINK", cmd_unlink, 2, "UNLINK key [key ...]"},
    {"MLHGET", cmd_mlhget, 3, "MLHGET key primary_score [field ...] | MLHGET key INDEX index score [field ...]"},
    {"MLHLOOKUP", cmd_mlhlookup, 4, "MLHLOOKUP key index score [field ...]"},
    {"MLHRANGE", cmd_mlhrange, 5, "MLHRANGE key index min max [options] [field ...]"},
    {"MLHREVRANGE", cmd_mlhrevrange, 5, "MLHREVRANGE key index max min [options] [field ...]"},
    {"MLHDEL", cmd_mlhdel, 3, "MLHDEL key primary_score [field ...]"},
    {"MLHINDEXDEL", cmd_mlhindexdel, 4, "MLHINDEXDEL key primary_score index [index ...]"},
    {"MLHINDICES", cmd_mlhindices, 2, "MLHINDICES key [primary_score]"},
    {"MLHCARD", cmd_mlhcard, 2, "MLHCARD key [index]"},
    {"MLHFIELDS", cmd_mlhfields, 2, "MLHFIELDS key"},
    {"MLHDROP", cmd_mlhdrop, 2, "MLHDROP key"},
    /* 기본 키/값 명령 (KV) */
    {"SET", cmd_set, 3, "SET key value"},
    {"GET", cmd_get, 2, "GET key"},
    {"MGET", cmd_mget, 2, "MGET key [key ...]"},
    {"DEL", cmd_del, 2, "DEL key [key ...]"},
    {"KEYS", cmd_keys, 2, "KEYS pattern"},

    /* 점수 정렬 집합 명령 (Sorted Set) */
    {"BREMRANGEBYRANK", cmd_bremrangebyrank, 4, "BREMRANGEBYRANK key start stop"},
    {"BREMRANGEBYSCORE", cmd_bremrangebyscore, 4, "BREMRANGEBYSCORE key min max"},
    {"CREMRANGEBYRANK", cmd_cremrangebyrank, 4, "CREMRANGEBYRANK key start stop"},
    {"CREMRANGEBYSCORE", cmd_cremrangebyscore, 4, "CREMRANGEBYSCORE key min max"},
    {"ZREMRANGEBYRANK", cmd_zremrangebyrank, 4, "ZREMRANGEBYRANK key start stop"},
    {"ZREMRANGEBYSCORE", cmd_zremrangebyscore, 4, "ZREMRANGEBYSCORE key min max"},
    {"BHREMRANGEBYRANK", cmd_bhremrangebyrank, 4, "BHREMRANGEBYRANK key start stop"},
    {"BHREMRANGEBYSCORE", cmd_bhremrangebyscore, 4, "BHREMRANGEBYSCORE key min max"},
    {"CHREMRANGEBYRANK", cmd_chremrangebyrank, 4, "CHREMRANGEBYRANK key start stop"},
    {"CHREMRANGEBYSCORE", cmd_chremrangebyscore, 4, "CHREMRANGEBYSCORE key min max"},
    {"ZHREMRANGEBYRANK", cmd_zhremrangebyrank, 4, "ZHREMRANGEBYRANK key start stop"},
    {"ZHREMRANGEBYSCORE", cmd_zhremrangebyscore, 4, "ZHREMRANGEBYSCORE key min max"},
    {"ZREVRANGE", cmd_zrevrange, 4, "ZREVRANGE key start stop"},
    {"ZCREATE", cmd_zcreate, 2, "ZCREATE key"},
    {"ZDROP", cmd_zdrop, 2, "ZDROP key"},
    {"ZADD", cmd_zadd, 4, "ZADD key score member [score member ...]"},
    {"ZREM", cmd_zrem, 3, "ZREM key member [member ...]"},
    {"ZSCORE", cmd_zscore, 3, "ZSCORE key member"},
    {"ZINCRBY", cmd_zincrby, 4, "ZINCRBY key delta member"},
    {"ZRANK", cmd_zrank, 3, "ZRANK key member"},
    {"ZREVRANK", cmd_zrevrank, 3, "ZREVRANK key member"},
    {"ZCARD", cmd_zcard, 2, "ZCARD key"},
    {"ZCOUNT", cmd_zcount, 4, "ZCOUNT key min max"},
    {"ZRANGE", cmd_zrange, 4, "ZRANGE key start stop [REV]"},
    {"ZRANGEBYSCORE", cmd_zrangebyscore, 4, "ZRANGEBYSCORE key min max [LIMIT offset count]"},
    {"ZPOPMIN", cmd_zpopmin, 2, "ZPOPMIN key [count]"},
    {"ZPOPMAX", cmd_zpopmax, 2, "ZPOPMAX key [count]"},

    /* 해시 맵 명령 (Hash Map) */
    {"HCREATE", cmd_hcreate, 2, "HCREATE key"},
    {"HDROP", cmd_hdrop, 2, "HDROP key"},
    {"HSET", cmd_hset, 4, "HSET key field value [field value ...]"},
    {"HASHSET", cmd_hset, 4, "HASHSET key field value [field value ...]"},
    {"HGET", cmd_hget, 3, "HGET key field"},
    {"HMGET", cmd_hmget, 3, "HMGET key field [field ...]"},
    {"HDEL", cmd_hdel, 3, "HDEL key field [field ...]"},
    {"HEXISTS", cmd_hexists, 3, "HEXISTS key field"},
    {"HLEN", cmd_hlen, 2, "HLEN key"},
    {"HGETALL", cmd_hgetall, 2, "HGETALL key"},
    {"HKEYS", cmd_hkeys, 2, "HKEYS key"},
    {"HVALS", cmd_hvals, 2, "HVALS key"},
    {"HINCRBY", cmd_hincrby, 4, "HINCRBY key field delta"},
    {"HINCRBYFLOAT", cmd_hincrbyfloat, 4, "HINCRBYFLOAT key field delta"},
    {"HALIAS", cmd_halias, 3, "HALIAS source_key alias_key"},
    {"HALIASES", cmd_haliases, 2, "HALIASES key"},

    /* Binary Sorted Set (BSET): 배열 기반 점수 정렬 집합 */
    {"BSET", cmd_bset, 4, "BSET key score value [score value ...]"},
    {"BGET", cmd_bget, 3, "BGET key score"},
    {"BMAX", cmd_bmax, 2, "BMAX key"},
    {"BDEL", cmd_bdel, 3, "BDEL key score [score ...]"},
    {"BRANGE", cmd_brange, 4, "BRANGE key start stop"},
    {"BRANGEBYSCORE", cmd_brangebyscore, 4, "BRANGEBYSCORE key min max [LIMIT offset count]"},
    {"BREVRANGEBYSCORE", cmd_brevrangebyscore, 4, "BREVRANGEBYSCORE key min max [LIMIT offset count]"},
    {"BCARD", cmd_bcard, 2, "BCARD key"},
    {"BRANK", cmd_brank, 3, "BRANK key score"},
    {"BCOUNT", cmd_bcount, 4, "BCOUNT key min max"},
    {"BPOPMIN", cmd_bpopmin, 2, "BPOPMIN key [count]"},
    {"BPOPMAX", cmd_bpopmax, 2, "BPOPMAX key [count]"},
    {"BDROP", cmd_bdrop, 2, "BDROP key"},

    /* Chunk Sorted Set (CSET): 청크 기반 정렬 집합 */
    {"CSET", cmd_cset, 4, "CSET key score value [score value ...]"},
    {"CGET", cmd_cget, 3, "CGET key score"},
    {"CMAX", cmd_cmax, 2, "CMAX key"},
    {"CDEL", cmd_cdel, 3, "CDEL key score [score ...]"},
    {"CRANGE", cmd_crange, 4, "CRANGE key start stop"},
    {"CRANGEBYSCORE", cmd_crangebyscore, 4, "CRANGEBYSCORE key min max [LIMIT offset count]"},
    {"CCARD", cmd_ccard, 2, "CCARD key"},
    {"CRANK", cmd_crank, 3, "CRANK key score"},
    {"CCOUNT", cmd_ccount, 4, "CCOUNT key min max"},
    {"CPOPMIN", cmd_cpopmin, 2, "CPOPMIN key [count]"},
    {"CPOPMAX", cmd_cpopmax, 2, "CPOPMAX key [count]"},
    {"CDROP", cmd_cdrop, 2, "CDROP key"},
    {"CCOMPACT", cmd_ccompact, 2, "CCOMPACT key"},

    /* 집합 명령 (SET) - 표준 Redis 호환 (단일 키 SUNION/SINTER/SDIFF 허용) */
    {"SADD", cmd_sadd, 3, "SADD key member [member ...]"},
    {"SREM", cmd_srem, 3, "SREM key [member ...]"},
    {"SISMEMBER", cmd_sismember, 3, "SISMEMBER key member"},
    {"SCARD", cmd_scard, 2, "SCARD key"},
    {"SMEMBERS", cmd_smembers, 2, "SMEMBERS key"},
    {"SPOP", cmd_spop, 2, "SPOP key [count]"},
    {"SRANDMEMBER", cmd_srandmember, 2, "SRANDMEMBER key"},
    {"SUNION", cmd_sunion, 2, "SUNION key [key ...]"},
    {"SINTER", cmd_sinter, 2, "SINTER key [key ...]"},
    {"SDIFF", cmd_sdiff, 2, "SDIFF key [key ...]"},

    {"HISET", cmd_hiset, 3, "HISET hashname key score field value [field value ...]"},
    {"HIGET", cmd_higet, 3, "HIGET hashname key score min max [LIMIT offset count]"},

    {"BHSET", cmd_bhset, 5, "BHSET key score field value [field value...]"}, // 같은 score의 필드/값을 갱신하거나 추가
    {"BHMAX", cmd_bhmax, 2, "BHMAX key [field ...]"},
    {"BHGET", cmd_bhget, 3, "BHGET key score [field ...]"}, // 해당 score의 행에서 필드/값 조회
    // BHGET key score field1 [field2 ...]로 출력할 필드를 지정

    {"BHREVRANGE", cmd_bhrevrange, 4, "BHREVRANGE key max min [LIMIT offset count] [field...]"},
    {"BHDEL", cmd_bhdel, 3, "BHDEL key score"}, // 해당 score의 행 전체 삭제
    // BHDEL key score field [field ...]는 지정한 필드만 삭제
    {"BHCARD", cmd_bhcard, 2, "BHCARD key"}, // score별 행 수 조회
    {"BHDROP", cmd_bhdrop, 2, "BHDROP key"},
    {"BHRANGE", cmd_bhrange, 4, "BHRANGE key min max [LIMIT offset count] [field...]"},

    /* LSET — lexicographic string score */
    {"LSET", cmd_lset, 4, "LSET key score value [score value ...]"},
    {"LGET", cmd_lget, 3, "LGET key score"},
    {"LDEL", cmd_ldel, 3, "LDEL key score [score ...]"},
    {"LRANGE", cmd_lrange, 4, "LRANGE key start stop"},
    {"LRANGEBYLEX", cmd_lrangebylex, 4, "LRANGEBYLEX key min max [LIMIT offset count]"},
    {"LREVRANGEBYLEX", cmd_lrevrangebylex, 4, "LREVRANGEBYLEX key max min [LIMIT offset count]"},
    {"LCARD", cmd_lcard, 2, "LCARD key"},
    {"LRANK", cmd_lrank, 3, "LRANK key score"},
    {"LCOUNT", cmd_lcount, 4, "LCOUNT key min max"},
    {"LPOPMIN", cmd_lpopmin, 2, "LPOPMIN key [count]"},
    {"LPOPMAX", cmd_lpopmax, 2, "LPOPMAX key [count]"},
    {"LDROP", cmd_ldrop, 2, "LDROP key"},

    /* LHSET — lex score + multi field */
    {"LHSET", cmd_lhset, 5, "LHSET key score field value [field value ...]"},
    {"LHGET", cmd_lhget, 3, "LHGET key score [field ...]"},
    {"LHRANGE", cmd_lhrange, 4, "LHRANGE key min max [LIMIT ...] [FILTER ...] [EXCLUDE ...] [field ...]"},
    {"LHREVRANGE", cmd_lhrevrange, 4, "LHREVRANGE key max min [LIMIT ...] [FILTER ...] [EXCLUDE ...] [field ...]"},
    {"LHDEL", cmd_lhdel, 3, "LHDEL key score [field ...]"},
    {"LHCARD", cmd_lhcard, 2, "LHCARD key"},
    {"LHDROP", cmd_lhdrop, 2, "LHDROP key"},

    /* ZHSET - score 정렬 + field/value (ZSET field 에 value 부착) */
    /* key 에 등록된 field 이름 목록 (HSET/ZHSET/BHSET/LHSET 자동 판별) */
    {"FIELDS", cmd_fields, 2, "FIELDS key"},
    {"FIELDREFS", cmd_fieldrefs, 2, "FIELDREFS key"},
    {"FIELDDEL", cmd_fielddel, 3, "FIELDDEL key field [field ...]"},
    {"FIELDPRUNE", cmd_fieldprune, 2, "FIELDPRUNE key"},
    {"BHFIELDS", cmd_bhfields, 2, "BHFIELDS key"},
    {"LHFIELDS", cmd_lhfields, 2, "LHFIELDS key"},

    /* CHSET - BHSET 과 같은 형태 (스키마 + 행), 저장은 청크 리스트 */
    {"CHSET", cmd_chset, 5, "CHSET key score field value [field value ...]"},
    {"CHMAX", cmd_chmax, 2, "CHMAX key [field ...]"},
    {"CHGET", cmd_chget, 3, "CHGET key score [field ...]"},
    {"CHRANGE", cmd_chrange, 4, "CHRANGE key min max [LIMIT off cnt] [FILTER f v ...] [EXCLUDE f v ...] [field ...]"},
    {"CHREVRANGE", cmd_chrevrange, 4, "CHREVRANGE key max min [LIMIT off cnt] [FILTER f v ...] [EXCLUDE f v ...] [field ...]"},
    {"CHDEL", cmd_chdel, 3, "CHDEL key score [field ...]"},
    {"CHCARD", cmd_chcard, 2, "CHCARD key"},
    {"CHDROP", cmd_chdrop, 2, "CHDROP key"},
    {"CHFIELDS", cmd_chfields, 2, "CHFIELDS key"},

    {"ZHSET", cmd_zhset, 5, "ZHSET key score field value [field value ...]"},
    {"ZHGET", cmd_zhget, 3, "ZHGET key field"},
    {"ZHSCORE", cmd_zhscore, 3, "ZHSCORE key field"},
    {"ZHINCRBY", cmd_zhincrby, 4, "ZHINCRBY key delta field"},
    {"ZHDEL", cmd_zhdel, 3, "ZHDEL key field [field ...]"},
    {"ZHCARD", cmd_zhcard, 2, "ZHCARD key"},
    {"ZHRANK", cmd_zhrank, 3, "ZHRANK key field"},
    {"ZHREVRANK", cmd_zhrevrank, 3, "ZHREVRANK key field"},
    {"ZHRANGE", cmd_zhrange, 4, "ZHRANGE key start stop"},
    {"ZHREVRANGE", cmd_zhrevrange, 4, "ZHREVRANGE key start stop"},
    {"ZHRANGEBYSCORE", cmd_zhrangebyscore, 4, "ZHRANGEBYSCORE key min max [REV] [LIMIT offset count]"},
    {"ZHCOUNT", cmd_zhcount, 4, "ZHCOUNT key min max"},
    {"ZHGETALL", cmd_zhgetall, 2, "ZHGETALL key"},
    {"ZHKEYS", cmd_zhkeys, 2, "ZHKEYS key"},
    {"ZHVALS", cmd_zhvals, 2, "ZHVALS key"},
    {"ZHPOPMIN", cmd_zhpopmin, 2, "ZHPOPMIN key [count]"},
    {"ZHPOPMAX", cmd_zhpopmax, 2, "ZHPOPMAX key [count]"},
    {"ZHDROP", cmd_zhdrop, 2, "ZHDROP key"},

    /* JSON range helpers (args[0]=cmd, same as other cmds) */
    {"JSONLRANGE", cmdjson_lrange, 4, "JSONLRANGE key start stop"},
    {"JSONLRANGEBYLEX", cmdjson_lrangebylex, 4, "JSONLRANGEBYLEX key min max [LIMIT offset count]"},
    {"JSONLREVRANGEBYLEX", cmdjson_lrevrangebylex, 4, "JSONLREVRANGEBYLEX key max min [LIMIT offset count]"},
    {"JSONLPARSE", cmdjson_parse, 2, "JSONLPARSE json_text"},

    {"JSONBRANGE", cmdjson_brange, 4, "JSONBRANGE key start stop"},
    {"JSONBRANGEBYSCORE", cmdjson_brangebyscore, 4, "JSONBRANGEBYSCORE key min max [LIMIT offset count]"},
    {"JSONBREVRANGEBYSCORE", cmdjson_brevrangebyscore, 4, "JSONBREVRANGEBYSCORE key max min [LIMIT offset count]"},
    {"JSONBPARSE", cmdjson_bparse, 2, "JSONBPARSE json_text"},

    {"JSONCRANGE", cmdjson_crange, 4, "JSONCRANGE key start stop"},
    {"JSONCRANGEBYSCORE", cmdjson_crangebyscore, 4, "JSONCRANGEBYSCORE key min max [LIMIT offset count]"},
    {"JSONCPARSE", cmdjson_cparse, 2, "JSONCPARSE json_text"},

    {"JSONBHRANGE", cmdjson_bhrange, 4, "JSONBHRANGE key min max [LIMIT offset count]"},
    {"JSONBHREVRANGE", cmdjson_bhrevrange, 4, "JSONBHREVRANGE key max min [LIMIT offset count]"},
    {"JSONBHPARSE", cmdjson_bhparse, 2, "JSONBHPARSE json_text"},

    {"JSONCHRANGE", cmdjson_chrange, 4, "JSONCHRANGE key min max [LIMIT offset count] [FILTER f v] [EXCLUDE f v] [field ...]"},
    {"JSONCHREVRANGE", cmdjson_chrevrange, 4, "JSONCHREVRANGE key max min [LIMIT offset count] [FILTER f v] [EXCLUDE f v] [field ...]"},
    {"JSONCHPARSE", cmdjson_chparse, 2, "JSONCHPARSE json_text"},

    {"JSONLHRANGE", cmdjson_lhrange, 4, "JSONLHRANGE key min max [LIMIT offset count]"},
    {"JSONLHREVRANGE", cmdjson_lhrevrange, 4, "JSONLHREVRANGE key max min [LIMIT offset count]"},
    {"JSONLHPARSE", cmdjson_lhparse, 2, "JSONLHPARSE json_text"},
};

static const size_t g_cmd_count = sizeof(g_cmd_table) / sizeof(g_cmd_table[0]);

const CmdEntry *cmd_table_get(size_t *out_count)
{
    if (out_count) *out_count = g_cmd_count;
    return g_cmd_table;
}

static s_replyObject *cmd_dispatch_impl(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (!h || !args || argc == 0 || !args[0] || !args[0]->ptr || !args[0]->len)
    {
        if (!h) LOG_ERR("MRedisHandle is NULL");
        return reply_error(h, SHM_ERR_INVAL, "빈 커맨드");
    }
    for (uint32_t i = 1; i < argc; i++)
    {
        if (!args[i] || (args[i]->len && !args[i]->ptr)) return reply_error(h, SHM_ERR_INVAL, "잘못된 인자");
    }
    mredis_take_lock_error();
    const char *name = args[0]->ptr;
    uint32_t name_len = args[0]->len;
    for (size_t i = 0; i < g_cmd_count; i++)
    {
        size_t entry_len = strlen(g_cmd_table[i].name);
        if (name_len == entry_len && strncasecmp(name, g_cmd_table[i].name, entry_len) == 0)
        {
            if (argc < g_cmd_table[i].min_argc)
            {
                char msg[128];
                snprintf(msg, sizeof(msg), "인자 부족 usage: %s", g_cmd_table[i].usage);
                return reply_error(h, SHM_ERR_ARGC, msg);
            }
            LOG_TRACE("DISPATCH: %s (argc=%u)", g_cmd_table[i].name, argc);
            int mapping_rc = mredis_resync_mapping(h);
            if (mapping_rc != SHM_OK) return reply_error(h, mapping_rc, "mapping synchronization failed");
            s_replyObject *result = g_cmd_table[i].fn(h, args, argc);
            int command_error = mredis_take_lock_error();
            if (command_error != SHM_OK)
            {
                reply_free(result);
                return reply_error(h, command_error, "store synchronization or lock failed");
            }
            return result;
        }
    }
    char msg[128];
    int show = (int)(name_len > 64 ? 64 : name_len);
    snprintf(msg, sizeof(msg), "unknown command '%.*s'", show, name);
    return reply_error(h, SHM_ERR_INVAL, msg);
}

/* Measure native dispatch, including mapping synchronization and reply creation.
 * Recording happens after command locks have been released. */
s_replyObject *cmd_dispatch(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    uint64_t started = mredis_slowlog_start();
    s_replyObject *result = h && h->journaled ? journal_dispatch(h, args, argc, cmd_dispatch_impl) : cmd_dispatch_impl(h, args, argc);
    mredis_slowlog_finish(started, args, argc, result);
    return result;
}
