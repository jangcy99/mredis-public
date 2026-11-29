/*
 * mredis_server.c - redis-cli 호환 RESP2 TCP 서버
 *
 * 사용법:
 *   ./mredis_server [--port 6379] [--bind 127.0.0.1]
 *                   [--file path.mredis | --shm /name]
 *                   [--heap-mb 64] [--hash 4096] [--create]
 *
 * 런타임 (연결 단위, 다른 클라이언트에 영향 없음):
 *   DB              이 클라이언트의 현재 db 경로
 *   DB <filename>   FILE 경로 또는 SHM 이름("/foo") 으로 전환
 *
 * 예:
 *   ./mredis_server --file /tmp/m.mredis --create --port 6379
 *   redis-cli -p 6379 PING
 *   redis-cli -p 6379 BSET mykey 1 val1 2 val2
 *   redis-cli -p 6379 BRANGEBYSCORE mykey 0 10
 */

#include "journal.h"
#include <stdio.h>
#include <stdatomic.h>
#include <ctype.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <errno.h>
#include <unistd.h>
#include <signal.h>
#include <pthread.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <fcntl.h>
#include <stdarg.h>
#include <limits.h>
#include <poll.h>
#include <time.h>
#include <sys/time.h>

#include "mredis_types.h"
#include "mredis_core.h"
#include "cmd_bset.h"
#include "cmd_keys.h"
#include "cmd_hash.h"
#include "cmd_dispatch.h"
#include "cmd_pubsub.h"
#include "net_pubsub.h"
#include "subscribex.h"
#include "direct_pubsub.h"

/* ── 전역 ─────────────────────────────────────────────────── */
static volatile sig_atomic_t g_stop = 0;
static MRedisHandle *g_h = NULL;
static int g_listen_fd = -1;
static pthread_rwlock_t g_h_lock = PTHREAD_RWLOCK_INITIALIZER;
static uint64_t g_heap_size = 64ULL << 20;
static uint32_t g_hash_sz = 4096;
static pthread_mutex_t g_clients_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_clients_done = PTHREAD_COND_INITIALIZER;
static unsigned g_clients;
static unsigned g_maxclients = 128;
static int g_disable_db_cmd = 0;
static int g_db_allow_create = 1;
static char g_db_root[PATH_MAX] = "";

static int db_path_allowed(const char *path, int backend)
{
    size_t len = strlen(path);
    if (!strncmp(path, "../", 3) || strstr(path, "/../") || !strcmp(path, "..") ||
        (len >= 3 && !strcmp(path + len - 3, "/.."))) return 0;
    if (backend == MREDIS_BACKEND_SHM) return !g_db_root[0];
    if (!g_db_root[0]) return 1;

    char resolved[PATH_MAX];
    char parent[PATH_MAX];
    if (realpath(path, resolved))
    {
        size_t rlen = strlen(g_db_root);
        return rlen == 1 || (!strncmp(resolved, g_db_root, rlen) &&
               (resolved[rlen] == '\0' || resolved[rlen] == '/'));
    }
    const char *slash = strrchr(path, '/');
    if (!slash) return 0;
    size_t plen = (slash == path) ? 1 : (size_t)(slash - path);
    if (plen >= sizeof(parent)) return 0;
    memcpy(parent, path, plen);
    parent[plen] = '\0';
    if (!realpath(parent, resolved)) return 0;
    size_t rlen = strlen(g_db_root);
    return rlen == 1 || (!strncmp(resolved, g_db_root, rlen) &&
           (resolved[rlen] == '\0' || resolved[rlen] == '/'));
}
static s_replyObject *auth_error(MRedisHandle *h, const char *message)
{
    s_replyObject *reply = reply_status(h, message, strlen(message));
    if (reply)
    {
        reply->type = REPLY_ERROR;
        reply->integer = SHM_ERR_INVAL;
    }
    return reply;
}

/* Keep one client from retaining an unbounded incomplete RESP request. */
#define RESP_MAX_ARGS 1024U
#define RESP_MAX_BULK_LEN (64U << 20)
#define RESP_MAX_BUFFER_LEN (RESP_MAX_BULK_LEN + (1U << 20))

static void on_signal(int sig)
{
    (void)sig;
    g_stop = 1;

}

/* ── 송수신 헬퍼 ─────────────────────────────────────────── */
static int write_all(int fd, const void *buf, size_t n)
{
    const char *p = (const char *)buf;
    while (n > 0)
    {
        ssize_t w = write(fd, p, n);
        if (w < 0)
        {
            if (errno == EINTR) continue;
            return -1;
        }
        if (w == 0) return -1;
        p += (size_t)w;
        n -= (size_t)w;
    }
    return 0;
}

/* Buffer RESP fragments per reply; never hold a storage lock while sending. */
typedef struct
{
    int fd;
    size_t used;
    char data[65536];
} RespWriter;

static int resp_flush(RespWriter *w)
{
    if (write_all(w->fd, w->data, w->used) != 0) return -1;
    w->used = 0;
    return 0;
}

static int resp_bytes(RespWriter *w, const void *data, size_t length)
{
    const char *p = data;
    while (length)
    {
        size_t available = sizeof(w->data) - w->used;
        if (!available)
        {
            if (resp_flush(w) != 0) return -1;
            available = sizeof(w->data);
        }
        size_t n = length < available ? length : available;
        memcpy(w->data + w->used, p, n);
        w->used += n;
        p += n;
        length -= n;
    }
    return 0;
}

static int resp_encode(RespWriter *w, const s_replyObject *r)
{
    char header[128];
    int n;
    if (!r) return resp_bytes(w, "$-1\r\n", 5);
    switch (r->type)
    {
    case REPLY_STATUS:
    case REPLY_ERROR:
        if (resp_bytes(w, r->type == REPLY_ERROR ? "-" : "+", 1) != 0) return -1;
        if (r->ptr && resp_bytes(w, r->ptr, r->len) != 0) return -1;
        return resp_bytes(w, "\r\n", 2);
    case REPLY_INTEGER:
        n = snprintf(header, sizeof header, ":%lld\r\n", (long long)r->integer);
        return resp_bytes(w, header, (size_t)n);
    case REPLY_NIL:
        return resp_bytes(w, "$-1\r\n", 5);
    case REPLY_STRING:
        n = snprintf(header, sizeof header, "$%zu\r\n", r->len);
        if (resp_bytes(w, header, (size_t)n) != 0) return -1;
        if (r->ptr && resp_bytes(w, r->ptr, r->len) != 0) return -1;
        return resp_bytes(w, "\r\n", 2);
    case REPLY_DOUBLE:
    {
        char text[64];
        int length = snprintf(text, sizeof text, "%.17g", r->dval);
        n = snprintf(header, sizeof header, "$%d\r\n", length);
        if (resp_bytes(w, header, (size_t)n) != 0) return -1;
        if (resp_bytes(w, text, (size_t)length) != 0) return -1;
        return resp_bytes(w, "\r\n", 2);
    }
    case REPLY_ARRAY:
        n = snprintf(header, sizeof header, "*%zu\r\n", r->elements);
        if (resp_bytes(w, header, (size_t)n) != 0) return -1;
        for (size_t i = 0; i < r->elements; i++)
            if (resp_encode(w, r->element[i]) != 0) return -1;
        return 0;
    default:
        return resp_bytes(w, "-ERR unknown reply type\r\n", 25);
    }
}

static int resp_write_reply(int fd, const s_replyObject *r)
{
    RespWriter writer = {.fd = fd, .used = 0};
    if (resp_encode(&writer, r) != 0) return -1;
    return resp_flush(&writer);
}

/* ── RESP 파서 (클라이언트 버퍼 버퍼) ─────────────────── */
typedef struct
{
    char *buf;
    size_t len;
    size_t cap;
    size_t pos; /* completed argument cursor, retained across recv calls */
    size_t line_pos, bulk_end;
    uint32_t scan_args, scan_index;
} conn_buf_t;

static int cb_reserve(conn_buf_t *b, size_t need)
{
    if (need > RESP_MAX_BUFFER_LEN) return -1;
    if (b->cap >= need) return 0;
    size_t ncap = b->cap ? b->cap : 4096;
    while (ncap < need)
    {
        if (ncap > RESP_MAX_BUFFER_LEN / 2)
        {
            ncap = RESP_MAX_BUFFER_LEN;
            break;
        }
        ncap *= 2;
    }
    char *p = (char *)realloc(b->buf, ncap);
    if (!p) return -1;
    b->buf = p;
    b->cap = ncap;
    return 0;
}

static int cb_append(conn_buf_t *b, const char *data, size_t n)
{
    if (cb_reserve(b, b->len + n + 1) != 0) return -1;
    memcpy(b->buf + b->len, data, n);
    b->len += n;
    b->buf[b->len] = '\0';
    return 0;
}

static void cb_consume(conn_buf_t *b, size_t n)
{
    b->line_pos = b->bulk_end = 0;
    b->scan_args = b->scan_index = 0;
    if (n >= b->len)
    {
        b->len = 0;
        b->pos = 0;
        return;
    }
    memmove(b->buf, b->buf + n, b->len - n);
    b->len -= n;
    b->pos = 0;
}

/* 한 줄 읽기: 시작부터 \r\n 까지. 성공 시 라인 시작 포인터와 길이(개행 제외) */
static int find_line(const char *s, size_t avail, size_t *line_len)
{
    for (size_t i = 0; i + 1 < avail; i++)
    {
        if (s[i] == '\r' && s[i + 1] == '\n')
        {
            *line_len = i;
            return 0;
        }
    }
    return -1; /* incomplete */
}

/* Parse a RESP decimal length token.  RESP does not permit trailing bytes. */
static int parse_resp_length(const char *s, size_t len, int allow_negative,
                             long *out)
{
    if (!s || !len || !out) return -1;

    size_t i = 0;
    int negative = 0;
    if (s[i] == '-')
    {
        if (!allow_negative || len == 1) return -1;
        negative = 1;
        i++;
    }

    long value = 0;
    for (; i < len; i++)
    {
        unsigned char ch = (unsigned char)s[i];
        if (ch < '0' || ch > '9') return -1;
        if (value > (LONG_MAX - (long)(ch - '0')) / 10) return -1;
        value = value * 10 + (long)(ch - '0');
    }
    *out = negative ? -value : value;
    return 0;
}

/*
 * RESP 배열 파싱.
 * 성공 시 *out_argc / *out_args (malloc'd string_t 배열, ptr 은 buf 내 또는 malloc)
 * 반환: 소비한 바이트 수, incomplete=0, error=-1
 */
/* Incremental length-only scan. No argument allocation/copy until the
 * whole frame exists. Even an incomplete line resumes at its last byte. */
static int scan_line(conn_buf_t *b, size_t start, size_t limit, size_t *length)
{
    size_t i = b->line_pos > start ? b->line_pos : start;
    for (; i + 1 < b->len; i++)
    {
        if (i - start > limit) return -1;
        if (b->buf[i] == '\r' && b->buf[i + 1] == '\n')
        {
            *length = i - start;
            b->line_pos = 0;
            return 1;
        }
    }
    if (b->len - start > limit + 1) return -1;
    b->line_pos = i;
    return 0;
}
static void parser_free(string_t **args, uint32_t count)
{
    for (uint32_t i = 0; i < count; i++) free(args[i]);
    free(args);
}
static int parse_resp_command(conn_buf_t *b, string_t ***out_args, uint32_t *out_argc)
{
    *out_args = NULL;
    *out_argc = 0;
    if (!b->len) return 0;
    size_t length;
    if (b->buf[0] != '*')
    {
        int ready = scan_line(b, 0, 65536, &length);
        if (ready <= 0) return ready;
        uint32_t count = 0;
        for (size_t i = 0; i < length; )
        {
            while (i < length && (b->buf[i] == ' ' || b->buf[i] == '\t')) i++;
            if (i == length) break;
            if (++count > RESP_MAX_ARGS) return -1;
            while (i < length && b->buf[i] != ' ' && b->buf[i] != '\t') i++;
        }
        string_t **args = count ? calloc(count, sizeof(*args)) : NULL;
        if (count && !args) return -1;
        uint32_t n = 0;
        for (size_t i = 0; i < length; )
        {
            while (i < length && (b->buf[i] == ' ' || b->buf[i] == '\t')) i++;
            if (i == length) break;
            size_t start = i;
            while (i < length && b->buf[i] != ' ' && b->buf[i] != '\t') i++;
            size_t size = i - start;
            string_t *arg = malloc(sizeof(*arg) + size + 1);
            if (!arg)
            {
                parser_free(args, n);
                return -1;
            }
            arg->ptr = (char *)(arg + 1);
            arg->len = (uint32_t)size;
            memcpy((char *)arg->ptr, b->buf + start, size);
            ((char *)arg->ptr)[size] = 0;
            args[n++] = arg;
        }
        *out_args = args;
        *out_argc = count;
        return (int)(length + 2);
    }
    if (!b->scan_args)
    {
        int ready = scan_line(b, 0, 32, &length);
        if (ready <= 0) return ready;
        long count;
        if (length < 2 || parse_resp_length(b->buf + 1, length - 1, 0, &count) || count <= 0 || count > RESP_MAX_ARGS) return -1;
        b->scan_args = (uint32_t)count;
        b->pos = length + 2;
    }
    while (b->scan_index < b->scan_args)
    {
        if (!b->bulk_end)
        {
            if (b->pos >= b->len) return 0;
            int ready = scan_line(b, b->pos, 32, &length);
            if (ready <= 0) return ready;
            long size;
            if (length < 2 || b->buf[b->pos] != '$' || b->buf[b->pos + 1] == '-' || parse_resp_length(b->buf + b->pos + 1, length - 1, 1, &size) || size < 0 || (unsigned long)size > RESP_MAX_BULK_LEN) return -1;
            size_t start = b->pos + length + 2;
            if (start > RESP_MAX_BUFFER_LEN || (size_t)size + 2 > RESP_MAX_BUFFER_LEN - start) return -1;
            b->bulk_end = start + (size_t)size + 2;
        }
        if (b->bulk_end > b->len) return 0;
        if (b->buf[b->bulk_end - 2] != '\r' || b->buf[b->bulk_end - 1] != '\n') return -1;
        b->pos = b->bulk_end;
        b->bulk_end = 0;
        b->scan_index++;
    }
    string_t **args = calloc(b->scan_args, sizeof(*args));
    if (!args) return -1;
    size_t offset, line;
    if (find_line(b->buf, b->len, &line))
    {
        free(args);
        return -1;
    }
    offset = line + 2;
    for (uint32_t i = 0; i < b->scan_args; i++)
    {
        long size;
        if (find_line(b->buf + offset, b->len - offset, &line) || parse_resp_length(b->buf + offset + 1, line - 1, 0, &size))
        {
            parser_free(args, i);
            return -1;
        }
        offset += line + 2;
        args[i] = malloc(sizeof(*args[i]) + (size_t)size + 1);
        if (!args[i])
        {
            parser_free(args, i);
            return -1;
        }
        args[i]->ptr = (char *)(args[i] + 1);
        args[i]->len = (uint32_t)size;
        memcpy((char *)args[i]->ptr, b->buf + offset, (size_t)size);
        ((char *)args[i]->ptr)[size] = 0;
        offset += (size_t)size + 2;
    }
    *out_args = args;
    *out_argc = b->scan_args;
    return (int)b->pos;
}

static void free_args(string_t **args, uint32_t argc)
{
    if (!args) return;
    for (uint32_t i = 0; i < argc; i++)
        free(args[i]);
    free(args);
}

/* ── 커맨드 디스패치 ─────────────────────────────────────── */
static s_replyObject *cmd_ping_pong(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    (void)h;
    if (argc == 2) return reply_string(h, args[1]->ptr, args[1]->len);
    if (argc != 1) return reply_error(h, SHM_ERR_ARGC, "wrong number of arguments for 'ping'");
    return reply_status(h, "PONG", 4);
}

static s_replyObject *cmd_echo(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    (void)h;
    if (argc < 2) return reply_error(h, SHM_ERR_ARGC, "wrong number of arguments for 'echo'");
    return reply_string(h, args[1]->ptr, args[1]->len);
}

static s_replyObject *cmd_db(MRedisHandle **hp, int *own_h,
                             string_t *args[], uint32_t argc)
{
    /* 연결별로만 적용. 기본 핸들(g_h)은 닫지 않는다.
     * DB              → 이 클라이언트의 현재 경로
     * DB <name>       → FILE(경로) 또는 SHM("/foo") 로 전환 */
    MRedisHandle *cur = (hp && *hp) ? *hp : NULL;
    if (argc == 1)
    {
        const char *n = (cur && cur->name) ? cur->name : "";
        return reply_string(cur, n, strlen(n));
    }
    if (argc != 2) return reply_error(cur, SHM_ERR_ARGC, "usage: DB [filename]");
    if (g_disable_db_cmd) return reply_error(cur, SHM_ERR_INVAL, "DB switching is disabled");

    if (!args[1] || args[1]->len == 0 || args[1]->len >= PATH_MAX ||
        memchr(args[1]->ptr, '\0', args[1]->len)) return reply_error(cur, SHM_ERR_INVAL, "invalid db filename");

    char path[PATH_MAX];
    memcpy(path, args[1]->ptr, args[1]->len);
    path[args[1]->len] = '\0';

    int backend = (path[0] == '/' && strchr(path + 1, '/') == NULL)
                      ? MREDIS_BACKEND_SHM
                      : MREDIS_BACKEND_FILE;
    if (!db_path_allowed(path, backend)) return reply_error(cur, SHM_ERR_INVAL, "db path is outside allowed root");

    if (cur && cur->name && cur->backend == backend && strcmp(cur->name, path) == 0) return reply_ok(*hp);

    /* 서버 기본 스토어로 복귀 */
    pthread_rwlock_rdlock(&g_h_lock);
    int is_default = (g_h && g_h->name && g_h->backend == backend &&
                      strcmp(g_h->name, path) == 0);
    MRedisHandle *def = g_h;
    pthread_rwlock_unlock(&g_h_lock);

    if (is_default && def)
    {
        if (own_h && *own_h && cur && cur != def) mredis_close(cur);
        *hp = def;
        if (own_h) *own_h = 0;
        return reply_ok(*hp);
    }

    MRedisHandle *nh = mredis_open(path, backend);
    if (!nh && g_db_allow_create)
    {
        nh = mredis_create(path, g_heap_size, g_hash_sz, backend);
        if (!nh && errno == EEXIST) nh = mredis_open(path, backend);
    }
    if (!nh) return reply_error(cur, SHM_ERR, "failed to open/create db");

    if (own_h && *own_h && cur) mredis_close(cur);
    *hp = nh;
    if (own_h) *own_h = 1;
    return reply_ok(*hp);
}

/* redis-cli renders arbitrary bulk strings with escaped newlines. Send each
 * BUCKETS line as a separate array item, preserving local command API replies. */
static s_replyObject *bucket_lines(MRedisHandle *h, s_replyObject *text)
{
    if (!text || text->type != REPLY_STRING) return text;
    s_replyObject *lines = reply_array(h, 0);
    if (!lines) goto fail;
    const char *data = text->ptr;
    size_t start = 0;
    while (start < text->len)
    {
        const char *end = memchr(data + start, '\n', text->len - start);
        size_t stop = end ? (size_t)(end - data) : text->len;
        size_t length = stop - start;
        if (length && data[start + length - 1] == '\r') length--;
        if (length)
        {
            s_replyObject *line = reply_string(h, data + start, length);
            if (!line || reply_array_append(lines, line) != SHM_OK)
            {
                reply_free(line);
                goto fail;
            }
        }
        start = end ? stop + 1 : text->len;
    }
    reply_free(text);
    return lines;
fail:
    reply_free(lines);
    reply_free(text);
    return reply_error(h, SHM_ERR_NOMEM, "out of memory");
}

/* Connection-only Redis protocol state is never stored in shared memory. */
typedef struct
{
    uint64_t id;
    char user[257], name[257];
} RespClientState;
static int g_tcp_port = 6379;
static time_t g_started;
static atomic_uint_fast64_t g_connection_ids, g_commands;
static int resp_word(const string_t *arg, const char *word)
{
    return arg && arg->ptr && arg->len == strlen(word) && !strncasecmp(arg->ptr, word, arg->len);
}
static int resp_number(const string_t *arg, uint64_t *value)
{
    *value = 0;
    if (!arg->len) return -1;
    for (uint32_t i = 0; i < arg->len; i++)
    {
        unsigned char digit = (unsigned char)arg->ptr[i];
        if (digit < '0' || digit > '9' || *value > (UINT64_MAX - (digit - '0')) / 10) return -1;
        *value = *value * 10 + digit - '0';
    }
    return 0;
}
static int resp_token(const string_t *arg, int empty)
{
    if ((!empty && !arg->len) || arg->len > 256) return 0;
    for (uint32_t i = 0; i < arg->len; i++)
        if ((unsigned char)arg->ptr[i] <= ' ' || (unsigned char)arg->ptr[i] == 127) return 0;
    return 1;
}
static int resp_add(s_replyObject *array, s_replyObject *item)
{
    if (!item) return -1;
    if (reply_array_append(array, item) == SHM_OK) return 0;
    reply_free(item);
    return -1;
}
static int resp_pair(MRedisHandle *h, s_replyObject *array, const char *key, s_replyObject *value)
{
    if (resp_add(array, reply_string(h, key, strlen(key))))
    {
        reply_free(value);
        return -1;
    }
    return resp_add(array, value);
}
static s_replyObject *resp_auth(MRedisHandle *h, RespClientState *state, string_t **args, uint32_t argc)
{
    if (argc != 2 && argc != 3) return reply_error(h, SHM_ERR_ARGC, "usage: AUTH [username] password");
    /* AUTH is a wire-compatibility acknowledgement, not authentication. */
    if (argc == 3 && !resp_token(args[1], 0)) return reply_error(h, SHM_ERR_INVAL, "invalid username format");
    const char *user = argc == 3 ? args[1]->ptr : "default";
    size_t length = argc == 3 ? args[1]->len : 7;
    memcpy(state->user, user, length);
    state->user[length] = 0;
    return reply_ok(h);
}
static s_replyObject *resp_hello(MRedisHandle *h, RespClientState *state, string_t **args, uint32_t argc)
{
    if (argc >= 2 && !resp_word(args[1], "2")) return auth_error(h, "NOPROTO unsupported protocol version; use RESP2");
    uint32_t auth = 0, name = 0;
    for (uint32_t i = 2; i < argc; )
    {
        if (resp_word(args[i], "AUTH") && !auth && i + 2 < argc)
        {
            auth = i;
            i += 3;
        }
        else if (resp_word(args[i], "SETNAME") && !name && i + 1 < argc)
        {
            name = i + 1;
            i += 2;
        }
        else return reply_error(h, SHM_ERR_INVAL, "usage: HELLO [2 [AUTH username password] [SETNAME name]]");
    }
    if (name && !resp_token(args[name], 1)) return reply_error(h, SHM_ERR_INVAL, "invalid client name");
    if (auth)
    {
        s_replyObject *reply = resp_auth(h, state, &args[auth], 3);
        if (!reply || reply->type == REPLY_ERROR) return reply;
        reply_free(reply);
    }
    if (name)
    {
        memcpy(state->name, args[name]->ptr, args[name]->len);
        state->name[args[name]->len] = 0;
    }
    s_replyObject *reply = reply_array(h, 14);
    if (!reply) return NULL;
    if (resp_pair(h, reply, "server", reply_string(h, "mredis", 6)) ||
        resp_pair(h, reply, "version", reply_string(h, "7.0.0", 5)) ||
        resp_pair(h, reply, "proto", reply_integer(h, 2)) ||
        resp_pair(h, reply, "id", reply_integer(h, (int64_t)state->id)) ||
        resp_pair(h, reply, "mode", reply_string(h, "standalone", 10)) ||
        resp_pair(h, reply, "role", reply_string(h, "master", 6)) ||
        resp_pair(h, reply, "modules", reply_array(h, 0)))
    {
        reply_free(reply);
        return reply_error(h, SHM_ERR_NOMEM, "out of memory");
    }
    return reply;
}
static int resp_section(string_t **args, uint32_t argc, const char *name)
{
    if (argc == 1) return 1;
    for (uint32_t i = 1; i < argc; i++)
        if (resp_word(args[i], name) || resp_word(args[i], "ALL") || resp_word(args[i], "DEFAULT")) return 1;
    return 0;
}
static int info_append_bytes(char *buf, size_t cap, size_t *len, const char *src, size_t n)
{
    if (*len >= cap || n >= cap - *len) return -1;
    if (n) memcpy(buf + *len, src, n);
    *len += n;
    buf[*len] = '\0';
    return 0;
}
static int info_appendf(char *buf, size_t cap, size_t *len, const char *fmt, ...)
{
    if (*len >= cap) return -1;
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf + *len, cap - *len, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= cap - *len) return -1;
    *len += (size_t)n;
    return 0;
}
static s_replyObject *resp_info(MRedisHandle *h, string_t **args, uint32_t argc)
{
    string_t verb = STR_LIT("INFO");
    string_t *base_args[] = {&verb};
    s_replyObject *base = cmd_dispatch(h, base_args, 1);
    if (!base || base->type != REPLY_STRING) return base;
    const char *memory = strstr(base->ptr, "# Memory\r\n");
    const char *used = memory ? strstr(memory, "\r\nused_bytes:") : NULL;
    uint64_t bytes = used ? strtoull(used + 13, NULL, 10) : 0;
    if (base->len > SIZE_MAX - 8192)
    {
        reply_free(base);
        return reply_error(h, SHM_ERR_OVERFLOW, "INFO output overflow");
    }
    size_t capacity = base->len + 8192, length = 0;
    char *text = calloc(1, capacity);
    if (!text)
    {
        reply_free(base);
        return reply_error(h, SHM_ERR_NOMEM, "out of memory");
    }
    int overflow = 0;
    if (!overflow && resp_section(args, argc, "SERVER"))
    {
        if (info_appendf(text, capacity, &length,
                         "# Server\r\nredis_version:7.0.0\r\nserver_name:mredis\r\nredis_mode:standalone\r\n"
                         "mredis_protocol:RESP2\r\nprocess_id:%ld\r\nrun_id:%040lx\r\ntcp_port:%d\r\nuptime_in_seconds:%llu\r\narch_bits:%u\r\n",
                         (long)getpid(), (unsigned long)g_started ^ (unsigned long)getpid(), g_tcp_port,
                         (unsigned long long)(g_started ? time(NULL) - g_started : 0), (unsigned)(8 * sizeof(void *))) != 0)
            overflow = 1;
        size_t start = strlen("# Server\r\n");
        size_t end = memory ? (size_t)(memory - (const char *)base->ptr) : base->len;
        if (!overflow && end >= start && info_append_bytes(text, capacity, &length, (const char *)base->ptr + start, end - start) != 0) overflow = 1;
    }
    if (!overflow && resp_section(args, argc, "MEMORY"))
    {
        if (info_appendf(text, capacity, &length,
                         "\r\n# Memory\r\nused_memory:%llu\r\nused_memory_dataset:%llu\r\nmaxmemory:0\r\nmaxmemory_policy:noeviction\r\n",
                         (unsigned long long)bytes, (unsigned long long)bytes) != 0)
            overflow = 1;
        if (!overflow && memory)
        {
            const char *body = memory + strlen("# Memory\r\n");
            size_t size = base->len - (size_t)(body - (const char *)base->ptr);
            if (info_append_bytes(text, capacity, &length, body, size) != 0) overflow = 1;
        }
    }
    if (!overflow && resp_section(args, argc, "CLIENTS"))
    {
        pthread_mutex_lock(&g_clients_lock);
        unsigned clients = g_clients;
        pthread_mutex_unlock(&g_clients_lock);
        if (info_appendf(text, capacity, &length, "\r\n# Clients\r\nconnected_clients:%u\r\nblocked_clients:0\r\n", clients) != 0) overflow = 1;
    }
    if (!overflow && resp_section(args, argc, "STATS"))
    {
        if (info_appendf(text, capacity, &length,
                         "\r\n# Stats\r\ntotal_connections_received:%llu\r\ntotal_commands_processed:%llu\r\n",
                         (unsigned long long)atomic_load(&g_connection_ids), (unsigned long long)atomic_load(&g_commands)) != 0)
            overflow = 1;
    }
    if (!overflow && resp_section(args, argc, "REPLICATION") && info_appendf(text, capacity, &length, "\r\n# Replication\r\nrole:master\r\nconnected_slaves:0\r\n") != 0) overflow = 1;
    if (!overflow && resp_section(args, argc, "CLUSTER") && info_appendf(text, capacity, &length, "\r\n# Cluster\r\ncluster_enabled:0\r\n") != 0) overflow = 1;
    if (!overflow && resp_section(args, argc, "PERSISTENCE") && info_appendf(text, capacity, &length, "\r\n# Persistence\r\nloading:0\r\naof_enabled:0\r\n") != 0) overflow = 1;
    if (!overflow && resp_section(args, argc, "MODULES") && info_appendf(text, capacity, &length, "\r\n# Modules\r\n") != 0) overflow = 1;
    if (!overflow && resp_section(args, argc, "KEYSPACE"))
    {
        string_t dbsize = STR_LIT("DBSIZE");
        string_t *size_args[] = {&dbsize};
        s_replyObject *size = cmd_dbsize(h, size_args, 1);
        if (!size || size->type != REPLY_INTEGER)
        {
            free(text);
            reply_free(base);
            return size;
        }
        if (info_appendf(text, capacity, &length, "\r\n# Keyspace\r\ndb0:keys=%lld,expires=0,avg_ttl=0\r\n", (long long)size->integer) != 0) overflow = 1;
        reply_free(size);
    }
    s_replyObject *reply = !overflow ? reply_string(h, text, length) : reply_error(h, SHM_ERR_OVERFLOW, "INFO output overflow");
    free(text);
    reply_free(base);
    return reply;
}
static const char *resp_extra_commands[] = {"auth", "hello", "client", "acl", "ping", "echo", "quit", "select", "command", "config", "module", "role", "ttl", "pttl", "persist", "touch", "memory", "object", "strlen", "getrange", "hscan", "sscan", "zscan"};
static s_replyObject *resp_descriptor(MRedisHandle *h, const char *name, int arity)
{
    char lower[128];
    size_t size = strlen(name);
    if (size >= sizeof(lower)) return NULL;
    for (size_t i = 0; i < size; i++) lower[i] = (char)tolower((unsigned char)name[i]);
    lower[size] = 0;
    const char *readonly[] = {"haliases", "helpx", "get", "mget", "hget", "hgetall", "hlen", "hmget", "hexists", "hkeys", "hvals", "smembers", "scard", "sismember", "zrange", "zrevrange", "zrangebyscore", "zscore", "zrank", "zrevrank", "zcard", "zcount", "keys", "scan", "type", "exists", "dbsize", "info", "ttl", "pttl", "strlen", "getrange", "hscan", "sscan", "zscan", "memory", "object"};
    int read = 0;
    for (size_t i = 0; i < sizeof(readonly) / sizeof(readonly[0]); i++) if (!strcmp(lower, readonly[i])) read = 1;
    int key = !strcmp(lower, "helpx") || !strcmp(lower, "auth") || !strcmp(lower, "hello") || !strcmp(lower, "client") || !strcmp(lower, "acl") ||
              !strcmp(lower, "info") || !strcmp(lower, "command") || !strcmp(lower, "config") || !strcmp(lower, "module") ||
              !strcmp(lower, "role") || !strcmp(lower, "ping") || !strcmp(lower, "echo") || !strcmp(lower, "quit") ||
              !strcmp(lower, "select") || !strcmp(lower, "dbsize") || !strcmp(lower, "scan") || !strcmp(lower, "keys") ? 0 : 1;
    s_replyObject *reply = reply_array(h, 6), *flags = reply_array(h, 1);
    if (!reply || !flags) goto fail;
    if (resp_add(flags, reply_string(h, read ? "readonly" : "write", read ? 8 : 5))) goto fail;
    if (resp_add(reply, reply_string(h, lower, size)) || resp_add(reply, reply_integer(h, arity))) goto fail;
    if (resp_add(reply, flags))
    {
        flags = NULL;
        goto fail;
    }
    flags = NULL;
    if (resp_add(reply, reply_integer(h, key)) || resp_add(reply, reply_integer(h, !strcmp(lower, "mget") ? -1 : key)) || resp_add(reply, reply_integer(h, key))) goto fail;
    return reply;
fail:
    reply_free(flags);
    reply_free(reply);
    return NULL;
}
static s_replyObject *resp_command(MRedisHandle *h, string_t **args, uint32_t argc)
{
    size_t count;
    const CmdEntry *table = cmd_table_get(&count);
    size_t extra = sizeof(resp_extra_commands) / sizeof(resp_extra_commands[0]);
    if (argc == 2 && resp_word(args[1], "COUNT")) return reply_integer(h, (int64_t)(count + extra));
    if (argc >= 2 && resp_word(args[1], "DOCS")) return reply_array(h, 0);
    int info = argc >= 2 && resp_word(args[1], "INFO"), list = argc == 2 && resp_word(args[1], "LIST");
    if (argc != 1 && !info && !list) return reply_error(h, SHM_ERR_INVAL, "usage: COMMAND [INFO name ...|COUNT|LIST|DOCS]");
    s_replyObject *reply = reply_array(h, 0);
    if (!reply) return NULL;
    size_t size = info && argc > 2 ? argc - 2 : count + extra;
    for (size_t i = 0; i < size; i++)
    {
        const char *name = NULL;
        int arity = -1;
        if (info && argc > 2)
        {
            for (size_t j = 0; j < count; j++) if (resp_word(args[i + 2], table[j].name))
            {
                name = table[j].name;
                arity = -(int)table[j].min_argc;
                break;
            }
            if (!name) for (size_t j = 0; j < extra; j++) if (resp_word(args[i + 2], resp_extra_commands[j])) name = resp_extra_commands[j];
        }
        else if (i < count)
        {
            name = table[i].name;
            arity = -(int)table[i].min_argc;
        }
        else name = resp_extra_commands[i - count];
        s_replyObject *item = !name ? reply_nil(h) : list ? reply_string(h, name, strlen(name)) : resp_descriptor(h, name, arity);
        if (resp_add(reply, item))
        {
            reply_free(reply);
            return reply_error(h, SHM_ERR_NOMEM, "out of memory");
        }
    }
    return reply;
}
static s_replyObject *resp_collection_scan(MRedisHandle *h, string_t **args, uint32_t argc)
{
    uint64_t cursor, count = 10;
    if (argc < 3 || resp_number(args[2], &cursor)) return reply_error(h, SHM_ERR_PARSE, "invalid scan cursor");
    string_t all = STR_LIT("*"), *pattern = &all;
    int matched = 0, counted = 0;
    for (uint32_t i = 3; i < argc; i += 2)
    {
        if (i + 1 >= argc) return reply_error(h, SHM_ERR_ARGC, "invalid scan options");
        if (resp_word(args[i], "MATCH") && !matched)
        {
            pattern = args[i + 1];
            matched = 1;
        }
        else if (resp_word(args[i], "COUNT") && !counted)
        {
            if (resp_number(args[i + 1], &count) || !count || count > 10000) return reply_error(h, SHM_ERR_PARSE, "COUNT must be 1..10000");
            counted = 1;
        }
        else return reply_error(h, SHM_ERR_INVAL, "invalid scan option");
    }
    uint32_t type, expected = resp_word(args[0], "HSCAN") ? ENTRY_HASH : resp_word(args[0], "SSCAN") ? ENTRY_SET : ENTRY_ZSET;
    int rc = mredis_key_type(h, args[1], &type);
    if (rc != SHM_OK) return reply_error(h, rc, "store lock failed");
    if (type && type != expected) return auth_error(h, "WRONGTYPE Operation against a key holding the wrong kind of value");
    string_t verb = expected == ENTRY_HASH ? STR_LIT("HGETALL") : expected == ENTRY_SET ? STR_LIT("SMEMBERS") : STR_LIT("ZRANGE");
    string_t zero = STR_LIT("0"), end = STR_LIT("-1");
    string_t *base_args[] = {&verb, args[1], &zero, &end};
    s_replyObject *base = type ? cmd_dispatch(h, base_args, expected == ENTRY_ZSET ? 4 : 2) : reply_array(h, 0);
    if (!base || base->type != REPLY_ARRAY) return base;
    uint64_t step = expected == ENTRY_SET ? 1 : 2, size = base->elements / step;
    uint64_t stop = cursor >= size ? size : cursor + (count < size - cursor ? count : size - cursor);
    s_replyObject *values = reply_array(h, 0), *reply = reply_array(h, 2);
    if (!values || !reply) goto fail;
    for (uint64_t i = cursor; i < stop; i++)
    {
        s_replyObject *member = base->element[i * step];
        if (!mredis_key_matches(pattern, member->ptr, member->len)) continue;
        for (uint64_t j = 0; j < step; j++)
        {
            s_replyObject *item = base->element[i * step + j];
            if (resp_add(values, reply_string(h, item->ptr, item->len))) goto fail;
        }
    }
    char text[32];
    int length = snprintf(text, sizeof(text), "%llu", (unsigned long long)(stop >= size ? 0 : stop));
    if (resp_add(reply, reply_string(h, text, (size_t)length))) goto fail;
    if (resp_add(reply, values))
    {
        values = NULL;
        goto fail;
    }
    reply_free(base);
    return reply;
fail:
    reply_free(base);
    reply_free(values);
    reply_free(reply);
    return reply_error(h, SHM_ERR_NOMEM, "out of memory");
}
static s_replyObject *resp_compat(MRedisHandle *h, RespClientState *state, string_t **args, uint32_t argc, int *handled)
{
    *handled = 1;
    if (resp_word(args[0], "COMMAND")) return resp_command(h, args, argc);
    if (resp_word(args[0], "CLIENT"))
    {
        if (argc == 3 && resp_word(args[1], "SETNAME") && resp_token(args[2], 1))
        {
            memcpy(state->name, args[2]->ptr, args[2]->len);
            state->name[args[2]->len] = 0;
            return reply_ok(h);
        }
        if (argc == 2 && resp_word(args[1], "GETNAME")) return *state->name ? reply_string(h, state->name, strlen(state->name)) : reply_nil(h);
        if (argc == 2 && resp_word(args[1], "ID")) return reply_integer(h, (int64_t)state->id);
        if (argc == 4 && resp_word(args[1], "SETINFO") && (resp_word(args[2], "LIB-NAME") || resp_word(args[2], "LIB-VER"))) return reply_ok(h);
        if (argc == 2 && resp_word(args[1], "INFO"))
        {
            char text[1024];
            int length = snprintf(text, sizeof(text), "id=%llu name=%s db=0 user=%s flags=N resp=2\n", (unsigned long long)state->id, state->name, state->user);
            return reply_string(h, text, (size_t)length);
        }
        return reply_error(h, SHM_ERR_INVAL, "unsupported CLIENT subcommand");
    }
    if (resp_word(args[0], "ACL"))
    {
        if (argc == 2 && resp_word(args[1], "WHOAMI")) return reply_string(h, state->user, strlen(state->user));
        return reply_error(h, SHM_ERR_INVAL, "ACL permissions are not implemented");
    }
    if (resp_word(args[0], "CONFIG"))
    {
        if (argc < 3 || !resp_word(args[1], "GET")) return reply_error(h, SHM_ERR_INVAL, "only CONFIG GET is supported");
        const char *names[] = {"databases", "maxmemory", "maxmemory-policy", "timeout", "appendonly"};
        const char *values[] = {"1", "0", "noeviction", "0", "no"};
        s_replyObject *reply = reply_array(h, 0);
        if (!reply) return NULL;
        for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++)
        {
            int match = 0;
            for (uint32_t j = 2; j < argc; j++) if (mredis_key_matches(args[j], names[i], strlen(names[i]))) match = 1;
            if (match && resp_pair(h, reply, names[i], reply_string(h, values[i], strlen(values[i]))))
            {
                reply_free(reply);
                return reply_error(h, SHM_ERR_NOMEM, "out of memory");
            }
        }
        return reply;
    }
    if (resp_word(args[0], "MODULE") && argc == 2 && resp_word(args[1], "LIST")) return reply_array(h, 0);
    if (resp_word(args[0], "ROLE") && argc == 1)
    {
        s_replyObject *reply = reply_array(h, 3);
        if (!reply) return NULL;
        if (resp_add(reply, reply_string(h, "master", 6)) || resp_add(reply, reply_integer(h, 0)) || resp_add(reply, reply_array(h, 0)))
        {
            reply_free(reply);
            return reply_error(h, SHM_ERR_NOMEM, "out of memory");
        }
        return reply;
    }
    if (resp_word(args[0], "HSCAN") || resp_word(args[0], "SSCAN") || resp_word(args[0], "ZSCAN")) return resp_collection_scan(h, args, argc);
    if (resp_word(args[0], "TOUCH")) return cmd_exists(h, args, argc);
    if (resp_word(args[0], "TTL") || resp_word(args[0], "PTTL") || resp_word(args[0], "PERSIST"))
    {
        if (argc != 2) return reply_error(h, SHM_ERR_ARGC, "usage: TTL|PTTL|PERSIST key");
        uint32_t type;
        int rc = mredis_key_type(h, args[1], &type);
        if (rc != SHM_OK) return reply_error(h, rc, "store lock failed");
        return reply_integer(h, resp_word(args[0], "PERSIST") ? 0 : type ? -1 : -2);
    }
    if (resp_word(args[0], "MEMORY"))
    {
        if (argc != 3 && argc != 5) return reply_error(h, SHM_ERR_ARGC, "usage: MEMORY USAGE key [SAMPLES count]");
        uint64_t samples;
        if (!resp_word(args[1], "USAGE") || (argc == 5 && (!resp_word(args[3], "SAMPLES") || resp_number(args[4], &samples)))) return reply_error(h, SHM_ERR_INVAL, "unsupported MEMORY subcommand");
        /* The shared allocator has no reliable per-key ownership accounting. */
        return reply_nil(h);
    }
    if (resp_word(args[0], "OBJECT"))
    {
        if (argc != 3) return reply_error(h, SHM_ERR_ARGC, "usage: OBJECT ENCODING|IDLETIME|FREQ key");
        if (!resp_word(args[1], "ENCODING") && !resp_word(args[1], "IDLETIME") && !resp_word(args[1], "FREQ")) return reply_error(h, SHM_ERR_INVAL, "unsupported OBJECT subcommand");
        uint32_t type;
        int rc = mredis_key_type(h, args[2], &type);
        if (rc != SHM_OK) return reply_error(h, rc, "store lock failed");
        if (!type || resp_word(args[1], "IDLETIME") || resp_word(args[1], "FREQ")) return reply_nil(h);
        if (!resp_word(args[1], "ENCODING")) return reply_error(h, SHM_ERR_INVAL, "unsupported OBJECT subcommand");
        const char *encoding = type == ENTRY_KV ? "raw" : type == ENTRY_ZSET ? "skiplist" : (type == ENTRY_HASH || type == ENTRY_SET) ? "hashtable" : "mredis";
        return reply_string(h, encoding, strlen(encoding));
    }
    if (resp_word(args[0], "SET") && argc != 3 && !(argc == 4 && resp_word(args[3], "KEEPTTL"))) return reply_error(h, SHM_ERR_INVAL, "SET options and expiry are not supported; use SET key value");
    if (resp_word(args[0], "STRLEN") || resp_word(args[0], "GETRANGE"))
    {
        int range = resp_word(args[0], "GETRANGE");
        if (argc != (uint32_t)(range ? 4 : 2)) return reply_error(h, SHM_ERR_ARGC, "usage: STRLEN key | GETRANGE key start end");
        int64_t start = 0, end = -1;
        if (range)
        {
            for (uint32_t i = 2; i < 4; i++)
            {
                string_t number = *args[i];
                int negative = number.len && number.ptr[0] == '-';
                if (negative)
                {
                    number.ptr++;
                    number.len--;
                }
                uint64_t value;
                if (resp_number(&number, &value) || value > (uint64_t)INT64_MAX + (negative ? 1u : 0u)) return reply_error(h, SHM_ERR_PARSE, "invalid integer");
                int64_t signed_value = negative ? value == (UINT64_C(1) << 63) ? INT64_MIN : -(int64_t)value : (int64_t)value;
                if (i == 2) start = signed_value;
                else end = signed_value;
            }
        }
        uint32_t type;
        int rc = mredis_key_type(h, args[1], &type);
        if (rc != SHM_OK) return reply_error(h, rc, "store lock failed");
        if (type && type != ENTRY_KV) return auth_error(h, "WRONGTYPE Operation against a key holding the wrong kind of value");
        string_t verb = STR_LIT("GET");
        string_t *get[] = {&verb, args[1]};
        s_replyObject *value = cmd_dispatch(h, get, 2);
        if (!value || value->type == REPLY_ERROR) return value;
        int64_t length = value->type == REPLY_STRING ? (int64_t)value->len : 0;
        s_replyObject *reply;
        if (!range) reply = reply_integer(h, length);
        else
        {
            if (start < 0) start += length;
            if (end < 0) end += length;
            if (start < 0) start = 0;
            if (end >= length) end = length - 1;
            size_t size = start <= end ? (size_t)(end - start + 1) : 0;
            reply = reply_string(h, size ? (const char *)value->ptr + start : "", size);
        }
        reply_free(value);
        return reply;
    }
    *handled = 0;
    return NULL;
}

static s_replyObject *dispatch(MRedisHandle *h, string_t **args, uint32_t argc, RespClientState *state)
{
    if (argc == 0 || !args[0] || !args[0]->ptr) return reply_error(h, SHM_ERR_ARGC, "empty command");

    const string_t *name = args[0];
    if (h->journaled && journal_protected(name)) return cmd_dispatch(h, args, argc);
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return reply_error(h, SHM_ERR_CORRUPT, "journal recovery failed");
    if (resp_word(name, "buckets")) return bucket_lines(h, cmd_dispatch(h, args, argc));
    if (resp_word(name, "info")) return resp_info(h, args, argc);
    int handled;
    s_replyObject *compat = resp_compat(h, state, args, argc, &handled);
    if (handled) return compat;
    journal_leave(&admission);
    if (resp_word(name, "ping")) return cmd_ping_pong(h, args, argc);
    if (resp_word(name, "echo")) return cmd_echo(h, args, argc);

    if (resp_word(name, "quit") || resp_word(name, "exit"))
    {
        return reply_ok(h); /* caller closes connection */
    }
    if (resp_word(name, "select"))
    {
        /* RESP2 clients commonly issue SELECT 0 during connection setup. */
        if (argc != 2 || args[1]->len != 1 || args[1]->ptr[0] != '0') return reply_error(h, SHM_ERR_INVAL, "only database 0 is supported");
        return reply_ok(h);
    }

    return cmd_dispatch(h, args, argc);
}

/* ── 클라이언트 스레드 ───────────────────────────────────── */
typedef struct
{
    int fd;
    struct sockaddr_in addr;
} client_arg_t;

static int64_t monotonic_ms(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static void *client_thread(void *arg)
{
    client_arg_t *ca = (client_arg_t *)arg;
    int fd = ca->fd;
    free(ca);

    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    struct timeval send_timeout = {5, 0};
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &send_timeout, sizeof(send_timeout));
    int send_buffer = 64 * 1024;
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &send_buffer, sizeof(send_buffer));
    NetSubClient *sub = mredisSubscribexClient();
    if (!sub)
    {
        close(fd);
        pthread_mutex_lock(&g_clients_lock);
        g_clients--;
        pthread_cond_signal(&g_clients_done);
        pthread_mutex_unlock(&g_clients_lock);
        return NULL;
    }
    NetSubFrame *frame = NULL;
    size_t frame_offset = 0;
    int64_t last_progress = 0;

    /* 연결 전용 핸들. 기본은 서버 스토어, DB 명령 시에만 이 클라이언트만 전환 */
    MRedisHandle *h = g_h;
    int own_h = 0;
    RespClientState state = {0};
    state.id = atomic_fetch_add(&g_connection_ids, 1) + 1;
    memcpy(state.user, "default", 8);

    conn_buf_t cb = {0};
    char rbuf[8192];

    while (!g_stop)
    {
        struct pollfd waiters[3] = {
            {fd, frame ? POLLOUT : POLLIN, 0},
            {frame ? -1 : pubsub_listener_fd(), POLLIN, 0},
            {netsub_event_fd(sub), frame ? 0 : POLLIN, 0}};
        int ready = poll(waiters, 3, 250);
        if (ready < 0)
        {
            if (errno == EINTR) continue;
            break;
        }
        if (waiters[0].revents & (POLLERR | POLLNVAL)) goto out;
        if (frame)
        {
            if (waiters[0].revents & POLLHUP) goto out;
            if (waiters[0].revents & POLLOUT)
            {
                ssize_t sent = send(fd,
                                    (const char *)netsub_frame_data(frame) + frame_offset,
                                    netsub_frame_size(frame) - frame_offset, MSG_DONTWAIT | MSG_NOSIGNAL);
                if (sent > 0)
                {
                    frame_offset += (size_t)sent;
                    last_progress = monotonic_ms();
                    if (frame_offset == netsub_frame_size(frame))
                    {
                        netsub_finish(sub, frame, 1);
                        frame = NULL;
                    }
                }
                else if (!sent || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK))
                {
                    goto out;
                }
            }
            /* Partial frames stay charged. Dropping their remaining bytes
             * would corrupt RESP; expire only this stalled connection. */
            if (frame && monotonic_ms() - last_progress >= 5000) goto out;
            continue;
        }
        if (!ready) continue;
        if (waiters[1].revents & POLLIN)
        {
            for (;;)
            {
                s_replyObject *event = pubsub_handle_event(h, waiters[1].fd);
                if (!event) goto out;
                if (event->type == REPLY_NIL)
                {
                    reply_free(event);
                    break;
                }
                int failed = event->type == REPLY_ERROR || resp_write_reply(fd, event) != 0;
                reply_free(event);
                if (failed) goto out;
            }
        }
        if (waiters[0].revents & (POLLERR | POLLNVAL)) break;
        /* Control input has priority between complete X push frames. Standard
         * SUBSCRIBE and SUBSCRIBEX cannot be mixed on one connection. */
        if (!(waiters[0].revents & (POLLIN | POLLHUP)))
        {
            if (waiters[2].revents & POLLIN)
            {
                netsub_drain_event(sub);
                frame = netsub_take(sub);
                frame_offset = 0;
                last_progress = monotonic_ms();
            }
            continue;
        }
        ssize_t n = recv(fd, rbuf, sizeof(rbuf), MSG_DONTWAIT);
        if (n == 0) break;
        if (n < 0)
        {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            break;
        }
        if (cb_append(&cb, rbuf, (size_t)n) != 0)
        {
            static const char too_large[] =
                "-ERR protocol error: request is too large\r\n";
            write_all(fd, too_large, sizeof(too_large) - 1);
            break;
        }

        for (;;)
        {
            string_t **args = NULL;
            uint32_t argc = 0;
            int consumed = parse_resp_command(&cb, &args, &argc);
            if (consumed == 0) break; /* incomplete */
            if (consumed < 0)
            {
                write_all(fd, "-ERR protocol error\r\n", 21);
                free_args(args, argc);
                goto out;
            }
            cb_consume(&cb, (size_t)consumed);
            const string_t *name = argc ? args[0] : NULL;
            int is_quit = resp_word(name, "quit") || resp_word(name, "exit");
            int is_db = resp_word(name, "db");
            int is_sub = resp_word(name, "subscribe");
            int is_unsub = resp_word(name, "unsubscribe");
            int is_ping = resp_word(name, "ping");
            int subscribed = pubsub_subscription_count(h) != 0;

            int xhandled = 0;
            s_replyObject *rep = NULL;
            atomic_fetch_add(&g_commands, 1);
            if (resp_word(name, "AUTH"))
            {
                rep = resp_auth(h, &state, args, argc);
                xhandled = 1;
            }
            else if (resp_word(name, "HELLO"))
            {
                rep = subscribed || netsub_active(sub) ? reply_error(h, SHM_ERR_INVAL, "HELLO is not permitted while subscribed") : resp_hello(h, &state, args, argc);
                xhandled = 1;
            }
            else if (!subscribed && (resp_word(name, "PUBLISHX") || resp_word(name, "SUBSCRIBEX") ||
                                     resp_word(name, "UNSUBSCRIBEX") || resp_word(name, "PUBSUBX")))
            {
                if (!own_h) pthread_rwlock_rdlock(&g_h_lock);
                rep = cmd_dispatch(h, args, argc);
                if (!own_h) pthread_rwlock_unlock(&g_h_lock);
                xhandled = 1;
            }
            if (xhandled)
            {
                /* Extension commands require a connection-owned bounded queue. */
            }
            else if (netsub_active(sub) && !is_ping && !is_quit)
            {
                rep = reply_error(h, SHM_ERR_INVAL,
                                  "subscribed connection permits X Pub/Sub commands, PING and QUIT only");
            }
            else if (subscribed && !is_sub && !is_unsub && !is_ping && !is_quit)
            {
                rep = reply_error(h, SHM_ERR_INVAL, "only SUBSCRIBE, UNSUBSCRIBE, PING and QUIT are allowed while subscribed");
            }
            else if (subscribed && is_ping)
            {
                if (argc > 2) rep = reply_error(h, SHM_ERR_ARGC, "usage: PING [message]");
                else
                {
                    rep = reply_array(h, 2);
                    s_replyObject *verb = reply_string(h, "pong", 4);
                    s_replyObject *payload = reply_string(h, argc == 2 ? args[1]->ptr : "", argc == 2 ? args[1]->len : 0);
                    if (!rep || !verb || !payload)
                    {
                        reply_free(rep);
                        reply_free(verb);
                        reply_free(payload);
                        rep = reply_error(h, SHM_ERR_NOMEM, "reply allocation failed");
                    }
                    else
                    {
                        if (reply_array_append(rep, verb) != SHM_OK)
                        {
                            reply_free(verb);
                            reply_free(payload);
                            reply_free(rep);
                            rep = reply_error(h, SHM_ERR_NOMEM, "reply allocation failed");
                        }
                        else if (reply_array_append(rep, payload) != SHM_OK)
                        {
                            reply_free(payload);
                            reply_free(rep);
                            rep = reply_error(h, SHM_ERR_NOMEM, "reply allocation failed");
                        }
                    }
                }
            }
            else if (is_db)
            {
                pubsub_stop_listener(); /* No subscriptions: old DB handle may be closed below. */
                rep = cmd_db(&h, &own_h, args, argc);
            }
            else
            {
                int shared = (h == g_h);
                if (shared) pthread_rwlock_rdlock(&g_h_lock);
                if (!h) rep = reply_error(h, SHM_ERR, "no db selected");
                else rep = dispatch(h, args, argc, &state);
                if (shared) pthread_rwlock_unlock(&g_h_lock);
            }
            free_args(args, argc);
            int write_failed = 0;
            if ((is_sub || is_unsub) && rep && rep->type == REPLY_ARRAY)
            {
                for (size_t i = 0; i < rep->elements; i++)
                    if (resp_write_reply(fd, rep->element[i]) != 0)
                    {
                        write_failed = 1;
                        break;
                    }
            }
            else write_failed = resp_write_reply(fd, rep) != 0;
            if (write_failed)
            {
                reply_free(rep);
                goto out;
            }
            reply_free(rep);
            if (is_quit) goto out;
        }
    }
out:
    if (frame) netsub_finish(sub, frame, 0);
    mredisSubscribexClose();
    pubsub_stop_listener();
    if (own_h && h) mredis_close(h);
    free(cb.buf);
    close(fd);
    pthread_mutex_lock(&g_clients_lock);
    g_clients--;
    pthread_cond_signal(&g_clients_done);
    pthread_mutex_unlock(&g_clients_lock);
    return NULL;
}

/* ── 사용법 / main ───────────────────────────────────────── */
static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s [options]\n"
            "  --port N          listen port (default 6379)\n"
            "  --bind ADDR       bind address (default 127.0.0.1)\n"
            "  --file PATH       FILE backend path\n"
            "  --shm NAME        SHM backend name (e.g. /mredis)\n"
            "  --heap-mb N       create size in MB (default 64)\n"
            "  --hash N          bucket count (default 4096)\n"
            "  --maxclients N    accepted clients, 1..1024 (default 128)\n"
            "  --requirepass P   accepted for compatibility; ignored\n"
            "  --requirepass-file PATH  accepted for compatibility; file is not read\n"
            "  --create          create new store if missing\n"
            "  --disable-db-cmd  disable per-client DB switching\n"
            "  --db-no-create    open existing stores only when switching DB\n"
            "  --db-root PATH    restrict DB switching to this FILE directory\n"
            "  --help\n"
            "\n"
            "Runtime command (per-connection only):\n"
            "  DB                this client's current db path\n"
            "  DB <filename>     switch THIS client to FILE path or SHM /name\n"
            "\n"
            "Example:\n"
            "  %s --file /tmp/m.mredis --create --port 6379\n"
            "  redis-cli -p 6379 PING\n"
            "  redis-cli -p 6379 DB /tmp/other.mredis\n"
            "  redis-cli -p 6379 BSET k 1 a 2 b\n"
            "  redis-cli -p 6379 BRANGEBYSCORE k 0 100\n",
            prog, prog);
}

int main(int argc, char **argv)
{
    int port = 6379;
    const char *bind_addr = "127.0.0.1";
    const char *file_path = NULL;
    const char *shm_name = NULL;
    uint64_t heap_mb = 64;
    uint32_t hash_sz = 4096;
    int do_create = 0;

    for (int i = 1; i < argc; i++)
    {
        if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--bind") && i + 1 < argc) bind_addr = argv[++i];
        else if (!strcmp(argv[i], "--file") && i + 1 < argc) file_path = argv[++i];
        else if (!strcmp(argv[i], "--shm") && i + 1 < argc) shm_name = argv[++i];
        else if (!strcmp(argv[i], "--heap-mb") && i + 1 < argc) heap_mb = (uint64_t)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--hash") && i + 1 < argc) hash_sz = (uint32_t)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--maxclients") && i + 1 < argc)
        {
            const char *text = argv[++i];
            long value;
            if (parse_resp_length(text, strlen(text), 0, &value) || value < 1 || value > 1024)
            {
                mredis_log_write("ERROR", "--maxclients must be 1..1024");
                return 1;
            }
            g_maxclients = (unsigned)value;
        }
        else if ((!strcmp(argv[i], "--requirepass") || !strcmp(argv[i], "--requirepass-file")) && i + 1 < argc)
        {
            /* Preserve old launch arguments without reading/storing secrets. */
            i++;
        }
        else if (!strcmp(argv[i], "--create")) do_create = 1;
        else if (!strcmp(argv[i], "--disable-db-cmd")) g_disable_db_cmd = 1;
        else if (!strcmp(argv[i], "--db-no-create")) g_db_allow_create = 0;
        else if (!strcmp(argv[i], "--db-root") && i + 1 < argc)
        {
            if (!realpath(argv[++i], g_db_root))
            {
                mredis_log_write("ERROR", "invalid --db-root: %s", strerror(errno));
                return 1;
            }
        }
        else if (!strcmp(argv[i], "--help") || !strcmp(argv[i], "-h") || !strcmp(argv[i], "--usage"))
        {
            usage(argv[0]);
            return 0;
        }
        else
        {
            mredis_log_write("ERROR", "unknown option: %s", argv[i]);
            usage(argv[0]);
            return 1;
        }
    }

    if (!file_path && !shm_name) file_path = "/tmp/mredis.mredis";

    int backend = file_path ? MREDIS_BACKEND_FILE : MREDIS_BACKEND_SHM;
    const char *name = file_path ? file_path : shm_name;
    uint64_t size = heap_mb * 1024ULL * 1024ULL;
    g_tcp_port = port;
    g_started = time(NULL);
    g_heap_size = size;
    g_hash_sz = hash_sz;

    if (do_create)
    {
        /* 기존 파일이 있으면 열기, 없으면 생성 */
        g_h = mredis_open(name, backend);
        if (!g_h)
        {
            g_h = mredis_create(name, size, hash_sz, backend);
            if (!g_h)
            {
                mredis_log_write("ERROR", "mredis_create failed: %s", strerror(errno));
                return 1;
            }
            mredis_log_write("INFO", "created %s (%llu MB, hash=%u)",
                    name, (unsigned long long)heap_mb, hash_sz);
        }
        else
        {
            mredis_log_write("INFO", "opened existing %s", name);
        }
    }
    else
    {
        g_h = mredis_open(name, backend);
        if (!g_h)
        {
            mredis_log_write("ERROR", "mredis_open failed for %s (use --create)", name);
            return 1;
        }
        mredis_log_write("INFO", "opened %s", name);
    }

    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);

    g_listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (g_listen_fd < 0)
    {
        mredis_log_write("ERROR", "socket: %s", strerror(errno));
        return 1;
    }
    int yes = 1;
    setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, bind_addr, &sa.sin_addr) != 1)
    {
        mredis_log_write("ERROR", "invalid bind address: %s", bind_addr);
        return 1;
    }
    if (bind(g_listen_fd, (struct sockaddr *)&sa, sizeof(sa)) < 0)
    {
        mredis_log_write("ERROR", "bind: %s", strerror(errno));
        return 1;
    }
    if (listen(g_listen_fd, 128) < 0)
    {
        mredis_log_write("ERROR", "listen: %s", strerror(errno));
        return 1;
    }

    mredis_log_write("INFO", "mredis-server listening on %s:%d (backend=%s)",
            bind_addr, port, backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM");
    mredis_log_write("INFO", "try: redis-cli -p %d PING", port);

    if (mredisSubscribexStart(g_h))
    {
        mredis_log_write("ERROR", "direct PUBLISHX bridge startup failed");
        close(g_listen_fd);
        mredis_close(g_h);
        return 1;
    }

    while (!g_stop)
    {
        struct pollfd accept_wait = {g_listen_fd, POLLIN, 0};
        int accept_ready = poll(&accept_wait, 1, 500);
        if (accept_ready <= 0) continue;
        if (g_stop) break;
        struct sockaddr_in ca_addr;
        socklen_t calen = sizeof(ca_addr);
        int cfd = accept(g_listen_fd, (struct sockaddr *)&ca_addr, &calen);
        if (cfd < 0)
        {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            if (g_stop) break;
            mredis_log_write("ERROR", "accept: %s", strerror(errno));
            continue;
        }
        pthread_mutex_lock(&g_clients_lock);
        if (g_clients >= g_maxclients)
        {
            pthread_mutex_unlock(&g_clients_lock);
            static const char full[] = "-ERR max number of clients reached\r\n";
            send(cfd, full, sizeof full - 1, MSG_DONTWAIT | MSG_NOSIGNAL);
            close(cfd);
            continue;
        }
        g_clients++;
        pthread_mutex_unlock(&g_clients_lock);
        client_arg_t *ca = malloc(sizeof(*ca));
        if (!ca)
        {
            close(cfd);
            pthread_mutex_lock(&g_clients_lock);
            g_clients--;
            pthread_cond_signal(&g_clients_done);
            pthread_mutex_unlock(&g_clients_lock);
            continue;
        }
        ca->fd = cfd;
        ca->addr = ca_addr;
        pthread_t tid;
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        if (pthread_create(&tid, &attr, client_thread, ca) != 0)
        {
            mredis_log_write("ERROR", "pthread_create: %s", strerror(errno));
            close(cfd);
            free(ca);
            pthread_mutex_lock(&g_clients_lock);
            g_clients--;
            pthread_mutex_unlock(&g_clients_lock);
        }
        pthread_attr_destroy(&attr);
    }

    mredis_log_write("INFO", "shutting down...");
    if (g_listen_fd >= 0) close(g_listen_fd);
    /* Workers poll periodically and unregister their subscriptions before the
     * shared handle is closed. Detached does not imply finished. */
    pthread_mutex_lock(&g_clients_lock);
    while (g_clients)
        pthread_cond_wait(&g_clients_done, &g_clients_lock);
    pthread_mutex_unlock(&g_clients_lock);
    mredisSubscribexShutdown();
    pthread_rwlock_wrlock(&g_h_lock);
    if (g_h)
    {
        mredis_close(g_h);
        g_h = NULL;
    }
    pthread_rwlock_unlock(&g_h_lock);
    return 0;
}
