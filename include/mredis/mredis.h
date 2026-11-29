#ifndef MREDIS_PUBLIC_H
#define MREDIS_PUBLIC_H
#include <stddef.h>
#include <stdint.h>
#include <stdarg.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct MRedisHandle MRedisHandle;
typedef struct s_replyObject s_replyObject;
typedef struct NetSubClient NetSubClient;
typedef struct NetSubFrame NetSubFrame;

/* Public byte-span descriptor; no storage or heap layout is exposed. */
#ifndef MREDIS_STRING_T_DEFINED
#define MREDIS_STRING_T_DEFINED
typedef struct
{
    const char *ptr;
    uint32_t len;
} string_t;
#endif

enum {
    MREDIS_REPLY_STRING = 1, MREDIS_REPLY_ARRAY = 2,
    MREDIS_REPLY_INTEGER = 3, MREDIS_REPLY_NIL = 4,
    MREDIS_REPLY_STATUS = 5, MREDIS_REPLY_ERROR = 6,
    MREDIS_REPLY_DOUBLE = 7
};

/* /name selects existing POSIX SHM; /directory/name selects FILE.
 * create_missing=0 never creates a store. Store handles must not cross fork.
 * Serialize commands on each handle; release replies before closing it. */
MRedisHandle *mredisOpenLocal(const char *path, int create_missing,
                             uint64_t bytes, uint32_t buckets);
void mredis_close(MRedisHandle *handle);
int mredis_sync(MRedisHandle *handle, int asynchronous);
int mredis_resync_mapping(MRedisHandle *handle);
void mredis_set_debug_level(int level);

s_replyObject *mredisCommandArgv(MRedisHandle *handle, int argc,
                                const char *const argv[], const size_t lengths[]);
s_replyObject *mredisCommand(MRedisHandle *handle, const char *format, ...);
s_replyObject *mredisvCommand(MRedisHandle *handle, const char *format, va_list ap);
/* Direct dispatcher entry. args[0] is the NUL-terminated command name.
 * All buffers include a trailing NUL after len bytes, even binary arguments.
 * Keep argument storage valid for the call. Use reply accessors and reply_free. */
s_replyObject *cmd_dispatch(MRedisHandle *handle, string_t *args[], uint32_t argc);
void reply_free(s_replyObject *reply);

/* NULL type is 0; inapplicable numeric/array accessors return zero/NULL.
 * Data and children are borrowed until the parent reply is freed.
 * Free only the root reply. Never free borrowed data or array elements. */
int mredisReplyType(const s_replyObject *reply);
int64_t mredisReplyInteger(const s_replyObject *reply);
double mredisReplyDouble(const s_replyObject *reply);
const void *mredisReplyData(const s_replyObject *reply, size_t *length);
size_t mredisReplyCount(const s_replyObject *reply);
const s_replyObject *mredisReplyElement(const s_replyObject *reply, size_t index);

/* Thread-owned X subscriber; command control uses mredisCommand[Argv].
 * Drain the event fd, take a frame, and finish it exactly once on that thread.
 * Frame bytes are RESP wire data. Close all clients before Shutdown/dlclose. */
int mredisSubscribexStart(MRedisHandle *store);
NetSubClient *mredisSubscribexClient(void);
void mredisSubscribexClose(void);
void mredisSubscribexShutdown(void);
int netsub_event_fd(NetSubClient *client);
int netsub_active(NetSubClient *client);
void netsub_drain_event(NetSubClient *client);
NetSubFrame *netsub_take(NetSubClient *client);
const void *netsub_frame_data(const NetSubFrame *frame);
size_t netsub_frame_size(const NetSubFrame *frame);
void netsub_finish(NetSubClient *client, NetSubFrame *frame, int sent);

#ifdef __cplusplus
}
#endif
#endif
