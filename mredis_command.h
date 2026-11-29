#ifndef MREDIS_COMMAND_H
#define MREDIS_COMMAND_H
#include "mredis_types.h"
#include "mredis_core.h"
#include <stdarg.h>
/* Binary-safe direct command. argv[0] is the command name. NULL lengths uses
 * strlen. The caller owns the returned reply and must reply_free before close.
 * No socket, RESP framing or implicit DB selection is performed. */
s_replyObject *mredisCommandArgv(MRedisHandle *handle, int argc,
                                 const char *const argv[], const size_t lengths[]);
/* Hiredis-style format: literal spaces separate arguments; substituted spaces
 * do not. %s uses strlen, %b consumes a pointer and size_t, %% is literal %.
 * Numeric printf conversions support flags, width, precision and h/hh/l/ll.
 * No TCP/RESP serialization. Replies retain the native mredis ownership rules. */
s_replyObject *mredisCommand(MRedisHandle *handle, const char *format, ...);
s_replyObject *mredisvCommand(MRedisHandle *handle, const char *format, va_list ap);
/* Local open/create with process-safe creation lock. FILE paths contain another
 * slash after the leading slash; /name means POSIX SHM. Existing stores are never
 * truncated. create_missing=0 is mandatory for an existing reference/code pool. */
MRedisHandle *mredisOpenLocal(const char *path, int create_missing,
                              uint64_t bytes, uint32_t buckets);
/* Length-delimited decimal arguments for sorted set commands. */
int mredis_arg_u64(const string_t *arg, uint64_t *out);
int mredis_arg_i64(const string_t *arg, int64_t *out);
int mredis_arg_limit(string_t *args[], uint32_t argc, int64_t *offset, int64_t *count);
#endif
