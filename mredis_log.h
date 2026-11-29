#ifndef MREDIS_LOG_H
#define MREDIS_LOG_H
#include "mredis_types.h"

void mredis_log_write(const char *level, const char *format, ...)
    __attribute__((format(printf, 2, 3)));
uint64_t mredis_slowlog_start(void);
void mredis_slowlog_finish(uint64_t started, string_t *args[], uint32_t argc,
                           const s_replyObject *result);
#endif
