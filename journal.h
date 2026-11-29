#ifndef MREDIS_JOURNAL_H
#define MREDIS_JOURNAL_H
#include <sys/types.h>
#include "mredis_types.h"

/* A kernel open-file-description lock is released on process exit. */
typedef struct JournalGuard
{
    int fd, write;
    dev_t dev;
    ino_t ino;
    struct JournalGuard *previous;
} JournalGuard;
#define JOURNAL_GUARD(name) JournalGuard name __attribute__((cleanup(journal_leave))) = {.fd = -1}
void journal_leave(JournalGuard *g);
int journal_enter_fd(int fd, JournalGuard *g, int write);
int journal_enter(MRedisHandle *h, JournalGuard *g, int write);
int journal_protected(const string_t *cmd);
typedef s_replyObject *(*JournalCommand)(MRedisHandle *, string_t **, uint32_t);
s_replyObject *journal_dispatch(MRedisHandle *h, string_t **args, uint32_t argc, JournalCommand run);
#endif
