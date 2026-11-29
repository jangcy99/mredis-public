#ifndef MREDIS_JOURNAL_VIEW_H
#define MREDIS_JOURNAL_VIEW_H
#include "mredis_core.h"
typedef struct
{
    MRedisHandle h;
    MRedisHandle *source;
    uint64_t *pages;
    size_t count, page_size;
    int faults, stop, failed;
    pthread_t thread;
} JournalView;
int journal_view_probe(MRedisHandle *source);
int journal_view_open(JournalView *v, MRedisHandle *source);
void journal_view_stop(JournalView *v);
void journal_view_close(JournalView *v);
#endif
