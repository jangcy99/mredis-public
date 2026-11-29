#ifndef MREDIS_SUBSCRIBEX_INTERNAL_H
#define MREDIS_SUBSCRIBEX_INTERNAL_H
#include "direct_pubsub.h"
/* Shared relay decoder and filtered-relay accounting. Not application APIs. */
void mredis_direct_deliver(MRedisHandle *, s_replyObject *, MRedisDirectPublish, void *);
int64_t mredis_direct_filtered_interest(MRedisHandle *, int delta);
s_replyObject *cmd_subscribex(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_unsubscribex(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_pubsubx(MRedisHandle *, string_t *[], uint32_t);
#endif
