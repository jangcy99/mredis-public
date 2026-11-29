#ifndef MREDIS_DIRECT_PUBSUB_H
#define MREDIS_DIRECT_PUBSUB_H
#include "mredis_types.h"
s_replyObject *cmd_publishx_direct(MRedisHandle *, string_t *[], uint32_t);
typedef void (*MRedisDirectPublish)(string_t *[], uint32_t, void *);
/* The existing command store with UID-scoped internal channels relays local cmd_dispatch PUBLISHX publications
 * into each RESP server's existing per-client FIFO/LATEST broker.
 * LATEST keeps one store/UID/channel record; the bus carries coalesced tokens.
 * PUBLISHX/SUBSCRIBEX accept RECORDLEN for exact payload bytes. */
int mredis_direct_bridge_start(MRedisHandle *, MRedisDirectPublish callback, void *context);
/* Filtered relay alone is not a subscriber; register actual channels separately. */
int mredis_direct_bridge_start_filtered(MRedisHandle *, MRedisDirectPublish callback, void *context);
void mredis_direct_bridge_stop(void);
/* Register/unregister on the owning subscriber thread; delta=0 queries all live references. */
int64_t mredis_direct_channel_interest(MRedisHandle *, const char *channel, size_t channel_size, int delta);
int64_t mredis_direct_publish_channel(MRedisHandle *, const char *channel, size_t channel_size, const void *payload, size_t payload_size);
#endif
