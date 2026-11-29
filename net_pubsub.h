#ifndef MREDIS_NET_PUBSUB_H
#define MREDIS_NET_PUBSUB_H

/* Bounded, ephemeral thread-owned Pub/Sub for direct dispatch and RESP.
 * Internal LATEST entries use type 14; public reply ABI is unchanged.
 * One owner thread per client. Broker calls are thread-safe; no socket I/O
 * occurs while holding broker locks. Queue state has a per-client mutex;
 * subscription indexes have channel-shard mutexes. Shared-record reads and
 * snapshot allocation/serialization execute outside all broker locks.
 * Local and RESP publishers share the
 * existing store/UID direct bridge bus. This broker only performs local fanout; see usage. */
#include "mredis_types.h"

typedef struct NetSubClient NetSubClient;
typedef struct NetSubFrame NetSubFrame;
/* Optional live-channel registration; owner thread calls +1/-1. */
void netsub_set_interest(int64_t (*hook)(MRedisHandle *, const char *, size_t, int));

NetSubClient *netsub_open(void);
int netsub_bind(NetSubClient *, MRedisHandle *store);
void netsub_close(NetSubClient *client);
int netsub_event_fd(NetSubClient *client);
int netsub_active(NetSubClient *client);
void netsub_drain_event(NetSubClient *client);

/* Returns NULL for an unrecognized command and sets *handled=0.
 * Recognized commands return a normal RESP reply, not a Redis subscribed-mode
 * acknowledgement. SUBSCRIBEX shares the store/UID channel namespace. */
s_replyObject *netsub_command(MRedisHandle *h, NetSubClient *client, string_t **args,
                              uint32_t argc, int *handled);

/* The single owner may have at most one in-flight frame. Its entire size stays
 * charged until finish; it is immutable even if a newer snapshot arrives.
 * Shared LATEST pending nodes contain channel references, not payload copies.
 * take() materializes the current shared record into an immutable wire frame. */
NetSubFrame *netsub_take(NetSubClient *client);
const void *netsub_frame_data(const NetSubFrame *frame);
size_t netsub_frame_size(const NetSubFrame *frame);
void netsub_finish(NetSubClient *client, NetSubFrame *frame, int sent);

#endif
