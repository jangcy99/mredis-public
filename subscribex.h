#ifndef MREDIS_SUBSCRIBEX_H
#define MREDIS_SUBSCRIBEX_H
#include "net_pubsub.h"
/* One bounded subscriber per calling thread, shared by that thread's handles.
 * SUBSCRIBEX/UNSUBSCRIBEX/PUBSUBX use cmd_dispatch or mredisCommand[Argv].
 * poll the client's event fd, drain wakeups, take immutable wire frames, then
 * finish each frame exactly once. The owner thread must close before exit or
 * use the automatic pthread destructor. Never share a client across threads. */
NetSubClient *mredisSubscribexClient(void);
void mredisSubscribexClose(void);
/* Process relay starts lazily; explicit startup reports failure before READY.
 * Shutdown only after all owner threads/clients have closed and joined.
 * Call Shutdown before dlclose; it also stops the legacy direct bridge and releases retained store mappings. */
int mredisSubscribexStart(MRedisHandle *store);
void mredisSubscribexShutdown(void);
#endif
