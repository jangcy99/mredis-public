#ifndef MREDIS_PUBSUB_BUS_H
#define MREDIS_PUBSUB_BUS_H
#include "mredis_core.h"
#define MREDIS_PUBSUB_INTERNAL_PREFIX "__mredis_x_"
int mredis_pubsub_internal_key(uint32_t type, const void *key, uint32_t length);
/* Retain an existing command store mapping. Never create SHM/FILE.
 * Same device/inode and UID share a context. Shutdown after clients/bridges. */
MRedisHandle *mredis_pubsub_bus(MRedisHandle *store);
int mredis_pubsub_channel(char *out, size_t size, const char *purpose);
void mredis_pubsub_bus_shutdown(void);
#endif
