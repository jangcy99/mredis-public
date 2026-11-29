#include "pubsub_bus.h"
#include <errno.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct Bus
{
    struct Bus *next;
    dev_t device;
    ino_t inode;
    uid_t uid;
    MRedisHandle *handle;
} Bus;
static pthread_mutex_t bus_lock = PTHREAD_MUTEX_INITIALIZER;
static Bus *buses;
static int cleanup_registered;

MRedisHandle *mredis_pubsub_bus(MRedisHandle *store)
{
    struct stat identity;
    if (!store || !store->name || !store->name[0])
    {
        errno = EINVAL;
        return NULL;
    }
    if (fstat(store->fd, &identity)) return NULL;
    uid_t uid = getuid();
    pthread_mutex_lock(&bus_lock);
    for (Bus *bus = buses; bus; bus = bus->next)
        if (bus->device == identity.st_dev && bus->inode == identity.st_ino && bus->uid == uid)
        {
            MRedisHandle *result = bus->handle;
            pthread_mutex_unlock(&bus_lock);
            return result;
        }
    MRedisHandle *handle = mredis_open(store->name, store->backend);
    struct stat reopened;
    if (!handle || fstat(handle->fd, &reopened) || identity.st_dev != reopened.st_dev || identity.st_ino != reopened.st_ino)
    {
        if (handle) mredis_close(handle);
        pthread_mutex_unlock(&bus_lock);
        errno = ESTALE;
        return NULL;
    }
    Bus *bus = calloc(1, sizeof(*bus));
    if (!bus)
    {
        mredis_close(handle);
        pthread_mutex_unlock(&bus_lock);
        return NULL;
    }
    bus->device = identity.st_dev;
    bus->inode = identity.st_ino;
    bus->uid = uid;
    bus->handle = handle;
    if (!cleanup_registered)
    {
        atexit(mredis_pubsub_bus_shutdown);
        cleanup_registered = 1;
    }
    bus->next = buses;
    buses = bus;
    pthread_mutex_unlock(&bus_lock);
    return handle;
}

int mredis_pubsub_channel(char *out, size_t size, const char *purpose)
{
    int length = snprintf(out, size, MREDIS_PUBSUB_INTERNAL_PREFIX "%s_v2_uid_%lu__", purpose, (unsigned long)getuid());
    return length < 0 || (size_t)length >= size ? -1 : length;
}

void mredis_pubsub_bus_shutdown(void)
{
    pthread_mutex_lock(&bus_lock);
    while (buses)
    {
        Bus *bus = buses;
        buses = bus->next;
        mredis_close(bus->handle);
        free(bus);
    }
    pthread_mutex_unlock(&bus_lock);
}

int mredis_pubsub_internal_key(uint32_t type, const void *key, uint32_t length)
{
    static const char prefix[] = MREDIS_PUBSUB_INTERNAL_PREFIX;
    return type == ENTRY_PUBSUBX_RECORD || (type == ENTRY_PUBSUB && length >= sizeof prefix - 1 && !memcmp(key, prefix, sizeof prefix - 1));
}
