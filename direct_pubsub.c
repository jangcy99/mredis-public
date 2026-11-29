#include "direct_pubsub.h"
#include "subscribex_internal.h"
#include "mredis_command.h"
#include "cmd_pubsub.h"
#include "latest_record.h"
#include "pubsub_bus.h"
#include <errno.h>
#include <poll.h>
#include <stdatomic.h>
#include <string.h>
#include <unistd.h>
static pthread_once_t bridge_atexit_once = PTHREAD_ONCE_INIT;
static pthread_mutex_t sender_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_t bridge_thread;
static atomic_int stopping;
static int running, startup, filtered_bridge;
static pthread_mutex_t startup_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t startup_cond = PTHREAD_COND_INITIALIZER;
static MRedisDirectPublish callback;
static void *callback_context;
static void register_bridge_atexit(void)
{
    atexit(mredis_direct_bridge_stop);
}

static void put32(unsigned char *p, uint32_t n)
{
    for (int i = 0; i < 4; i++)
        p[i] = (unsigned char)(n >> (24 - i * 8));
}
static uint32_t get32(const unsigned char *p)
{
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}
static int64_t interest_locked(MRedisHandle *sender, const char *name, size_t size, int delta)
{
    char key[384];
    int prefix = mredis_pubsub_channel(key, sizeof key, "interest");
    if (prefix < 0) return -1;
    memcpy(key + prefix, name, size);
    return pubsub_channel_interest(sender, key, (uint32_t)(prefix + size), delta);
}
int64_t mredis_direct_channel_interest(MRedisHandle *h, const char *name, size_t size, int delta)
{
    if (!name || !size || size > 256 || delta < -1 || delta > 1) return -1;
    pthread_mutex_lock(&sender_lock);
    MRedisHandle *sender = mredis_pubsub_bus(h);
    int64_t result = sender ? interest_locked(sender, name, size, delta) : -1;
    pthread_mutex_unlock(&sender_lock);
    return result;
}
int64_t mredis_direct_filtered_interest(MRedisHandle *h, int delta)
{
    char name[96];
    if (mredis_pubsub_channel(name, sizeof name, "filtered") < 0) return -1;
    pthread_mutex_lock(&sender_lock);
    MRedisHandle *sender = mredis_pubsub_bus(h);
    int64_t result = sender ? pubsub_channel_interest(sender, name, (uint32_t)strlen(name), delta) : -1;
    pthread_mutex_unlock(&sender_lock);
    return result;
}
static int64_t channel_receivers(MRedisHandle *h, const char *name, size_t size, int legacy)
{
    int64_t count = mredis_direct_channel_interest(h, name, size, 0);
    if (count || !legacy) return count;
    /* Existing whole-stream business bridges remain legitimate legacy
     * consumers. Filter-only relays do not count as a subscription. */
    int64_t filtered = mredis_direct_filtered_interest(h, 0);
    pthread_mutex_lock(&sender_lock);
    MRedisHandle *sender = mredis_pubsub_bus(h);
    char channel[96];
    mredis_pubsub_channel(channel, sizeof channel, "publish");
    int64_t live = sender ? pubsub_live_subscribers(sender, channel, (uint32_t)strlen(channel)) : -1;
    pthread_mutex_unlock(&sender_lock);
    if (filtered < 0 || live < 0) return -1;
    return live > filtered ? live - filtered : 0;
}
s_replyObject *cmd_publishx_direct(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    LatestOptions options;
    LatestInfo latest;
    if (latest_options(args, argc, 1, &options)) return reply_error(h, SHM_ERR_INVAL, "PUBLISHX channel [LATEST|FIFO] [RECORDLEN bytes] [KEY key] [PAYLOAD] payload");
    if (latest_write(h, args[1]->ptr, args[1]->len, &options, &latest)) return reply_error(h, SHM_ERR_INVAL, "channel configuration, record length or shared record capacity error");
    int64_t interested = channel_receivers(h, args[1]->ptr, args[1]->len, options.key != NULL);
    if (interested < 0) return reply_error(h, SHM_ERR, "channel interest lookup failed");
    if (!interested) return reply_integer(h, 0);
    string_t empty = {.ptr = "", .len = 0};
    string_t *parts[] = {args[1], options.key ? options.key : &empty, options.payload};
    /* LATEST relays only a stable channel token, never a payload copy. */
    size_t size = latest.latest ? 12 + args[1]->len : 12 + (size_t)parts[0]->len + parts[1]->len + parts[2]->len;
    unsigned char *wire = malloc(size);
    if (!wire) return reply_error(h, SHM_ERR_NOMEM, "direct publication allocation failed");
    size_t offset = 12;
    if (latest.latest)
    {
        put32(wire, UINT32_MAX);
        put32(wire + 4, args[1]->len);
        put32(wire + 8, 1);
        memcpy(wire + 12, args[1]->ptr, args[1]->len);
    }
    else for (int i = 1; i <= 3; i++)
    {
        put32(wire + 4 * (i - 1), parts[i - 1]->len);
        if (parts[i - 1]->len) memcpy(wire + offset, parts[i - 1]->ptr, parts[i - 1]->len);
        offset += parts[i - 1]->len;
    }
    pthread_mutex_lock(&sender_lock);
    MRedisHandle *sender = mredis_pubsub_bus(h);
    s_replyObject *r;
    if (!sender) r = reply_error(h, SHM_ERR, "direct publication bus unavailable");
    else
    {
        char channel[96];
        mredis_pubsub_channel(channel, sizeof channel, "publish");
        string_t cmd = STR_LIT("PUBLISH"), ch = {channel, (uint32_t)strlen(channel)};
        string_t payload = {.ptr = (const char *)wire, .len = (uint32_t)size};
        string_t *publish[] = {&cmd, &ch, &payload};
        r = latest.latest ? pubsub_publish_notice(sender, publish, 3) : cmd_publish(sender, publish, 3);
        s_replyObject *result;
        if (!r) result = reply_error(h, SHM_ERR_NOMEM, "direct publication reply allocation failed");
        else if (r->type == REPLY_INTEGER) result = reply_integer(h, r->integer);
        else
            result = reply_error(h, (int)r->integer, r->ptr ? r->ptr : "direct publication failed");
        reply_free(r);
        r = result;
    }
    pthread_mutex_unlock(&sender_lock);
    free(wire);
    return r;
}
void mredis_direct_deliver(MRedisHandle *h, s_replyObject *r, MRedisDirectPublish receiver, void *context)
{
    if (r->type != REPLY_ARRAY || r->elements != 3 || r->element[2]->type != REPLY_STRING) return;
    s_replyObject *payload = r->element[2];
    if (payload->len < 12) return;
    const unsigned char *wire = payload->ptr;
    if (get32(wire) == UINT32_MAX)
    {
        uint32_t length = get32(wire + 4);
        if (!length || length > 256 || payload->len != 12 + length || get32(wire + 8) != 1) return;
        LatestInfo info;
        unsigned char *key, *value;
        if (latest_read(h, wire + 12, length, &info, &key, &value)) return;
        if (info.generation)
        {
            string_t verb = STR_LIT("PUBLISHX"), name = {(const char *)wire + 12, length};
            string_t k = {(const char *)key, info.key_length}, v = {(const char *)value, info.length};
            string_t *keyed[] = {&verb, &name, &k, &v}, *plain[] = {&verb, &name, &v};
            receiver(info.key_length ? keyed : plain, info.key_length ? 4 : 3, context);
        }
        free(key);
        return;
    }
    uint32_t sizes[3];
    size_t total = 12;
    for (int i = 0; i < 3; i++)
    {
        sizes[i] = get32(wire + 4 * i);
        total += sizes[i];
    }
    if (total != payload->len || !sizes[0] || sizes[0] > 256 || sizes[1] > 256 || sizes[2] > 1024 * 1024) return;
    string_t cmd = STR_LIT("PUBLISHX"), parts[3];
    string_t *args[4] = {&cmd, &parts[0], &parts[1], &parts[2]};
    size_t offset = 12;
    for (int i = 0; i < 3; i++)
    {
        parts[i].ptr = (const char *)wire + offset;
        parts[i].len = sizes[i];
        offset += sizes[i];
    }
    if (sizes[1]) receiver(args, 4, context);
    else
    {
        string_t *channel_args[] = {&cmd, &parts[0], &parts[2]};
        receiver(channel_args, 3, context);
    }
}
static void *bridge(void *unused)
{
    MRedisHandle *h = unused;
    int ready = -1;
    if (h)
    {
        char channel[96];
        mredis_pubsub_channel(channel, sizeof channel, "publish");
        string_t cmd = STR_LIT("SUBSCRIBE"), ch = {channel, (uint32_t)strlen(channel)};
        string_t *args[] = {&cmd, &ch};
        s_replyObject *r = cmd_subscribe(h, args, 2);
        if (r && r->type != REPLY_ERROR) ready = 0;
        reply_free(r);
    }
    int registered = ready == 0 && filtered_bridge && mredis_direct_filtered_interest(h, 1) >= 0;
    if (ready == 0 && filtered_bridge && !registered) ready = -1;
    pthread_mutex_lock(&startup_lock);
    startup = ready == 0 ? 1 : -1;
    pthread_cond_signal(&startup_cond);
    pthread_mutex_unlock(&startup_lock);
    while (ready == 0 && !atomic_load(&stopping))
    {
        struct pollfd wait = {pubsub_listener_fd(), POLLIN, 0};
        if (poll(&wait, 1, 100) <= 0) continue;
        for (unsigned n = 0; n < 256 && !atomic_load(&stopping); n++)
        {
            s_replyObject *r = pubsub_handle_event(h, wait.fd);
            if (!r) break;
            int done = r->type == REPLY_NIL || r->type == REPLY_ERROR;
            if (!done) mredis_direct_deliver(h, r, callback, callback_context);
            reply_free(r);
            if (done) break;
        }
    }
    if (registered) mredis_direct_filtered_interest(h, -1);
    pubsub_stop_listener();
    return NULL;
}
static int bridge_start(MRedisHandle *h, MRedisDirectPublish fn, void *context, int filtered)
{
    if (running || !fn) return -1;
    MRedisHandle *store = mredis_pubsub_bus(h);
    if (!store) return -1;
    filtered_bridge = filtered;
    callback = fn;
    callback_context = context;
    atomic_store(&stopping, 0);
    startup = 0;
    pthread_mutex_lock(&startup_lock);
    int rc = pthread_create(&bridge_thread, NULL, bridge, store);
    if (!rc) while (!startup)
            pthread_cond_wait(&startup_cond, &startup_lock);
    pthread_mutex_unlock(&startup_lock);
    if (rc) return -1;
    if (startup < 0)
    {
        pthread_join(bridge_thread, NULL);
        return -1;
    }
    running = 1;
    pthread_once(&bridge_atexit_once, register_bridge_atexit);
    return 0;
}
int mredis_direct_bridge_start(MRedisHandle *h, MRedisDirectPublish fn, void *context)
{
    return bridge_start(h, fn, context, 0);
}
int mredis_direct_bridge_start_filtered(MRedisHandle *h, MRedisDirectPublish fn, void *context)
{
    return bridge_start(h, fn, context, 1);
}
void mredis_direct_bridge_stop(void)
{
    if (!running) return;
    atomic_store(&stopping, 1);
    pthread_join(bridge_thread, NULL);
    running = 0;
}

/* Optional dynamic-adapter API: returns bridge count, or -1 on failure.
 * NULL reply handle is supported by the standalone reply allocator. */
int64_t mredis_direct_publish_channel(MRedisHandle *h, const char *channel_name, size_t channel_size, const void *payload, size_t payload_size)
{
    if (!channel_name || (!payload && payload_size) || !channel_size || channel_size > 256 || payload_size > 1024 * 1024) return -1;
    string_t cmd = STR_LIT("PUBLISHX");
    string_t ch = {.ptr = channel_name, .len = (uint32_t)channel_size};
    string_t data = {.ptr = payload ? payload : "", .len = (uint32_t)payload_size};
    string_t *args[] = {&cmd, &ch, &data};
    s_replyObject *reply = cmd_publishx_direct(h, args, 3);
    int64_t result = reply && reply->type == REPLY_INTEGER ? reply->integer : -1;
    reply_free(reply);
    return result;
}
