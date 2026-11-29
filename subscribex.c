#include "subscribex.h"
#include "subscribex_internal.h"
#include "cmd_pubsub.h"
#include "pubsub_bus.h"
#include <poll.h>
#include <stdatomic.h>

typedef struct Relay
{
    struct Relay *next;
    MRedisHandle *store;
    pthread_t thread;
    atomic_int stop;
    int ready;
    int joined;
    uint32_t refs;
} Relay;
static Relay *relays;
static pthread_key_t client_key;
static pthread_once_t key_once = PTHREAD_ONCE_INIT;
static pthread_once_t atexit_once = PTHREAD_ONCE_INIT;
void mredisSubscribexShutdown(void);
static void register_shutdown(void)
{
    atexit(mredisSubscribexShutdown);
}
static int key_error;
static pthread_mutex_t relay_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t relay_ready = PTHREAD_COND_INITIALIZER;
static void close_client(void *client)
{
    netsub_close(client);
}
static void make_key(void)
{
    key_error = pthread_key_create(&client_key, close_client);
    netsub_set_interest(mredis_direct_channel_interest);
}
static void fanout(string_t *args[], uint32_t argc, void *store)
{
    int handled;
    s_replyObject *reply = netsub_command(store, NULL, args, argc, &handled);
    reply_free(reply);
}
static void *relay(void *context)
{
    Relay *state = context;
    MRedisHandle *h = state->store;
    char name[96];
    mredis_pubsub_channel(name, sizeof name, "publish");
    string_t verb = STR_LIT("SUBSCRIBE"), channel = {name, (uint32_t)strlen(name)};
    string_t *args[] = {&verb, &channel};
    s_replyObject *reply = cmd_subscribe(h, args, 2);
    int ready = reply && reply->type != REPLY_ERROR;
    reply_free(reply);
    int registered = ready && mredis_direct_filtered_interest(h, 1) >= 0;
    ready = ready && registered;
    pthread_mutex_lock(&relay_lock);
    state->ready = ready ? 1 : -1;
    pthread_cond_broadcast(&relay_ready);
    pthread_mutex_unlock(&relay_lock);
    while (ready && !atomic_load(&state->stop))
    {
        struct pollfd event = {pubsub_listener_fd(), POLLIN, 0};
        if (poll(&event, 1, 100) <= 0) continue;
        for (unsigned i = 0; i < 256 && !atomic_load(&state->stop); i++)
        {
            reply = pubsub_handle_event(h, event.fd);
            if (!reply) break;
            int done = reply->type == REPLY_NIL || reply->type == REPLY_ERROR;
            if (!done) mredis_direct_deliver(h, reply, fanout, h);
            reply_free(reply);
            if (done) break;
        }
    }
    if (registered) mredis_direct_filtered_interest(h, -1);
    pubsub_stop_listener();
    return NULL;
}
int mredisSubscribexStart(MRedisHandle *store)
{
    pthread_once(&key_once, make_key);
    if (key_error) return -1;
    MRedisHandle *h = mredis_pubsub_bus(store);
    if (!h) return -1;
    pthread_mutex_lock(&relay_lock);
    for (Relay *state = relays; state; state = state->next) if (state->store == h)
    {
        state->refs++;
        while (!state->ready) pthread_cond_wait(&relay_ready, &relay_lock);
        int result = (state->ready > 0 && !state->joined && !atomic_load(&state->stop)) ? 0 : -1;
        if (--state->refs == 0) free(state);
        pthread_mutex_unlock(&relay_lock);
        return result;
    }
    Relay *state = calloc(1, sizeof(*state));
    if (!state)
    {
        pthread_mutex_unlock(&relay_lock);
        return -1;
    }
    state->store = h;
    state->refs = 2; /* 1: relays 목록 소유, 1: 현재 시작 호출자 소유 */
    atomic_init(&state->stop, 0);
    state->next = relays;
    relays = state;
    int rc = pthread_create(&state->thread, NULL, relay, state);
    if (rc)
    {
        state->ready = -1;
        state->joined = 1;
        pthread_cond_broadcast(&relay_ready);
    }
    else
    {
        while (!state->ready) pthread_cond_wait(&relay_ready, &relay_lock);
    }
    if (!rc && state->ready < 0)
    {
        if (!state->joined)
        {
            state->joined = 1;
            pthread_join(state->thread, NULL);
        }
        rc = -1;
    }
    if (!rc && (state->joined || atomic_load(&state->stop))) rc = -1;
    if (rc)
    {
        state->ready = -1;
        for (Relay **pp = &relays; *pp; pp = &(*pp)->next)
        {
            if (*pp == state)
            {
                *pp = state->next;
                state->refs--;
                break;
            }
        }
    }
    else pthread_once(&atexit_once, register_shutdown);
    if (--state->refs == 0) free(state);
    pthread_mutex_unlock(&relay_lock);
    return rc ? -1 : 0;
}
void mredisSubscribexShutdown(void)
{
    mredis_direct_bridge_stop();
    pthread_mutex_lock(&relay_lock);
    while (relays)
    {
        Relay *state = relays;
        relays = state->next;
        while (!state->ready) pthread_cond_wait(&relay_ready, &relay_lock);
        if (state->ready > 0 && !state->joined)
        {
            state->joined = 1;
            atomic_store(&state->stop, 1);
            pthread_join(state->thread, NULL);
        }
        if (--state->refs == 0) free(state);
    }
    pthread_mutex_unlock(&relay_lock);
    /* All owner clients and legacy bridges must have stopped first. */
    mredis_pubsub_bus_shutdown();
}
NetSubClient *mredisSubscribexClient(void)
{
    pthread_once(&key_once, make_key);
    if (key_error) return NULL;
    NetSubClient *client = pthread_getspecific(client_key);
    if (!client)
    {
        client = netsub_open();
        if (client && pthread_setspecific(client_key, client))
        {
            netsub_close(client);
            client = NULL;
        }
    }
    return client;
}
void mredisSubscribexClose(void)
{
    pthread_once(&key_once, make_key);
    if (key_error) return;
    NetSubClient *client = pthread_getspecific(client_key);
    pthread_setspecific(client_key, NULL);
    netsub_close(client);
}
static s_replyObject *subscriber_command(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    if (mredisSubscribexStart(h)) return reply_error(h, SHM_ERR, "existing store Pub/Sub relay unavailable");
    NetSubClient *client = mredisSubscribexClient();
    MRedisHandle *store = mredis_pubsub_bus(h);
    if (!client || netsub_bind(client, store)) return reply_error(h, SHM_ERR, "close subscriber before switching stores");
    int handled;
    return netsub_command(h, client, args, argc, &handled);
}
s_replyObject *cmd_subscribex(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return subscriber_command(h, args, argc);
}
s_replyObject *cmd_unsubscribex(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return subscriber_command(h, args, argc);
}
s_replyObject *cmd_pubsubx(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return subscriber_command(h, args, argc);
}
