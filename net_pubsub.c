#include "net_pubsub.h"
#include "latest_record.h"
#include "pubsub_bus.h"
#include <errno.h>
#include <limits.h>
#include <stdatomic.h>
#include <strings.h>
#include <sys/eventfd.h>
#include <unistd.h>

/* Hard process bounds. Pending bytes are wire bytes; node/subscription metadata
 * is separately bounded by message/subscription/client counts. */
#define NS_CLIENTS 1024u
#define NS_SUBS 1024u
#define NS_NAME 256u
#define NS_PAYLOAD (1u << 20)
#define NS_MAX_BYTES (16u << 20)
#define NS_MAX_MESSAGES 65536u
#define NS_TOTAL_BYTES (256u << 20)
#define NS_CHANNEL_BUCKETS 1024u
#define NS_KEY_BUCKETS 256u

typedef struct Sub Sub;
typedef struct Node Node;
struct NetSubFrame
{
    MRedisHandle *store;
    atomic_uint refs;
    size_t size;
    uint32_t clen, klen;
    uint64_t hash, generation;
    int latest_ref;
    /* channel, key, then serialized RESP frame */
    unsigned char data[];
};
struct Node
{
    Node *prev, *next, *hash_next;
    NetSubFrame *frame;
    int latest;
};
struct Sub
{
    Sub *channel_next, *client_next;
    NetSubClient *client;
    uint32_t len;
    int latest;
    uint64_t seen_generation, delivered_generation;
    char channel[];
};
struct NetSubClient
{
    NetSubClient *next;
    pthread_mutex_t lock;
    MRedisHandle *store;
    uint64_t id;
    int event_fd, drop_oldest;
    size_t limit_bytes, limit_messages, bytes, messages;
    size_t inflight_bytes, subscriptions;
    Node *head, *tail, *keys[NS_KEY_BUCKETS];
    Sub *subs;
    uint64_t delivered, dropped, coalesced;
};
/* Lock order: channel shard -> client, or registry -> client. Never acquire
 * a channel/registry lock while holding a client lock. Snapshot allocation,
 * shared-store access and RESP serialization run without any broker lock. */
static pthread_mutex_t registry_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t channel_locks[NS_CHANNEL_BUCKETS];
static pthread_once_t channel_once = PTHREAD_ONCE_INIT;
static int channel_error;
static void init_channels(void)
{
    for (size_t i = 0; i < NS_CHANNEL_BUCKETS; i++)
    {
        channel_error = pthread_mutex_init(&channel_locks[i], NULL);
        if (channel_error) return;
    }
}
static NetSubClient *clients;
static Sub *channels[NS_CHANNEL_BUCKETS];
static size_t client_count, reserved_bytes;
static atomic_size_t total_bytes;
static uint64_t next_id = 1;
static atomic_uint_fast64_t sequence;
typedef int64_t (*InterestHook)(MRedisHandle *, const char *, size_t, int);
static _Atomic(InterestHook) interest_callback;
static NetSubFrame *snapshot_latest(const NetSubFrame *, LatestInfo *);
static int notify_latest(MRedisHandle *, NetSubClient *, const void *, uint32_t, const LatestInfo *);

static uint64_t hash_bytes(uint64_t hash, const void *data, size_t len)
{
    const unsigned char *p = data;
    while (len--)
    {
        hash ^= *p++;
        hash *= UINT64_C(1099511628211);
    }
    return hash;
}
static size_t channel_bucket(const void *p, size_t n)
{
    return hash_bytes(UINT64_C(14695981039346656037), p, n) % NS_CHANNEL_BUCKETS;
}
static int word(const string_t *arg, const char *s)
{
    return arg && arg->len == strlen(s) && !strncasecmp(arg->ptr, s, arg->len);
}
static int number(const string_t *s, size_t max, size_t *out)
{
    size_t n = 0;
    if (!s || !s->len) return 0;
    for (uint32_t i = 0; i < s->len; ++i)
    {
        unsigned char c = (unsigned char)s->ptr[i];
        if (c < '0' || c > '9' || n > (max - (c - '0')) / 10) return 0;
        n = n * 10 + c - '0';
        if (n > max) return 0;
    }
    *out = n;
    return 1;
}
static void unref(NetSubFrame *f)
{
    if (atomic_fetch_sub(&f->refs, 1) == 1) free(f);
}
static int same_key(const NetSubFrame *a, const NetSubFrame *b)
{
    return a->hash == b->hash && a->clen == b->clen && a->klen == b->klen &&
           !memcmp(a->data, b->data, a->clen + a->klen);
}
static void wake_client(NetSubClient *c)
{
    uint64_t one = 1;
    /* EAGAIN means a wakeup is already pending. */
    ssize_t n;
    do
    {
        n = write(c->event_fd, &one, sizeof(one));
    } while (n < 0 && errno == EINTR);
}
static void unlink_node(NetSubClient *c, Node *n)
{
    if (n->prev) n->prev->next = n->next;
    else
        c->head = n->next;
    if (n->next) n->next->prev = n->prev;
    else
        c->tail = n->prev;
    if (n->latest)
    {
        Node **p = &c->keys[n->frame->hash % NS_KEY_BUCKETS];
        while (*p != n)
            p = &(*p)->hash_next;
        *p = n->hash_next;
    }
}
static void drop_node(NetSubClient *c, Node *n)
{
    unlink_node(c, n);
    c->bytes -= n->frame->size;
    atomic_fetch_sub_explicit(&total_bytes, n->frame->size, memory_order_relaxed);
    --c->messages;
    ++c->dropped;
    unref(n->frame);
    free(n);
}
static int enqueue(NetSubClient *c, NetSubFrame *f, int latest)
{
    Node *old = NULL;
    if (f->latest_ref) for (Node *n = c->head, *next; n; n = next)
    {
        next = n->next;
        if (!n->frame->latest_ref && n->frame->clen == f->clen && !memcmp(n->frame->data, f->data, f->clen)) drop_node(c, n);
    }
    if (latest)
    {
        for (Node *n = c->keys[f->hash % NS_KEY_BUCKETS]; n; n = n->hash_next)
            if (same_key(n->frame, f))
            {
                old = n;
                break;
            }
    }
    size_t old_size = old ? old->frame->size : 0;
    /* Impossible to fit even after evicting pending data; do not empty queue. */
    if (f->size > c->limit_bytes - c->inflight_bytes ||
        (c->inflight_bytes && c->limit_messages == 1))
    {
        if (old) drop_node(c, old); /* never send an obsolete pending snapshot */
        ++c->dropped;
        return 0;
    }
    if (!c->drop_oldest &&
        (c->bytes - old_size + f->size > c->limit_bytes ||
         c->messages + (old ? 0 : 1) > c->limit_messages))
    {
        if (old) drop_node(c, old);
        ++c->dropped;
        return 0;
    }
    /* Each connection reserves its limit at open/configuration time. A slow
     * reader cannot consume the capacity reserved for another connection. */
    Node *n = old ? old : calloc(1, sizeof(*n));
    if (!n)
    {
        ++c->dropped;
        return 0;
    }
    if (old)
    {
        unlink_node(c, old);
        c->bytes -= old_size;
        atomic_fetch_sub_explicit(&total_bytes, old_size, memory_order_relaxed);
        --c->messages;
        unref(old->frame);
        ++c->coalesced;
    }
    while (c->head && (c->bytes + f->size > c->limit_bytes ||
                       c->messages + 1 > c->limit_messages))
        drop_node(c, c->head);
    n->frame = f;
    atomic_fetch_add(&f->refs, 1);
    n->latest = latest;
    n->prev = c->tail;
    n->next = NULL;
    if (c->tail) c->tail->next = n;
    else
        c->head = n;
    c->tail = n;
    if (latest)
    {
        size_t b = f->hash % NS_KEY_BUCKETS;
        n->hash_next = c->keys[b];
        c->keys[b] = n;
    }
    c->bytes += f->size;
    atomic_fetch_add_explicit(&total_bytes, f->size, memory_order_relaxed);
    ++c->messages;
    if (c->head == n && !c->inflight_bytes) wake_client(c);
    return 1;
}
static size_t digits(uint64_t value)
{
    size_t count = 1;
    while (value >= 10)
    {
        value /= 10;
        count++;
    }
    return count;
}
static int notify_latest(MRedisHandle *store, NetSubClient *target, const void *channel, uint32_t length, const LatestInfo *info)
{
    if (!info->generation) return 0;
    pthread_once(&channel_once, init_channels);
    if (channel_error) return 0;
    NetSubFrame *frame = calloc(1, sizeof(*frame) + length);
    if (!frame) return 0;
    atomic_init(&frame->refs, 1);
    frame->latest_ref = 1;
    frame->generation = info->generation;
    frame->store = store;
    frame->clen = length;
    memcpy(frame->data, channel, length);
    frame->hash = hash_bytes(UINT64_C(14695981039346656037), channel, length);
    frame->size = 4 + 14 + length + digits(length) + 5 + info->length + digits(info->length) + 5 + digits(info->generation) + 3;
    if (info->key_length) frame->size += info->key_length + digits(info->key_length) + 5;
    int accepted = 0;
    size_t bucket = channel_bucket(channel, length);
    pthread_mutex_lock(&channel_locks[bucket]);
    for (Sub *sub = channels[bucket]; sub; sub = sub->channel_next)
    {
        NetSubClient *c = sub->client;
        if ((target && target != c) || sub->len != length || memcmp(sub->channel, channel, length)) continue;
        pthread_mutex_lock(&c->lock);
        if (c->store == store && info->generation > sub->seen_generation && info->generation > sub->delivered_generation && enqueue(c, frame, 1))
        {
            sub->seen_generation = info->generation;
            accepted++;
        }
        pthread_mutex_unlock(&c->lock);
    }
    pthread_mutex_unlock(&channel_locks[bucket]);
    unref(frame);
    return accepted;
}

NetSubClient *netsub_open(void)
{
    pthread_once(&channel_once, init_channels);
    if (channel_error) return NULL;
    NetSubClient *c = calloc(1, sizeof(*c));
    if (!c) return NULL;
    if (pthread_mutex_init(&c->lock, NULL))
    {
        free(c);
        return NULL;
    }
    c->event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (c->event_fd < 0)
    {
        pthread_mutex_destroy(&c->lock);
        free(c);
        return NULL;
    }
    c->limit_bytes = 1u << 20;
    c->limit_messages = 1024;
    c->drop_oldest = 1;
    pthread_mutex_lock(&registry_lock);
    if (client_count == NS_CLIENTS || next_id > INT64_MAX ||
        reserved_bytes + c->limit_bytes > NS_TOTAL_BYTES)
    {
        pthread_mutex_unlock(&registry_lock);
        close(c->event_fd);
        pthread_mutex_destroy(&c->lock);
        free(c);
        return NULL;
    }
    c->id = next_id++;
    reserved_bytes += c->limit_bytes;
    c->next = clients;
    clients = c;
    ++client_count;
    pthread_mutex_unlock(&registry_lock);
    return c;
}
int netsub_bind(NetSubClient *c, MRedisHandle *store)
{
    if (!c || !store) return -1;
    pthread_mutex_lock(&c->lock);
    int busy = c->store != store && (c->subscriptions || c->messages || c->inflight_bytes);
    if (!busy) c->store = store;
    pthread_mutex_unlock(&c->lock);
    return busy ? -1 : 0;
}
static void remove_sub(NetSubClient *c, Sub *s)
{
    Sub **p = &channels[channel_bucket(s->channel, s->len)];
    while (*p != s)
        p = &(*p)->channel_next;
    *p = s->channel_next;
    p = &c->subs;
    while (*p != s)
        p = &(*p)->client_next;
    *p = s->client_next;
    for (Node *n = c->head, *next; n; n = next)
    {
        next = n->next;
        if (n->frame->clen == s->len && !memcmp(n->frame->data, s->channel, s->len)) drop_node(c, n);
    }
    --c->subscriptions;
    free(s);
}
/* Only the owner changes its subscription list. Publishers pin Sub/client
 * lifetime with the channel shard until their client operation completes. */
static int detach_subscription(NetSubClient *c, const string_t *channel)
{
    pthread_mutex_lock(&c->lock);
    Sub *s = c->subs;
    while (s && channel && (s->len != channel->len || memcmp(s->channel, channel->ptr, s->len))) s = s->client_next;
    if (!s)
    {
        pthread_mutex_unlock(&c->lock);
        return 0;
    }
    char name[NS_NAME];
    uint32_t size = s->len;
    memcpy(name, s->channel, size);
    MRedisHandle *store = c->store;
    pthread_mutex_unlock(&c->lock);
    size_t bucket = channel_bucket(name, size);
    pthread_mutex_lock(&channel_locks[bucket]);
    pthread_mutex_lock(&c->lock);
    remove_sub(c, s);
    pthread_mutex_unlock(&c->lock);
    pthread_mutex_unlock(&channel_locks[bucket]);
    InterestHook hook = atomic_load(&interest_callback);
    if (hook) hook(store, name, size, -1);
    return 1;
}
void netsub_close(NetSubClient *c)
{
    if (!c) return;
    while (detach_subscription(c, NULL)) {}
    pthread_mutex_lock(&registry_lock);
    NetSubClient **p = &clients;
    while (*p != c) p = &(*p)->next;
    *p = c->next;
    --client_count;
    reserved_bytes -= c->limit_bytes;
    pthread_mutex_unlock(&registry_lock);
    /* Removal waited for registry readers to pin this client's lock. */
    pthread_mutex_lock(&c->lock);
    while (c->head) drop_node(c, c->head);
    pthread_mutex_unlock(&c->lock);
    close(c->event_fd);
    pthread_mutex_destroy(&c->lock);
    free(c);
}
int netsub_event_fd(NetSubClient *c)
{
    return c->event_fd;
}
int netsub_active(NetSubClient *c)
{
    pthread_mutex_lock(&c->lock);
    int result = c->subscriptions != 0;
    pthread_mutex_unlock(&c->lock);
    return result;
}
void netsub_drain_event(NetSubClient *c)
{
    uint64_t value;
    while (read(c->event_fd, &value, sizeof(value)) < 0 && errno == EINTR)
    {
    }
}
NetSubFrame *netsub_take(NetSubClient *c)
{
    pthread_mutex_lock(&c->lock);
    Node *n = c->inflight_bytes ? NULL : c->head;
    if (!n)
    {
        pthread_mutex_unlock(&c->lock);
        return NULL;
    }
    unlink_node(c, n);
    NetSubFrame *f = n->frame;
    free(n);
    /* Reserve the detached reference while producers continue to enqueue.
     * Only this client's owner can take/finish/change limits/unsubscribe. */
    c->inflight_bytes = f->size;
    pthread_mutex_unlock(&c->lock);
    if (!f->latest_ref) return f;
    LatestInfo info;
    NetSubFrame *snapshot = snapshot_latest(f, &info);
    pthread_mutex_lock(&c->lock);
    if (snapshot && snapshot->size <= c->limit_bytes && c->drop_oldest)
        while (c->head && c->bytes - f->size + snapshot->size > c->limit_bytes) drop_node(c, c->head);
    if (!snapshot || snapshot->size > c->limit_bytes || c->bytes - f->size + snapshot->size > c->limit_bytes)
    {
        c->bytes -= f->size;
        atomic_fetch_sub_explicit(&total_bytes, f->size, memory_order_relaxed);
        c->messages--;
        c->dropped++;
        c->inflight_bytes = 0;
        if (snapshot) unref(snapshot);
        snapshot = NULL;
        if (c->head) wake_client(c);
    }
    else
    {
        c->bytes = c->bytes - f->size + snapshot->size;
        if (snapshot->size >= f->size) atomic_fetch_add_explicit(&total_bytes, snapshot->size - f->size, memory_order_relaxed);
        else atomic_fetch_sub_explicit(&total_bytes, f->size - snapshot->size, memory_order_relaxed);
        for (Sub *sub = c->subs; sub; sub = sub->client_next)
            if (sub->len == f->clen && !memcmp(sub->channel, f->data, f->clen)) sub->delivered_generation = info.generation;
        /* Producers may have queued notices while this snapshot was built.
         * Its generation already covers older notices for this channel. */
        for (Node *pending = c->head, *next; pending; pending = next)
        {
            next = pending->next;
            NetSubFrame *notice = pending->frame;
            if (!notice->latest_ref || notice->generation > info.generation || notice->clen != f->clen || memcmp(notice->data, f->data, f->clen)) continue;
            unlink_node(c, pending);
            c->bytes -= notice->size;
            atomic_fetch_sub_explicit(&total_bytes, notice->size, memory_order_relaxed);
            c->messages--;
            c->coalesced++;
            unref(notice);
            free(pending);
        }
        c->inflight_bytes = snapshot->size;
    }
    pthread_mutex_unlock(&c->lock);
    unref(f);
    return snapshot;
}
const void *netsub_frame_data(const NetSubFrame *f)
{
    return f->data + f->clen + f->klen;
}
size_t netsub_frame_size(const NetSubFrame *f)
{
    return f->size;
}
void netsub_finish(NetSubClient *c, NetSubFrame *f, int sent)
{
    if (!f) return;
    pthread_mutex_lock(&c->lock);
    c->bytes -= f->size;
    atomic_fetch_sub_explicit(&total_bytes, f->size, memory_order_relaxed);
    c->inflight_bytes = 0;
    --c->messages;
    if (sent) ++c->delivered;
    else
        ++c->dropped;
    if (c->head) wake_client(c);
    pthread_mutex_unlock(&c->lock);
    unref(f);
}

static s_replyObject *err(MRedisHandle *h, const char *s)
{
    return reply_error(h, SHM_ERR_INVAL, s);
}

void netsub_set_interest(int64_t (*hook)(MRedisHandle *, const char *, size_t, int))
{
    atomic_store(&interest_callback, hook);
}
static s_replyObject *subscribe(MRedisHandle *h, NetSubClient *c, string_t **a, uint32_t argc)
{
    LatestOptions options;
    LatestInfo shared;
    InterestHook interest_hook = atomic_load(&interest_callback);
    if (latest_options(a, argc, 0, &options)) return err(h, "usage: SUBSCRIBEX channel [LATEST|FIFO] [RECORDLEN bytes]");
    if (interest_hook && latest_config(c->store, a[1]->ptr, a[1]->len, &options, &shared)) return err(h, "channel configuration, record length or shared record capacity error");
    int latest = options.latest || (interest_hook && shared.latest);
    pthread_mutex_lock(&c->lock);
    for (Sub *s = c->subs; s; s = s->client_next)
    {
        if (s->len == a[1]->len && !memcmp(s->channel, a[1]->ptr, s->len))
        {
            int same = s->latest == latest || (interest_hook && shared.latest);
            if (same && latest) s->latest = 1;
            pthread_mutex_unlock(&c->lock);
            if (same && interest_hook && shared.latest) notify_latest(c->store, c, a[1]->ptr, a[1]->len, &shared);
            return same ? reply_ok(h) : err(h, "unsubscribe channel before changing mode");
        }
    }
    int full = c->subscriptions >= NS_SUBS;
    pthread_mutex_unlock(&c->lock);
    if (full) return err(h, "subscription limit reached");
    Sub *s = malloc(sizeof(*s) + a[1]->len);
    if (!s) return err(h, "out of memory");
    s->client = c;
    s->latest = latest;
    s->seen_generation = 0;
    s->delivered_generation = 0;
    s->len = a[1]->len;
    memcpy(s->channel, a[1]->ptr, s->len);
    if (interest_hook && interest_hook(c->store, s->channel, s->len, 1) < 0)
    {
        free(s);
        return err(h, "channel interest registration failed");
    }
    size_t b = channel_bucket(s->channel, s->len);
    pthread_mutex_lock(&channel_locks[b]);
    pthread_mutex_lock(&c->lock);
    s->channel_next = channels[b];
    channels[b] = s;
    s->client_next = c->subs;
    c->subs = s;
    ++c->subscriptions;
    pthread_mutex_unlock(&c->lock);
    pthread_mutex_unlock(&channel_locks[b]);
    if (interest_hook && shared.latest) notify_latest(c->store, c, a[1]->ptr, a[1]->len, &shared);
    return reply_ok(h);
}
static s_replyObject *unsubscribe(MRedisHandle *h, NetSubClient *c, string_t **a, uint32_t argc)
{
    if (argc > 2) return err(h, "usage: UNSUBSCRIBEX [channel]");
    size_t removed = 0;
    while (detach_subscription(c, argc == 2 ? a[1] : NULL)) removed++;
    return reply_integer(h, (int64_t)removed);
}
/* Buffer is sized for payload + bounded metadata + all RESP headers. */
static unsigned char *bulk(unsigned char *p, const void *data, size_t len)
{
    p += sprintf((char *)p, "$%zu\r\n", len);
    if (len) memcpy(p, data, len);
    p += len;
    memcpy(p, "\r\n", 2);
    return p + 2;
}
static NetSubFrame *snapshot_latest(const NetSubFrame *reference, LatestInfo *info)
{
    unsigned char *key, *value;
    if (latest_read(reference->store, reference->data, reference->clen, info, &key, &value)) return NULL;
    if (!info->generation)
    {
        free(key);
        return NULL;
    }
    size_t names = reference->clen + info->key_length;
    NetSubFrame *frame = calloc(1, sizeof(*frame) + 2 * names + info->length + 192);
    if (!frame)
    {
        free(key);
        return NULL;
    }
    atomic_init(&frame->refs, 1);
    frame->store = reference->store;
    frame->clen = reference->clen;
    frame->klen = info->key_length;
    memcpy(frame->data, reference->data, frame->clen);
    if (frame->klen) memcpy(frame->data + frame->clen, key, frame->klen);
    frame->hash = hash_bytes(UINT64_C(14695981039346656037), frame->data, names);
    unsigned char *start = frame->data + names, *p = start;
    memcpy(p, frame->klen ? "*5\r\n" : "*4\r\n", 4);
    p += 4;
    p = bulk(p, "messagex", 8);
    p = bulk(p, reference->data, reference->clen);
    if (frame->klen) p = bulk(p, key, frame->klen);
    p = bulk(p, value, info->length);
    p += sprintf((char *)p, ":%llu\r\n", (unsigned long long)info->generation);
    frame->size = p - start;
    free(key);
    return frame;
}
static s_replyObject *publish(MRedisHandle *h, string_t **a, uint32_t argc)
{
    if ((argc != 3 && argc != 4) || !a[1]->len || a[1]->len > NS_NAME || (argc == 4 && (!a[2]->len || a[2]->len > NS_NAME)) || a[argc - 1]->len > NS_PAYLOAD) return err(h, "usage: PUBLISHX channel payload | channel key payload (names <=256, payload <=1048576 bytes)");
    if (atomic_load(&interest_callback))
    {
        LatestInfo info;
        if (latest_info(h, a[1]->ptr, a[1]->len, &info)) return err(h, "shared record lookup failed");
        if (info.latest) return reply_integer(h, notify_latest(h, NULL, a[1]->ptr, a[1]->len, &info));
    }
    size_t key_size = argc == 4 ? a[2]->len : 0;
    size_t names = a[1]->len + key_size;
    string_t *payload = a[argc - 1];
    NetSubFrame *f = malloc(sizeof(*f) + 2 * names + payload->len + 192);
    if (!f) return err(h, "out of memory");
    atomic_init(&f->refs, 1);
    f->store = h;
    f->latest_ref = 0;
    f->clen = a[1]->len;
    f->klen = key_size;
    memcpy(f->data, a[1]->ptr, f->clen);
    if (key_size) memcpy(f->data + f->clen, a[2]->ptr, key_size);
    f->hash = hash_bytes(UINT64_C(14695981039346656037), f->data, names);
    unsigned char *start = f->data + names, *p = start;
    memcpy(p, argc == 3 ? "*4\r\n" : "*5\r\n", 4);
    p += 4;
    p = bulk(p, "messagex", 8);
    p = bulk(p, a[1]->ptr, a[1]->len);
    if (argc == 4) p = bulk(p, a[2]->ptr, key_size);
    p = bulk(p, payload->ptr, payload->len);
    size_t bucket = channel_bucket(a[1]->ptr, a[1]->len);
    pthread_once(&channel_once, init_channels);
    if (channel_error)
    {
        unref(f);
        return err(h, "channel lock initialization failed");
    }
    pthread_mutex_lock(&channel_locks[bucket]);
    uint_fast64_t number = atomic_load_explicit(&sequence, memory_order_relaxed);
    while (number < INT64_MAX && !atomic_compare_exchange_weak_explicit(&sequence, &number, number + 1, memory_order_relaxed, memory_order_relaxed)) {}
    if (number == INT64_MAX)
    {
        pthread_mutex_unlock(&channel_locks[bucket]);
        unref(f);
        return err(h, "sequence exhausted; restart server");
    }
    p += sprintf((char *)p, ":%llu\r\n", (unsigned long long)(number + 1));
    f->size = (size_t)(p - start);
    int64_t accepted = 0;
    for (Sub *s = channels[bucket]; s; s = s->channel_next)
    {
        if (s->len != a[1]->len || memcmp(s->channel, a[1]->ptr, s->len)) continue;
        NetSubClient *c = s->client;
        pthread_mutex_lock(&c->lock);
        if (c->store == h) accepted += enqueue(c, f, s->latest);
        pthread_mutex_unlock(&c->lock);
    }
    pthread_mutex_unlock(&channel_locks[bucket]);
    unref(f);
    return reply_integer(h, accepted);
}

static int add_stat(MRedisHandle *h, s_replyObject *r, const char *name, int64_t value)
{
    s_replyObject *key = reply_string(h, name, strlen(name)), *val = reply_integer(h, value);
    if (!key || !val)
    {
        reply_free(key);
        reply_free(val);
        return 0;
    }
    /* stats preallocates every entry, so append cannot realloc */
    reply_array_append(r, key);
    reply_array_append(r, val);
    return 1;
}
static s_replyObject *stats(MRedisHandle *h, NetSubClient *c, string_t **a, uint32_t argc)
{
    MRedisHandle *store = c->store;
    size_t id = (size_t)c->id;
    if (argc > 3 || (argc == 3 && !number(a[2], INT64_MAX, &id))) return err(h, "usage: PUBSUBX STATS [client-id]");
    static const char *names[] = {"id", "buffer_bytes", "buffer_messages", "inflight_bytes", "limit_bytes", "limit_messages", "subscriptions", "delivered", "dropped", "coalesced", "drop_oldest", "server_buffer_bytes", "server_reserved_bytes"};
    int64_t values[13];
    pthread_mutex_lock(&registry_lock);
    /* Registry pins lifetime; store can change only under the client lock. */
    for (c = clients; c && c->id != id; c = c->next) {}
    if (c) pthread_mutex_lock(&c->lock);
    size_t reserved = reserved_bytes;
    pthread_mutex_unlock(&registry_lock);
    if (!c) return reply_nil(h);
    if (c->store != store)
    {
        pthread_mutex_unlock(&c->lock);
        return reply_nil(h);
    }
    int64_t snapshot[] = {c->id, c->bytes, c->messages, c->inflight_bytes, c->limit_bytes, c->limit_messages, c->subscriptions, c->delivered, c->dropped, c->coalesced, c->drop_oldest, atomic_load_explicit(&total_bytes, memory_order_relaxed), reserved};
    memcpy(values, snapshot, sizeof(values));
    pthread_mutex_unlock(&c->lock);
    s_replyObject *r = reply_array(h, 26);
    if (!r || !r->element)
    {
        reply_free(r);
        return err(h, "out of memory");
    }
    for (size_t i = 0; i < 13; i++) if (!add_stat(h, r, names[i], values[i]))
    {
        reply_free(r);
        return err(h, "out of memory");
    }
    return r;
}
static s_replyObject *limits(MRedisHandle *h, NetSubClient *c, string_t **a, uint32_t argc)
{
    size_t bytes, messages;
    if (argc != 5 || !number(a[2], NS_MAX_BYTES, &bytes) || !bytes || !number(a[3], NS_MAX_MESSAGES, &messages) || !messages || (!word(a[4], "DROP_OLDEST") && !word(a[4], "DROP_NEWEST"))) return err(h, "usage: PUBSUBX LIMIT bytes(1..16777216) messages(1..65536) DROP_OLDEST|DROP_NEWEST");
    pthread_mutex_lock(&registry_lock);
    pthread_mutex_lock(&c->lock);
    if (bytes < c->inflight_bytes)
    {
        pthread_mutex_unlock(&c->lock);
        pthread_mutex_unlock(&registry_lock);
        return err(h, "limit below in-flight frame; retry after send");
    }
    if (reserved_bytes - c->limit_bytes + bytes > NS_TOTAL_BYTES)
    {
        pthread_mutex_unlock(&c->lock);
        pthread_mutex_unlock(&registry_lock);
        return err(h, "server buffer budget exhausted; lower connection limits");
    }
    reserved_bytes = reserved_bytes - c->limit_bytes + bytes;
    c->limit_bytes = bytes;
    c->limit_messages = messages;
    c->drop_oldest = word(a[4], "DROP_OLDEST");
    pthread_mutex_unlock(&registry_lock);
    while (c->head && (c->bytes > bytes || c->messages > messages))
        drop_node(c, c->drop_oldest ? c->head : c->tail);
    pthread_mutex_unlock(&c->lock);
    return reply_ok(h);
}
static s_replyObject *channel_stats(MRedisHandle *h, MRedisHandle *store, string_t **args, uint32_t argc)
{
    LatestInfo info;
    if (argc != 3 || !args[2]->len || args[2]->len > NS_NAME) return err(h, "usage: PUBSUBX CHANNEL channel");
    if (latest_info(store, args[2]->ptr, args[2]->len, &info)) return err(h, "shared record lookup failed");
    s_replyObject *reply = reply_array(h, 12);
    if (!reply) return NULL;
    int ok = add_stat(h, reply, "latest", info.latest) && add_stat(h, reply, "record_length", info.record_length) &&
             add_stat(h, reply, "records", info.generation ? 1 : 0) && add_stat(h, reply, "generation", info.generation) &&
             add_stat(h, reply, "payload_bytes", info.length) && add_stat(h, reply, "capacity_bytes", info.capacity);
    if (!ok)
    {
        reply_free(reply);
        return err(h, "out of memory");
    }
    return reply;
}
s_replyObject *netsub_command(MRedisHandle *h, NetSubClient *c, string_t **a, uint32_t argc, int *handled)
{
    *handled = 1;
    if (argc && word(a[0], "SUBSCRIBEX")) return c ? subscribe(h, c, a, argc) : err(h, "client context required");
    if (argc && word(a[0], "UNSUBSCRIBEX")) return c ? unsubscribe(h, c, a, argc) : err(h, "client context required");
    if (argc && word(a[0], "PUBLISHX")) return publish(h, a, argc);
    if (argc && word(a[0], "PUBSUBX"))
    {
        if (argc >= 2 && word(a[1], "CHANNEL")) return channel_stats(h, c ? c->store : h, a, argc);
        if (argc == 2 && word(a[1], "ID")) return c ? reply_integer(h, (int64_t)c->id) : err(h, "client context required");
        if (argc >= 2 && word(a[1], "STATS")) return c ? stats(h, c, a, argc) : err(h, "client context required");
        if (argc >= 2 && word(a[1], "LIMIT")) return c ? limits(h, c, a, argc) : err(h, "client context required");
        return err(h, "usage: PUBSUBX ID|STATS [id]|LIMIT bytes messages policy");
    }
    *handled = 0;
    return NULL;
}
