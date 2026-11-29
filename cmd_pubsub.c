#include "journal.h"
#include <errno.h>
#include <sys/signalfd.h>
#include <sys/syscall.h>
#include <unistd.h>
#include "cmd_pubsub.h"

typedef struct LocalSubscription
{
    struct LocalSubscription *next;
    uint32_t len;
    char channel[];
} LocalSubscription;
static _Thread_local struct
{
    int fd, started;
    MRedisHandle *h;
    sigset_t oldmask;
    LocalSubscription *subscriptions;
    uint32_t count;
    PubSubCallback callback;
    void *user;
} listener;
static pthread_key_t listener_key;
static pthread_once_t listener_key_once = PTHREAD_ONCE_INIT;
static int listener_key_error;
static void listener_destructor(void *value)
{
    (void)value;
    pubsub_stop_listener();
}
static void make_listener_key(void)
{
    listener_key_error = pthread_key_create(&listener_key, listener_destructor);
}
typedef struct
{
    uint32_t bucket;
    uint64_t ne, prev, off;
} ChannelLock;
static inline int ps_mapped(MRedisHandle *h, uint64_t off, uint64_t bytes)
{
    return off != OFFSET_NULL && mredis_data_range_valid(h, off, bytes);
}
static s_replyObject *error(MRedisHandle *h, int rc)
{
    return reply_error(h, rc, mredis_strerror(rc));
}
static pid_t ttid(void)
{
    return (pid_t)syscall(SYS_gettid);
}
static PublishHeader *header(MRedisHandle *h, ChannelLock *l)
{
    return OFF2PTR(h, l->off);
}
static PubSubSubscriber *subscribers(MRedisHandle *h, PublishHeader *p)
{
    return OFF2PTR(h, p->subscriber_offset);
}
static int mutex_lock(PublishHeader *p)
{
    int rc = pthread_mutex_lock(&p->mutex);
    if (rc != 0)
    {
        if (rc == EOWNERDEAD) pthread_mutex_unlock(&p->mutex);
        return mredis_lock_failure();
    }
    return SHM_OK;
}
/* Bucket -> header -> heap: Lock-Before-Publish, no unpinned lookup, no erase race. */
static int acquire(MRedisHandle *h, const void *channel, uint32_t len, int create, uint32_t initial_capacity, ChannelLock *l)
{
    if (!h || !len) return SHM_ERR_INVAL;
    if (create && initial_capacity == 0) return SHM_ERR_INVAL;
    if (mredis_resync_mapping(h) != SHM_OK) return SHM_ERR_CORRUPT;
    l->bucket = (uint32_t)(mredis_hash(channel, len) % core_mredis_hdr(h)->hash_table_size);
    BucketEntry *b = core_get_bucket(h, l->bucket);
    int created = 0;
    uint64_t ch = OFFSET_NULL, subs = OFFSET_NULL;
    if (bucket_lock_find(h, l->bucket, channel, len, ENTRY_PUBSUB, &l->prev, &l->ne) != SHM_OK) return SHM_ERR_CORRUPT;
    if (l->ne == OFFSET_NULL)
    {
        if (!create)
        {
            bucket_unlock(h, l->bucket);
            return SHM_ERR_NOT_FOUND;
        }
        uint64_t off = heap_alloc(h, sizeof(PublishHeader));
        ch = heap_alloc(h, len);
        subs = heap_alloc(h, (uint64_t)initial_capacity * sizeof(PubSubSubscriber));
        if (off == OFFSET_NULL || ch == OFFSET_NULL || subs == OFFSET_NULL)
        {
            if (off != OFFSET_NULL) heap_free(h, off);
            if (ch != OFFSET_NULL) heap_free(h, ch);
            if (subs != OFFSET_NULL) heap_free(h, subs);
            bucket_unlock(h, l->bucket);
            return SHM_ERR_NOMEM;
        }
        PublishHeader *p = OFF2PTR(h, off);
        memset(p, 0, sizeof(*p));
        p->format_version = PUBSUB_FORMAT_VERSION;
        p->channel_len = len;
        p->channel_offset = ch;
        p->subscriber_offset = subs;
        p->subscriber_capacity = initial_capacity;
        memcpy(OFF2PTR(h, ch), channel, len);
        pthread_mutexattr_t attr;
        int mrc = pthread_mutexattr_init(&attr);
        if (mrc == 0)
        {
            mrc = pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
            if (mrc == 0) mrc = pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);
            if (mrc == 0) mrc = pthread_mutex_init(&p->mutex, &attr);
            pthread_mutexattr_destroy(&attr);
        }
        l->ne = mrc ? OFFSET_NULL : nameentry_alloc(h, channel, len, ENTRY_PUBSUB, off);
        if (l->ne == OFFSET_NULL)
        {
            if (!mrc) pthread_mutex_destroy(&p->mutex);
            heap_free(h, subs);
            heap_free(h, ch);
            heap_free(h, off);
            bucket_unlock(h, l->bucket);
            return mrc ? SHM_ERR : SHM_ERR_NOMEM;
        }
        l->off = off;
        l->prev = OFFSET_NULL;
        created = 1;
    }
    else
    {
        if (!ps_mapped(h, l->ne, sizeof(NameEntry)))
        {
            bucket_unlock(h, l->bucket);
            return mredis_lock_failure();
        }
        l->off = ((NameEntry *)OFF2PTR(h, l->ne))->data_offset;
        uint64_t start = core_heap_hdr(h)->heap_start;
        if (l->off == OFFSET_NULL || (l->off % 8) != 0 || l->off < start || !ps_mapped(h, l->off, sizeof(PublishHeader)))
        {
            bucket_unlock(h, l->bucket);
            return mredis_lock_failure();
        }
    }
    PublishHeader *p = header(h, l);
    /* Former PID-only headers have another layout; never touch their mutex. */
    if (p->format_version != PUBSUB_FORMAT_VERSION)
    {
        bucket_unlock(h, l->bucket);
        return SHM_ERR_TYPE;
    }
    int rc = mutex_lock(p);
    /* A fresh header and its subscribers were mapped by heap_alloc above.
     * Only an existing header may have changed while waiting for its mutex. */
    if (rc == SHM_OK && !created)
    {
        if (mredis_resync_mapping(h) != SHM_OK)
        {
            pthread_mutex_unlock(&p->mutex);
            rc = mredis_lock_failure();
        }
        else
        {
            p = header(h, l);
            if (p->subscriber_capacity == 0 || p->subscriber_count > p->subscriber_capacity || !ps_mapped(h, p->subscriber_offset, (uint64_t)p->subscriber_capacity * sizeof(PubSubSubscriber)))
            {
                pthread_mutex_unlock(&p->mutex);
                rc = mredis_lock_failure();
            }
        }
    }
    if (rc != SHM_OK)
    {
        if (created)
        {
            nameentry_free(h, l->ne);
            pthread_mutex_destroy(&p->mutex);
            heap_free(h, subs);
            heap_free(h, ch);
            heap_free(h, l->off);
        }
        bucket_unlock(h, l->bucket);
        return rc;
    }
    if (created)
    {
        b = core_get_bucket(h, l->bucket);
        NameEntry *ne = OFF2PTR(h, l->ne);
        ne->next_offset = b->head_offset;
        b->head_offset = l->ne;
        l->prev = OFFSET_NULL;
    }
    return SHM_OK;
}
static void release(MRedisHandle *h, ChannelLock *l)
{
    PublishHeader *p = header(h, l);
    if (p->subscriber_count)
    {
        pthread_mutex_unlock(&p->mutex);
        bucket_unlock(h, l->bucket);
        return;
    }
    BucketEntry *b = core_get_bucket(h, l->bucket);
    NameEntry *ne = OFF2PTR(h, l->ne);
    if (l->prev == OFFSET_NULL) b->head_offset = ne->next_offset;
    else ((NameEntry *)OFF2PTR(h, l->prev))->next_offset = ne->next_offset;
    heap_free(h, p->channel_offset);
    heap_free(h, p->subscriber_offset);
    pthread_mutex_unlock(&p->mutex);
    pthread_mutex_destroy(&p->mutex);
    heap_free(h, l->off);
    nameentry_free(h, l->ne);
    bucket_unlock(h, l->bucket);
}
static void clear_queue(MRedisHandle *h, PubSubSubscriber *s)
{
    uint64_t off = s->head_offset;
    while (off != OFFSET_NULL)
    {
        if (!ps_mapped(h, off, sizeof(PublishEntry))) break;
        PublishEntry *e = OFF2PTR(h, off);
        uint64_t next = e->next_offset;
        heap_free(h, e->data_offset);
        heap_free(h, off);
        off = next;
    }
    s->head_offset = s->tail_offset = OFFSET_NULL;
    s->queued = 0;
}
static void remove_subscriber(MRedisHandle *h, PublishHeader *p, uint32_t i)
{
    PubSubSubscriber *s = subscribers(h, p);
    clear_queue(h, &s[i]);
    s[i] = s[--p->subscriber_count];
}
static int subscriber_id(PublishHeader *p, PubSubSubscriber *s, pid_t pid, pid_t tid)
{
    for (uint32_t i = 0; i < p->subscriber_count; i++)
        if (s[i].pid == pid && s[i].ttid == tid) return (int)i;
    return -1;
}
static void reap(MRedisHandle *h, PublishHeader *p)
{
    for (uint32_t i = 0; i < p->subscriber_count;)
    {
        PubSubSubscriber *s = subscribers(h, p);
        if (syscall(SYS_tgkill, s[i].pid, s[i].ttid, 0) < 0 && errno == ESRCH) remove_subscriber(h, p, i);
        else i++;
    }
}
static LocalSubscription *local_find(const void *ch, uint32_t len)
{
    for (LocalSubscription *s = listener.subscriptions; s; s = s->next)
        if (s->len == len && !memcmp(s->channel, ch, len)) return s;
    return NULL;
}
static void local_remove(LocalSubscription *s)
{
    ChannelLock l;
    if (acquire(listener.h, s->channel, s->len, 0, PUBSUB_SUB_INIT_CNT, &l) == SHM_OK)
    {
        PublishHeader *p = header(listener.h, &l);
        int i = subscriber_id(p, subscribers(listener.h, p), getpid(), ttid());
        if (i >= 0) remove_subscriber(listener.h, p, (uint32_t)i);
        release(listener.h, &l);
    }
    LocalSubscription **pp = &listener.subscriptions;
    while (*pp && *pp != s) pp = &(*pp)->next;
    if (*pp)
    {
        *pp = s->next;
        listener.count--;
        free(s);
    }
}
int pubsub_start_listener(MRedisHandle *h)
{
    if (!h)
    {
        errno = EINVAL;
        return -1;
    }
    pthread_once(&listener_key_once, make_listener_key);
    if (listener_key_error)
    {
        errno = listener_key_error;
        return -1;
    }
    if (listener.started)
    {
        if (listener.count && listener.h != h)
        {
            errno = EBUSY;
            return -1;
        }
        listener.h = h;
        return listener.fd;
    }
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIG_PUBSUB);
    int rc = pthread_sigmask(SIG_BLOCK, &mask, &listener.oldmask);
    if (rc)
    {
        errno = rc;
        return -1;
    }
    int fd = signalfd(-1, &mask, SFD_CLOEXEC | SFD_NONBLOCK);
    if (fd < 0)
    {
        pthread_sigmask(SIG_SETMASK, &listener.oldmask, NULL);
        return -1;
    }
    rc = pthread_setspecific(listener_key, (void *)1);
    if (rc)
    {
        close(fd);
        pthread_sigmask(SIG_SETMASK, &listener.oldmask, NULL);
        errno = rc;
        return -1;
    }
    listener.fd = fd;
    listener.h = h;
    listener.started = 1;
    return fd;
}
int pubsub_listener_fd(void)
{
    return listener.started ? listener.fd : -1;
}
uint32_t pubsub_subscription_count(MRedisHandle *h)
{
    return listener.h == h ? listener.count : 0;
}
void pubsub_stop_listener(void)
{
    if (!listener.started) return;
    while (listener.subscriptions) local_remove(listener.subscriptions);
    struct signalfd_siginfo si;
    for (;;)
    {
        ssize_t n = read(listener.fd, &si, sizeof(si));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
    }
    close(listener.fd);
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIG_PUBSUB);
    pthread_sigmask(sigismember(&listener.oldmask, SIG_PUBSUB) ? SIG_BLOCK : SIG_UNBLOCK, &mask, NULL);
    pthread_setspecific(listener_key, NULL);
    listener.started = 0;
    listener.h = NULL;
    listener.callback = NULL;
    listener.user = NULL;
}
void pubsub_set_callback(PubSubCallback cb, void *user)
{
    listener.callback = cb;
    listener.user = user;
}
static int append(s_replyObject *a, s_replyObject *v)
{
    if (!v) return -1;
    if (reply_array_append(a, v) != SHM_OK)
    {
        reply_free(v);
        return -1;
    }
    return 0;
}
static s_replyObject *ack(MRedisHandle *h, const char *verb, const void *ch, uint32_t len, int nil, uint32_t count)
{
    s_replyObject *a = reply_array(h, 3);
    if (!a) return NULL;
    if (append(a, reply_string(h, verb, strlen(verb))) || append(a, nil ? reply_nil(h) : reply_string(h, ch, len)) || append(a, reply_integer(h, count)))
    {
        reply_free(a);
        return NULL;
    }
    return a;
}
s_replyObject *cmd_subscribe(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return error(h, SHM_ERR_CORRUPT);
    if (argc < 2) return error(h, SHM_ERR_ARGC);
    for (uint32_t i = 1; i < argc; i++)
        if (!args[i]->len) return error(h, SHM_ERR_INVAL);
    if (pubsub_start_listener(h) < 0) return error(h, SHM_ERR_INVAL);
    LocalSubscription *original = listener.subscriptions;
    s_replyObject *out = reply_array(h, argc - 1);
    if (!out) return error(h, SHM_ERR_NOMEM);
    int rc = SHM_ERR_NOMEM;
    for (uint32_t i = 1; i < argc; i++)
    {
        if (!local_find(args[i]->ptr, args[i]->len))
        {
            LocalSubscription *loc = malloc(sizeof(*loc) + args[i]->len);
            if (!loc)
            {
                rc = SHM_ERR_NOMEM;
                goto fail;
            }
            loc->len = args[i]->len;
            memcpy(loc->channel, args[i]->ptr, loc->len);
            ChannelLock l;
            rc = acquire(h, loc->channel, loc->len, 1, PUBSUB_SUB_INIT_CNT, &l);
            if (rc != SHM_OK)
            {
                free(loc);
                goto fail;
            }
            PublishHeader *p = header(h, &l);
            reap(h, p);
            if (p->subscriber_count >= p->subscriber_capacity)
            {
                if (p->subscriber_capacity == 0 || p->subscriber_capacity > UINT32_MAX / 2u)
                {
                    release(h, &l);
                    free(loc);
                    rc = SHM_ERR_OVERFLOW;
                    goto fail;
                }
                uint32_t cap = p->subscriber_capacity * 2u;
                uint64_t off = heap_alloc(h, (uint64_t)cap * sizeof(PubSubSubscriber));
                if (off == OFFSET_NULL)
                {
                    release(h, &l);
                    free(loc);
                    rc = SHM_ERR_NOMEM;
                    goto fail;
                }
                memcpy(OFF2PTR(h, off), subscribers(h, p), p->subscriber_count * sizeof(PubSubSubscriber));
                heap_free(h, p->subscriber_offset);
                p->subscriber_offset = off;
                p->subscriber_capacity = cap;
            }
            PubSubSubscriber *s = subscribers(h, p);
            if (subscriber_id(p, s, getpid(), ttid()) < 0) s[p->subscriber_count++] = (PubSubSubscriber){getpid(), ttid(), OFFSET_NULL, OFFSET_NULL, 0, 0};
            release(h, &l);
            loc->next = listener.subscriptions;
            listener.subscriptions = loc;
            listener.count++;
        }
        if (append(out, ack(h, "subscribe", args[i]->ptr, args[i]->len, 0, listener.count)))
        {
            rc = SHM_ERR_NOMEM;
            goto fail;
        }
    }
    return out;
fail:
    while (listener.subscriptions != original) local_remove(listener.subscriptions);
    reply_free(out);
    return error(h, rc);
}
s_replyObject *cmd_unsubscribe(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return error(h, SHM_ERR_CORRUPT);
    if (!argc) return error(h, SHM_ERR_ARGC);
    if (listener.count && listener.h != h) return error(h, SHM_ERR_INVAL);
    s_replyObject *out = reply_array(h, argc > 1 ? argc - 1 : listener.count);
    if (!out) return error(h, SHM_ERR_NOMEM);
    if (argc == 1)
    {
        if (!listener.count && append(out, ack(h, "unsubscribe", NULL, 0, 1, 0))) goto fail;
        while (listener.subscriptions)
        {
            LocalSubscription *s = listener.subscriptions;
            if (append(out, ack(h, "unsubscribe", s->channel, s->len, 0, listener.count - 1))) goto fail;
            local_remove(s);
        }
    }
    else for (uint32_t i = 1; i < argc; i++)
    {
        LocalSubscription *s = local_find(args[i]->ptr, args[i]->len);
        if (append(out, ack(h, "unsubscribe", args[i]->ptr, args[i]->len, 0, listener.count - (s != NULL)))) goto fail;
        if (s) local_remove(s);
    }
    return out;
fail:
    reply_free(out);
    return error(h, SHM_ERR_NOMEM);
}
static s_replyObject *publish_internal(MRedisHandle *h, string_t *args[], uint32_t argc, int notice)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return error(h, SHM_ERR_CORRUPT);
    if (argc != 3) return error(h, SHM_ERR_ARGC);
    ChannelLock l;
    int rc = acquire(h, args[1]->ptr, args[1]->len, 0, PUBSUB_SUB_INIT_CNT, &l);
    if (rc == SHM_ERR_NOT_FOUND) return reply_integer(h, 0);
    if (rc != SHM_OK) return error(h, rc);
    PublishHeader *p = header(h, &l);
    reap(h, p);
    int64_t delivered = 0;
    for (uint32_t i = 0; i < p->subscriber_count; i++)
    {
        PubSubSubscriber *s = &subscribers(h, p)[i];
        int pending = 0;
        if (notice) for (uint64_t off = s->head_offset; off != OFFSET_NULL;)
        {
            if (!ps_mapped(h, off, sizeof(PublishEntry))) break;
            PublishEntry *entry = OFF2PTR(h, off);
            if (entry->len == args[2]->len && (!entry->len || (ps_mapped(h, entry->data_offset, entry->len) && !memcmp(OFF2PTR(h, entry->data_offset), args[2]->ptr, entry->len))))
            {
                pending = 1;
                break;
            }
            off = entry->next_offset;
        }
        if (pending)
        {
            delivered++;
            continue;
        }
        if (s->queued >= PUBSUB_QUEUE_LIMIT) continue;
        uint64_t eo = heap_alloc(h, sizeof(PublishEntry)), data = heap_alloc(h, args[2]->len ? args[2]->len : 1);
        if (eo == OFFSET_NULL || data == OFFSET_NULL)
        {
            if (eo != OFFSET_NULL) heap_free(h, eo);
            if (data != OFFSET_NULL) heap_free(h, data);
            continue;
        }
        PublishEntry *e = OFF2PTR(h, eo);
        *e = (PublishEntry){OFFSET_NULL, data, args[2]->len, 0};
        if (args[2]->len) memcpy(OFF2PTR(h, data), args[2]->ptr, args[2]->len);
        siginfo_t si;
        memset(&si, 0, sizeof(si));
        si.si_signo = SIG_PUBSUB;
        si.si_code = SI_QUEUE;
        si.si_pid = getpid();
        si.si_uid = getuid();
        si.si_value.sival_int = 1;
        if (syscall(SYS_rt_tgsigqueueinfo, s->pid, s->ttid, SIG_PUBSUB, &si) < 0)
        {
            heap_free(h, data);
            heap_free(h, eo);
            continue;
        }
        if (s->tail_offset == OFFSET_NULL) s->head_offset = eo;
        else ((PublishEntry *)OFF2PTR(h, s->tail_offset))->next_offset = eo;
        s->tail_offset = eo;
        s->queued++;
        delivered++;
    }
    release(h, &l);
    return reply_integer(h, delivered);
}
s_replyObject *cmd_publish(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return publish_internal(h, args, argc, 0);
}
s_replyObject *pubsub_publish_notice(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    return publish_internal(h, args, argc, 1);
}
s_replyObject *pubsub_handle_event(MRedisHandle *h, int fd)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return error(h, SHM_ERR_CORRUPT);
    if (!h || fd < 0 || listener.h != h) return error(h, SHM_ERR_INVAL);
    struct signalfd_siginfo si;
    ssize_t n;
    do
    {
        n = read(fd, &si, sizeof(si));
    } while (n < 0 && errno == EINTR);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return reply_nil(h);
    if (n != (ssize_t)sizeof(si)) return error(h, SHM_ERR);
    if (si.ssi_signo != (uint32_t)SIG_PUBSUB) return reply_nil(h);
    for (LocalSubscription *loc = listener.subscriptions; loc; loc = loc->next)
    {
        ChannelLock l;
        int rc = acquire(h, loc->channel, loc->len, 0, PUBSUB_SUB_INIT_CNT, &l);
        if (rc == SHM_ERR_NOT_FOUND) continue;
        if (rc != SHM_OK) return error(h, rc);
        PublishHeader *p = header(h, &l);
        int i = subscriber_id(p, subscribers(h, p), getpid(), ttid());
        if (i < 0 || !subscribers(h, p)[i].queued)
        {
            release(h, &l);
            continue;
        }
        PubSubSubscriber *s = &subscribers(h, p)[i];
        uint64_t off = s->head_offset;
        if (!ps_mapped(h, off, sizeof(PublishEntry)))
        {
            release(h, &l);
            return error(h, mredis_lock_failure());
        }
        PublishEntry *e = OFF2PTR(h, off);
        if (e->len && !ps_mapped(h, e->data_offset, e->len))
        {
            release(h, &l);
            return error(h, mredis_lock_failure());
        }
        s_replyObject *out = reply_array(h, 3);
        int bad = !out || append(out, reply_string(h, "message", 7)) || append(out, reply_string(h, loc->channel, loc->len)) || append(out, reply_string(h, e->len ? OFF2PTR(h, e->data_offset) : "", e->len));
        if (bad)
        {
            release(h, &l);
            reply_free(out);
            return error(h, SHM_ERR_NOMEM);
        }
        s->head_offset = e->next_offset;
        if (!--s->queued) s->tail_offset = OFFSET_NULL;
        heap_free(h, e->data_offset);
        heap_free(h, off);
        release(h, &l);
        journal_leave(&admission);
        if (listener.callback) listener.callback(out->element[1]->ptr, out->element[1]->len, out->element[2]->ptr, out->element[2]->len, listener.user);
        return out;
    }
    return reply_nil(h); /* Stale wake after unsubscribe: no freed-offset access. */
}
void pubsub_cleanup(MRedisHandle *h)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return;
    if (!h) return;
    if (mredis_resync_mapping(h) != SHM_OK) return;
    uint64_t start = core_heap_hdr(h)->heap_start;
    for (uint32_t b = 0; b < core_mredis_hdr(h)->hash_table_size; b++)
    {
        if (bucket_lock(h, b) != SHM_OK) return;
        if (mredis_resync_mapping(h) != SHM_OK)
        {
            bucket_unlock(h, b);
            return;
        }
        uint64_t prev = OFFSET_NULL, off = core_get_bucket(h, b)->head_offset;
        while (off != OFFSET_NULL)
        {
            if (!ps_mapped(h, off, sizeof(NameEntry))) break;
            NameEntry *ne = OFF2PTR(h, off);
            uint64_t next = ne->next_offset;
            if (ne->type == ENTRY_PUBSUB)
            {
                ChannelLock l = {b, off, prev, ne->data_offset};
                if (l.off != OFFSET_NULL && (l.off % 8) == 0 && l.off >= start && ps_mapped(h, l.off, sizeof(PublishHeader)))
                {
                    PublishHeader *p = header(h, &l);
                    if (p->format_version == PUBSUB_FORMAT_VERSION && mutex_lock(p) == SHM_OK)
                    {
                        if (p->subscriber_capacity > 0 && p->subscriber_count <= p->subscriber_capacity && ps_mapped(h, p->subscriber_offset, (uint64_t)p->subscriber_capacity * sizeof(PubSubSubscriber)))
                        {
                            reap(h, p);
                            if (!p->subscriber_count)
                            {
                                release(h, &l);
                                if (bucket_lock(h, b) != SHM_OK) return;
                                if (mredis_resync_mapping(h) != SHM_OK)
                                {
                                    bucket_unlock(h, b);
                                    return;
                                }
                                prev = OFFSET_NULL;
                                off = core_get_bucket(h, b)->head_offset;
                                continue;
                            }
                        }
                        pthread_mutex_unlock(&p->mutex);
                    }
                }
            }
            prev = off;
            off = next;
        }
        bucket_unlock(h, b);
    }
}

/* Private interest namespace: queued is a reference count, never payload data.
 * All queue offsets remain NULL; existing reap/cleanup can safely release it. */
int64_t pubsub_channel_interest(MRedisHandle *h, const void *name, uint32_t size, int delta)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return -1;
    if (!h || !name || !size || delta < -1 || delta > 1) return -1;
    ChannelLock l;
    int rc = acquire(h, name, size, delta > 0, 1, &l);
    if (rc == SHM_ERR_NOT_FOUND) return 0;
    if (rc != SHM_OK) return -1;
    PublishHeader *p = header(h, &l);
    reap(h, p);
    int index = subscriber_id(p, subscribers(h, p), getpid(), ttid());
    if (delta > 0)
    {
        if (index < 0 && p->subscriber_count >= p->subscriber_capacity)
        {
            if (p->subscriber_capacity == 0 || p->subscriber_capacity > UINT32_MAX / 2u)
            {
                release(h, &l);
                return -1;
            }
            uint32_t capacity = p->subscriber_capacity * 2u;
            uint64_t off = heap_alloc(h, (uint64_t)capacity * sizeof(PubSubSubscriber));
            if (off == OFFSET_NULL)
            {
                release(h, &l);
                return -1;
            }
            memcpy(OFF2PTR(h, off), subscribers(h, p), p->subscriber_count * sizeof(PubSubSubscriber));
            heap_free(h, p->subscriber_offset);
            p->subscriber_offset = off;
            p->subscriber_capacity = capacity;
        }
        if (index < 0)
        {
            index = (int)p->subscriber_count++;
            subscribers(h, p)[index] = (PubSubSubscriber){getpid(), ttid(), OFFSET_NULL, OFFSET_NULL, 0, 0};
        }
        PubSubSubscriber *entry = &subscribers(h, p)[index];
        if (entry->queued == UINT32_MAX)
        {
            release(h, &l);
            return -1;
        }
        entry->queued++;
    }
    else if (delta < 0 && index >= 0)
    {
        PubSubSubscriber *entry = &subscribers(h, p)[index];
        if (entry->queued > 1) entry->queued--;
        else remove_subscriber(h, p, (uint32_t)index);
    }
    int64_t count = 0;
    for (uint32_t n = 0; n < p->subscriber_count; n++) count += subscribers(h, p)[n].queued;
    release(h, &l);
    return count;
}

int64_t pubsub_live_subscribers(MRedisHandle *h, const void *name, uint32_t size)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(h, &admission, 0)) return -1;
    ChannelLock l;
    int rc = acquire(h, name, size, 0, PUBSUB_SUB_INIT_CNT, &l);
    if (rc == SHM_ERR_NOT_FOUND) return 0;
    if (rc != SHM_OK) return -1;
    PublishHeader *p = header(h, &l);
    reap(h, p);
    int64_t count = p->subscriber_count;
    release(h, &l);
    return count;
}
