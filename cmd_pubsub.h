#ifndef CMD_PUBSUB_H
#define CMD_PUBSUB_H
#include <signal.h>
#include "mredis_types.h"
#include "mredis_core.h"
/* pid=getpid(), ttid=syscall(SYS_gettid). rt_tgsigqueueinfo targets this pair.
 * Signals carry wake tokens, not heap pointers. Each subscriber owns a FIFO.
 * SUBSCRIBE/UNSUBSCRIBE return an array of [verb,channel,thread channel count].
 * RESP servers send each acknowledgement as its own frame. PUBLISH returns
 * successfully enqueued/signalled subscriber count; full queues skip delivery.
 * Pub/Sub is transient, excluded from RDB. One active store per listening thread.
 * Stop the listener before closing its handle; callbacks are thread-local.
 */
#define SIG_PUBSUB (SIGRTMIN + 15)
#define PUBSUB_FORMAT_VERSION 1u
#define PUBSUB_SUB_INIT_CNT 16u
#define PUBSUB_QUEUE_LIMIT 1024u
typedef struct
{
    pid_t pid, ttid;
    uint64_t head_offset, tail_offset;
    uint32_t queued, _pad;
} PubSubSubscriber;
typedef struct PublishHeader
{
    uint32_t format_version, subscriber_count, subscriber_capacity, channel_len;
    uint64_t channel_offset, subscriber_offset;
    pthread_mutex_t mutex;
} PublishHeader;
typedef struct PublishEntry
{
    uint64_t next_offset, data_offset;
    uint32_t len, _pad;
} PublishEntry;
typedef void (*PubSubCallback)(const char *, uint32_t, const char *, uint32_t, void *);
s_replyObject *cmd_publish(MRedisHandle *, string_t *[], uint32_t);
/* Identical notification bytes occupy at most one pending entry per listener. */
s_replyObject *pubsub_publish_notice(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_subscribe(MRedisHandle *, string_t *[], uint32_t);
s_replyObject *cmd_unsubscribe(MRedisHandle *, string_t *[], uint32_t);
/* Start blocks SIG_PUBSUB in the calling thread; returns nonblocking signalfd.
 * SUBSCRIBE starts automatically. Poll fd, handle_event until nil.
 */
int pubsub_start_listener(MRedisHandle *);
int pubsub_listener_fd(void);
uint32_t pubsub_subscription_count(MRedisHandle *);
s_replyObject *pubsub_handle_event(MRedisHandle *, int);
void pubsub_stop_listener(void);
void pubsub_set_callback(PubSubCallback, void *);
/* Reap dead pid/ttid pairs and their queues; preserve live subscriptions. */
void pubsub_cleanup(MRedisHandle *);
/* Internal exact channel presence; no payload queue. delta=-1/0/+1. */
int64_t pubsub_live_subscribers(MRedisHandle *, const void *, uint32_t);
int64_t pubsub_channel_interest(MRedisHandle *, const void *, uint32_t, int);
#endif
