#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <strings.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include "journal.h"
#include "journal_view.h"
#include "rdb.h"

/* A v8 store retains v7 offsets. The temporary redo stream follows the
 * published heap mapping in the same inode (also for POSIX SHM). Even epochs
 * are clean; an odd epoch commits exactly the matching checksummed stream. */
typedef struct
{
    uint64_t magic, size, bytes;
    uint32_t epoch, crc;
} Redo;
typedef struct
{
    uint64_t offset, length;
} Patch;
#define REDO_MAGIC UINT64_C(0x38584e545344524d)
static _Thread_local JournalGuard *held;

static int transfer(int fd, void *data, size_t n, uint64_t off, int writing)
{
    unsigned char *bytes = data;
    while (n)
    {
        size_t chunk = n > 1048576 ? 1048576 : n;
        ssize_t done = writing ? pwrite(fd, bytes, chunk, (off_t)off) : pread(fd, bytes, chunk, (off_t)off);
        if (done < 0 && errno == EINTR) continue;
        if (done <= 0) return -1;
        n -= (size_t)done;
        bytes += done;
        off += (uint64_t)done;
    }
    return 0;
}
static int gate_lock(int fd, int write)
{
    struct flock l = {.l_type = write ? F_WRLCK : F_RDLCK, .l_whence = SEEK_SET, .l_len = 1};
    int rc;
    do
    {
        rc = fcntl(fd, F_OFD_SETLKW, &l);
    } while (rc < 0 && errno == EINTR);
    return rc;
}
void journal_leave(JournalGuard *g)
{
    if (g->fd < 0) return;
    held = g->previous;
    close(g->fd);
    g->fd = -1;
}

#ifdef MREDIS_JOURNAL_TEST
static void journal_test_point(const char *point)
{
    const char *stop = getenv("MREDIS_TEST_JOURNAL_POINT");
    if (stop && !strcmp(stop, point)) _exit(81);
}
#define TX_POINT(p) journal_test_point(p)
#else
#define TX_POINT(p) ((void)0)
#endif

/* Validate the entire ordered stream before the first write. Replay uses
 * bounded memory even if the interrupted command changed a large value. */
static int replay_stream(int fd, const Redo *record, int apply)
{
    uint64_t cursor = record->size + sizeof(*record);
    uint64_t left = record->bytes;
    uint64_t previous_end = sizeof(MRedisHeader);
    uint32_t crc = 0;
    unsigned char buffer[16384];
    while (left)
    {
        Patch patch;
        if (left < sizeof(patch) || transfer(fd, &patch, sizeof(patch), cursor, 0)) return -1;
        cursor += sizeof(patch);
        left -= sizeof(patch);
        if (!patch.length || patch.length > left || patch.offset < previous_end || patch.offset > record->size || patch.length > record->size - patch.offset) return -1;
        previous_end = patch.offset + patch.length;
        if (!apply) crc = rdb_crc32(&patch, sizeof(patch), crc);
        for (uint64_t done = 0; done < patch.length;)
        {
            size_t n = patch.length - done < sizeof(buffer) ? (size_t)(patch.length - done) : sizeof(buffer);
            if (transfer(fd, buffer, n, cursor, 0)) return -1;
            if (apply)
            {
                if (transfer(fd, buffer, n, patch.offset + done, 1)) return -1;
                TX_POINT("apply");
            }
            else
                crc = rdb_crc32(buffer, n, crc);
            cursor += n;
            left -= n;
            done += n;
        }
    }
    return apply || crc == record->crc ? 0 : -1;
}

static int recover(int fd, MRedisHeader *header)
{
    uint32_t epoch = atomic_load_explicit(&header->journal_epoch, memory_order_acquire);
    if (!(epoch & 1)) return 0;
    struct stat st;
    Redo record;
    uint64_t size = header->mredis_size;
    if (fstat(fd, &st) || st.st_size < 0 || size < sizeof(*header) || size > (uint64_t)st.st_size || (uint64_t)st.st_size - size < sizeof(record) || transfer(fd, &record, sizeof(record), size, 0) || record.magic != REDO_MAGIC || record.epoch != epoch || record.size != size || !record.bytes || record.bytes > (uint64_t)st.st_size - size - sizeof(record) || record.bytes > SIZE_MAX) return -1;
    int rc = replay_stream(fd, &record, 0);
    if (!rc) rc = replay_stream(fd, &record, 1);
    if (!rc)
    {
        atomic_store_explicit(&header->journal_epoch, epoch + 1, memory_order_release);
        TX_POINT("clean");
        /* A leftover clean tail is ignored and reused by the next writer. */
        if (ftruncate(fd, (off_t)size)) LOG_WARN("journal tail cleanup failed");
    }
    return rc;
}

int journal_enter_fd(int fd, JournalGuard *g, int write)
{
    uint32_t version;
    if (pread(fd, &version, sizeof(version), offsetof(MRedisHeader, version)) != sizeof(version)) return -1;
    if (version != MREDIS_JOURNAL_VERSION) return 0;
    struct stat st;
    if (fstat(fd, &st)) return -1;
    for (JournalGuard *p = held; p; p = p->previous)
        if (p->dev == st.st_dev && p->ino == st.st_ino) return write && !p->write ? -1 : 0;
    char path[64];
    snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
    int lockfd = open(path, O_RDWR | O_CLOEXEC);
    if (lockfd < 0) return -1;
    int rc = gate_lock(lockfd, write);
    uint32_t epoch;
    if (!rc && pread(fd, &epoch, sizeof(epoch), offsetof(MRedisHeader, journal_epoch)) != sizeof(epoch)) rc = -1;
    if (!rc && (epoch & 1))
    {
        if (!write)
        {
            /* Do not upgrade while retaining a shared lock: two readers
             * discovering recovery simultaneously must both be able to yield. */
            close(lockfd);
            lockfd = open(path, O_RDWR | O_CLOEXEC);
            if (lockfd < 0) return -1;
            rc = gate_lock(lockfd, 1);
            write = 1;
        }
        if (!rc)
        {
            MRedisHeader *h = mmap(NULL, sizeof(*h), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
            if (h == MAP_FAILED) rc = -1;
            else
            {
                rc = recover(fd, h);
                munmap(h, sizeof(*h));
            }
        }
    }
    if (rc)
    {
        close(lockfd);
        return -1;
    }
    g->fd = lockfd;
    g->write = write;
    g->dev = st.st_dev;
    g->ino = st.st_ino;
    g->previous = held;
    held = g;
    return 0;
}

int journal_enter(MRedisHandle *h, JournalGuard *g, int write)
{
    return h && h->journaled ? journal_enter_fd(h->fd, g, write) : 0;
}

int journal_protected(const string_t *cmd)
{
    static const char *const names[] = {"HALIAS", "HSET", "HASHSET", "HDEL", "HCREATE", "HDROP", "HINCRBY", "HINCRBYFLOAT", "CSET", "CDEL", "CPOPMIN", "CPOPMAX", "CCOMPACT", "CDROP", "DEL", "UNLINK", "CREMRANGEBYRANK", "CREMRANGEBYSCORE"};
    if (!cmd || !cmd->ptr) return 0;
    for (size_t i = 0; i < sizeof(names) / sizeof(*names); i++)
        if (cmd->len == strlen(names[i]) && !strncasecmp(cmd->ptr, names[i], cmd->len)) return 1;
    return 0;
}

/* Compare only faulted pages. Emit changed regions, leaving unrelated bytes,
 * including native mutex state on neighboring objects, out of replay. */
static int page_order(const void *left, const void *right)
{
    uint64_t a = *(const uint64_t *)left;
    uint64_t b = *(const uint64_t *)right;
    return (a > b) - (a < b);
}

static int publish(JournalView *v)
{
    MRedisHandle *h = v->source;
    MRedisHeader *hdr = core_mredis_hdr(h);
    Redo r = {.magic = REDO_MAGIC, .size = v->h.size, .epoch = atomic_load(&hdr->journal_epoch) + 1, .crc = 0};
    if (!(r.epoch & 1) || r.size > INT64_MAX - sizeof(r)) return -1;
    uint64_t cursor = r.size + sizeof(r);
    qsort(v->pages, v->count, sizeof(*v->pages), page_order);
    for (size_t i = 0; i < v->count; i++)
    {
        uint64_t off = v->pages[i];
        const unsigned char *before = (unsigned char *)h->base + off;
        unsigned char *after = (unsigned char *)v->h.base + off;
        size_t pos = off ? 0 : sizeof(MRedisHeader);
        while (pos < v->page_size)
        {
            while (pos < v->page_size && before[pos] == after[pos])
                pos++;
            if (pos == v->page_size) break;
            size_t first = pos, end = pos + 1;
            while (++pos < v->page_size && pos - end < sizeof(Patch))
                if (before[pos] != after[pos]) end = pos + 1;
            Patch p = {off + first, end - first};
            if (cursor > INT64_MAX - sizeof(p) - p.length || transfer(h->fd, &p, sizeof(p), cursor, 1) || transfer(h->fd, after + first, p.length, cursor + sizeof(p), 1)) return -1;
            r.crc = rdb_crc32(&p, sizeof(p), r.crc);
            r.crc = rdb_crc32(after + first, p.length, r.crc);
            cursor += sizeof(p) + p.length;
        }
    }
    r.bytes = cursor - r.size - sizeof(r);
    if (!r.bytes) return 0;
    if (transfer(h->fd, &r, sizeof(r), r.size, 1)) return -1;
    TX_POINT("prepared");
    atomic_store_explicit(&hdr->journal_epoch, r.epoch, memory_order_release);
    TX_POINT("committed");
    return recover(h->fd, hdr);
}

static s_replyObject *copy_reply(MRedisHandle *h, const s_replyObject *r)
{
    if (!r) return NULL;
    if (r->type == REPLY_INTEGER) return reply_integer(h, r->integer);
    if (r->type == REPLY_DOUBLE) return reply_double(h, r->dval);
    if (r->type == REPLY_NIL) return reply_nil(h);
    if (r->type == REPLY_STRING) return reply_string(h, r->ptr, r->len);
    if (r->type == REPLY_STATUS) return reply_status(h, r->ptr, r->len);
    if (r->type == REPLY_ERROR) return reply_error(h, r->integer, r->ptr);
    if (r->type != REPLY_ARRAY) return NULL;
    s_replyObject *a = reply_array(h, r->elements);
    if (!a) return NULL;
    for (size_t i = 0; i < r->elements; i++)
    {
        s_replyObject *item = copy_reply(h, r->element[i]);
        if (!item || reply_array_append(a, item) != SHM_OK)
        {
            reply_free(item);
            reply_free(a);
            return NULL;
        }
    }
    return a;
}

s_replyObject *journal_dispatch(MRedisHandle *h, string_t **args, uint32_t argc, JournalCommand run)
{
    int write = argc && args && journal_protected(args[0]);
    /* The relay thread acquires admission inside each store operation. Its
     * parent may wait for startup while a writer is already queued. */
    if (args && argc && args[0] && args[0]->ptr)
    {
        static const char *const relay[] = {"SUBSCRIBEX", "UNSUBSCRIBEX", "PUBLISHX", "PUBSUBX"};
        for (size_t i = 0; i < sizeof(relay) / sizeof(*relay); i++)
            if (args[0]->len == strlen(relay[i]) && !strncasecmp(args[0]->ptr, relay[i], args[0]->len)) return run(h, args, argc);
    }
    JOURNAL_GUARD(g);
    if (journal_enter(h, &g, write)) return reply_error(h, SHM_ERR_CORRUPT, "journal admission or recovery failed");
    if (!write) return run(h, args, argc);
    for (;;)
    {
        if (mredis_resync_mapping(h) != SHM_OK) return reply_error(h, SHM_ERR, "journal mapping refresh failed");
        JournalView v;
        if (journal_view_open(&v, h)) return reply_error(h, SHM_ERR, "private journal view unavailable");
        s_replyObject *private_reply = run(&v.h, args, argc);
        journal_view_stop(&v);
        int rc = v.failed ? -1 : 0;
        uint64_t missing = v.h.journal_requested;
        s_replyObject *reply = rc ? NULL : copy_reply(h, private_reply);
        reply_free(private_reply);
        if (reply && reply->type != REPLY_ERROR)
        {
            rc = publish(&v);
            if (!rc && v.h.journal_allocated) mredis_check_file_growth(h);
        }
        journal_view_close(&v);
        if (rc || !reply)
        {
            reply_free(reply);
            return reply_error(h, SHM_ERR, "journal execution or publication failed");
        }
        if (!missing || h->backend != MREDIS_BACKEND_FILE || reply->type != REPLY_ERROR) return reply;
        if (reply->integer != SHM_ERR_NOMEM) return reply;
        uint64_t current = atomic_load(&h->size);
        uint32_t step = core_mredis_hdr(h)->grow_step_pct;
        __uint128_t growth = (__uint128_t)current * (step ? step : 50) / 100;
        if (growth > h->reserve_size - current) return reply;
        uint64_t add = (uint64_t)growth;
        if (add < missing && missing <= INT64_MAX - 65536) add = missing + 65536;
        if (add > h->reserve_size - current || mredis_grow(h, current + add) != SHM_OK) return reply;
        reply_free(reply);
    }
}
