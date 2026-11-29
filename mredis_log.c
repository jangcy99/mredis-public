#include "mredis_log.h"
#include "mredis_command.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

/* Immutable startup configuration; no handle or output pointer is cached. */
static pthread_once_t config_once = PTHREAD_ONCE_INIT;
static char log_file[PATH_MAX - 32], store[PATH_MAX], store_key[256];
static uint64_t max_bytes, keep_files, keep_days, slow_us, max_records;
static int slow_enabled;
static _Thread_local int recording;
static _Atomic uint64_t sequence;

static void diagnostic(const char *message)
{
    fprintf(stderr, "mredis logging: %s\n", message);
}

static uint64_t env_number(const char *name, uint64_t fallback, uint64_t minimum, uint64_t maximum)
{
    const char *value = getenv(name);
    if (!value) return fallback;
    uint64_t number = 0;
    if (!*value) goto invalid;
    for (const unsigned char *p = (const unsigned char *)value; *p; p++)
    {
        if (*p < '0' || *p > '9' || number > maximum / 10) goto invalid;
        number = number * 10 + (*p - '0');
        if (number > maximum) goto invalid;
    }
    if (number >= minimum) return number;
invalid:
    fprintf(stderr, "mredis logging: invalid %s; using default\n", name);
    return fallback;
}

static void env_text(const char *name, char *target, size_t capacity, const char *fallback)
{
    const char *value = getenv(name);
    if (!value) value = fallback;
    if (strlen(value) >= capacity)
    {
        fprintf(stderr, "mredis logging: %s too long; disabled\n", name);
        return;
    }
    memcpy(target, value, strlen(value) + 1);
}

static void configure(void)
{
    env_text("MREDIS_LOG_FILE", log_file, sizeof(log_file), "");
    env_text("MREDIS_SLOWLOG_STORE", store, sizeof(store), "");
    env_text("MREDIS_SLOWLOG_KEY", store_key, sizeof(store_key), "mredis:slowlog");
    if (*log_file && log_file[0] != '/')
    {
        diagnostic("MREDIS_LOG_FILE must be absolute; using stderr");
        *log_file = 0;
    }
    if (*store && (store[0] != '/' || !store[1] || !*store_key))
    {
        diagnostic("invalid slowlog store/key; store recording disabled");
        *store = 0;
    }
    max_bytes = env_number("MREDIS_LOG_MAX_BYTES", 10485760, 512, 1073741824);
    keep_files = env_number("MREDIS_LOG_BACKUPS", 7, 1, 100);
    keep_days = env_number("MREDIS_LOG_KEEP_DAYS", 7, 1, 3650);
    max_records = env_number("MREDIS_SLOWLOG_MAX_RECORDS", 1000, 1, 100000);
    /* Unset or -1 disables measurement; zero intentionally records every command. */
    const char *threshold = getenv("MREDIS_SLOWLOG_MS");
    slow_enabled = threshold && strcmp(threshold, "-1") != 0;
    slow_us = slow_enabled ? env_number("MREDIS_SLOWLOG_MS", 100, 0, 86400000) * 1000 : 0;
}

static int regular_open(const char *path)
{
    int fd = open(path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
    struct stat st;
    if (fd >= 0 && (fstat(fd, &st) || !S_ISREG(st.st_mode)))
    {
        close(fd);
        return -1;
    }
    return fd;
}

static int lock_path(const char *path)
{
    int fd = regular_open(path);
    if (fd < 0) return -1;
    while (flock(fd, LOCK_EX))
    {
        if (errno == EINTR) continue;
        close(fd);
        return -1;
    }
    return fd;
}

static void unlock_path(int fd)
{
    flock(fd, LOCK_UN);
    close(fd);
}

static int write_all(int fd, const char *data, size_t size)
{
    while (size)
    {
        ssize_t n = write(fd, data, size);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        data += n;
        size -= (size_t)n;
    }
    return 0;
}

/* All writers use the stable .lock inode, including across rename/rotation. */
static int append_file(const char *line, size_t length, time_t now)
{
    char path[PATH_MAX], older[PATH_MAX];
    snprintf(path, sizeof(path), "%s.lock", log_file);
    int guard = lock_path(path);
    if (guard < 0) return -1;
    int rc = -1;
    struct stat st, rotation;
    if (fstat(guard, &rotation))
    {
        unlock_path(guard);
        return -1;
    }
    uint64_t age = keep_days * 86400;
    for (uint64_t i = 1; i <= keep_files; i++)
    {
        snprintf(path, sizeof(path), "%s.%llu", log_file, (unsigned long long)i);
        if (!lstat(path, &st) && S_ISREG(st.st_mode) && now > st.st_mtime &&
            (uint64_t)(now - st.st_mtime) >= age) unlink(path);
    }
    int fd = regular_open(log_file);
    if (fd < 0) goto done;
    if (fstat(fd, &st))
    {
        close(fd);
        goto done;
    }
    /* Bound every individual file, even when configured smaller than a message. */
    if (length > max_bytes) length = (size_t)max_bytes;
    if (st.st_size > 0 && ((uint64_t)st.st_size + length > max_bytes ||
        (now > rotation.st_mtime && (uint64_t)(now - rotation.st_mtime) >= 86400)))
    {
        close(fd);
        snprintf(path, sizeof(path), "%s.%llu", log_file, (unsigned long long)keep_files);
        if (unlink(path) && errno != ENOENT) goto done;
        for (uint64_t i = keep_files; i > 1; i--)
        {
            snprintf(path, sizeof(path), "%s.%llu", log_file, (unsigned long long)(i - 1));
            snprintf(older, sizeof(older), "%s.%llu", log_file, (unsigned long long)i);
            if (rename(path, older) && errno != ENOENT) goto done;
        }
        snprintf(path, sizeof(path), "%s.1", log_file);
        if (rename(log_file, path)) goto done;
        if (now > st.st_mtime && (uint64_t)(now - st.st_mtime) >= age && unlink(path)) goto done;
        fd = regular_open(log_file);
        if (fd < 0) goto done;
        if (futimens(guard, NULL))
        {
            close(fd);
            goto done;
        }
    }
    if (length && line[length - 1] != '\n')
    {
        rc = write_all(fd, line, length - 1);
        if (!rc) rc = write_all(fd, "\n", 1);
    }
    else rc = write_all(fd, line, length);
    close(fd);
done:
    unlock_path(guard);
    return rc;
}

/* Wall-clock time for event ordering; elapsed time uses CLOCK_MONOTONIC. */
static void format_time(const struct timespec *now, char *stamp, size_t capacity)
{
    struct tm tm;
    localtime_r(&now->tv_sec, &tm);
    char date[32], zone[16];
    strftime(date, sizeof(date), "%Y-%m-%dT%H:%M:%S", &tm);
    strftime(zone, sizeof(zone), "%z", &tm);
    snprintf(stamp, capacity, "%s.%06u%s", date, (unsigned)(now->tv_nsec / 1000), zone);
}

void mredis_log_write(const char *level, const char *format, ...)
{
    int saved = errno;
    pthread_once(&config_once, configure);
    char message[3072], line[4096];
    va_list ap;
    va_start(ap, format);
    vsnprintf(message, sizeof(message), format, ap);
    va_end(ap);
    /* A single event occupies a single physical line. */
    for (char *p = message; *p; p++) if (*p == '\r' || *p == '\n') *p = ' ';
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    char stamp[64];
    format_time(&now, stamp, sizeof(stamp));
    int n = snprintf(line, sizeof(line), "%s pid=%ld tid=%ld [%s] %s\n", stamp,
                     (long)getpid(), (long)syscall(SYS_gettid), level, message);
    size_t length = n > 0 && (size_t)n < sizeof(line) ? (size_t)n : sizeof(line) - 1;
    if (!*log_file || append_file(line, length, now.tv_sec))
    {
        if (*log_file) diagnostic("file write/rotation failed; using stderr");
        flockfile(stderr);
        fwrite(line, 1, length, stderr);
        funlockfile(stderr);
    }
    errno = saved;
}

uint64_t mredis_slowlog_start(void)
{
    int saved = errno;
    pthread_once(&config_once, configure);
    uint64_t value = 0;
    struct timespec now;
    if (slow_enabled && !recording && !clock_gettime(CLOCK_MONOTONIC, &now))
        value = (uint64_t)now.tv_sec * 1000000000 + now.tv_nsec;
    errno = saved;
    return value;
}

static int command_ok(MRedisHandle *h, int argc, const char *const argv[])
{
    s_replyObject *reply = mredisCommandArgv(h, argc, argv, NULL);
    int ok = reply && reply->type != REPLY_ERROR;
    reply_free(reply);
    return ok;
}

static int append_store(const char *score, const char *json)
{
    uint64_t hash = UINT64_C(14695981039346656037);
    for (const unsigned char *p = (const unsigned char *)store; *p; p++)
        hash = (hash ^ *p) * UINT64_C(1099511628211);
    char lock[128];
    snprintf(lock, sizeof(lock), "/tmp/mredis-slowlog-%lu-%016llx.lock",
             (unsigned long)getuid(), (unsigned long long)hash);
    int guard = lock_path(lock);
    if (guard < 0) return -1;
    MRedisHandle *h = mredisOpenLocal(store, 0, 0, 0);
    int rc = -1;
    if (!h) goto done;
    const char *insert[] = {"LSET", store_key, score, json};
    if (!command_ok(h, 4, insert)) goto closed;
    const char *card[] = {"LCARD", store_key};
    s_replyObject *count = mredisCommandArgv(h, 2, card, NULL);
    if (count && count->type == REPLY_INTEGER)
    {
        uint64_t excess = count->integer > (int64_t)max_records ? (uint64_t)count->integer - max_records : 0;
        rc = 0;
        if (excess)
        {
            char amount[32];
            snprintf(amount, sizeof(amount), "%llu", (unsigned long long)excess);
            const char *trim[] = {"LPOPMIN", store_key, amount};
            if (!command_ok(h, 3, trim)) rc = -1;
        }
    }
    reply_free(count);
closed:
    mredis_close(h);
done:
    unlock_path(guard);
    return rc;
}

void mredis_slowlog_finish(uint64_t started, string_t *args[], uint32_t argc,
                           const s_replyObject *result)
{
    if (!started || recording) return;
    int saved = errno;
    struct timespec end, wall;
    if (clock_gettime(CLOCK_MONOTONIC, &end))
    {
        errno = saved;
        return;
    }
    uint64_t elapsed = ((uint64_t)end.tv_sec * 1000000000 + end.tv_nsec - started) / 1000;
    if (elapsed < slow_us) return;
    recording = 1;
    clock_gettime(CLOCK_REALTIME, &wall);
    char name[33] = "INVALID";
    if (args && argc && args[0] && args[0]->ptr)
    {
        size_t n = args[0]->len < 32 ? args[0]->len : 32;
        for (size_t i = 0; i < n; i++)
        {
            unsigned char c = (unsigned char)args[0]->ptr[i];
            name[i] = (c >= 'a' && c <= 'z') ? (char)(c - 'a' + 'A') :
                      ((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' ? (char)c : '_');
        }
        name[n] = 0;
    }
    char score[128], json[512], stamp[64];
    format_time(&wall, stamp, sizeof(stamp));
    uint64_t id = atomic_fetch_add(&sequence, 1);
    snprintf(score, sizeof(score), "%020llu-%09ld-%010ld-%010ld-%020llu",
             (unsigned long long)wall.tv_sec, wall.tv_nsec, (long)getpid(),
             (long)syscall(SYS_gettid), (unsigned long long)id);
    snprintf(json, sizeof(json), "{\"timestamp\":\"%s\",\"time_unix_ns\":\"%llu%09ld\",\"pid\":%ld,\"tid\":%ld,"
             "\"command\":\"%s\",\"argc\":%u,\"duration_us\":%llu,\"error\":%s}",
             stamp, (unsigned long long)wall.tv_sec, wall.tv_nsec, (long)getpid(),
             (long)syscall(SYS_gettid), name, argc, (unsigned long long)elapsed,
             !result || result->type == REPLY_ERROR ? "true" : "false");
    mredis_log_write("SLOW", "%s", json);
    if (*store && append_store(score, json)) mredis_log_write("WARN", "slowlog store append/trim failed; verify existing store and LSET key");
    recording = 0;
    errno = saved;
}
