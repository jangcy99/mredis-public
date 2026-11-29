#include "mredis_command.h"
#include "cmd_dispatch.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <string.h>
#include <sys/file.h>
#include <unistd.h>
#include <strings.h>

static int decimal_digits(const string_t *arg, size_t start, uint64_t limit, uint64_t *out)
{
    if (!arg->ptr || start >= arg->len) return SHM_ERR_PARSE;
    uint64_t value = 0;
    for (size_t i = start; i < arg->len; i++)
    {
        unsigned digit = (unsigned char)arg->ptr[i] - (unsigned)'0';
        if (digit > 9 || value > (limit - digit) / 10) return SHM_ERR_PARSE;
        value = value * 10 + digit;
    }
    *out = value;
    return SHM_OK;
}

int mredis_arg_u64(const string_t *arg, uint64_t *out)
{
    size_t start = arg->ptr && arg->len && arg->ptr[0] == '+';
    return decimal_digits(arg, start, UINT64_MAX, out);
}

int mredis_arg_i64(const string_t *arg, int64_t *out)
{
    int sign = arg->ptr && arg->len ? arg->ptr[0] : 0;
    uint64_t magnitude, limit = (uint64_t)INT64_MAX + (sign == '-');
    if (decimal_digits(arg, sign == '+' || sign == '-', limit, &magnitude) != SHM_OK) return SHM_ERR_PARSE;
    if (sign != '-') *out = (int64_t)magnitude;
    else if (magnitude == limit) *out = INT64_MIN;
    else *out = -(int64_t)magnitude;
    return SHM_OK;
}

int mredis_arg_limit(string_t *args[], uint32_t argc, int64_t *offset, int64_t *count)
{
    if (argc == 4) return SHM_OK;
    if (argc != 7 || args[4]->len != 5 || strncasecmp(args[4]->ptr, "LIMIT", 5) ||
        mredis_arg_i64(args[5], offset) || mredis_arg_i64(args[6], count)) return SHM_ERR_PARSE;
    return SHM_OK;
}

s_replyObject *mredisCommandArgv(MRedisHandle *h, int argc,
                                 const char *const argv[], const size_t lengths[])
{
    if (!h || !argv || argc <= 0 || argc > 1024) return reply_error(h, SHM_ERR_INVAL, "invalid direct command arguments");
    string_t **args = calloc(argc, sizeof(*args));
    if (!args) return reply_error(h, SHM_ERR_NOMEM, "direct argument allocation failed");
    s_replyObject *result = NULL;
    for (int i = 0; i < argc; i++)
    {
        if (!argv[i])
        {
            result = reply_error(h, SHM_ERR_INVAL, "NULL command argument");
            break;
        }
        size_t n = lengths ? lengths[i] : strlen(argv[i]);
        if (n > UINT32_MAX || (i == 0 && (!n || n > 64 || memchr(argv[i], 0, n))))
        {
            result = reply_error(h, SHM_ERR_INVAL, "invalid argument length");
            break;
        }
        args[i] = string_new(argv[i], (uint32_t)n);
        if (!args[i])
        {
            result = reply_error(h, SHM_ERR_NOMEM, "direct argument allocation failed");
            break;
        }
    }
    if (!result) result = cmd_dispatch(h, args, argc);
    for (int i = 0; i < argc; i++)
        string_del(args[i]);
    free(args);
    return result;
}

typedef struct
{
    char *data;
    size_t size, capacity;
} CommandArgument;

static int argument_append(CommandArgument *arg, const void *data, size_t size)
{
    if ((!data && size) || size > 8 * 1024 * 1024 || arg->size > 8 * 1024 * 1024 - size) return -1;
    size_t needed = arg->size + size + 1;
    if (needed > arg->capacity)
    {
        size_t capacity = arg->capacity ? arg->capacity : 64;
        while (capacity < needed)
            capacity *= 2;
        char *next = realloc(arg->data, capacity);
        if (!next) return -1;
        arg->data = next;
        arg->capacity = capacity;
    }
    if (size) memcpy(arg->data + arg->size, data, size);
    arg->size += size;
    arg->data[arg->size] = 0;
    return 0;
}

/* Validate the conversion before calling libc: reject %n, pointers, stars and
 * positional operands. Consume precisely the promoted numeric type. */
static int number_append(CommandArgument *arg, const char **cursor, va_list *ap)
{
    const char *start = *cursor, *p = start + 1;
    while (*p && strchr("#0- +", *p))
        p++;
    size_t width = 0;
    while (*p >= '0' && *p <= '9')
    {
        width = width * 10 + (unsigned)(*p++ - '0');
        if (width > 8 * 1024 * 1024) return -1;
    }
    if (*p == '.')
    {
        p++;
        size_t precision = 0;
        while (*p >= '0' && *p <= '9')
        {
            precision = precision * 10 + (unsigned)(*p++ - '0');
            if (precision > 8 * 1024 * 1024) return -1;
        }
    }
    int length = 0;
    if (*p == 'h')
    {
        p++;
        if (*p == 'h') p++;
    }
    else if (*p == 'l')
    {
        length = 1;
        p++;
        if (*p == 'l')
        {
            length = 2;
            p++;
        }
    }
    if (!*p || !strchr("diouxXeEfFgGaA", *p) || p - start >= 63) return -1;
    int floating = strchr("eEfFgGaA", *p) != NULL;
    if (floating && (length == 2 || memchr(start, 'h', (size_t)(p - start)))) return -1;
    char spec[64];
    size_t count = (size_t)(p - start + 1);
    memcpy(spec, start, count);
    spec[count] = 0;
    va_list copy;
    va_copy(copy, *ap);
    int size = vsnprintf(NULL, 0, spec, copy);
    va_end(copy);
    if (size < 0 || size > 8 * 1024 * 1024) return -1;
    char *value = malloc((size_t)size + 1);
    if (!value) return -1;
    va_copy(copy, *ap);
    int actual = vsnprintf(value, (size_t)size + 1, spec, copy);
    va_end(copy);
    if (floating) (void)va_arg(*ap, double);
    else if (*p == 'd' || *p == 'i')
    {
        if (length == 2) (void)va_arg(*ap, long long);
        else if (length == 1) (void)va_arg(*ap, long);
        else
            (void)va_arg(*ap, int);
    }
    else
    {
        if (length == 2) (void)va_arg(*ap, unsigned long long);
        else if (length == 1) (void)va_arg(*ap, unsigned long);
        else
            (void)va_arg(*ap, unsigned int);
    }
    int rc = actual == size ? argument_append(arg, value, (size_t)size) : -1;
    free(value);
    *cursor = p;
    return rc;
}

s_replyObject *mredisvCommand(MRedisHandle *h, const char *format, va_list input)
{
    if (!h || !format) return reply_error(h, SHM_ERR_INVAL, "invalid direct command format");
    CommandArgument *args = calloc(1024, sizeof(*args));
    if (!args) return reply_error(h, SHM_ERR_NOMEM, "command format allocation failed");
    va_list ap;
    va_copy(ap, input);
    int argc = 0, touched = 0, failed = 0;
    for (const char *p = format; *p && !failed; p++)
    {
        if (*p == ' ')
        {
            if (touched)
            {
                argc++;
                touched = 0;
            }
            continue;
        }
        if (argc == 1024)
        {
            failed = 1;
            break;
        }
        touched = 1;
        if (*p != '%' || !p[1]) failed = argument_append(&args[argc], p, 1);
        else if (p[1] == '%')
        {
            failed = argument_append(&args[argc], p++, 1);
        }
        else if (p[1] == 's' || p[1] == 'b')
        {
            char conversion = *++p;
            const char *value = va_arg(ap, const char *);
            size_t size = conversion == 'b' ? va_arg(ap, size_t) : (value ? strlen(value) : 0);
            failed = !value && (conversion == 's' || size) ? -1 : argument_append(&args[argc], value, size);
        }
        else
            failed = number_append(&args[argc], &p, &ap);
    }
    va_end(ap);
    if (touched && !failed) argc++;
    s_replyObject *reply;
    if (failed || !argc) reply = reply_error(h, SHM_ERR_INVAL, "invalid or oversized direct command format");
    else
    {
        const char *argv[1024];
        size_t lengths[1024];
        for (int i = 0; i < argc; i++)
        {
            argv[i] = args[i].data;
            lengths[i] = args[i].size;
        }
        reply = mredisCommandArgv(h, argc, argv, lengths);
    }
    for (int i = 0; i < 1024; i++)
        free(args[i].data);
    free(args);
    return reply;
}

s_replyObject *mredisCommand(MRedisHandle *h, const char *format, ...)
{
    va_list ap;
    va_start(ap, format);
    s_replyObject *reply = mredisvCommand(h, format, ap);
    va_end(ap);
    return reply;
}
MRedisHandle *mredisOpenLocal(const char *path, int create_missing,
                              uint64_t bytes, uint32_t buckets)
{
    if (!path || path[0] != '/' || !path[1])
    {
        errno = EINVAL;
        return NULL;
    }
    int backend = strchr(path + 1, '/') ? MREDIS_BACKEND_FILE : MREDIS_BACKEND_SHM;
    if (!create_missing) return mredis_open(path, backend);
    uint64_t hash = UINT64_C(14695981039346656037);
    for (const unsigned char *p = (const unsigned char *)path; *p; p++)
        hash = (hash ^ *p) * UINT64_C(1099511628211);
    char lockpath[128];
    snprintf(lockpath, sizeof lockpath, "/tmp/mredis-create-%lu-%016llx.lock",
             (unsigned long)getuid(), (unsigned long long)hash);
    int fd = open(lockpath, O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) return NULL;
    if (flock(fd, LOCK_EX))
    {
        close(fd);
        return NULL;
    }
    MRedisHandle *h = mredis_open(path, backend);
    /* mredis_open reports a missing store through errno=ENOENT. Never replace
     * an existing invalid store, even when create_missing is requested. */
    if (!h && errno == ENOENT) h = mredis_create(path, bytes ? bytes : 64 * 1024 * 1024, buckets ? buckets : 4096, backend);
    int saved = errno;
    flock(fd, LOCK_UN);
    close(fd);
    errno = saved;
    return h;
}
