#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <signal.h>
#include "journal_view.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <unistd.h>
#include "mredis_core.h"
#include "mredis_command.h"
#include "hash_field_dict.h"
#include "rdb.h"

int64_t mredis_salvage(const char *source, MRedisHandle *dst, int *partial);

#define DEFAULT_SIZE (256ULL << 20)
#define DEFAULT_HASH_COUNT 256U

static void usage(FILE *out)
{
    fprintf(out,
            "mredismgr - mredis storage management (format v%u)\n"
            "Usage:\n"
            "  mredismgr create [--journal] [--shm|--file] NAME [SIZE] [HASH_COUNT]\n"
            "  mredismgr delete [--shm|--file] NAME\n"
            "  mredismgr status [--shm|--file] NAME\n"
            "  mredismgr restore --rdb SNAPSHOT --file NEW_FILE\n"
            "  mredismgr upgrade --offline V7_FILE --file NEW_FILE\n"
            "  mredismgr salvage --offline SNAPSHOT --file NEW_FILE\n"
            "  mredismgr migrate [--shm|--file] --offline NAME\n"
            "  mredismgr --run [--shm|--file] NAME COMMAND [ARG ...]\n"
            "  mredismgr [--shm|--file] NAME --run COMMAND [ARG ...]\n"
            "  mredismgr --help\n\n"
            "Default backend: SHM. SHM names: /name (no additional slash).\n"
            "FILE names: filesystem paths. SIZE: bytes or K/M/G/T suffix\n"
            "(powers of 1024); default 256M, minimum 16M. HASH_COUNT: decimal\n"
            "or 0x hexadecimal; default 256. Existing stores are never overwritten.\n"
            "status is read-only; counters are an approximate live snapshot.\n"
            "--run opens an existing local store and executes one command.\n"
            "Use separate arguments or one quoted command, e.g. \"INFO MEMORY\".\n"
            "Replies print as text, arrays one element per line; errors use stderr.\n"
            "delete unlinks the store; stop its users first. Open mappings survive\n"
            "until closed.\n"
            "migrate interns legacy HASH names in place; stop ALL clients and\n"
            "back up the store first. --offline acknowledges this requirement.\n"
            "Exit codes: 0 success, 1 operation failed, 2 usage error, 3 partial salvage.\n",
            MREDIS_FORMAT_VERSION);
}

static int parse_number(const char *text, int size_arg, uint64_t *result)
{
    if (!text || !isdigit((unsigned char)text[0])) return -1;
    int base = !size_arg && text[0] == '0' && (text[1] == 'x' || text[1] == 'X') ? 16 : 10;
    char *end = NULL;
    errno = 0;
    unsigned long long value = strtoull(text, &end, base);
    if (errno || end == text) return -1;
    unsigned shift = 0;
    if (*end)
    {
        if (!size_arg || end[1]) return -1;
        switch (toupper((unsigned char)*end))
        {
        case 'K':
            shift = 10;
            break;
        case 'M':
            shift = 20;
            break;
        case 'G':
            shift = 30;
            break;
        case 'T':
            shift = 40;
            break;
        default:
            return -1;
        }
    }
    if (!value || value > (UINT64_MAX >> shift)) return -1;
    *result = (uint64_t)value << shift;
    return 0;
}

#define RUN_MAX_ARGS 1024
typedef struct
{
    char *text;
    const char *args[RUN_MAX_ARGS];
    size_t lengths[RUN_MAX_ARGS];
    int count;
} RunCommand;

static int hex_digit(unsigned char c)
{
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

/* Parse only a single command-string argument. Multiple shell arguments are
 * passed literally. Never treat user text as a printf format or shell code. */
static int split_command(const char *input, RunCommand *cmd)
{
    cmd->text = malloc(strlen(input) + 1);
    if (!cmd->text) return 1;
    char *out = cmd->text;
    const unsigned char *p = (const unsigned char *)input;
    while (*p)
    {
        while (isspace(*p)) p++;
        if (!*p) break;
        if (cmd->count == RUN_MAX_ARGS) return 2;
        char *start = out;
        unsigned char quote = 0;
        while (*p && (quote || !isspace(*p)))
        {
            unsigned char ch = *p++;
            if ((ch == '\'' || ch == '"') && (!quote || quote == ch))
            {
                quote = quote ? 0 : ch;
                continue;
            }
            if (ch == '\\' && quote != '\'')
            {
                if (!*p) return 2;
                ch = *p++;
                if (ch == 'n') ch = '\n';
                else if (ch == 'r') ch = '\r';
                else if (ch == 't') ch = '\t';
                else if (ch == 'b') ch = '\b';
                else if (ch == 'a') ch = '\a';
                else if (ch == 'x')
                {
                    if (!p[0] || !p[1]) return 2;
                    int high = hex_digit(p[0]);
                    int low = hex_digit(p[1]);
                    if (high < 0 || low < 0) return 2;
                    ch = (unsigned char)(high * 16 + low);
                    p += 2;
                }
            }
            *out++ = (char)ch;
        }
        if (quote) return 2;
        cmd->args[cmd->count] = start;
        cmd->lengths[cmd->count++] = (size_t)(out - start);
        *out++ = 0;
    }
    return cmd->count ? 0 : 2;
}

static int print_command_reply(const s_replyObject *reply)
{
    if (!reply) return 1;
    int rc = 0;
    switch (reply->type)
    {
    case REPLY_ARRAY:
        for (size_t i = 0; i < reply->elements; i++)
            if (print_command_reply(reply->element[i])) rc = 1;
        return rc;
    case REPLY_NIL:
        return puts("(nil)") == EOF;
    case REPLY_INTEGER:
        return printf("%" PRId64 "\n", reply->integer) < 0;
    case REPLY_DOUBLE:
        return printf("%.17g\n", reply->dval) < 0;
    case REPLY_ERROR:
    case REPLY_STATUS:
    case REPLY_STRING:
    {
        FILE *out = reply->type == REPLY_ERROR ? stderr : stdout;
        if (reply->len && fwrite(reply->ptr, 1, reply->len, out) != reply->len) rc = 1;
        if (!reply->len || ((const char *)reply->ptr)[reply->len - 1] != '\n') if (fputc('\n', out) == EOF) rc = 1;
        return reply->type == REPLY_ERROR ? 1 : rc;
    }
    default:
        fprintf(stderr, "mredismgr: unsupported reply type %d\n", reply->type);
        return 1;
    }
}

static int valid_name(const char *name, int backend)
{
    return *name && (backend == MREDIS_BACKEND_FILE ||
           (name[0] == '/' && name[1] && !strchr(name + 1, '/') && strlen(name + 1) <= NAME_MAX));
}

static int run_command(int argc, char *argv[])
{
    int prefix = !strcmp(argv[1], "--run");
    int i = prefix ? 2 : 1;
    int backend = MREDIS_BACKEND_SHM;
    if (i < argc && (!strcmp(argv[i], "--file") || !strcmp(argv[i], "--shm")))
    {
        backend = !strcmp(argv[i], "--file") ? MREDIS_BACKEND_FILE : MREDIS_BACKEND_SHM;
        i++;
    }
    if (i >= argc || !strncmp(argv[i], "--", 2) || !valid_name(argv[i], backend)) goto invalid;
    const char *name = argv[i++];
    if (!prefix)
    {
        if (i >= argc || strcmp(argv[i], "--run")) goto invalid;
        i++;
    }
    if (i < argc && !strcmp(argv[i], "--")) i++;
    if (i >= argc || argc - i > RUN_MAX_ARGS) goto invalid;
    RunCommand cmd = {0};
    int rc = 0;
    if (argc - i == 1) rc = split_command(argv[i], &cmd);
    else for (; i < argc; i++)
    {
        cmd.args[cmd.count] = argv[i];
        cmd.lengths[cmd.count++] = strlen(argv[i]);
    }
    if (!rc && (!cmd.lengths[0] || cmd.lengths[0] > 64 || memchr(cmd.args[0], 0, cmd.lengths[0]))) rc = 2;
    if (rc)
    {
        free(cmd.text);
        if (rc == 2) goto invalid;
        fprintf(stderr, "mredismgr: cannot allocate command arguments\n");
        return 1;
    }
    mredis_set_debug_level(DBG_ERROR);
    MRedisHandle *h = mredis_open(name, backend);
    if (!h)
    {
        fprintf(stderr, "mredismgr: cannot open existing %s store %s\n", backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM", name);
        free(cmd.text);
        return 1;
    }
    s_replyObject *reply = mredisCommandArgv(h, cmd.count, cmd.args, cmd.lengths);
    free(cmd.text);
    if (!reply) fprintf(stderr, "mredismgr: command returned no reply\n");
    rc = print_command_reply(reply);
    reply_free(reply);
    mredis_close(h);
    if (fflush(stdout) == EOF || ferror(stdout))
    {
        fprintf(stderr, "mredismgr: cannot write command output\n");
        rc = 1;
    }
    if (fflush(stderr) == EOF || ferror(stderr)) rc = 1;
    return rc;
invalid:
    fprintf(stderr, "mredismgr: invalid --run arguments or command quoting\n");
    usage(stderr);
    return 2;
}

static uint64_t align8(uint64_t value)
{
    return (value + 7ULL) & ~7ULL;
}

/* Inspect headers without writable mappings, heap traversal or lock recovery. */
static int read_store(int fd, int backend, MRedisHeader *header, HeapHeader *heap, struct stat *st)
{
    if (fstat(fd, st) < 0) return -1;
    if (!S_ISREG(st->st_mode) || st->st_size < (off_t)sizeof(*header)) goto invalid;
    if (pread(fd, header, sizeof(*header), 0) != (ssize_t)sizeof(*header)) goto invalid;
    uint64_t bucket_offset = align8(sizeof(*header));
    uint64_t heap_offset = align8(bucket_offset + (uint64_t)header->hash_table_size * sizeof(BucketEntry));
    uint64_t heap_start = align8(heap_offset + sizeof(*heap));
    if (header->initialized != 1 || (header->version != 6 && header->version != MREDIS_FORMAT_VERSION && header->version != MREDIS_JOURNAL_VERSION) || header->backend != (uint32_t)backend || !header->hash_table_size || header->bucket_offset != bucket_offset || header->heap_header_offset != heap_offset || header->mredis_size < heap_start + BLK_OVERHEAD + HEAP_MIN_BLOCK || header->mredis_size > (uint64_t)st->st_size) goto invalid;
    if (header->version >= MREDIS_FORMAT_VERSION && (!header->pad || (uint64_t)header->pad + sizeof(HashFieldDictionary) > (uint64_t)st->st_size)) goto invalid;
    if (header->version == MREDIS_JOURNAL_VERSION && (header->journal_epoch & 1)) return 0;
    if (pread(fd, heap, sizeof(*heap), (off_t)heap_offset) != (ssize_t)sizeof(*heap)) goto invalid;
    uint64_t size = heap_rebuild_pending(heap) ? heap->heap_size & ~HEAP_REBUILD_PENDING : heap->heap_size;
    if (heap->heap_start != heap_start || size < BLK_OVERHEAD + HEAP_MIN_BLOCK || size > (uint64_t)st->st_size - heap_start) goto invalid;
    return 0;

invalid:
    errno = EINVAL;
    return -1;
}

static int inspect_or_delete(const char *name, int backend, int deleting)
{
    int fd = backend == MREDIS_BACKEND_FILE
                 ? open(name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)
                 : shm_open(name, O_RDONLY | O_CLOEXEC, 0);
    if (fd < 0)
    {
        fprintf(stderr, "mredismgr: cannot open %s: %s\n", name, strerror(errno));
        return 1;
    }
    MRedisHeader header;
    HeapHeader heap;
    struct stat st;
    if (read_store(fd, backend, &header, &heap, &st) < 0)
    {
        fprintf(stderr, "mredismgr: invalid, incomplete or unsupported store %s: %s\n", name, strerror(errno));
        close(fd);
        return 1;
    }
    close(fd);
    if (deleting)
    {
        int rc = backend == MREDIS_BACKEND_FILE ? unlink(name) : shm_unlink(name);
        if (rc < 0)
        {
            fprintf(stderr, "mredismgr: cannot delete %s: %s\n", name, strerror(errno));
            return 1;
        }
        printf("deleted backend=%s name=%s\n", backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM", name);
        return 0;
    }
    if (header.version == MREDIS_JOURNAL_VERSION && (header.journal_epoch & 1))
    {
        printf("name=%s\nstate=journal_replay_pending\nformat_version=%u\n", name, header.version);
        return 0;
    }
    if (heap_rebuild_pending(&heap))
    {
        printf("name=%s\nstate=heap_recovery_pending\n", name);
        return 0;
    }
    uint64_t free_bytes = heap.used_bytes <= heap.heap_size ? heap.heap_size - heap.used_bytes : 0;
    printf("name=%s\nbackend=%s\nstate=ready\nformat_version=%u\n"
           "size_bytes=%" PRIu64 "\nphysical_size_bytes=%" PRIu64 "\nhash_count=%u\n"
           "heap_bytes=%" PRIu64 "\nused_bytes=%" PRIu64 "\nfree_bytes=%" PRIu64 "\n"
           "heap_usage_pct=%.2f\nalloc_count=%" PRIu64 "\nfree_count=%" PRIu64 "\n"
           "auto_grow=%s\ngrow_threshold_pct=%u\ngrow_step_pct=%u\n",
           name, backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM", header.version,
           header.mredis_size, (uint64_t)st.st_size, header.hash_table_size,
           heap.heap_size, heap.used_bytes, free_bytes,
           100.0 * (double)heap.used_bytes / (double)heap.heap_size,
           heap.total_alloc, heap.total_free,
           backend == MREDIS_BACKEND_FILE ? "yes" : "no",
           header.grow_threshold_pct, header.grow_step_pct);
    return 0;
}

/* An offline lease pins the source for the entire copy. Publish only after
 * checking the destination with the v8 engine on this host. */
static MRedisHandle *upgrade_copy(const char *src, const char *dst)
{
    int in = open(src, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (in < 0) return NULL;
    MRedisHandle *h = NULL;
    struct sigaction ignore = {.sa_handler = SIG_IGN}, previous;
    sigemptyset(&ignore.sa_mask);
    if (sigaction(SIGIO, &ignore, &previous))
    {
        close(in);
        return NULL;
    }
    int out = -1;
    MRedisHeader hdr;
    HeapHeader heap;
    struct stat st;
    if (fcntl(in, F_SETLEASE, F_RDLCK) || read_store(in, MREDIS_BACKEND_FILE, &hdr, &heap, &st) ||
        hdr.version != MREDIS_FORMAT_VERSION || hdr.mredis_size != (uint64_t)st.st_size) goto done;
    out = open(dst, O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
    if (out < 0) goto done;
    unsigned char buf[65536];
    for (off_t pos = 0; pos < st.st_size; )
    {
        size_t bytes = st.st_size - pos < (off_t)sizeof(buf) ? (size_t)(st.st_size - pos) : sizeof(buf);
        ssize_t n = pread(in, buf, bytes, pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0 || pwrite(out, buf, n, pos) != n) goto done;
        pos += n;
    }
    uint32_t epoch = 0, version = MREDIS_JOURNAL_VERSION;
    if (fcntl(in, F_GETLEASE) != F_RDLCK ||
        pwrite(out, &epoch, sizeof(epoch), offsetof(MRedisHeader, journal_epoch)) != sizeof(epoch) ||
        pwrite(out, &version, sizeof(version), offsetof(MRedisHeader, version)) != sizeof(version)) goto done;
    h = mredis_open(dst, MREDIS_BACKEND_FILE);
    if (h && journal_view_probe(h))
    {
        mredis_close_nosync(h);
        h = NULL;
    }
done:
    if (out >= 0) close(out);
    close(in);
    sigaction(SIGIO, &previous, NULL);
    return h;
}

/* Build under a private sibling directory. Only a verified, synced inode
 * can acquire the requested name, even when two restores race. */
static int restore_file(const char *snapshot, const char *dest, int salvage, int upgrade)
{
    char directory[PATH_MAX], work[PATH_MAX], store[PATH_MAX];
    if (!*dest || strlen(dest) >= sizeof(directory)) return 2;
    strcpy(directory, dest);
    char *slash = strrchr(directory, '/');
    if (!slash) strcpy(directory, ".");
    else if (slash == directory) slash[1] = 0;
    else *slash = 0;
    struct stat st;
    if (!lstat(dest, &st) || errno != ENOENT)
    {
        fprintf(stderr, "mredismgr: destination must be a new file\n");
        return 1;
    }
    if (snprintf(work, sizeof(work), "%s/.mredis-restore-XXXXXX", directory) >= (int)sizeof(work) ||
        strlen(work) + sizeof("/store") > sizeof(store)) return 2;
    int parent = open(directory, O_DIRECTORY | O_RDONLY | O_CLOEXEC);
    if (parent < 0) return 1;
    if (!mkdtemp(work))
    {
        close(parent);
        return 1;
    }
    strcpy(store, work);
    strcat(store, "/store");
    int result = 1;
    RdbHandle *rdb = (salvage || upgrade) ? NULL : rdb_open(snapshot);
    int partial = 0;
    mode_t original_mask = umask(0077);
    MRedisHandle *h = upgrade ? upgrade_copy(snapshot, store) : (salvage || rdb) ? mredis_create(store, 16ULL << 20, DEFAULT_HASH_COUNT, MREDIS_BACKEND_FILE) : NULL;
    umask(original_mask);
    if (!h) goto done;
    int64_t keys = upgrade ? 0 : salvage ? mredis_salvage(snapshot, h, &partial) : rdb_load_required(rdb, h);
    if (keys < 0 || mredis_heap_validate_integrity(h) != SHM_OK) goto done;
    s_replyObject *count = mredisCommand(h, "DBSIZE");
    int matched = count && count->type == REPLY_INTEGER && (upgrade || count->integer == keys);
    if (upgrade && matched) keys = count->integer;
    reply_free(count);
    if (!matched || mredis_sync(h, 0) != SHM_OK || fsync(h->fd) < 0) goto done;
    mredis_close_nosync(h);
    h = NULL;
    if (link(store, dest) < 0)
    {
        perror("mredismgr: publishing restored file");
        goto done;
    }
    if (fsync(parent) < 0)
    {
        perror("mredismgr: destination published but directory sync failed");
        goto done;
    }
    printf("restored_keys=%" PRId64 "\nfile=%s\n", keys, dest);
    result = partial ? 3 : 0;
done:
    if (h) mredis_close_nosync(h);
    if (rdb) rdb_close(rdb);
    unlink(store);
    rmdir(work);
    close(parent);
    return result;
}

int main(int argc, char *argv[])
{
    if (argc == 2 && (!strcmp(argv[1], "--help") || !strcmp(argv[1], "-h")))
    {
        usage(stdout);
        return 0;
    }
    if (argc < 3)
    {
        usage(stderr);
        return 2;
    }
    if (!strcmp(argv[1], "--run") || !strcmp(argv[1], "--file") || !strcmp(argv[1], "--shm") || !strcmp(argv[2], "--run")) return run_command(argc, argv);
    int salvage = !strcasecmp(argv[1], "salvage");
    int upgrade = !strcasecmp(argv[1], "upgrade");
    if (upgrade || salvage || !strcasecmp(argv[1], "restore"))
    {
        if (argc != 6 || strcmp(argv[2], (salvage || upgrade) ? "--offline" : "--rdb") || strcmp(argv[4], "--file")) goto usage_error;
        return restore_file(argv[3], argv[5], salvage, upgrade);
    }
    int creating = !strcasecmp(argv[1], "create");
    int deleting = !strcasecmp(argv[1], "delete");
    int migrating = !strcasecmp(argv[1], "migrate");
    if (!creating && !deleting && !migrating && strcasecmp(argv[1], "status"))
    {
        fprintf(stderr, "mredismgr: unknown operation: %s\n", argv[1]);
        usage(stderr);
        return 2;
    }
    int backend = MREDIS_BACKEND_SHM;
    int backend_set = 0;
    int offline = 0;
    int journal = 0;
    const char *args[3];
    int count = 0;
    for (int i = 2; i < argc; i++)
    {
        if (!strcmp(argv[i], "--file") || !strcmp(argv[i], "--shm"))
        {
            if (backend_set) goto usage_error;
            backend = !strcmp(argv[i], "--file") ? MREDIS_BACKEND_FILE : MREDIS_BACKEND_SHM;
            backend_set = 1;
        }
        else if (creating && !journal && !strcmp(argv[i], "--journal")) journal = 1;
        else if (!strcmp(argv[i], "--offline") && migrating && !offline)
        {
            offline = 1;
        }
        else
        {
            if (count == 3 || !strncmp(argv[i], "--", 2)) goto usage_error;
            args[count++] = argv[i];
        }
    }
    if (!count || (!creating && count != 1)) goto usage_error;
    const char *name = args[0];
    if (!valid_name(name, backend))
    {
        fprintf(stderr, "mredismgr: invalid name (SHM requires /name; FILE requires a path)\n");
        return 2;
    }
    if (migrating)
    {
        if (!offline) goto usage_error;
        if (inspect_or_delete(name, backend, 0)) return 1;
        MRedisHandle *h = mredis_open(name, backend);
        if (!h) return 1;
        if (flock(h->fd, LOCK_EX | LOCK_NB) < 0)
        {
            fprintf(stderr, "mredismgr: another migration owns the store\n");
            mredis_close(h);
            return 1;
        }
        uint64_t converted = 0;
        int rc = hash_fields_migrate(h, &converted);
        printf("converted_fields=%" PRIu64 "\nformat_version=%u\n", converted, core_mredis_hdr(h)->version);
        if (rc != SHM_OK) fprintf(stderr, "mredismgr: migration failed: %s; keep clients stopped; restore backup or retry\n", mredis_strerror(rc));
        mredis_close(h);
        return rc == SHM_OK ? 0 : 1;
    }
    if (!creating) return inspect_or_delete(name, backend, deleting);
    uint64_t size = DEFAULT_SIZE;
    uint64_t hash_count = DEFAULT_HASH_COUNT;
    if ((count > 1 && parse_number(args[1], 1, &size) < 0) || (count > 2 && parse_number(args[2], 0, &hash_count) < 0)) goto usage_error;
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0 || size < (16ULL << 20) || size > (uint64_t)INT64_MAX - (uint64_t)page_size || hash_count > UINT32_MAX) goto usage_error;
    size = (size + (uint64_t)page_size - 1) & ~((uint64_t)page_size - 1);
    uint64_t heap_start = align8(align8(sizeof(MRedisHeader)) + hash_count * sizeof(BucketEntry));
    heap_start = align8(heap_start + sizeof(HeapHeader));
    if (heap_start + BLK_OVERHEAD + HEAP_MIN_BLOCK > size)
    {
        fprintf(stderr, "mredismgr: SIZE is too small for HASH_COUNT and the heap\n");
        return 2;
    }
    mredis_set_debug_level(DBG_ERROR);
    MRedisHandle *h = mredis_create_format(name, size, (uint32_t)hash_count, backend, journal ? MREDIS_JOURNAL_VERSION : MREDIS_FORMAT_VERSION);
    if (!h)
    {
        fprintf(stderr, "mredismgr: create failed for %s (existing store, permissions, storage or memory)\n", name);
        return 1;
    }
    printf("created backend=%s name=%s size_bytes=%" PRIu64 " hash_count=%u format_version=%u\n",
           backend == MREDIS_BACKEND_FILE ? "FILE" : "SHM", name,
           h->size, core_mredis_hdr(h)->hash_table_size, core_mredis_hdr(h)->version);
    mredis_close(h);
    return 0;

usage_error:
    fprintf(stderr, "mredismgr: invalid arguments\n");
    usage(stderr);
    return 2;
}
