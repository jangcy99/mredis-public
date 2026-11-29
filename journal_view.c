/* Linux missing-page tracking. Copy only pages actually accessed by a command.
 * The private engine can acquire robust mutexes and split allocator blocks
 * without publishing any transient bytes or mutex ownership to other clients. */
#include <errno.h>
#include <fcntl.h>
#include <linux/userfaultfd.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include "journal_view.h"
#include "journal.h"

static void *page_server(void *arg)
{
    JournalView *v = arg;
    struct pollfd fds[] = {{v->faults, POLLIN, 0}, {v->stop, POLLIN, 0}};
    for (;;)
    {
        int rc = poll(fds, 2, -1);
        if (rc < 0 && errno == EINTR) continue;
        if (rc > 0 && fds[1].revents == POLLIN) break;
        if (rc <= 0 || fds[0].revents != POLLIN) goto failure;
        struct uffd_msg msg;
        ssize_t n = read(v->faults, &msg, sizeof(msg));
        if (n < 0 && (errno == EAGAIN || errno == EINTR)) continue;
        if (n != sizeof(msg) || msg.event != UFFD_EVENT_PAGEFAULT) goto failure;
        uintptr_t at = msg.arg.pagefault.address & ~(uintptr_t)(v->page_size - 1);
        uint64_t off = at - (uintptr_t)v->h.base;
        if (off > v->h.size - v->page_size) goto failure;
        struct uffdio_copy copy = {.dst = at, .src = (uintptr_t)v->source->base + off, .len = v->page_size};
        do
        {
            rc = ioctl(v->faults, UFFDIO_COPY, &copy);
        } while (rc < 0 && errno == EINTR);
        if (rc == 0)
        {
            v->pages[v->count++] = off;
            continue;
        }
        if (errno == EEXIST) continue;
        /* Cancel publication on kernel allocation failure. The faulting reader
         * can still finish on a private file-backed page at the same address. */
        v->failed = 1;
        if (mmap((void *)at, v->page_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_FIXED, v->source->fd, (off_t)off) == MAP_FAILED) break;
    }
    goto done;
failure:
    v->failed = 1;
done:
    /* Closing the last uffd releases pending faults. */
    close(v->faults);
    return NULL;
}

int journal_view_open(JournalView *v, MRedisHandle *source)
{
    memset(v, 0, sizeof(*v));
    v->source = source;
    v->faults = -1;
    v->stop = -1;
    long page = sysconf(_SC_PAGESIZE);
    uint64_t size = atomic_load(&core_mredis_hdr(source)->mredis_size);
    if (page <= 0 || !size || size > source->size || size % page) return -1;
    v->page_size = (size_t)page;
    v->h.size = size;
    v->h.reserve_size = size;
    v->h.fd = -1;
    v->h.backend = MREDIS_BACKEND_SHM;
    v->h.name = source->name;
    v->h.base = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (v->h.base == MAP_FAILED) return -1;
    /* The offset index reserves virtual space, physically consumed on demand. */
    v->pages = mmap(NULL, size / page * sizeof(*v->pages), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (v->pages == MAP_FAILED) goto fail;
    if (madvise(v->h.base, size, MADV_NOHUGEPAGE) < 0) goto fail;
    v->faults = syscall(SYS_userfaultfd, O_CLOEXEC | O_NONBLOCK);
    if (v->faults < 0) goto fail;
    struct uffdio_api api = {.api = UFFD_API};
    struct uffdio_register reg = {.range = {.start = (uintptr_t)v->h.base, .len = size}, .mode = UFFDIO_REGISTER_MODE_MISSING};
    if (ioctl(v->faults, UFFDIO_API, &api) < 0 || ioctl(v->faults, UFFDIO_REGISTER, &reg) < 0) goto fail;
    v->stop = eventfd(0, EFD_CLOEXEC);
    if (v->stop < 0 || pthread_mutex_init(&v->h.map_lock, NULL)) goto fail;
    if (pthread_mutex_init(&v->h.out_lock, NULL))
    {
        pthread_mutex_destroy(&v->h.map_lock);
        goto fail;
    }
    if (!pthread_create(&v->thread, NULL, page_server, v)) return 0;
    pthread_mutex_destroy(&v->h.out_lock);
    pthread_mutex_destroy(&v->h.map_lock);
fail:
    if (v->faults >= 0) close(v->faults);
    if (v->stop >= 0) close(v->stop);
    if (v->pages != MAP_FAILED) munmap(v->pages, size / page * sizeof(*v->pages));
    munmap(v->h.base, size);
    return -1;
}
void journal_view_stop(JournalView *v)
{
    uint64_t one = 1;
    while (write(v->stop, &one, sizeof(one)) < 0 && errno == EINTR)
    {
    }
    pthread_join(v->thread, NULL);
    close(v->stop);
}
extern void mredis_output_destroy(MRedisHandle *);
void journal_view_close(JournalView *v)
{
    mredis_output_destroy(&v->h);
    pthread_mutex_destroy(&v->h.map_lock);
    munmap(v->pages, v->h.size / v->page_size * sizeof(*v->pages));
    munmap(v->h.base, v->h.size);
}

/* Check both admission and first-page delivery before publishing a v8 store. */
int journal_view_probe(MRedisHandle *source)
{
    JOURNAL_GUARD(admission);
    if (journal_enter(source, &admission, 1)) return -1;
    JournalView view;
    if (journal_view_open(&view, source)) return -1;
    uint32_t version = ((volatile MRedisHeader *)view.h.base)->version;
    journal_view_stop(&view);
    int ok = !view.failed && version == MREDIS_JOURNAL_VERSION;
    journal_view_close(&view);
    return ok ? 0 : -1;
}
