#include <limits.h>
#include "mredis_types.h"

/* Nonmoving output blocks. Individual replies hold leases; a block is reset
 * only once all its views are released. There is no buffer free/realloc here. */
struct MRedisOutputBlock
{
    struct MRedisOutputBlock *next;
    size_t capacity, used, leases;
    max_align_t alignment;
    unsigned char data[];
};
static void *allocate_output(MRedisHandle *h, size_t size, MRedisOutputBlock **lease)
{
    *lease = NULL;
    if (!h) return calloc(1, size ? size : 1); /* standalone compatibility helper */
    size_t alignment = _Alignof(max_align_t);
    if (size > SIZE_MAX - alignment + 1) return NULL;
    size = (size + alignment - 1) / alignment * alignment;
    if (!size) size = alignment;
    pthread_mutex_lock(&h->out_lock);
    MRedisOutputBlock *b;
    for (b = h->out_blocks; b; b = b->next)
    {
        if (!b->leases) b->used = 0;
        if (b->capacity - b->used >= size) break;
    }
    if (!b)
    {
        /* Large range replies otherwise create hundreds of 4KB blocks and
         * repeatedly scan full blocks under out_lock. Grow to 64KB, keeping
         * existing blocks nonmoving so outstanding reply leases stay valid. */
        size_t capacity = h->out_capacity < 65536 ? h->out_capacity : 65536;
        if (capacity < 4096) capacity = 4096;
        if (capacity < size) capacity = size;
        if (capacity > SIZE_MAX - sizeof(*b))
        {
            pthread_mutex_unlock(&h->out_lock);
            return NULL;
        }
        b = malloc(sizeof(*b) + capacity);
        if (!b)
        {
            pthread_mutex_unlock(&h->out_lock);
            return NULL;
        }
        b->capacity = capacity;
        b->used = b->leases = 0;
        b->next = h->out_blocks;
        h->out_blocks = b;
        h->out_capacity += capacity;
        if (!h->outptr) h->outptr = (char *)b->data;
    }
    void *result = b->data + b->used;
    b->used += size;
    b->leases++;
    *lease = b;
    pthread_mutex_unlock(&h->out_lock);
    memset(result, 0, size);
    return result;
}
static void release_output(MRedisHandle *h, MRedisOutputBlock *b)
{
    if (!b) return;
    pthread_mutex_lock(&h->out_lock);
    if (b->leases && !--b->leases) b->used = 0;
    pthread_mutex_unlock(&h->out_lock);
}
void mredis_output_destroy(MRedisHandle *h)
{
    if (!h) return;
    MRedisOutputBlock *b = h->out_blocks;
    while (b)
    {
        MRedisOutputBlock *next = b->next;
        free(b);
        b = next;
    }
    h->out_blocks = NULL;
    h->outptr = NULL;
    h->out_capacity = 0;
    pthread_mutex_destroy(&h->out_lock);
}
static s_replyObject *make_reply(MRedisHandle *h, int type)
{
    s_replyObject *r = calloc(1, sizeof(*r));
    if (r)
    {
        r->type = type;
        r->owner = h;
    }
    return r;
}
s_replyObject *reply_string(MRedisHandle *h, const char *p, size_t len)
{
    if (len == SIZE_MAX || (len && !p)) return NULL;
    s_replyObject *r = make_reply(h, REPLY_STRING);
    if (!r) return NULL;
    r->ptr = allocate_output(h, len + 1, &r->storage);
    if (!r->ptr)
    {
        free(r);
        return NULL;
    }
    if (len) memcpy(r->ptr, p, len);
    ((char *)r->ptr)[len] = 0;
    r->len = len;
    return r;
}
s_replyObject *reply_status(MRedisHandle *h, const char *p, size_t n)
{
    s_replyObject *r = reply_string(h, p, n);
    if (r) r->type = REPLY_STATUS;
    return r;
}
s_replyObject *reply_ok(MRedisHandle *h)
{
    return reply_status(h, "OK", 2);
}
s_replyObject *reply_error(MRedisHandle *h, int code, const char *msg)
{
    const char *text = msg ? msg : "";
    if (!strncmp(text, "ERR ", 4)) text += 4;
    size_t n = strlen(text);
    if (n > SIZE_MAX - 5) return NULL;
    s_replyObject *r = make_reply(h, REPLY_ERROR);
    if (!r) return NULL;
    r->ptr = allocate_output(h, n + 5, &r->storage);
    if (!r->ptr)
    {
        free(r);
        return NULL;
    }
    memcpy(r->ptr, "ERR ", 4);
    memcpy((char *)r->ptr + 4, text, n + 1);
    r->len = n + 4;
    r->integer = code;
    return r;
}
s_replyObject *reply_array(MRedisHandle *h, size_t cap)
{
    if (cap > SIZE_MAX / sizeof(s_replyObject *)) return NULL;
    s_replyObject *r = make_reply(h, REPLY_ARRAY);
    if (!r) return NULL;
    if (cap)
    {
        r->element = allocate_output(h, cap * sizeof(*r->element), &r->storage);
        if (!r->element)
        {
            free(r);
            return NULL;
        }
    }
    r->ptr = r->element;
    r->capacity = cap;
    return r;
}
s_replyObject *reply_nil(MRedisHandle *h)
{
    return make_reply(h, REPLY_NIL);
}
s_replyObject *reply_integer(MRedisHandle *h, int64_t n)
{
    s_replyObject *r = make_reply(h, REPLY_INTEGER);
    if (r) r->integer = n;
    return r;
}
s_replyObject *reply_double(MRedisHandle *h, double n)
{
    s_replyObject *r = make_reply(h, REPLY_DOUBLE);
    if (r) r->dval = n;
    return r;
}
int reply_array_append(s_replyObject *a, s_replyObject *child)
{
    if (!a || a->type != REPLY_ARRAY || !child) return SHM_ERR_INVAL;
    if (a->elements == a->capacity)
    {
        if (a->capacity > SIZE_MAX / 2 / sizeof(*a->element)) return SHM_ERR_OVERFLOW;
        size_t cap = a->capacity ? a->capacity * 2 : 4;
        MRedisOutputBlock *lease;
        s_replyObject **data = allocate_output(a->owner, cap * sizeof(*data), &lease);
        if (!data) return SHM_ERR_NOMEM;
        if (a->elements) memcpy(data, a->element, a->elements * sizeof(*data));
        if (a->owner) release_output(a->owner, a->storage);
        else
            free(a->element);
        a->element = data;
        a->ptr = data;
        a->capacity = cap;
        a->storage = lease;
    }
    a->element[a->elements++] = child;
    return SHM_OK;
}
void reply_free(s_replyObject *r)
{
    if (!r) return;
    if (r->type == REPLY_ARRAY)
    {
        for (size_t i = 0; i < r->elements; i++)
            reply_free(r->element[i]);
        if (!r->owner) free(r->element);
    }
    else if (!r->owner) free(r->ptr);
    if (r->owner) release_output(r->owner, r->storage);
    free(r); /* descriptor only; handle buffers are retained */
}
