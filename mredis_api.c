#include "mredis_types.h"
#include "include/mredis/mredis.h"

int mredisReplyType(const s_replyObject *reply)
{
    return reply ? reply->type : 0;
}

int64_t mredisReplyInteger(const s_replyObject *reply)
{
    return reply && (reply->type == REPLY_INTEGER || reply->type == REPLY_ERROR) ? reply->integer : 0;
}

double mredisReplyDouble(const s_replyObject *reply)
{
    return reply && reply->type == REPLY_DOUBLE ? reply->dval : 0;
}

const void *mredisReplyData(const s_replyObject *reply, size_t *length)
{
    if (length) *length = 0;
    if (!reply || (reply->type != REPLY_STRING && reply->type != REPLY_STATUS && reply->type != REPLY_ERROR)) return NULL;
    if (length) *length = reply->len;
    return reply->ptr;
}

size_t mredisReplyCount(const s_replyObject *reply)
{
    return reply && reply->type == REPLY_ARRAY ? reply->elements : 0;
}

const s_replyObject *mredisReplyElement(const s_replyObject *reply, size_t index)
{
    return reply && reply->type == REPLY_ARRAY && index < reply->elements ? reply->element[index] : NULL;
}
