#include <jni.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include "com_mredis_MRedis.h"
#include "mredis_command.h"
#include "include/mredis/mredis.h"
#include "hash_field_dict.h"
#include "subscribex.h"

JNIEXPORT jint JNICALL JNI_OnLoad(JavaVM *vm, void *reserved)
{
    (void)reserved;
    JNIEnv *env = NULL;
    if ((*vm)->GetEnv(vm, (void **)&env, JNI_VERSION_1_8) != JNI_OK) return JNI_ERR;
    if ((*env)->ExceptionCheck(env)) return JNI_ERR;
    return JNI_VERSION_1_8;
}
JNIEXPORT void JNICALL JNI_OnUnload(JavaVM *vm, void *reserved)
{
    (void)vm;
    (void)reserved;
    /* Java subscription owners retain the class until closed/thread exit. */
    mredisSubscribexShutdown();
}

static void fail(JNIEnv *env, const char *type, const char *message)
{
    if ((*env)->ExceptionCheck(env)) return;
    jclass cls = (*env)->FindClass(env, type);
    if (cls)
    {
        (*env)->ThrowNew(env, cls, message);
        (*env)->DeleteLocalRef(env, cls);
    }
}
static void system_error(JNIEnv *env, const char *operation)
{
    char message[256];
    snprintf(message, sizeof message, "%s failed (errno=%d: %s)", operation, errno, strerror(errno));
    fail(env, "java/lang/IllegalStateException", message);
}
static char *path_bytes(JNIEnv *env, jbyteArray input)
{
    if (!input)
    {
        fail(env, "java/lang/IllegalArgumentException", "null store path");
        return NULL;
    }
    jsize length = (*env)->GetArrayLength(env, input);
    if (length <= 0 || length > 1024 * 1024)
    {
        fail(env, "java/lang/IllegalArgumentException", "invalid store path length");
        return NULL;
    }
    char *path = malloc((size_t)length + 1);
    if (!path)
    {
        fail(env, "java/lang/OutOfMemoryError", "store path allocation failed");
        return NULL;
    }
    (*env)->GetByteArrayRegion(env, input, 0, length, (jbyte *)path);
    if ((*env)->ExceptionCheck(env) || memchr(path, 0, length))
    {
        free(path);
        fail(env, "java/lang/IllegalArgumentException", "NUL in store path");
        return NULL;
    }
    path[length] = 0;
    return path;
}

JNIEXPORT jlong JNICALL Java_com_mredis_MRedis_nativeOpen(JNIEnv *env, jclass cls, jbyteArray input, jint backend, jboolean create, jlong bytes, jint buckets)
{
    (void)cls;
    if (backend != MREDIS_BACKEND_SHM && backend != MREDIS_BACKEND_FILE)
    {
        fail(env, "java/lang/IllegalArgumentException", "invalid store backend");
        return 0;
    }
    if (create && (bytes < (16LL << 20) || bytes > INT64_MAX - 65536 || buckets <= 0 ||
                   (uint64_t)bytes < sizeof(MRedisHeader) + sizeof(HeapHeader) + 8192 + (uint64_t)buckets * sizeof(BucketEntry)))
    {
        fail(env, "java/lang/IllegalArgumentException", "invalid store size or hash count");
        return 0;
    }
    char *path = path_bytes(env, input);
    if (!path) return 0;
    MRedisHandle *handle = create ? mredis_create(path, (uint64_t)bytes, (uint32_t)buckets, backend) : mredis_open(path, backend);
    free(path);
    if (!handle) system_error(env, create ? "mredis_create" : "mredis_open");
    return (jlong)(intptr_t)handle;
}

JNIEXPORT void JNICALL Java_com_mredis_MRedis_nativeClose(JNIEnv *env, jclass cls, jlong pointer)
{
    (void)env;
    (void)cls;
    if (pointer) mredis_close((MRedisHandle *)(intptr_t)pointer);
}

JNIEXPORT void JNICALL Java_com_mredis_MRedis_nativeDestroy(JNIEnv *env, jclass cls, jbyteArray input, jint backend)
{
    (void)cls;
    if (backend != MREDIS_BACKEND_SHM && backend != MREDIS_BACKEND_FILE)
    {
        fail(env, "java/lang/IllegalArgumentException", "invalid store backend");
        return;
    }
    char *path = path_bytes(env, input);
    if (!path) return;
    int fd = backend == MREDIS_BACKEND_FILE ? open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW) : shm_open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW, 0);
    if (fd < 0)
    {
        system_error(env, "store read before deletion");
        free(path);
        return;
    }
    MRedisHeader header;
    struct stat st;
    int valid = !fstat(fd, &st) && S_ISREG(st.st_mode) && pread(fd, &header, sizeof header, 0) == sizeof header;
    if (valid) valid = header.initialized == 1 && (header.version == 6 || header.version == MREDIS_FORMAT_VERSION || header.version == MREDIS_JOURNAL_VERSION) &&
                       header.backend == (uint32_t)backend && header.mredis_size <= (uint64_t)st.st_size && header.mredis_size >= (16ULL << 20);
    if (valid)
    {
        uint64_t bucket = (sizeof header + 7u) & ~UINT64_C(7);
        uint64_t heap = (bucket + (uint64_t)header.hash_table_size * sizeof(BucketEntry) + 7u) & ~UINT64_C(7);
        uint64_t start = (heap + sizeof(HeapHeader) + 7u) & ~UINT64_C(7);
        valid = header.hash_table_size && header.bucket_offset == bucket && header.heap_header_offset == heap &&
                header.mredis_size >= start + BLK_OVERHEAD + HEAP_MIN_BLOCK;
        if (valid && header.version >= MREDIS_FORMAT_VERSION) valid = header.pad && (uint64_t)header.pad + sizeof(HashFieldDictionary) <= header.mredis_size;
    }
    close(fd);
    if (!valid) fail(env, "java/lang/IllegalArgumentException", "refusing to delete an invalid mredis store");
    else if ((backend == MREDIS_BACKEND_FILE ? unlink(path) : shm_unlink(path)) < 0) system_error(env, "store unlink");
    free(path);
}

/* Each recursive conversion has a bounded local-reference frame. All byte
 * replies are copied before reply_free, including STATUS and ERROR replies. */
static jobject to_java(JNIEnv *env, const s_replyObject *reply, unsigned depth)
{
    if (!reply || depth > 64)
    {
        fail(env, "java/lang/IllegalStateException", "invalid or excessively nested native reply");
        return NULL;
    }
    if ((*env)->PushLocalFrame(env, 16) < 0) return NULL;
    jobject output = NULL;
    jclass cls = (*env)->FindClass(env, "com/mredis/MRedis$Reply");
    if (!cls) goto done;
    jmethodID constructor = (*env)->GetMethodID(env, cls, "<init>", "()V");
    if (!constructor) goto done;
    output = (*env)->NewObject(env, cls, constructor);
    if (!output) goto done;
    jfieldID type = (*env)->GetFieldID(env, cls, "type", "I");
    if (!type) goto done;
    int kind = mredisReplyType(reply);
    (*env)->SetIntField(env, output, type, kind);
    if (kind == REPLY_INTEGER || kind == REPLY_ERROR)
    {
        jfieldID integer = (*env)->GetFieldID(env, cls, "integer", "J");
        if (!integer) goto done;
        (*env)->SetLongField(env, output, integer, mredisReplyInteger(reply));
    }
    if (kind == REPLY_DOUBLE)
    {
        jfieldID real = (*env)->GetFieldID(env, cls, "dval", "D");
        if (!real) goto done;
        (*env)->SetDoubleField(env, output, real, mredisReplyDouble(reply));
    }
    if (kind == REPLY_STRING || kind == REPLY_STATUS || kind == REPLY_ERROR)
    {
        size_t len;
        const jbyte *bytes = mredisReplyData(reply, &len);
        if (len > INT32_MAX)
        {
            fail(env, "java/lang/OutOfMemoryError", "native reply exceeds Java array length");
            goto done;
        }
        jbyteArray data = (*env)->NewByteArray(env, (jsize)len);
        if (!data) goto done;
        if (len) (*env)->SetByteArrayRegion(env, data, 0, (jsize)len, bytes);
        if ((*env)->ExceptionCheck(env)) goto done;
        jmethodID set = (*env)->GetMethodID(env, cls, "setData", "([B)V");
        if (!set) goto done;
        (*env)->CallVoidMethod(env, output, set, data);
        if ((*env)->ExceptionCheck(env)) goto done;
    }
    if (kind == REPLY_ARRAY)
    {
        jfieldID elements = (*env)->GetFieldID(env, cls, "elements", "Ljava/util/List;");
        if (!elements) goto done;
        jobject list = (*env)->GetObjectField(env, output, elements);
        if (!list) goto done;
        jclass list_class = (*env)->GetObjectClass(env, list);
        if (!list_class) goto done;
        jmethodID add = (*env)->GetMethodID(env, list_class, "add", "(Ljava/lang/Object;)Z");
        if (!add) goto done;
        size_t count = mredisReplyCount(reply);
        for (size_t i = 0; i < count; i++)
        {
            jobject child = to_java(env, mredisReplyElement(reply, i), depth + 1);
            if (!child || (*env)->ExceptionCheck(env)) goto done;
            (*env)->CallBooleanMethod(env, list, add, child);
            (*env)->DeleteLocalRef(env, child);
            if ((*env)->ExceptionCheck(env)) goto done;
        }
    }
done:
    if ((*env)->ExceptionCheck(env)) output = NULL;
    return (*env)->PopLocalFrame(env, output);
}

JNIEXPORT jobject JNICALL Java_com_mredis_MRedis_nativeExec(JNIEnv *env, jclass cls, jlong pointer, jobjectArray input)
{
    (void)cls;
    if (!pointer || !input)
    {
        fail(env, "java/lang/IllegalArgumentException", "invalid command handle or array");
        return NULL;
    }
    jsize count = (*env)->GetArrayLength(env, input);
    if (count <= 0 || count > 1024)
    {
        fail(env, "java/lang/IllegalArgumentException", "command requires 1..1024 arguments");
        return NULL;
    }
    char **argv = calloc(count, sizeof(*argv));
    size_t *lengths = calloc(count, sizeof(*lengths));
    jobject output = NULL;
    s_replyObject *reply = NULL;
    if (!argv || !lengths)
    {
        fail(env, "java/lang/OutOfMemoryError", "argument vector allocation failed");
        goto done;
    }
    for (jsize i = 0; i < count; i++)
    {
        jbyteArray data = (*env)->GetObjectArrayElement(env, input, i);
        if (!data)
        {
            fail(env, "java/lang/IllegalArgumentException", "null command argument");
            goto done;
        }
        jsize length = (*env)->GetArrayLength(env, data);
        if (length > 8 * 1024 * 1024)
        {
            (*env)->DeleteLocalRef(env, data);
            fail(env, "java/lang/IllegalArgumentException", "command argument exceeds 8 MiB");
            goto done;
        }
        lengths[i] = (size_t)length;
        argv[i] = malloc((size_t)length + 1);
        if (!argv[i])
        {
            (*env)->DeleteLocalRef(env, data);
            fail(env, "java/lang/OutOfMemoryError", "command argument allocation failed");
            goto done;
        }
        if (length) (*env)->GetByteArrayRegion(env, data, 0, length, (jbyte *)argv[i]);
        argv[i][length] = 0;
        (*env)->DeleteLocalRef(env, data);
        if ((*env)->ExceptionCheck(env)) goto done;
    }
    reply = mredisCommandArgv((MRedisHandle *)(intptr_t)pointer, count, (const char *const *)argv, lengths);
    if (!reply) fail(env, "java/lang/OutOfMemoryError", "native command returned no reply");
    else output = to_java(env, reply, 0);
done:
    if (reply) reply_free(reply);
    if (argv) for (jsize i = 0; i < count; i++) free(argv[i]);
    free(argv);
    free(lengths);
    return output;
}

static int64_t now_ms(void)
{
    struct timespec time;
    if (clock_gettime(CLOCK_MONOTONIC, &time)) return -1;
    return (int64_t)time.tv_sec * 1000 + time.tv_nsec / 1000000;
}
JNIEXPORT jbyteArray JNICALL Java_com_mredis_MRedis_nativeReceive(JNIEnv *env, jclass cls, jint timeout)
{
    (void)cls;
    if (timeout < 0 || timeout > 60000)
    {
        fail(env, "java/lang/IllegalArgumentException", "timeout must be 0..60000 ms");
        return NULL;
    }
    NetSubClient *client = mredisSubscribexClient();
    if (!client)
    {
        fail(env, "java/lang/IllegalStateException", "subscriber queue unavailable");
        return NULL;
    }
    int64_t start = now_ms();
    if (start < 0)
    {
        system_error(env, "clock_gettime");
        return NULL;
    }
    for (;;)
    {
        NetSubFrame *frame = netsub_take(client);
        if (frame)
        {
            size_t length = netsub_frame_size(frame);
            jbyteArray result = length > INT32_MAX ? NULL : (*env)->NewByteArray(env, (jsize)length);
            if (result && length) (*env)->SetByteArrayRegion(env, result, 0, (jsize)length, netsub_frame_data(frame));
            int success = result && !(*env)->ExceptionCheck(env);
            netsub_finish(client, frame, success);
            if (!success) fail(env, "java/lang/OutOfMemoryError", "subscription frame allocation failed");
            return success ? result : NULL;
        }
        int64_t current = now_ms();
        if (current < 0)
        {
            system_error(env, "clock_gettime");
            return NULL;
        }
        int64_t remaining = start + timeout - current;
        if (remaining <= 0) return NULL;
        struct pollfd event = {netsub_event_fd(client), POLLIN, 0};
        int ready = poll(&event, 1, (int)remaining);
        if (ready < 0 && errno == EINTR) continue;
        if (ready < 0 || (ready > 0 && (event.revents & (POLLERR | POLLHUP | POLLNVAL))))
        {
            fail(env, "java/lang/IllegalStateException", "subscriber event poll failed");
            return NULL;
        }
        if (!ready) return NULL;
        netsub_drain_event(client);
    }
}
JNIEXPORT void JNICALL Java_com_mredis_MRedis_nativeSubscriberClose(JNIEnv *env, jclass cls)
{
    (void)env;
    (void)cls;
    mredisSubscribexClose();
}
JNIEXPORT void JNICALL Java_com_mredis_MRedis_nativeShutdownSubscribers(JNIEnv *env, jclass cls)
{
    (void)env;
    (void)cls;
    mredisSubscribexShutdown();
}
JNIEXPORT void JNICALL Java_com_mredis_MRedis_nativeSync(JNIEnv *env, jclass cls, jlong pointer, jboolean asynchronous)
{
    (void)cls;
    if (!pointer || mredis_sync((MRedisHandle *)(intptr_t)pointer, asynchronous) != SHM_OK) fail(env, "java/lang/IllegalStateException", "store sync failed");
}
