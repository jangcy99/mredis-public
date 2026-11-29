#ifndef MREDIS_CONTAINER_LOCK_HOOKS_H
#define MREDIS_CONTAINER_LOCK_HOOKS_H
/* Deterministic test barriers; no calls or state in ordinary builds. */
#ifdef MREDIS_CONTAINER_TEST_HOOKS
void mredis_container_test_hook(const char *point, MRedisHandle *h, uint64_t offset);
#define CONTAINER_HOOK(point, h, offset) mredis_container_test_hook(point, h, offset)
#else
#define CONTAINER_HOOK(point, h, offset) ((void)0)
#endif
#endif
