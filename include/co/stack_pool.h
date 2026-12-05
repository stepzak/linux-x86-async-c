#ifndef CO_STACK_POOL_H
#define CO_STACK_POOL_H

/**
 * @file stack_pool.h Low-level reusable malloc-backed fiber stacks.
 * Freed stacks store an intrusive link in their first pointer-sized word.
 * Cache operations act on the calling OS thread, not a logical fiber.
 */

#define LOCAL_STACK_CACHE_SIZE 64
#define STACK_POOL_BATCH_SIZE 32
#define FIBER_STACK_SIZE (64 * 1024)

_Static_assert(FIBER_STACK_SIZE > sizeof(void *), "Invalid fiber stack size");
_Static_assert(STACK_POOL_BATCH_SIZE > 0 && STACK_POOL_BATCH_SIZE <= LOCAL_STACK_CACHE_SIZE,
               "Stack pool batch must fit in the local cache");

/** Transfer one non-NULL, unused FIBER_STACK_SIZE allocation to the shared pool. */
void g_stack_pool_push(void *stack);
/** Take one stack from the shared pool under its lock; NULL means empty. */
void *g_stack_pool_pop(void);
/** Take a cached stack, refill in batches, or malloc; returns NULL on allocation failure. */
void *stack_alloc(void);
/** Return a stack to this thread's cache, spilling a batch when full. NULL is ignored. */
void stack_free(void *base);
/** Transfer this thread's entire cache to the shared pool under one lock acquisition. */
void stack_cache_flush(void);
/**
 * Detach and free currently shared stacks outside the lock. Does not flush
 * other threads' caches. Runtime workers flush on exit; manual users must also
 * flush before their OS thread exits if they want its cached stacks reclaimed.
 */
void stack_pool_trim(void);

#endif // CO_STACK_POOL_H
