#ifndef STACK_POOL_H
#define STACK_POOL_H

#define LOCAL_STACK_CACHE_SIZE 64
#define STACK_POOL_BATCH_SIZE 32
#define FIBER_STACK_SIZE (64 * 1024)

_Static_assert(FIBER_STACK_SIZE > sizeof(void*), "Invalid fiber stack size");
_Static_assert(STACK_POOL_BATCH_SIZE > 0 && STACK_POOL_BATCH_SIZE <= LOCAL_STACK_CACHE_SIZE,
               "Stack pool batch must fit in the local cache");

void g_stack_pool_push(void *stack);
void *g_stack_pool_pop(void);
void *stack_alloc(void);
void stack_free(void *base);
void stack_cache_flush(void);
void stack_pool_trim(void);

#endif //STACK_POOL_H
