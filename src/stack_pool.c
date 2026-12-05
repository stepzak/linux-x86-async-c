#include "co/stack_pool.h"
#include "co/spin.h"
#include <stdatomic.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

#define unlikely(x) __builtin_expect(!!(x), 0)

/* The common path touches only TLS. Only batch transfers acquire g_pool_lock. */
static _Thread_local void *local_stack_pool[LOCAL_STACK_CACHE_SIZE];
static _Thread_local size_t local_stack_pool_count = 0;
static void *g_pool_head = NULL;
static atomic_flag g_pool_lock = ATOMIC_FLAG_INIT;

static void pool_push_batch(void *const *stacks, size_t count) {
    if (!count) return;
    /* These stacks belong to the caller until the chain is published. */
    for (size_t i = 1; i < count; ++i) {
        memcpy(stacks[i], &stacks[i - 1], sizeof(void *));
    }
    while(atomic_flag_test_and_set_explicit(&g_pool_lock, memory_order_acquire)) {
        cpu_relax();
    }
    memcpy(stacks[0], &g_pool_head, sizeof(void *));
    g_pool_head = stacks[count - 1];
    atomic_flag_clear_explicit(&g_pool_lock, memory_order_release);
}

static size_t pool_pop_batch(void **stacks, size_t capacity) {
    /* Detach up to capacity nodes; a partial refill is valid. */
    while(atomic_flag_test_and_set_explicit(&g_pool_lock, memory_order_acquire)) {
        cpu_relax();
    }
    size_t count = 0;
    while (g_pool_head && count < capacity) {
        void *stack = g_pool_head;
        memcpy(&g_pool_head, stack, sizeof(void *));
        stacks[count++] = stack;
    }
    atomic_flag_clear_explicit(&g_pool_lock, memory_order_release);
    return count;
}

void g_stack_pool_push(void *stack) {
    pool_push_batch(&stack, 1);
}

void *g_stack_pool_pop(void) {
    void *stack = NULL;
    pool_pop_batch(&stack, 1);
    return stack;
}

void *stack_alloc(void) {
    if (local_stack_pool_count == 0) {
        local_stack_pool_count = pool_pop_batch(local_stack_pool, STACK_POOL_BATCH_SIZE);
        if (local_stack_pool_count == 0) return malloc(FIBER_STACK_SIZE);
    }
    return local_stack_pool[--local_stack_pool_count];
}

void stack_free(void *base) {
    if (unlikely(!base)) return;
    if (local_stack_pool_count == LOCAL_STACK_CACHE_SIZE) {
        size_t keep = local_stack_pool_count - STACK_POOL_BATCH_SIZE;
        pool_push_batch(local_stack_pool + keep, STACK_POOL_BATCH_SIZE);
        local_stack_pool_count = keep;
    }
    local_stack_pool[local_stack_pool_count++] = base;
}

void stack_cache_flush(void) {
    pool_push_batch(local_stack_pool, local_stack_pool_count);
    local_stack_pool_count = 0;
}

void stack_pool_trim(void) {
    while (atomic_flag_test_and_set_explicit(&g_pool_lock, memory_order_acquire)) {
        cpu_relax();
    }
    void *stack = g_pool_head;
    g_pool_head = NULL;
    atomic_flag_clear_explicit(&g_pool_lock, memory_order_release);
    /* Detached nodes are private; allocator work must not hold the pool lock. */
    while (stack) {
        void *next;
        memcpy(&next, stack, sizeof(void *));
        free(stack);
        stack = next;
    }
}
