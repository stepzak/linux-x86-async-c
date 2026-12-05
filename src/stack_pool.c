#include "co/stack_pool.h"
#include "co/spin.h"
#include <stdatomic.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

#define unlikely(x) __builtin_expect(!!(x), 0)

static _Thread_local void *local_stack_pool[LOCAL_STACK_CACHE_SIZE];
static _Thread_local int local_stack_pool_count = 0;
static void *g_pool_head = NULL;
static atomic_flag g_pool_lock = ATOMIC_FLAG_INIT;

void g_stack_pool_push(void *stack) {
    while(atomic_flag_test_and_set_explicit(&g_pool_lock, memory_order_acquire)) {
        cpu_relax();
    }

    memcpy(stack, &g_pool_head, sizeof(void *));
    g_pool_head = stack;
    atomic_flag_clear_explicit(&g_pool_lock, memory_order_release); 
}

void *g_stack_pool_pop(void) {
    while(atomic_flag_test_and_set_explicit(&g_pool_lock, memory_order_acquire)) {
        cpu_relax();
    }
    void *ret = g_pool_head;
    if (ret) {
        memcpy(&g_pool_head, ret, sizeof(void *));
    }
    atomic_flag_clear_explicit(&g_pool_lock, memory_order_release);
    return ret;
}

void *stack_alloc(void) {
    if (local_stack_pool_count > 0) {
        return local_stack_pool[--local_stack_pool_count];
    }
    void* g_stack = g_stack_pool_pop();
    if (!g_stack) {
        return malloc(FIBER_STACK_SIZE);
    }
    return g_stack;
}

void stack_free(void *base) {
    if (unlikely(!base)) return;
    if (local_stack_pool_count < LOCAL_STACK_CACHE_SIZE) {
        local_stack_pool[local_stack_pool_count++] = base;
        return;
    }
    g_stack_pool_push(base);
}
void stack_cache_flush(void) {
    while (local_stack_pool_count > 0) {
        g_stack_pool_push(local_stack_pool[--local_stack_pool_count]);
    }
}

void stack_pool_trim(void) {
    void *stack;
    while ((stack = g_stack_pool_pop()) != NULL) free(stack);
}
