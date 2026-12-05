#define _POSIX_C_SOURCE 200809L
#include "co/stack_pool.h"
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #expr); abort(); \
} } while (0)

static size_t find_stack(void *stack, void *const *stacks, size_t count) {
    for (size_t i = 0; i < count; ++i) if (stack == stacks[i]) return i;
    return count;
}

static void partial_refill(void) {
    /* The global pool has fewer entries than a normal refill batch. */
    enum { COUNT = 3 };
    void *original[COUNT], *allocated[COUNT];
    for (size_t i = 0; i < COUNT; ++i) {
        original[i] = malloc(FIBER_STACK_SIZE);
        CHECK(original[i]);
        g_stack_pool_push(original[i]);
    }
    for (size_t i = 0; i < COUNT; ++i) {
        allocated[i] = stack_alloc();
        CHECK(find_stack(allocated[i], original, COUNT) < COUNT);
        CHECK(find_stack(allocated[i], allocated, i) == i);
    }
    for (size_t i = 0; i < COUNT; ++i) stack_free(allocated[i]);
    stack_cache_flush();
    stack_pool_trim();
    CHECK(g_stack_pool_pop() == NULL);
}

static void overflow_and_reuse(void) {
    enum { COUNT = LOCAL_STACK_CACHE_SIZE * 3 + STACK_POOL_BATCH_SIZE + 5 };
    void *original[COUNT], *reused[COUNT];
    for (size_t i = 0; i < COUNT; ++i) {
        original[i] = stack_alloc();
        CHECK(original[i]);
        uint64_t marker = i + 1;
        /* Intrusive links may overwrite the first pointer-sized word. */
        memcpy((char *)original[i] + sizeof(void *), &marker, sizeof(marker));
    }
    for (size_t i = 0; i < COUNT; ++i) stack_free(original[i]);
    for (size_t i = 0; i < COUNT; ++i) {
        reused[i] = stack_alloc();
        size_t index = find_stack(reused[i], original, COUNT);
        CHECK(index < COUNT);
        CHECK(find_stack(reused[i], reused, i) == i);
        uint64_t marker;
        memcpy(&marker, (char *)reused[i] + sizeof(void *), sizeof(marker));
        CHECK(marker == index + 1);
    }
    for (size_t i = 0; i < COUNT; ++i) stack_free(reused[i]);
    stack_cache_flush();
    stack_cache_flush();
    /* Every allocation must return to the global pool exactly once. */
    for (size_t i = 0; i < COUNT; ++i) {
        reused[i] = g_stack_pool_pop();
        CHECK(find_stack(reused[i], original, COUNT) < COUNT);
        CHECK(find_stack(reused[i], reused, i) == i);
    }
    CHECK(g_stack_pool_pop() == NULL);
    for (size_t i = 0; i < COUNT; ++i) free(reused[i]);
}

enum { THREADS = 8, ROUNDS = 40, HELD = LOCAL_STACK_CACHE_SIZE + STACK_POOL_BATCH_SIZE + 3 };
static pthread_barrier_t barrier;

static void synchronize(void) {
    int result = pthread_barrier_wait(&barrier);
    CHECK(result == 0 || result == PTHREAD_BARRIER_SERIAL_THREAD);
}

static uint64_t live_marker(size_t id, size_t round, size_t index) {
    return ((uint64_t)(round + 1) << 32) | ((uint64_t)(id + 1) << 16) | (index + 1);
}

static void *concurrent_reuse(void *arg) {
    size_t id = (size_t)(uintptr_t)arg;
    void *stacks[HELD];
    for (size_t round = 0; round < ROUNDS; ++round) {
        for (size_t i = 0; i < HELD; ++i) {
            stacks[i] = stack_alloc();
            CHECK(stacks[i]);
            uint64_t marker = live_marker(id, round, i);
            memcpy((char *)stacks[i] + sizeof(void *), &marker, sizeof(marker));
            memcpy((char *)stacks[i] + FIBER_STACK_SIZE - sizeof(marker), &marker, sizeof(marker));
        }
        synchronize();
        /* All threads hold live allocations: duplicate ownership corrupts a marker. */
        for (size_t i = 0; i < HELD; ++i) {
            uint64_t first, last;
            memcpy(&first, (char *)stacks[i] + sizeof(void *), sizeof(first));
            memcpy(&last, (char *)stacks[i] + FIBER_STACK_SIZE - sizeof(last), sizeof(last));
            CHECK(first == live_marker(id, round, i) && last == first);
        }
        synchronize();
        for (size_t i = 0; i < HELD; ++i) stack_free(stacks[HELD - i - 1]);
        if (round % 3 == 0) stack_cache_flush();
        synchronize();
    }
    stack_cache_flush();
    return NULL;
}

int main(void) {
    partial_refill();
    overflow_and_reuse();
    CHECK(pthread_barrier_init(&barrier, NULL, THREADS) == 0);
    pthread_t threads[THREADS];
    for (size_t i = 0; i < THREADS; ++i)
        CHECK(pthread_create(&threads[i], NULL, concurrent_reuse, (void *)(uintptr_t)i) == 0);
    for (size_t i = 0; i < THREADS; ++i) CHECK(pthread_join(threads[i], NULL) == 0);
    CHECK(pthread_barrier_destroy(&barrier) == 0);
    stack_pool_trim();
    stack_pool_trim();
    CHECK(g_stack_pool_pop() == NULL);
    stack_free(NULL);
    puts("stack pool: partial refill, overflow, reuse and concurrent ownership passed");
    return 0;
}
