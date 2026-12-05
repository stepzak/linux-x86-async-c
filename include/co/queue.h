#ifndef CO_QUEUE_H
#define CO_QUEUE_H

/**
 * @file queue.h Fixed-capacity single-producer/multiple-consumer queues.
 * Only the owning worker may push; pop may race with other consumers. A steal
 * consumes from the source and produces into the caller-owned destination.
 * Elements must fit in uintptr_t, and the typed macros round capacity up to a
 * power of two. Use the API rather than indexing the returned storage directly.
 * Destroy requires exclusive access and does not free pointed-to objects unless
 * a destructor is supplied. Queue resizing is not supported.
 */

#include <stdbool.h>
#include <string.h>
#include <stdint.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdalign.h>
#include <stdlib.h>
#include "unlikely.h"

#define CACHE_LINE_SIZE 64
#define SPMC_MAX_STEAL_BATCH 128

typedef _Atomic(uintptr_t) spmc_slot_t;

typedef struct spmc_lfq_header_t {
    alignas(CACHE_LINE_SIZE) _Atomic(uint32_t) head;
    alignas(CACHE_LINE_SIZE) _Atomic(uint32_t) tail;
    size_t size;
    alignas(CACHE_LINE_SIZE) spmc_slot_t buffer[];
} spmc_lfq_header_t;

#define spmc_lfq_t(T) T*

#define spmc_lfq_header(q) ( (spmc_lfq_header_t*)((char*)(q) - offsetof(spmc_lfq_header_t, buffer)) )
#define spmc_lfq_size(q)   ( spmc_lfq_header(q)->size )

static inline size_t spmc_next_pow2(size_t x) {
    if (x == 0) return 1;
    x--;
    x |= x >> 1;
    x |= x >> 2;
    x |= x >> 4;
    x |= x >> 8;
    x |= x >> 16;
    return x + 1;
}

static inline void* spmc_lfq_create_impl(size_t size, size_t el_size) {
    if (unlikely(el_size == 0 || el_size > sizeof(uintptr_t))) return NULL;
    if (unlikely(size == 0 || size > (1ULL << 30))) return NULL;

    size_t total_size = sizeof(spmc_lfq_header_t) + size * sizeof(spmc_slot_t);
    total_size = (total_size + CACHE_LINE_SIZE - 1) & ~(size_t)(CACHE_LINE_SIZE - 1);

    spmc_lfq_header_t *ptr = aligned_alloc(CACHE_LINE_SIZE, total_size);
    if (unlikely(ptr == NULL)) return NULL;

    atomic_init(&ptr->head, 0);
    atomic_init(&ptr->tail, 0);
    ptr->size = size;

    for (size_t i = 0; i < size; ++i) {
        atomic_init(&ptr->buffer[i], 0);
    }

    return ptr->buffer;
}

/* A full-queue fallback returns true when it has handled the submitted value.
 * Returning false retries the queue/fallback loop and must eventually progress. */
typedef bool (*push_fb)(void *spmc_lfq, void *el_buf, size_t el_size, void *ctx);

static inline bool spmc_lfq_push_impl(
    void *restrict spmc_lfq,
    const void *restrict el,
    size_t el_size,
    push_fb fb,
    void *fb_ctx
) {
    spmc_lfq_header_t *header = spmc_lfq_header(spmc_lfq);
    uint32_t capacity = (uint32_t)header->size;
    uint32_t mask = capacity - 1;

    uintptr_t word = 0;
    memcpy(&word, el, el_size);

    uint32_t tail = atomic_load_explicit(&header->tail, memory_order_relaxed);

    while (1) {
        uint32_t head = atomic_load_explicit(&header->head, memory_order_acquire);

        if (tail - head < capacity) {
            uint32_t idx = tail & mask;
            /* Publishing tail makes the initialized slot visible to consumers. */
            atomic_store_explicit(&header->buffer[idx], word, memory_order_relaxed);
            atomic_store_explicit(&header->tail, tail + 1, memory_order_release);
            return true;
        }

        if (unlikely(fb == NULL)) {
            return false;
        }

        if (fb(spmc_lfq, &word, el_size, fb_ctx)) {
            return true;
        }
    }
}


static inline bool spmc_lfq_pop_impl(void *restrict spmc_lfq, size_t el_size, void *restrict out) {
    spmc_lfq_header_t *header = spmc_lfq_header(spmc_lfq);
    uint32_t mask = (uint32_t)header->size - 1;
    uint32_t head = atomic_load_explicit(&header->head, memory_order_acquire);

    while (1) {
        uint32_t tail = atomic_load_explicit(&header->tail, memory_order_acquire);
        if (head == tail) return false;

        uint32_t idx = head & mask;
        /* Copy before claiming head: the producer can reuse a claimed slot. */
        uintptr_t word = atomic_load_explicit(&header->buffer[idx], memory_order_relaxed);

        if (atomic_compare_exchange_weak_explicit(
                &header->head, &head, head + 1,
                memory_order_acq_rel, memory_order_acquire)) {
            memcpy(out, &word, el_size);
            return true;
        }
    }
}

static inline bool spmc_lfq_steal_impl(void *restrict dest_lfq, void *restrict src_lfq, size_t el_size, void *restrict out) {
    spmc_lfq_header_t *dest_h = spmc_lfq_header(dest_lfq);
    spmc_lfq_header_t *src_h = spmc_lfq_header(src_lfq);

    uint32_t dest_tail = atomic_load_explicit(&dest_h->tail, memory_order_relaxed);
    uint32_t dest_head = atomic_load_explicit(&dest_h->head, memory_order_acquire);
    uint32_t dest_free = (uint32_t)dest_h->size - (dest_tail - dest_head);

    uint32_t max_steal = dest_free + 1;
    if (max_steal > SPMC_MAX_STEAL_BATCH) {
        max_steal = SPMC_MAX_STEAL_BATCH;
    }

    uint32_t src_head = atomic_load_explicit(&src_h->head, memory_order_acquire);
    uint32_t src_mask = (uint32_t)src_h->size - 1;
    uintptr_t local_batch[SPMC_MAX_STEAL_BATCH];

    while (1) {
        uint32_t src_tail = atomic_load_explicit(&src_h->tail, memory_order_acquire);
        uint32_t n = src_tail - src_head;
        if (n == 0) return false;

        uint32_t steal_count = n - (n / 2);
        if (steal_count > max_steal) {
            steal_count = max_steal;
        }

        for (uint32_t i = 0; i < steal_count; ++i) {
            uint32_t s_idx = (src_head + i) & src_mask;
            local_batch[i] = atomic_load_explicit(&src_h->buffer[s_idx], memory_order_relaxed);
        }

        if (atomic_compare_exchange_weak_explicit(
                &src_h->head, &src_head, src_head + steal_count,
                memory_order_acq_rel, memory_order_acquire)) {

            memcpy(out, &local_batch[0], el_size);

            uint32_t batch_to_dst = steal_count - 1;
            if (batch_to_dst > 0) {
                uint32_t dest_mask = (uint32_t)dest_h->size - 1;
                for (uint32_t i = 0; i < batch_to_dst; ++i) {
                    uint32_t d_idx = (dest_tail + i) & dest_mask;
                    atomic_store_explicit(&dest_h->buffer[d_idx], local_batch[i + 1], memory_order_relaxed);
                }
                atomic_store_explicit(&dest_h->tail, dest_tail + batch_to_dst, memory_order_release);
            }

            return true;
        }
    }
}

static inline void spmc_lfq_destroy_impl(void *spmc_lfq, void (*dtor)(void *), size_t el_size) {
    if (!spmc_lfq) return;

    spmc_lfq_header_t *header = spmc_lfq_header(spmc_lfq);

    if (dtor) {
        uint32_t head = atomic_load_explicit(&header->head, memory_order_acquire);
        uint32_t tail = atomic_load_explicit(&header->tail, memory_order_acquire);
        uint32_t mask = (uint32_t)header->size - 1;

        while (head != tail) {
            uint32_t idx = head & mask;
            uintptr_t word = atomic_load_explicit(&header->buffer[idx], memory_order_relaxed);

            alignas(max_align_t) unsigned char tmp[sizeof(uintptr_t)];
            memcpy(tmp, &word, el_size);
            dtor(tmp);
            head++;
        }
    }

    free(header);
}

/** Allocate a typed queue; T must fit in uintptr_t. Returns NULL on failure. */
#define spmc_lfq_create(T, size) ({ \
    _Static_assert(sizeof(T) <= sizeof(uintptr_t), "spmc_lfq: T must fit in uintptr_t (use T* for larger types)"); \
    (T*) spmc_lfq_create_impl(spmc_next_pow2(size), sizeof(T)); \
})

/** Copy *el into the queue; fb may handle a full queue, or NULL makes it fail. */
#define spmc_lfq_push(q, el, fb, ctx) ( \
    (void)sizeof(1 ? (el) : (const typeof(*(q))*)0), \
    spmc_lfq_push_impl((void*)(q), (el), sizeof(*(q)), (fb), (ctx)) \
)

/** Claim one item into *out_par; false means empty at the observed snapshot. */
#define spmc_lfq_pop_into(q, out_par) ( \
    (void)sizeof(1 ? (out_par) : (typeof(*(q))*)0), \
    spmc_lfq_pop_impl((void*)(q), sizeof(*(q)), (out_par)) \
)

/** Steal a batch, return one item, and publish the remainder into the destination. */
#define spmc_lfq_steal_into(dest_q, src_q, out_par) ( \
    (void)((dest_q) == (src_q)), \
    (void)sizeof(1 ? (out_par) : (typeof(*(dest_q))*)0), \
    spmc_lfq_steal_impl((void*)(dest_q), (void*)(src_q), sizeof(*(dest_q)), (out_par)) \
)

/** Free storage; dtor receives the address of a copied element, if non-NULL. */
#define spmc_lfq_destroy(q, dtor) \
    (spmc_lfq_destroy_impl((void*)(q), (dtor), sizeof(*(q))))

#endif // CO_QUEUE_H
