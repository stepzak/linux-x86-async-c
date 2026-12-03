#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdatomic.h>
#include "co/stack_pool.h"
#include "co/unlikely.h"
#include "co/fiber.h"
#include "co/scheduler.h"

#define NREGISTERS 6 //TODO: make env var or smth idk: r15-r12, rbx, rbp

_Static_assert(NREGISTERS > 0, "NREGISTED must be positive");

__attribute__((force_align_arg_pointer))
static void fiber_trampoline(void) {
    worker_t *wrk = current_worker;
    fiber_t *f = wrk->current_fiber;

    run_task(&f->task);

    atomic_store_explicit(&f->status, FIBER_DONE, memory_order_release);
    co_switch(&f->rsp, wrk->idle_fiber->rsp);
    exit(EXIT_FAILURE);
}

static fiber_t *fiber_create_inner(scheduler_t *sched, task_t task, bool pin) {
    fiber_t *fiber = malloc(sizeof(fiber_t));
    if (unlikely(!fiber)) return NULL;
    void *stack_base = stack_alloc();
    if (unlikely(!stack_base)) {
        free(fiber);
        return NULL;
    }
    uintptr_t stack_top = (uintptr_t)stack_base + FIBER_STACK_SIZE;
    stack_top &= ~(uintptr_t)0xF;

    uint64_t *rsp = (uint64_t*)(stack_top -( NREGISTERS + 1) * sizeof(void*));
    for (int i = 0; i < NREGISTERS; i++) {
        rsp[i] = 0;
    }
    rsp[NREGISTERS] = (uint64_t)fiber_trampoline;
    fiber->rsp = rsp;
    if (pin) {
        fiber->pinned_worker_id = current_worker->id;
    } else {
        fiber->pinned_worker_id = -1;
    }
    fiber->task = task;
    fiber->next = NULL;
    atomic_init(&fiber->joiner, NULL);
    atomic_init(&fiber->wait_events, 0);
    fiber->stack_base = stack_base;
    fiber->stack_size = FIBER_STACK_SIZE;
    fiber->status = FIBER_READY;
    fiber->sched = sched;
    atomic_fetch_add_explicit(&sched->active_fibers, 1, memory_order_release);
    return fiber;
}

fiber_t *fiber_create(task_t task) {
    return fiber_create_inner(current_worker->sched, task, false);
}

fiber_t *fiber_create_pinned(task_t task) {
    return fiber_create_inner(current_worker->sched, task, true);
}

fiber_t *fiber_spawn_in(scheduler_t *sched, task_t task) {
    fiber_t *f = fiber_create_inner(sched, task, false);
    if (f) global_push(sched, f);
    return f;
}

fiber_t *fiber_create_in(scheduler_t *sched, task_t task) {
    return fiber_create_inner(sched, task, false);
}