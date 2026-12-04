#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdatomic.h>
#include "co/spin.h"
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
    fiber->revents = 0;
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

static void fiber_to_idle(fiber_status_t status) {
    worker_t *w = current_worker;
    fiber_t *f = w->current_fiber;

    atomic_store_explicit(&f->status, status, memory_order_release);
    co_switch(&f->rsp, w->idle_fiber->rsp);
}

void fiber_park(void) {
    worker_t *w = current_worker;
    fiber_t *f = w->current_fiber;

    co_switch(&f->rsp, w->idle_fiber->rsp);
}

void fiber_yield(void) {
    fiber_to_idle(FIBER_READY);
}

void *fiber_join(fiber_t *target) {
    worker_t *w = current_worker;
    fiber_t *f = w->current_fiber;

    atomic_store_explicit(&f->status, FIBER_WAITING, memory_order_release);
    fiber_t *expected = NULL;
    if (atomic_compare_exchange_strong_explicit(&target->joiner, &expected, f, memory_order_acq_rel, memory_order_acquire)) {
        co_switch(&f->rsp, w->idle_fiber->rsp);
    } else {
        atomic_store_explicit(&f->status, FIBER_RUNNING, memory_order_release);
    }
    void *res = target->task.res_ptr;
    stack_free(target->stack_base);
    free(target);
    return res;
}

static void worker_push_pinned_remote(worker_t *target, fiber_t *f) {
    fiber_t *head = atomic_load_explicit(&target->remote_inbox, memory_order_relaxed);
    do {
        f->next = head;
    } while (!atomic_compare_exchange_weak_explicit(
        &target->remote_inbox, &head, f,
        memory_order_release, memory_order_relaxed));

    if (atomic_load_explicit(&target->sched->idle_workers, memory_order_acquire) > 0) {
        pthread_mutex_lock(&target->sched->sleep_mtx);
        pthread_cond_broadcast(&target->sched->sleep_cv);
        pthread_mutex_unlock(&target->sched->sleep_mtx);
    }
}

void fiber_wake(fiber_t *target) {
    while(atomic_load_explicit(&target->status, memory_order_acquire) != FIBER_WAITING) {
        cpu_relax();
    }

    atomic_store_explicit(&target->status, FIBER_READY, memory_order_release);
    if (target->pinned_worker_id >= 0) {
        if (current_worker != NULL && current_worker->id == (uint32_t)target->pinned_worker_id) {
            worker_push(current_worker, target);
        } else {
            worker_push_pinned_remote(target->sched->workers[target->pinned_worker_id], target);
        }
    } else if (current_worker != NULL) {
        worker_push(current_worker, target);
    } else {
        global_push(target->sched, target);
    }
}