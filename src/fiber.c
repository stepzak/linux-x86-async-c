#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdatomic.h>
#include "co/spin.h"
#include "co/stack_pool.h"
#include "internal.h"

#ifdef CO_ASAN
#include <sanitizer/common_interface_defs.h>
#endif
#ifdef CO_TSAN
#include <sanitizer/tsan_interface.h>
#endif

/* Must match the callee-saved GPR layout in src/arch/co_switch.s. */
#define NREGISTERS 6

void fiber_switch(fiber_t *from, fiber_t *to) {
#ifdef CO_ASAN
    /* A finished context will never resume; discard its ASan fake stack. */
    __sanitizer_start_switch_fiber(
        atomic_load_explicit(&from->status, memory_order_relaxed) == FIBER_DONE
            ? NULL : &from->asan_fake_stack,
        to->stack_base, to->stack_size);
#endif
#ifdef CO_TSAN
    __tsan_switch_to_fiber(to->tsan_fiber, 0);
#endif
    co_switch(&from->rsp, to->rsp);
#ifdef CO_ASAN
    __sanitizer_finish_switch_fiber(from->asan_fake_stack, NULL, NULL);
#endif
}

void fiber_finish_first_switch(fiber_t *fiber) {
#ifdef CO_ASAN
    const void *old_bottom;
    size_t old_size;
    __sanitizer_finish_switch_fiber(fiber->asan_fake_stack, &old_bottom, &old_size);
    worker_t *w = worker_current();
    if (fiber == w->idle_fiber) {
        w->main_context.stack_base = (void *)old_bottom;
        w->main_context.stack_size = old_size;
    }
#else
    (void)fiber;
#endif
}

static void fiber_trampoline(void) {
    fiber_t *f = worker_current()->current_fiber;
    fiber_finish_first_switch(f);
    run_task(&f->task);
    atomic_store_explicit(&f->status, FIBER_DONE, memory_order_release);
    /* The callback may have migrated: its original worker is no longer valid. */
    fiber_switch(f, worker_current()->idle_fiber);
    abort();
}

static fiber_t *fiber_create_inner(scheduler_t *sched, task_t task, bool pin) {
    if (!sched || !sched->initialized || !task.func) {
        errno = EINVAL;
        return NULL;
    }
    fiber_t *fiber = calloc(1, sizeof(*fiber));
    if (!fiber) return NULL;
    fiber->stack_base = stack_alloc();
    if (!fiber->stack_base) {
        free(fiber);
        return NULL;
    }
    uintptr_t top = ((uintptr_t)fiber->stack_base + FIBER_STACK_SIZE) & ~(uintptr_t)0xF;

    /* Six pops and ret leave rsp % 16 == 8, as required at a System V C entry. */
    uint64_t *rsp = (uint64_t *)(top - (NREGISTERS + 2) * sizeof(void *));
    for (int i = 0; i < NREGISTERS; ++i) rsp[i] = 0;
    rsp[NREGISTERS] = (uintptr_t)fiber_trampoline;
    rsp[NREGISTERS + 1] = 0;
    fiber->rsp = rsp;
    fiber->pinned_worker_id = pin ? (int32_t)worker_current()->id : -1;
    fiber->task = task;
    fiber->stack_size = FIBER_STACK_SIZE;
    fiber->sched = sched;
    atomic_init(&fiber->joiner, NULL);
    atomic_init(&fiber->wait_events, 0);
    atomic_init(&fiber->status, FIBER_READY);
#ifdef CO_TSAN
    fiber->tsan_fiber = __tsan_create_fiber(0);
#endif
    while (atomic_flag_test_and_set_explicit(&sched->g_lock, memory_order_acquire)) cpu_relax();
    fiber->all_next = sched->all_fibers;
    if (sched->all_fibers) sched->all_fibers->all_prev = fiber;
    sched->all_fibers = fiber;
    atomic_fetch_add_explicit(&sched->active_fibers, 1, memory_order_release);
    atomic_flag_clear_explicit(&sched->g_lock, memory_order_release);
    return fiber;
}

void fiber_release(fiber_t *f) {
    scheduler_t *sched = f->sched;
    while (atomic_flag_test_and_set_explicit(&sched->g_lock, memory_order_acquire)) cpu_relax();
    if (f->all_prev) f->all_prev->all_next = f->all_next;
    else sched->all_fibers = f->all_next;
    if (f->all_next) f->all_next->all_prev = f->all_prev;
    atomic_flag_clear_explicit(&sched->g_lock, memory_order_release);
#ifdef CO_TSAN
    __tsan_destroy_fiber(f->tsan_fiber);
#endif
    stack_free(f->stack_base);
    free(f);
}

fiber_t *fiber_create(task_t task) {
    worker_t *w = worker_current();
    if (!w) { errno = EPERM; return NULL; }
    return fiber_create_inner(w->sched, task, false);
}

fiber_t *fiber_create_pinned(task_t task) {
    worker_t *w = worker_current();
    if (!w) { errno = EPERM; return NULL; }
    return fiber_create_inner(w->sched, task, true);
}

fiber_t *fiber_create_in(scheduler_t *sched, task_t task) {
    return fiber_create_inner(sched, task, false);
}

fiber_t *fiber_spawn_in(scheduler_t *sched, task_t task) {
    fiber_t *f = fiber_create_in(sched, task);
    if (f) global_push(sched, f);
    return f;
}

void fiber_prepare_park(void) {
    fiber_t *f = worker_current()->current_fiber;
    atomic_store_explicit(&f->status, FIBER_PARKING, memory_order_release);
}

void fiber_park(void) {
    worker_t *w = worker_current();
    fiber_switch(w->current_fiber, w->idle_fiber);
}

void fiber_yield(void) {
    worker_t *w = worker_current();
    atomic_store_explicit(&w->current_fiber->status, FIBER_READY, memory_order_release);
    fiber_switch(w->current_fiber, w->idle_fiber);
}

void *fiber_join(fiber_t *target) {
    worker_t *w = worker_current();
    if (!w || !target) { errno = EINVAL; return NULL; }
    fiber_t *f = w->current_fiber;
    if (target == f) { errno = EDEADLK; return NULL; }
    fiber_prepare_park();
    fiber_t *expected = NULL;
    /* Register only after PARKING is visible, so completion cannot lose a wake. */
    if (atomic_compare_exchange_strong_explicit(&target->joiner, &expected, f,
                                               memory_order_acq_rel, memory_order_acquire)) {
        fiber_park();
    } else {
        atomic_store_explicit(&f->status, FIBER_RUNNING, memory_order_release);
        if (expected != JOINER_DONE) { errno = EINVAL; return NULL; }
    }
    void *result = target->task.res_ptr;
    fiber_release(target);
    return result;
}

bool fiber_detach(fiber_t *target) {
    if (!target) { errno = EINVAL; return false; }
    fiber_t *expected = NULL;
    if (atomic_compare_exchange_strong_explicit(&target->joiner, &expected, JOINER_DETACHED,
                                               memory_order_acq_rel, memory_order_acquire)) return true;
    if (expected == JOINER_DONE) { fiber_release(target); return true; }
    errno = EINVAL;
    return false;
}

void fiber_wake(fiber_t *target) {
    fiber_status_t status = atomic_load_explicit(&target->status, memory_order_acquire);
    for (;;) {
        if (status != FIBER_PARKING && status != FIBER_WAITING) return;
        if (atomic_compare_exchange_weak_explicit(&target->status, &status, FIBER_READY,
                                                 memory_order_acq_rel, memory_order_acquire)) break;
    }

    /* The old worker must save rsp before an early-woken fiber can be enqueued. */
    if (status == FIBER_PARKING) return;
    worker_t *w = worker_current();
    if (target->pinned_worker_id >= 0) {
        worker_t *owner = target->sched->workers[target->pinned_worker_id];
        worker_push(owner, target);
    } else if (w) worker_push(w, target);
    else global_push(target->sched, target);
}
