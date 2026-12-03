#include "co/scheduler.h"
#include "co/fiber.h"
#include "co/queue.h"
#include "co/spin.h"
#include "co/stack_pool.h"
#include <stdint.h>
#include <string.h>

#define GLOBAL_TICKS 61

void worker_init_current(worker_t *worker) {
    current_worker = worker;
}

bool global_push(scheduler_t *sched, fiber_t *fiber) {
    while (atomic_flag_test_and_set_explicit(&sched->g_lock, memory_order_acquire)) {
        cpu_relax();
    } 

    if (sched->g_tail != NULL) {
        sched->g_tail->next = fiber;
    } else {
        sched->g_head = fiber;
    }
    sched->g_tail = fiber;
    atomic_flag_clear_explicit(&sched->g_lock, memory_order_release);
    if (atomic_load_explicit(&sched->idle_workers, memory_order_acquire) > 0) {
        pthread_mutex_lock(&sched->sleep_mtx);
        pthread_cond_signal(&sched->sleep_cv);
        pthread_mutex_unlock(&sched->sleep_mtx);
    }
    return true;
}

fiber_t *global_pop(scheduler_t *sched) {
    while (atomic_flag_test_and_set_explicit(&sched->g_lock, memory_order_acquire)) {
        cpu_relax();
    }

    fiber_t *f = sched->g_head;
    if (f != NULL) {
        sched->g_head = f->next;
        if (sched->g_head == NULL) {
            sched->g_tail = NULL;
        }
        f->next = NULL;
    }

    atomic_flag_clear_explicit(&sched->g_lock, memory_order_release);
    return f;
}

static bool global_push_trampoline(void *spmc_lfq, void *el_buf, size_t el_size, void *ctx) {
    (void)spmc_lfq;
    fiber_t *f;
    memcpy(&f, el_buf, el_size);
    scheduler_t* sched = (scheduler_t*) ctx;

    return global_push(sched, f);
}

bool worker_push(worker_t *worker, fiber_t *fiber) {
    if (fiber->pinned_worker_id >= 0) {
        if (fiber->pinned_worker_id != (int32_t)worker->id) return false;
        fiber->next = NULL;
        if (worker->pinned_tail) worker->pinned_tail->next = fiber;
        else worker->pinned_head = fiber;
        worker->pinned_tail = fiber;
        return true;
    }

    if (!worker->next) {
        worker->next = fiber;
        return true;
    }
    if (!worker->next) {
        worker->next = fiber;
        return true;
    }
    else return spmc_lfq_push(worker->queue, &fiber, global_push_trampoline, worker->sched);
}

fiber_t *worker_pop(worker_t *worker) {
    if (worker->next) {
        fiber_t *f = worker->next;
        worker->next = NULL;
        return f;
    }
    fiber_t *out = NULL;
    if (spmc_lfq_pop_into(worker->queue, &out)) {
        return out;
    }
    return NULL;

}

static inline uint32_t xorshift32(uint32_t *state) {
    uint32_t x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    return *state = x;
}

static fiber_t *find_work(worker_t *worker) {
    scheduler_t *sched = worker->sched;
    fiber_t *f = NULL;
    if (++worker->tick % GLOBAL_TICKS == 0) {
        f = global_pop(sched);
        if (f) return f;
    }

    f = worker_pop(worker);
    if (f) return f;

    f = global_pop(sched);
    if (f) return f;

    if (sched->n_workers > 1) {
        uint32_t start = xorshift32(&worker->rng_state) % sched->n_workers;
        for (uint32_t i = 0; i < sched->n_workers; i++) {
            uint32_t idx = (start + i) % sched->n_workers;
            if (idx == worker->id) continue;

            worker_t *victim = sched->workers[idx];
            if (spmc_lfq_steal_into(worker->queue, victim->queue, &f)) {
                return f;
            }
            
        }
    }
    return NULL;
}

void idle_loop(void) {
    worker_t *w = current_worker;
    scheduler_t *sched = w->sched;
    while(w->is_running) {
        fiber_t *f = find_work(w);
        if (f) {
            w->current_fiber = f;
            atomic_store_explicit(&w->current_fiber->status, FIBER_RUNNING, memory_order_release);
            co_switch(&w->idle_fiber->rsp, f->rsp);
            w->current_fiber = w->idle_fiber;
            fiber_status_t st = atomic_load_explicit(&f->status, memory_order_acquire);

            if (st == FIBER_DONE) {
                atomic_fetch_sub_explicit(&sched->active_fibers, 1, memory_order_release);
                fiber_t *waiter = atomic_exchange_explicit(&f->joiner, JOINER_DONE, memory_order_acq_rel);
                if (f->joiner == JOINER_DETACHED) {
                    stack_free(f->stack_base);
                    free(f);
                } else if (waiter != NULL) {
                    fiber_wake(waiter);
                }
            } else if (st == FIBER_READY) {
                worker_push(w, f);
            }
            continue;
        }
        if (atomic_load_explicit(&sched->active_fibers, memory_order_acquire) == 0) {
            w->is_running = false;
            pthread_mutex_lock(&sched->sleep_mtx);
            pthread_cond_signal(&sched->sleep_cv);
            pthread_mutex_unlock(&sched->sleep_mtx);
            break;
        }
        pthread_mutex_lock(&sched->sleep_mtx);
        atomic_fetch_add_explicit(&sched->idle_workers, 1, memory_order_release);

        if (sched->g_head == NULL &&
            atomic_load_explicit(&sched->active_fibers, memory_order_acquire) > 0) {
            pthread_cond_wait(&sched->sleep_cv, &sched->sleep_mtx);
        }
        atomic_fetch_sub_explicit(&sched->idle_workers, 1, memory_order_relaxed);
        pthread_mutex_unlock(&sched->sleep_mtx);
    }
    co_switch(&w->idle_fiber->rsp, w->main_rsp);
}