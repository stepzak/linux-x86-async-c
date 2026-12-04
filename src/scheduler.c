#include "co/scheduler.h"
#include "co/fiber.h"
#include "co/queue.h"
#include "co/spin.h"
#include "co/stack_pool.h"
#include <errno.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#define GLOBAL_TICKS 61
#define MAX_EVENTS 64
#define SCHED_WAKE_PTR (void*)1

_Thread_local worker_t *current_worker = NULL;

void worker_init_current(worker_t *worker) {
    current_worker = worker;
}

bool global_push(scheduler_t *sched, fiber_t *fiber) {
    fiber->next = NULL;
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
    bool ok = spmc_lfq_push(worker->queue, &fiber, global_push_trampoline, worker->sched);
    if (ok && atomic_load_explicit(&worker->sched->idle_workers, memory_order_acquire) > 0) {
        pthread_mutex_lock(&worker->sched->sleep_mtx);
        pthread_cond_signal(&worker->sched->sleep_cv);
        pthread_mutex_unlock(&worker->sched->sleep_mtx);
    }
    return ok;
}

fiber_t *worker_pop(worker_t *worker) {
    if (!worker->pinned_head && atomic_load_explicit(&worker->remote_inbox, memory_order_acquire) != NULL) {
    fiber_t *batch = atomic_exchange_explicit(&worker->remote_inbox, NULL, memory_order_acquire);
    while (batch) {
        fiber_t *next = batch->next;
        batch->next = worker->pinned_head;
        worker->pinned_head = batch;
        if (!worker->pinned_tail) worker->pinned_tail = batch;
        batch = next;
    }
}
    if (worker->next) {
        fiber_t *f = worker->next;
        worker->next = NULL;
        return f;
    }
    if (worker->pinned_head) {
        fiber_t *out = worker->pinned_head;
        worker->pinned_head = out->next;
        if (!worker->pinned_head) {
            worker->pinned_tail = NULL;
        }
        out->next = NULL;
        return out;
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

            fiber_status_t parking = FIBER_PARKING;

            if (st == FIBER_PARKING) {
                if (!atomic_compare_exchange_strong_explicit(&f->status, &parking, FIBER_PARKING, memory_order_acq_rel, memory_order_acquire)) {
                    
                    worker_push(w, f);
                }
            }

            else if (st == FIBER_DONE) {
                atomic_fetch_sub_explicit(&sched->active_fibers, 1, memory_order_release);
                fiber_t *waiter = atomic_exchange_explicit(&f->joiner, JOINER_DONE, memory_order_acq_rel);
                if (waiter == JOINER_DETACHED) {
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
            pthread_cond_broadcast(&sched->sleep_cv);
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

static void* worker_thread(void *arg) {
    worker_t *w = (worker_t*) arg;
    worker_init_current(w);

    task_t task = { .func = (task_func_t)idle_loop };

    w->idle_fiber = fiber_create_in(w->sched, task);
    atomic_fetch_sub_explicit(&w->sched->active_fibers, 1, memory_order_release);

    w->is_running = true;
    w->current_fiber = w->idle_fiber;
    co_switch(&w->main_rsp, w->idle_fiber->rsp);
    stack_free(w->idle_fiber->stack_base);
    free(w->idle_fiber);
    return NULL;
}

/// USED ONLY BEFORE RUNTIME STARTS
static void worker_destroy(worker_t *worker) {
    if (unlikely(!worker)) return;

    spmc_lfq_destroy(worker->queue, NULL);
    free(worker);
}

bool scheduler_init(scheduler_t *sched, uint32_t n_workers) {
    memset(sched, 0, sizeof(*sched));
    sched->n_workers = n_workers;
    atomic_flag_clear(&sched->g_lock);
    pthread_mutex_init(&sched->sleep_mtx, NULL);
    pthread_cond_init(&sched->sleep_cv, NULL);

    sched->workers = calloc(n_workers, sizeof(worker_t*));
    if (unlikely(!sched->workers)) {
        errno = ENOMEM;
        return false;
    }
    sched->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (unlikely(sched->epoll_fd < 0)) {
        goto cleanup_workers_queue;
        //done
    }
    sched->wake_event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    struct epoll_event ev = {
        .events = EPOLLIN,
        .data.ptr = SCHED_WAKE_PTR
    };
    if (unlikely(sched->wake_event_fd < 0 || epoll_ctl(sched->epoll_fd, EPOLL_CTL_ADD, sched->wake_event_fd, &ev) < 0)) {
        goto cleanup_efd;
        //done
    }

    uint32_t init_workers = 0;

    for (init_workers = 0; init_workers < n_workers; init_workers++) {
        worker_t *w = aligned_alloc(CACHE_LINE_SIZE, sizeof(worker_t));
        if (unlikely(!w)) {
            errno = ENOMEM;
            goto cleanup_workers;
            //done
        }
        memset(w, 0, sizeof(*w));
        w->id = init_workers;
        w->sched = sched;
        w->rng_state = init_workers + 1;
        w->queue = spmc_lfq_create(fiber_t*, WORKER_QUEUE_CAP);
        if (unlikely(!w->queue)) {
            errno = ENOMEM;
            init_workers++;
            goto cleanup_workers;
            //done
        }
        sched->workers[init_workers] = w;
    }

    return true;

    cleanup_workers:
        for (uint32_t k = 0; k < init_workers; k++) {
            worker_destroy(sched->workers[k]);
        }

    cleanup_efd:
        close(sched->wake_event_fd);

    cleanup_epoll_fd:
        close(sched->epoll_fd);

    cleanup_workers_queue: 
        free(sched->workers);


    return false;
}

bool scheduler_run(scheduler_t *sched) {
    for (uint32_t i = 1; i < sched->n_workers; ++i) {
        pthread_create(&sched->workers[i]->os_thread, NULL, worker_thread, sched->workers[i]);
    }
    worker_thread(sched->workers[0]);
    for (uint32_t i = 1; i < sched->n_workers; ++i) {
        pthread_join(sched->workers[i]->os_thread, NULL);
    }
    return true;
}