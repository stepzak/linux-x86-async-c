#include "internal.h"
#include "co/spin.h"
#include "co/stack_pool.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#ifdef CO_TSAN
#include <sanitizer/tsan_interface.h>
#endif

#define GLOBAL_TICKS 61
#define MAX_EVENTS 64
#define SCHED_WAKE_TOKEN 1

_Thread_local worker_t *current_worker = NULL;

void worker_init_current(worker_t *worker) { current_worker = worker; }

worker_t *worker_current(void) {
    atomic_signal_fence(memory_order_seq_cst);
    return current_worker;
}

void scheduler_notify(scheduler_t *sched) {
    pthread_mutex_lock(&sched->sleep_mtx);
    /* Queue publication precedes this generation change. A would-be sleeper
     * rechecks it under the same mutex after searching for work. */
    ++sched->work_epoch;
    pthread_cond_broadcast(&sched->sleep_cv);
    if (atomic_load_explicit(&sched->is_polling, memory_order_acquire)) {
        uint64_t one = 1;
        ssize_t result;
        do { result = write(sched->wake_event_fd, &one, sizeof(one)); }
        while (result < 0 && errno == EINTR);
    }
    pthread_mutex_unlock(&sched->sleep_mtx);
}

bool global_push(scheduler_t *sched, fiber_t *fiber) {
    if (!sched || !fiber) { errno = EINVAL; return false; }
    if (fiber->pinned_worker_id >= 0)
        return worker_push(sched->workers[fiber->pinned_worker_id], fiber);
    fiber->next = NULL;
    while (atomic_flag_test_and_set_explicit(&sched->g_lock, memory_order_acquire)) cpu_relax();
    if (sched->g_tail) sched->g_tail->next = fiber;
    else sched->g_head = fiber;
    sched->g_tail = fiber;
    atomic_flag_clear_explicit(&sched->g_lock, memory_order_release);
    scheduler_notify(sched);
    return true;
}

fiber_t *global_pop(scheduler_t *sched) {
    while (atomic_flag_test_and_set_explicit(&sched->g_lock, memory_order_acquire)) cpu_relax();
    fiber_t *f = sched->g_head;
    if (f) {
        sched->g_head = f->next;
        if (!sched->g_head) sched->g_tail = NULL;
        f->next = NULL;
    }
    atomic_flag_clear_explicit(&sched->g_lock, memory_order_release);
    return f;
}

static bool global_push_trampoline(void *queue, void *el, size_t size, void *ctx) {
    (void)queue;
    fiber_t *f;
    memcpy(&f, el, size);
    return global_push(ctx, f);
}

bool worker_push(worker_t *worker, fiber_t *fiber) {
    if (!worker || !fiber) { errno = EINVAL; return false; }
    if (fiber->pinned_worker_id >= 0) {
        worker = fiber->sched->workers[fiber->pinned_worker_id];
        if (worker_current() != worker) {
            fiber_t *head = atomic_load_explicit(&worker->remote_inbox, memory_order_relaxed);
            do { fiber->next = head; }
            while (!atomic_compare_exchange_weak_explicit(&worker->remote_inbox, &head, fiber,
                                                         memory_order_release, memory_order_relaxed));
        } else {
            fiber->next = NULL;
            if (worker->pinned_tail) worker->pinned_tail->next = fiber;
            else worker->pinned_head = fiber;
            worker->pinned_tail = fiber;
        }
        scheduler_notify(worker->sched);
        return true;
    }

    /* Remote producers must not write the owner's single-producer queue. */
    if (worker_current() != worker) return global_push(worker->sched, fiber);
    if (!worker->next) worker->next = fiber;
    else if (!spmc_lfq_push(worker->queue, &fiber, global_push_trampoline, worker->sched)) return false;
    scheduler_notify(worker->sched);
    return true;
}

fiber_t *worker_pop(worker_t *worker) {
    /* The inbox is a LIFO stack; reverse the detached batch into FIFO order. */
    fiber_t *batch = atomic_exchange_explicit(&worker->remote_inbox, NULL, memory_order_acquire);
    fiber_t *head = NULL, *tail = batch;
    while (batch) {
        fiber_t *next = batch->next;
        batch->next = head;
        head = batch;
        batch = next;
    }
    if (head) {
        if (worker->pinned_tail) worker->pinned_tail->next = head;
        else worker->pinned_head = head;
        worker->pinned_tail = tail;
    }
    fiber_t *out;
    bool fair = (++worker->local_tick % GLOBAL_TICKS) == 0;
    if (fair && spmc_lfq_pop_into(worker->queue, &out)) return out;
    if (worker->pinned_head && (worker->local_tick % 3 == 0 || !worker->next)) {
        out = worker->pinned_head;
        worker->pinned_head = out->next;
        if (!worker->pinned_head) worker->pinned_tail = NULL;
        out->next = NULL;
        return out;
    }
    if (worker->next) {
        out = worker->next;
        worker->next = NULL;
        return out;
    }
    if (spmc_lfq_pop_into(worker->queue, &out)) return out;
    return NULL;
}

static uint32_t xorshift32(uint32_t *state) {
    uint32_t x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    return *state = x;
}

static fiber_t *find_work(worker_t *worker) {
    scheduler_t *sched = worker->sched;
    fiber_t *f;
    if (++worker->tick % GLOBAL_TICKS == 0 && (f = global_pop(sched))) return f;
    if ((f = worker_pop(worker))) return f;
    if ((f = global_pop(sched))) return f;
    uint32_t start = xorshift32(&worker->rng_state) % sched->n_workers;
    for (uint32_t i = 0; i < sched->n_workers; ++i) {
        uint32_t idx = (start + i) % sched->n_workers;
        if (idx != worker->id && spmc_lfq_steal_into(worker->queue, sched->workers[idx]->queue, &f)) return f;
    }
    return NULL;
}

static void epoll_loop(scheduler_t *sched, int timeout) {
    struct epoll_event events[MAX_EVENTS];
    int nfds;
    do { nfds = epoll_wait(sched->epoll_fd, events, MAX_EVENTS, timeout); }
    while (nfds < 0 && errno == EINTR);
    if (nfds < 0) {
        atomic_store_explicit(&sched->run_error, errno, memory_order_release);
        scheduler_notify(sched);
        return;
    }
    for (int i = 0; i < nfds; ++i) {
        if (events[i].data.u64 == SCHED_WAKE_TOKEN) {
            uint64_t value;
            ssize_t result;
            do { result = read(sched->wake_event_fd, &value, sizeof(value)); }
            while (result < 0 && errno == EINTR);
            continue;
        }

        /* A token can outlive its registration in an already returned epoll
         * batch. Lookup under io_mtx discards such events without touching f. */
        pthread_mutex_lock(&sched->io_mtx);
        for (io_wait_t *wait = sched->io_waits; wait; wait = wait->next) {
            if (wait->token == events[i].data.u64) {
                wait->fiber->revents = events[i].events;
                fiber_wake(wait->fiber);
                break;
            }
        }
        pthread_mutex_unlock(&sched->io_mtx);
    }
}

static void finish_fiber(scheduler_t *sched, fiber_t *f) {
    atomic_fetch_sub_explicit(&sched->active_fibers, 1, memory_order_acq_rel);

    /* Publishing JOINER_DONE can let the owner free f immediately. After the
     * exchange, only the detached branch still has exclusive ownership of f. */
    fiber_t *waiter = atomic_exchange_explicit(&f->joiner, JOINER_DONE, memory_order_acq_rel);
    if (waiter == JOINER_DETACHED) fiber_release(f);
    else if (waiter) fiber_wake(waiter);
    scheduler_notify(sched);
}

static void idle_loop(void *arg, void *result) {
    (void)arg; (void)result;
    worker_t *w = worker_current();
    scheduler_t *sched = w->sched;
    while (!atomic_load_explicit(&sched->run_error, memory_order_acquire)) {
        pthread_mutex_lock(&sched->sleep_mtx);
        uint64_t epoch = sched->work_epoch;
        pthread_mutex_unlock(&sched->sleep_mtx);
        /* Keep I/O progressing even when runnable tasks never exhaust queues. */
        if ((w->tick % GLOBAL_TICKS) == 0) {
            bool expected = false;
            if (atomic_compare_exchange_strong(&sched->is_polling, &expected, true)) {
                epoll_loop(sched, 0);
                atomic_store(&sched->is_polling, false);
                scheduler_notify(sched);
            }
        }
        fiber_t *f = find_work(w);
        if (f) {
            w->current_fiber = f;
            atomic_store_explicit(&f->status, FIBER_RUNNING, memory_order_release);
            fiber_switch(w->idle_fiber, f);
            w->current_fiber = w->idle_fiber;
            fiber_status_t status = atomic_load_explicit(&f->status, memory_order_acquire);
            if (status == FIBER_PARKING) {
                /* Successful publication is our final access: another worker
                 * may wake, run, join, and release f as soon as WAITING appears. */
                if (!atomic_compare_exchange_strong_explicit(&f->status, &status, FIBER_WAITING,
                                                             memory_order_acq_rel, memory_order_acquire))
                    worker_push(w, f);
            } else if (status == FIBER_READY) worker_push(w, f);
            else if (status == FIBER_DONE) finish_fiber(sched, f);
            continue;
        }
        pthread_mutex_lock(&sched->sleep_mtx);
        if (atomic_load_explicit(&sched->active_fibers, memory_order_acquire) == 0 ||
            atomic_load_explicit(&sched->run_error, memory_order_acquire)) {
            pthread_mutex_unlock(&sched->sleep_mtx);
            break;
        }
        if (epoch != sched->work_epoch) {
            pthread_mutex_unlock(&sched->sleep_mtx);
            continue;
        }
        atomic_fetch_add_explicit(&sched->idle_workers, 1, memory_order_relaxed);
        bool expected = false;
        if (atomic_compare_exchange_strong(&sched->is_polling, &expected, true)) {
            pthread_mutex_unlock(&sched->sleep_mtx);
            epoll_loop(sched, -1);
            atomic_store(&sched->is_polling, false);
            scheduler_notify(sched);
            pthread_mutex_lock(&sched->sleep_mtx);
        } else {
            while (epoch == sched->work_epoch && atomic_load(&sched->active_fibers) > 0 &&
                   !atomic_load(&sched->run_error))
                pthread_cond_wait(&sched->sleep_cv, &sched->sleep_mtx);
        }
        atomic_fetch_sub_explicit(&sched->idle_workers, 1, memory_order_relaxed);
        pthread_mutex_unlock(&sched->sleep_mtx);
    }
    w->is_running = false;
    atomic_store(&w->idle_fiber->status, FIBER_DONE);
    fiber_switch(w->idle_fiber, &w->main_context);
    abort();
}

static void *worker_thread(void *arg) {
    worker_t *w = arg;
    scheduler_t *sched = w->sched;
    pthread_mutex_lock(&sched->sleep_mtx);
    /* No task may run until all threads were created, or startup was canceled. */
    while (!sched->start_workers) pthread_cond_wait(&sched->sleep_cv, &sched->sleep_mtx);
    bool abort_start = sched->abort_start;
    pthread_mutex_unlock(&sched->sleep_mtx);
    if (abort_start) return NULL;
    worker_init_current(w);
#ifdef CO_TSAN
    w->main_context.tsan_fiber = __tsan_get_current_fiber();
#endif
    w->is_running = true;
    w->current_fiber = w->idle_fiber;
    fiber_switch(&w->main_context, w->idle_fiber);
    w->current_fiber = NULL;
    worker_init_current(NULL);
    stack_cache_flush();
    return NULL;
}

void scheduler_destroy(scheduler_t *sched) {
    if (!sched || !sched->initialized) return;
    if (atomic_load(&sched->running)) { errno = EBUSY; return; }
    while (sched->all_fibers) fiber_release(sched->all_fibers);
    for (uint32_t i = 0; i < sched->n_workers; ++i) {
        worker_t *w = sched->workers[i];
        if (!w) continue;
        spmc_lfq_destroy(w->queue, NULL);
        free(w);
    }
    free(sched->workers);
    if (sched->wake_event_fd >= 0) close(sched->wake_event_fd);
    if (sched->epoll_fd >= 0) close(sched->epoll_fd);
    pthread_mutex_destroy(&sched->io_mtx);
    pthread_cond_destroy(&sched->sleep_cv);
    pthread_mutex_destroy(&sched->sleep_mtx);
    sched->initialized = false;
    sched->workers = NULL;
    stack_cache_flush();
    stack_pool_trim();
}

bool scheduler_init(scheduler_t *sched, uint32_t n_workers) {
    if (!sched) { errno = EINVAL; return false; }
    memset(sched, 0, sizeof(*sched));
    sched->epoll_fd = sched->wake_event_fd = -1;
    if (!n_workers || n_workers > INT32_MAX) { errno = EINVAL; return false; }
    atomic_flag_clear(&sched->g_lock);
    atomic_init(&sched->active_fibers, 0);
    atomic_init(&sched->idle_workers, 0);
    atomic_init(&sched->is_polling, false);
    atomic_init(&sched->running, false);
    atomic_init(&sched->run_error, 0);
    int error = pthread_mutex_init(&sched->sleep_mtx, NULL);
    if (unlikely(error)) { errno = error; return false; }
    error = pthread_cond_init(&sched->sleep_cv, NULL);
    if (unlikely(error)) { pthread_mutex_destroy(&sched->sleep_mtx); errno = error; return false; }
    error = pthread_mutex_init(&sched->io_mtx, NULL);
    if (unlikely(error)) {
        pthread_cond_destroy(&sched->sleep_cv);
        pthread_mutex_destroy(&sched->sleep_mtx);
        errno = error;
        return false;
    }
    sched->initialized = true;
    sched->io_token = SCHED_WAKE_TOKEN;
    sched->workers = calloc(n_workers, sizeof(*sched->workers));
    if (!sched->workers) goto fail;

    for (uint32_t i = 0; i < n_workers; ++i) {
        worker_t *w = aligned_alloc(CACHE_LINE_SIZE, sizeof(*w));
        if (unlikely(!w)) goto fail;
        memset(w, 0, sizeof(*w));
        sched->workers[i] = w;
        ++sched->n_workers;
        w->id = i;
        w->rng_state = i + 1;
        w->sched = sched;
        atomic_init(&w->remote_inbox, NULL);
        atomic_init(&w->main_context.status, FIBER_RUNNING);
        w->queue = spmc_lfq_create(fiber_t *, WORKER_QUEUE_CAP);
        if (unlikely(!w->queue)) goto fail;
    }
    sched->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (unlikely(sched->epoll_fd < 0)) goto fail;
    sched->wake_event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (unlikely(sched->wake_event_fd < 0)) goto fail;
    struct epoll_event event = {.events = EPOLLIN, .data.u64 = SCHED_WAKE_TOKEN};
    if (unlikely(epoll_ctl(sched->epoll_fd, EPOLL_CTL_ADD, sched->wake_event_fd, &event) < 0)) goto fail;
    return true;
fail:
    error = errno;
    scheduler_destroy(sched);
    errno = error;
    return false;
}

bool scheduler_run(scheduler_t *sched) {
    if (!sched || !sched->initialized) { errno = EINVAL; return false; }
    if (worker_current()) { errno = EBUSY; return false; }
    bool expected = false;
    if (!atomic_compare_exchange_strong(&sched->running, &expected, true)) { errno = EBUSY; return false; }
    sched->start_workers = sched->abort_start = false;
    atomic_store(&sched->run_error, 0);
    uint32_t created = 0;
    int error = 0;
    for (uint32_t i = 0; i < sched->n_workers; ++i) {
        worker_t *w = sched->workers[i];
        w->idle_fiber = fiber_create_in(sched, (task_t){.func = idle_loop});
        if (!w->idle_fiber) { error = errno; goto cleanup; }
        /* Idle contexts are registered for cleanup but are not user work. */
        atomic_fetch_sub(&sched->active_fibers, 1);
    }
    for (uint32_t i = 1; i < sched->n_workers; ++i) {
        error = pthread_create(&sched->workers[i]->os_thread, NULL, worker_thread, sched->workers[i]);
        if (error) break;
        ++created;
    }
    pthread_mutex_lock(&sched->sleep_mtx);
    sched->abort_start = error != 0;
    sched->start_workers = true;
    pthread_cond_broadcast(&sched->sleep_cv);
    pthread_mutex_unlock(&sched->sleep_mtx);
    if (!error) worker_thread(sched->workers[0]);
    for (uint32_t i = 1; i <= created; ++i) pthread_join(sched->workers[i]->os_thread, NULL);
    if (!error) error = atomic_load(&sched->run_error);
cleanup:
    for (uint32_t i = 0; i < sched->n_workers; ++i) {
        worker_t *w = sched->workers[i];
        if (w->idle_fiber) { fiber_release(w->idle_fiber); w->idle_fiber = NULL; }
    }
    stack_cache_flush();
    atomic_store(&sched->running, false);
    if (error) { errno = error; return false; }
    return true;
}
