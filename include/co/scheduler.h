#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <stdbool.h>
#include <pthread.h>
#include <stdatomic.h>
#include "queue.h"
#include "fiber.h"

#define WORKER_QUEUE_CAP 256

typedef struct worker {
    alignas(CACHE_LINE_SIZE) char _pad;
    fiber_t main_context;

    fiber_t *current_fiber;
    fiber_t *idle_fiber;
    
    bool is_running;
    uint32_t id;
    uint32_t tick;
    uint32_t local_tick;
    uint32_t rng_state;

    _Atomic(fiber_t*) remote_inbox;

    fiber_t *next;
    spmc_lfq_t(fiber_t*) queue;

    fiber_t *pinned_head;
    fiber_t *pinned_tail;

    scheduler_t *sched;
    pthread_t os_thread;
} worker_t;

struct scheduler {
    worker_t **workers;
    uint32_t n_workers;

    atomic_flag g_lock;
    fiber_t* g_head;
    fiber_t* g_tail;
    fiber_t *all_fibers;

    _Atomic(size_t) active_fibers;
    _Atomic(uint32_t) idle_workers;
    pthread_mutex_t sleep_mtx;
    pthread_cond_t sleep_cv;

    int epoll_fd;
    int wake_event_fd;
    _Atomic(bool) is_polling;
    _Atomic(bool) running;
    _Atomic(int) run_error;
    uint64_t work_epoch;
    bool initialized;
    bool start_workers;
    bool abort_start;
    pthread_mutex_t io_mtx;
    struct io_wait *io_waits;
    uint64_t io_token;
};

extern _Thread_local worker_t *current_worker;
void worker_init_current(worker_t *worker);

worker_t *worker_current(void);
bool worker_push(worker_t *worker, fiber_t *fiber);
fiber_t *worker_pop(worker_t *worker);

bool scheduler_init(scheduler_t *sched, uint32_t n_workers);

bool scheduler_run(scheduler_t *sched);
void scheduler_destroy(scheduler_t *sched);

bool global_push(scheduler_t *sched, fiber_t *fiber);
fiber_t *global_pop(scheduler_t* sched);

fiber_t *fiber_spawn_in(scheduler_t *sched, task_t task);

void fiber_yield(void);
void fiber_wake(fiber_t *target);
void *fiber_join(fiber_t *target);

void fiber_prepare_park(void);
void fiber_park(void);

bool fiber_detach(fiber_t *target);

#endif //SCHEDULER_H
