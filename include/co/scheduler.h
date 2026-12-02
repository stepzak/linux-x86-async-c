#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <stdbool.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include "queue.h"
#include "fiber.h"
#include "task.h"

typedef struct scheduler scheduler_t;

typedef struct worker {
    alignas(CACHE_LINE_SIZE) char _pad;
    void *main_rsp;

    fiber_t *current_fiber;
    fiber_t *idle_fiber;
    
    bool is_running;
    uint32_t id;
    uint32_t tick;

    fiber_t *next;
    spmc_lfq_t(fiber_t*) queue;

    scheduler_t *sched;
    pthread_t *os_thread;
} worker_t;

struct scheduler {
    worker_t *workers;
    uint32_t n_workers;

    atomic_flag g_lock;
    fiber_t* g_head;
    fiber_t* g_tail;

    _Atomic(size_t) active_fibers;
    _Atomic(uint32_t) idle_workers;
    pthread_mutex_t sleep_mtx;
    pthread_cond_t sleep_cv;

    int epoll_fd;
    int wake_event_fd;
};

extern _Thread_local worker_t *current_worker;
void worker_init_current(worker_t *scheduler);

bool scheduler_init(scheduler_t *sched, uint32_t n_workers);
bool scheduler_run(scheduler_t *sched);
void scheduler_destroy(scheduler_t *sched);

fiber_t *fiber_spawn(task_t task);
fiber_t *fiber_spawn_pinned(task_t task);
void fiber_yield(void);
void *fiber_join(fiber_t *target);

#endif //SCHEDULER_H
