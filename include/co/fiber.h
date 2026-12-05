#ifndef FIBER_H
#define FIBER_H
#include <stddef.h>
#include <stdint.h>
#include "task.h"

#define JOINER_DONE ((fiber_t*)0x1)
#define JOINER_DETACHED ((fiber_t*)0x2)

typedef enum {
    FIBER_READY = 0,
    FIBER_RUNNING,
    FIBER_WAITING,
    FIBER_DONE,
    FIBER_IDLE,
    FIBER_PARKING
} fiber_status_t;


typedef struct fiber_t fiber_t;
typedef struct scheduler scheduler_t;

struct fiber_t {
    void* rsp;
    void* stack_base;
    size_t stack_size;

    _Atomic(fiber_status_t) status;

    int32_t pinned_worker_id; //-1 = no pin

    task_t task;

    void *wait_handle;
    _Atomic uint32_t wait_events;
    _Atomic(fiber_t*) joiner;

    scheduler_t *sched;

    fiber_t *all_prev;
    fiber_t *all_next;
    void *asan_fake_stack;
    void *tsan_fiber;

    fiber_t *next; //global queue
    uint32_t revents;
};

extern void co_switch(void** old_sp, void* new_sp);

fiber_t *fiber_create(task_t task);
fiber_t *fiber_create_pinned(task_t task);
fiber_t *fiber_create_in(scheduler_t *sched, task_t task);

#endif //FIBER_H
