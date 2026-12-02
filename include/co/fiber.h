#ifndef FIBER_H
#define FIBER_H
#include <stddef.h>
#include <stdint.h>
#include "task.h"

typedef enum {
    FIBER_READY = 0,
    FIBER_RUNNING,
    FIBER_WAITING,
    FIBER_DONE,
    FIBER_IDLE
} fiber_status_t;

typedef int fiber_id_t;

typedef struct fiber_t fiber_t;

struct fiber_t {
    fiber_id_t id;
    void* rsp;
    void* stack_base;
    size_t stack_size;

    _Atomic(fiber_status_t) status;
    int32_t pinned_worker_id; //-1 = no pin

    task_t task;

    void *wait_handle;
    _Atomic uint32_t wait_events;
    _Atomic(fiber_t*) *joiner;

    fiber_t *next; //global queue
};

extern void co_switch(void** old_sp, void* new_sp);

#endif //FIBER_H
