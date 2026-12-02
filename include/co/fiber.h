#ifndef FIBER_H
#define FIBER_H
#include <stddef.h>
#include <stdint.h>

typedef enum {
    FIBER_READY = 0,
    FIBER_RUNNING,
    FIBER_WAITING,
    FIBER_DONE
} fiber_status_t;

typedef void (*fiber_func_t)(void*);
typedef int fiber_id_t;

struct fiber {
    fiber_id_t id;
    void* rsp;
    void* stack_base;
    size_t stack_size;
    fiber_status_t status;

    fiber_func_t func;
    void *arg;
    void *result;

    void *wait_handle;
    uint32_t wait_events;

    struct fiber* next;
};

extern void co_switch(void** old_sp, void* new_sp);

#endif //FIBER_H
