#ifndef CO_INTERNAL_H
#define CO_INTERNAL_H

#include "co/scheduler.h"

typedef struct io_wait {
    struct io_wait *next;
    fiber_t *fiber;
    uint64_t token;
    int fd;
} io_wait_t;

void scheduler_notify(scheduler_t *sched);
void fiber_release(fiber_t *fiber);
void fiber_switch(fiber_t *from, fiber_t *to);
void fiber_finish_first_switch(fiber_t *fiber);

#endif
