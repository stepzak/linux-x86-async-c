#ifndef CO_INTERNAL_H
#define CO_INTERNAL_H

/** @file internal.h Private helpers; this header is not installed. */

#include "co/scheduler.h"

/* Lives on the waiting fiber's stack. io_mtx protects lookup/removal so a poller
 * cannot retain a pointer after co_wait_fd returns and the stack is reused. */
typedef struct io_wait {
    struct io_wait *next;
    fiber_t *fiber;
    uint64_t token;
    int fd;
} io_wait_t;

/* Advance the notification generation and wake sleeping/polling workers. */
void scheduler_notify(scheduler_t *sched);
/* Unlink and release an exclusively owned, non-executing fiber. */
void fiber_release(fiber_t *fiber);
/* Wrap the assembly switch with sanitizer context notifications. */
void fiber_switch(fiber_t *from, fiber_t *to);
/* Pair the initial entry into a new stack with its first sanitizer switch. */
void fiber_finish_first_switch(fiber_t *fiber);

#endif
