#ifndef CO_INTERNAL_H
#define CO_INTERNAL_H

/** @file internal.h Private helpers; this header is not installed. */

#include "co/fiber.h"
#include "co/scheduler.h"


/* Stable I/O storage outlives every epoll batch and suspended fiber. */
bool io_table_init(scheduler_t *sched);
void io_table_destroy(scheduler_t *sched);
/* Only after all workers stop: detach wrappers before stacks can be freed. */
void io_abort(scheduler_t *sched);

void io_deliver(scheduler_t *sched, uint64_t u64_val, uint32_t events);

/* Advance the notification generation and wake sleeping/polling workers. */
void scheduler_notify(scheduler_t *sched);
/* Unlink and release an exclusively owned, non-executing fiber. */
void fiber_release(fiber_t *fiber);
/* Wrap the assembly switch with sanitizer context notifications. */
void fiber_switch(fiber_t *from, fiber_t *to);
/* Pair the initial entry into a new stack with its first sanitizer switch. */
void fiber_finish_first_switch(fiber_t *fiber);

#endif
