#include "co/fiber.h"
#include "co/scheduler.h"
#include <stddef.h>
#include <stdlib.h>


void fiber_trampoline(void) {
    scheduler_t *sched = current_scheduler;
    struct fiber *f = sched->current_fiber;
    f->func(f->arg);
    f->status = FIBER_DONE;
    co_switch(&f->rsp, sched->main_rsp);
    exit(EXIT_FAILURE);
}