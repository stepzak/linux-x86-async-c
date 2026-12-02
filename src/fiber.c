#include "co/fiber.h"
#include "co/scheduler.h"
#include <stddef.h>
#include <stdlib.h>


void fiber_trampoline(void) {
    worker_t *wrk = current_worker;
    fiber_t *f = wrk->current_fiber;
    run_task(&f->task);
    f->status = FIBER_DONE;
    co_switch(&f->rsp, wrk->main_rsp);
    exit(EXIT_FAILURE);
}

fiber_t *fiber_create_inner() {}