#ifndef SCHEDULER_H
#define SCHEDULER_H

#include "fiber.h"
#include <stdbool.h>
#include "reactor.h"

struct scheduler_t {
    void *main_rsp;

    struct fiber *current_fiber;
    struct fiber *idle_fiber;
    bool is_running;

    struct fiber *ready_head;
    struct fiber *ready_tail;

    struct fiber *io_fibers;
    size_t parked_count;

};

extern _Thread_local scheduler_t *current_scheduler;
void scheduler_init_current(scheduler_t *scheduler);

#endif //SCHEDULER_H
