#include "co/scheduler.h"

_Thread_local scheduler_t *current_scheduler = NULL;

void scheduler_init_current(scheduler_t *scheduler) {
    current_scheduler = scheduler;
}