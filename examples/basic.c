#include "co/scheduler.h"
#include <stdio.h>

void child_fn(void *arg, void *res_ptr) {
    int val = *(int*)arg;
    fiber_yield();
    *(int*)res_ptr = val * 2;
}

void root_fn(void *arg, void *res_ptr) {
    (void)arg; (void)res_ptr;
    int in = 21, out = 0;

    fiber_t *child = fiber_create((task_t){ .func = child_fn, .arg = &in, .res_ptr = &out });
    worker_push(current_worker, child);

    fiber_join(child);
    printf("Success! Result = %d\n", out);
}

int main(void) {
    scheduler_t sched;
    if (!scheduler_init(&sched, 4)) return 1;

    fiber_t *root = fiber_spawn_in(&sched, (task_t){ .func = root_fn });
    if (!root || !fiber_detach(root)) { scheduler_destroy(&sched); return 1; }

    bool ok = scheduler_run(&sched);
    scheduler_destroy(&sched);
    return ok ? 0 : 1;
}
