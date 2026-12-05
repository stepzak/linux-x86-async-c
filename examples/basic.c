/* Example: borrow stack-local inputs, submit a child, and join before returning. */
#include <co/scheduler.h>
#include <stdio.h>

static void child(void *arg, void *result) {
    fiber_yield();
    *(int *)result = *(int *)arg * 2;
}

static void root(void *arg, void *result) {
    (void)arg;
    (void)result;
    int input = 21, output = 0;
    fiber_t *task = fiber_create((task_t){
        .func = child, .arg = &input, .res_ptr = &output
    });
    if (!task) {
        perror("fiber_create");
        return;
    }
    worker_push(worker_current(), task);
    fiber_join(task);
    printf("Success! Result = %d\n", output);
}

int main(void) {
    scheduler_t scheduler;
    if (!scheduler_init(&scheduler, 4)) return 1;

    fiber_t *task = fiber_spawn_in(&scheduler, (task_t){.func = root});
    if (!task || !fiber_detach(task)) {
        scheduler_destroy(&scheduler);
        return 1;
    }
    bool ok = scheduler_run(&scheduler);
    scheduler_destroy(&scheduler);
    return ok ? 0 : 1;
}
