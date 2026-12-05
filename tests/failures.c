#include "co/scheduler.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #expr); abort(); \
} } while (0)

static int thread_calls;
static int fail_thread;
static int alloc_calls;
static int fail_alloc;

int __real_pthread_create(pthread_t *, const pthread_attr_t *, void *(*)(void *), void *);
int __wrap_pthread_create(pthread_t *thread, const pthread_attr_t *attr,
                          void *(*start)(void *), void *arg) {
    if (++thread_calls == fail_thread) return EAGAIN;
    return __real_pthread_create(thread, attr, start, arg);
}
void *__real_aligned_alloc(size_t, size_t);
void *__wrap_aligned_alloc(size_t alignment, size_t size) {
    if (++alloc_calls == fail_alloc) { errno = ENOMEM; return NULL; }
    return __real_aligned_alloc(alignment, size);
}

static void noop(void *arg, void *result) { (void)arg; (void)result; }

int main(void) {
    scheduler_t sched;
    for (int i = 1; i <= 8; ++i) {
        alloc_calls = 0;
        fail_alloc = i;
        CHECK(!scheduler_init(&sched, 4) && errno == ENOMEM);
        CHECK(!sched.initialized);
        scheduler_destroy(&sched);
    }
    fail_alloc = 0;
    CHECK(scheduler_init(&sched, 4));
    fiber_t *root = fiber_spawn_in(&sched, (task_t){.func = noop});
    CHECK(root && fiber_detach(root));
    thread_calls = 0;
    fail_thread = 2; /* One worker has already started and must be joined. */
    CHECK(!scheduler_run(&sched) && errno == EAGAIN);
    CHECK(!atomic_load(&sched.running));
    CHECK(atomic_load(&sched.active_fibers) == 1);
    for (unsigned i = 0; i < sched.n_workers; ++i) CHECK(!sched.workers[i]->idle_fiber);
    fail_thread = 0;
    CHECK(scheduler_run(&sched));
    CHECK(atomic_load(&sched.active_fibers) == 0 && sched.all_fibers == NULL);
    scheduler_destroy(&sched);
    puts("runtime: failure cleanup passed");
    return 0;
}
