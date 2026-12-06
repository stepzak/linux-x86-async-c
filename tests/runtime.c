#include "co/scheduler.h"
#include "co/io.h"
#include <errno.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <time.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s (errno=%d)\n", __FILE__, __LINE__, #expr, errno); abort(); \
} } while (0)

static void pause_ms(long ms) {
    struct timespec delay = {.tv_sec = ms / 1000, .tv_nsec = (ms % 1000) * 1000000};
    while (nanosleep(&delay, &delay) < 0 && errno == EINTR) {}
}

static _Atomic unsigned completed;
static void yielding_child(void *arg, void *result) {
    unsigned n = (unsigned)(uintptr_t)arg;
    for (unsigned i = 0; i < 12; ++i) fiber_yield();
    *(unsigned *)result = n * 2;
    atomic_fetch_add(&completed, 1);
}

static void join_stress(void *arg, void *result) {
    (void)arg; (void)result;
    enum { COUNT = 1200 };
    fiber_t *children[COUNT];
    unsigned values[COUNT];
    for (unsigned i = 0; i < COUNT; ++i) {
        children[i] = fiber_create((task_t){.func = yielding_child, .arg = (void *)(uintptr_t)i,
                                                       .res_ptr = &values[i]});
        CHECK(children[i]);
        CHECK(worker_push(worker_current(), children[i]));
    }
    for (unsigned i = 0; i < COUNT; ++i) {
        CHECK(fiber_join(children[i]) == &values[i]);
        CHECK(values[i] == 2 * i);
    }
    CHECK(atomic_load(&completed) == COUNT);
    errno = 0;
    CHECK(fiber_join(worker_current()->current_fiber) == NULL && errno == EDEADLK);
}

static void wake_stress(void *arg, void *result) {
    (void)arg; (void)result;
    for (unsigned i = 0; i < 5000; ++i) {
        fiber_prepare_park();
        fiber_wake(worker_current()->current_fiber);
        fiber_park();
        CHECK(atomic_load(&worker_current()->current_fiber->status) == FIBER_RUNNING);
    }
}

struct wake_request { fiber_t *fiber; _Atomic bool ready; _Atomic bool stop; };
static void *external_waker(void *arg) {
    struct wake_request *request = arg;
    while (!atomic_load_explicit(&request->stop, memory_order_acquire)) {
        fiber_status_t status = atomic_load_explicit(&request->fiber->status, memory_order_acquire);
        if ((status == FIBER_PARKING || status == FIBER_WAITING) &&
            atomic_exchange_explicit(&request->ready, false, memory_order_acq_rel))
            fiber_wake(request->fiber);
        else pause_ms(1);
    }
    return NULL;
}

static void remote_parking(void *arg, void *result) {
    (void)arg; (void)result;
    struct wake_request request = {.fiber = worker_current()->current_fiber};
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, external_waker, &request) == 0);
    uint32_t owner = worker_current()->id;
    for (unsigned i = 0; i < 100; ++i) {
        fiber_prepare_park();
        atomic_store_explicit(&request.ready, true, memory_order_release);
        fiber_park();
        CHECK(worker_current()->id == owner);
    }
    atomic_store_explicit(&request.stop, true, memory_order_release);
    CHECK(pthread_join(thread, NULL) == 0);
}

struct migration_state {
    fiber_t *child;
    _Atomic bool ready;
    _Atomic bool blocked;
    _Atomic bool finished;
};

static void migrant(void *arg, void *result) {
    (void)result;
    struct migration_state *state = arg;
    uint32_t first_worker = worker_current()->id;
    fiber_prepare_park();
    atomic_store_explicit(&state->ready, true, memory_order_release);
    fiber_park();
    CHECK(worker_current()->id != first_worker);
    atomic_store_explicit(&state->finished, true, memory_order_release);
}

static void migration_waker(void *arg, void *result) {
    (void)result;
    struct migration_state *state = arg;
    while (!atomic_load_explicit(&state->blocked, memory_order_acquire)) fiber_yield();
    fiber_wake(state->child);
}

static void migration_check(void *arg, void *result) {
    (void)arg; (void)result;
    struct migration_state state = {0};
    state.child = fiber_create((task_t){.func = migrant, .arg = &state});
    CHECK(state.child && worker_push(worker_current(), state.child));
    fiber_t *waker = fiber_create((task_t){.func = migration_waker, .arg = &state});
    CHECK(waker);
    waker->pinned_worker_id = 1;
    CHECK(global_push(worker_current()->sched, waker));
    while (!atomic_load_explicit(&state.ready, memory_order_acquire)) fiber_yield();
    /* Hold worker 0 so the parked child must resume and finish on another worker. */
    atomic_store_explicit(&state.blocked, true, memory_order_release);
    while (!atomic_load_explicit(&state.finished, memory_order_acquire)) sched_yield();
    fiber_join(state.child);
    fiber_join(waker);
}

static void io_interrupt(void *arg, void *result) {
    (void)arg; (void)result;
    struct wake_request request = {.fiber = worker_current()->current_fiber};
    async_fd_t afd = async_fd_init(eventfd(0, EFD_NONBLOCK));
    CHECK(afd.fd >= 0);
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, external_waker, &request) == 0);
    /* External wake is deliberately issued only after registration and parking. */
    atomic_store_explicit(&request.ready, true, memory_order_release);
    bool ok;
    uint32_t events = co_wait_fd(&afd, EPOLLIN, &ok);
    CHECK(events == 0 && !ok && errno == EINTR);
    atomic_store_explicit(&request.stop, true, memory_order_release);
    CHECK(pthread_join(thread, NULL) == 0);
    CHECK(async_fd_close(&afd) == 0);
}

struct writer_request { int fd; };
static void *delayed_write(void *arg) {
    int fd = ((struct writer_request *)arg)->fd;
    pause_ms(10);
    uint64_t one = 1;
    CHECK(write(fd, &one, sizeof(one)) == sizeof(one));
    return NULL;
}

static void io_checks(void *arg, void *result) {
    (void)arg; (void)result;
    uint32_t owner = worker_current()->id;
    async_fd_t afd = async_fd_init(eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC));
    CHECK(afd.fd >= 0);
    for (unsigned i = 0; i < 1000; ++i) {
        bool ok = false;
        CHECK(co_wait_fd(&afd, EPOLLIN, &ok) & EPOLLIN);
        CHECK(ok && worker_current()->id == owner);
        uint64_t value, one = 1;
        CHECK(read(afd.fd, &value, sizeof(value)) == sizeof(value));
        CHECK(write(afd.fd, &one, sizeof(one)) == sizeof(one));
    }
    uint64_t value;
    CHECK(read(afd.fd, &value, sizeof(value)) == sizeof(value));
    struct writer_request request = {.fd = afd.fd};
    pthread_t writer;
    CHECK(pthread_create(&writer, NULL, delayed_write, &request) == 0);
    bool ok = false;
    CHECK(co_wait_fd(&afd, EPOLLIN, &ok) & EPOLLIN);
    CHECK(ok && worker_current()->id == owner);
    CHECK(pthread_join(writer, NULL) == 0);
    CHECK(async_fd_close(&afd) == 0);
    CHECK(co_wait_fd(&afd, EPOLLIN, &ok) == 0 && !ok && errno == EINVAL);
    /* Valid, closed descriptor reaches the epoll_ctl failure path. */
    afd = async_fd_init(eventfd(0, EFD_NONBLOCK));
    CHECK(afd.fd >= 0 && close(afd.fd) == 0);
    CHECK(co_wait_fd(&afd, EPOLLIN, &ok) == 0 && !ok && errno == EBADF);
    CHECK(atomic_load(&worker_current()->current_fiber->status) == FIBER_RUNNING);

    int pair[2];
    CHECK(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, pair) == 0);
    afd = async_fd_init(pair[0]);
    CHECK(close(pair[1]) == 0);
    uint32_t events = co_wait_fd(&afd, EPOLLIN, &ok);
    CHECK(ok && (events & (EPOLLIN | EPOLLHUP)));
    CHECK(async_fd_close(&afd) == 0);
}

struct load_state { _Atomic bool done; };
static void busy_fiber(void *arg, void *result) {
    (void)result;
    struct load_state *state = arg;
    while (!atomic_load_explicit(&state->done, memory_order_acquire)) fiber_yield();
}

static void io_under_load(void *arg, void *result) {
    (void)arg; (void)result;
    struct load_state state = {0};
    fiber_t *busy = fiber_create_pinned((task_t){.func = busy_fiber, .arg = &state});
    CHECK(busy && worker_push(worker_current(), busy));
    async_fd_t afd = async_fd_init(eventfd(1, EFD_NONBLOCK));
    CHECK(afd.fd >= 0);
    bool ok;
    CHECK(co_wait_fd(&afd, EPOLLIN, &ok) & EPOLLIN);
    CHECK(ok);
    atomic_store_explicit(&state.done, true, memory_order_release);
    fiber_join(busy);
    CHECK(async_fd_close(&afd) == 0);
}

static void fd_waiter(void *arg, void *result) {
    (void)result;
    bool ok;
    CHECK(co_wait_fd(arg, EPOLLIN, &ok) & EPOLLIN);
    CHECK(ok);
}

static void io_conflict(void *arg, void *result) {
    (void)arg; (void)result;
    async_fd_t afd = async_fd_init(eventfd(0, EFD_NONBLOCK));
    CHECK(afd.fd >= 0);
    fiber_t *child = fiber_create_pinned((task_t){.func = fd_waiter, .arg = &afd});
    CHECK(child && worker_push(worker_current(), child));
    while (atomic_load_explicit(&child->status, memory_order_acquire) != FIBER_WAITING) fiber_yield();
    async_fd_t duplicate = async_fd_init(afd.fd);
    bool ok;
    CHECK(co_wait_fd(&duplicate, EPOLLIN, &ok) == 0 && !ok && errno == EBUSY);
    CHECK(async_fd_close(&afd) == -1 && errno == EBUSY);
    uint64_t one = 1;
    CHECK(write(afd.fd, &one, sizeof(one)) == sizeof(one));
    fiber_join(child);
    CHECK(async_fd_close(&afd) == 0);
}

static void noop(void *arg, void *result) { (void)arg; (void)result; }
static void detach_checks(void *arg, void *result) {
    (void)arg; (void)result;
    fiber_t *child = fiber_create((task_t){.func = noop});
    CHECK(child && worker_push(worker_current(), child));
    while (atomic_load_explicit(&child->joiner, memory_order_acquire) != JOINER_DONE) fiber_yield();
    CHECK(fiber_detach(child));
    child = fiber_create_pinned((task_t){.func = noop});
    CHECK(child && fiber_detach(child));
    CHECK(worker_push(worker_current(), child));
    errno = 0;
    CHECK(fiber_join(child) == NULL && errno == EINVAL);
}

static void run_case(unsigned workers, task_func_t task, bool pinned) {
    scheduler_t sched;
    CHECK(scheduler_init(&sched, workers));
    fiber_t *root = fiber_create_in(&sched, (task_t){.func = task});
    CHECK(root);
    if (pinned) root->pinned_worker_id = 0;
    CHECK(fiber_detach(root));
    CHECK(global_push(&sched, root));
    CHECK(scheduler_run(&sched));
    CHECK(atomic_load(&sched.active_fibers) == 0);
    CHECK(worker_current() == NULL);
    CHECK(sched.all_fibers == NULL);
    /* A scheduler can also be run again after becoming empty. */
    CHECK(scheduler_run(&sched));
    scheduler_destroy(&sched);
    scheduler_destroy(&sched);
}

int main(int argc, char **argv) {
    unsigned workers = argc > 1 ? (unsigned)atoi(argv[1]) : 4;
    scheduler_t invalid;
    CHECK(!scheduler_init(&invalid, 0) && errno == EINVAL);
    scheduler_destroy(&invalid);
    run_case(workers, join_stress, false);
    run_case(workers, wake_stress, false);
    run_case(workers, remote_parking, true);
    if (workers > 1) run_case(workers, migration_check, true);
    run_case(workers, io_checks, true);
    run_case(workers, io_interrupt, true);
    run_case(workers, io_under_load, true);
    run_case(workers, io_conflict, true);
    run_case(workers, detach_checks, true);
    /* destroy also reclaims unsubmitted and completed, unjoined fibers. */
    scheduler_t sched;
    CHECK(scheduler_init(&sched, workers));
    CHECK(fiber_create_in(&sched, (task_t){.func = noop}));
    scheduler_destroy(&sched);
    CHECK(scheduler_init(&sched, workers));
    CHECK(fiber_spawn_in(&sched, (task_t){.func = noop}));
    CHECK(scheduler_run(&sched));
    scheduler_destroy(&sched);
    printf("runtime: %u workers passed\n", workers);
    return 0;
}
