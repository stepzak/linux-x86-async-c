#include "co/io.h"
#include "co/scheduler.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <time.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s (errno=%d)\n", __FILE__, __LINE__, #expr, errno); abort(); \
} } while (0)

static _Atomic int tracked_fd = -1;
static _Atomic unsigned adds, mods, dels;
static _Atomic bool fail_add, fail_del, inject_stale, stale_injected;
static _Atomic bool fail_poll, block_add, add_blocked, add_released;
static _Atomic unsigned fail_allocation;
static _Atomic uint64_t first_token, stale_token;
static void pause_ms(void);

int __real_epoll_ctl(int epfd, int op, int fd, struct epoll_event *event);
int __real_epoll_wait(int epfd, struct epoll_event *events, int maxevents, int timeout);
void *__real_calloc(size_t count, size_t size);

void *__wrap_calloc(size_t count, size_t size) {
    unsigned remaining = atomic_load(&fail_allocation);
    if (remaining && atomic_fetch_sub(&fail_allocation, 1) == 1) {
        errno = ENOMEM;
        return NULL;
    }
    return __real_calloc(count, size);
}

int __wrap_epoll_ctl(int epfd, int op, int fd, struct epoll_event *event) {
    if (fd == atomic_load(&tracked_fd)) {
        if (op == EPOLL_CTL_ADD) {
            atomic_fetch_add(&adds, 1);
            if (atomic_exchange(&fail_add, false)) { errno = EIO; return -1; }
            if (atomic_exchange(&block_add, false)) {
                atomic_store(&add_blocked, true);
                while (!atomic_load(&add_released)) pause_ms();
            }
            uint64_t empty = 0;
            atomic_compare_exchange_strong(&first_token, &empty, event->data.u64);
        } else if (op == EPOLL_CTL_MOD) {
            atomic_fetch_add(&mods, 1);
        } else if (op == EPOLL_CTL_DEL) {
            atomic_fetch_add(&dels, 1);
            if (atomic_exchange(&fail_del, false)) { errno = EIO; return -1; }
        }
    }
    return __real_epoll_ctl(epfd, op, fd, event);
}

int __wrap_epoll_wait(int epfd, struct epoll_event *events, int maxevents, int timeout) {
    if (atomic_exchange(&fail_poll, false)) { errno = EIO; return -1; }
    int count = __real_epoll_wait(epfd, events, maxevents, timeout);
    if (atomic_exchange(&fail_poll, false)) { errno = EIO; return -1; }
    if (count >= 0 && count < maxevents && atomic_exchange(&inject_stale, false)) {
        /* Model an old event already copied into a poller's returned batch. */
        events[count++] = (struct epoll_event){
            .events = EPOLLHUP, .data.u64 = atomic_load(&stale_token)};
        atomic_store(&stale_injected, true);
    }
    return count;
}

static void pause_ms(void) {
    struct timespec delay = {.tv_nsec = 1000000};
    while (nanosleep(&delay, &delay) < 0 && errno == EINTR) {}
}

static void expect_readable(async_fd_t *afd) {
    bool ok = false;
    uint32_t events = co_wait_fd(afd, EPOLLIN, &ok);
    CHECK(ok && (events & EPOLLIN) && !(events & EPOLLHUP));
}

static void repeated_waits(void *arg, void *result) {
    (void)result;
    async_fd_t *afd = arg;
    atomic_store(&fail_add, true);
    bool ok = true;
    CHECK(co_wait_fd(afd, EPOLLIN, &ok) == 0 && !ok && errno == EIO);
    CHECK(atomic_load(&worker_current()->current_fiber->status) == FIBER_RUNNING);
    atomic_store(&adds, 0);
    for (unsigned i = 0; i < 64; ++i) {
        expect_readable(afd);
        uint64_t value, one = 1;
        CHECK(read(afd->fd, &value, sizeof(value)) == sizeof(value));
        if (i != 63) CHECK(write(afd->fd, &one, sizeof(one)) == sizeof(one));
    }
    CHECK(atomic_load(&adds) == 1 && atomic_load(&mods) == 0 && atomic_load(&dels) == 0);

    async_fd_t duplicate = async_fd_init(afd->fd);
    CHECK(co_wait_fd(&duplicate, EPOLLIN, &ok) == 0 && !ok && errno == EBUSY);
    uint64_t one = 1;
    CHECK(write(afd->fd, &one, sizeof(one)) == sizeof(one));
    expect_readable(afd);

}

static void one_wait(void *arg, void *result) {
    (void)result;
    expect_readable(arg);
}

static void allocation_failures(void *arg, void *result) {
    (void)result;
    async_fd_t *afd = arg;
    bool ok;
    /* Fail both lazy allocation stages, then recover with the same wrapper. */
    atomic_store(&fail_allocation, 1);
    CHECK(co_wait_fd(afd, EPOLLIN, &ok) == 0 && !ok && errno == ENOMEM);
    atomic_store(&fail_allocation, 2);
    CHECK(co_wait_fd(afd, EPOLLIN, &ok) == 0 && !ok && errno == ENOMEM);
    expect_readable(afd);
    async_fd_t invalid = async_fd_init(INT_MAX);
    CHECK(co_wait_fd(&invalid, EPOLLIN, &ok) == 0 && !ok && errno == EBADF);
}

static void run_io_task(scheduler_t *sched, void (*fn)(void *, void *), async_fd_t *afd) {
    fiber_t *root = fiber_create_in(sched, (task_t){.func = fn, .arg = afd});
    CHECK(root);
    /* errno is OS-thread-local; keep error assertions on the same worker. */
    root->pinned_worker_id = 0;
    CHECK(fiber_detach(root));
    CHECK(global_push(sched, root));
    CHECK(scheduler_run(sched));
    CHECK(atomic_load(&sched->active_fibers) == 0);
}

struct wake_request { fiber_t *fiber; fiber_t *other; scheduler_t *sched; int fd; bool stale; };

static void *wake_waiter(void *arg) {
    struct wake_request *request = arg;
    while (atomic_load(&request->fiber->status) != FIBER_WAITING) pause_ms();
    if (!request->stale) {
        fiber_wake(request->fiber);
    } else {
        atomic_store(&inject_stale, true);
        uint64_t one = 1;
        CHECK(write(request->sched->wake_event_fd, &one, sizeof(one)) == sizeof(one));
        while (!atomic_load(&stale_injected)) pause_ms();
        CHECK(write(request->fd, &one, sizeof(one)) == sizeof(one));
    }
    return NULL;
}

static void cancelled_wait(void *arg, void *result) {
    (void)result;
    async_fd_t *afd = arg;
    struct wake_request request = {
        .fiber = worker_current()->current_fiber, .sched = worker_current()->sched, .fd = afd->fd};
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, wake_waiter, &request) == 0);
    bool ok = true;
    CHECK(co_wait_fd(afd, EPOLLIN, &ok) == 0 && !ok && errno == EINTR);
    CHECK(pthread_join(thread, NULL) == 0);

    request.stale = true;
    atomic_store(&stale_token, atomic_load(&first_token) - (UINT64_C(1) << 31));
    CHECK(pthread_create(&thread, NULL, wake_waiter, &request) == 0);
    expect_readable(afd);
    CHECK(pthread_join(thread, NULL) == 0);
    CHECK(atomic_load(&stale_injected));
    CHECK(atomic_load(&adds) == 1 && atomic_load(&mods) == 0 && atomic_load(&dels) == 0);
}

static void reused_fd(void *arg, void *result) {
    (void)result;
    async_fd_t *afd = arg;
    struct wake_request request = {
        .fiber = worker_current()->current_fiber, .sched = worker_current()->sched,
        .fd = afd->fd, .stale = true};
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, wake_waiter, &request) == 0);
    expect_readable(afd);
    CHECK(pthread_join(thread, NULL) == 0);
    CHECK(atomic_load(&stale_injected));
    CHECK(atomic_load(&first_token) != atomic_load(&stale_token));
}

struct independent_wait { int fd; _Atomic bool completed; };

static void independent_waiter(void *arg, void *result) {
    (void)result;
    struct independent_wait *state = arg;
    async_fd_t afd = async_fd_init(state->fd);
    expect_readable(&afd);
    CHECK(async_fd_close(&afd) == 0);
    atomic_store(&state->completed, true);
}

static void *release_blocked_add(void *arg) {
    struct independent_wait *state = arg;
    while (!atomic_load(&add_blocked)) pause_ms();
    uint64_t one = 1;
    CHECK(write(state->fd, &one, sizeof(one)) == sizeof(one));
    while (!atomic_load(&state->completed)) pause_ms();
    atomic_store(&add_released, true);
    return NULL;
}

static void independent_fds(void *arg, void *result) {
    (void)result;
    async_fd_t *afd = arg;
    struct independent_wait state = {.fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    CHECK(state.fd >= 0);
    fiber_t *child = fiber_create((task_t){.func = independent_waiter, .arg = &state});
    CHECK(child);
    child->pinned_worker_id = 1;
    CHECK(worker_push(worker_current(), child));
    while (atomic_load(&child->status) != FIBER_WAITING) fiber_yield();
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, release_blocked_add, &state) == 0);
    /* Hold one fd inside epoll_ctl. Another fd must still deliver and close. */
    atomic_store(&block_add, true);
    expect_readable(afd);
    CHECK(pthread_join(thread, NULL) == 0);
    fiber_join(child);
}

struct parallel_wait { async_fd_t afd; _Atomic bool *start; unsigned completed; };

static void parallel_waiter(void *arg, void *result) {
    (void)result;
    struct parallel_wait *job = arg;
    while (!atomic_load(job->start)) fiber_yield();
    for (unsigned i = 0; i < 16; ++i) {
        expect_readable(&job->afd);
        uint64_t value, one = 1;
        CHECK(read(job->afd.fd, &value, sizeof(value)) == sizeof(value));
        if (i != 15) CHECK(write(job->afd.fd, &one, sizeof(one)) == sizeof(one));
        ++job->completed;
    }
    CHECK(async_fd_close(&job->afd) == 0);
}

static void parallel_fds(void *arg, void *result) {
    (void)arg; (void)result;
    enum { COUNT = 128 };
    struct parallel_wait jobs[COUNT];
    fiber_t *fibers[COUNT];
    _Atomic bool start = false;
    struct rlimit limit;
    CHECK(getrlimit(RLIMIT_NOFILE, &limit) == 0);
    for (unsigned i = 0; i < COUNT; ++i) {
        int fd = eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC);
        CHECK(fd >= 0);
        if (limit.rlim_cur > 4096) {
            /* Spread simultaneous first registrations across table pages. */
            int sparse = fcntl(fd, F_DUPFD_CLOEXEC, (int)(1024 * (i / 32) + i));
            CHECK(sparse >= 0 && close(fd) == 0);
            fd = sparse;
        }
        jobs[i] = (struct parallel_wait){.afd = async_fd_init(fd), .start = &start};
        fibers[i] = fiber_create((task_t){.func = parallel_waiter, .arg = &jobs[i]});
        CHECK(fibers[i] && worker_push(worker_current(), fibers[i]));
    }
    atomic_store(&start, true);
    for (unsigned i = 0; i < COUNT; ++i) {
        fiber_join(fibers[i]);
        CHECK(jobs[i].completed == 16 && jobs[i].afd.fd == -1);
    }
}

static void *break_poller(void *arg) {
    struct wake_request *request = arg;
    while (atomic_load(&request->fiber->status) != FIBER_WAITING ||
           atomic_load(&request->other->status) != FIBER_WAITING) pause_ms();
    atomic_store(&fail_poll, true);
    uint64_t one = 1;
    CHECK(write(request->sched->wake_event_fd, &one, sizeof(one)) == sizeof(one));
    return NULL;
}

static void stack_owned_wait(void *arg, void *result) {
    (void)result;
    async_fd_t afd = async_fd_init(*(int *)arg);
    bool ok;
    co_wait_fd(&afd, EPOLLIN, &ok);
    CHECK(false); /* A terminal polling failure never resumes this callback. */
}

static void polling_failure(unsigned workers) {
    scheduler_t sched;
    CHECK(scheduler_init(&sched, workers));
    async_fd_t idle = async_fd_init(eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC));
    async_fd_t waiting = async_fd_init(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    int stack_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    CHECK(idle.fd >= 0 && waiting.fd >= 0 && stack_fd >= 0);
    run_io_task(&sched, one_wait, &idle);
    fiber_t *root = fiber_create_in(&sched, (task_t){.func = one_wait, .arg = &waiting});
    CHECK(root && fiber_detach(root));
    CHECK(global_push(&sched, root));
    fiber_t *stack_root = fiber_create_in(&sched, (task_t){.func = stack_owned_wait, .arg = &stack_fd});
    CHECK(stack_root && fiber_detach(stack_root));
    CHECK(global_push(&sched, stack_root));
    struct wake_request request = {.fiber = root, .other = stack_root, .sched = &sched};
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, break_poller, &request) == 0);
    CHECK(!scheduler_run(&sched) && errno == EIO);
    CHECK(pthread_join(thread, NULL) == 0);
    CHECK(!idle.registered && !idle.waiting && !idle.slot && !idle.sched);
    CHECK(!waiting.registered && !waiting.waiting && !waiting.slot && !waiting.sched);
    CHECK(!scheduler_run(&sched) && errno == EIO);
    scheduler_destroy(&sched);
    /* Detached wrappers no longer refer to freed scheduler storage. */
    CHECK(async_fd_close(&idle) == 0 && async_fd_close(&waiting) == 0);
    CHECK(close(stack_fd) == 0);
    CHECK(scheduler_init(&sched, workers));
    scheduler_destroy(&sched);
}

static void track(int fd) {
    atomic_store(&tracked_fd, fd);
    atomic_store(&adds, 0);
    atomic_store(&mods, 0);
    atomic_store(&dels, 0);
    atomic_store(&first_token, 0);
    atomic_store(&stale_injected, false);
}

int main(int argc, char **argv) {
    CHECK(argc == 2);
    unsigned workers = (unsigned)strtoul(argv[1], NULL, 10);
    scheduler_t sched;
    atomic_store(&fail_allocation, 1);
    CHECK(!scheduler_init(&sched, workers) && errno == ENOMEM);
    scheduler_destroy(&sched);
    CHECK(scheduler_init(&sched, workers));
    async_fd_t afd = async_fd_init(eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC));
    CHECK(afd.fd >= 0);
    track(afd.fd);
    run_io_task(&sched, allocation_failures, &afd);
    CHECK(async_fd_close(&afd) == 0);
    afd = async_fd_init(eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC));
    CHECK(afd.fd >= 0);
    track(afd.fd);
    run_io_task(&sched, repeated_waits, &afd);

    /* Close from outside a fiber; a failed DEL must leave a retry possible. */
    int saved_fd = afd.fd;
    int alias = dup(saved_fd);
    CHECK(alias >= 0);
    uint64_t value;
    CHECK(read(saved_fd, &value, sizeof(value)) == sizeof(value));
    atomic_store(&stale_token, atomic_load(&first_token));
    atomic_store(&fail_del, true);
    CHECK(async_fd_close(&afd) == -1 && errno == EIO);
    CHECK(afd.fd == saved_fd);
    CHECK(async_fd_close(&afd) == 0);
    CHECK(afd.fd == -1 && atomic_load(&dels) == 2);

    /* A dup keeps the file description alive. Reusing the original fd would
     * produce EEXIST on ADD if close had failed to remove its old epoll entry. */
    CHECK(dup2(alias, saved_fd) == saved_fd);
    afd = async_fd_init(saved_fd);
    track(saved_fd);
    run_io_task(&sched, reused_fd, &afd);
    CHECK(atomic_load(&adds) == 1 && atomic_load(&mods) == 0);
    CHECK(async_fd_close(&afd) == 0);
    CHECK(close(alias) == 0);

    afd = async_fd_init(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    CHECK(afd.fd >= 0);
    track(afd.fd);
    run_io_task(&sched, cancelled_wait, &afd);
    CHECK(async_fd_close(&afd) == 0);
    CHECK(atomic_load(&dels) == 1);
    if (workers > 1) {
        afd = async_fd_init(eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC));
        CHECK(afd.fd >= 0);
        track(afd.fd);
        run_io_task(&sched, independent_fds, &afd);
        CHECK(async_fd_close(&afd) == 0);
    }
    track(-1);
    run_io_task(&sched, parallel_fds, NULL);
    scheduler_destroy(&sched);
    polling_failure(workers);
    puts("I/O registration checks passed");
    return 0;
}
