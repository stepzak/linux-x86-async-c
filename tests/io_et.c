#include "co/io.h"
#include "co/scheduler.h"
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

/* Inject a returned epoll event and delay its wake to exercise cancellation. */
void io_deliver(scheduler_t *, uint64_t, uint32_t);
void __real_fiber_wake(fiber_t *);
int __real_epoll_ctl(int, int, int, struct epoll_event *);
static _Thread_local bool injecting;
static _Atomic int tracked_fd = -1;
static _Atomic uint64_t token;
static _Atomic bool delivery_paused, release_delivery, callback_returned, returned_early;

int __wrap_epoll_ctl(int epfd, int op, int fd, struct epoll_event *event) {
    int result = __real_epoll_ctl(epfd, op, fd, event);
    if (!result && op == EPOLL_CTL_ADD && fd == atomic_load(&tracked_fd))
        atomic_store(&token, event->data.u64);
    return result;
}

void __wrap_fiber_wake(fiber_t *fiber) {
    if (injecting) {
        atomic_store(&delivery_paused, true);
        while (!atomic_load(&release_delivery)) sched_yield();
    }
    __real_fiber_wake(fiber);
}

static void pause_ms(long ms) {
    struct timespec delay = {.tv_nsec = ms * 1000000};
    while (nanosleep(&delay, &delay) < 0 && errno == EINTR) {}
}

static void run_case(unsigned workers, task_func_t task, void *arg) {
    scheduler_t sched;
    CHECK(scheduler_init(&sched, workers));
    fiber_t *root = fiber_create_in(&sched, (task_t){.func = task, .arg = arg});
    CHECK(root);
    root->pinned_worker_id = 0;
    CHECK(fiber_detach(root) && global_push(&sched, root));
    CHECK(scheduler_run(&sched));
    scheduler_destroy(&sched);
}

static void stdout_wait(void *arg, void *result) {
    (void)arg; (void)result;
    int saved = dup(STDOUT_FILENO);
    int fd = eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC);
    CHECK(saved >= 0 && fd >= 0 && dup2(fd, STDOUT_FILENO) == STDOUT_FILENO);
    CHECK(close(fd) == 0);
    async_fd_t afd = async_fd_init(STDOUT_FILENO);
    bool ok;
    CHECK((co_wait_fd(&afd, EPOLLIN, &ok) & EPOLLIN) && ok);
    CHECK(async_fd_close(&afd) == 0);
    CHECK(dup2(saved, STDOUT_FILENO) == STDOUT_FILENO && close(saved) == 0);
}

struct notification { fiber_t *fiber; int fd; bool cancel; };
static void *notify_waiter(void *arg) {
    struct notification *notification = arg;
    while (atomic_load(&notification->fiber->status) != FIBER_WAITING) pause_ms(1);
    if (notification->cancel) fiber_wake(notification->fiber);
    else {
        uint64_t one = 1;
        CHECK(write(notification->fd, &one, sizeof(one)) == sizeof(one));
    }
    return NULL;
}

static void consume_edge_once(void *arg, void *result) {
    (void)arg; (void)result;
    async_fd_t afd = async_fd_init(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    CHECK(afd.fd >= 0);
    struct notification notification = {.fiber = worker_current()->current_fiber, .fd = afd.fd};
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, notify_waiter, &notification) == 0);
    bool ok;
    CHECK((co_wait_fd(&afd, EPOLLIN, &ok) & EPOLLIN) && ok);
    CHECK(pthread_join(thread, NULL) == 0);
    uint64_t value;
    CHECK(read(afd.fd, &value, sizeof(value)) == sizeof(value));
    CHECK(read(afd.fd, &value, sizeof(value)) == -1 && errno == EAGAIN);
    notification.cancel = true;
    CHECK(pthread_create(&thread, NULL, notify_waiter, &notification) == 0);
    /* The delivered edge must not leave a second cached readiness hint. */
    CHECK(co_wait_fd(&afd, EPOLLIN, &ok) == 0 && !ok && errno == EINTR);
    CHECK(pthread_join(thread, NULL) == 0);
    CHECK(async_fd_close(&afd) == 0);
}

struct direction_wait { async_fd_t *afd; uint32_t events; };
static void wait_direction(void *arg, void *result) {
    (void)result;
    struct direction_wait *wait = arg;
    bool ok;
    CHECK((co_wait_fd(wait->afd, wait->events, &ok) & wait->events) && ok);
}

static void duplex(void *arg, void *result) {
    (void)arg; (void)result;
    int pair[2];
    CHECK(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, pair) == 0);
    async_fd_t afd = async_fd_init(pair[0]);
    char buffer[4096] = {0};
    while (write(pair[0], buffer, sizeof(buffer)) > 0) {}
    CHECK(errno == EAGAIN || errno == EWOULDBLOCK);
    struct direction_wait waits[] = {{&afd, EPOLLIN}, {&afd, EPOLLOUT}};
    fiber_t *fibers[2];
    for (unsigned i = 0; i < 2; ++i) {
        fibers[i] = fiber_create_pinned((task_t){.func = wait_direction, .arg = &waits[i]});
        CHECK(fibers[i] && worker_push(worker_current(), fibers[i]));
    }
    while (atomic_load(&fibers[0]->status) != FIBER_WAITING ||
           atomic_load(&fibers[1]->status) != FIBER_WAITING) fiber_yield();
    bool ok;
    CHECK(co_wait_fd(&afd, EPOLLIN, &ok) == 0 && !ok && errno == EBUSY);
    CHECK(async_fd_close(&afd) == -1 && errno == EBUSY);
    CHECK(write(pair[1], "x", 1) == 1);
    while (read(pair[1], buffer, sizeof(buffer)) > 0) {}
    CHECK(errno == EAGAIN || errno == EWOULDBLOCK);
    fiber_join(fibers[0]);
    fiber_join(fibers[1]);
    CHECK(async_fd_close(&afd) == 0 && close(pair[1]) == 0);
}

static void peer_close(void *arg, void *result) {
    (void)arg; (void)result;
    int pair[2];
    CHECK(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, pair) == 0);
    async_fd_t afd = async_fd_init(pair[0]);
    CHECK(write(pair[1], "abc", 3) == 3);
    CHECK(close(pair[1]) == 0);
    bool ok;
    uint32_t events = co_wait_fd(&afd, EPOLLIN | EPOLLRDHUP, &ok);
    CHECK(ok && (events & EPOLLRDHUP) && (events & EPOLLIN));
    char buffer[8];
    CHECK(read(afd.fd, buffer, sizeof(buffer)) == 3);
    CHECK(read(afd.fd, buffer, sizeof(buffer)) == 0);
    CHECK((co_wait_fd(&afd, EPOLLIN, &ok) & EPOLLRDHUP) && ok);
    CHECK(async_fd_close(&afd) == 0);
}

struct delivery_race { fiber_t *fiber; scheduler_t *sched; };
static void *deliver_event(void *arg) {
    struct delivery_race *race = arg;
    while (atomic_load(&race->fiber->status) != FIBER_WAITING) pause_ms(1);
    injecting = true;
    io_deliver(race->sched, atomic_load(&token), EPOLLIN);
    return NULL;
}

static void *cancel_delivery(void *arg) {
    struct delivery_race *race = arg;
    while (!atomic_load(&delivery_paused)) pause_ms(1);
    __real_fiber_wake(race->fiber);
    pause_ms(20);
    atomic_store(&returned_early, atomic_load(&callback_returned));
    atomic_store(&release_delivery, true);
    return NULL;
}

static void cancellation_race(void *arg, void *result) {
    (void)arg; (void)result;
    async_fd_t afd = async_fd_init(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    CHECK(afd.fd >= 0);
    atomic_store(&tracked_fd, afd.fd);
    struct delivery_race race = {.fiber = worker_current()->current_fiber, .sched = worker_current()->sched};
    pthread_t delivery, cancellation;
    CHECK(pthread_create(&delivery, NULL, deliver_event, &race) == 0);
    CHECK(pthread_create(&cancellation, NULL, cancel_delivery, &race) == 0);
    bool ok;
    CHECK((co_wait_fd(&afd, EPOLLIN, &ok) & EPOLLIN) && ok);
    atomic_store(&callback_returned, true);
    CHECK(pthread_join(delivery, NULL) == 0 && pthread_join(cancellation, NULL) == 0);
    CHECK(!atomic_load(&returned_early));
    CHECK(async_fd_close(&afd) == 0);
    atomic_store(&tracked_fd, -1);
}

int main(int argc, char **argv) {
    CHECK(argc == 2);
    unsigned workers = (unsigned)strtoul(argv[1], NULL, 10);
    run_case(workers, stdout_wait, NULL);
    run_case(workers, consume_edge_once, NULL);
    run_case(workers, duplex, NULL);
    run_case(workers, peer_close, NULL);
    run_case(workers, cancellation_race, NULL);
    puts("edge-triggered I/O checks passed");
    return 0;
}
