#include "internal.h"
#include "co/io.h"
#include <errno.h>
#include <sys/epoll.h>

uint32_t co_wait_fd(async_fd_t *afd, uint32_t events, bool *is_ok) {
    if (is_ok) *is_ok = false;
    worker_t *w = worker_current();
    if (!w || !afd || afd->fd < 0 || !events || (events & EPOLLEXCLUSIVE)) {
        errno = EINVAL;
        return 0;
    }
    scheduler_t *sched = w->sched;
    fiber_t *f = w->current_fiber;
    io_wait_t wait = {.fiber = f, .fd = afd->fd};
    pthread_mutex_lock(&sched->io_mtx);
    for (io_wait_t *entry = sched->io_waits; entry; entry = entry->next) {
        if (entry->fd == afd->fd) {
            pthread_mutex_unlock(&sched->io_mtx);
            errno = EBUSY;
            return 0;
        }
    }
    if (sched->io_token == UINT64_MAX) {
        pthread_mutex_unlock(&sched->io_mtx);
        errno = EOVERFLOW;
        return 0;
    }
    /* Never reuse a token: stale events must not refer to a new wait at the
     * same stack address, descriptor number, or fiber address. */
    wait.token = ++sched->io_token;
    struct epoll_event event = {.events = events | EPOLLONESHOT, .data.u64 = wait.token};
    f->revents = 0;
    /* The poller may observe readiness as soon as epoll_ctl succeeds. */
    fiber_prepare_park();
    int result = epoll_ctl(sched->epoll_fd, EPOLL_CTL_ADD, afd->fd, &event);
    if (result < 0 && errno == EEXIST)
        result = epoll_ctl(sched->epoll_fd, EPOLL_CTL_MOD, afd->fd, &event);
    if (result < 0) {
        int error = errno;
        atomic_store_explicit(&f->status, FIBER_RUNNING, memory_order_release);
        pthread_mutex_unlock(&sched->io_mtx);
        errno = error;
        return 0;
    }
    wait.next = sched->io_waits;
    sched->io_waits = &wait;
    afd->registered = true;
    pthread_mutex_unlock(&sched->io_mtx);
    fiber_park();

    pthread_mutex_lock(&sched->io_mtx);
    io_wait_t **link = &sched->io_waits;
    while (*link != &wait) link = &(*link)->next;
    *link = wait.next;
    epoll_ctl(sched->epoll_fd, EPOLL_CTL_DEL, afd->fd, NULL);
    afd->registered = false;
    uint32_t revents = f->revents;
    pthread_mutex_unlock(&sched->io_mtx);
    if (!revents) { errno = EINTR; return 0; }
    if (is_ok) *is_ok = true;
    return revents;
}

int async_fd_close(async_fd_t *afd) {
    if (!afd) { errno = EINVAL; return -1; }
    if (afd->registered) { errno = EBUSY; return -1; }
    int result = close(afd->fd);
    afd->fd = -1;
    return result;
}
