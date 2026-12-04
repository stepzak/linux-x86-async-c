#include "co/fiber.h"
#include "co/scheduler.h"
#include "co/io.h"
#include <errno.h>
#include <sys/epoll.h>
#include <stdint.h>

uint32_t co_wait_fd(async_fd_t* afd, uint32_t events, bool *_Nullable is_ok) {
    worker_t *w = current_worker;
    fiber_t *f = w->current_fiber;
    f->revents = 0;

    struct epoll_event ev = {
        .events = events | EPOLLONESHOT,
        .data.ptr = f
    };

    int op = afd->registered ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
    fiber_status_t old = f->status;
    atomic_store_explicit(&f->status, FIBER_PARKING, memory_order_release);
    if (unlikely(epoll_ctl(w->sched->epoll_fd, op, afd->fd, &ev) < 0)) {
        if ((op == EPOLL_CTL_ADD && errno == EEXIST) || (op == EPOLL_CTL_MOD && errno == ENOENT)) {
            int new_op = op == EPOLL_CTL_ADD ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
            if (epoll_ctl(w->sched->epoll_fd, new_op, afd->fd, &ev) == 0) {
                goto success;
            }
        }
        f->status = old;
        if (is_ok) *is_ok = false;
        return 0;
    }

success: 
    afd->registered = true;
    fiber_park();

    if(is_ok) *is_ok = true;

    return f->revents;
}