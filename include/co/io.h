#ifndef CO_IO_H
#define CO_IO_H

/** @file io.h Cooperative epoll readiness waits for caller-owned descriptors. */

#include <stdbool.h>
#include <stdint.h>
#include <unistd.h>

/**
 * Descriptor wrapper with one lifetime owner. Use one wrapper per fd and do not
 * copy it after registration. One reader and one writer may wait concurrently;
 * the owner must coordinate their completion before closing or destroying it.
 * Close it before destroying its scheduler. Fields are managed by the I/O API.
 */
typedef struct async_fd_t {
    int fd;
    bool registered; /**< Epoll registration persists until async_fd_close. */
    bool waiting;    /**< True only during an outstanding readiness wait. */
    struct scheduler *sched; /**< Borrowed registration owner, valid until close. */
    struct io_slot *slot; /**< Stable scheduler-owned slot; managed internally. */
} async_fd_t;

/**
 * Suspend the calling task until an epoll event or explicit wake is delivered.
 * events must be EPOLLIN, EPOLLIN | EPOLLRDHUP, or EPOLLOUT. The descriptor is
 * registered once with EPOLLET for both directions, without EPOLLONESHOT/rearms.
 * Requires a live nonblocking descriptor and at most one waiter per direction.
 * This function neither sets O_NONBLOCK nor performs a read/write.
 *
 * Returns the event mask, including possible EPOLLERR/EPOLLHUP. On error returns
 * zero, writes false to is_ok if non-NULL, and sets errno. EBUSY means another
 * wait owns the fd; EINTR means an explicit wake delivered no readiness event.
 * Drain reads/writes until EAGAIN before waiting again. Readiness is a hint:
 * retry I/O after each successful wait, including cached or hangup notifications.
 * EBUSY also reports an fd registered through a different wrapper.
 * The wrapper/descriptor must not be closed or modified while waiting.
 * Close through async_fd_close before destroying the registration's scheduler.
 * A fatal scheduler polling error detaches the wrapper without closing its fd.
 * EOVERFLOW means the fd slot has exhausted its non-reusable registration generations.
 */
uint32_t co_wait_fd(async_fd_t *afd, uint32_t events, bool *is_ok);

/** Wrap an existing fd without changing its flags or registering it with epoll. */
static inline async_fd_t async_fd_init(int fd) {
    return (async_fd_t){.fd = fd};
}

/**
 * Deregister, close, and invalidate an idle wrapper. Returns close(2)'s result,
 * or -1 with EBUSY for an outstanding wait or EINVAL for NULL. Unexpected
 * deregistration errors leave the wrapper intact so the caller may retry.
 * An actual close attempt invalidates the wrapper even if close reports an error.
 * The registration's scheduler must still be alive; the call may be outside a fiber.
 */
int async_fd_close(async_fd_t *afd);

#endif // CO_IO_H
