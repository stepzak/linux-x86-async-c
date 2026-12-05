#ifndef CO_IO_H
#define CO_IO_H

/** @file io.h Cooperative epoll readiness waits for caller-owned descriptors. */

#include <stdbool.h>
#include <stdint.h>
#include <unistd.h>

/**
 * Single-owner descriptor wrapper. Keep it alive during a wait and do not copy
 * an actively waited wrapper. Fields are managed by the I/O API.
 */
typedef struct async_fd_t {
    int fd;
    bool registered; /**< True only during an outstanding readiness wait. */
} async_fd_t;

/**
 * Suspend the calling task until an epoll event or explicit wake is delivered.
 * events is an epoll mask (for example EPOLLIN); EPOLLONESHOT is added internally.
 * Requires a live descriptor/wrapper and at most one waiter per underlying fd.
 * This function neither sets O_NONBLOCK nor performs a read/write.
 *
 * Returns the event mask, including possible EPOLLERR/EPOLLHUP. On error returns
 * zero, writes false to is_ok if non-NULL, and sets errno. EBUSY means another
 * wait owns the fd; EINTR means an explicit wake delivered no readiness event.
 * The wrapper/descriptor must not be closed or modified while waiting.
 */
uint32_t co_wait_fd(async_fd_t *afd, uint32_t events, bool *is_ok);

/** Wrap an existing fd without changing its flags or registering it with epoll. */
static inline async_fd_t async_fd_init(int fd) {
    return (async_fd_t){.fd = fd, .registered = false};
}

/**
 * Close and invalidate an idle wrapper. Returns close(2)'s result, or -1 with
 * EBUSY for an outstanding wait (leaving it intact), or EINVAL for NULL.
 * An actual close attempt sets fd to -1 even if close reports an error.
 */
int async_fd_close(async_fd_t *afd);

#endif // CO_IO_H
