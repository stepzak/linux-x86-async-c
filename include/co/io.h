#ifndef IO_H
#define IO_H

#include <stdbool.h>
#include <stdint.h>
#include <unistd.h>

typedef struct async_fd_t {
    int fd;
    bool registered;
} async_fd_t;

uint32_t co_wait_fd(async_fd_t *afd, uint32_t events, bool *_Nullable is_ok);

static inline async_fd_t async_fd_init(int fd) {
    return  (async_fd_t) {.fd = fd, .registered = false};
}

static inline int async_fd_close(async_fd_t *afd) {
    int res = close(afd->fd);
    afd->fd = -1;
    return res;
}

#endif //IO_H