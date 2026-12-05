#ifndef IO_H
#define IO_H

#include <stdbool.h>
#include <stdint.h>
#include <unistd.h>

typedef struct async_fd_t {
    int fd;
    bool registered;
} async_fd_t;

uint32_t co_wait_fd(async_fd_t *afd, uint32_t events, bool *is_ok);

static inline async_fd_t async_fd_init(int fd) {
    return  (async_fd_t) {.fd = fd, .registered = false};
}

/* A wrapper has one owner and at most one outstanding wait. Close after wait. */
int async_fd_close(async_fd_t *afd);

#endif //IO_H