#ifndef REACTOR_H
#define REACTOR_H

typedef struct scheduler_t scheduler_t;

typedef struct reactor_vtable_t {
    void *ctx;
    void (*poll)(scheduler_t * scheduler, void * ctx, int timeout_ms);
} reactor_vtable_t;

#endif //REACTOR_H
