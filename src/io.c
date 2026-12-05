#include "internal.h"
#include "co/io.h"
#include <errno.h>
#include <stdlib.h>
#include <sys/epoll.h>


#define IO_LEAF_BITS 10u
#define IO_MIDDLE_BITS 10u
#define IO_ROOT_COUNT (1u << (31u - IO_LEAF_BITS - IO_MIDDLE_BITS))
#define IO_PAGE_COUNT (1u << IO_LEAF_BITS)
#define IO_PAGE_MASK (IO_PAGE_COUNT - 1u)
#define IO_FD_BITS 31u
#define IO_FD_MASK ((UINT64_C(1) << IO_FD_BITS) - 1)
#define IO_GENERATION_MAX (UINT64_MAX >> IO_FD_BITS)

struct io_slot {
    pthread_mutex_t mtx;
    async_fd_t *owner;
    fiber_t *waiter;
    uint64_t generation;
    bool delivered;
};

typedef struct io_leaf { struct io_slot slots[IO_PAGE_COUNT]; } io_leaf_t;
typedef struct io_middle { _Atomic(io_leaf_t *) leaves[IO_PAGE_COUNT]; } io_middle_t;
struct io_table {
    pthread_mutex_t allocation_mtx;
    _Atomic(io_middle_t *) middle[IO_ROOT_COUNT];
};

bool io_table_init(scheduler_t *sched) {
    struct io_table *table = calloc(1, sizeof(*table));
    if (!table) return false;
    int error = pthread_mutex_init(&table->allocation_mtx, NULL);
    if (error) { free(table); errno = error; return false; }
    for (unsigned i = 0; i < IO_ROOT_COUNT; ++i) atomic_init(&table->middle[i], NULL);
    sched->io = table;
    return true;
}

static io_leaf_t *leaf_create(void) {
    io_leaf_t *leaf = calloc(1, sizeof(*leaf));
    if (!leaf) return NULL;
    for (unsigned i = 0; i < IO_PAGE_COUNT; ++i) {
        int error = pthread_mutex_init(&leaf->slots[i].mtx, NULL);
        if (error) {
            for (unsigned j = 0; j < i; ++j) pthread_mutex_destroy(&leaf->slots[j].mtx);
            free(leaf);
            errno = error;
            return NULL;
        }
    }
    return leaf;
}

static struct io_slot *slot_lookup(scheduler_t *sched, unsigned fd, bool create) {
    struct io_table *table = sched->io;
    unsigned root = fd >> (IO_LEAF_BITS + IO_MIDDLE_BITS);
    unsigned middle_index = (fd >> IO_LEAF_BITS) & IO_PAGE_MASK;
    io_middle_t *middle = atomic_load_explicit(&table->middle[root], memory_order_acquire);
    io_leaf_t *leaf = middle ? atomic_load_explicit(&middle->leaves[middle_index], memory_order_acquire) : NULL;
    if (!leaf && create) {
        pthread_mutex_lock(&table->allocation_mtx);
        middle = atomic_load_explicit(&table->middle[root], memory_order_acquire);
        if (!middle) {
            middle = calloc(1, sizeof(*middle));
            if (!middle) goto fail;
            for (unsigned i = 0; i < IO_PAGE_COUNT; ++i) atomic_init(&middle->leaves[i], NULL);
            atomic_store_explicit(&table->middle[root], middle, memory_order_release);
        }
        leaf = atomic_load_explicit(&middle->leaves[middle_index], memory_order_acquire);
        if (!leaf) {
            leaf = leaf_create();
            if (!leaf) goto fail;
            atomic_store_explicit(&middle->leaves[middle_index], leaf, memory_order_release);
        }
        pthread_mutex_unlock(&table->allocation_mtx);
    }
    return leaf ? &leaf->slots[fd & IO_PAGE_MASK] : NULL;
fail: {
        int error = errno;
        pthread_mutex_unlock(&table->allocation_mtx);
        errno = error;
        return NULL;
    }
}

void io_deliver(scheduler_t *sched, uint64_t token, uint32_t events) {
    struct io_slot *slot = slot_lookup(sched, (unsigned)(token & IO_FD_MASK), false);
    if (!slot) return;
    pthread_mutex_lock(&slot->mtx);

    if (slot->generation == (token >> IO_FD_BITS) && slot->waiter && !slot->delivered) {
        slot->delivered = true;
        slot->waiter->revents = events;
        fiber_wake(slot->waiter);
    }
    pthread_mutex_unlock(&slot->mtx);
}

uint32_t co_wait_fd(async_fd_t *afd, uint32_t events, bool *is_ok) {
    if (is_ok) *is_ok = false;
    worker_t *w = worker_current();
    if (!w || !afd || afd->fd < 0 || !events || (events & EPOLLEXCLUSIVE)) {
        errno = EINVAL;
        return 0;
    }
    scheduler_t *sched = w->sched;
    fiber_t *f = w->current_fiber;
    struct io_slot *slot = afd->slot ? afd->slot : slot_lookup(sched, (unsigned)afd->fd, true);
    if (!slot) return 0;
    pthread_mutex_lock(&slot->mtx);
    if ((slot->owner && slot->owner != afd) || slot->waiter) {
        pthread_mutex_unlock(&slot->mtx);
        errno = EBUSY;
        return 0;
    }
    if (slot->generation == IO_GENERATION_MAX) {
        pthread_mutex_unlock(&slot->mtx);
        errno = EOVERFLOW;
        return 0;
    }

    uint64_t token = (++slot->generation << IO_FD_BITS) | (unsigned)afd->fd;
    struct epoll_event event = {.events = events | EPOLLONESHOT, .data.u64 = token};
    f->revents = 0;
    fiber_prepare_park();
    int operation = afd->registered ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
    if (epoll_ctl(sched->epoll_fd, operation, afd->fd, &event) < 0) {
        int error = operation == EPOLL_CTL_ADD && errno == EEXIST ? EBUSY : errno;
        atomic_store_explicit(&f->status, FIBER_RUNNING, memory_order_release);
        pthread_mutex_unlock(&slot->mtx);
        errno = error;
        return 0;
    }
    slot->owner = afd;
    slot->waiter = f;
    slot->delivered = false;
    afd->registered = true;
    afd->waiting = true;
    afd->sched = sched;
    afd->slot = slot;
    pthread_mutex_unlock(&slot->mtx);
    fiber_park();

    pthread_mutex_lock(&slot->mtx);
    slot->waiter = NULL;
    afd->waiting = false;
    uint32_t revents = f->revents;
    pthread_mutex_unlock(&slot->mtx);
    if (!revents) { errno = EINTR; return 0; }
    if (is_ok) *is_ok = true;
    return revents;
}

int async_fd_close(async_fd_t *afd) {
    if (!afd) { errno = EINVAL; return -1; }
    struct io_slot *slot = afd->slot;
    if (slot) pthread_mutex_lock(&slot->mtx);
    if (slot && slot->waiter) {
        pthread_mutex_unlock(&slot->mtx);
        errno = EBUSY;
        return -1;
    }
    if (afd->registered && epoll_ctl(afd->sched->epoll_fd, EPOLL_CTL_DEL, afd->fd, NULL) < 0 &&
        errno != ENOENT && errno != EBADF) {
        int error = errno;
        pthread_mutex_unlock(&slot->mtx);
        errno = error;
        return -1;
    }
    if (slot) slot->owner = NULL;
    int result = close(afd->fd);
    int error = errno;
    *afd = async_fd_init(-1);
    if (slot) pthread_mutex_unlock(&slot->mtx);
    if (result < 0) errno = error;
    return result;
}

static void table_cleanup(scheduler_t *sched, bool destroy) {
    struct io_table *table = sched->io;
    if (!table) return;
    for (unsigned i = 0; i < IO_ROOT_COUNT; ++i) {
        io_middle_t *middle = atomic_load_explicit(&table->middle[i], memory_order_relaxed);
        if (!middle) continue;
        for (unsigned j = 0; j < IO_PAGE_COUNT; ++j) {
            io_leaf_t *leaf = atomic_load_explicit(&middle->leaves[j], memory_order_relaxed);
            if (!leaf) continue;
            for (unsigned k = 0; k < IO_PAGE_COUNT; ++k) {
                struct io_slot *slot = &leaf->slots[k];
                if (slot->owner) {
                    async_fd_t *afd = slot->owner;
                    epoll_ctl(sched->epoll_fd, EPOLL_CTL_DEL, afd->fd, NULL);
                    afd->registered = false;
                    afd->waiting = false;
                    afd->sched = NULL;
                    afd->slot = NULL;
                    slot->owner = NULL;
                    slot->waiter = NULL;
                }
                if (destroy) pthread_mutex_destroy(&slot->mtx);
            }
            if (destroy) free(leaf);
        }
        if (destroy) free(middle);
    }
    if (destroy) {
        pthread_mutex_destroy(&table->allocation_mtx);
        free(table);
        sched->io = NULL;
    }
}

void io_abort(scheduler_t *sched) { table_cleanup(sched, false); }
void io_table_destroy(scheduler_t *sched) { table_cleanup(sched, true); }
