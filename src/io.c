#include "co/fiber.h"
#include "co/scheduler.h"
#include "internal.h"
#include "co/io.h"
#include <asm-generic/errno.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <sys/epoll.h>


#define IO_LEAF_BITS 10u
#define IO_MIDDLE_BITS 10u
#define IO_ROOT_COUNT (1u << (31u - IO_LEAF_BITS - IO_MIDDLE_BITS))
#define IO_PAGE_COUNT (1u << IO_LEAF_BITS)
#define IO_PAGE_MASK (IO_PAGE_COUNT - 1u)
#define IO_GENERATION_MAX (UINT64_MAX >> IO_FD_BITS)
#define IO_FD_BITS 31u
#define IO_FD_MASK ((UINT64_C(1) << IO_FD_BITS) - 1)

struct io_slot {
    pthread_mutex_t mtx;
    _Atomic(async_fd_t*) owner;
    uint64_t generation;

    _Atomic(fiber_t*) reader;
    _Atomic(fiber_t*) writer;
    _Atomic(uint32_t) err_events;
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

static uint64_t io_pack_tag(unsigned fd, uint64_t gen) {
    return (gen << IO_FD_BITS) | fd;
}

void io_deliver(scheduler_t *sched, uint64_t u64_val, uint32_t events) {
    unsigned fd = (unsigned)(u64_val & IO_FD_MASK);
    uint64_t gen = u64_val >> IO_FD_BITS;

    struct io_slot *slot = slot_lookup(sched, fd, false);
    if (!slot) return;

    pthread_mutex_lock(&slot->mtx);
    if (atomic_load_explicit(&slot->owner, memory_order_relaxed) == NULL || slot->generation != gen) {
        pthread_mutex_unlock(&slot->mtx);
        return;
    }

    if (events & (EPOLLERR | EPOLLHUP)) {
        atomic_fetch_or_explicit(&slot->err_events, events & (EPOLLERR | EPOLLHUP), memory_order_release);

        fiber_t *reader = atomic_load_explicit(&slot->reader, memory_order_acquire);
        if (reader > IO_READY &&
            atomic_compare_exchange_strong_explicit(&slot->reader, &reader, NULL,
                                                    memory_order_acq_rel, memory_order_relaxed)) {
            fiber_wake(reader);
        }

        fiber_t *writer = atomic_load_explicit(&slot->writer, memory_order_acquire);
        if (writer > IO_READY &&
            atomic_compare_exchange_strong_explicit(&slot->writer, &writer, NULL,
                                                    memory_order_acq_rel, memory_order_relaxed)) {
            fiber_wake(writer);
        }

        pthread_mutex_unlock(&slot->mtx);
        return;
    }

    if (events & (EPOLLIN | EPOLLRDHUP)) {
        if (events & EPOLLRDHUP) {
            atomic_fetch_or_explicit(&slot->err_events, EPOLLRDHUP, memory_order_release);
        }
        fiber_t *prev = atomic_exchange_explicit(&slot->reader, IO_READY, memory_order_acq_rel);
        if (prev > IO_READY) {
            fiber_t *expected = prev;
            atomic_compare_exchange_strong_explicit(&slot->reader, &expected, NULL,
                                                    memory_order_acq_rel, memory_order_relaxed);
            fiber_wake(prev);
        }
    }

    if (events & EPOLLOUT) {
        fiber_t *prev = atomic_exchange_explicit(&slot->writer, IO_READY, memory_order_acq_rel);
        if (prev > IO_READY) {
            fiber_t *expected = prev;
            atomic_compare_exchange_strong_explicit(&slot->writer, &expected, NULL,
                                                    memory_order_acq_rel, memory_order_relaxed);
            fiber_wake(prev);
        }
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
    struct io_slot *slot = afd->slot ? afd->slot : slot_lookup(sched, (unsigned)afd->fd, true);
    if (!slot) return 0;
    if (atomic_load_explicit(&slot->owner, memory_order_acquire) != afd) {
        pthread_mutex_lock(&slot->mtx);
        if (atomic_load_explicit(&slot->owner, memory_order_relaxed) == NULL) {
            if (slot->generation == IO_GENERATION_MAX) {
                errno = EOVERFLOW;
                pthread_mutex_unlock(&slot->mtx);
                return 0;
            }
            atomic_store_explicit(&slot->reader, 0, memory_order_relaxed);
            atomic_store_explicit(&slot->writer, 0, memory_order_relaxed);
            atomic_store_explicit(&slot->err_events, 0, memory_order_relaxed);

            struct epoll_event ev = {
                .events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET,
                .data.u64 = io_pack_tag((unsigned)afd->fd, slot->generation),
            };
            if (epoll_ctl(sched->epoll_fd, EPOLL_CTL_ADD, afd->fd, &ev) != 0) {
                int err = errno;
                pthread_mutex_unlock(&slot->mtx);
                errno = err;
                if (is_ok) *is_ok = false;
                return 0;
            }
            afd->slot = slot;
            afd->sched = sched;
            afd->registered = true;            
            atomic_store_explicit(&slot->owner, afd, memory_order_release);
        } else if (atomic_load_explicit(&slot->owner, memory_order_relaxed) != afd) {
            pthread_mutex_unlock(&slot->mtx);
            errno = EBUSY;
            if (is_ok) *is_ok = false;
            return 0;
        }
        pthread_mutex_unlock(&slot->mtx);
    }

    bool want_in  = (events == EPOLLIN || events == (EPOLLIN | EPOLLRDHUP));
    bool want_out = (events == EPOLLOUT);
    if (!(want_in ^ want_out)) {
        errno = EINVAL;
        if (is_ok) *is_ok = false;
        return 0;
    }

    uint32_t err_mask = EPOLLERR | EPOLLHUP | (want_in ? EPOLLRDHUP : 0);

    _Atomic(fiber_t*)* target = want_in ? &slot->reader : &slot->writer;

    fiber_t *self = worker_current()->current_fiber;

    fiber_t *expected = self;

    uint32_t cur_err = atomic_load_explicit(&slot->err_events, memory_order_acquire) & err_mask;
    if (cur_err != 0) {
        if (is_ok) *is_ok = true;
        return cur_err;
    }

    expected = IO_READY;
    if (atomic_compare_exchange_strong_explicit(target, &expected, 0,
                                            memory_order_acq_rel, memory_order_acquire)) {
        if (is_ok) *is_ok = true;
        return want_in ? EPOLLIN : EPOLLOUT;
    }

    if (expected > IO_READY) {
        errno = EBUSY;
        if (is_ok) *is_ok = false;
        return 0;
    }

    fiber_prepare_park();
    expected = 0;
    if (!atomic_compare_exchange_strong_explicit(target, &expected, self, memory_order_acq_rel, memory_order_acquire)) {
        fiber_cancel_park();
        if (expected == IO_READY) {
            atomic_store_explicit(target, 0, memory_order_release);
            if (is_ok) *is_ok = true;
            return want_in ? EPOLLIN : EPOLLOUT;
        }
        errno = EBUSY;
        return 0;
    }
    cur_err = atomic_load_explicit(&slot->err_events, memory_order_acquire) & err_mask;
    if (cur_err != 0) {
        expected = self;
        if (atomic_compare_exchange_strong_explicit(target, &expected, 0, memory_order_acq_rel, memory_order_acquire)) {
            fiber_cancel_park();
        } else {
            fiber_park();
        }
        if (is_ok) *is_ok = true;
        return cur_err;
    }
    fiber_park();

    expected = self;
    if (atomic_compare_exchange_strong_explicit(target, &expected, 0, memory_order_acq_rel, memory_order_acquire)) {
        errno = EINTR;
        if (is_ok) *is_ok = false;
        return 0;
    }
    cur_err = atomic_load_explicit(&slot->err_events, memory_order_acquire) & err_mask;
    if (is_ok) *is_ok = true;
    return cur_err ? cur_err : (want_in ? EPOLLIN : EPOLLOUT);
}

int async_fd_close(async_fd_t *afd) {
    if (!afd) { errno = EINVAL; return -1; }
    struct io_slot *slot = afd->slot;
    if (slot) pthread_mutex_lock(&slot->mtx);
    if (slot && 
        (atomic_load_explicit(&slot->reader, memory_order_acquire) > IO_READY 
        || atomic_load_explicit(&slot->writer, memory_order_acquire) > IO_READY)) {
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
    
    if (slot && atomic_load_explicit(&slot->owner, memory_order_relaxed) == afd) {
        atomic_store_explicit(&slot->owner, NULL, memory_order_release);
    }
    int result = close(afd->fd);
    int error = errno;
    *afd = async_fd_init(-1);
    if (slot) {
        slot->generation++;
        pthread_mutex_unlock(&slot->mtx);
    }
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
                    atomic_store_explicit(&slot->owner, NULL, memory_order_release);
                    atomic_store_explicit(&slot->reader, NULL, memory_order_release);
                    atomic_store_explicit(&slot->writer, NULL, memory_order_release);
                    atomic_store_explicit(&slot->err_events, 0, memory_order_release);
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
