#ifndef CO_SCHEDULER_H
#define CO_SCHEDULER_H

/** @file scheduler.h Runtime lifecycle, task submission, and synchronization. */

#include <stdbool.h>
#include <pthread.h>
#include <stdatomic.h>
#include "queue.h"
#include "fiber.h"

#define WORKER_QUEUE_CAP 256

/** Runtime-owned per-thread state. Only its owner produces into queue. */
typedef struct worker {
    alignas(CACHE_LINE_SIZE) char _pad;
    fiber_t main_context; /**< Original OS-thread stack and sanitizer context. */
    fiber_t *current_fiber;
    fiber_t *idle_fiber;   /**< Runs the scheduler on its own stack. */

    bool is_running;
    uint32_t id;
    uint32_t tick;        /**< Drives global-queue and I/O polling fairness. */
    uint32_t local_tick;  /**< Prevents local queues from starving behind next. */
    uint32_t rng_state;

    _Atomic(fiber_t *) remote_inbox; /**< MPSC inbox for pinned submissions. */
    fiber_t *next;                 /**< Owner-only fast runnable slot. */
    spmc_lfq_t(fiber_t *) queue;    /**< Unpinned work; other workers may steal. */
    fiber_t *pinned_head;
    fiber_t *pinned_tail;
    scheduler_t *sched;
    pthread_t os_thread;
} worker_t;

/**
 * Caller-allocated runtime. Do not copy or move it after successful init.
 * All submitted fibers must belong to this scheduler. One scheduler is used
 * per runtime; cross-runtime identity is a caller invariant.
 */
struct scheduler {
    worker_t **workers;
    uint32_t n_workers;

    atomic_flag g_lock; /**< Protects global runnable and allocation lists. */
    fiber_t *g_head;
    fiber_t *g_tail;
    fiber_t *all_fibers; /**< Includes unsubmitted and completed/unjoined fibers. */

    _Atomic(size_t) active_fibers; /**< Excludes worker idle contexts. */
    _Atomic(uint32_t) idle_workers;
    pthread_mutex_t sleep_mtx;
    pthread_cond_t sleep_cv;

    int epoll_fd;
    int wake_event_fd;
    _Atomic(bool) is_polling; /**< At most one worker owns epoll polling. */
    _Atomic(bool) running;
    _Atomic(int) run_error;   /**< Runtime failure code or zero. */
    uint64_t work_epoch;     /**< Notification generation; protected by sleep_mtx. */
    bool initialized;        /**< Base synchronization objects permit cleanup. */
    bool start_workers;      /**< Startup gate; protected by sleep_mtx. */
    bool abort_start;        /**< Startup cancellation; protected by sleep_mtx. */
    struct io_table *io;     /**< Stable fd slots, each with its own lock. */
};

/** TLS runtime state. Prefer worker_current() when reading it from tasks. */
extern _Thread_local worker_t *current_worker;
/** Internal worker-entry helper; not an application attachment API. */
void worker_init_current(worker_t *worker);
/** Return this thread's worker, or NULL. Reload after every possible suspension. */
worker_t *worker_current(void);

/**
 * Submit an unqueued fiber exactly once. Pinned fibers go to their owner;
 * submissions from another thread use the remote/global path.
 * Returns false and sets EINVAL for NULL arguments.
 */
bool worker_push(worker_t *worker, fiber_t *fiber);
/** Remove local work. May only be called by the owning worker. */
fiber_t *worker_pop(worker_t *worker);

/**
 * Initialize caller-owned storage for 1..INT32_MAX workers.
 * Returns false and sets errno on failure; partial allocations are cleaned up.
 * Do not reinitialize a live scheduler; destroy it first.
 */
bool scheduler_init(scheduler_t *sched, uint32_t n_workers);

/**
 * Run until no active user fibers remain or a runtime error occurs.
 * The caller becomes worker 0; n_workers-1 additional threads are joined before
 * return. Cannot be nested or called concurrently on the same scheduler.
 * External producers must coordinate with completion at active_fibers == 0.
 * Returns false with errno on initialization/startup/polling errors or EBUSY
 * for a nested/concurrent run. The scheduler may be run again after success.
 * Startup failures can be retried. A fatal polling error detaches I/O wrappers
 * without closing their descriptors; destroy and reinitialize before running
 * again. Suspended callbacks are not unwound or resumed on that error.
 */
bool scheduler_run(scheduler_t *sched);

/**
 * Release runtime resources and remaining fiber handles, not borrowed buffers.
 * Call after the run, after all external access stops, and after closing
 * registered async_fd_t wrappers. A repeated destroy
 * after successful cleanup is harmless. A running scheduler is left intact
 * with errno set to EBUSY; this function does not request shutdown.
 */
void scheduler_destroy(scheduler_t *sched);

/** Submit an unqueued fiber through the global queue or its pinned owner. */
bool global_push(scheduler_t *sched, fiber_t *fiber);
/** Remove global work under g_lock; NULL means the global queue is empty. */
fiber_t *global_pop(scheduler_t *sched);

/** Allocate and enqueue a task in an initialized scheduler, or NULL on error. */
fiber_t *fiber_spawn_in(scheduler_t *sched, task_t task);

/** Yield cooperatively; the unpinned caller may resume on a different worker. */
void fiber_yield(void);
/**
 * Notify a prepared/live waiter from any thread. PARKING records an early wake;
 * WAITING enqueues the saved context. Other states are ignored. The notifier
 * must keep the handle valid; do not interrupt a fiber_join with a manual wake.
 */
void fiber_wake(fiber_t *target);
/**
 * Join from another task, return target->task.res_ptr, and release the target.
 * Exactly one owner may join or detach; never reuse the handle afterwards.
 * Returns NULL and sets EINVAL for an invalid join or EDEADLK for self-join.
 * NULL is also a valid successful result if the task has no result buffer.
 */
void *fiber_join(fiber_t *target);

/** Mark the current task PARKING before publishing it to any wake source. */
void fiber_prepare_park(void);
/** Save context after prepare/publish; must be called once even after an early wake. */
void fiber_park(void);

/**
 * Give up the owner's handle and arrange automatic cleanup on completion.
 * Safe when the target has already completed. Returns false with EINVAL for
 * NULL or an already claimed handle. Do not access target after success.
 */
bool fiber_detach(fiber_t *target);

#endif // CO_SCHEDULER_H
