#ifndef CO_FIBER_H
#define CO_FIBER_H

/** @file fiber.h Fiber handles, context storage, and allocation primitives. */

#include <stddef.h>
#include <stdint.h>
#include "task.h"

/* Internal joiner sentinels. Use fiber_join/fiber_detach instead of writing them. */
#define JOINER_DONE ((fiber_t *)0x1)
#define JOINER_DETACHED ((fiber_t *)0x2)

/** Scheduler state. Transitions and queue ownership are managed by the runtime. */
typedef enum {
    FIBER_READY = 0, /**< Runnable, or an early wake recorded before parking. */
    FIBER_RUNNING,   /**< Executing on one worker. */
    FIBER_WAITING,   /**< Context is saved and a notifier may enqueue the fiber. */
    FIBER_DONE,      /**< Task returned; completion is processed by the worker. */
    FIBER_IDLE,      /**< Reserved idle classification. */
    FIBER_PARKING    /**< Preparing to suspend; the executing worker still owns it. */
} fiber_status_t;

typedef struct fiber_t fiber_t;
typedef struct scheduler scheduler_t;

/**
 * A runtime-owned fiber handle. Layout is exposed for scheduler integration;
 * application code must not mutate fields or copy live handles.
 */
struct fiber_t {
    void *rsp;         /**< Saved x86-64 stack pointer. */
    void *stack_base;  /**< Allocation returned to the stack pool on release. */
    size_t stack_size;

    _Atomic(fiber_status_t) status;
    int32_t pinned_worker_id; /**< -1 permits migration; otherwise a worker index. */
    task_t task;

    void *wait_handle;              /**< Reserved for synchronization extensions. */
    _Atomic uint32_t wait_events;   /**< Reserved for synchronization extensions. */
    _Atomic(fiber_t *) joiner;      /**< Single joiner or an internal sentinel. */
    scheduler_t *sched;

    /* Allocation registry, protected by sched->g_lock, independent of queues. */
    fiber_t *all_prev;
    fiber_t *all_next;
    void *asan_fake_stack; /**< ASan stack-switch state; unused without ASan. */
    void *tsan_fiber;      /**< TSan logical context; unused without TSan. */

    fiber_t *next;     /**< Link for global/pinned queues and remote inboxes. */
    uint32_t revents;  /**< Delivered epoll event mask. */
};

/** Low-level System V context switch; applications should use fiber APIs. */
extern void co_switch(void **old_sp, void *new_sp);

/**
 * Allocate an unpinned fiber in the current runtime without enqueueing it.
 * Call from a task, then submit exactly once with worker_push or global_push.
 * Returns NULL on allocation failure, EINVAL for an invalid task, or EPERM
 * when called outside a runtime worker; errors are reported through errno.
 */
fiber_t *fiber_create(task_t task);

/** Like fiber_create, but binds execution to the creating worker. */
fiber_t *fiber_create_pinned(task_t task);

/**
 * Allocate an unsubmitted fiber in an initialized scheduler, from any thread.
 * The allocation counts as active immediately: enqueue it before expecting
 * scheduler_run to finish. Returns NULL and sets errno on failure.
 */
fiber_t *fiber_create_in(scheduler_t *sched, task_t task);


/* WARNING: SAFE ONLY WHEN FIBER WAS RUNNING BEFORE AND THEN PREPARED TO PARK*/
void fiber_cancel_park(void);

#endif // CO_FIBER_H
