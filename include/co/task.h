#ifndef CO_TASK_H
#define CO_TASK_H

/** @file task.h Borrowed task arguments and result storage. */

/**
 * A task entry point. Returning completes the current fiber.
 * Both pointers are borrowed and may be NULL if the task supports it. Tasks
 * may suspend; their argument and result storage must outlive execution.
 */
typedef void (*task_func_t)(void *arg, void *res_ptr);

/** A callable and its caller-owned argument/result buffers. */
typedef struct task_t {
    task_func_t func; /**< Required, non-NULL entry point. */
    void *arg;       /**< Borrowed input; never freed by the runtime. */
    void *res_ptr;   /**< Borrowed output; returned unchanged by fiber_join. */
} task_t;

/** Invoke a valid task. Normally called by the fiber trampoline. */
static inline void run_task(task_t *task) {
    task->func(task->arg, task->res_ptr);
}

#endif // CO_TASK_H
