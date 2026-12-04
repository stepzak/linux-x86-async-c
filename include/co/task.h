#ifndef TASK_H
#define TASK_H

typedef void (*task_func_t)(void* arg, void *_Nullable res_ptr);

typedef struct task_t {
    task_func_t func;
    void *arg;
    void *res_ptr;
} task_t;


static inline void run_task(task_t *task) {
    task->func(task->arg, task->res_ptr);
}

#endif //TASK_H