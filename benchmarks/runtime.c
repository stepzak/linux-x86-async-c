#define _POSIX_C_SOURCE 200809L
#include "co/io.h"
#include "co/scheduler.h"
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <time.h>

#ifndef CO_BENCH_BUILD_TYPE
#define CO_BENCH_BUILD_TYPE "UNKNOWN"
#endif

typedef enum { BENCH_YIELD, BENCH_SPAWN, BENCH_IO, BENCH_ALL } bench_kind_t;

typedef struct {
    uint32_t workers;
    size_t fibers;
    uint64_t iterations;
    unsigned repeat;
    bench_kind_t kind;
} options_t;

typedef struct {
    _Atomic bool open;
} gate_t;

typedef struct {
    gate_t *gate;
    bench_kind_t kind;
    uint64_t iterations;
    uint64_t completed;
    int error;
    async_fd_t afd;
} job_t;

typedef struct {
    const options_t *options;
    bench_kind_t kind;
    uint64_t elapsed;
    int error;
} sample_t;

static const char *kind_name(bench_kind_t kind) {
    static const char *names[] = {"yield", "spawn", "io"};
    return names[kind];
}

static uint64_t now_ns(void) {
    struct timespec time;
    if (clock_gettime(CLOCK_MONOTONIC_RAW, &time) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }
    return (uint64_t)time.tv_sec * UINT64_C(1000000000) + (uint64_t)time.tv_nsec;
}

static void loop_task(void *arg, void *result) {
    (void)result;
    job_t *job = arg;
    while (!atomic_load_explicit(&job->gate->open, memory_order_acquire)) fiber_yield();
    for (uint64_t i = 0; i < job->iterations; ++i) {
        if (job->kind == BENCH_YIELD) {
            fiber_yield();
        } else {
            uint64_t one = 1, value;
            if (write(job->afd.fd, &one, sizeof(one)) != sizeof(one)) {
                job->error = EIO;
                return;
            }
            bool ok;
            uint32_t events = co_wait_fd(&job->afd, EPOLLIN, &ok);
            if (!ok || !(events & EPOLLIN)) {
                job->error = errno ? errno : EIO;
                return;
            }
            if (read(job->afd.fd, &value, sizeof(value)) != sizeof(value)) {
                job->error = EIO;
                return;
            }
        }
        ++job->completed;
    }
}

/* Creation and fd setup precede the timer. Join and completion are included. */
static int measure_loops(bench_kind_t kind, size_t count, uint64_t operations, uint64_t *elapsed) {
    job_t *jobs = calloc(count, sizeof(*jobs));
    fiber_t **fibers = calloc(count, sizeof(*fibers));
    if (!jobs || !fibers) { free(jobs); free(fibers); return ENOMEM; }
    gate_t gate;
    atomic_init(&gate.open, false);
    int error = 0;
    size_t created = 0;
    for (size_t i = 0; i < count; ++i) jobs[i].afd = async_fd_init(-1);
    for (size_t i = 0; i < count; ++i) {
        jobs[i].gate = &gate;
        jobs[i].kind = kind;
        jobs[i].iterations = operations / count + (i < operations % count);
        if (kind == BENCH_IO) {
            /* Each iteration writes, waits, then drains the counter for ET. */
            jobs[i].afd = async_fd_init(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
            if (jobs[i].afd.fd < 0) { error = errno; break; }
        }
        fibers[i] = fiber_create((task_t){.func = loop_task, .arg = &jobs[i]});
        if (!fibers[i]) { error = errno; break; }
        ++created;
        worker_push(worker_current(), fibers[i]);
    }
    uint64_t start = now_ns();
    atomic_store_explicit(&gate.open, true, memory_order_release);
    uint64_t completed = 0;
    for (size_t i = 0; i < created; ++i) {
        fiber_join(fibers[i]);
        completed += jobs[i].completed;
        if (!error && jobs[i].error) error = jobs[i].error;
    }
    *elapsed = now_ns() - start;
    if (!error && completed != operations) error = EIO;
    for (size_t i = 0; i < count; ++i) {
        if (jobs[i].afd.fd >= 0 && async_fd_close(&jobs[i].afd) < 0 && !error) error = errno;
    }
    free(fibers);
    free(jobs);
    return error;
}

static void empty_task(void *arg, void *result) {
    (void)arg;
    *(uint64_t *)result = 1;
}

/* Batches bound live stacks; allocation, scheduling, completion and join are timed. */
static int measure_spawn(size_t count, uint64_t operations, uint64_t *elapsed) {
    fiber_t **fibers = calloc(count, sizeof(*fibers));
    uint64_t *results = calloc(count, sizeof(*results));
    if (!fibers || !results) { free(fibers); free(results); return ENOMEM; }
    uint64_t completed = 0;
    int error = 0;
    uint64_t start = now_ns();
    while (completed < operations && !error) {
        size_t batch = operations - completed < count ? (size_t)(operations - completed) : count;
        size_t created = 0;
        for (size_t i = 0; i < batch; ++i) {
            results[i] = 0;
            fibers[i] = fiber_create((task_t){.func = empty_task, .res_ptr = &results[i]});
            if (!fibers[i]) { error = errno; break; }
            ++created;
            worker_push(worker_current(), fibers[i]);
        }
        for (size_t i = 0; i < created; ++i) {
            if (fiber_join(fibers[i]) != &results[i] || results[i] != 1) error = EIO;
            completed += results[i];
        }
    }
    *elapsed = now_ns() - start;
    if (!error && completed != operations) error = EIO;
    free(results);
    free(fibers);
    return error;
}

static int measure(bench_kind_t kind, size_t fibers, uint64_t operations, uint64_t *elapsed) {
    size_t count = operations < fibers ? (size_t)operations : fibers;
    if (kind == BENCH_SPAWN) return measure_spawn(count, operations, elapsed);
    return measure_loops(kind, count, operations, elapsed);
}

static void sample_task(void *arg, void *result) {
    (void)result;
    sample_t *sample = arg;
    const options_t *options = sample->options;
    uint64_t warmup = options->iterations < 1000 ? options->iterations : 1000;
    uint64_t ignored;
    sample->error = measure(sample->kind, options->fibers, warmup, &ignored);
    if (!sample->error)
        sample->error = measure(sample->kind, options->fibers, options->iterations, &sample->elapsed);
}

static int run_sample(const options_t *options, bench_kind_t kind, uint64_t *elapsed) {
    scheduler_t sched;
    if (!scheduler_init(&sched, options->workers)) return errno;
    sample_t sample = {.options = options, .kind = kind};
    fiber_t *root = fiber_spawn_in(&sched, (task_t){.func = sample_task, .arg = &sample});
    if (!root || !fiber_detach(root)) {
        int error = errno;
        scheduler_destroy(&sched);
        return error;
    }
    if (!scheduler_run(&sched)) sample.error = errno;
    scheduler_destroy(&sched);
    *elapsed = sample.elapsed;
    return sample.error;
}

static int compare_u64(const void *a, const void *b) {
    uint64_t left = *(const uint64_t *)a, right = *(const uint64_t *)b;
    return (left > right) - (left < right);
}

static int report(const options_t *options, bench_kind_t kind) {
    uint64_t samples[101];
    for (unsigned i = 0; i < options->repeat; ++i) {
        int error = run_sample(options, kind, &samples[i]);
        if (error) {
            fprintf(stderr, "%s sample %u: %s\n", kind_name(kind), i + 1, strerror(error));
            return EXIT_FAILURE;
        }
    }
    qsort(samples, options->repeat, sizeof(*samples), compare_u64);
    double median = (double)samples[options->repeat / 2];
    if (options->repeat % 2 == 0)
        median = ((double)samples[options->repeat / 2 - 1] + median) / 2.0;
    if (median <= 0) { fprintf(stderr, "Increase --iterations: sample is too short\n"); return EXIT_FAILURE; }
    printf("%-7s %12" PRIu64 " %12.3f %12.3f %12.3f %12.1f %12.0f\n",
           kind_name(kind), options->iterations, median / 1e6,
           samples[0] / 1e6, samples[options->repeat - 1] / 1e6,
           median / (double)options->iterations, (double)options->iterations * 1e9 / median);
    fflush(stdout);
    return EXIT_SUCCESS;
}

static void usage(FILE *out, const char *program) {
    fprintf(out,
        "Usage: %s [--case all|yield|spawn|io] [--workers N] [--fibers N]\n"
        "          [--iterations N] [--repeat N]\n"
        "Defaults: all, 1 worker, 64 fibers, 100000 total operations, 5 repeats.\n"
        "--fibers bounds concurrency; --iterations is total operations per sample.\n"
        "--repeat must be in 1..101. Each sample has an untimed warmup.\n",
        program);
}

static bool positive_number(const char *text, uint64_t *value) {
    if (*text < '0' || *text > '9') return false;
    errno = 0;
    char *end;
    uintmax_t parsed = strtoumax(text, &end, 10);
    if (errno || *end || !parsed || parsed > UINT64_MAX) return false;
    *value = (uint64_t)parsed;
    return true;
}

int main(int argc, char **argv) {
    options_t options = {.workers = 1, .fibers = 64, .iterations = 100000, .repeat = 5, .kind = BENCH_ALL};
    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--help")) { usage(stdout, argv[0]); return EXIT_SUCCESS; }
        const char *flag = argv[i];
        if (++i == argc) { usage(stderr, argv[0]); return 2; }
        if (!strcmp(flag, "--case")) {
            if (!strcmp(argv[i], "all")) options.kind = BENCH_ALL;
            else if (!strcmp(argv[i], "yield")) options.kind = BENCH_YIELD;
            else if (!strcmp(argv[i], "spawn")) options.kind = BENCH_SPAWN;
            else if (!strcmp(argv[i], "io")) options.kind = BENCH_IO;
            else { usage(stderr, argv[0]); return 2; }
            continue;
        }
        uint64_t value;
        if (!positive_number(argv[i], &value)) { usage(stderr, argv[0]); return 2; }
        if (!strcmp(flag, "--workers") && value <= INT32_MAX) options.workers = (uint32_t)value;
        else if (!strcmp(flag, "--fibers") && value <= SIZE_MAX) options.fibers = (size_t)value;
        else if (!strcmp(flag, "--iterations")) options.iterations = value;
        else if (!strcmp(flag, "--repeat") && value <= 101) options.repeat = (unsigned)value;
        else { usage(stderr, argv[0]); return 2; }
    }
    printf("build=%s compiler=%s workers=%u fibers=%zu repeats=%u warmup_ops=%" PRIu64 "\n",
           CO_BENCH_BUILD_TYPE, __VERSION__, options.workers, options.fibers, options.repeat,
           options.iterations < 1000 ? options.iterations : UINT64_C(1000));
    puts("case             ops    median_ms       min_ms       max_ms        ns/op        ops/s");
    for (bench_kind_t kind = BENCH_YIELD; kind < BENCH_ALL; ++kind) {
        if ((options.kind == BENCH_ALL || options.kind == kind) && report(&options, kind)) return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
