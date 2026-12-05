#include "co/queue.h"
#define _POSIX_C_SOURCE 200809L
#include "co/scheduler.h"
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#ifndef CO_BENCH_BUILD_TYPE
#define CO_BENCH_BUILD_TYPE "UNKNOWN"
#endif

enum { MAX_INFLIGHT = 256, MAX_REPEATS = 101 };

typedef struct {
    size_t records;
    size_t batch;
    uint32_t workers;
    unsigned repeat;
} options_t;

typedef struct {
    size_t length;
    char text[160];
} record_t;

typedef struct {
    uint64_t records;
    uint64_t errors;
    uint64_t bytes;
    uint64_t latency_us;
    uint64_t hash;
} totals_t;

typedef struct {
    _Alignas(CACHE_LINE_SIZE) const record_t *records;
    size_t begin;
    size_t end;
    totals_t totals;
    uint32_t worker;
} job_t;

typedef struct {
    const options_t *options;
    const record_t *records;
    totals_t expected;
    job_t *jobs;
    fiber_t **fibers;
    size_t capacity;
    size_t *worker_jobs;
    uint64_t samples[MAX_REPEATS];
    int error;
} run_t;

static uint64_t now_ns(void) {
    struct timespec time;
    if (clock_gettime(CLOCK_MONOTONIC_RAW, &time) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }
    return (uint64_t)time.tv_sec * UINT64_C(1000000000) + (uint64_t)time.tv_nsec;
}

static bool parse_uint(const char *text, size_t length, uint64_t *value) {
    if (!length) return false;
    uint64_t result = 0;
    for (size_t i = 0; i < length; ++i) {
        unsigned digit = (unsigned char)text[i] - (unsigned)'0';
        if (digit > 9 || result > (UINT64_MAX - digit) / 10) return false;
        result = result * 10 + digit;
    }
    *value = result;
    return true;
}

/* Parse key=value tokens and hash the original bytes with FNV-1a. */
static totals_t process_records(const record_t *records, size_t begin, size_t end) {
    totals_t totals = {0};
    for (size_t i = begin; i < end; ++i) {
        const record_t *record = &records[i];
        uint64_t hash = UINT64_C(14695981039346656037);
        for (size_t j = 0; j < record->length; ++j)
            hash = (hash ^ (unsigned char)record->text[j]) * UINT64_C(1099511628211);
        totals.hash += hash; /* Order-independent reduction across batches. */
        uint64_t status = 0, bytes = 0, latency = 0;
        unsigned fields = 0;
        const char *token = record->text;
        const char *limit = token + record->length;
        while (token < limit) {
            const char *end_token = token;
            while (end_token < limit && *end_token != ' ' && *end_token != '\n') ++end_token;
            const char *equals = memchr(token, '=', (size_t)(end_token - token));
            if (equals) {
                size_t key_length = (size_t)(equals - token);
                size_t value_length = (size_t)(end_token - equals - 1);
                if (key_length == 6 && !memcmp(token, "status", 6)) {
                    if (parse_uint(equals + 1, value_length, &status)) fields |= 1;
                } else if (key_length == 5 && !memcmp(token, "bytes", 5)) {
                    if (parse_uint(equals + 1, value_length, &bytes)) fields |= 2;
                } else if (key_length == 10 && !memcmp(token, "latency_us", 10)) {
                    if (parse_uint(equals + 1, value_length, &latency)) fields |= 4;
                }
            }
            token = end_token < limit ? end_token + 1 : limit;
        }
        if (fields == 7) {
            ++totals.records;
            totals.errors += status >= 500;
            totals.bytes += bytes;
            totals.latency_us += latency;
        }
    }
    return totals;
}

static void add_totals(totals_t *dest, const totals_t *src) {
    dest->records += src->records;
    dest->errors += src->errors;
    dest->bytes += src->bytes;
    dest->latency_us += src->latency_us;
    dest->hash += src->hash;
}

static bool equal_totals(totals_t a, totals_t b) {
    return a.records == b.records && a.errors == b.errors && a.bytes == b.bytes &&
           a.latency_us == b.latency_us && a.hash == b.hash;
}

static void process_job(void *arg, void *result) {
    (void)result;
    job_t *job = arg;
    job->totals = process_records(job->records, job->begin, job->end);
    job->worker = worker_current()->id;
}

static int parallel_sample(run_t *run, bool warmup, uint64_t *elapsed) {
    const options_t *options = run->options;
    totals_t totals = {0};
    size_t next = 0;
    int error = 0;
    uint64_t start = now_ns();
    while (next < options->records && !error) {
        size_t created = 0;
        while (created < run->capacity && next < options->records) {
            size_t count = options->records - next;
            if (count > options->batch) count = options->batch;
            job_t *job = &run->jobs[created];
            *job = (job_t){.records = run->records, .begin = next, .end = next + count};
            fiber_t *fiber = fiber_create((task_t){.func = process_job, .arg = job});
            if (!fiber) { error = errno; break; }
            run->fibers[created++] = fiber;
            if (!worker_push(worker_current(), fiber)) abort();
            next += count;
        }
        for (size_t i = 0; i < created; ++i) {
            fiber_join(run->fibers[i]);
            add_totals(&totals, &run->jobs[i].totals);
            if (!warmup) ++run->worker_jobs[run->jobs[i].worker];
        }
    }
    *elapsed = now_ns() - start;
    if (!error && !equal_totals(totals, run->expected)) error = EIO;
    return error;
}

static void benchmark_root(void *arg, void *result) {
    (void)result;
    run_t *run = arg;
    uint64_t ignored;
    run->error = parallel_sample(run, true, &ignored);
    for (unsigned i = 0; i < run->options->repeat && !run->error; ++i)
        run->error = parallel_sample(run, false, &run->samples[i]);
}

static int compare_u64(const void *a, const void *b) {
    uint64_t left = *(const uint64_t *)a, right = *(const uint64_t *)b;
    return (left > right) - (left < right);
}

static double report(const char *mode, uint32_t workers, unsigned used, const options_t *options,
                     uint64_t *samples, double serial_ns, double one_worker_ns) {
    qsort(samples, options->repeat, sizeof(*samples), compare_u64);
    double median = (double)samples[options->repeat / 2];
    if (!(options->repeat % 2)) median = (median + samples[options->repeat / 2 - 1]) / 2;
    if (median <= 0) { fprintf(stderr, "Increase --records: sample is too short\n"); exit(EXIT_FAILURE); }
    char scaling[32];
    if (one_worker_ns > 0) snprintf(scaling, sizeof(scaling), "%.2fx", one_worker_ns / median);
    else if (!strcmp(mode, "fibers")) strcpy(scaling, "1.00x");
    else strcpy(scaling, "-");
    printf("%-7s %7u %12.3f %12.3f %12.3f %12.2f %10.2fx %11s %5u\n",
           mode, workers, median / 1e6, samples[0] / 1e6, samples[options->repeat - 1] / 1e6,
           (double)options->records * 1000 / median,
           serial_ns > 0 ? serial_ns / median : 1.0, scaling, used);
    fflush(stdout);
    return median;
}

static int benchmark_workers(const options_t *options, uint32_t workers, const record_t *records,
                             totals_t expected, double serial_ns, double *one_worker_ns) {
    size_t tasks = 1 + (options->records - 1) / options->batch;
    size_t capacity = tasks < MAX_INFLIGHT ? tasks : MAX_INFLIGHT;
    run_t run = {.options = options, .records = records, .expected = expected, .capacity = capacity};
    run.jobs = calloc(capacity, sizeof(*run.jobs));
    run.fibers = calloc(capacity, sizeof(*run.fibers));
    run.worker_jobs = calloc(workers, sizeof(*run.worker_jobs));
    int error = 0;
    if (!run.jobs || !run.fibers || !run.worker_jobs) { error = ENOMEM; goto cleanup; }
    scheduler_t sched;
    if (!scheduler_init(&sched, workers)) { error = errno; goto cleanup; }
    fiber_t *root = fiber_spawn_in(&sched, (task_t){.func = benchmark_root, .arg = &run});
    if (!root || !fiber_detach(root)) error = errno;
    else if (!scheduler_run(&sched)) error = errno;
    else error = run.error;
    scheduler_destroy(&sched);
    if (!error) {
        unsigned used = 0;
        for (uint32_t i = 0; i < workers; ++i) used += run.worker_jobs[i] != 0;
        double median = report("fibers", workers, used, options, run.samples, serial_ns, *one_worker_ns);
        if (workers == 1) *one_worker_ns = median;
    }
cleanup:
    free(run.worker_jobs);
    free(run.fibers);
    free(run.jobs);
    return error;
}

static void usage(FILE *out, const char *program) {
    fprintf(out,
        "Usage: %s [--workers N] [--records N] [--batch N] [--repeat N]\n"
        "Defaults: 4 workers, 200000 records, 256 records per fiber, 5 repeats.\n"
        "Compares direct serial processing, 1 worker, and N workers.\n"
        "--repeat must be in 1..101; at most 256 child fibers are live at once.\n",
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
    options_t options = {.records = 200000, .batch = 256, .workers = 4, .repeat = 5};
    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--help")) { usage(stdout, argv[0]); return EXIT_SUCCESS; }
        const char *flag = argv[i];
        uint64_t value;
        if (++i == argc || !positive_number(argv[i], &value)) { usage(stderr, argv[0]); return 2; }
        if (!strcmp(flag, "--workers") && value <= INT32_MAX) options.workers = (uint32_t)value;
        else if (!strcmp(flag, "--records") && value <= SIZE_MAX / sizeof(record_t)) options.records = (size_t)value;
        else if (!strcmp(flag, "--batch") && value <= SIZE_MAX) options.batch = (size_t)value;
        else if (!strcmp(flag, "--repeat") && value <= MAX_REPEATS) options.repeat = (unsigned)value;
        else { usage(stderr, argv[0]); return 2; }
    }
    record_t *records = calloc(options.records, sizeof(*records));
    if (!records) { perror("allocate records"); return EXIT_FAILURE; }
    totals_t generated = {.records = options.records};
    uint64_t input_bytes = 0;
    for (size_t i = 0; i < options.records; ++i) {
        unsigned status = i % 10 == 0 ? 500 : 200;
        unsigned bytes = 64 + (unsigned)(i % 8192);
        unsigned latency = 100 + (unsigned)(i % 10000);
        int length = snprintf(records[i].text, sizeof(records[i].text),
                              "level=INFO request_id=%016" PRIx64 " status=%u bytes=%u latency_us=%u path=/api/items/%zu\n",
                              (uint64_t)i, status, bytes, latency, i % 1000);
        if (length < 0 || (size_t)length >= sizeof(records[i].text)) {
            fprintf(stderr, "Record buffer is too small\n"); free(records); return EXIT_FAILURE;
        }
        records[i].length = (size_t)length;
        input_bytes += (uint64_t)length;
        generated.errors += status >= 500;
        generated.bytes += bytes;
        generated.latency_us += latency;
    }
    /* Untimed reference pass warms up the input and checks parsed numeric fields. */
    totals_t expected = process_records(records, 0, options.records);
    generated.hash = expected.hash;
    if (!equal_totals(generated, expected)) {
        fprintf(stderr, "Parser result differs from generated values\n"); free(records); return EXIT_FAILURE;
    }
    printf("build=%s compiler=%s records=%zu input_MiB=%.2f batch=%zu repeats=%u\n",
           CO_BENCH_BUILD_TYPE, __VERSION__, options.records, input_bytes / 1048576.0,
           options.batch, options.repeat);
    puts("mode    workers    median_ms       min_ms       max_ms     Mrecords/s  vs_serial  vs_1worker  used");
    uint64_t samples[MAX_REPEATS];
    for (unsigned i = 0; i < options.repeat; ++i) {
        uint64_t start = now_ns();
        totals_t actual = process_records(records, 0, options.records);
        samples[i] = now_ns() - start;
        if (!equal_totals(actual, expected)) {
            fprintf(stderr, "Serial result mismatch\n"); free(records); return EXIT_FAILURE;
        }
    }
    double serial_ns = report("serial", 1, 1, &options, samples, 0, 0);
    double one_worker_ns = 0;
    int error = benchmark_workers(&options, 1, records, expected, serial_ns, &one_worker_ns);
    if (!error && options.workers != 1)
        error = benchmark_workers(&options, options.workers, records, expected, serial_ns, &one_worker_ns);
    free(records);
    if (error) { fprintf(stderr, "Log benchmark: %s\n", strerror(error)); return EXIT_FAILURE; }
    printf("verified: records=%" PRIu64 " errors=%" PRIu64 " bytes=%" PRIu64
           " latency_us=%" PRIu64 " hash=%016" PRIx64 "\n",
           expected.records, expected.errors, expected.bytes, expected.latency_us, expected.hash);
    return EXIT_SUCCESS;
}
