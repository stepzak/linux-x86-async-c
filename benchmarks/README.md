# Runtime benchmarks

Build an optimized binary without sanitizers:

```bash
cmake -S . -B /tmp/async-c-bench -DCMAKE_BUILD_TYPE=Release -DBUILD_BENCHMARKS=ON
cmake --build /tmp/async-c-bench --target benchmark_runtime -j
/tmp/async-c-bench/benchmark_runtime --workers 1
/tmp/async-c-bench/benchmark_runtime --workers 4
```

Options:

- `--case all|yield|spawn|io`: workloads to run, default `all`.
- `--workers N`: scheduler workers, default `1`.
- `--fibers N`: maximum concurrent child fibers, default `64`.
- `--iterations N`: total operations per workload per sample, default `100000`.
- `--repeat N`: samples per workload, from `1` to `101`, default `5`.

Each sample warms up with up to 1000 operations in the same scheduler before
measurement. Scheduler initialization, thread startup, and scheduler destruction
are outside the timer. Every sample checks the number of completed operations.
Results show median, minimum and maximum elapsed times, median nanoseconds per
operation, and throughput computed from the median.

| Workload | One operation | What is timed |
| --- | --- | --- |
| `yield` | One `fiber_yield()` call | Repeated yields across precreated fibers, plus final completion and joins. Each yield switches to the scheduler and back; `ns/op` includes scheduling overhead. |
| `spawn` | One child fiber lifecycle | Creation, enqueue, empty task execution, completion, and join. Batches bound the number of live stacks. |
| `io` | One `eventfd` write/wait/read cycle | A write creates readiness, `co_wait_fd` consumes an edge notification, and a read drains the eventfd counter. Includes initial registration, polling, park/wake, and final completion and joins. No one-shot rearms are used. Deregistration happens at close outside the timer; fibers and descriptors are created before timing. |

These are runtime microbenchmarks. `yield` is not a measurement of the assembly
switch alone. `io` includes the write/read syscalls needed to create fresh edges, not network throughput
or the latency of an external device. Report worker count, fiber count,
iterations, compiler/build, and CPU environment alongside results. Compare runs
on an otherwise idle machine with identical settings; more workers can add
overhead for these small tasks.

Example with longer samples:

```bash
/tmp/async-c-bench/benchmark_runtime --case yield --workers 4 --fibers 256 --iterations 1000000 --repeat 9
```

## Log parsing and hashing

`benchmark_logs` processes generated request logs. Each record contains `status`,
`bytes`, `latency_us`, a request ID, and a path. Processing scans key/value tokens,
parses the numeric fields, counts server errors, sums bytes and latency, and
computes an FNV-1a hash of each original line. FNV-1a is a non-cryptographic hash.

```bash
cmake --build /tmp/async-c-bench --target benchmark_logs -j
/tmp/async-c-bench/benchmark_logs --workers 4 --records 200000 --batch 256 --repeat 5
```

The binary always compares direct serial processing with a one-worker runtime
and the requested worker count (unless it is also one). Every mode processes the
same input, once per warmup and once per measured sample. Generated numeric
totals are checked independently; each sample must also match the serial hash.

- `--records N`: total number of input lines, default `200000`.
- `--batch N`: lines processed by one fiber, default `256`.
- `--workers N`: worker count to compare against one worker, default `4`.
- `--repeat N`: samples per mode, default `5`, maximum `101`.

At most 256 child fibers are live at a time, even with `--batch 1`. A child
processes its batch without yielding, so workers can execute useful CPU work in
parallel. Dataset generation, scheduler/thread startup, and warmup are outside
the measured interval. Fiber allocation, scheduling, parsing, hashing, joins,
and result reduction are included for runtime measurements. Serial timing
includes just the same parser/hash kernel and its local reduction.

Output reports median/min/max elapsed time, million records per second, speedup
against direct serial processing and the one-worker runtime, and `used` (the
number of workers that executed child tasks across measured samples).

Compare small and larger batches to see when useful work covers scheduling cost:

```bash
/tmp/async-c-bench/benchmark_logs --workers 4 --batch 1
/tmp/async-c-bench/benchmark_logs --workers 4 --batch 256
/tmp/async-c-bench/benchmark_logs --workers 4 --batch 1024
```

Keep records and repeats identical when comparing batches. CPU affinity,
available cores, cgroup CPU quotas, and memory bandwidth can limit scaling.
