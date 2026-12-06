# linux-x86-async-c

A cooperative, stackful fiber runtime for Linux x86-64. Version **0.1.0**.

The runtime executes C tasks on a fixed set of OS threads. It provides local
queues with work stealing, pinned fibers, cooperative yield and join, epoll-based
descriptor readiness, and reusable 64 KiB stacks with batched pool transfers.
The public CMake target is **`co::co`**; the library is built as a static archive.

## Requirements

- Linux x86-64, 64-bit pointers, and the System V ABI.
- GCC or Clang with GNU C11 support. Public queue macros use GNU extensions.
- CMake 3.30 or newer, pthreads, and libatomic.

The assembly context switch is specific to x86-64. This is a C API; C++ and other
operating systems or architectures are not supported.

## Build and test

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/example_basic
```

The example prints `Success! Result = 42`.

| CMake option | Standalone default | Dependency default | Purpose |
| --- | --- | --- | --- |
| `CO_BUILD_EXAMPLES` | `ON` | `OFF` | Build `example_basic`. |
| `CO_BUILD_TESTS` | `ON` | `OFF` | Enable the library's CTest integration. `BUILD_TESTING=OFF` also disables tests. |
| `BUILD_BENCHMARKS` | `OFF` | `OFF` | Build `benchmark_runtime` and `benchmark_logs`. |
| `ENABLE_TSAN` | `OFF` | `OFF` | Instrument with ThreadSanitizer and fiber annotations. |
| `ENABLE_ASAN` | `OFF` | `OFF` | Instrument with ASan/UBSan and stack-switch annotations. |

ASan and TSan require separate build directories and cannot be enabled together:

```bash
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DENABLE_TSAN=ON
cmake --build build-tsan -j
ctest --test-dir build-tsan --output-on-failure

cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DENABLE_ASAN=ON
cmake --build build-asan -j
ctest --test-dir build-asan --output-on-failure
```

## Use from another CMake project

### Existing checkout or Git submodule

Place the checkout at `external/co`, then add:

```cmake
add_subdirectory(external/co)
add_executable(my_app main.c)
target_link_libraries(my_app PRIVATE co::co)
```

### FetchContent

Replace the repository URL with your published repository. Pin a release tag or
a commit rather than a moving branch:

```cmake
include(FetchContent)
FetchContent_Declare(
    co
    GIT_REPOSITORY https://github.com/YOUR_ORG/linux-x86-async-c.git
    GIT_TAG v0.1.0
)
FetchContent_MakeAvailable(co)

add_executable(my_app main.c)
target_link_libraries(my_app PRIVATE co::co)
```

Examples, tests, and benchmarks are not added to consumers by default. Compile
consumer C sources with GNU extensions enabled, as CMake does by default.

### Installed package

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/path/to/prefix
cmake --build build -j
cmake --install build
```

In the consuming project:

```cmake
find_package(co 0.1 CONFIG REQUIRED)
add_executable(my_app main.c)
target_link_libraries(my_app PRIVATE co::co)
```

Configure the consumer with `-DCMAKE_PREFIX_PATH=/path/to/prefix`. The package
exports include paths, pthreads, and the static library's link dependencies.
Version compatibility is restricted to the same minor version.

## Minimal example

Tasks receive borrowed argument and result pointers. Their storage must remain
valid until the task finishes. A root fiber can create and join child fibers:

```c
#include <co/scheduler.h>
#include <stdio.h>

static void child(void *arg, void *result) {
    fiber_yield();
    *(int *)result = *(int *)arg * 2;
}

static void root(void *arg, void *result) {
    (void)arg;
    (void)result;
    int input = 21, output = 0;
    fiber_t *task = fiber_create((task_t){
        .func = child, .arg = &input, .res_ptr = &output
    });
    if (!task) {
        perror("fiber_create");
        return;
    }
    worker_push(worker_current(), task);
    fiber_join(task);
    printf("Success! Result = %d\n", output);
}

int main(void) {
    scheduler_t scheduler;
    if (!scheduler_init(&scheduler, 4)) return 1;

    fiber_t *task = fiber_spawn_in(&scheduler, (task_t){.func = root});
    if (!task || !fiber_detach(task)) {
        scheduler_destroy(&scheduler);
        return 1;
    }
    bool ok = scheduler_run(&scheduler);
    scheduler_destroy(&scheduler);
    return ok ? 0 : 1;
}
```

## Fiber ownership and scheduling

- Use one scheduler per runtime. All fibers and workers passed to an operation
  must belong to that runtime; scheduler identity is a caller invariant.
- `scheduler_run` uses the calling thread as worker 0 and starts `n_workers - 1`
  additional threads. It returns when no active user fibers remain, or on a
  runtime error. A new run can use the same initialized scheduler.
- `fiber_create`, `fiber_create_pinned`, and `fiber_create_in` allocate an active
  fiber **without enqueuing it**. Submit it exactly once with `worker_push` or
  `global_push`. An active, unsubmitted fiber prevents a run from completing.
- `fiber_spawn_in` creates and enqueues a fiber in one call. It can be used before
  running the scheduler or from an external producer while the runtime is active.
  External producers must coordinate with shutdown: submitting after the active
  count reaches zero does not keep a completed run alive.
- Exactly one owner must either join or detach a fiber. `fiber_join` runs inside
  another fiber, waits for completion, returns the borrowed `task.res_ptr`, and
  releases the target. `fiber_detach` gives up the handle and allows automatic
  cleanup. Do not access a handle after successful join or detach, and do not
  race join against detach or another join.
- A successful join may return `NULL` when `res_ptr` is `NULL`; invalid joins also
  return `NULL` and set `errno`. Supplying a result pointer allows the caller to
  distinguish successful completion by the returned pointer.
- Unpinned fibers may migrate after any suspension. Call `worker_current()` again
  after yield, park, join, or I/O wait instead of retaining a worker pointer.
  Thread-local state, including `errno`, belongs to the OS thread.
- Pinned fibers remain on their creating worker. Use `fiber_create_pinned` inside
  a running task when thread affinity is required.
- Execution is cooperative. Blocking syscalls or long tasks occupy a worker;
  use nonblocking I/O and readiness waits, and yield when appropriate.
- `scheduler_destroy` must run after `scheduler_run` returns and after external
  threads stop accessing the runtime. It releases remaining fiber handles and
  runtime resources. It does not free borrowed arguments or result buffers.
- Worker startup failures can be retried. A fatal epoll polling error stops all
  workers and detaches I/O wrappers without closing their descriptors. Close the
  descriptors you own, then destroy and reinitialize the scheduler before another
  run. Suspended callbacks are not resumed or unwound on this error; application
  resources held by them still require application cleanup.

Struct definitions are exposed for allocation and scheduler integration. Treat
runtime-managed fields as implementation details and use the documented APIs.
API and ABI may change between minor releases before version 1.0.

## Descriptor readiness

Include `<co/io.h>` and `<sys/epoll.h>`. Inside a fiber:

```c
async_fd_t fd = async_fd_init(raw_nonblocking_fd);
bool ok;
uint32_t events = co_wait_fd(&fd, EPOLLIN, &ok);
if (ok && (events & EPOLLIN)) {
    /* Attempt a nonblocking read; readiness can still race with other activity. */
}
async_fd_close(&fd);
```

`co_wait_fd` waits for readiness; it does not read or write data. Keep one stable
wrapper per fd and one owner responsible for its lifetime. One reader and one
writer may wait concurrently; a second waiter in the same direction gets `EBUSY`.
The supported masks are `EPOLLIN`, `EPOLLIN | EPOLLRDHUP`, and `EPOLLOUT`.
The first wait uses `EPOLL_CTL_ADD` with `EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET`.
Later waits consume cached notifications or park; no `MOD` or `EPOLLONESHOT` is
used. The registration remains until `async_fd_close` removes it
with `EPOLL_CTL_DEL` and then closes the descriptor. Close registered wrappers
before destroying their scheduler; do not copy them or close their fd directly.
Readiness lookup uses a sparse fd table with stable slots and a separate mutex
per fd. Table pages are allocated lazily and retained until scheduler destruction;
existing slots require neither allocation nor a global I/O lock. Each event holds
the fd and a 33-bit generation, checked under the slot lock together with waiter
delivery. Generation zero is reserved for scheduler notifications. Generations
advance on each registration attempt, including after close and fd reuse;
exhausted slots return `EOVERFLOW` rather than wrapping and accepting an old event.
Delivered waiters remain attached until they resume and acquire the slot lock,
so cancellation cannot free a fiber while the poller is still waking it.
The wrapper does not set `O_NONBLOCK`; open or configure the descriptor in
nonblocking mode.
Error/hangup events are returned in the event mask. On failure, the return value
is zero, `*is_ok` is false when supplied, and `errno` describes the error.
An explicit `fiber_wake` can interrupt the wait; absent a readiness event, this
returns zero with `errno = EINTR`. Closing an actively waited wrapper returns
`-1` with `errno = EBUSY`.

With edge-triggered I/O, attempt the operation first and drain reads/writes until
`EAGAIN` or `EWOULDBLOCK` before waiting again. Retry the operation after every
successful wait: cached readiness is a hint, not a guarantee that I/O will succeed.
A continuously ready descriptor does not produce a new notification for each wait.

## Custom parking protocol

For a synchronization primitive, the waiting fiber must perform this sequence:

1. Call `fiber_prepare_park()` before making itself visible to a wake source.
2. Publish the waiter using synchronization appropriate to the primitive.
3. Call `fiber_park()` exactly once.

The notifier calls `fiber_wake(waiter)`. A wake arriving before the context is
saved is recorded as `PARKING -> READY`; the old worker enqueues the fiber after
switching away. A later wake performs `WAITING -> READY` and enqueues it directly.
Wakes in other states are ignored, so waking a running fiber does not store a
permit for a future park. The primitive must keep the handle valid until all
possible notifiers are finished. Avoid manual wakes of a fiber while it is
inside `fiber_join`; join owns that suspension.

## Stack pool

Each fiber uses a fixed 64 KiB malloc-backed stack without guard pages. Keep large
buffers on the heap. Each OS thread caches up to 64 free stacks; transfers to and
from the shared pool use batches of up to 32. Worker shutdown flushes its cache,
and scheduler destruction trims the shared pool. External threads that release
completed fibers or use the pool directly should call `stack_cache_flush()`
before exiting, so their cached stacks remain available for cleanup. The pool API is
documented in `include/co/stack_pool.h`.

## Benchmarks

```bash
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release -DBUILD_BENCHMARKS=ON
cmake --build build-bench -j
./build-bench/benchmark_runtime --workers 4
./build-bench/benchmark_logs --workers 4 --records 200000 --batch 256 --repeat 5
```

See [benchmarks/README.md](benchmarks/README.md) for workload definitions, timing
boundaries, validation, and all command-line options.

## Source layout

| Directory | Contents |
| --- | --- |
| `include/co/` | Public task, fiber, scheduler, I/O, queue, and stack-pool headers. |
| `src/` | Runtime implementation and private helper declarations. |
| `src/arch/` | x86-64 context-switch assembly. |
| `examples/` | Minimal applications. |
| `tests/` | Lifecycle, concurrency, error-cleanup, I/O, and stack-pool checks. |
| `benchmarks/` | Runtime microbenchmarks and log parsing/hashing workload. |
| `cmake/` | Installed-package configuration template. |
