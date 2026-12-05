cmake_minimum_required(VERSION 3.30)
project(linux_x86_async_c C ASM)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)


set(CMAKE_C_STANDARD 11)
find_package(Threads REQUIRED)


add_library(linux_x86_async_c STATIC src/arch/co_switch.s
        include/co/fiber.h
        src/fiber.c
        include/co/scheduler.h
        include/co/stack_pool.h
        src/stack_pool.c
        src/scheduler.c
        src/io.c
        include/co/spin.h
        include/co/queue.h)

option(ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(ENABLE_ASAN "Enable AddressSanitizer + UBSan" OFF)

if(ENABLE_TSAN AND ENABLE_ASAN)
    message(FATAL_ERROR "ENABLE_TSAN and ENABLE_ASAN are mutually exclusive")
endif()

if(ENABLE_TSAN)
    target_compile_definitions(linux_x86_async_c PRIVATE $<$<COMPILE_LANGUAGE:C>:CO_TSAN>)
    target_compile_options(linux_x86_async_c PUBLIC -fsanitize=thread -g -O1)
    target_link_options(linux_x86_async_c PUBLIC -fsanitize=thread)
elseif(ENABLE_ASAN)
    target_compile_definitions(linux_x86_async_c PRIVATE $<$<COMPILE_LANGUAGE:C>:CO_ASAN>)
    target_compile_options(linux_x86_async_c PUBLIC -fsanitize=address,undefined -g -O1)
    target_link_options(linux_x86_async_c PUBLIC -fsanitize=address,undefined)
endif()

target_include_directories(linux_x86_async_c PUBLIC include)
target_link_libraries(linux_x86_async_c PUBLIC Threads::Threads PRIVATE atomic)

add_executable(example_basic examples/basic.c)
target_link_libraries(example_basic PRIVATE linux_x86_async_c)

option(BUILD_BENCHMARKS "Build runtime benchmarks" OFF)
if(BUILD_BENCHMARKS)
    add_executable(benchmark_runtime benchmarks/runtime.c)
    target_link_libraries(benchmark_runtime PRIVATE linux_x86_async_c)
    target_compile_definitions(benchmark_runtime PRIVATE CO_BENCH_BUILD_TYPE="$<CONFIG>")
    add_executable(benchmark_logs benchmarks/logs.c)
    target_link_libraries(benchmark_logs PRIVATE linux_x86_async_c)
    target_compile_definitions(benchmark_logs PRIVATE CO_BENCH_BUILD_TYPE="$<CONFIG>")
endif()

include(CTest)
if(BUILD_TESTING)
    add_executable(test_runtime tests/runtime.c)
    target_link_libraries(test_runtime PRIVATE linux_x86_async_c)
    add_test(NAME runtime_single COMMAND test_runtime 1)
    add_test(NAME runtime_multi COMMAND test_runtime 4)
    add_executable(test_failures tests/failures.c)
    target_link_libraries(test_failures PRIVATE linux_x86_async_c)
    target_link_options(test_failures PRIVATE -Wl,--wrap=pthread_create -Wl,--wrap=aligned_alloc)
    add_test(NAME runtime_failures COMMAND test_failures)
    add_executable(test_stack_pool tests/stack_pool.c)
    target_link_libraries(test_stack_pool PRIVATE linux_x86_async_c)
    add_test(NAME stack_pool COMMAND test_stack_pool)
    set_tests_properties(runtime_single runtime_multi runtime_failures stack_pool PROPERTIES TIMEOUT 30)
endif()
