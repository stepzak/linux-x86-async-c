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
        include/co/spin.h
        include/co/queue.h)

find_package(Threads REQUIRED)

option(ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(ENABLE_ASAN "Enable AddressSanitizer + UBSan" OFF)

if(ENABLE_TSAN)
    target_compile_options(linux_x86_async_c PUBLIC -fsanitize=thread -g -O1)
    target_link_options(linux_x86_async_c PUBLIC -fsanitize=thread)
elseif(ENABLE_ASAN)
    target_compile_options(linux_x86_async_c PUBLIC -fsanitize=address,undefined -g -O1)
    target_link_options(linux_x86_async_c PUBLIC -fsanitize=address,undefined)
endif()

target_include_directories(linux_x86_async_c PUBLIC include)
target_link_libraries(linux_x86_async_c PRIVATE atomic)

add_executable(example_basic examples/basic.c)
target_link_libraries(example_basic PRIVATE linux_x86_async_c)
