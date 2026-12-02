cmake_minimum_required(VERSION 3.30)
project(linux_x86_async_c C ASM)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)


set(CMAKE_C_STANDARD 11)

add_library(linux_x86_async_c STATIC library.c src/arch/co_switch.s
        include/co/fiber.h
        src/fiber.c
        include/co/scheduler.h
        include/co/stack_pool.h
        src/stack_pool.c
        src/scheduler.c
        include/co/spin.h
        include/co/reactor.h
        include/co/queue.h)

target_include_directories(linux_x86_async_c PUBLIC include)
target_link_libraries(linux_x86_async_c PRIVATE atomic)
