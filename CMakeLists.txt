cmake_minimum_required(VERSION 3.30)
project(linux_x86_async_c C ASM)

set(CMAKE_C_STANDARD 11)

add_library(linux_x86_async_c STATIC library.c src/arch/co_switch.s)
