cmake_minimum_required(VERSION 3.30)
project(linux_x86_async_c VERSION 0.5.0 DESCRIPTION "A cooperative fiber runtime for Linux x86-64" LANGUAGES C ASM)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux"
        OR NOT CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64)$"
        OR NOT CMAKE_SIZEOF_VOID_P EQUAL 8)
    message(FATAL_ERROR "linux_x86_async_c requires Linux x86-64 with the System V ABI")
endif()

if(PROJECT_IS_TOP_LEVEL)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
endif()

option(CO_BUILD_EXAMPLES "Build library examples" ${PROJECT_IS_TOP_LEVEL})
option(CO_BUILD_TESTS "Build library tests" ${PROJECT_IS_TOP_LEVEL})
option(BUILD_BENCHMARKS "Build runtime benchmarks" OFF)
option(ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(ENABLE_ASAN "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)

if(ENABLE_TSAN AND ENABLE_ASAN)
    message(FATAL_ERROR "ENABLE_TSAN and ENABLE_ASAN are mutually exclusive")
endif()

find_package(Threads REQUIRED)
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

add_library(linux_x86_async_c STATIC
    src/arch/co_switch.s
    src/fiber.c
    src/stack_pool.c
    src/scheduler.c
    src/io.c
)
add_library(co::co ALIAS linux_x86_async_c)
set_target_properties(linux_x86_async_c PROPERTIES
    EXPORT_NAME co
    C_STANDARD 11
    C_STANDARD_REQUIRED YES
    C_EXTENSIONS YES
    POSITION_INDEPENDENT_CODE ON
)
target_compile_features(linux_x86_async_c PUBLIC c_std_11)
target_include_directories(linux_x86_async_c PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(linux_x86_async_c PUBLIC Threads::Threads PRIVATE atomic)

# Sanitizer link requirements propagate to applications using the static library.
if(ENABLE_TSAN)
    target_compile_definitions(linux_x86_async_c PRIVATE $<$<COMPILE_LANGUAGE:C>:CO_TSAN>)
    target_compile_options(linux_x86_async_c PUBLIC "$<$<COMPILE_LANGUAGE:C>:-fsanitize=thread;-g;-O1>")
    target_link_options(linux_x86_async_c PUBLIC -fsanitize=thread)
elseif(ENABLE_ASAN)
    target_compile_definitions(linux_x86_async_c PRIVATE $<$<COMPILE_LANGUAGE:C>:CO_ASAN>)
    target_compile_options(linux_x86_async_c PUBLIC "$<$<COMPILE_LANGUAGE:C>:-fsanitize=address,undefined;-g;-O1>")
    target_link_options(linux_x86_async_c PUBLIC -fsanitize=address,undefined)
endif()

if(CO_BUILD_EXAMPLES)
    add_executable(example_basic examples/basic.c)
    target_link_libraries(example_basic PRIVATE co::co)
endif()

if(BUILD_BENCHMARKS)
    foreach(benchmark IN ITEMS runtime logs)
        add_executable(benchmark_${benchmark} benchmarks/${benchmark}.c)
        target_link_libraries(benchmark_${benchmark} PRIVATE co::co)
        target_compile_definitions(benchmark_${benchmark} PRIVATE CO_BENCH_BUILD_TYPE="$<CONFIG>")
    endforeach()
endif()

# Avoid creating CTest options and dashboard targets in a consuming project.
if(CO_BUILD_TESTS)
    include(CTest)
    if(BUILD_TESTING)
        add_executable(test_runtime tests/runtime.c)
        target_link_libraries(test_runtime PRIVATE co::co)
        add_test(NAME runtime_single COMMAND test_runtime 1)
        add_test(NAME runtime_multi COMMAND test_runtime 4)

        add_executable(test_failures tests/failures.c)
        target_link_libraries(test_failures PRIVATE co::co)
        target_link_options(test_failures PRIVATE -Wl,--wrap=pthread_create -Wl,--wrap=aligned_alloc)
        add_test(NAME runtime_failures COMMAND test_failures)

        add_executable(test_stack_pool tests/stack_pool.c)
        target_link_libraries(test_stack_pool PRIVATE co::co)
        add_test(NAME stack_pool COMMAND test_stack_pool)

        add_executable(test_io_registration tests/io_registration.c)
        target_link_libraries(test_io_registration PRIVATE co::co)
        target_link_options(test_io_registration PRIVATE
            -Wl,--wrap=epoll_ctl -Wl,--wrap=epoll_wait -Wl,--wrap=calloc)
        add_test(NAME io_registration_single COMMAND test_io_registration 1)
        add_test(NAME io_registration_multi COMMAND test_io_registration 4)

        add_executable(test_io_et tests/io_et.c)
        target_link_libraries(test_io_et PRIVATE co::co)
        target_link_options(test_io_et PRIVATE -Wl,--wrap=epoll_ctl -Wl,--wrap=fiber_wake)
        add_test(NAME io_et_single COMMAND test_io_et 1)
        add_test(NAME io_et_multi COMMAND test_io_et 4)
        set_tests_properties(runtime_single runtime_multi runtime_failures stack_pool
            io_registration_single io_registration_multi io_et_single io_et_multi PROPERTIES TIMEOUT 30)
    endif()
endif()

set(co_install_cmakedir "${CMAKE_INSTALL_LIBDIR}/cmake/co")
install(TARGETS linux_x86_async_c EXPORT coTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
)
install(DIRECTORY include/co DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT coTargets FILE coTargets.cmake NAMESPACE co:: DESTINATION ${co_install_cmakedir})
configure_package_config_file(cmake/coConfig.cmake.in
    "${CMAKE_CURRENT_BINARY_DIR}/coConfig.cmake"
    INSTALL_DESTINATION ${co_install_cmakedir}
)
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/coConfigVersion.cmake"
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMinorVersion
)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/coConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/coConfigVersion.cmake"
    DESTINATION ${co_install_cmakedir}
)
