# CMake generated Testfile for 
# Source directory: /home/zakatinstepan/CLionProjects/linux-x86-async-c
# Build directory: /home/zakatinstepan/CLionProjects/linux-x86-async-c/build-bench
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test([=[runtime_single]=] "/home/zakatinstepan/CLionProjects/linux-x86-async-c/build-bench/test_runtime" "1")
set_tests_properties([=[runtime_single]=] PROPERTIES  TIMEOUT "30" _BACKTRACE_TRIPLES "/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;58;add_test;/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;0;")
add_test([=[runtime_multi]=] "/home/zakatinstepan/CLionProjects/linux-x86-async-c/build-bench/test_runtime" "4")
set_tests_properties([=[runtime_multi]=] PROPERTIES  TIMEOUT "30" _BACKTRACE_TRIPLES "/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;59;add_test;/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;0;")
add_test([=[runtime_failures]=] "/home/zakatinstepan/CLionProjects/linux-x86-async-c/build-bench/test_failures")
set_tests_properties([=[runtime_failures]=] PROPERTIES  TIMEOUT "30" _BACKTRACE_TRIPLES "/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;63;add_test;/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;0;")
add_test([=[stack_pool]=] "/home/zakatinstepan/CLionProjects/linux-x86-async-c/build-bench/test_stack_pool")
set_tests_properties([=[stack_pool]=] PROPERTIES  TIMEOUT "30" _BACKTRACE_TRIPLES "/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;66;add_test;/home/zakatinstepan/CLionProjects/linux-x86-async-c/CMakeLists.txt;0;")
