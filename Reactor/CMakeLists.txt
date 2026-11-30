# =============================================================================
#  CMakeLists.txt  —  跨平台构建（Linux / Windows 均可）
#
#  用法：
#    cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
#    cmake --build build -j
#    ./build/bin/echo_server --port 9527 --sub 4
# =============================================================================
cmake_minimum_required(VERSION 3.16)
project(reactor_master_slave LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "构建类型" FORCE)
endif()

# 可执行文件统一输出到 build/bin，便于直接运行
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)

# ---- 核心静态库（源文件按组件分目录：core / net / demux / reactor / server）----
file(GLOB RX_SOURCES CONFIGURE_DEPENDS
    ${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/src/*/*.cpp)

add_library(rx STATIC ${RX_SOURCES})
target_include_directories(rx PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_options(rx PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall -Wextra>)

if(WIN32)
    target_link_libraries(rx PUBLIC ws2_32)
    target_compile_definitions(rx PUBLIC _WIN32_WINNT=0x0601)
else()
    find_package(Threads REQUIRED)
    target_link_libraries(rx PUBLIC Threads::Threads)
endif()

# ---- 示例程序 ----
option(RX_BUILD_EXAMPLES "构建示例程序" ON)
if(RX_BUILD_EXAMPLES)
    add_executable(echo_server examples/echo_server.cpp)
    target_link_libraries(echo_server PRIVATE rx)

    add_executable(echo_client examples/echo_client.cpp)
    target_link_libraries(echo_client PRIVATE rx)
endif()

# ---- 单元测试 ----
# 不引入 gtest / catch，自带 tests/TestFramework.h；用 ctest 统一驱动。
option(RX_BUILD_TESTS "构建单元测试" ON)
if(RX_BUILD_TESTS)
    enable_testing()

    foreach(test_name foundation events server)
        add_executable(rx_test_${test_name}
            tests/test_${test_name}.cpp
            tests/TestUtil.cpp)
        # 测试代码用 "tests/..." 形式包含辅助头文件
        target_include_directories(rx_test_${test_name} PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR})
        target_link_libraries(rx_test_${test_name} PRIVATE rx)
        add_test(NAME ${test_name} COMMAND rx_test_${test_name})
    endforeach()
endif()
