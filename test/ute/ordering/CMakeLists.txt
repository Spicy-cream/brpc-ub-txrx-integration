#
# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# ubs-comm is licensed under the Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
# http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.
#
cmake_minimum_required(VERSION 3.14)
project(ute_ordering_tests LANGUAGES CXX)

option(UBS_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(UBS_ENABLE_ASAN "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
set(UTE_TXRX_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../../.." CACHE PATH "ubscomm checkout containing the TX/RX contracts")
option(UTE_REQUIRE_TXRX "Fail if TX/RX integration tests cannot be built" OFF)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

enable_testing()

find_package(Threads REQUIRED)
find_package(GTest CONFIG QUIET)
if(NOT GTest_FOUND)
    find_package(GTest QUIET)
endif()
if(NOT GTest_FOUND)
    include(FetchContent)
    if(DEFINED FETCHCONTENT_SOURCE_DIR_GOOGLETEST)
        FetchContent_Declare(googletest SOURCE_DIR ${FETCHCONTENT_SOURCE_DIR_GOOGLETEST})
    else()
        FetchContent_Declare(
            googletest
            GIT_REPOSITORY https://github.com/google/googletest.git
            GIT_TAG v1.14.0
            GIT_SHALLOW TRUE
        )
    endif()
    FetchContent_MakeAvailable(googletest)
endif()

set(UTE_ORDERING_SRC_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../../../src/ute/ordering")
set(REPO_SRC_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../../../src")
set(TXRX "${UTE_TXRX_ROOT}/src/ute/txrx")
set(REGRESSIONS "${UTE_TXRX_ROOT}/test/ute_txrx_verify/txrx_verify_regressions.cpp")
set(HAVE_TXRX FALSE)
if(EXISTS "${TXRX}/contracts/txrx_interfaces.h")
    set(HAVE_TXRX TRUE)
endif()

if(UTE_REQUIRE_TXRX AND (NOT HAVE_TXRX OR NOT EXISTS "${REGRESSIONS}"))
    message(FATAL_ERROR "UTE_REQUIRE_TXRX=ON but TX/RX contracts/regressions are unavailable under ${UTE_TXRX_ROOT}")
endif()

# Sanitizer flags shared by all targets (INTERFACE target, mirrors upstream).
add_library(ordering_sanitizers INTERFACE)
if(UBS_ENABLE_ASAN AND UBS_ENABLE_TSAN)
    message(FATAL_ERROR "UBS_ENABLE_ASAN and UBS_ENABLE_TSAN require separate builds")
elseif(UBS_ENABLE_ASAN)
    set(ORDERING_SAN_FLAG -fsanitize=address,undefined)
elseif(UBS_ENABLE_TSAN)
    set(ORDERING_SAN_FLAG -fsanitize=thread)
endif()
if(UBS_ENABLE_ASAN OR UBS_ENABLE_TSAN)
    target_compile_options(ordering_sanitizers INTERFACE
        ${ORDERING_SAN_FLAG} -fno-sanitize-recover=all -fno-omit-frame-pointer)
    target_link_options(ordering_sanitizers INTERFACE ${ORDERING_SAN_FLAG})
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_compile_options(ordering_sanitizers INTERFACE -fno-pie)
        target_link_options(ordering_sanitizers INTERFACE -no-pie)
    endif()
endif()

add_library(ute_ordering STATIC "${UTE_ORDERING_SRC_DIR}/reorder_window.cpp")
if(HAVE_TXRX)
    target_sources(ute_ordering PRIVATE "${UTE_ORDERING_SRC_DIR}/txrx_reorder.cpp")
    target_include_directories(ute_ordering PUBLIC "${UTE_TXRX_ROOT}/src")
endif()
target_include_directories(ute_ordering BEFORE PUBLIC "${REPO_SRC_DIR}")
target_compile_options(ute_ordering PRIVATE -Wall -Wextra -Werror)
target_link_libraries(ute_ordering PUBLIC Threads::Threads ordering_sanitizers)

add_executable(reorder_window_test reorder_window_test.cpp)
target_compile_options(reorder_window_test PRIVATE -Wall -Wextra -Werror)
target_link_libraries(reorder_window_test PRIVATE ute_ordering GTest::gtest_main Threads::Threads)
add_test(NAME reorder_window_test COMMAND reorder_window_test)

if(HAVE_TXRX)
    file(GLOB ENGINE_SOURCES CONFIGURE_DEPENDS
         "${TXRX}/common/*.cpp" "${TXRX}/worker/*.cpp" "${TXRX}/protocol/*.cpp")
    set(UTE_SRC "${UTE_TXRX_ROOT}/src/ute")
    # Link the native pools and scheduler. Only device registration and the
    # flow-control Session fixture are substituted in this test target.
    add_library(ordering_engine_fixture STATIC ${ENGINE_SOURCES}
        "${UTE_SRC}/flow_control/flow_control.cpp"
        "${UTE_SRC}/flow_control/flow_scheduler.cpp"
        "${UTE_SRC}/vjetty/vjetty_ref_facade.cpp"
        "${UTE_SRC}/vjetty/vjetty_ubp_bridge.cpp"
        "${UTE_SRC}/mempool/mempool.cpp"
        "${UTE_SRC}/mempool/mempool_types.cpp"
        "${UTE_SRC}/mempool/allocator/mini_pool.cpp"
        "${UTE_SRC}/mempool/allocator/size_class_pool.cpp"
        "${UTE_SRC}/mempool/allocator/thread_cache.cpp"
        "${UTE_SRC}/mempool/maintainer/maintainer.cpp"
        "${UTE_SRC}/mempool/pool/pool_space.cpp"
        "${UTE_SRC}/mempool/pool/segment_registry.cpp"
        "${UTE_TXRX_ROOT}/test/ute_txrx_mempool_it/mempool_stub_reg.cpp")
    target_compile_definitions(ordering_engine_fixture PUBLIC UBS_FLOW_CONTROL_TEST_SESSION)
    target_include_directories(ordering_engine_fixture PUBLIC
        "${UTE_TXRX_ROOT}/src" "${UTE_TXRX_ROOT}")
    target_link_libraries(ordering_engine_fixture PUBLIC Threads::Threads ordering_sanitizers)
    if(EXISTS "${REGRESSIONS}")
        add_executable(txrx_regressions "${REGRESSIONS}")
        target_link_libraries(txrx_regressions PRIVATE ordering_engine_fixture)
        add_executable(ordering_loopback txrx_integration.cpp)
        target_link_libraries(ordering_loopback PRIVATE ute_ordering ordering_engine_fixture)
        add_test(NAME upstream_regressions COMMAND txrx_regressions)
        add_test(NAME ordering_loopback COMMAND ordering_loopback)
        set_tests_properties(ordering_loopback upstream_regressions PROPERTIES TIMEOUT 30)
    endif()
else()
    message(STATUS "TX/RX contracts unavailable under ${UTE_TXRX_ROOT}; building standalone ordering core only.")
endif()
