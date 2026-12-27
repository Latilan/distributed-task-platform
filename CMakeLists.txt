cmake_minimum_required(VERSION 3.20)
project(DistributedTaskPlatform LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "Build on Linux or in WSL2. The process runner uses prctl.")
endif()

function(platform_target target)
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    target_include_directories(${target} PRIVATE src)
endfunction()

add_library(task_process STATIC src/child_process.cpp)
platform_target(task_process)

add_executable(local_task src/local_task.cpp)
target_link_libraries(local_task PRIVATE task_process)
platform_target(local_task)

include(CTest)
if(BUILD_TESTING)
    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_Interpreter_FOUND)
        add_test(NAME local_execution COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/local_task_test.py $<TARGET_FILE:local_task>)
        set_tests_properties(local_execution PROPERTIES TIMEOUT 15)
    endif()
endif()

option(LOCAL_TASK_ONLY "Build just the standalone task runner" OFF)
if(LOCAL_TASK_ONLY)
    return()
endif()

find_package(Protobuf REQUIRED)
protobuf_generate_cpp(PROTO_SOURCE PROTO_HEADER proto/platform.proto)
add_library(platform_proto STATIC ${PROTO_SOURCE} ${PROTO_HEADER})
target_link_libraries(platform_proto PUBLIC protobuf::libprotobuf)
target_include_directories(platform_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR})

find_package(Threads REQUIRED)
add_library(platform_rpc STATIC src/network_buffer.cpp src/rpc.cpp src/reactor.cpp)
target_link_libraries(platform_rpc PUBLIC platform_proto Threads::Threads)
platform_target(platform_rpc)

add_executable(platform_regression src/regression.cpp)
target_link_libraries(platform_regression PRIVATE platform_rpc)
platform_target(platform_regression)

add_library(single_worker_store STATIC src/single_worker_store.cpp)
target_link_libraries(single_worker_store PUBLIC platform_rpc)
platform_target(single_worker_store)

add_executable(single_worker_server src/single_worker_server.cpp)
target_link_libraries(single_worker_server PRIVATE single_worker_store)
platform_target(single_worker_server)

add_executable(taskctl src/cli.cpp src/task_feed.cpp)
target_link_libraries(taskctl PRIVATE platform_rpc)
platform_target(taskctl)

add_executable(platform_worker src/worker.cpp)
target_link_libraries(platform_worker PRIVATE platform_rpc task_process)
platform_target(platform_worker)
add_dependencies(platform_worker platform_regression)

if(BUILD_TESTING)
    add_executable(rpc_test tests/rpc_test.cpp)
    target_link_libraries(rpc_test PRIVATE platform_rpc)
    platform_target(rpc_test)
    add_test(NAME rpc_transport COMMAND rpc_test)
    set_tests_properties(rpc_transport PROPERTIES TIMEOUT 15)

    add_executable(reactor_test tests/reactor_test.cpp)
    target_link_libraries(reactor_test PRIVATE platform_rpc)
    platform_target(reactor_test)
    add_test(NAME reactor_concurrency COMMAND reactor_test)
    set_tests_properties(reactor_concurrency PROPERTIES TIMEOUT 30)

    add_executable(rpc_bench tests/rpc_bench.cpp)
    target_link_libraries(rpc_bench PRIVATE platform_rpc)
    platform_target(rpc_bench)

    add_executable(single_worker_test tests/single_worker_test.cpp)
    target_link_libraries(single_worker_test PRIVATE single_worker_store)
    platform_target(single_worker_test)
    add_test(NAME single_worker_state COMMAND single_worker_test)

    if(Python3_Interpreter_FOUND)
        add_test(NAME single_worker_integration COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_single_worker.py --build ${CMAKE_CURRENT_BINARY_DIR})
        set_tests_properties(single_worker_integration PROPERTIES TIMEOUT 30)
    endif()
endif()

option(SINGLE_WORKER_ONLY "Build the single-worker platform without MySQL" OFF)
if(SINGLE_WORKER_ONLY)
    return()
endif()

find_path(MYSQL_INCLUDE_DIR mysql.h PATH_SUFFIXES mysql REQUIRED)
find_library(MYSQL_LIBRARY mysqlclient REQUIRED)
add_executable(platformd src/server.cpp src/platform_store.cpp)
target_include_directories(platformd PRIVATE ${MYSQL_INCLUDE_DIR})
target_link_libraries(platformd PRIVATE platform_rpc ${MYSQL_LIBRARY})
platform_target(platformd)

if(BUILD_TESTING)
    add_executable(scenario_test tests/scenario_test.cpp)
    target_link_libraries(scenario_test PRIVATE platform_rpc)
    platform_target(scenario_test)

    if(Python3_Interpreter_FOUND)
        add_test(NAME mysql_persistence COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_persistence.py --build ${CMAKE_CURRENT_BINARY_DIR})
        set_tests_properties(mysql_persistence PROPERTIES TIMEOUT 180)

        add_test(NAME multi_worker_scheduling COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_multi_worker.py --build ${CMAKE_CURRENT_BINARY_DIR})
        set_tests_properties(multi_worker_scheduling PROPERTIES TIMEOUT 180)

        add_test(NAME task_collaboration COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_collaboration.py --build ${CMAKE_CURRENT_BINARY_DIR})
        set_tests_properties(task_collaboration PROPERTIES TIMEOUT 180)

        add_test(NAME pool_and_faults COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_faults.py --build ${CMAKE_CURRENT_BINARY_DIR})
        set_tests_properties(pool_and_faults PROPERTIES TIMEOUT 180)

        add_test(NAME task_benchmark_smoke COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/benchmark_tasks.py --build ${CMAKE_CURRENT_BINARY_DIR}
            --tasks 24 --clients 4 --workers 3 --pool 4)
        set_tests_properties(task_benchmark_smoke PROPERTIES TIMEOUT 180)

        add_test(NAME mysql_integration COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_demo.py --build ${CMAKE_CURRENT_BINARY_DIR} --verify)
        set_tests_properties(mysql_integration PROPERTIES TIMEOUT 120)
    endif()
endif()
