cmake_minimum_required(VERSION 3.20)
project(DistributedTaskPlatform LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "Build on Linux or in WSL2. The network layer uses epoll.")
endif()

find_package(Protobuf REQUIRED)
protobuf_generate_cpp(PROTO_SOURCE PROTO_HEADER proto/platform.proto)
add_library(platform_proto STATIC ${PROTO_SOURCE} ${PROTO_HEADER})
target_link_libraries(platform_proto PUBLIC protobuf::libprotobuf)
target_include_directories(platform_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR})

function(platform_target target)
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    target_include_directories(${target} PRIVATE src)
endfunction()

add_library(platform_rpc STATIC src/network_buffer.cpp src/rpc.cpp)
target_link_libraries(platform_rpc PUBLIC platform_proto)
platform_target(platform_rpc)

add_executable(platform_regression src/regression.cpp)
target_link_libraries(platform_regression PRIVATE platform_rpc)
platform_target(platform_regression)

find_path(MYSQL_INCLUDE_DIR mysql.h PATH_SUFFIXES mysql REQUIRED)
find_library(MYSQL_LIBRARY mysqlclient REQUIRED)
add_executable(platformd src/server.cpp src/platform_store.cpp)
target_include_directories(platformd PRIVATE ${MYSQL_INCLUDE_DIR})
target_link_libraries(platformd PRIVATE platform_rpc ${MYSQL_LIBRARY})
platform_target(platformd)

add_executable(taskctl src/cli.cpp)
target_link_libraries(taskctl PRIVATE platform_rpc)
platform_target(taskctl)

add_executable(platform_worker src/worker.cpp)
target_link_libraries(platform_worker PRIVATE platform_rpc)
platform_target(platform_worker)
add_dependencies(platform_worker platform_regression)

include(CTest)
if(BUILD_TESTING)
    add_executable(rpc_test tests/rpc_test.cpp)
    target_link_libraries(rpc_test PRIVATE platform_rpc)
    platform_target(rpc_test)
    add_test(NAME rpc_transport COMMAND rpc_test)
    set_tests_properties(rpc_transport PROPERTIES TIMEOUT 15)

    add_executable(scenario_test tests/scenario_test.cpp)
    target_link_libraries(scenario_test PRIVATE platform_rpc)
    platform_target(scenario_test)

    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_Interpreter_FOUND)
        add_test(NAME mysql_integration COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_demo.py --build ${CMAKE_CURRENT_BINARY_DIR} --verify)
        set_tests_properties(mysql_integration PROPERTIES TIMEOUT 120)
    endif()
endif()
