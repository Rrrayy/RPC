cmake_minimum_required(VERSION 3.12)
project(rpc)

# 项目使用 C++20 标准。
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 查找 protobuf
find_package(Protobuf REQUIRED)
include_directories(${Protobuf_INCLUDE_DIRS})

# 全局链接库（目前只用 protobuf
set(LIBS
    protobuf
    pthread
    muduo_net
    muduo_base
    glog
    zookeeper_mt
)
set(CMAKE_CXX_FLAGS_RELEASE "-O2")
# 框架核心库：GLOB 收集 src 下所有 .cc 和 .pb.cc
file(GLOB RPC_SRC ${CMAKE_CURRENT_SOURCE_DIR}/src/*.cc)
file(GLOB PROTO_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/src/*.pb.cc)
add_library(rpc_core STATIC ${RPC_SRC} ${PROTO_SRCS})
 target_compile_definitions(rpc_core PUBLIC THREADED)
# 头文件路径：src/include（自己的头文件）+ src（pb 生成物）
target_include_directories(rpc_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/src/include
    ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_link_libraries(rpc_core PUBLIC ${LIBS})

# 验证程序
add_executable(config_test example/config_test.cpp)
target_link_libraries(config_test rpc_core)

# RPC 控制器基础状态测试。
add_executable(controller_test test/controller_test.cpp)
target_link_libraries(controller_test rpc_core)

add_executable(hash_alternative_test test/hash_alternative_test.cpp)
target_link_libraries(hash_alternative_test rpc_core)
add_executable(pool_borrow_test test/pool_borrow_test.cpp)
target_link_libraries(pool_borrow_test rpc_core)

add_executable(reconnect_test test/reconnect_test.cpp) # 验证重连时的请求隔离。
target_link_libraries(reconnect_test rpc_core) # 调用真实的请求登记和清理逻辑。

# RPC 服务端
add_executable(server example/callee/server.cc example/user.pb.cc)
target_link_libraries(server rpc_core)

# RPC 客户端
add_executable(client example/caller/client.cc example/user.pb.cc)
target_link_libraries(client rpc_core)

# Isolated cluster experiments; leave the original benchmark unchanged.
add_executable(cluster_test_server test/cluster/server.cc example/user.pb.cc)
target_link_libraries(cluster_test_server rpc_core)
add_executable(cluster_test_client test/cluster/client.cc example/user.pb.cc)
target_link_libraries(cluster_test_client rpc_core)
