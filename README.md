# RPC · C++20 RPC Framework

**简体中文** | [English](README.en.md)

面向 Linux 的 C++20 RPC 框架原型，提供 Protobuf 服务调用、TCP 连接复用、ZooKeeper 服务发现、一致性哈希路由，以及基于请求 ID 的异步响应分发。

![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus&logoColor=white)
![Linux](https://img.shields.io/badge/platform-Linux-FCC624?logo=linux&logoColor=black)
![CMake](https://img.shields.io/badge/build-CMake-064F8C?logo=cmake&logoColor=white)

[核心能力](#核心能力) · [系统架构](#系统架构) · [快速开始](#快速开始) · [验证与性能](#验证与性能) · [当前边界](#当前边界)

## 项目概览

客户端通过 Protobuf Stub 发起调用，服务发现获取实例并通过一致性哈希选择目标，连接池提供 TCP 连接；服务端解析协议后将任务提交至业务线程池，并返回携带请求 ID 的统一响应。

**项目状态：** 当前版本面向开发验证和单机/双实例实验，支持同步调用、异步回调、同连接多请求在途及协议错误处理；尚未达到生产就绪标准。已知限制见[当前边界](#当前边界)。

## 核心能力

| 能力 | 实现方式 |
| --- | --- |
| 服务调用 | Protobuf generic service / Stub，基于反射查找服务和方法 |
| 网络与分发 | muduo Reactor 网络层；当前配置为 4 个 I/O 线程、100 个业务线程 |
| 同步与异步 | `done==nullptr` 同步等待；传入 `Closure` 走异步响应分发 |
| 请求关联 | 原子递增 `uint64` 请求 ID，响应原样回传 ID；异步在途表按 ID 分发 |
| 服务发现 | ZooKeeper 临时实例节点、子节点监听和本地路由缓存 |
| 路由 | 带虚拟节点的一致性哈希，当前使用请求 ID 字符串作为路由键 |
| 连接管理 | 按端点复用 TCP 连接，支持预热；空闲连接使用 MPMC 队列，桶管理仍使用互斥锁 |
| 帧处理 | 长度前缀协议，处理粘包和半包；单请求错误回复后继续处理后续缓冲帧 |
| 异常反馈 | 统一响应信封、请求 ID 保留、坏连接清理及受影响异步请求失败回调 |
| 备用节点 | 同步路径在发送前遇到特定建连故障时，最多尝试一个备用实例；不重放已发送请求 |
| 工具链 | CMake 静态库及示例程序，提供本地 Docker Compose 演示配置 |

## 系统架构

```mermaid
flowchart TD
	stub[Client / Protobuf Stub] --> channel[RpcChannel]
	channel --> discovery[ServiceDiscovery / ConsistentHash]
	discovery <--> zk[ZooKeeper]
	channel --> pool[RpcConnectPool]
	pool --> tcp[TCP connection]
	tcp --> provider[RpcProvider / muduo I/O]
	provider --> workers[Business thread pool]
	workers --> service[Protobuf service implementation]
	service --> envelope[RpcResponse + request_id]
	envelope --> sync[Sync caller: receive and validate ID]
	envelope --> reader[Async connection ReaderLoop]
	reader --> pending[pending_requests: request_id to call context]
	pending --> callback[Controller / Response / Closure]
	provider -. Register instance .-> zk
```

同步路径从池中借用连接，发送请求并等待对应响应后归还连接。异步路径在每个 Channel 内按端点持有连接，每条连接使用独立读取线程；发送端通过写锁避免请求帧交叉，读取端按 `request_id` 查找在途请求并完成回调。

异步 API 不等待业务响应，但服务发现、建连和发送仍可能阻塞。正常响应回调在连接读取线程执行；调用前置检查或发送失败时，回调也可能在调用线程执行。

## 协议与错误模型

```text
Request:  total_len [4B] | header_len [4B] | RpcHeader | business args
Response: response_len [4B] | RpcResponse
```

长度前缀采用网络字节序。`total_len` 包含 `header_len` 字段、请求头与参数，不包含自身的 4 字节；`response_len` 为序列化响应信封的字节数。

| Protobuf 消息 | 字段 |
| --- | --- |
| `RpcHeader` | `service_name=1`、`method_name=2`、`args_size=3`、`request_id=4` |
| `RpcResponse` | `error_code=1`、`error_message=2`、`payload=3`、`request_id=4` |

服务端请求 `total_len` 上限及响应信封上限均为 **4 MiB**。超大响应被替换为保留原请求 ID 的错误信封，业务 payload 不返回。

| 框架错误码 | 含义 |
| ---: | --- |
| `0` | 框架调用成功；业务结果仍需检查 payload |
| `1` | `SERVICE_NOT_EXIST` |
| `2` | `METHOD_NOT_EXIST` |
| `3` | `INVALID_REQUEST` |
| `4` | `RESPONSE_SERIALIZATION_FAILED` |
| `5` | `RESPONSE_TOO_LARGE` |

未知服务、未知方法或参数解析失败只影响当前请求：服务端发送错误响应后继续拆包。非法帧长度、非法请求头等协议错误触发连接关闭。客户端本地发现、连接和收发错误通过 `RpcController::Failed()` / `ErrorText()` 反馈，不一定对应上表的远端错误码。

## 快速开始

### 环境与依赖

运行目标为 Linux，建议 Ubuntu 24.04。需要支持 C++20 的编译器、CMake 3.12 或更新版本、Protobuf 编译器及开发库、Boost、glog、ZooKeeper C 多线程客户端库，以及已安装的 muduo 头文件和库。

Ubuntu 依赖安装：

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake libboost-dev libprotobuf-dev protobuf-compiler libgoogle-glog-dev libzookeeper-mt-dev
```

仓库包含 `third_party/muduo`，但顶层 CMake 不会自动构建或安装它。尚未安装 muduo 时，可参照 Dockerfile 的安装布局执行：

```bash
cmake -S third_party/muduo -B build/muduo -DMUDUO_BUILD_EXAMPLES=OFF -DCMAKE_BUILD_TYPE=Release
cmake --build build/muduo -j"$(nproc)"
sudo cp -a third_party/muduo/muduo /usr/local/include/
sudo cp build/muduo/lib/libmuduo_base.a build/muduo/lib/libmuduo_net.a /usr/local/lib/
sudo ldconfig
```

ZooKeeper 服务端需另行启动；安装 C 客户端开发库不会启动 ZooKeeper 服务。

### 构建与运行

在仓库根目录执行：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
```

当前 CMake 将 Release 编译参数显式设为 `-O2`，未保留默认的 `-DNDEBUG`。调试时建议使用独立目录：`cmake -S . -B build-debug -DCMAKE_BUILD_TYPE=Debug`，避免混用构建产物。

检查 `test.conf`，确认服务地址可被客户端访问，ZooKeeper 已就绪：

```ini
rpcserverip=127.0.0.1
rpcserverport=8000
zookeeperip=127.0.0.1
zookeeperport=2181
```

`rpcserverip` 同时用于服务监听/注册，以及示例客户端连接预热。跨机器运行时应设置为客户端可达的服务端 IPv4 地址。

先启动服务端：

```bash
./build/server -i ./test.conf
```

另一个终端启动客户端：

```bash
./build/client -i ./test.conf
```

客户端依次执行单次异步调用、100 条异步请求批次，以及 100 个线程各 1,000 次同步调用的压测。示例服务执行约 5ms 的模拟业务等待。

### 协议代码生成

仓库已包含生成的 C++ 文件。修改协议后使用与本地 Protobuf 开发库兼容的 `protoc` 重新生成：

```bash
protoc -I src --cpp_out=src src/rpc_header.proto
protoc -I example --cpp_out=example example/user.proto
```

示例服务协议依赖 `option cc_generic_services=true`。当前 CMake 不自动执行协议代码生成。

### Docker Compose

```bash
docker compose build
docker compose up -d zookeeper
# 等待 ZooKeeper 就绪，再启动服务端。
docker compose up -d rpc-server
docker compose logs rpc-server
# 确认服务已注册并监听后运行客户端。
docker compose run --rm rpc-client
docker compose down
```

Compose 使用 `test.docker.conf` 和固定子网 `172.30.0.0/24`。如与本机网络冲突，需要同步调整 Compose 地址和配置文件。`depends_on` 仅声明启动顺序，当前未配置就绪健康检查；本节为本地演示流程，本轮未重新执行容器验证。

## 验证与性能

### 自动化与集成测试

以下目标由 CMake 构建。容量、deadline、重连、Controller、哈希备用节点和连接池测试已注册到 CTest，可运行 `ctest --test-dir build --output-on-failure`。

```bash
cmake --build build --target controller_test config_test hash_alternative_test pool_borrow_test reconnect_test deadline_test cluster_test_server cluster_test_client -j"$(nproc)"
./build/controller_test
./build/hash_alternative_test
./build/pool_borrow_test
./build/reconnect_test
./build/config_test -i ./test.conf
```

| 测试目标 | 验证范围 |
| --- | --- |
| `controller_test` | 控制器状态和重置 |
| `hash_alternative_test` | 一致性哈希备用节点选择边界 |
| `pool_borrow_test` | 连接池借用失败后的状态恢复 |
| `reconnect_test` | 同地址重连请求隔离，以及响应、断连、发送失败并发竞争时回调恰好执行一次 |
| `deadline_test` | deadline 与响应竞争，以及半长度字段和半响应体期限处理 |
| `capacity_test` | 数量与字节准入、异步许可、并发预留、权重候选和撤压恢复 |
| `capacity_rpc_test` / `capacity_integration.py` | 真实 TCP 与公开 Stub、ZooKeeper、多客户端满载、热点分流和恢复 |
| `cluster_test_server` / `cluster_test_client` | 双实例请求分布、节点下线及恢复期间的路由行为 |
| `config_test` | 配置文件读取结果 |

双节点测试需要 ZooKeeper 和两个独立服务实例，且通过同步调用验证；准备步骤、操作流程和判定条件见[双节点集成测试指南](test/cluster/README.md)。这些集成测试尚未作为 CI 自动化结果报告。

以下为开发过程中手动执行的回归结果，并非 CI 自动测试报告：

| 场景 | 观察结果 |
| --- | --- |
| 2026-10-14 异步批次 | 100 条完成、0 条失败，`finished=1` |
| 2026-10-14 同步压测 | 100,000 次调用，100,000 次成功、0 次失败 |
| 混合请求连续发送 | 同连接发送未知服务、未知方法、非法参数和正常请求，四条响应均带回正确 ID |
| 超大响应故障注入 | 临时降低大小上限，观察到 `RESPONSE_TOO_LARGE`；恢复上限后正常调用通过 |
| 服务端断连 | 观察到客户端读取失败及服务发现节点变更，用于检查连接异常处理 |

一组手动同步基准结果：**6.6123 秒 / 100,000 次，约 15,123 QPS**。条件为 Ubuntu VMware 虚拟机、单服务实例、100 个客户端线程、连接预热及约 5ms 模拟业务等待；使用 Debug 构建，完整硬件和系统负载元数据未单独保存。该数据仅作开发观测，不是可复现的性能承诺。

2026-10-18 同环境后续观测：单实例 Release（实际 `-O2`）五轮平均约 **16,619 QPS**；双实例的一次示例客户端运行达到 **17,307.5 QPS**，100,000 次成功、0 次失败。双实例数据是客户端合计吞吐，不代表单节点能力或线性扩容，也不替代专用分布与故障测试结果。

QPS 来自同步压测，不代表异步吞吐量，也不构成跨环境性能保证。此前约 6.7K QPS 与当前约 15K QPS 的差异尚未通过受控对照定位原因。单次批量 socket 写入也不保证服务端一次读取全部请求，混合请求验证仍需补充确定性缓冲区测试。

## 目录结构

```text
.
├── src/
│   ├── include/              # Channel、Provider、控制器、连接池等接口
│   ├── rpc_channel.cc        # 同步/异步调用、响应匹配与连接读取
│   ├── rpc_provider.cc       # 服务注册、拆包、业务分发与响应发送
│   ├── service_discovery.cc  # ZooKeeper 发现与路由缓存
│   ├── consistent_hash.cc    # 一致性哈希
│   ├── rpc_connect_pool.cc   # 连接借用、归还与预热
│   └── rpc_header.proto      # 框架请求头与响应信封
├── example/                  # 登录服务、客户端与配置检查
├── test/                     # 单元式检查及集成测试
│   └── cluster/              # 双节点分布与下线/恢复实验
├── third_party/muduo/        # muduo 源码
├── CMakeLists.txt
├── Dockerfile
├── docker-compose.yml
├── test.conf
├── test.docker.conf
├── README.md
└── README.en.md
```

## 当前边界

### 容量控制

配置在进程启动前加载，以下参数均可省略以使用默认值。

| 配置 | 默认值 | 含义 |
|---|---:|---|
| `rpc_call_timeout_ms` | 5000 | 每次同步或异步 RPC 的总 deadline，范围 1～3600000 ms |
| `rpc_workers` | 100 | 执行槽和业务线程数，范围 1～4096 |
| `rpc_queue_limit` | 200 | 等待数量，0 表示无等待队列 |
| `rpc_input_bytes` | 67108864 | 已接受任务的输入线格式总字节 |
| `rpc_output_bytes` | 8388608 | 每连接发送缓冲上限 |
| `rpc_client_node_limit` | 1024 | 客户端进程对每个真实端点的在途上限 |
| `rpc_client_soft_percent` | 80 | 首选节点开始分流的本地阈值百分比，范围 1～100 |
| `rpc_node_limit.127.0.0.1:8000` | 通用上限 | 特定端点的本地在途上限 |
| `rpc_node_weight.127.0.0.1:8000` | 1 | 特定端点的相对处理权重 |

首选仍由一致性哈希确定。首选达到软阈值后，随机抽取至多两个其他真实节点，以“本地在途数 ÷ 权重”比较并原子预留。候选不可用时，可使用首选剩余的硬容量。每次选择最多涉及三个不同实例。软亲和允许热点分流，适用于可以跨实例执行的请求。候选集合过滤需遍历本地快照，未声称选择总开销为常数。

名额在进程内跨 Channel、跨服务共享同一个端点计数。服务端在数量或输入字节预算不足时，于业务执行前返回错误码 `6 SERVER_OVERLOADED`，原请求 ID 保留。业务抛异常返回 `7 BUSINESS_EXCEPTION`。客户端本地无候选或容量不足返回 `CLIENT_CAPACITY_EXHAUSTED_OR_NO_NODE`。过载响应按普通业务错误传给 Controller，不自动重放。

服务端执行槽保留至异步 `done` 和响应 IO 回投完成，队列满时不等待空位。输入预算针对线格式字节，业务自行创建的大对象还需业务约束。发送缓冲超限时关闭连接。节点权重为静态配置，客户端计数覆盖本进程压力，多客户端总准入由服务端独立约束。

deadline 从客户端 `CallMethod` 入口开始，服务发现会话及 cache miss 查询、连接池等待、TCP 建连、写锁排队、发送、同步响应等待和异步 pending 共用同一单调时钟截止点。异步期限到达时从 pending 表领取请求，回调只执行一次。迟到的完整响应被丢弃，读取线程继续处理后续帧。若期限到达时响应帧只收到一部分，客户端关闭该连接并失败同连接其他请求，因为后续帧边界无法安全恢复。连接半帧另有 5 秒组帧上限。deadline 不撤销已经到达服务端的业务，也不自动重试。

业务必须遵循 Protobuf 回调契约，正常异步工作最终调用一次 `done`，抛异常时放弃后续回调。关闭执行器会排空已接受任务，业务永久不完成时仍可能阻止关闭。远端取消、全局实时负载反馈和服务器连接数量上限仍待实现。

在本机 ZooKeeper 已就绪且 `/UserServiceRpc` 没有其他活动实例的 Linux 环境可执行真实协议验收。integration harness 只读检查并等待上轮测试的临时节点消失，不删除注册中心节点。它还覆盖同步超时、异步超时、迟到帧丢弃和连接复用。

```bash
cmake --build build --target capacity_test capacity_rpc_test reconnect_test -j"$(nproc)"
ctest --test-dir build --output-on-failure
python3 test/capacity_integration.py --build build
```

验收覆盖异步方法提前返回后仍占执行槽、跨客户端总量限制、输入字节拒绝、异常恢复、输出超限关闭、公开同步和异步名额复用、deadline 竞争、迟到帧处理，以及两个真实节点的相同 key 分流。测试服务使用独立进程和临时配置。当前 Debian 12、GCC 12.2、Protobuf 3.21.12 环境下，Debug 与 Release 全量构建、6 项 CTest 和真实 RPC 集成均通过。deadline、capacity、reconnect 三项竞争测试各重复 30 次通过。性能数据需在固定环境另行对照，现有历史 QPS 不代表本轮策略的性能。

- **调用控制**：同步与异步 RPC 设有进程配置的总 deadline。它结束客户端等待，不会取消服务端已经开始的业务，也不触发已发送请求重试。远端取消、幂等保障未实现。同步路径仅对发送前的特定建连故障尝试一次备用节点；异步路径不支持该重选。
- **并发与生命周期**：每条异步连接使用一个读取线程；回调应简短且不抛出异常，避免阻塞读取。响应对象和控制器必须存活至回调完成；不支持回调中销毁自身 Channel，或析构与新调用并发进行。
- **资源回收**：断连状态保留到 Channel 析构并 `join`；频繁重连的长期资源增长仍需完善。连接代际隔离和故障竞争路径需要进一步验证。
- **服务治理与安全**：当前连接路径使用 IPv4；TLS、鉴权、限流、背压、健康检查和完整的会话过期恢复尚未完善。
- **工程验证**：待补充确定性协议回归、Sanitizer、CI、可复现 Release 基准及延迟分位数。

## 贡献与许可

建议通过独立分支提交 Pull Request，说明问题、行为变化、正常及失败路径验证。涉及协议修改时，应同时更新 `.proto`、生成文件和中英文说明。

仓库当前没有项目根级 `LICENSE` 文件，尚未声明项目自身的开源许可。第三方组件遵循各自许可。
