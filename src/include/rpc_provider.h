#ifndef _RpcProvider_H
#define _RpcProvider_H
#include "google/protobuf/service.h"
#include "zookeeperutil.h"
#include <muduo/net/TcpServer.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpConnection.h>
#include "rpc_capacity.h" // 有界非阻塞业务准入。
#include <google/protobuf/descriptor.h>
#include <functional>
#include <string>
#include <unordered_map>
#include <cstdint> 

namespace rpc{
	class RpcResponse;
}
class RpcProvider{
public:
    void NotifyService(google::protobuf::Service* service);
    ~RpcProvider();
    void Run();
	RpcExecutor::Stats CapacityStats()const{return executor.Snapshot();} // 暴露一致的在途、队列、字节和拒绝统计。
private:
    muduo::net::EventLoop event_loop;
	RpcExecutor executor; // 异步 done 返回前持续占用执行名额。
	std::size_t output_limit=8*1024*1024; // 单连接响应缓冲限制。
    struct ServiceInfo{
        google::protobuf::Service* service;
        std::unordered_map<std::string, const google::protobuf::MethodDescriptor*> method_map;
    };
    std::unordered_map<std::string, ServiceInfo>service_map;
    void OnConnection(const muduo::net::TcpConnectionPtr& conn);
    void OnMessage(const muduo::net::TcpConnectionPtr& conn , muduo::net::Buffer* buffer, muduo::Timestamp receive_time);
	void SendRpcEnvelope(const muduo::net::TcpConnectionPtr& conn,const rpc::RpcResponse& response,std::shared_ptr<RpcExecutor::Permit> permit={}); // 回投 IO 前保留容量。
	void SendRpcResponse(const muduo::net::TcpConnectionPtr& conn,google::protobuf::Message* response,google::protobuf::Message* request,std::uint64_t request_id,std::shared_ptr<RpcExecutor::Permit> permit); // 转交响应阶段预算。

};
#endif

// RpcProvider
// ├── event_loop       主事件循环
// ├── executor         有界业务执行器与异步容量许可
// ├── service_map      服务名 → ServiceInfo
// │   ├── service      业务服务对象
// │   └── method_map   方法名 → MethodDescriptor
// ├── OnConnection     连接回调
// ├── OnMessage        消息回调
// └── SendRpcResponse  响应发送
