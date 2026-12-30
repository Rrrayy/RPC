#ifndef RPC_CHANNEL_H
#define RPC_CHANNEL_H

#include <cstddef>
#include <string>
#include <sys/types.h>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>
#include <unordered_map>
#include <atomic>
#include <thread>	
#include <utility>
#include <chrono>
#include <google/protobuf/service.h>
#include "rpc_deadline.h" // 整条 RPC 共用一个单调时钟截止点。

#include "service_discovery.h"

class RpcChannel:public google::protobuf::RpcChannel{
public:
	struct SyncFailoverStats{
		std::uint64_t attempted;
		std::uint64_t connected;
		std::uint64_t completed;
	};
	static SyncFailoverStats GetSyncFailoverStats();

	RpcChannel(bool connect_now=false);

	~RpcChannel()override;

	void CallMethod(
		const google::protobuf::MethodDescriptor* method,
		google::protobuf::RpcController* controller,
		const google::protobuf::Message* request,
		google::protobuf::Message* response,
		google::protobuf::Closure* done
	)override;

private:
	friend struct ReconnectTest; // 允许测试固定旧连接清理与新请求登记的先后顺序。
	friend struct DeadlineTest; // 允许测试 deadline 与响应争抢领取权。
	struct ConnectionState; // 请求只需持有连接指针，完整定义在下方。
	struct PendingRequest {
		std::uint64_t request_id;
		std::shared_ptr<ConnectionState> connection; // 保留原连接身份，重连后地址和描述符都可能复用。
		google::protobuf::RpcController* controller;
		google::protobuf::Message* response;
		google::protobuf::Closure* done;
		std::shared_ptr<RpcNodeLoad::Reservation> reservation; // 随请求最终完成归还名额。
		RpcDeadline deadline=RpcDeadline::max(); // 等待响应时仍使用原调用预算。
	};

		struct ConnectionState {
			std::string endpoint;
			std::string target_ip;
			std::uint16_t target_port;
			int file_descriptor;
			std::timed_mutex write_mutex; // 写入排队也必须服从本次调用 deadline。
			std::atomic<bool> stopped;
			std::atomic<bool> returned_to_pool;
			std::thread reader_thread;

			ConnectionState(
				std::string connection_endpoint,
				std::string connection_ip,
				std::uint16_t connection_port,
				int connection_file_descriptor
			):
				endpoint(std::move(connection_endpoint)),
				target_ip(std::move(connection_ip)),
				target_port(connection_port),
				file_descriptor(connection_file_descriptor),
				stopped(false),
				returned_to_pool(false)
			{
			}
	};

	void CallMethodSync(
		const google::protobuf::MethodDescriptor* method,
		google::protobuf::RpcController* controller,
		const google::protobuf::Message* request,
		google::protobuf::Message* response,
		google::protobuf::Closure* done,
		RpcDeadline deadline
	);
	void CallMethodAsync(
		const google::protobuf::MethodDescriptor* method,
		google::protobuf::RpcController* controller,
		const google::protobuf::Message* request,
		google::protobuf::Message* response,
		google::protobuf::Closure* done,
		RpcDeadline deadline
	);
	std::shared_ptr<ConnectionState> GetOrCreateConnection(const std::string& endpoint,RpcDeadline deadline);

	void ReaderLoop(const std::shared_ptr<ConnectionState>& connection);
	
	ssize_t send_exact(
		int file_descriptor,
		const char* buffer,
		std::size_t size,
		RpcDeadline deadline
	);

	ssize_t recv_exact(
		int file_descriptor,
		char* buffer,
		std::size_t size,
		RpcDeadline deadline
	);

	std::vector<std::shared_ptr<PendingRequest>> TakeExpiredRequests(const std::shared_ptr<ConnectionState>& connection,RpcDeadline now,bool all);
	RpcDeadline NextPendingDeadline(const std::shared_ptr<ConnectionState>& connection);

	std::mutex pending_mutex;
	std::unordered_map<std::uint64_t,std::shared_ptr<PendingRequest>> pending_requests;
	std::mutex connections_mutex;

	std::unordered_map<std::string,std::shared_ptr<ConnectionState>> connections;
	std::vector<std::shared_ptr<ConnectionState>> owned_connections;
	
	bool RegisterPendingRequest(const std::shared_ptr<PendingRequest>& pending_request);

	std::shared_ptr<PendingRequest> TakePendingRequest(std::uint64_t request_id, // 指定要完成的请求。
		const std::shared_ptr<ConnectionState>& connection); // 限制为当前连接的请求。

	void FailPendingRequests(
		const std::shared_ptr<ConnectionState>& connection, // 只清理退出的连接实例。
		const std::string& reason
	);

	void FailAllPendingRequests(const std::string& reason);

	void RemoveConnection(const std::shared_ptr<ConnectionState>& connection); // 仅移除仍由该实例占用的地址映射。

	void ReleaseConnection(
		const std::shared_ptr<ConnectionState>& connection
	);
};

#endif
