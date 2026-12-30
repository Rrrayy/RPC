#include "rpc_channel.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <exception>
#include <mutex>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>
#include <vector>
#include <atomic>
#include <poll.h> // ReaderLoop 按最近 pending deadline 等待。
#include <climits> // 限制 poll 毫秒参数。
#include <algorithm> // 选择最近请求与半帧期限。
#include "rpc_application.h"
#include "rpc_connect_pool.h"
#include "rpc_header.pb.h"
#include "rpc_logger.h"

namespace{
	std::atomic<std::uint64_t> request_id{0};
	std::atomic<std::uint64_t> fallback_attempted{0};
	std::atomic<std::uint64_t> fallback_connected{0};
	std::atomic<std::uint64_t> fallback_completed{0};

	constexpr std::uint32_t max_message_length=4*1024*1024;
}

RpcChannel::SyncFailoverStats RpcChannel::GetSyncFailoverStats(){
	return {fallback_attempted.load(std::memory_order_relaxed),
		fallback_connected.load(std::memory_order_relaxed),
		fallback_completed.load(std::memory_order_relaxed)};
}

RpcChannel::RpcChannel(bool connect_now){
	(void)connect_now;
}

RpcChannel::~RpcChannel(){
	std::vector<std::shared_ptr<ConnectionState>> connections_to_join;

	{
		std::lock_guard<std::mutex> lock(connections_mutex);

		// 停止当前连接，并唤醒阻塞在 recv 中的读取线程。
		for(auto& entry:connections){
			auto& connection=entry.second;
			connection->stopped.store(true);
			::shutdown(connection->file_descriptor,SHUT_RDWR);
		}

		connections.clear();
		connections_to_join.swap(owned_connections);
	}

	// 锁外等待，允许读取线程完成自己的退出清理。
	for(const auto& connection:connections_to_join){
		if(connection->reader_thread.joinable()){
			connection->reader_thread.join();
		}
		ReleaseConnection(connection);
	}

	FailAllPendingRequests("rpc channel closed");
}

std::vector<std::shared_ptr<RpcChannel::PendingRequest>> RpcChannel::TakeExpiredRequests(const std::shared_ptr<ConnectionState>& connection,RpcDeadline now,bool all){ // 单锁领取已经超时的请求。
	std::vector<std::shared_ptr<PendingRequest>> expired; // 锁外运行 Controller 和用户回调。
	{std::lock_guard<std::mutex> lock(pending_mutex);for(auto iter=pending_requests.begin();iter!=pending_requests.end();){if(iter->second->connection==connection&&(all||iter->second->deadline<=now)){expired.push_back(iter->second);iter=pending_requests.erase(iter);}else{++iter;}}} // 领取即决定唯一完成者。
	return expired; // 所有请求已从全局表移除。
}
RpcDeadline RpcChannel::NextPendingDeadline(const std::shared_ptr<ConnectionState>& connection){ // 取得该连接最近的期限。
	std::lock_guard<std::mutex> lock(pending_mutex); // 与注册和完成同步。
	RpcDeadline next=RpcDeadline::max(); // 无 pending 时 poll 无限等待 socket。
	for(const auto& entry:pending_requests){if(entry.second->connection==connection&&entry.second->deadline<next){next=entry.second->deadline;}} // 当前在途扫描。
	return next; // 不泄露 pending 指针。
}

bool RpcChannel::RegisterPendingRequest(const std::shared_ptr<PendingRequest>& pending_request)
{
	if(pending_request==nullptr){
		return false;
	}

	std::lock_guard<std::mutex> lock(pending_mutex);

	auto result=pending_requests.emplace(
		pending_request->request_id,
		pending_request
	);

	return result.second;
}

std::shared_ptr<RpcChannel::PendingRequest> RpcChannel::TakePendingRequest(std::uint64_t request_id, // 按编号查找。
	const std::shared_ptr<ConnectionState>& connection){ // 同时核对连接归属。
	std::lock_guard<std::mutex> lock(pending_mutex);

	auto iter=pending_requests.find(request_id);

	if(iter==pending_requests.end()||iter->second->connection!=connection){ // 其他连接不能取走该请求。
		return nullptr;
	}

	std::shared_ptr<PendingRequest> pending_request=iter->second;
	pending_requests.erase(iter);

	return pending_request;
}

void RpcChannel::FailPendingRequests(
	const std::shared_ptr<ConnectionState>& connection, // 标识正在退出的连接。
	const std::string& reason
)
{
	std::vector<std::shared_ptr<PendingRequest>> failed_requests;

	{
		std::lock_guard<std::mutex> lock(pending_mutex);

		for(auto iter=pending_requests.begin();
			iter!=pending_requests.end();){
			if(iter->second->connection==connection){ // 同地址重连产生的新对象不受影响。
				failed_requests.push_back(iter->second);
				iter=pending_requests.erase(iter);
			}
			else{
				++iter;
			}
		}
	}

	for(const std::shared_ptr<PendingRequest>& pending_request:
		failed_requests){
		pending_request->reservation.reset(); // 回调重入前归还唯一领取请求的名额。
		if(pending_request->controller!=nullptr){
			pending_request->controller->SetFailed(reason);
		}

		if(pending_request->done!=nullptr){
			pending_request->done->Run();
		}
	}
}

void RpcChannel::FailAllPendingRequests(const std::string& reason)
{
	std::vector<std::shared_ptr<PendingRequest>> failed_requests;

	{
		std::lock_guard<std::mutex> lock(pending_mutex);

		for(auto& entry:pending_requests){
			failed_requests.push_back(entry.second);
		}

		pending_requests.clear();
	}

	for(const std::shared_ptr<PendingRequest>& pending_request:
		failed_requests){
		pending_request->reservation.reset(); // 通道关闭也必须归还在途预算。
		if(pending_request->controller!=nullptr){
			pending_request->controller->SetFailed(reason);
		}

		if(pending_request->done!=nullptr){
			pending_request->done->Run();
		}
	}
}

std::shared_ptr<RpcChannel::ConnectionState> RpcChannel::GetOrCreateConnection(const std::string& endpoint,RpcDeadline deadline)
{
	{
		std::lock_guard<std::mutex> lock(connections_mutex);
		auto iter=connections.find(endpoint);

		if(iter!=connections.end()){
			if(!iter->second->stopped.load()){
				return iter->second;
			}

			connections.erase(iter);
		}
	}

	std::size_t separator_position=endpoint.rfind(':');

	if(separator_position==std::string::npos||separator_position==0||separator_position+1>=endpoint.size())
		return nullptr;

	std::string target_ip=endpoint.substr(0,separator_position);

	int port=0;

	try{
		port=std::stoi(
			endpoint.substr(separator_position+1)
		);
	}catch(const std::exception& error){
		(void)error;
		return nullptr;
	}

	if(port<=0||port>65535){
		return nullptr;
	}

	std::uint16_t target_port=
		static_cast<std::uint16_t>(port);

	int file_descriptor=
		RpcConnectPool::GetInstance().BorrowConnection(
			target_ip,
			target_port,
			deadline
		);

	if(file_descriptor==-1){
		return nullptr;
	}

	auto new_connection=std::make_shared<ConnectionState>(endpoint,target_ip,target_port,file_descriptor);
	{
		std::lock_guard<std::mutex> lock(connections_mutex);

		auto result=connections.emplace(endpoint,new_connection);

		if(!result.second){
			RpcConnectPool::GetInstance().ReturnConnection(target_ip,target_port,file_descriptor);
			return result.first->second;
		}
		owned_connections.push_back(new_connection);
	}
		try{
		new_connection->reader_thread=std::thread(&RpcChannel::ReaderLoop,this,new_connection);
	}catch(const std::exception& error){
		(void)error;

		new_connection->stopped.store(true);

		RemoveConnection(new_connection); // 启动失败也不能删除并发建立的替代连接。

		ReleaseConnection(new_connection);

		return nullptr;
	}

	return new_connection;
}

void RpcChannel::ReleaseConnection(const std::shared_ptr<ConnectionState>& connection)
{
	if(connection==nullptr){
		return;
	}

	bool expected=false;
	if(!connection->returned_to_pool.compare_exchange_strong(expected,true)){
		return;
	}

	RpcConnectPool::GetInstance().ReturnConnection(
		connection->target_ip,
		connection->target_port,
		connection->file_descriptor,
		true
	);
}

void RpcChannel::ReaderLoop(const std::shared_ptr<ConnectionState>& connection)
{
	if(connection==nullptr){
		return;
	}
	std::string frame_buffer; // 保留半包以便后续可读事件继续拼帧。
	RpcDeadline partial_frame_deadline=RpcDeadline::max(); // 未完成响应帧不允许无限期占住读取线程。
	while(!connection->stopped.load()){
		const RpcDeadline next_deadline=NextPendingDeadline(connection); // 最近请求决定 poll 超时。
		const RpcDeadline wait_deadline=std::min(next_deadline,partial_frame_deadline); // 半帧也有界。
		int wait_ms=-1; // 没有 pending 时仅等 socket。
		if(wait_deadline!=RpcDeadline::max()){const auto now=std::chrono::steady_clock::now();const auto remaining=wait_deadline<=now?0:std::chrono::ceil<std::chrono::milliseconds>(wait_deadline-now).count();wait_ms=static_cast<int>(std::min<std::int64_t>(remaining,INT_MAX));} // 不重置 deadline。
		pollfd descriptor{connection->file_descriptor,POLLIN,0}; // 读取线程只轮询自己的 fd。
		const int ready=::poll(&descriptor,1,wait_ms); // 等待响应或最近 deadline。
		if(ready<0&&errno==EINTR){continue;} // 被信号打断后重新计算。
		if(ready==0){ // 至少一个请求到期。
			if(!frame_buffer.empty()){connection->stopped.store(true);break;} // 超时发生于半帧时隔离整条连接。
			auto expired=TakeExpiredRequests(connection,std::chrono::steady_clock::now(),false); // 每条完整帧之间可独立超时。
			for(const auto& pending:expired){pending->reservation.reset();if(pending->controller!=nullptr){pending->controller->SetFailed("RPC_DEADLINE_EXCEEDED");}if(pending->done!=nullptr){pending->done->Run();}} // 请求只完成一次，连接保留给其他请求。
			continue;
		}
		if(ready<0||(descriptor.revents&(POLLERR|POLLHUP|POLLNVAL))!=0){ // 连接异常终止。
			if(!connection->stopped.load()){LOG(ERROR)<<"connection reader poll failed: "<<connection->endpoint;}
			connection->stopped.store(true);break;
		}
		char input[8192]; // 有界增量读取。
		const ssize_t received=::recv(connection->file_descriptor,input,sizeof(input),MSG_DONTWAIT); // 不得在 deadline 检查间阻塞。
		if(received==0){connection->stopped.store(true);break;} // 对端关闭。
		if(received<0&&(errno==EINTR||errno==EAGAIN||errno==EWOULDBLOCK)){continue;} // 竞争读状态后重试。
		if(received<0){connection->stopped.store(true);break;} // socket 错误。
		if(frame_buffer.empty()){partial_frame_deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(5000);} // 独立限制迟到半帧的资源占用。
		frame_buffer.append(input,static_cast<std::size_t>(received)); // 累积可能的半包或多帧。
		bool invalid_frame=false; // 只在无法恢复帧边界时断开。
		while(frame_buffer.size()>=sizeof(std::uint32_t)){ // 尽可能消费所有完整帧。
			std::uint32_t network_response_length=0;std::memcpy(&network_response_length,frame_buffer.data(),sizeof(network_response_length));const std::uint32_t response_length=ntohl(network_response_length); // 读取网络序帧长。
			if(response_length==0||response_length>max_message_length){LOG(ERROR)<<"invalid response length from "<<connection->endpoint<<": "<<response_length;invalid_frame=true;break;} // 不能安全跳过非法帧。
			const std::size_t frame_length=sizeof(network_response_length)+static_cast<std::size_t>(response_length);if(frame_buffer.size()<frame_length){break;} // 留待下次可读事件拼完整。
			rpc::RpcResponse rpc_response;if(!rpc_response.ParseFromArray(frame_buffer.data()+sizeof(network_response_length),static_cast<int>(response_length))){LOG(ERROR)<<"connection reader failed to parse response: "<<connection->endpoint;invalid_frame=true;break;} // 有完整边界但信封损坏。
			frame_buffer.erase(0,frame_length); // 完整帧消费后继续处理粘包。
			if(frame_buffer.empty()){partial_frame_deadline=RpcDeadline::max();} // 只有剩余不完整帧才保留 idle deadline。

		std::shared_ptr<PendingRequest> pending_request=
			TakePendingRequest(
				rpc_response.request_id(),connection // 只接受来自原连接的响应。
			);

		if(pending_request==nullptr){
			LOG(ERROR)
				<<"received response for unknown request id: "
				<<rpc_response.request_id();
			continue;
		}
		if(std::chrono::steady_clock::now()>=pending_request->deadline){pending_request->reservation.reset();if(pending_request->controller!=nullptr){pending_request->controller->SetFailed("RPC_DEADLINE_EXCEEDED");}if(pending_request->done!=nullptr){pending_request->done->Run();}continue;} // deadline 与完整响应竞争时仍以绝对期限为准。

		if(
			rpc_response.error_code()!=0&&
			pending_request->controller!=nullptr
		){
			pending_request->controller->SetFailed(
				rpc_response.error_message()
			);
		}else if(
			pending_request->response==nullptr||
			!pending_request->response->ParseFromString(
				rpc_response.payload()
			)
		){
			if(pending_request->controller!=nullptr){
				pending_request->controller->SetFailed(
					"parse business response failed"
				);
			}
		}

		pending_request->reservation.reset(); // 正常响应在用户回调前归还名额。
		if(pending_request->done!=nullptr){
			pending_request->done->Run();
		}
		}
		if(invalid_frame){connection->stopped.store(true);break;} // 非法长度没有可靠恢复点。
	}

	connection->stopped.store(true);
	auto remaining=TakeExpiredRequests(connection,RpcDeadline::max(),true);for(const auto& pending:remaining){const std::string reason=std::chrono::steady_clock::now()>=pending->deadline?"RPC_DEADLINE_EXCEEDED":"rpc connection closed";pending->reservation.reset();if(pending->controller!=nullptr){pending->controller->SetFailed(reason);}if(pending->done!=nullptr){pending->done->Run();}} // 断连与 deadline 仍竞争同一个领取点。

	RemoveConnection(connection); // 清理映射时再次核对实例。
	ReleaseConnection(connection);
}

void RpcChannel::RemoveConnection(const std::shared_ptr<ConnectionState>& connection){ // 两条退出路径共用身份检查。
	std::lock_guard<std::mutex> lock(connections_mutex); // 查找和删除必须在同一把锁内完成。
	auto iter=connections.find(connection->endpoint); // 地址仅用于定位当前映射。
	if(iter!=connections.end()&&iter->second==connection){ // 地址可能已经指向新连接。
		connections.erase(iter); // 只移除原实例。
	}
}

void RpcChannel::CallMethod(
	const google::protobuf::MethodDescriptor* method,
	google::protobuf::RpcController* controller,
	const google::protobuf::Message* request,
	google::protobuf::Message* response,
	google::protobuf::Closure* done)
{
	if(done!=nullptr){
		RpcDeadline deadline; // 生成这次调用唯一的绝对截止点。
		try{deadline=MakeRpcDeadline();} // 配置读取也只在入口执行一次。
		catch(const std::exception& error){if(controller!=nullptr){controller->SetFailed(error.what());}done->Run();return;} // 无效配置不能越过 protobuf 回调。
		CallMethodAsync(
			method,
			controller,
			request,
			response,
			done,
			deadline
		);

		return;
	}
	RpcDeadline deadline; // 同步与异步共享同一种预算定义。
	try{deadline=MakeRpcDeadline();} // 调用开始后所有阶段扣减此预算。
	catch(const std::exception& error){if(controller!=nullptr){controller->SetFailed(error.what());}return;} // 无效配置立即报告。

	CallMethodSync(
		method,
		controller,
		request,
		response,
		nullptr,
		deadline
	);
}
void RpcChannel::CallMethodAsync(
	const google::protobuf::MethodDescriptor* method,
	google::protobuf::RpcController* controller,
	const google::protobuf::Message* request,
	google::protobuf::Message* response,
	google::protobuf::Closure* done,
	RpcDeadline deadline)
{
	std::shared_ptr<RpcNodeLoad::Reservation> reservation; // 前置失败也要在回调前回滚。
	auto finish_failed=[
		&reservation,
		controller,
		done
	](const std::string& reason){
		reservation.reset(); // 用户回调可能重入并再次选择节点。
		if(controller!=nullptr){
			controller->SetFailed(reason);
		}

		if(done!=nullptr){
			done->Run();
		}
	};

	if(
		method==nullptr||
		request==nullptr||
		response==nullptr
	){
		finish_failed("invalid rpc argument");
		return;
	}
	if(DeadlineExpired(deadline)){finish_failed("RPC_DEADLINE_EXCEEDED");return;} // 参数检查后先处理已耗尽预算。

	const google::protobuf::ServiceDescriptor* service_descriptor=
		method->service();

	if(service_descriptor==nullptr){
		finish_failed("invalid service descriptor");
		return;
	}

	std::string service_name=service_descriptor->name();
	std::string method_name=method->name();

	if(!ServiceDiscovery::GetInstance().Init(deadline)){finish_failed("RPC_DEADLINE_EXCEEDED");return;} // ZooKeeper 会话沿用总期限。

	std::uint64_t current_request_id=
		request_id.fetch_add(
			1,
			std::memory_order_relaxed
		)+1;

	reservation=
		ServiceDiscovery::GetInstance().ReserveNode(
			service_name,
			std::to_string(current_request_id),
			"",
			deadline
		);

	if(!reservation){
		finish_failed(DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"CLIENT_CAPACITY_EXHAUSTED_OR_NO_NODE");
		return;
	}
	const auto endpoint=reservation->Endpoint(); // 选择和容量预留使用同一地址。

	std::string argument_string;

	if(!request->SerializeToString(&argument_string)){
		finish_failed("serialize request failed");
		return;
	}

	if(argument_string.size()>max_message_length){
		finish_failed("request body too large");
		return;
	}

	rpc::RpcHeader rpc_header;

	rpc_header.set_service_name(service_name);
	rpc_header.set_method_name(method_name);
	rpc_header.set_args_size(
		static_cast<std::uint32_t>(argument_string.size())
	);
	rpc_header.set_request_id(current_request_id);

	std::string header_string;

	if(!rpc_header.SerializeToString(&header_string)){
		finish_failed("serialize rpc header failed");
		return;
	}

	if(header_string.size()>max_message_length){
		finish_failed("rpc header too large");
		return;
	}

	std::size_t total_length=
		sizeof(std::uint32_t)+
		header_string.size()+
		argument_string.size();

	if(
		total_length>max_message_length||
		total_length>UINT32_MAX
	){
		finish_failed("rpc request too large");
		return;
	}

	std::uint32_t network_total_length=
		htonl(
			static_cast<std::uint32_t>(
				total_length
			)
		);

	std::uint32_t network_header_length=
		htonl(
			static_cast<std::uint32_t>(
				header_string.size()
			)
		);

	std::string send_buffer;

	send_buffer.reserve(
		sizeof(network_total_length)+
		total_length
	);

	send_buffer.append(
		reinterpret_cast<const char*>(
			&network_total_length
		),
		sizeof(network_total_length)
	);

	send_buffer.append(
		reinterpret_cast<const char*>(
			&network_header_length
		),
		sizeof(network_header_length)
	);

	send_buffer.append(header_string);
	send_buffer.append(argument_string);

	std::shared_ptr<ConnectionState> connection=
		GetOrCreateConnection(endpoint,deadline);

	if(connection==nullptr){
		finish_failed(DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"get persistent connection failed");
		return;
	}

	auto pending_request=
		std::make_shared<PendingRequest>();

	pending_request->request_id=current_request_id;
	pending_request->connection=connection; // 在登记前绑定本次发送实际使用的连接。
	pending_request->controller=controller;
	pending_request->response=response;
	pending_request->done=done;
	pending_request->reservation=std::move(reservation); // 将局部 RAII 责任转交 pending。
	pending_request->deadline=deadline; // 响应线程可独立兑现同一截止点。

	if(!RegisterPendingRequest(pending_request)){
		pending_request->reservation.reset(); // 登记失败时在回调前回滚。
		finish_failed("duplicate rpc request id");
		return;
	}
	if(DeadlineExpired(deadline)){ // 超时检查与响应完成竞争同一领取点。
		auto expired=TakePendingRequest(current_request_id,connection); // 仅成功领取者执行回调。
		if(expired!=nullptr){expired->reservation.reset();if(expired->controller!=nullptr){expired->controller->SetFailed("RPC_DEADLINE_EXCEEDED");}if(expired->done!=nullptr){expired->done->Run();}}
		return;
	}

	bool send_failed=false;
	bool send_started=false; // 只有可能发送了部分帧时才隔离连接。

	{
		std::unique_lock<std::timed_mutex> lock(connection->write_mutex,std::defer_lock); // 不在前一个慢发送后无限等待。
		if(!lock.try_lock_until(deadline)||connection->stopped.load()){send_failed=true;} // 等待写锁本身也受期限限制。
		else{send_started=true;send_failed=send_exact(
				connection->file_descriptor,
				send_buffer.data(),
				send_buffer.size(),
				deadline
			)<0; // 触碰 socket 后超时需要隔离连接。
		}
	}

	if(!send_failed){
		return;
	}

	std::shared_ptr<PendingRequest> failed_request=
		TakePendingRequest(current_request_id,connection); // 发送失败只取回本连接的请求。

	if(send_started){connection->stopped.store(true);::shutdown(connection->file_descriptor,SHUT_RDWR);} // 等写锁超时且未触碰 socket 时保留其他请求。

	if(failed_request!=nullptr){
		failed_request->reservation.reset(); // 发送失败只释放成功领取的请求。
		if(failed_request->controller!=nullptr){
			failed_request->controller->SetFailed(
				DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"send rpc request failed"
			);
		}

		if(failed_request->done!=nullptr){
			failed_request->done->Run();
		}
	}
}
ssize_t RpcChannel::send_exact(
	int file_descriptor,
	const char* buffer,
	std::size_t size,
	RpcDeadline deadline){
	return SendExactUntil(file_descriptor,buffer,size,deadline); // 所有短写共享原始绝对截止点。
}

ssize_t RpcChannel::recv_exact(
	int file_descriptor,
	char* buffer,
	std::size_t size,
	RpcDeadline deadline){
	return ReceiveExactUntil(file_descriptor,buffer,size,deadline); // 所有短读共享原始绝对截止点。
}

void RpcChannel::CallMethodSync(
	const google::protobuf::MethodDescriptor* method,
	google::protobuf::RpcController* controller,
	const google::protobuf::Message* request,
	google::protobuf::Message* response,
	google::protobuf::Closure* done,
	RpcDeadline deadline)
{
	auto set_failed=[controller](const std::string& reason){
		if(controller!=nullptr){
			controller->SetFailed(reason);
		}
	};

	if(method==nullptr||request==nullptr||response==nullptr){
		set_failed("invalid rpc argument");

		if(done!=nullptr){
			done->Run();
		}

		return;
	}
	if(DeadlineExpired(deadline)){set_failed("RPC_DEADLINE_EXCEEDED");if(done!=nullptr){done->Run();}return;} // 已耗尽时不启动后续阶段。

	const google::protobuf::ServiceDescriptor* service_descriptor=
		method->service();

	if(service_descriptor==nullptr){
		set_failed("invalid service descriptor");

		if(done!=nullptr){
			done->Run();
		}

		return;
	}

	std::string service_name=service_descriptor->name();
	std::string method_name=method->name();

	if(!ServiceDiscovery::GetInstance().Init(deadline)){set_failed("RPC_DEADLINE_EXCEEDED");if(done!=nullptr){done->Run();}return;} // 初始 ZooKeeper 等待扣减同一预算。

	std::uint64_t current_request_id =
    request_id.fetch_add(1, std::memory_order_relaxed) + 1;

	std::string route_key=std::to_string(current_request_id);

	auto reservation=
		ServiceDiscovery::GetInstance().ReserveNode(
			service_name,
			route_key,
			"",
			deadline
		);

	if(!reservation){
		set_failed(DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"CLIENT_CAPACITY_EXHAUSTED_OR_NO_NODE");

		if(done!=nullptr){
			done->Run();
		}

		return;
	}

	std::string ip_port=reservation->Endpoint(); // 从预留名额取得目标实例。
	std::string target_ip;
	std::uint16_t target_port=0;
	std::string borrow_error;
	BorrowFailure borrow_failure;
	auto borrow_endpoint=[&](const std::string& endpoint){
		const auto separator=endpoint.rfind(':');
		if(separator==std::string::npos||separator==0||separator+1>=endpoint.size()){
			borrow_error="invalid service address: "+endpoint;
			return -1;
		}
		int port=0;
		std::size_t parsed=0;
		const auto port_text=endpoint.substr(separator+1);
		try{
			port=std::stoi(port_text,&parsed);
		}catch(const std::exception&){
			borrow_error="invalid service port: "+endpoint;
			return -1;
		}
		if(parsed!=port_text.size()||port<=0||port>65535){
			borrow_error="invalid service port: "+endpoint;
			return -1;
		}
		target_ip=endpoint.substr(0,separator);
		target_port=static_cast<std::uint16_t>(port);
		const int descriptor=RpcConnectPool::GetInstance().BorrowConnection(
				target_ip,target_port,deadline,&borrow_failure);
		if(descriptor==-1){
			borrow_error=DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"borrow connection failed endpoint="+endpoint+" "+borrow_failure.describe();
		}
		return descriptor;
	};

	int client_fd=borrow_endpoint(ip_port);
	bool used_fallback=false;
	// No request bytes have been sent. Permit at most one different endpoint.
	if(client_fd==-1&&borrow_failure.can_failover()){
		reservation.reset(); // 未发送任何字节，归还首选的本地预算。
		reservation=ServiceDiscovery::GetInstance().ReserveNode(
			service_name,route_key,ip_port,deadline);
		if(reservation){
			const auto primary_error=borrow_error;
			fallback_attempted.fetch_add(1,std::memory_order_relaxed);
			client_fd=borrow_endpoint(reservation->Endpoint()); // 备用节点也必须先预留。
			if(client_fd!=-1){
				used_fallback=true;
				fallback_connected.fetch_add(1,std::memory_order_relaxed);
			}else{
				borrow_error=primary_error+"; alternative: "+borrow_error;
			}
		}
	}
	if(client_fd==-1){
		reservation.reset(); // 建连失败在返回前释放。
		set_failed(borrow_error);
		if(done!=nullptr){done->Run();}
		return;
	}

	bool is_bad=false;
	std::string argument_string;
	std::string send_buffer;

	if(!request->SerializeToString(&argument_string)){
		set_failed("serialize request failed");
		is_bad=true;
	}else if(argument_string.size()>max_message_length){
		set_failed("request body too large");
		is_bad=true;
	}else{
		rpc::RpcHeader rpc_header;

		rpc_header.set_service_name(service_name);
		rpc_header.set_method_name(method_name);
		rpc_header.set_args_size(
			static_cast<std::uint32_t>(argument_string.size())
		);
		rpc_header.set_request_id(current_request_id);
		std::string header_string;

		if(!rpc_header.SerializeToString(&header_string)){
			set_failed("serialize rpc header failed");
			is_bad=true;
		}else if(header_string.size()>max_message_length){
			set_failed("rpc header too large");
			is_bad=true;
		}else{
			std::size_t total_length=
				sizeof(std::uint32_t)+
				header_string.size()+
				argument_string.size();

			if(total_length>max_message_length||
				total_length>UINT32_MAX){
				set_failed("rpc request too large");
				is_bad=true;
			}else{
				std::uint32_t network_total_length=
					htonl(
						static_cast<std::uint32_t>(
							total_length
						)
					);

				std::uint32_t network_header_length=
					htonl(
						static_cast<std::uint32_t>(
							header_string.size()
						)
					);

				send_buffer.reserve(
					sizeof(std::uint32_t)+
					total_length
				);

				send_buffer.append(
					reinterpret_cast<const char*>(
						&network_total_length
					),
					sizeof(network_total_length)
				);

				send_buffer.append(
					reinterpret_cast<const char*>(
						&network_header_length
					),
					sizeof(network_header_length)
				);

				send_buffer.append(header_string);
				send_buffer.append(argument_string);

				if(
					send_exact(
						client_fd,
						send_buffer.data(),
						send_buffer.size(),
						deadline
					)<0
				){
					set_failed(DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"send rpc request failed");
					is_bad=true;
				}
			}
		}
	}

	if(!is_bad){
		std::uint32_t network_response_length=0;

		if(
			recv_exact(
				client_fd,
				reinterpret_cast<char*>(
					&network_response_length
				),
				sizeof(network_response_length),
				deadline
			)!=static_cast<ssize_t>(
				sizeof(network_response_length)
			)
		){
			set_failed(DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"receive response header failed");
			is_bad=true;
		}else{
			std::uint32_t response_length=
				ntohl(network_response_length);

			if(response_length>max_message_length){
				set_failed("response body too large");
				is_bad=true;
			}else{
				std::vector<char> response_buffer(response_length);
				if(
					recv_exact(
						client_fd,
						response_buffer.data(),
						response_length,
						deadline
					)!=static_cast<ssize_t>(
						response_length
					)
				){
					set_failed(DeadlineExpired(deadline)?"RPC_DEADLINE_EXCEEDED":"receive response body failed");
					is_bad=true;
				}else{
					rpc::RpcResponse rpc_response;

					if(!rpc_response.ParseFromArray(
						response_buffer.data(),
						static_cast<int>(response_length)
					)){
						set_failed("parse rpc response failed");
						is_bad=true;
					}else if(rpc_response.request_id()!=current_request_id){
						set_failed("rpc response request id mismatch");
						is_bad=true;
					}else if(rpc_response.error_code()!=0){
						set_failed(rpc_response.error_message());
						is_bad=true;
					}else if(!response->ParseFromString(
						rpc_response.payload()
					)){
						set_failed("parse business response failed");
						is_bad=true;
					}
				}
			}
		}
	}
	if(!is_bad&&DeadlineExpired(deadline)){set_failed("RPC_DEADLINE_EXCEEDED");is_bad=true;} // 解析和业务对象写入也计入端到端预算。

	RpcConnectPool::GetInstance().ReturnConnection(
		target_ip,
		target_port,
		client_fd,
		is_bad
	);
	if(used_fallback&&!is_bad){
		fallback_completed.fetch_add(1,std::memory_order_relaxed);
	}

	reservation.reset(); // 同步调用在最终完成后归还。
	if(done!=nullptr){
		done->Run();
	}
}
