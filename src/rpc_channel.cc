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

std::shared_ptr<RpcChannel::ConnectionState> RpcChannel::GetOrCreateConnection(const std::string& endpoint)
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
			target_port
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

	while(!connection->stopped.load()){
		std::uint32_t network_response_length=0;

		ssize_t length_result=recv_exact(
			connection->file_descriptor,
			reinterpret_cast<char*>(
				&network_response_length
			),
			sizeof(network_response_length)
		);

		if(length_result!=static_cast<ssize_t>(
			sizeof(network_response_length)
		)){
			if(connection->stopped.load()){
				break;
			}

			LOG(ERROR)
				<<"connection reader failed to receive response length: "
				<<connection->endpoint
				<<" received_bytes="
				<<length_result;

			connection->stopped.store(true);
			break;
		}

		std::uint32_t response_length=
			ntohl(network_response_length);

		if(
			response_length==0||
			response_length>max_message_length
		){
			LOG(ERROR)
				<<"invalid response length from "
				<<connection->endpoint
				<<": "
				<<response_length;
			break;
		}

		std::string response_buffer(
			response_length,
			'\0'
		);

		ssize_t body_result=recv_exact(
			connection->file_descriptor,
			response_buffer.data(),
			response_buffer.size()
		);

		if(body_result!=static_cast<ssize_t>(
			response_buffer.size()
		)){
			LOG(ERROR)
				<<"connection reader failed to receive response body: "
				<<connection->endpoint;
			break;
		}

		rpc::RpcResponse rpc_response;

		if(!rpc_response.ParseFromString(response_buffer)){
			LOG(ERROR)
				<<"connection reader failed to parse response: "
				<<connection->endpoint;
			break;
		}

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

	connection->stopped.store(true);

	FailPendingRequests(
		connection, // 按实例清理，允许同地址的新连接继续工作。
		"rpc connection closed"
	);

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
		CallMethodAsync(
			method,
			controller,
			request,
			response,
			done
		);

		return;
	}

	CallMethodSync(
		method,
		controller,
		request,
		response,
		nullptr
	);
}
void RpcChannel::CallMethodAsync(
	const google::protobuf::MethodDescriptor* method,
	google::protobuf::RpcController* controller,
	const google::protobuf::Message* request,
	google::protobuf::Message* response,
	google::protobuf::Closure* done)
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

	const google::protobuf::ServiceDescriptor* service_descriptor=
		method->service();

	if(service_descriptor==nullptr){
		finish_failed("invalid service descriptor");
		return;
	}

	std::string service_name=service_descriptor->name();
	std::string method_name=method->name();

	ServiceDiscovery::GetInstance().Init();

	std::uint64_t current_request_id=
		request_id.fetch_add(
			1,
			std::memory_order_relaxed
		)+1;

	reservation=
		ServiceDiscovery::GetInstance().ReserveNode(
			service_name,
			std::to_string(current_request_id)
		);

	if(!reservation){
		finish_failed("CLIENT_CAPACITY_EXHAUSTED_OR_NO_NODE");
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
		GetOrCreateConnection(endpoint);

	if(connection==nullptr){
		finish_failed("get persistent connection failed");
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

	if(!RegisterPendingRequest(pending_request)){
		pending_request->reservation.reset(); // 登记失败时在回调前回滚。
		finish_failed("duplicate rpc request id");
		return;
	}

	bool send_failed=false;

	{
		std::lock_guard<std::mutex> lock(
			connection->write_mutex
		);

		if(
			connection->stopped.load()||
			send_exact(
				connection->file_descriptor,
				send_buffer.data(),
				send_buffer.size()
			)<0
		){
			send_failed=true;
		}
	}

	if(!send_failed){
		return;
	}

	std::shared_ptr<PendingRequest> failed_request=
		TakePendingRequest(current_request_id,connection); // 发送失败只取回本连接的请求。

	connection->stopped.store(true);

	::shutdown(
		connection->file_descriptor,
		SHUT_RDWR
	);

	if(failed_request!=nullptr){
		failed_request->reservation.reset(); // 发送失败只释放成功领取的请求。
		if(failed_request->controller!=nullptr){
			failed_request->controller->SetFailed(
				"send rpc request failed"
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
	std::size_t size)
{
	std::size_t total_sent=0;

	while(total_sent<size){
		ssize_t sent=::send(
			file_descriptor,
			buffer+total_sent,
			size-total_sent,
			MSG_NOSIGNAL
		);

		if(sent<0){
			if(errno==EINTR){
				continue;
			}

			return -1;
		}

		if(sent==0){
			return -1;
		}

		total_sent+=static_cast<std::size_t>(sent);
	}

	return static_cast<ssize_t>(total_sent);
}

ssize_t RpcChannel::recv_exact(
	int file_descriptor,
	char* buffer,
	std::size_t size)
{
	std::size_t total_read=0;

	while(total_read<size){
		ssize_t received=::recv(
			file_descriptor,
			buffer+total_read,
			size-total_read,
			0
		);

		if(received==0){
			return 0;
		}

		if(received<0){
			if(errno==EINTR){
				continue;
			}

			return -1;
		}

		total_read+=static_cast<std::size_t>(received);
	}

	return static_cast<ssize_t>(total_read);
}

void RpcChannel::CallMethodSync(
	const google::protobuf::MethodDescriptor* method,
	google::protobuf::RpcController* controller,
	const google::protobuf::Message* request,
	google::protobuf::Message* response,
	google::protobuf::Closure* done)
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

	ServiceDiscovery::GetInstance().Init();

	std::uint64_t current_request_id =
    request_id.fetch_add(1, std::memory_order_relaxed) + 1;

	std::string route_key=std::to_string(current_request_id);

	auto reservation=
		ServiceDiscovery::GetInstance().ReserveNode(
			service_name,
			route_key
		);

	if(!reservation){
		set_failed("CLIENT_CAPACITY_EXHAUSTED_OR_NO_NODE");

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
			target_ip,target_port,&borrow_failure);
		if(descriptor==-1){
			borrow_error="borrow connection failed endpoint="+endpoint+" "+borrow_failure.describe();
		}
		return descriptor;
	};

	int client_fd=borrow_endpoint(ip_port);
	bool used_fallback=false;
	// No request bytes have been sent. Permit at most one different endpoint.
	if(client_fd==-1&&borrow_failure.can_failover()){
		reservation.reset(); // 未发送任何字节，归还首选的本地预算。
		reservation=ServiceDiscovery::GetInstance().ReserveNode(
			service_name,route_key,ip_port);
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
						send_buffer.size()
					)<0
				){
					set_failed("send rpc request failed");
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
				sizeof(network_response_length)
			)!=static_cast<ssize_t>(
				sizeof(network_response_length)
			)
		){
			set_failed("receive response header failed");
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
						response_length
					)!=static_cast<ssize_t>(
						response_length
					)
				){
					set_failed("receive response body failed");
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
