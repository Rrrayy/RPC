#include "rpc_provider.h"
#include "rpc_application.h"
#include "rpc_header.pb.h"
#include "rpc_logger.h"
#include <iostream>
#include <cstring>
#include <arpa/inet.h>
#include <cstdint>
#include <utility>

class RpcClosure : public google::protobuf::Closure{
public:
    explicit RpcClosure(std::function<void()> cb) : cb_(std::move(cb)){}
    void Run() override{
        auto callback=std::move(cb_);
		delete this;
		callback();
    }
private:
    std::function<void()> cb_;
};

void RpcProvider::NotifyService(google::protobuf::Service* service){
    if(service==nullptr){
		LOG(ERROR)<<"cannot register null service: ";
		return ;
	}
	ServiceInfo service_info;
    const google::protobuf::ServiceDescriptor *psd = service->GetDescriptor();
    std::string service_name = psd->name();
    int method_count = psd->method_count();
    std::cout << "service_name=" << service_name << std::endl;
    for(int i = 0 ; i<method_count ; ++i){
        const google::protobuf::MethodDescriptor* pmd = psd->method(i);
        std::string method_name = pmd->name();
        std::cout<< "method_name= "<<method_name<<std::endl;
        service_info.method_map.emplace(method_name,pmd); 
    }
    service_info.service = service;
    auto result=service_map.emplace(service_name , std::move(service_info));
	if(!result.second){
		LOG(ERROR)<<"duplicate service"<<service_name;
		delete service;
		return ;
	}
}

void RpcProvider::Run(){
    std::string ip = RpcApplication::GetInstance().GetConfig().Load("rpcserverip");
    int port = 0;
	try{
		port=std::stoi(RpcApplication::GetConfig().Load("rpcserverport"));
	}catch(const std::exception& error){
		LOG(ERROR)<<"Invalid rpcserverport: "<<error.what();
		return ;
	}
	if(port<=0||port>65535){
		LOG(ERROR)<<"rpcserverport out of range";
		return;
	}
	if(ip.empty()){
		LOG(ERROR)<<"missing rpcserverip";
		return;
	}
    muduo::net::InetAddress address(ip,port);
    std::shared_ptr<muduo::net::TcpServer> server = std::make_shared<muduo::net::TcpServer>(&event_loop , address , "RpcProvider");
    server->setConnectionCallback(std::bind(&RpcProvider::OnConnection,this,std::placeholders::_1));
    server->setMessageCallback(std::bind(&RpcProvider::OnMessage,this,std::placeholders::_1,std::placeholders::_2, std::placeholders::_3));
	server->setThreadNum(4); // 容量控制不阻塞这些 IO 线程。
	auto& config=RpcApplication::GetConfig(); // 配置仅在启动前加载。
	executor.Start(CapacityOption(config,"rpc_workers",100), // 固定执行槽数量。
		CapacityOption(config,"rpc_queue_limit",200,0), // 零表示不等待排队。
		CapacityOption(config,"rpc_input_bytes",64*1024*1024)); // 已接受请求的输入预算。
	output_limit=CapacityOption(config,"rpc_output_bytes",8*1024*1024); // 缓慢接收端的缓冲上限。
    ZkClient zkclient;
	if(!zkclient.Start(std::chrono::steady_clock::now()+std::chrono::seconds(10))){LOG(ERROR)<<"ZooKeeper startup deadline exceeded";executor.Stop();return;} // 注册中心未就绪时不启动服务监听。
    for(auto &sp : service_map){
        std::string service_path = "/"+sp.first;
        zkclient.Create(service_path.c_str(),nullptr,0);
        std::string ip_port = ip+":"+ std::to_string(port);
        std::string instance_path = service_path + "/" + ip_port;
        zkclient.Create(instance_path.c_str(),ip_port.c_str(),ip_port.length(),ZOO_EPHEMERAL);
    }
    std::cout<<"RpcProvider start service at ip: "<<ip<<" port: "<<port<<std::endl;
    server->start();
    event_loop.loop();
}

void RpcProvider::OnConnection(const muduo::net::TcpConnectionPtr &conn){
	if(conn->connected()){ // 回调发生在连接所属 IO 线程。
		conn->setHighWaterMarkCallback([](const muduo::net::TcpConnectionPtr& connection,std::size_t){ // 输出达到上限。
			connection->forceClose(); // 不再向慢连接累计响应。
		},output_limit);
	}
    if(!conn->connected())
        conn->shutdown();
}

void RpcProvider::OnMessage(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *buffer ,muduo::Timestamp receive_time){
    while(buffer->readableBytes()>=4){
        uint32_t total_len = 0 ;
        std::memcpy(&total_len, buffer->peek(),4);
        total_len =ntohl(total_len);
		constexpr uint32_t max_frame_length=4*1024*1024;

		if(total_len<4||total_len>max_frame_length){
			LOG(ERROR)<<"invalid rpc frame length: "<<total_len;
			conn->shutdown();
			return;
		}

		if(buffer->readableBytes()<static_cast<std::size_t>(total_len)+4){
			break;
		}
        buffer->retrieve(4);
        uint32_t header_len = 0;
        const char* data_ptr = buffer->peek();
        std::memcpy(&header_len,data_ptr,4);
        header_len = ntohl(header_len);

		if(header_len>total_len-4){
			LOG(ERROR)<<"invalid header length";
			conn->shutdown();
			return;
		}
		buffer->retrieve(4);
        std::string rpc_header_str(buffer->peek(),header_len);
        rpc::RpcHeader rpcHeader;
		if(!rpcHeader.ParseFromString(rpc_header_str)){
			LOG(ERROR)<<"header parse error ";
			conn->shutdown();
			return ;
		}
        buffer->retrieve(header_len);

        uint32_t args_size = total_len-4-header_len;

		if(rpcHeader.args_size()!=args_size){
			LOG(ERROR)<<"args size mismatch";
			conn->shutdown();
			return;
		}

        std::string args_str(buffer->peek(),args_size);
        buffer->retrieve(args_size);

        std::string service_name = rpcHeader.service_name();
        std::string method_name = rpcHeader.method_name();
		std::uint64_t request_id = rpcHeader.request_id();

        auto it =service_map.find(service_name);
        if(it==service_map.end()){
			rpc::RpcResponse rpc_response;
			rpc_response.set_error_code(1);
			rpc_response.set_error_message("SERVICE_NOT_EXIST");
			rpc_response.set_request_id(request_id);
			SendRpcEnvelope(conn,rpc_response);
            continue ;
        }

        auto mit = it->second.method_map.find(method_name);
        if(mit == it->second.method_map.end()){
			rpc::RpcResponse rpc_response;
			rpc_response.set_error_code(2);
			rpc_response.set_error_message("METHOD_NOT_EXIST");
			rpc_response.set_request_id(request_id);
			SendRpcEnvelope(conn,rpc_response);
            continue ;
        }

        google::protobuf::Service *service = it->second.service;
        const google::protobuf::MethodDescriptor *method = mit->second;

		const bool accepted=executor.TrySubmit(total_len,[this,conn,service,method,request_id,args=std::move(args_str)](std::shared_ptr<RpcExecutor::Permit> permit){ // 入队前先预留总输入与任务数量。
			auto request=std::unique_ptr<google::protobuf::Message>(service->GetRequestPrototype(method).New()); // 仅执行时展开 Protobuf。
			if(!request->ParseFromString(args)){ // 参数解析错误也必须归还许可。
				rpc::RpcResponse error; // 保留请求关联。
				error.set_request_id(request_id);error.set_error_code(3);error.set_error_message("INVALID_REQUEST"); // 明确失败。
				SendRpcEnvelope(conn,error,permit);return; // IO 处理响应后归还执行容量。
			}
			auto response=std::unique_ptr<google::protobuf::Message>(service->GetResponsePrototype(method).New()); // 创建业务响应。
			auto completed=std::make_shared<std::atomic<bool>>(false); // 区分已同步调用 done 后再抛出的异常。
			auto* request_ptr=request.get();auto* response_ptr=response.get(); // 保留业务调用入口参数。
			auto* done=new RpcClosure([this,conn,request_ptr,response_ptr,request_id,completed,permit](){ // 异步回调持有容量许可。
				completed->store(true); // 在释放用户对象前标记完成。
				SendRpcResponse(conn,response_ptr,request_ptr,request_id,permit); // IO 响应也保留预算。
			});
			request.release();response.release(); // 所有权交给完成回调。
			try{service->CallMethod(method,nullptr,request_ptr,response_ptr,done);} // 同步或异步完成遵循 Protobuf done 契约。
			catch(...){ // 抛异常代表服务放弃后续 done 调用。
				if(!completed->exchange(true)){ // 同步已完成时不能再次清理。
					delete done;delete request_ptr;delete response_ptr; // 回收尚未交付的对象与许可副本。
					rpc::RpcResponse error; // 失败响应不重试业务。
					error.set_request_id(request_id);error.set_error_code(7);error.set_error_message("BUSINESS_EXCEPTION"); // 业务异常。
					SendRpcEnvelope(conn,error,permit); // 发送路径转交许可。
				}
			}
		});
		if(!accepted){ // 准入失败保证业务尚未执行。
			rpc::RpcResponse error; // 小响应不占业务队列。
			error.set_request_id(request_id);error.set_error_code(6);error.set_error_message("SERVER_OVERLOADED"); // 明确满载。
			SendRpcEnvelope(conn,error); // IO 线程继续处理后续请求。
		}
    }
}

void RpcProvider::SendRpcEnvelope(const muduo::net::TcpConnectionPtr& conn,const rpc::RpcResponse& response,std::shared_ptr<RpcExecutor::Permit> permit){
	if(conn&&!conn->getLoop()->isInLoopThread()){ // 连接状态与缓冲只在所属 IO 线程访问。
		conn->getLoop()->queueInLoop([this,conn,response,permit](){SendRpcEnvelope(conn,response,permit);}); // 容量限制同时约束待发送 IO 回调。
		return; // 当前业务线程不读连接状态。
	}
	if(!conn||!conn->connected()){
		LOG(ERROR)<<"connection already closed";
		return;
	}
	std::string response_str;
	 if(!response.SerializeToString(&response_str)){
        LOG(ERROR)<<"serialize rpc response failed";
        return;
    }

    constexpr std::size_t max_response_length=4*1024*1024;

	if(response_str.size()>max_response_length){
		LOG(ERROR)<<"rpc response too large";

		rpc::RpcResponse error_response;
		error_response.set_error_code(5);
		error_response.set_error_message("RESPONSE_TOO_LARGE");
		error_response.set_request_id(response.request_id());

		response_str.clear();

		if(!error_response.SerializeToString(&response_str)){
			LOG(ERROR)<<"serialize oversized response error failed";
			return;
		}
}

    const std::uint32_t response_length=static_cast<std::uint32_t>(response_str.size());
    const std::uint32_t network_length=htonl(response_length);
    std::string send_buffer(sizeof(network_length)+response_str.size(),'\0');

    std::memcpy(send_buffer.data(),&network_length,sizeof(network_length));
    std::memcpy(send_buffer.data()+sizeof(network_length),response_str.data(),response_str.size());

	if(conn->outputBuffer()->readableBytes()>output_limit||send_buffer.size()>output_limit-conn->outputBuffer()->readableBytes()){ // 防止缓冲超限。
		conn->forceClose();return; // 慢连接交给客户端明确失败。
	}
	conn->send(send_buffer); // 已在所属 IO 线程。
}

void RpcProvider::SendRpcResponse(const muduo::net::TcpConnectionPtr& conn,google::protobuf::Message* response,google::protobuf::Message* request,std::uint64_t request_id,std::shared_ptr<RpcExecutor::Permit> permit){
    if(response==nullptr||request==nullptr){
		LOG(ERROR)<<"invalid response or request ";
		delete response;
		delete request;
		return ;
	}
	rpc::RpcResponse rpc_response;
	rpc_response.set_request_id(request_id);
	std::string payload;

    if(!response->SerializeToString(&payload)){
		LOG(ERROR)<<"serialize business response failed";
		rpc_response.set_error_code(4);
		rpc_response.set_error_message("RESPONSE_SERIALIZATION_FAILED");
		SendRpcEnvelope(conn,rpc_response,permit); // 错误响应经过相同容量路径。
		delete response;
		delete request;
		return;
	}

	rpc_response.set_error_code(0);
	rpc_response.set_payload(payload);

	SendRpcEnvelope(conn,rpc_response,permit); // IO 线程消费响应后释放执行槽。

	delete response;
	delete request;
}

RpcProvider::~RpcProvider(){
	executor.Stop(); // 所有业务许可释放后再销毁服务对象。
    std::cout<<"~RpcProvider()"<<std::endl;
    for(auto &sp : service_map){
        if(sp.second.service!=nullptr){
            delete sp.second.service;
            sp.second.service = nullptr;
        }
    }
    event_loop.quit();
}
