#include "../example/user.pb.h" // 通过已有 Protobuf Stub 验证公开 RPC 路径。
#include "rpc_application.h" // 使用普通配置入口。
#include "rpc_provider.h" // 启动真实服务端。
#include "rpc_channel.h" // 同步与异步请求共用路由。
#include "rpc_controller.h" // 检查远端错误。
#include <chrono> // 限制测试业务等待。
#include <condition_variable> // 等待客户端异步完成。
#include <filesystem> // 测试进程通过文件释放阻塞业务。
#include <fstream> // 创建释放门文件。
#include <iostream> // 输出验收结果。
#include <mutex> // 同步回调结果。
#include <stdexcept> // 注入业务异常。
#include <thread> // 模拟业务等待。
#include <vector> // 保持异步参数存活。

class CapacityService final:public fixbug::UserServiceRpc{ // 仅测试使用的受控业务。
	std::string endpoint; // 正常结果包含真实节点身份。
	std::string gate; // 文件出现后释放测试业务。
public:
	CapacityService(std::string address,std::string gate_path):endpoint(std::move(address)),gate(std::move(gate_path)){} // 配置受控输入。
	void login(google::protobuf::RpcController*,const fixbug::LoginRequst* request,fixbug::LoginResponse* response,google::protobuf::Closure* done)override{ // 走真实 Provider 分发。
		if(request->username()=="slow"){std::this_thread::sleep_for(std::chrono::milliseconds(600));response->set_errcode(0);response->set_msg(endpoint);done->Run();return;} // 同步业务超时后才返回。
		if(request->username()=="late"){ // 异步响应晚于客户端期限。
			std::thread([response,done,address=endpoint](){std::this_thread::sleep_for(std::chrono::milliseconds(500));response->set_errcode(0);response->set_msg(address);done->Run();}).detach(); // 在同一连接后续请求之后返回。
			return; // 保持异步业务契约。
		}
		if(request->username()=="async"){ // 方法返回后仍持有执行授权。
			std::thread([response,done,path=gate,address=endpoint](){ // 模拟异步业务拥有 done。
				const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10); // 测试必须有界。
				while(!std::filesystem::exists(path)&&std::chrono::steady_clock::now()<deadline){ // 等待外部释放。
					std::this_thread::sleep_for(std::chrono::milliseconds(2)); // 受控业务停顿。
				}
				response->set_errcode(0);response->set_msg(address); // 异步结果就绪。
				done->Run(); // 调用完成后释放对象和容量。
			}).detach(); // 仅测试模拟，驱动等待所有结果后结束服务。
			return; // 执行槽不能因此提前归还。
		}
		if(request->username()=="throw"){throw std::runtime_error("injected business failure");} // 验证异常恢复。
		if(request->username()=="hold"){ // 阻塞已接收的任务，方便固定满载窗口。
			std::cout<<"business entered"<<std::endl; // 测试驱动等待此观察点。
			const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10); // 测试不永久卡死。
			while(!std::filesystem::exists(gate)&&std::chrono::steady_clock::now()<deadline){ // 等待外部释放。
				std::this_thread::sleep_for(std::chrono::milliseconds(2)); // 只用于测试业务停顿。
			}
		}
		response->set_errcode(0); // 业务正常完成。
		response->set_msg(request->username()=="large"?std::string(65536,'x'):endpoint); // 测试响应缓冲限制。
		done->Run(); // 归还执行预算。
	}
};

struct Completion final:google::protobuf::Closure{ // 保持对象直到回调结束。
	std::mutex mutex; // 保护结果与完成状态。
	std::condition_variable changed; // 通知等待线程。
	bool done=false; // 是否已完成一次回调。
	int calls=0; // 验证不会重复执行。
	void Run()override{ // 回调可能位于调用线程或读取线程。
		std::lock_guard<std::mutex> lock(mutex); // 与等待同步。
		++calls;done=true;changed.notify_all(); // 一次完成通知。
	}
	bool Wait(){ // 有界等待公开 RPC。
		std::unique_lock<std::mutex> lock(mutex); // 保护谓词。
		return changed.wait_for(lock,std::chrono::seconds(5),[&](){return done;})&&calls==1; // 防止回调丢失或重复。
	}
	int Calls(){std::lock_guard<std::mutex> lock(mutex);return calls;} // 线程安全读取回调次数。
};

int main(int argc,char** argv){ // 模式通过配置区分。
	RpcApplication::Init(argc,argv); // 解析与普通程序相同的配置。
	auto& config=RpcApplication::GetConfig(); // 后续只读。
	if(config.Load("capacity_test_mode")=="server"){ // 启动真实注册发现服务。
		RpcProvider provider; // 按正常入口初始化容量。
		provider.NotifyService(new CapacityService(config.Load("rpcserverip")+":"+config.Load("rpcserverport"),config.Load("capacity_gate"))); // 注册测试业务。
		provider.Run();return 0; // 由外部驱动结束测试服务。
	}
	try{ // 客户端通过实际 Channel 和 Stub 调用。
		if(config.Load("capacity_test_mode")=="deadline-client"){ // 验证真实同步超时和迟到异步帧。
			RpcChannel deadline_channel;fixbug::UserServiceRpc_Stub deadline_stub(&deadline_channel); // 同连接允许多请求在途。
			RpcController sync_status;fixbug::LoginRequst slow_request;fixbug::LoginResponse slow_response;slow_request.set_username("slow"); // 业务会运行超过期限。
			const auto started=std::chrono::steady_clock::now();deadline_stub.login(&sync_status,&slow_request,&slow_response,nullptr);const auto elapsed=std::chrono::steady_clock::now()-started; // 测量端到端阻塞。
			if(!sync_status.Failed()||sync_status.ErrorText()!="RPC_DEADLINE_EXCEEDED"||elapsed>std::chrono::milliseconds(500)){throw std::runtime_error("synchronous call exceeded deadline");} // 不应等业务的 600ms。
			std::this_thread::sleep_for(std::chrono::milliseconds(400)); // 等超时请求的服务端业务自然结束。
			RpcController late_status;fixbug::LoginRequst late_request,normal_request;fixbug::LoginResponse late_response,normal_response;Completion late_done;late_request.set_username("late");normal_request.set_username("normal"); // 第一条 async 响应延迟返回。
			deadline_stub.login(&late_status,&late_request,&late_response,&late_done); // 在同一连接登记带 deadline 的请求。
			if(!late_done.Wait()||late_status.ErrorText()!="RPC_DEADLINE_EXCEEDED"){throw std::runtime_error("asynchronous deadline callback missing");} // 期限路径必须一次完成。
			std::this_thread::sleep_for(std::chrono::milliseconds(400)); // 等待完整迟到帧抵达并被丢弃。
			if(late_done.Calls()!=1){throw std::runtime_error("late response repeated the timeout callback");} // 迟到帧不能重复完成。
			Completion recovered_done;RpcController recovered_status;deadline_stub.login(&recovered_status,&normal_request,&normal_response,&recovered_done); // 同连接处理迟到帧后的新请求。
			if(!recovered_done.Wait()||recovered_status.Failed()){throw std::runtime_error("connection did not recover after late response: "+recovered_status.ErrorText());} // 验证继续读帧。
			std::cout<<"sync deadline, async deadline, late frame discard and connection reuse passed\n";return 0; // 公开通路验收通过。
		}
		if(config.Load("capacity_test_mode")=="routing"){ // 使用真实发现快照验证同一个哈希 key 的分流。
			ServiceDiscovery::GetInstance().Init(); // 与普通 RPC 相同的初始化。
			auto& discovery=ServiceDiscovery::GetInstance(); // 进程共享节点名额。
			auto first=discovery.ReserveNode("UserServiceRpc","hot-key"); // 首选预留。
			auto second=discovery.ReserveNode("UserServiceRpc","hot-key"); // 同 key 首选满载后必须分流。
			if(!first||!second||first->Endpoint()==second->Endpoint()){throw std::runtime_error("hot key did not spill");} // 比较真实地址。
			if(discovery.ReserveNode("UserServiceRpc","hot-key")){throw std::runtime_error("full cluster admitted request");} // 两节点都只允许一条。
			const auto endpoint=first->Endpoint(); // 保留一个仍在执行的名额。
			discovery.GetTargetNode("UserServiceRpc","another-key"); // 再查发现不重置在途计数。
			first.reset();second.reset(); // 完成后释放两个节点。
			auto recovered=discovery.ReserveNode("UserServiceRpc","hot-key"); // 撤压后保持哈希首选。
			if(!recovered||recovered->Endpoint()!=endpoint){throw std::runtime_error("hash routing did not recover");} // 验证恢复。
			std::cout<<"two-node hot-key spill and recovery passed\n";return 0; // 返回真实发现测试结果。
		}
		RpcChannel channel; // 多请求共享同一通道。
		fixbug::UserServiceRpc_Stub stub(&channel); // 自动使用注册发现和预留。
		for(int index=0;index<20;++index){ // 正常完成后反复验证名额能复用。
			RpcController controller; // 保存同步状态。
			fixbug::LoginRequst request;fixbug::LoginResponse response; // 请求与结果在调用内存活。
			request.set_username("normal");request.set_password("test"); // 有效输入。
			stub.login(&controller,&request,&response,nullptr); // 同步公开路径。
			if(controller.Failed()||response.msg().empty()){throw std::runtime_error("sync completion failed: "+controller.ErrorText());} // 检查结果。
		}
		RpcController first_status;fixbug::LoginRequst first_request;fixbug::LoginResponse first_response;Completion first_done; // 持有第一条异步调用。
		first_request.set_username("hold"); // 服务执行时保持客户端名额。
		stub.login(&first_status,&first_request,&first_response,&first_done); // 公开异步入口。
		RpcController second_status;fixbug::LoginRequst second_request;fixbug::LoginResponse second_response;Completion second_done; // 第二条请求尝试超出本地容量。
		second_request.set_username("normal"); // 请求本身有效。
		stub.login(&second_status,&second_request,&second_response,&second_done); // 一个节点限制为一个在途。
		if(!second_done.Wait()||second_status.ErrorText()!="CLIENT_CAPACITY_EXHAUSTED_OR_NO_NODE"){throw std::runtime_error("client local admission not enforced");} // 必须本地拒绝。
		{std::ofstream gate(config.Load("capacity_gate"));gate<<"release";} // 释放服务端任务。
		if(!first_done.Wait()||first_status.Failed()){throw std::runtime_error("async completion failed");} // 正常完成归还名额。
		RpcController final_status; // 用回调之后的新请求验证释放。
		stub.login(&final_status,&second_request,&second_response,nullptr); // 再次走同步入口。
		if(final_status.Failed()){throw std::runtime_error("reservation leaked after callback");} // 不得永久耗尽。
		std::cout<<"public RPC client capacity passed\n";return 0; // 验收公开路径。
	}catch(const std::exception& error){std::cerr<<error.what()<<'\n';return 1;} // 失败返回非零。
}
