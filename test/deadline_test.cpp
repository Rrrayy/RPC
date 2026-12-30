#include "rpc_channel.h" // 使用真实 pending 请求表。
#include "rpc_controller.h" // 验证超时失败原因。
#include <atomic> // 统计只执行一次的回调。
#include <arpa/inet.h> // 构造网络序半帧长度。
#include <barrier> // 固定 deadline 与响应同时竞争。
#include <condition_variable> // 等待连接关闭完成回调。
#include <iostream> // 输出验收结果。
#include <mutex> // 保护回调完成状态。
#include <stdexcept> // 保持 Release 测试有效。
#include <sys/socket.h> // 创建受控半帧连接。
#include <thread> // 并发完成路径。
#include <unistd.h> // 关闭测试描述符。

struct DeadlineTest{ // 仅测试访问 private pending lifecycle helpers。
	using Connection=RpcChannel::ConnectionState; // 使用真实连接身份。
	using Request=RpcChannel::PendingRequest; // 使用真实请求记录。
	struct Callback final:google::protobuf::Closure{std::atomic<int> calls{0};std::mutex mutex;std::condition_variable changed;void Run()override{{std::lock_guard<std::mutex> lock(mutex);calls.fetch_add(1,std::memory_order_relaxed);}changed.notify_all();}bool Wait(){std::unique_lock<std::mutex> lock(mutex);return changed.wait_for(lock,std::chrono::seconds(2),[&](){return calls.load()==1;});}}; // 统计 callback 并有界等待。
	static void partial_frame_test(std::size_t body_bytes){ // 半帧不能把 ReaderLoop 永久卡住。
		int sockets[2];if(::socketpair(AF_UNIX,SOCK_STREAM,0,sockets)!=0){throw std::runtime_error("socketpair failed");} // 本地确定性字节流。
		RpcChannel channel;const auto endpoint="127.0.0.1:"+std::to_string(9100+body_bytes); // 每个案例独立端点。
		auto connection=std::make_shared<Connection>(endpoint,"127.0.0.1",static_cast<std::uint16_t>(9100+body_bytes),sockets[0]);channel.connections.emplace(endpoint,connection); // ReaderLoop 使用真实连接状态。
		RpcController controller;Callback callback;const auto deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(80); // 短且明确的请求期限。
		auto pending=std::make_shared<Request>(Request{100+body_bytes,connection,&controller,nullptr,&callback,nullptr,deadline});if(!channel.RegisterPendingRequest(pending)){throw std::runtime_error("partial frame request registration failed");} // 让读取线程追踪期限。
		std::thread reader(&RpcChannel::ReaderLoop,&channel,connection); // 启动真实增量 reader。
		const std::uint32_t network_length=htonl(128);if(body_bytes==0){::send(sockets[1],&network_length,2,0);}else{::send(sockets[1],&network_length,sizeof(network_length),0);char partial[8]{};::send(sockets[1],partial,body_bytes,0);} // 分别只写半个头或半个响应体。
		if(!callback.Wait()){::shutdown(sockets[1],SHUT_RDWR);reader.join();::close(sockets[1]);throw std::runtime_error("partial response did not honor deadline");} // 不允许挂起超过期限。
		reader.join();::close(sockets[1]); // 回收线程和 peer。
		if(!controller.Failed()||controller.ErrorText()!="RPC_DEADLINE_EXCEEDED"||callback.calls.load()!=1){throw std::runtime_error("partial frame did not fail once at deadline");} // 验证明确错误与恰好一次。
	}
	static int run(){ // 响应与期限各自尝试领取同一请求。
		constexpr int rounds=512; // 覆盖多种调度顺序。
		for(int index=0;index<rounds;++index){ // 每轮使用独立 Channel 和请求。
			RpcChannel channel; // 生产 pending 表。
			auto connection=std::make_shared<Connection>("127.0.0.1:9000","127.0.0.1",9000,-1); // 测试不进行 socket IO。
			Callback callback; // 保持到双方线程退出。
			const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(1); // 固定逻辑截止时间。
			auto pending=std::make_shared<Request>(Request{static_cast<std::uint64_t>(index+1),connection,nullptr,nullptr,&callback,nullptr,deadline}); // 注册待竞争请求。
			if(!channel.RegisterPendingRequest(pending)){throw std::runtime_error("deadline request registration failed");} // 前置条件。
			if(!channel.TakeExpiredRequests(connection,deadline-std::chrono::milliseconds(1),false).empty()){throw std::runtime_error("request expired before deadline");} // 截止前不得清理。
			std::barrier start(3); // 两个完成线程与主线程同一屏障。
			std::thread response([&](){start.arrive_and_wait();auto request=channel.TakePendingRequest(static_cast<std::uint64_t>(index+1),connection);if(request&&request->done){request->done->Run();}}); // 模拟完整响应先领取。
			std::thread timeout([&](){start.arrive_and_wait();auto expired=channel.TakeExpiredRequests(connection,deadline+std::chrono::milliseconds(1),false);for(const auto& request:expired){if(request->done){request->done->Run();}}}); // 模拟 deadline 到期领取。
			start.arrive_and_wait();response.join();timeout.join(); // 等待两个完成路径。
			if(callback.calls.load(std::memory_order_relaxed)!=1){throw std::runtime_error("deadline race did not complete callback exactly once");} // 检查一次性完成。
			if(channel.TakePendingRequest(static_cast<std::uint64_t>(index+1),connection)){throw std::runtime_error("deadline race left a pending request");} // 检查 pending 清零。
		}
		partial_frame_test(0);partial_frame_test(8); // 半长度字段和半响应体都必须有界退出。
		std::cout<<"deadline completion race passed: "<<rounds<<" rounds plus partial header/body\n";return 0; // 确定性竞争测试通过。
	}
};

int main(){try{return DeadlineTest::run();}catch(const std::exception& error){std::cerr<<error.what()<<'\n';return 1;}} // 将失败交给 CTest。
