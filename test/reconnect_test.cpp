#include "rpc_channel.h" // 使用实际的异步请求表。
#include "rpc_controller.h" // 检查断连错误。
#include <barrier> // 同步多个完成路径的起跑时刻。
#include <future> // 使用两个信号固定线程顺序。
#include <iostream> // 输出失败原因。
#include <atomic> // 在线程间安全统计回调次数。

struct ReconnectTest{ // 只模拟连接切换，不需要启动注册中心。
	using Connection=RpcChannel::ConnectionState; // 使用真实连接对象。
	using Request=RpcChannel::PendingRequest; // 使用真实请求对象。

	struct Callback:google::protobuf::Closure{ // 统计请求完成次数。
		std::atomic<int> calls{0}; // 多个完成线程安全竞争地记录调用。
		void Run()override{ // 记录每次回调。
			calls.fetch_add(1,std::memory_order_relaxed); // 重复完成会使计数超出预期。
		}
	};

	static int run(){ // 模拟同一地址上的两次连接。
		RpcController old_status,new_status; // 分开观察两条请求的结果。
		Callback old_done,new_done; // 回调对象比通道活得更久。
		RpcChannel channel; // 使用真实清理逻辑。
		const std::string endpoint="127.0.0.1:8000"; // 重连后地址保持不变。
		auto old_link=std::make_shared<Connection>(endpoint,"127.0.0.1",8000,-1); // 无实际网络读写。
		auto old_request=std::make_shared<Request>(Request{1,old_link,&old_status,nullptr,&old_done}); // 旧请求。
		auto old_node=std::make_shared<RpcNodeLoad::Node>(endpoint,1,1,1); // 验证断连名额释放。
		old_request->reservation=RpcNodeLoad::Acquire(old_node,1); // 名额归 pending 生命周期管理。
		if(!channel.RegisterPendingRequest(old_request)){ // 先建立旧请求。
			return 1; // 登记失败时不能继续测试。
		}
		std::promise<void> stopped,registered; // 两个单向信号构成同步屏障。
		auto ready=registered.get_future(); // 旧线程等待新请求登记。
		auto disconnected=stopped.get_future(); // 主线程等待旧连接停止。
		std::thread reader([&](){ // 固定 ReaderLoop 退出时的竞态窗口。
			old_link->stopped.store(true); // 允许同地址重连。
			stopped.set_value(); // 通知主线程。
			ready.wait(); // 保证清理发生在新请求登记之后。
			channel.FailPendingRequests(old_link,"rpc connection closed"); // 触发旧连接清理。
			channel.RemoveConnection(old_link); // 模拟旧线程移除地址映射。
		});
		disconnected.wait(); // 确认旧连接已经停止。
		auto new_link=std::make_shared<Connection>(endpoint,"127.0.0.1",8000,-1); // 新连接复用地址。
		channel.connections.emplace(endpoint,new_link); // 旧线程仍在屏障处等待，发布新映射。
		auto new_request=std::make_shared<Request>(Request{2,new_link,&new_status,nullptr,&new_done}); // 新请求。
		bool inserted=channel.RegisterPendingRequest(new_request); // 将新请求放入同一张表。
		registered.set_value(); // 放行旧线程。
		reader.join(); // 等待清理与回调结束。
		if(old_node->inflight.load()!=0){return 6;} // 断连回调前必须归还。
		if(channel.connections.count(endpoint)!=1){ // 新连接必须仍可按地址查到。
			std::cerr<<"replacement connection removed\n"; // 定位映射误删。
			return 5; // 报告连接表错误。
		}
		channel.RemoveConnection(new_link); // 清除模拟映射，避免析构时操作模拟描述符。
		if(!old_status.Failed()||old_done.calls.load()!=1||channel.TakePendingRequest(1,old_link)){ // 旧请求必须清理一次。
			std::cerr<<"old request cleanup failed\n"; // 指明失败环节。
			return 2; // 报告旧请求错误。
		}
		if(channel.TakePendingRequest(2,old_link)){ // 迟到的旧连接不能取走新请求。
			std::cerr<<"wrong connection took new request\n"; // 区分响应归属错误。
			return 4; // 拒绝跨连接完成。
		}
		if(!inserted||new_status.Failed()||new_done.calls!=0||channel.TakePendingRequest(2,new_link)!=new_request){ // 新请求仍应可取。
			std::cerr<<"new request lost during old connection cleanup\n"; // 报告误清理。
			return 3; // 即使 Release 关闭断言也会失败。
		}
		std::cout<<"reconnect isolation passed\n"; // 连接隔离验证通过。
		return run_completion_race(); // 再验证同一请求的竞争完成。
	}

	static int run_completion_race(){ // 同时竞争响应、断连和发送失败路径。
		constexpr int race_count=256; // 重复竞争以覆盖不同线程调度顺序。
		RpcChannel channel; // 使用生产请求表和完成函数。
		auto connection=std::make_shared<Connection>("127.0.0.1:8001","127.0.0.1",8001,-1); // 测试连接不执行网络读写。
		std::barrier start_gate(4); // 三个工作线程和主线程同时起跑。
		std::barrier finish_gate(4); // 等待本轮所有完成路径退出。
		std::atomic<bool> failed{false}; // 记录测试失败但仍让全部屏障正常结束。

		std::thread response_thread([&](){ // 模拟响应线程领取请求。
			for(int index=0;index<race_count;++index){ // 每轮使用独立请求编号。
				start_gate.arrive_and_wait(); // 与其余路径同时开始。
				auto pending=channel.TakePendingRequest(static_cast<std::uint64_t>(index+1),connection); // 尝试领取请求。
				if(pending!=nullptr&&pending->done!=nullptr){ // 只有领取成功才完成回调。
					pending->done->Run(); // 模拟响应路径完成请求。
				}
				finish_gate.arrive_and_wait(); // 等待主线程检查本轮结果。
			}
		});

		std::thread disconnect_thread([&](){ // 模拟连接断开清理。
			for(int index=0;index<race_count;++index){ // 与响应路径处理同一批请求。
				start_gate.arrive_and_wait(); // 与其余路径同时开始。
				channel.FailPendingRequests(connection,"rpc connection closed"); // 领取并失败该连接的在途请求。
				finish_gate.arrive_and_wait(); // 等待主线程检查本轮结果。
			}
		});

		std::thread send_failure_thread([&](){ // 模拟发送失败处理。
			for(int index=0;index<race_count;++index){ // 与另外两条路径竞争同一请求。
				start_gate.arrive_and_wait(); // 与其余路径同时开始。
				auto pending=channel.TakePendingRequest(static_cast<std::uint64_t>(index+1),connection); // 尝试领取请求。
				if(pending!=nullptr&&pending->done!=nullptr){ // 只有领取成功才完成回调。
					pending->done->Run(); // 模拟发送失败路径完成请求。
				}
				finish_gate.arrive_and_wait(); // 等待主线程检查本轮结果。
			}
		});

		for(int index=0;index<race_count;++index){ // 为每轮准备新的 pending 请求。
			RpcController controller; // 保持请求控制器直到本轮线程结束。
			Callback callback; // 保持回调对象直到本轮线程结束。
			auto pending=std::make_shared<Request>(Request{static_cast<std::uint64_t>(index+1),connection,&controller,nullptr,&callback}); // 创建待完成请求。
			if(!channel.RegisterPendingRequest(pending)){ // 确认请求进入 pending 表。
				failed.store(true,std::memory_order_relaxed); // 记录准备失败并继续参与屏障。
			}
			start_gate.arrive_and_wait(); // 放行三个完成线程。
			finish_gate.arrive_and_wait(); // 等待所有完成路径结束。
			if(callback.calls.load()!=1){ // 每个请求必须恰好完成一次。
				failed.store(true,std::memory_order_relaxed); // 记录重复完成或漏完成。
			}
			if(channel.TakePendingRequest(static_cast<std::uint64_t>(index+1),connection)!=nullptr){ // 完成后不得残留 pending 请求。
				failed.store(true,std::memory_order_relaxed); // 记录请求表残留。
			}
		}

		response_thread.join(); // 回收响应竞争线程。
		disconnect_thread.join(); // 回收断连竞争线程。
		send_failure_thread.join(); // 回收发送失败竞争线程。
		if(failed.load(std::memory_order_relaxed)){ // 在线程全部回收后报告任一轮失败。
			std::cerr<<"request completion race failed\n"; // 输出并发断言失败。
			return 1; // 让测试进程返回失败。
		}
		std::cout<<"request completion race passed\n"; // 竞争完成验证通过。
		return 0; // 所有请求都只完成一次。
	}
};

int main(){ // 独立测试入口。
	return ReconnectTest::run(); // 传递验证结果。
}
