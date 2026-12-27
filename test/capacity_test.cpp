#include "rpc_capacity.h" // 测试生产准入与路由代码。
#include <barrier> // 固定并发提交起点。
#include <future> // 控制异步许可释放。
#include <iostream> // 输出验收结果。
#include <stdexcept> // 失败时返回非零。
#include <algorithm> // 比较统计上限。

void require(bool value,const char* message){ // Release 构建也保留断言。
	if(!value){throw std::runtime_error(message);} // 主程序统一报告失败。
}

void executor_test(){ // 覆盖执行槽、等待数量、字节和异步生命周期。
	RpcExecutor executor; // 使用生产队列。
	executor.Start(1,1,10); // 一个执行槽，一个等待槽，总共十字节。
	std::promise<std::shared_ptr<RpcExecutor::Permit>> held; // 模拟业务异步持有 done。
	auto future=held.get_future(); // 确认业务已开始。
	require(executor.TrySubmit(6,[&](auto permit){held.set_value(std::move(permit));}),"first task rejected"); // 六字节执行中。
	auto permit=future.get(); // 工作函数返回后许可仍被持有。
	std::promise<void> next; // 确认等待任务被推进。
	require(executor.TrySubmit(4,[&](auto){next.set_value();}),"queue slot unavailable"); // 剩余四字节进入等待。
	require(!executor.TrySubmit(1,[](auto){}),"full queue accepted"); // 满载必须立即返回。
	const auto full=executor.Snapshot(); // 一致读取容量状态。
	require(full.active==1&&full.queued==1&&full.bytes==10,"capacity accounting invalid"); // 等待和执行都计入预算。
	permit.reset(); // 模拟业务调用 done。
	require(next.get_future().wait_for(std::chrono::seconds(3))==std::future_status::ready,"queued task stranded"); // 容量归还后恢复。
	executor.Stop(); // 排空并等待线程退出。
	const auto empty=executor.Snapshot(); // 关闭后验收。
	require(empty.active==0&&empty.queued==0&&empty.bytes==0&&empty.completed==2,"executor leaked"); // 资源回到基线。
	require(!executor.TrySubmit(1,[](auto){}),"closed executor accepted"); // 关闭后拒绝。
	RpcExecutor byte_limited; // 单独验证非队列满时的字节拒绝。
	byte_limited.Start(1,8,3); // 有等待空间但输入预算更小。
	require(!byte_limited.TrySubmit(4,[](auto){}),"oversized input accepted"); // 超大输入立即失败。
	require(byte_limited.TrySubmit(1,[](auto){throw std::runtime_error("injected");}),"exception task rejected"); // 故障注入。
	byte_limited.Stop(); // 异常许可也必须归还。
	require(byte_limited.Snapshot().bytes==0&&byte_limited.Snapshot().exceptions==1,"exception budget leaked"); // 线程存活且统计正确。
}

void concurrent_test(){ // 固定线程同时冲击单节点本地预算。
	auto node=std::make_shared<RpcNodeLoad::Node>("A",8,1,8); // 最多允许八条在途。
	std::barrier gate(33); // 三十二个竞争线程加主线程。
	std::barrier finished(33); // 所有预留尝试结束后检查。
	std::barrier release(33); // 检查前禁止归还名额。
	std::vector<std::thread> threads; // 回收全部竞争线程。
	for(int index=0;index<32;++index){ // 模拟同进程多个 Channel。
		threads.emplace_back([&](){ // 共享同一个物理节点。
			gate.arrive_and_wait(); // 同时起跑。
			auto lease=RpcNodeLoad::Acquire(node,node->limit); // CAS 原子预留。
			finished.arrive_and_wait(); // 等待全部尝试结束。
			release.arrive_and_wait(); // 主线程验收后才释放。
		});
	}
	gate.arrive_and_wait();finished.arrive_and_wait(); // 进入稳定的满载观察点。
	const auto count=node->inflight.load(); // 无线程归还时读取计数。
	release.arrive_and_wait(); // 无论结果如何都先回收线程。
	for(auto& thread:threads){thread.join();} // join 建立最终读取可见性。
	require(count==8&&node->inflight.load()==0,"atomic node limit violated"); // 不超限且完全释放。
}

void executor_concurrent_test(){ // 多个 IO 提交线程同时冲击同一执行器。
	RpcExecutor executor; // 共享服务端准入状态。
	executor.Start(2,3,50); // 总共五个任务名额。
	std::promise<void> unblock; // 所有已接受业务等待同一释放信号。
	auto release=unblock.get_future().share(); // 业务期间不释放容量。
	std::barrier start(33); // 三十二个模拟 IO 提交者。
	std::atomic<int> accepted{0}; // 独立统计接受量。
	std::vector<std::thread> threads; // 保存提交线程。
	for(int index=0;index<32;++index){ // 模拟多个客户端同时到达。
		threads.emplace_back([&](){ // 线程仅负责提交。
			start.arrive_and_wait(); // 同时开始竞争。
			if(executor.TrySubmit(10,[release](auto){release.wait();})){++accepted;} // 检查和预留必须原子。
		});
	}
	start.arrive_and_wait(); // 放行全部提交者。
	for(auto& thread:threads){thread.join();} // TrySubmit 不得等待空位。
	const auto stats=executor.Snapshot(); // 释放前观察满载状态。
	unblock.set_value(); // 无论验收结果如何都先释放业务。
	executor.Stop(); // 等待已有任务排空。
	require(accepted==5&&stats.active==2&&stats.queued==3&&stats.bytes==50,"concurrent server capacity violated"); // 不超额接收。
	require(executor.Snapshot().bytes==0,"server capacity did not recover"); // 资源恢复。
}

void selection_test(){ // 验证权重、首选、候选唯一性与恢复。
	auto primary=std::make_shared<RpcNodeLoad::Node>("A",4,1,2); // 首选阈值为两条。
	auto second=std::make_shared<RpcNodeLoad::Node>("B",4,1,2); // 普通容量节点。
	auto weighted=std::make_shared<RpcNodeLoad::Node>("C",4,2,2); // 相对容量为两倍。
	RpcNodeLoad::Nodes nodes{primary,second,weighted}; // 快照由真实节点组成。
	auto first=RpcNodeLoad::Select(nodes,"A"); // 空闲时保持哈希映射。
	require(first&&first->Endpoint()=="A","hash affinity lost"); // 首选正常命中。
	auto other=RpcNodeLoad::Acquire(primary,4); // 让首选到达软阈值。
	auto second_load=RpcNodeLoad::Acquire(second,4); // 两个候选具有相同请求数。
	auto weighted_load=RpcNodeLoad::Acquire(weighted,4); // 权重大者归一化压力更低。
	auto route=RpcNodeLoad::Select(nodes,"A"); // 两个候选都被采样。
	require(route&&route->Endpoint()=="C","weighted candidate not selected"); // 应选择归一化负载较小者。
	route.reset();first.reset();other.reset();second_load.reset();weighted_load.reset(); // 清空名额。
	auto excluded=RpcNodeLoad::Select(nodes,"A","A"); // 明确排除首选。
	require(excluded&&excluded->Endpoint()!="A","excluded endpoint selected"); // 不再借失败节点。
	excluded.reset(); // 回到基线。
	std::vector<std::shared_ptr<RpcNodeLoad::Reservation>> holds; // 填满全部真实节点。
	for(const auto& node:nodes){for(int index=0;index<4;++index){holds.push_back(RpcNodeLoad::Acquire(node,4));}} // 保持硬上限。
	require(!RpcNodeLoad::Select(nodes,"A"),"saturated cluster accepted"); // 所有候选均满时失败。
	holds.clear(); // 模拟请求全部完成。
	require(RpcNodeLoad::Select(nodes,"A")!=nullptr,"routing did not recover"); // 撤压后恢复。
}

int main(){ // 独立验收入口。
	try{executor_test();concurrent_test();executor_concurrent_test();selection_test();} // 覆盖正常、故障和并发路径。
	catch(const std::exception& error){std::cerr<<error.what()<<'\n';return 1;} // 失败可由 CI 识别。
	std::cout<<"capacity tests passed\n";return 0; // 全部断言通过。
}
