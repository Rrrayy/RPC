#include "rpc_capacity.h" // 容量管理接口。
#include <algorithm> // 限制阈值与选择节点。
#include <charconv> // 无异常解析配置数字。
#include <random> // 避免所有客户端同时转向一个候选。
#include <stdexcept> // 报告无效配置。
#include <utility> // 移动任务和地址。

std::size_t CapacityOption(RpcConfig& config,const std::string& key,std::size_t fallback,std::size_t minimum){ // 启动时读取配置。
	const auto text=config.Load(key); // 空字符串代表未配置。
	if(text.empty()){return fallback;} // 使用可审查的默认值。
	std::size_t value=0; // 保存解析结果。
	const auto result=std::from_chars(text.data(),text.data()+text.size(),value); // 校验完整整数。
	if(result.ec!=std::errc{}||result.ptr!=text.data()+text.size()||value<minimum){ // 拒绝负数、尾随字符与越界。
		throw std::invalid_argument("invalid capacity option: "+key); // 防止静默启用无限容量。
	}
	return value; // 返回验证后的容量。
}

struct RpcExecutor::State{ // 所有共享字段由同一把锁保护。
	struct Work{std::shared_ptr<Permit> permit;Task task;}; // 任务与容量许可一起转移。
	std::mutex mutex; // 原子完成检查、预留与入队。
	std::condition_variable changed; // 工作与容量变化通知。
	std::list<Work> ready,waiting; // 转移节点时不分配内存。
	std::size_t workers=0,queue_limit=0,byte_limit=0; // 启动后固定的预算。
	Stats stats{}; // 当前值和累计值。
	bool accepting=false,started=false; // 关闭后不再接收。
};

RpcExecutor::Permit::Permit(std::shared_ptr<State> owner,std::size_t size):state(std::move(owner)),bytes(size){} // 保存异步执行授权。
RpcExecutor::Permit::~Permit(){ // 执行完成或异常退出后归还。
	if(!armed){return;} // 未入队的许可不改变计数。
	std::lock_guard<std::mutex> lock(state->mutex); // 同步字节和槽位回收。
	state->stats.bytes-=bytes; // 输入生命周期结束。
	--state->stats.active; // 释放执行槽。
	++state->stats.completed; // 记录最终释放。
	if(!state->waiting.empty()){ // 保持 FIFO 推进等待任务。
		state->ready.splice(state->ready.end(),state->waiting,state->waiting.begin()); // 无分配地推进等待任务。
		--state->stats.queued; // 更新等待计数。
		++state->stats.active; // 新任务占用执行槽。
	}
	state->changed.notify_all(); // 唤醒执行者和关闭等待者。
}
RpcExecutor::RpcExecutor():state(std::make_shared<State>()){} // 构建空执行器。
RpcExecutor::~RpcExecutor(){Stop();} // 排空后释放服务生命周期。
void RpcExecutor::Start(std::size_t workers,std::size_t queue_limit,std::size_t byte_limit){ // 在对外监听前调用。
	if(workers==0||workers>4096||byte_limit==0){throw std::invalid_argument("invalid executor limits");} // 拒绝无限或异常线程数。
	{ // 发布预算与启动状态。
		std::lock_guard<std::mutex> lock(state->mutex); // 禁止重复启动。
		if(state->started){throw std::logic_error("executor already started");} // 防止重置在途计数。
		state->workers=workers;state->queue_limit=queue_limit;state->byte_limit=byte_limit; // 设置容量。
		state->started=true;state->accepting=true; // 开放准入。
	}
	try{ // 创建失败时也必须回收已启动线程。
		for(std::size_t index=0;index<workers;++index){ // 固定数量业务线程。
			threads.emplace_back([owner=state](){ // 线程不引用执行器本体。
				for(;;){ // 持续执行直到排空。
					std::unique_lock<std::mutex> lock(owner->mutex); // 检查可运行任务。
					owner->changed.wait(lock,[&](){return !owner->ready.empty()||(!owner->accepting&&owner->stats.active==0);}); // 异步任务完成前保留线程。
					if(owner->ready.empty()){return;} // 所有已接受工作已结束。
					auto work=std::move(owner->ready.front()); // 接管任务。
					owner->ready.pop_front(); // 执行槽此前已预留。
					lock.unlock(); // 用户业务在锁外执行。
					try{ // 隔离普通业务异常。
						work.task(std::move(work.permit)); // 同步或异步任务均持有许可。
					}catch(...){ // 异常不杀死执行线程。
						std::lock_guard<std::mutex> error_lock(owner->mutex); // 同步错误统计。
						++owner->stats.exceptions; // 业务层负责返回错误。
					}
				}
			});
		}
	}catch(...){Stop();throw;} // 回收部分创建的线程再传播启动失败。
}
bool RpcExecutor::TrySubmit(std::size_t bytes,Task task){ // 不等待空槽或队列空间。
	std::lock_guard<std::mutex> lock(state->mutex); // 检查和入队形成单个事务。
	if(!state->accepting||bytes>state->byte_limit-state->stats.bytes|| // 总输入预算覆盖执行中与等待中。
		(state->stats.active==state->workers&&state->waiting.size()>=state->queue_limit)){ // 队列满时快速拒绝。
		++state->stats.rejected;return false; // 不执行被拒绝任务。
	}
	auto permit=std::shared_ptr<Permit>(new Permit(state,bytes)); // 分配失败时尚未计数。
	State::Work work{permit,std::move(task)}; // 保留任务输入。
	if(state->stats.active<state->workers){ // 先使用空闲执行槽。
		state->ready.push_back(std::move(work));++state->stats.active; // 入队成功后才计数。
	}else{ // 执行槽已满，使用等待预算。
		state->waiting.push_back(std::move(work));++state->stats.queued; // 有界等待。
	}
	state->stats.bytes+=bytes;++state->stats.accepted; // 一次性记账。
	permit->armed=true; // 之后任一异常路径都通过析构归还。
	state->changed.notify_one();return true; // 唤醒工作线程。
}
void RpcExecutor::Stop(){ // 停止准入，排空已有任务。
	{std::lock_guard<std::mutex> lock(state->mutex);state->accepting=false;} // 关闭新提交。
	state->changed.notify_all(); // 唤醒空闲线程。
	for(auto& thread:threads){if(thread.joinable()){thread.join();}} // 等待所有许可归还。
	threads.clear(); // 已回收线程句柄。
}
RpcExecutor::Stats RpcExecutor::Snapshot()const{ // 读取一致状态。
	std::lock_guard<std::mutex> lock(state->mutex);return state->stats; // 与准入共享锁。
}

RpcNodeLoad::Node::Node(std::string address,std::size_t maximum,std::size_t capacity,std::size_t threshold): // 策略在发布前创建。
	endpoint(std::move(address)),limit(maximum),weight(capacity),soft_limit(threshold){ // 后续只更新在途数。
	if(endpoint.empty()||limit==0||weight==0||soft_limit==0||soft_limit>limit){ // 防止除零和无效上限。
		throw std::invalid_argument("invalid node capacity"); // 启动前拒绝配置。
	}
}
RpcNodeLoad::Reservation::Reservation(std::shared_ptr<Node> target):node(std::move(target)){} // 接管已预留计数。
RpcNodeLoad::Reservation::~Reservation(){if(acquired){node->inflight.fetch_sub(1,std::memory_order_relaxed);}} // 未预留的分配失败不回滚其他请求。
const std::string& RpcNodeLoad::Reservation::Endpoint()const{return node->endpoint;} // 地址随许可保持有效。
std::shared_ptr<RpcNodeLoad::Reservation> RpcNodeLoad::Acquire(const std::shared_ptr<Node>& node,std::size_t limit){ // 不拆分检查与自增。
	auto reservation=std::shared_ptr<Reservation>(new Reservation(node)); // 分配失败发生在计数变化前。
	auto count=node->inflight.load(std::memory_order_relaxed); // 读取当前在途。
	while(count<std::min(limit,node->limit)){ // CAS 失败时会重新读取计数。
		if(node->inflight.compare_exchange_weak(count,count+1,std::memory_order_relaxed)){ // 原子取得名额。
			reservation->acquired=true;return reservation; // 只有成功 CAS 才负责归还。
		}
	}
	return {}; // 容量不足时不等待。
}
std::shared_ptr<RpcNodeLoad::Reservation> RpcNodeLoad::Select(const Nodes& nodes,const std::string& primary,const std::string& excluded){ // 快照已去重。
	const auto preferred=std::find_if(nodes.begin(),nodes.end(),[&](const auto& node){return node->endpoint==primary;}); // 定位哈希首选。
	if(preferred!=nodes.end()&&primary!=excluded){ // 不再尝试明确排除的实例。
		if(auto lease=Acquire(*preferred,(*preferred)->soft_limit)){return lease;} // 低负载时保留映射。
	}
	Nodes eligible; // 对真实节点采样，排除首选和已失败节点。
	for(const auto& node:nodes){ // 输入快照已去重。
		if(node->endpoint!=primary&&node->endpoint!=excluded){eligible.push_back(node);} // 仅保留可选实例。
	}
	if(eligible.empty()){ // 单节点使用剩余硬容量。
		return preferred!=nodes.end()&&primary!=excluded?Acquire(*preferred,(*preferred)->limit):nullptr; // 仍受原子硬上限保护。
	}
	thread_local std::mt19937 engine(std::random_device{}()); // 每线程独立随机源。
	std::uniform_int_distribution<std::size_t> first_pick(0,eligible.size()-1); // 随机真实实例。
	const auto first=first_pick(engine); // 第一个候选索引。
	std::size_t second=first; // 单候选只使用一个节点。
	if(eligible.size()>1){ // 无放回采样。
		std::uniform_int_distribution<std::size_t> second_pick(0,eligible.size()-2); // 跳过第一个索引。
		second=second_pick(engine);if(second>=first){++second;} // 保证候选不同。
	}
	auto left=eligible[first],right=eligible[second]; // 保存候选共享状态。
	if(static_cast<long double>(left->inflight.load())/left->weight> // 根据相对容量归一化。
		static_cast<long double>(right->inflight.load())/right->weight){std::swap(left,right);} // 较空闲候选优先。
	for(const auto& node:{left,right}){ // 最多两个候选预留。
		if(node->endpoint!=excluded&&node->endpoint!=primary){ // 不重复首选或排除节点。
			if(auto lease=Acquire(node,node->limit)){return lease;} // 使用硬上限约束候选。
		}
	}
	if(preferred!=nodes.end()&&primary!=excluded){return Acquire(*preferred,(*preferred)->limit);} // 候选不可用时允许首选利用剩余硬容量。
	return {}; // 有限候选全部满载。
}
