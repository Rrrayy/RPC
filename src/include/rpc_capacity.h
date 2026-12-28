#pragma once // 容量相关公共类型。
#include <atomic> // 原子维护客户端在途数量。
#include <condition_variable> // 唤醒执行线程与退出等待者。
#include <cstddef> // 定义容量单位。
#include <cstdint> // 定义统计计数。
#include <list> // 完成时无分配地转移等待任务。
#include <functional> // 保存执行入口。
#include <memory> // 在异步完成前保留容量许可。
#include <mutex> // 保护队列与容量事务。
#include <string> // 保存节点地址。
#include <thread> // 执行业务任务。
#include <vector> // 保存线程与节点快照。
#include "rpc_config.h" // 读取启动配置。

std::size_t CapacityOption(RpcConfig& config,const std::string& key,std::size_t fallback,std::size_t minimum=1); // 严格解析可选整数。

class RpcExecutor{ // 执行许可一直保留到异步业务完成。
	struct State; // 工作线程和许可共享的状态。
public:
	class Permit{ // 最后一个持有者销毁时归还容量。
		friend class RpcExecutor; // 执行器负责创建许可。
		std::shared_ptr<State> state; // 执行器关闭后状态仍可安全存活。
		std::size_t bytes; // 当前请求占用的输入字节。
		bool armed=false; // 成功入队后才承担归还责任。
		Permit(std::shared_ptr<State> owner,std::size_t size); // 绑定状态与字节数。
	public:
		~Permit(); // 完成后推进等待队列。
		Permit(const Permit&)=delete; // 禁止复制导致重复归还。
		Permit& operator=(const Permit&)=delete; // 许可由共享指针传递。
	};
	using Task=std::function<void(std::shared_ptr<Permit>)>; // 异步任务可转交许可。
	struct Stats{ // 同一锁内取得的一致快照。
		std::size_t active,queued,bytes; // 包含已预留执行槽的任务。
		std::uint64_t accepted,rejected,completed,exceptions; // 累计执行统计。
	};
	RpcExecutor(); // 创建共享状态。
	~RpcExecutor(); // 停止接收并等待已接受任务完成。
	void Start(std::size_t workers,std::size_t queue_limit,std::size_t byte_limit); // 仅在启动阶段配置。
	bool TrySubmit(std::size_t bytes,Task task); // 队列或字节满时立即拒绝。
	void Stop(); // 排空已接受任务，再回收线程。
	Stats Snapshot()const; // 提供容量观测。
private:
	std::shared_ptr<State> state; // 所有许可共享的资源预算。
	std::vector<std::thread> threads; // 执行线程集合。
};

class RpcNodeLoad{ // 每个进程共享的节点在途计数与静态权重。
public:
	struct Node{ // 服务发现快照引用同一个物理节点状态。
		std::string endpoint; // 物理节点地址。
		std::size_t limit,weight,soft_limit; // 硬上限、相对权重与首选阈值。
		std::atomic<std::size_t> inflight{0}; // 包括借连接和发送中的请求。
		Node(std::string address,std::size_t maximum,std::size_t capacity,std::size_t threshold); // 固定节点策略。
	};
	class Reservation{ // 一次请求只持有一个名额对象。
		friend class RpcNodeLoad; // 仅成功预留时构造。
		std::shared_ptr<Node> node; // 节点下线后仍可归还名额。
		bool acquired=false; // CAS 成功后才承担归还责任。
		explicit Reservation(std::shared_ptr<Node> target); // 绑定已计数的节点。
	public:
		~Reservation(); // 归还一个在途名额。
		Reservation(const Reservation&)=delete; // 禁止复制计数责任。
		Reservation& operator=(const Reservation&)=delete; // 使用共享指针共享同一许可。
		const std::string& Endpoint()const; // 取得预留地址。
	};
	using Nodes=std::vector<std::shared_ptr<Node>>; // 已去重的真实节点。
	static std::shared_ptr<Reservation> Acquire(const std::shared_ptr<Node>& node,std::size_t limit); // CAS 同时检查与预留。
	static std::shared_ptr<Reservation> Select(const Nodes& nodes,const std::string& primary,const std::string& excluded=""); // 首选加两个随机候选。
};
