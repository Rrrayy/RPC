#include "service_discovery.h" // 节点发现与容量快照。
#include "rpc_application.h" // 启动配置。
#include <algorithm> // 校验百分比。

void ServiceDiscovery::UpdateCapacityLocked(const std::string& service_name,const std::vector<std::string>& endpoints){ // 与发现缓存共用锁。
	auto snapshot=std::make_shared<RpcNodeLoad::Nodes>(); // 构造后一次发布。
	std::unordered_set<std::string> seen; // 排除重复真实节点。
	auto& config=RpcApplication::GetConfig(); // 仅启动前加载配置。
	const auto base_limit=CapacityOption(config,"rpc_client_node_limit",1024); // 每进程端点硬上限。
	const auto percent=CapacityOption(config,"rpc_client_soft_percent",80); // 首选提前分流阈值。
	if(percent>100){throw std::invalid_argument("rpc_client_soft_percent exceeds 100");} // 严格拒绝无效百分比。
	for(const auto& endpoint:endpoints){ // 只在节点快照变化时解析策略。
		if(endpoint.empty()||!seen.insert(endpoint).second){continue;} // 忽略空节点和重复注册。
		auto node=physical_nodes[endpoint].lock(); // 在途请求使原计数跨快照保留。
		if(!node){ // 首次出现物理节点。
			const auto limit=CapacityOption(config,"rpc_node_limit."+endpoint,base_limit); // 支持单节点限额。
			const auto weight=CapacityOption(config,"rpc_node_weight."+endpoint,1); // 相对处理权重。
			const auto soft=std::max<std::size_t>(1,limit/100*percent+(limit%100)*percent/100); // 避免乘法溢出。
			node=std::make_shared<RpcNodeLoad::Node>(endpoint,limit,weight,soft); // 固定策略，原子更新计数。
			physical_nodes[endpoint]=node; // 缓存弱引用。
		}
		snapshot->push_back(std::move(node)); // 保留有效节点身份。
	}
	capacity_nodes[service_name]=std::move(snapshot); // 发布不可变候选集合。
	for(auto iter=physical_nodes.begin();iter!=physical_nodes.end();){ // 清理无引用的离线节点。
		if(iter->second.expired()){iter=physical_nodes.erase(iter);}else{++iter;} // 避免节点地址无限积累。
	}
}
