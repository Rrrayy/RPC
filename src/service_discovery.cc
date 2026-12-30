#include "service_discovery.h"
#include "rpc_logger.h"
#include "rpc_application.h" // 启动前设置容量参数。
#include <algorithm> // 计算阈值上限。

ServiceDiscovery &ServiceDiscovery::GetInstance()
{
    static ServiceDiscovery instance;
    return instance;
}

void ServiceDiscovery::Init()
{
    Init(std::chrono::steady_clock::now()+std::chrono::seconds(10)); // 启动入口使用有界等待。
}
bool ServiceDiscovery::Init(RpcDeadline deadline){return m_zkClient.Start(deadline);} // 连接注册中心使用调用剩余预算。

std::string ServiceDiscovery::GetTargetNode(const std::string &service_name, const std::string &key)
{
	return GetTargetNode(service_name,key,std::chrono::steady_clock::now()+std::chrono::seconds(10)); // 保留原接口且有界等待。
}

std::string ServiceDiscovery::GetTargetNode(const std::string& service_name,const std::string& key,RpcDeadline deadline){ // cache miss 走异步 ZooKeeper 查询。
    {
        std::shared_lock<std::shared_timed_mutex> read_lock(m_rw_mtx);
        auto iter=m_chash_map.find(service_name);
        if(iter!=m_chash_map.end()){
            std::string target_node=iter->second->GetTargetNode(key);
            if(!target_node.empty()){
                return target_node;
            }
        }
    }

    // 如果还没有该服务，需要去 ZK 拉取（此时不能加锁，因为网络请求很慢）
    std::string path = "/" + service_name;
    std::vector<std::string> new_nodes = m_zkClient.GetChildren(path.c_str(),WatcherCallback,this,deadline); // 不刷新调用期限。

    {
        // 拉取到数据后，加写锁（独占锁）更新内部数据结构
        std::unique_lock<std::shared_timed_mutex> write_lock(m_rw_mtx);
        auto iter=m_chash_map.find(service_name);
        if(iter==m_chash_map.end()){
            m_chash_map[service_name]=
                std::unique_ptr<ConsistentHash>(new ConsistentHash());
            iter=m_chash_map.find(service_name);
        }

        if(!new_nodes.empty()){
			UpdateCapacityLocked(service_name,new_nodes); // 验证容量成功后再发布地址。
            iter->second->UpdateNodes(new_nodes);
            m_nodes_cache[service_name]=new_nodes;
        }

        return iter->second->GetTargetNode(key);
    }
}

std::string ServiceDiscovery::GetAlternativeNode(const std::string& service_name,
	const std::string& key,const std::string& excluded_node){
	// Only consult the current snapshot; do not hammer ZooKeeper on connection failure.
	std::shared_lock<std::shared_timed_mutex> lock(m_rw_mtx);
	const auto iter=m_chash_map.find(service_name);
	if(iter==m_chash_map.end()){return "";}
	return iter->second->GetTargetNode(key,excluded_node);
}

std::shared_ptr<RpcNodeLoad::Reservation> ServiceDiscovery::ReserveNode(const std::string& service_name,const std::string& key,const std::string& excluded,RpcDeadline deadline){ // 哈希和容量选择沿用同一个绝对期限。
	if(deadline==RpcDeadline::max()){deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);} // 兼容调用者未提供期限。
	std::string primary; // 保存一致性哈希首选。
	if(excluded.empty()){primary=GetTargetNode(service_name,key,deadline);} // 首次发现可以异步等待。
	else{primary=GetAlternativeNode(service_name,key,excluded);} // 备用查询只看本地快照。
	std::shared_ptr<const RpcNodeLoad::Nodes> nodes; // 保活不可变物理节点列表。
	{std::shared_lock<std::shared_timed_mutex> lock(m_rw_mtx);const auto iter=capacity_nodes.find(service_name);if(iter==capacity_nodes.end()){return {};}nodes=iter->second;} // 复制快照指针。
	if(std::chrono::steady_clock::now()>=deadline){return {};} // 过期请求不能再预留容量。
	return RpcNodeLoad::Select(*nodes,primary,excluded); // 最多尝试三台实例。
}

void ServiceDiscovery::WatcherCallback(zhandle_t *zh, int type, int state, const char *path, void *watcherCtx)
{
    if (type == ZOO_CHILD_EVENT)
    { 
        ServiceDiscovery *sd = static_cast<ServiceDiscovery *>(watcherCtx);
        std::string path_str = path;
        std::string service_name = path_str.substr(1); 

        // 千万不要在这里加锁！先发起阻塞网络请求获取最新节点
        std::vector<std::string> new_nodes = sd->m_zkClient.GetChildren(path_str.c_str(),WatcherCallback,sd,std::chrono::steady_clock::now()+std::chrono::seconds(10)); // Watcher 自身刷新期限。
        
        // 拿到数据后，再加写锁更新内存结构
        std::unique_lock<std::shared_timed_mutex> lock(sd->m_rw_mtx);
		try{sd->UpdateCapacityLocked(service_name,new_nodes);} // C 回调边界隔离无效配置。
		catch(const std::exception& error){LOG(ERROR)<<"capacity snapshot rejected: "<<error.what();return;} // 保留最近有效地址。
        if (sd->m_chash_map.find(service_name) != sd->m_chash_map.end()) {
            sd->m_chash_map[service_name]->UpdateNodes(new_nodes);
        }
        sd->m_nodes_cache[service_name] = new_nodes;
    }
}
