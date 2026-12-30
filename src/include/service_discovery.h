#ifndef SERVICE_DISCOVERY_H
#define SERVICE_DISCOVERY_H

#include "zookeeperutil.h"
#include "consistent_hash.h"
#include "rpc_capacity.h" // 共享物理节点的在途预算。
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include <shared_mutex> 
#include <mutex>

class ServiceDiscovery
{
public:
    static ServiceDiscovery &GetInstance();
    void Init();
    bool Init(RpcDeadline deadline); // 连接注册中心沿用调用截止点。
    std::string GetTargetNode(const std::string &service_name, const std::string &key);
    std::string GetTargetNode(const std::string& service_name,const std::string& key,RpcDeadline deadline); // cache miss 受总期限约束。
	std::string GetAlternativeNode(const std::string& service_name,const std::string& key,
		const std::string& excluded_node);
	std::shared_ptr<RpcNodeLoad::Reservation> ReserveNode(const std::string& service_name,const std::string& key,const std::string& excluded="",RpcDeadline deadline=RpcDeadline::max()); // 选点并原子预留。

private:
    ServiceDiscovery() = default;
    ~ServiceDiscovery() = default;
    ServiceDiscovery(const ServiceDiscovery &) = delete;
    ServiceDiscovery &operator=(const ServiceDiscovery &) = delete;

    ZkClient m_zkClient;
    std::unordered_map<std::string, std::unique_ptr<ConsistentHash>> m_chash_map; 
    std::unordered_map<std::string, std::vector<std::string>> m_nodes_cache;      
	std::unordered_map<std::string,std::shared_ptr<const RpcNodeLoad::Nodes>> capacity_nodes; // 每服务不可变节点快照。
	std::unordered_map<std::string,std::weak_ptr<RpcNodeLoad::Node>> physical_nodes; // 跨服务共享端点预算，离线后不永久占内存。
	void UpdateCapacityLocked(const std::string& service_name,const std::vector<std::string>& endpoints); // 已持有发现写锁。
    
    
    std::shared_timed_mutex m_rw_mtx; 

    static void WatcherCallback(zhandle_t *zh, int type, int state, const char *path, void *watcherCtx);
    void UpdateCacheLocked(const std::string &service_name, const std::string &path);
};

#endif
