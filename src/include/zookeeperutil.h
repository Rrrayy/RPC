#ifndef _zookeeperutil_h_
#define _zookeeperutil_h_

#include<semaphore.h>
#include<zookeeper/zookeeper.h>
#include<vector>
#include<string>
#include<mutex>
#include<atomic>
#include "rpc_deadline.h" // ZooKeeper 等待使用调用剩余时间。

class ZkClient{
public:
    ZkClient();
    ~ZkClient();
    //启动连接zkserver
    void Start();
    //在zkserver中根据指定的path创建新节点 
    void Create(const char* path , const char* data , int datalen, int state=0);
    //根据参数指定的znode结点路径或节点值
    std::string GetData(const char* path);
    std::vector<std::string> GetChildren(const char* path, watcher_fn in, void* cbContext);
    std::vector<std::string> GetChildren(const char* path,watcher_fn in,void* cbContext,RpcDeadline deadline); // 异步查询后有界等待。
    bool Start(RpcDeadline deadline); // 会话连接不超过调用总预算。
private:
    zhandle_t* m_zhandle;
    std::mutex m_start_mutex; // 串行初始化 handle。
	std::atomic<bool> m_connected{false}; // 只记录首次连接日志，不重复刷屏。
};
#endif
