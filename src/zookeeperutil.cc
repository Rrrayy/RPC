#include "zookeeperutil.h"
#include "rpc_application.h"     
#include <mutex>
#include <chrono>
#include "rpc_logger.h"           
#include <condition_variable>
#include <memory>
#include <utility>

std::mutex cv_mutex;
std::condition_variable cv;
bool is_connected = false;

void global_watcher(zhandle_t *zh, int type, int status, const char *path, void *watcherCtx) {
    if (type == ZOO_SESSION_EVENT) {
        if (status == ZOO_CONNECTED_STATE) {
            std::lock_guard<std::mutex> lock(cv_mutex);
            is_connected = true;
        }
    }
    cv.notify_all();
}

ZkClient::ZkClient() : m_zhandle(nullptr) {}

ZkClient::~ZkClient() {
    if (m_zhandle != nullptr) {
        zookeeper_close(m_zhandle);
    }
}

void ZkClient::Start() {
	if(!Start(std::chrono::steady_clock::now()+std::chrono::seconds(10))){LOG(ERROR)<<"connect to zookeeper timed out";} // 保留服务端启动接口的有界等待。
}

bool ZkClient::Start(RpcDeadline deadline){
	if(std::chrono::steady_clock::now()>=deadline){return false;} // 过期调用不创建注册中心连接。
	{
	std::lock_guard<std::mutex> start_lock(m_start_mutex); // 只串行创建 handle，不串行占用等待时间。
	if(m_zhandle==nullptr){ // 之前初始化失败时允许重试。
    std::string host = RpcApplication::GetInstance().GetConfig().Load("zookeeperip");
    std::string port = RpcApplication::GetInstance().GetConfig().Load("zookeeperport");
    std::string connstr = host + ":" + port;
	{
	std::lock_guard<std::mutex> lock(cv_mutex);
	is_connected=false;
	}
    m_zhandle = zookeeper_init(connstr.c_str(), global_watcher, 6000, nullptr, nullptr, 0);
    if (nullptr == m_zhandle) {
        LOG(ERROR) << "zookeeper_init error";
        return false; // 调用方按自身 deadline 返回错误。
    }
    }
}

    std::unique_lock<std::mutex> lock(cv_mutex);
	const bool connected=cv.wait_until(lock,deadline,[]{return is_connected;}); // 只等待剩余预算。
	if(!connected||std::chrono::steady_clock::now()>=deadline){LOG(ERROR)<<"connect to zookeeper deadline exceeded";return false;} // handle 保留以供后续调用。
	if(!m_connected.exchange(true)){LOG(INFO)<<"zookeeper_init success";} // 首次成功连接只记录一次。
	return true; // 会话可用。
}

void ZkClient::Create(const char *path, const char *data, int datalen, int state) {
    char path_buffer[128];
    int bufferlen = sizeof(path_buffer);

    int flag = zoo_exists(m_zhandle, path, 0, nullptr);
    if (flag == ZNONODE) {
        flag = zoo_create(m_zhandle, path, data, datalen, &ZOO_OPEN_ACL_UNSAFE, state, path_buffer, bufferlen);
        if (flag == ZOK) {
            LOG(INFO) << "znode create success... path:" << path;
        }else if(flag==ZNODEEXISTS){
			LOG(INFO)<<"znode already exists path: "<<path;
		} else {
            LOG(ERROR) << "znode create failed... path:" << path;
            exit(EXIT_FAILURE);
        }
    }
}

std::string ZkClient::GetData(const char *path) {
    char buf[64] = {0};
    int bufferlen = sizeof(buf);

    int flag = zoo_get(m_zhandle, path, 0, buf, &bufferlen, nullptr);
    if (flag != ZOK) {
        LOG(ERROR) << "zoo_get error";
        return "";
    }
    return std::string(buf,static_cast<std::size_t>(bufferlen));
}

std::vector<std::string> ZkClient::GetChildren(const char* path, watcher_fn fn, void* cbContext) {
	return GetChildren(path,fn,cbContext,std::chrono::steady_clock::now()+std::chrono::seconds(10)); // 兼容已有 watcher 调用。
}

namespace{ // 异步 ZooKeeper 回调结果由调用方共享。
struct ChildResult{std::mutex mutex;std::condition_variable changed;bool complete=false;int code=ZSYSTEMERROR;std::vector<std::string> children;}; // 有界等待状态。
void CompleteChildren(int code,const String_vector* children,const void* context){ // ZooKeeper 线程上的完成回调。
	auto* owner=static_cast<std::shared_ptr<ChildResult>*>(const_cast<void*>(context)); // 接回异步请求所有权。
	std::unique_ptr<std::shared_ptr<ChildResult>> request(owner); // 回调负责释放上下文包装。
	const auto result=*request; // 保持状态到通知完成。
	{std::lock_guard<std::mutex> lock(result->mutex);result->code=code; // 发布结果。
		if(code==ZOK&&children!=nullptr){for(int index=0;index<children->count;++index){result->children.emplace_back(children->data[index]);}} // 子节点名就是已注册端点。
		result->complete=true; // 即使失败也唤醒等待者。
	}
	result->changed.notify_all(); // 允许等待调用检查原始 deadline。
}
}
std::vector<std::string> ZkClient::GetChildren(const char* path,watcher_fn watcher,void* watcher_context,RpcDeadline deadline){ // 不同步等待 ZooKeeper 网络。
	if(m_zhandle==nullptr||path==nullptr||std::chrono::steady_clock::now()>=deadline){return {};} // 前置检查。
	auto result=std::make_shared<ChildResult>(); // 调用者持有回调状态。
	auto* callback_context=new std::shared_ptr<ChildResult>(result); // 异步完成时自动回收。
	const int submitted=zoo_awget_children(m_zhandle,path,watcher,watcher_context,CompleteChildren,callback_context); // 注册一次异步查询。
	if(submitted!=ZOK){delete callback_context;LOG(ERROR)<<"zoo_awget_children failed, code="<<submitted;return {};} // 提交失败不泄漏包装。
	std::unique_lock<std::mutex> lock(result->mutex); // 保护结果与唤醒。
	if(!result->changed.wait_until(lock,deadline,[&](){return result->complete;})||std::chrono::steady_clock::now()>=deadline){LOG(ERROR)<<"service discovery deadline exceeded: "<<path;return {};} // timeout 后回调仍拥有状态并会自行释放。
	if(result->code!=ZOK){LOG(ERROR)<<"zoo_awget_children failed, code="<<result->code;return {};} // 不返回失败快照。
	return result->children; // 复制出的独立快照。
}
