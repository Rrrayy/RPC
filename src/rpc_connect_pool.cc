#include "rpc_connect_pool.h"
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h> // 临时将新连接设为非阻塞。
#include <poll.h> // 建连使用调用的剩余预算。
#include <algorithm> // 限制 poll 参数。
#include <climits> // 限制毫秒等待范围。
#include <cstdint> // 定义整数范围类型。
#include <sys/socket.h>
#include <unistd.h>
#include "rpc_logger.h"

bool BorrowFailure::can_failover()const{
	// Resource exhaustion is not evidence that another service endpoint is healthy.
	return error==BorrowError::connect_failed&&
		(system_error==ECONNREFUSED||system_error==ETIMEDOUT||
		 system_error==EHOSTUNREACH||system_error==ENETUNREACH||system_error==ECONNRESET);
}

std::string BorrowFailure::describe()const{
	const char* reason="none";
	switch(error){
		case BorrowError::pool_full:reason="pool_full";break;
		case BorrowError::socket_failed:reason="socket_failed";break;
		case BorrowError::connect_failed:reason="connect_failed";break;
		case BorrowError::none:break;
	}
	return std::string(reason)+" errno="+std::to_string(system_error);
}

std::map<std::string,std::uint64_t> RpcConnectPool::GetFailureCounts(){
	std::lock_guard<std::mutex> lock(m_global_mtx);
	return m_failures;
}

// 假设每个 IP:Port 最多建立 1024 个长连接（必须是 2 的幂）
static const int MAX_CONN_SIZE = 1024;

RpcConnectPool &RpcConnectPool::GetInstance() {
    static RpcConnectPool instance;
    return instance;
}

RpcConnectPool::RpcConnectPool() : m_max_conn_per_node(MAX_CONN_SIZE) {}

RpcConnectPool::~RpcConnectPool() {
    std::lock_guard<std::mutex> lock(m_global_mtx);
    for (auto &pair : m_pools) {
        int fd;
        while (pair.second->free_fds->pop(fd)) {
            close(fd);
        }
        delete pair.second;
    }
}

//预热连接
void RpcConnectPool::WarmUp(const std::string &ip, uint16_t port, int count) {
    std::string key = ip + ":" + std::to_string(port);
    ConnectionBucket *bucket = nullptr;

    // 1. 确保 Bucket 存在
    {
        std::lock_guard<std::mutex> lock(m_global_mtx);
        auto it = m_pools.find(key);
        if (it == m_pools.end()) {
            bucket = new ConnectionBucket(MAX_CONN_SIZE);
            m_pools[key] = bucket;
        } else {
            bucket = it->second;
        }
    }

    int success_count = 0;
    // 2. 循环建立连接
    for (int i = 0; i < count; ++i) {
        // 检查是否超过最大连接限制
        if (bucket->active_count.load() >= m_max_conn_per_node) break;

        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd == -1) continue;

        // 设置非阻塞/禁用Nagle
        int opt = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

        struct sockaddr_in addr;
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = inet_addr(ip.c_str());

        // 执行握手
        if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0) {
            // 成功后，原子增加计数并推入无锁队列
            bucket->active_count.fetch_add(1);
            if (!bucket->free_fds->push(fd)) {
                // 队列若满（理论上由 active_count 控制不会发生），则回滚
                close(fd);
                bucket->active_count.fetch_sub(1);
            } else {
                success_count++;
            }
        } else {
            close(fd);
        }
    }
    LOG(INFO) << "[ConnectPool] WarmUp complete: " << success_count << " connections ready for " << key;
}

int RpcConnectPool::BorrowConnection(const std::string& ip,uint16_t port,BorrowFailure* failure,std::chrono::milliseconds wait_timeout){
	return BorrowConnection(ip,port,std::chrono::steady_clock::now()+wait_timeout,failure); // 兼容旧接口。
}

int RpcConnectPool::BorrowConnection(const std::string& ip,std::uint16_t port,RpcDeadline deadline,BorrowFailure* failure){
	const std::string key=ip+":"+std::to_string(port);

	if(failure!=nullptr){
		*failure=BorrowFailure{};
	}

	auto fail=[&](BorrowError error,int system_error){
		const BorrowFailure result{error,system_error};

		if(failure!=nullptr){
			*failure=result;
		}

		std::lock_guard<std::mutex> lock(m_global_mtx);
		++m_failures[key+" "+result.describe()];
		return -1;
	};

	ConnectionBucket* bucket=nullptr;

	{
		std::lock_guard<std::mutex> lock(m_global_mtx);
		auto iter=m_pools.find(key);

		if(iter==m_pools.end()){
			bucket=new ConnectionBucket(MAX_CONN_SIZE);
			m_pools[key]=bucket;
		}else{
			bucket=iter->second;
		}
	}

	while(true){
		std::unique_lock<std::mutex> lock(m_global_mtx);

		int fd=-1;
		if(std::chrono::steady_clock::now()>=deadline){lock.unlock();return fail(BorrowError::pool_full,ETIMEDOUT);} // 到期后连空闲连接也不再分配。

		if(bucket->free_fds->pop(fd)){
			return fd;
		}

		if(bucket->active_count.load(std::memory_order_relaxed)<m_max_conn_per_node){
			bucket->active_count.fetch_add(1,std::memory_order_relaxed);
			lock.unlock();

			fd=socket(AF_INET,SOCK_STREAM|SOCK_NONBLOCK,0); // connect 不能阻塞越过 deadline。

			if(fd==-1){
				const int system_error=errno;

				{
					std::lock_guard<std::mutex> state_lock(m_global_mtx);
					bucket->active_count.fetch_sub(1,std::memory_order_relaxed);
					++m_pool_change_version;
				}

				m_connection_returned_cv.notify_all();
				return fail(BorrowError::socket_failed,system_error);
			}

			int opt=1;
			setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&opt,sizeof(opt));

			struct sockaddr_in address{};
			address.sin_family=AF_INET;
			address.sin_port=htons(port);
			address.sin_addr.s_addr=inet_addr(ip.c_str());

			int connection_result=connect(fd,reinterpret_cast<struct sockaddr*>(&address),sizeof(address)); // 非阻塞建连。
			int system_error=errno; // 保存首次 errno。
			if(connection_result<0&&system_error==EINPROGRESS){ // 等待握手结束。
				pollfd descriptor{fd,POLLOUT,0}; // 观察连接完成。
				for(;;){ // EINTR 后继续使用绝对截止点。
					const auto now=std::chrono::steady_clock::now(); // 读取剩余预算。
					if(now>=deadline){system_error=ETIMEDOUT;break;} // 不开始过期等待。
					const auto remaining=std::chrono::ceil<std::chrono::milliseconds>(deadline-now).count(); // 计算剩余毫秒。
					const int wait_ms=static_cast<int>(std::min<std::int64_t>(remaining,INT_MAX)); // 限制 poll 参数。
					const int ready=poll(&descriptor,1,wait_ms); // 等待同一预算。
					if(ready<0&&errno==EINTR){continue;} // 信号中断后重算。
					if(ready==0){system_error=ETIMEDOUT;break;} // 连接期限耗尽。
					if(ready<0){system_error=errno;break;} // poll 错误。
					if(std::chrono::steady_clock::now()>=deadline){system_error=ETIMEDOUT;break;} // 成功事件也不能跨过绝对截止点。
					socklen_t error_length=sizeof(system_error); // 查询真实 connect 结果。
					if(getsockopt(fd,SOL_SOCKET,SO_ERROR,&system_error,&error_length)<0){system_error=errno;} // 读取内核连接状态。
					break;
				}
				connection_result=system_error==0?0:-1; // 成功时清除 EINPROGRESS 状态。
			}
			if(connection_result==0&&std::chrono::steady_clock::now()>=deadline){connection_result=-1;system_error=ETIMEDOUT;} // 即时 connect 也不得越过期限返回。
			if(connection_result==0){const int flags=fcntl(fd,F_GETFL,0);if(flags>=0){fcntl(fd,F_SETFL,flags&~O_NONBLOCK);}return fd;} // 归还连接前恢复阻塞标志，实际 IO helper 仍用 MSG_DONTWAIT。
			if(connection_result<0&&system_error!=ETIMEDOUT&&system_error!=EINPROGRESS){/* keep concrete connect error */} // 保留拒绝或网络错误。
			close(fd);

			{
				std::lock_guard<std::mutex> state_lock(m_global_mtx);
				bucket->active_count.fetch_sub(1,std::memory_order_relaxed);
				++m_pool_change_version;
			}

			m_connection_returned_cv.notify_all();
			return fail(BorrowError::connect_failed,system_error);
		}

		const std::uint64_t observed_version=m_pool_change_version;
		const auto wait_result=m_connection_returned_cv.wait_until(lock,deadline,
			[&]{
				return m_pool_change_version!=observed_version;
			}
		);

		if(!wait_result){
			if(bucket->free_fds->pop(fd)){
				return fd;
			}

			lock.unlock();
			return fail(BorrowError::pool_full,ETIMEDOUT);
		}
	}
}

void RpcConnectPool::ReturnConnection(const std::string& ip,uint16_t port,int fd,bool is_bad){
	const std::string key=ip+":"+std::to_string(port);
	bool close_connection=is_bad;
	bool notify_waiters=false;

	{
		std::lock_guard<std::mutex> lock(m_global_mtx);
		auto iter=m_pools.find(key);

		if(iter==m_pools.end()){
			close_connection=true;
		}else{
			ConnectionBucket* bucket=iter->second;

			if(is_bad){
				bucket->active_count.fetch_sub(1,std::memory_order_relaxed);
				notify_waiters=true;
			}else if(!bucket->free_fds->push(fd)){
				bucket->active_count.fetch_sub(1,std::memory_order_relaxed);
				close_connection=true;
				notify_waiters=true;
			}else{
				notify_waiters=true;
			}

			if(notify_waiters){
				++m_pool_change_version;
			}
		}
	}

	if(close_connection){
		close(fd);
	}

	if(notify_waiters){
		m_connection_returned_cv.notify_all();
	}
}
