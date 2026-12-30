#include "rpc_deadline.h" // deadline 工具声明。
#include "rpc_application.h" // 读取调用期限配置。
#include <algorithm> // 限制 poll 等待毫秒数。
#include <cerrno> // 设置超时错误码。
#include <climits> // 限制 poll 参数范围。
#include <poll.h> // 等待 socket 就绪。
#include <stdexcept> // 报告无效配置。
#include <string> // 解析十进制配置值。
#include <sys/socket.h> // 非阻塞收发标志。
RpcDeadline MakeRpcDeadline(){ // 每次调用只创建一次绝对截止点。
	const auto text=RpcApplication::GetConfig().Load("rpc_call_timeout_ms"); // 读取总预算。
	std::int64_t timeout=5000; // 默认五秒。
	if(!text.empty()){ // 只有显式配置才解析。
		std::size_t parsed=0; // 记录解析长度。
		try{timeout=std::stoll(text,&parsed);} // 解析毫秒数。
		catch(const std::exception&){throw std::invalid_argument("invalid rpc_call_timeout_ms");} // 拒绝静默回退。
		if(parsed!=text.size()||timeout<=0||timeout>3600000){throw std::invalid_argument("rpc_call_timeout_ms must be between 1 and 3600000");} // 限定 1ms 至 1h。
	}
	return std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout); // 之后各阶段共享。
}
bool DeadlineExpired(RpcDeadline deadline){return std::chrono::steady_clock::now()>=deadline;} // steady_clock 避免墙上时间跳变。
int WaitForSocket(int file_descriptor,short events,RpcDeadline deadline){ // 重试信号中断但不重置期限。
	for(;;){ // EINTR 后重新计算剩余时间。
		const auto now=std::chrono::steady_clock::now(); // 读取单调时刻。
		if(now>=deadline){errno=ETIMEDOUT;return 0;} // 预算耗尽。
		const auto remaining=std::chrono::ceil<std::chrono::milliseconds>(deadline-now).count(); // poll 使用整数毫秒。
		const int wait_ms=static_cast<int>(std::min<std::int64_t>(remaining,INT_MAX)); // 防止转换溢出。
		pollfd descriptor{file_descriptor,events,0}; // 只观察目标连接。
		const int result=::poll(&descriptor,1,wait_ms); // 等待可读或可写。
		if(result<0&&errno==EINTR){continue;} // 信号中断后仍使用原期限。
		if(result==0){errno=ETIMEDOUT;return 0;} // 等待时间耗尽。
		if(result<0){return -1;} // 返回真实 poll 错误。
		if(std::chrono::steady_clock::now()>=deadline){errno=ETIMEDOUT;return 0;} // 可读事件与 deadline 同时到达时期限优先。
		if((descriptor.revents&(POLLERR|POLLHUP|POLLNVAL))!=0&&(descriptor.revents&events)==0){errno=ECONNRESET;return -1;} // 对端错误或关闭。
		return 1; // socket 已就绪。
	}
}
ssize_t SendExactUntil(int file_descriptor,const char* buffer,std::size_t size,RpcDeadline deadline){ // 有界发送完整帧。
	std::size_t total_sent=0; // 记录已发送字节。
	while(total_sent<size){ // 处理短写。
		if(WaitForSocket(file_descriptor,POLLOUT,deadline)<=0){return -1;} // 等待也受总期限约束。
		const ssize_t sent=::send(file_descriptor,buffer+total_sent,size-total_sent,MSG_NOSIGNAL|MSG_DONTWAIT); // 单次非阻塞发送。
		if(sent<0&&(errno==EINTR||errno==EAGAIN||errno==EWOULDBLOCK)){continue;} // 重试但不刷新期限。
		if(sent<=0){return -1;} // 返回发送失败。
		total_sent+=static_cast<std::size_t>(sent); // 累加进度。
	}
	return static_cast<ssize_t>(total_sent); // 完整帧已发送。
}
ssize_t ReceiveExactUntil(int file_descriptor,char* buffer,std::size_t size,RpcDeadline deadline){ // 有界接收完整字段。
	std::size_t total_read=0; // 记录已读取字节。
	while(total_read<size){ // 处理短读。
		if(WaitForSocket(file_descriptor,POLLIN,deadline)<=0){return -1;} // 等待使用剩余预算。
		const ssize_t received=::recv(file_descriptor,buffer+total_read,size-total_read,MSG_DONTWAIT); // 单次非阻塞接收。
		if(received==0){return 0;} // 对端有序关闭。
		if(received<0&&(errno==EINTR||errno==EAGAIN||errno==EWOULDBLOCK)){continue;} // 重试但不延长调用。
		if(received<0){return -1;} // 返回真实 socket 错误。
		total_read+=static_cast<std::size_t>(received); // 累加进度。
	}
	return static_cast<ssize_t>(total_read); // 完整字段已读取。
}
