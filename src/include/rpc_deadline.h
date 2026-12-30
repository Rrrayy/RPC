#ifndef RPC_DEADLINE_H // 防止重复包含。
#define RPC_DEADLINE_H // 标记头文件已加载。
#include <chrono> // 使用单调时钟。
#include <cstddef> // 使用字节长度。
#include <cstdint> // 使用整数类型。
#include <sys/types.h> // 声明 ssize_t。
using RpcDeadline=std::chrono::steady_clock::time_point; // 一次调用共享的绝对截止时刻。
RpcDeadline MakeRpcDeadline(); // 读取总调用预算。
bool DeadlineExpired(RpcDeadline deadline); // 检查剩余预算。
int WaitForSocket(int file_descriptor,short events,RpcDeadline deadline); // 有界等待 socket 就绪。
ssize_t SendExactUntil(int file_descriptor,const char* buffer,std::size_t size,RpcDeadline deadline); // 有界发送完整帧。
ssize_t ReceiveExactUntil(int file_descriptor,char* buffer,std::size_t size,RpcDeadline deadline); // 有界接收完整帧。
#endif // RPC_DEADLINE_H
