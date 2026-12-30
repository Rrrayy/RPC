import argparse # 接收构建目录。
import pathlib # 管理临时测试配置。
import socket # 通过真实 TCP 发送协议帧。
import struct # 编解码网络长度。
import subprocess # 启动独立服务和客户端。
import tempfile # 避免污染源码目录。
import time # 为启动和响应设置期限。

def varint(value): # 编码 Protobuf 非负整数。
	result=bytearray() # 收集字节。
	while value>127: # 分组写入。
		result.append((value&127)|128) # 标记后续字节。
		value>>=7 # 继续编码高位。
	result.append(value) # 终止字节。
	return bytes(result) # 返回不可变输入。

def field(number,value): # 编码长度字段。
	return varint((number<<3)|2)+varint(len(value))+value # Protobuf 标准长度格式。

def frame(identifier,username=b"normal",body=None,service=b"UserServiceRpc"): # 使用现有协议。
	if body is None: # 默认构造正常业务参数。
		body=field(1,username)+field(2,b"test") # 已有 LoginRequst。
	header=field(1,service)+field(2,b"login")+varint(24)+varint(len(body))+varint(32)+varint(identifier) # RpcHeader。
	payload=struct.pack("!I",len(header))+header+body # total_len 包括 header_len 字段。
	return struct.pack("!I",len(payload))+payload # total_len 不包括自身。

def exact(connection,size): # 处理短读。
	result=bytearray() # 接收响应字节。
	while len(result)<size: # 直到完整响应。
		part=connection.recv(size-len(result)) # socket 已配置超时。
		if not part: # 对端关闭。
			raise EOFError("connection closed") # 明确失败。
		result.extend(part) # 保存数据。
	return bytes(result) # 返回完整帧。

def response(connection): # 解析足够的响应字段。
	size=struct.unpack("!I",exact(connection,4))[0] # 网络序响应长度。
	assert 0<size<=4*1024*1024,"invalid response length" # 防止测试驱动无界读取。
	data=exact(connection,size) # 读取完整信封。
	position=0 # 当前解码偏移。
	def read_varint(): # 解码一个可变长整数。
		nonlocal position # 更新外部偏移。
		value=0 # 累积结果。
		for shift in range(0,70,7): # 最大十字节。
			byte=data[position] # 截断自动报错。
			position+=1 # 消耗字节。
			value|=(byte&127)<<shift # 累积低七位。
			if byte<128:return value # 整数结束。
		raise ValueError("bad varint") # 拒绝超长整数。
	values={} # 保存信封字段。
	while position<len(data): # 解析已知 wire 类型。
		tag=read_varint() # 字段编号与类型。
		if tag&7==0:values[tag>>3]=read_varint() # 整数字段。
		elif tag&7==2: # 长度字段。
			length=read_varint() # 字符串或 payload 长度。
			values[tag>>3]=data[position:position+length] # 保存原始字节。
			position+=length # 跳过长度字段。
		else:raise ValueError("unexpected wire type") # 协议变化时明确报错。
	return values.get(4,0),values.get(1,0),values.get(2,b"") # request_id、error_code、error_message。

def run(build): # 需要本地 ZooKeeper 监听 2181。
	binary=str(pathlib.Path(build).resolve()/"capacity_rpc_test") # 使用本次构建结果。
	reset_deadline=time.monotonic()+8 # 等待上一轮测试进程关闭自己的临时节点。
	while True: # 只读检查，不改动共享注册中心中的节点。
		check=subprocess.run(["/usr/share/zookeeper/bin/zkCli.sh","-server","127.0.0.1:2181"],input="ls /UserServiceRpc\nquit\n",capture_output=True,text=True,timeout=5) # 查看测试服务子节点。
		check_output=check.stdout+check.stderr # CLI 输出位于不同流，统一检查。
		if "Node does not exist: /UserServiceRpc" in check_output or "[]" in check_output:break # 没有遗留服务即可开始。
		if check.returncode!=0 or time.monotonic()>=reset_deadline:raise RuntimeError("capacity integration requires an idle UserServiceRpc ZooKeeper namespace") # 有其他运行节点时安全停止。
		time.sleep(0.1) # 给刚退出的测试服务会话时间清理临时节点。
	with tempfile.TemporaryDirectory(prefix="rpc-capacity-") as directory: # 独立测试目录。
		root=pathlib.Path(directory) # 所有门和配置均在此目录。
		gate=root/"release" # 文件存在代表结束业务等待。
		probe=socket.socket() # 获取空闲监听端口。
		probe.bind(("127.0.0.1",0)) # 由内核分配。
		port=probe.getsockname()[1] # 记录端口。
		probe.close() # 交给真实 Provider。
		config=root/"server.conf" # 服务端配置。
		settings=f"rpcserverip=127.0.0.1\nrpcserverport={port}\nzookeeperip=127.0.0.1\nzookeeperport=2181\nrpc_workers=1\nrpc_queue_limit=1\nrpc_input_bytes=4096\nrpc_output_bytes=32768\ncapacity_gate={gate}\n" # 严格小容量便于故障注入。
		config.write_text(settings+"capacity_test_mode=server\n") # 启动前设置。
		with (root/"server.log").open("w+") as log: # 限定到测试业务输出。
			server=subprocess.Popen([binary,"-i",str(config)],stdout=log,stderr=log) # 真实进程。
			try: # 任一步失败都停止测试服务。
				deadline=time.monotonic()+15 # 启动有界等待。
				while True: # 等待监听就绪。
					try:connection=socket.create_connection(("127.0.0.1",port),timeout=0.3);break # 成功后继续。
					except OSError: # 服务仍在注册或启动。
						if server.poll() is not None or time.monotonic()>deadline:raise RuntimeError("server startup failed") # 返回明确错误。
						time.sleep(0.02) # 等待真实启动，不用于竞争测试排序。
				connection.settimeout(3) # 后续接收均有界。
				connection.sendall(b"".join(frame(index,b"async") for index in range(1,7))) # 方法返回后异步执行仍占两个名额。
				rejected=[response(connection) for _ in range(4)] # IO 线程必须立即回复四条拒绝。
				assert all(code==6 and message==b"SERVER_OVERLOADED" for _,code,message in rejected),rejected # 被拒绝任务未执行。
				assert len({identifier for identifier,_,_ in rejected})==4 # 关联编号唯一。
				gate.touch() # 放行执行与等待中的两个任务。
				accepted=[response(connection) for _ in range(2)] # 等待已接收请求完成。
				assert all(code==0 for _,code,_ in accepted),accepted # 两个任务正常结束。
				assert {item[0] for item in rejected+accepted}==set(range(1,7)) # 每条请求恰好一个回复。
				connection.sendall(frame(7)) # 撤压后复用同一连接。
				assert response(connection)[:2]==(7,0) # 服务恢复。
				connection.sendall(frame(8,body=b"\x0a\xff")) # 参数截断。
				assert response(connection)[:2]==(8,3) # 错误参数释放容量。
				connection.sendall(frame(9,b"throw")) # 注入业务异常。
				assert response(connection)[:2]==(9,7) # 异常明确返回。
				connection.sendall(frame(10,b"x"*5000)) # 超出输入预算。
				assert response(connection)[:2]==(10,6) # 字节准入拒绝。
				connection.sendall(frame(11)) # 异常与拒绝后继续正常调用。
				assert response(connection)[:2]==(11,0) # 资源归还成功。
				gate.unlink() # 固定新的跨客户端满载窗口。
				peer=socket.create_connection(("127.0.0.1",port),timeout=3) # 第二个客户端不共享本地计数。
				connection.sendall(frame(101,b"hold")+frame(105,service=b"Missing")) # 通过后续错误响应确认前帧已处理。
				assert response(connection)[:2]==(105,1) # 同连接 FIFO 确认第一条已准入。
				peer.sendall(frame(102,b"hold")+frame(104,service=b"Missing")) # 第二客户端占用等待预算。
				assert response(peer)[:2]==(104,1) # 无 sleep 猜测，确认第二条已经处理。
				third=socket.create_connection(("127.0.0.1",port),timeout=3) # 第三个独立客户端。
				third.sendall(frame(103)) # 总量必须跨连接限制。
				assert response(third)[:2]==(103,6) # 不能绕过服务端准入。
				third.close();gate.touch() # 释放容量。
				assert response(connection)[:2]==(101,0) # 第一个客户端恢复。
				assert response(peer)[:2]==(102,0) # 第二个客户端恢复。
				peer.close() # 回收测试连接。
				connection.sendall(frame(12,b"large")) # 单响应超过配置输出预算。
				try:response(connection);raise AssertionError("oversized output not closed") # 应关闭慢输出连接。
				except (EOFError,ConnectionResetError):pass # 连接明确失败。
				connection.close() # 回收客户端描述符。
				gate.unlink() # 为公开客户端重新阻塞第一条任务。
				client=root/"client.conf" # 普通客户端配置。
				client.write_text(settings+"rpc_client_node_limit=1\n") # 同进程每节点只允许一个在途。
				result=subprocess.run([binary,"-i",str(client)],capture_output=True,text=True,timeout=15) # 真正 Stub、Channel、ZK 集成。
				assert result.returncode==0,result.stdout+result.stderr # 公开路径不得漏释放名额。
				print("wire overload, IDs, recovery, invalid input, exception, output limit passed") # 简洁结果。
				print(result.stdout.strip()) # 公开调用验证结果。
				client.write_text(settings+"rpc_call_timeout_ms=250\ncapacity_test_mode=deadline-client\n") # 小总预算驱动同步和异步超时。
				result=subprocess.run([binary,"-i",str(client)],capture_output=True,text=True,timeout=12) # deadline、迟到帧与连接复用。
				assert result.returncode==0,result.stdout+result.stderr # 检查真实公开调用路径。
				print(result.stdout.strip()) # 简洁显示验收结果。
				probe=socket.socket() # 分配第二节点端口。
				probe.bind(("127.0.0.1",0)) # 避免写死测试端口。
				second_port=probe.getsockname()[1] # 保存端点。
				probe.close() # 交给第二个真实 Provider。
				second_config=root/"second.conf" # 保持独立配置。
				second_config.write_text(settings.replace(f"rpcserverport={port}",f"rpcserverport={second_port}")+"capacity_test_mode=server\n") # 同一服务的第二实例。
				second=subprocess.Popen([binary,"-i",str(second_config)],stdout=log,stderr=log) # 启动独立服务进程。
				try: # 单独管理第二实例生命周期。
					deadline=time.monotonic()+10 # 等待注册与监听。
					while True: # 监听前已经完成 ZK 注册。
						try:socket.create_connection(("127.0.0.1",second_port),timeout=0.3).close();break # 确认准备完成。
						except OSError: # 继续等待。
							if second.poll() is not None or time.monotonic()>deadline:raise RuntimeError("second startup failed") # 有界失败。
							time.sleep(0.02) # 启动轮询。
					client.write_text(settings+"rpc_client_node_limit=1\ncapacity_test_mode=routing\n") # 两个物理节点使用相同限制。
					result=subprocess.run([binary,"-i",str(client)],capture_output=True,text=True,timeout=15) # 新进程取得新发现快照。
					assert result.returncode==0,result.stdout+result.stderr # 热点 key 应能分流。
					print(result.stdout.strip()) # 简洁输出。
				finally: # 不遗留测试服务。
					second.terminate() # 停止第二实例。
					try:second.wait(timeout=3) # 等待进程退出。
					except subprocess.TimeoutExpired:second.kill();second.wait() # 清理测试异常。
			finally: # 始终结束由测试创建的服务。
				server.terminate() # 此处不声称验证优雅停机。
				try:server.wait(timeout=3) # 等待退出。
				except subprocess.TimeoutExpired:server.kill();server.wait() # 卡住时只杀测试进程。

if __name__=="__main__": # 独立运行入口。
	parser=argparse.ArgumentParser() # 支持不同构建目录。
	parser.add_argument("--build",required=True) # 指定刚编译的二进制目录。
	run(parser.parse_args().build) # 运行完整协议测试。
