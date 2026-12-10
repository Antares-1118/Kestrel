#!/usr/bin/env python3
"""独立 gRPC → RESP 网关；每个工作线程独占一个后端连接。"""
import argparse
from pathlib import Path
import sys
from concurrent.futures import ThreadPoolExecutor
import math
import socket
import threading

import grpc
# protoc 生成的模块使用同级绝对导入，将生成目录加入搜索路径。
sys.path.insert(0, str(Path(__file__).resolve().parent / "proto"))
import kvstore_pb2 as pb
import kvstore_pb2_grpc as rpc


class BackendError(Exception):
    pass

# 遍历 args 里每个 arg, 转化为字节流: 如果是 bytes，直接保留；否则转字符串再 encode() 成 bytes；全部结果放进 parts 列表
def encode(args):
    parts = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
    return b'*%d\r\n' % len(parts) + b''.join(
        b'$%d\r\n' % len(p) + p + b'\r\n' for p in parts)

# 递归解析 Redis RESP 响应: 解析 kvstore 返回的 RESP 响应，转换成 Python 数据
def read_reply(stream, depth=0):
    if depth > 8:
        raise ValueError('RESP nesting too deep')
    line = stream.readline(65537)
    if not line.endswith(b'\r\n'):
        raise OSError('incomplete backend response')
    kind, data = line[:1], line[1:-2]
    if kind == b'-':
        raise BackendError(data.decode(errors='replace'))
    if kind in (b'+', b':'):
        return data
    if kind in (b'$', b'*'):
        size = int(data)
        if size == -1:
            return None
        if size < 0 or size > 64 * 1024 * 1024:
            raise ValueError('invalid RESP length')
        if kind == b'*':
            return [read_reply(stream, depth + 1) for _ in range(size)]
        value = stream.read(size)
        if len(value) != size or stream.read(2) != b'\r\n':
            raise OSError('incomplete backend bulk response')
        return value
    raise ValueError('unsupported backend response')


class Gateway(rpc.KVStoreServicer):
    #保存后端地址和超时，创建线程局部存储、连接列表和锁。线程局部存储让每个工作线程独占自己的连接。
    def __init__(self, host, port, timeout):
        self.address = (host, port)
        self.timeout = timeout
        self.local = threading.local()
        self.connections = []
        self.lock = threading.Lock()
    #遍历连接列表，关闭读取流和 socket
    def close(self):
        for sock, stream in self.connections:
            stream.close()
            sock.close()

    def execute(self, context, *args):
        remaining = context.time_remaining()
        timeout = self.timeout if remaining is None else min(self.timeout, remaining)       # 计算超时：取网关配置与 RPC 剩余时间中的较小值
        if timeout <= 0:
            context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, 'request deadline expired')    # 超时则终止当前RPC请求
        connection = getattr(self.local, 'connection', None)                                # 获取当前线程的连接
        try:
            if connection is None:                                                          # 当前没有连接则建立连接
                sock = socket.create_connection(self.address, timeout=timeout)              # 建立 TCP 连接到 kvstore 后端
                connection = (sock, sock.makefile('rb'))    # 给 socket 包装一个只读二进制文件流，方便用 readline 读 RESP, 并打包 socket 对象和文件流
                self.local.connection = connection          # 把 (sock, stream) 这条连接绑定到当前线程
                with self.lock:                             # 自动加锁、解锁，保证临界区串行执行
                    self.connections.append(connection)     # 把新建的 (sock, stream) 连接加到全局连接列表，供 `close()` 统一关闭
            sock, stream = connection                       # 元组解包, 把里面两个元素分别赋值给变量 sock 和 stream
            sock.settimeout(timeout)                        # 给这个 TCP socket 设置 IO 超时
            sock.sendall(encode(args))                                                      # encode() 将参数编码为 RESP, sendall() 发送
            return read_reply(stream)                                                       # read_reply() 读取并解析响应
        except BackendError as exc:                                                         # 捕获后端返回的 RESP 错误, 然后终止当前 gRPC 请求, 返回状态码
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, str(exc))
        except (OSError, ValueError) as exc:                                                # 捕获两类异常(来自read_reply的()网络层面问题, RESP 解析出错)
            # 请求可能已执行，不能自动重试写命令。
            if connection:
                with self.lock:
                    self.connections.remove(connection)
                connection[1].close()
                connection[0].close()
                self.local.connection = None
            code = grpc.StatusCode.DEADLINE_EXCEEDED if isinstance(exc, TimeoutError) else grpc.StatusCode.UNAVAILABLE
            context.abort(code, str(exc))

    # 接口入口函数, context:携带gRPC 请求上下文, expected:期待后端返回的字节结果和*args:可变参数, 构造并返回成功状态
    def status(self, context, expected, *args):
        reply = self.execute(context, *args)                                                                            # 调用 execute 发命令给 kvstore、收 RESP 结果
        if reply != expected:                                                                                           # 校验后端返回值是不是预期值，业务返回不对就走错误分支
            code = grpc.StatusCode.ALREADY_EXISTS if reply == b'EXIST' else grpc.StatusCode.NOT_FOUND                   # 匹配错误：返回 EXIST → 已存在；其余不匹配 → 不存在，映射成 gRPC 标准码
            context.abort(code, reply.decode(errors='replace') if isinstance(reply, bytes) else 'unexpected response')  # 终止本次 gRPC 请求，把错误码和后端原始消息返回客户端
        return pb.StatusReply(message=reply.decode())                                                                   # 校验通过，把后端返回字节转字符串，包装成 proto 响应返回给 gRPC 调用者

    def Set(self, request, context): #调用 status 方法, 发送SET命令, 并预期后端返回 b'OK'
        return self.status(context, b'OK', 'SET', request.key, request.value)

    def Get(self, request, context): #调用 execute, 发送 GET key 命令，拿到 RESP 解析结果, 返回查找成功标记和原始字节
        value = self.execute(context, 'GET', request.key)
        return pb.ValueReply(found=value is not None, value=value or b'')

    def Delete(self, request, context): # 调用 status 方法, 发送 DEL 命令, 并预期后端返回 b'OK'
        return self.status(context, b'OK', 'DEL', request.key)

    def vector(self, values, context): # 向量预处理, 把每个浮点数格式化为 .9g 字符串列表，方便拼成 RESP 传给后端
        if not 1 <= len(values) <= 1021 or any(not math.isfinite(v) for v in values):# 校验参数合法性
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, 'vector must contain 1..1021 finite floats')
        return [format(v, '.9g') for v in values]

    def VectorAdd(self, request, context): # 调用 status 方法, 预处理向量, 发送 VADD 命令
        vector = self.vector(request.vector, context)
        return self.status(context, b'OK', 'VADD', request.id, request.value, *vector)

    def VectorGet(self, request, context): # 调用 execute, 预处理向量, 发送 VGET 命令
        value = self.execute(context, 'VGET', request.id)
        return pb.ValueReply(found=value is not None, value=value or b'')

    def VectorDelete(self, request, context): # 调用 status, 发送 VDEL 命令
        return self.status(context, b'OK', 'VDEL', request.id)

    def VectorSearch(self, request, context): # 调用 excute, 发送 VSEARCH 命令, 构造响应并返回客户端响应
        if not 1 <= request.k <= 10000:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, 'k must be 1..10000')
        vector = self.vector(request.vector, context)
        rows = self.execute(context, 'VSEARCH', request.k, *vector)
        try:
            return pb.VectorSearchReply(hits=[
                pb.VectorHit(id=int(row[0]), distance=float(row[1]), value=row[2]) for row in rows])
        except (TypeError, ValueError, IndexError):
            context.abort(grpc.StatusCode.INTERNAL, 'invalid vector search response')

    def Save(self, request, context):   # 调用 status, 发送 SAVE 命令
        return self.status(context, b'Background saving started', 'SAVE')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--listen', default='127.0.0.1:50051')
    parser.add_argument('--host', default='127.0.0.1', help='kvstore RESP 地址')
    parser.add_argument('--port', type=int, default=2000)
    parser.add_argument('--workers', type=int, default=8)
    parser.add_argument('--timeout', type=float, default=10)
    args = parser.parse_args()
    if args.workers <= 0 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error('workers 和 timeout 必须为正')
    gateway = Gateway(args.host, args.port, args.timeout)                   # 实例化网关
    server = grpc.server(ThreadPoolExecutor(max_workers=args.workers))      # 创建 gRPC 服务, 线程池大小为 workers；
    rpc.add_KVStoreServicer_to_server(gateway, server)                      # 注册 KVStore 服务
    if not server.add_insecure_port(args.listen):                           # 绑定 insecure 端口，绑定失败直接退出
        raise SystemExit('无法绑定 gRPC 地址')
    server.start()                                                          # 启动 gRPC 服务
    print(f'gRPC {args.listen} → RESP {args.host}:{args.port}', flush=True)
    try:
        server.wait_for_termination()                                       # wait_for_termination 阻塞运行，等待终止信号
    except KeyboardInterrupt:
        pass
    finally:
        server.stop(0).wait()
        gateway.close()


if __name__ == '__main__':
    main()
