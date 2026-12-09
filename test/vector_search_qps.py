#!/usr/bin/env python3
"""搜索已有向量索引，统计包含响应等待时间的 QPS，不负责插入数据。"""
import argparse
import random
import socket
import time

from vector_insert_qps import encode


def response(stream):
    line = stream.readline()
    if not line.endswith(b'\r\n'):
        raise RuntimeError('连接中断或响应不完整')
    kind, data = line[:1], line[1:-2]
    if kind == b'*':
        return [response(stream) for _ in range(int(data))]
    if kind == b'$':
        size = int(data)
        if size == -1:
            return None
        value = stream.read(size)
        if len(value) != size or stream.read(2) != b'\r\n':
            raise RuntimeError('bulk string 响应不完整')
        return value
    if kind == b'-':
        return RuntimeError(data.decode(errors='replace'))
    if kind in (b'+', b':'):
        return data
    raise RuntimeError('非预期响应：%r' % line)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backend', choices=['kvstore', 'redis', 'chromadb'], default='kvstore')
    parser.add_argument('--host', default='192.168.175.130')
    parser.add_argument('--port', type=int, default=2000)
    parser.add_argument('--key', help='Redis/ChromaDB 已有集合名，必填')
    parser.add_argument('--count', type=int, default=100000, help='搜索次数')
    parser.add_argument('--dim', type=int, default=128)
    parser.add_argument('--k', type=int, default=10)
    parser.add_argument('--ef', type=int, default=200, help='搜索候选集合大小')
    parser.add_argument('--batch', type=int, default=1, help='每批流水线请求数')
    parser.add_argument('--timeout', type=float, default=60)
    args = parser.parse_args()
    if (args.count <= 0 or args.batch <= 0 or not 1 <= args.dim <= 1021
            or not 1 <= args.k <= 10000 or args.ef < args.k or args.timeout <= 0):
        parser.error('次数、batch、timeout 必须为正，dim 为 1..1021，k 为 1..10000，ef >= k')
    if args.backend in ('redis', 'chromadb') and not args.key:
        parser.error('redis/chromadb 模式必须指定 --key')

    if args.backend == 'chromadb':
        from vector_chroma_qps import run
        return run(args, False)

    rng = random.Random(42)
    elapsed = 0.0
    success = errors = 0
    first_error = None
    with socket.create_connection((args.host, args.port), timeout=args.timeout) as sock:
        print(f'connfd = {sock.fileno()}', flush=True)
        with sock.makefile('rb') as stream:
            if args.backend == 'kvstore':
                sock.sendall(encode(['VEF', args.ef]))
                reply = response(stream)
                if reply != b'OK':
                    raise RuntimeError(f'设置 VEF 失败：{reply}')
            for offset in range(0, args.count, args.batch):
                size = min(args.batch, args.count - offset)
                commands = []
                # 数据生成和编码不计入搜索耗时。
                for _ in range(size):
                    vector = ['%.7g' % rng.uniform(-1, 1) for _ in range(args.dim)]
                    command = (['VSIM', args.key, 'VALUES', args.dim, *vector,
                                'COUNT', args.k, 'EF', args.ef, 'WITHSCORES', 'WITHATTRIBS']
                               if args.backend == 'redis' else ['VSEARCH', args.k, *vector])
                    commands.append(encode(command))
                payload = b''.join(commands)
                start = time.perf_counter()
                sock.sendall(payload)
                for _ in range(size):
                    reply = response(stream)
                    if isinstance(reply, list) and reply:
                        success += 1
                    else:
                        errors += 1
                        if first_error is None:
                            first_error = (str(reply) if isinstance(reply, Exception) else
                                           f'搜索返回 {reply!r}；请确认该地址的索引已有向量数据')
                            raise RuntimeError(first_error)
                    completed = success + errors
                    if completed % 10000 == 0 or completed == args.count:
                        elapsed += time.perf_counter() - start
                        print(f'sent {completed}/{args.count}, succeeded={success}, failed={errors}', flush=True)
                        start = time.perf_counter()
                elapsed += time.perf_counter() - start
    print(f'search count={args.count}, time used={elapsed * 1000:.3f} ms, qps={success / elapsed:.2f}')
    if first_error:
        print('首个错误：' + first_error)
    else:
        print(f'finished searching {success} queries')
    return 1 if errors else 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, ValueError) as exc:
        raise SystemExit('测试失败：' + str(exc))
