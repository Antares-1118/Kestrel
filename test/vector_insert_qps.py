#!/usr/bin/env python3
"""通过 TCP 批量发送 VADD，统计包含响应等待时间的插入吞吐。"""
import argparse
import json
import uuid
import random
import socket
import time


def encode(args):
    parts = [str(arg).encode() for arg in args]
    return b'*%d\r\n' % len(parts) + b''.join(
        b'$%d\r\n' % len(part) + part + b'\r\n' for part in parts)


def response(stream):
    # 支持当前引擎的简单字符串响应及 Redis 的整数响应。
    line = stream.readline()
    if not line.endswith(b'\r\n') or line[:1] not in (b'+', b'-', b':'):
        raise RuntimeError('连接中断或收到非预期响应：%r' % line)
    return line


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backend', choices=['kvstore', 'redis', 'chromadb'], default='kvstore', help='目标后端')
    parser.add_argument('--key', help='Redis 向量集合名，默认使用随机新键')
    parser.add_argument('--m', type=int, default=16, help='Redis 建图 M，需与 kvstore 配置对齐')
    parser.add_argument('--ef', type=int, default=200, help='Redis 建图 EF，需与 kvstore 配置对齐')
    parser.add_argument('--host', default='192.168.175.130', help='服务器地址')
    parser.add_argument('--port', type=int, default=2000, help='服务器端口')
    parser.add_argument('--count', type=int, default=100000, help='插入记录数')
    parser.add_argument('--dim', type=int, default=128, help='向量维度')
    parser.add_argument('--batch', type=int, default=1, help='每批流水线发送数，1 表示逐条等待')
    parser.add_argument('--start-id', type=int, default=1, help='起始记录 ID')
    parser.add_argument('--value-size', type=int, default=100, help='字符串值字节数')
    parser.add_argument('--timeout', type=float, default=60, help='套接字超时秒数')
    args = parser.parse_args()
    if (args.m < 2 or args.m > 128 or args.ef <= 0 or args.count <= 0 or args.batch <= 0 or not 1 <= args.dim <= 1021
            or not 0 <= args.value_size <= 1024 * 1024 or args.timeout <= 0
            or args.start_id < 0 or args.start_id + args.count > 2**64):
        parser.error('记录数、批大小和超时必须为正，维度为 1..1021，值长度为 0..1048576，ID 必须在 uint64 范围内')

    if args.backend == 'chromadb':
        from vector_chroma_qps import run
        return run(args, True)

    rng = random.Random(42)
    value = 'x' * args.value_size
    attributes = json.dumps({'value': value}, separators=(',', ':'))
    key = args.key or 'kvs:vector:bench:' + uuid.uuid4().hex
    if args.backend == 'redis':
        print(f'redis key={key}, M={args.m}, EF={args.ef}, quantization=NOQUANT', flush=True)
    elapsed = 0.0
    success = 0
    errors = 0
    first_error = None
    with socket.create_connection((args.host, args.port), timeout=args.timeout) as sock:
        print(f'connfd = {sock.fileno()}', flush=True)
        with sock.makefile('rb') as stream:
            for offset in range(0, args.count, args.batch):
                size = min(args.batch, args.count - offset)
                # 在计时外生成数据和编码，每次只保留一批，避免预生成全部记录占用大量内存。
                commands = []
                for i in range(size):
                    record_id = args.start_id + offset + i
                    vector = ['%.7g' % rng.uniform(-1, 1) for _ in range(args.dim)]
                    if args.backend == 'redis':
                        # 使用未量化向量，并用 JSON 属性保存同样的字符串值。
                        command = ['VADD', key, 'VALUES', args.dim, *vector,
                                   record_id, 'NOQUANT', 'M', args.m, 'EF', args.ef,
                                   'SETATTR', attributes]
                    else:
                        command = ['VADD', record_id, value, *vector]
                    commands.append(encode(command))
                payload = b''.join(commands)
                start = time.perf_counter()
                sock.sendall(payload)
                for _ in range(size):
                    reply = response(stream)
                    expected = b':1\r\n' if args.backend == 'redis' else b'+OK\r\n'
                    if reply == expected:
                        success += 1
                    else:
                        errors += 1
                        if first_error is None:
                            first_error = ('Redis 返回 0，记录未新增；请使用新集合名或未使用的 ID'
                                           if reply == b':0\r\n' else reply.decode(errors='replace').strip())
                    # 每处理一万条响应及最后一条响应时刷新进度。
                    completed = success + errors
                    if completed % 10000 == 0 or completed == args.count:
                        elapsed += time.perf_counter() - start
                        print(f'sent {completed}/{args.count}, succeeded={success}, failed={errors}', flush=True)
                        start = time.perf_counter()
                elapsed += time.perf_counter() - start
    time_used = max(1, int(elapsed * 1000))
    print(f'insert start={args.start_id}, count={args.count}, '
          f'time used={time_used} ms, qps={success * 1000 // time_used}')
    if first_error:
        print(f'succeeded={success}, failed={errors}')
        print('首个错误：' + first_error)
    else:
        print(f'finished sending {success} records')
    return 1 if errors else 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError) as exc:
        raise SystemExit('测试失败：' + str(exc))
