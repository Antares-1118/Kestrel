#!/usr/bin/env python3
"""示例会写入数据；每次生成新 key 和向量 ID。"""
import argparse
import uuid
import grpc
import kvstore_pb2 as pb
import kvstore_pb2_grpc as rpc

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--target', default='127.0.0.1:50051')
parser.add_argument('--dim', type=int, default=128, help='与服务端向量维度一致')
args = parser.parse_args()
if not 1 <= args.dim <= 1021:
    parser.error('dim 必须为 1..1021')
key = ('grpc-example-' + uuid.uuid4().hex).encode()
record_id = uuid.uuid4().int & ((1 << 64) - 1)
with grpc.insecure_channel(args.target) as channel:
    client = rpc.KVStoreStub(channel)
    print(client.Set(pb.SetRequest(key=key, value=b'hello'), timeout=10))
    print(client.Get(pb.KeyRequest(key=key), timeout=10))
    vector = [1.0] + [0.0] * (args.dim - 1)
    print(client.VectorAdd(pb.VectorAddRequest(id=record_id, value=b'vector', vector=vector), timeout=10))
    print(client.VectorSearch(pb.VectorSearchRequest(vector=vector, k=3), timeout=10))
    print(client.VectorDelete(pb.VectorIdRequest(id=record_id), timeout=10))
    print(client.Delete(pb.KeyRequest(key=key), timeout=10))
