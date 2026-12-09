"""两个 QPS 脚本共用的 ChromaDB HTTP 后端（需要 chromadb 1.x）。"""
import random
import time
import uuid


def run(args, insert):
    try:
        import chromadb
        from chromadb.config import Settings
    except ImportError:
        raise RuntimeError('请先安装：pip install "chromadb>=1.0,<2"')
    try:
        client = chromadb.HttpClient(host=args.host, port=args.port,
                                    settings=Settings(chroma_server_request_timeout_seconds=args.timeout))
        key = args.key or 'kvs-vector-bench-' + uuid.uuid4().hex
        if insert:
            # 创建新集合，避免 add 对重复 ID 的忽略被误计为成功。
            collection = client.create_collection(key, embedding_function=None, configuration={
                'hnsw': {'space': 'cosine', 'max_neighbors': args.m,
                         'ef_construction': args.ef, 'ef_search': 200}})
            if args.batch > client.get_max_batch_size():
                raise RuntimeError('batch 超过 ChromaDB 服务端允许的最大批大小')
        else:
            collection = client.get_collection(key, embedding_function=None)
            if collection.count() == 0:
                raise RuntimeError('集合为空，请先插入向量')
            collection.modify(configuration={'hnsw': {'ef_search': args.ef}})
        print(f'chromadb key={key}, batch={args.batch}', flush=True)
        rng = random.Random(42)
        elapsed = 0.0
        completed = 0
        next_progress = 10000
        for offset in range(0, args.count, args.batch):
            size = min(args.batch, args.count - offset)
            vectors = [[float('%.7g' % rng.uniform(-1, 1)) for _ in range(args.dim)]
                       for _ in range(size)]
            if insert:
                ids = [str(args.start_id + offset + i) for i in range(size)]
                metadata = [{'value': 'x' * args.value_size} for _ in range(size)]
            start = time.perf_counter()
            if insert:
                collection.add(ids=ids, embeddings=vectors, metadatas=metadata)
            else:
                result = collection.query(query_embeddings=vectors, n_results=args.k,
                                          include=['distances', 'metadatas'])
            elapsed += time.perf_counter() - start
            if not insert and (len(result['ids']) != size or any(not row for row in result['ids'])):
                raise RuntimeError('搜索返回空结果或结果数量异常')
            completed += size
            if completed >= next_progress or completed == args.count:
                print(f'sent {completed}/{args.count}, succeeded={completed}, failed=0', flush=True)
                next_progress = (completed // 10000 + 1) * 10000
        if insert and collection.count() != args.count:
            raise RuntimeError('插入后的集合记录数与预期不一致')
        action = 'insert' if insert else 'search'
        print(f'{action} count={completed}, time used={elapsed * 1000:.3f} ms, qps={completed / elapsed:.2f}')
        print(f'finished {action} {completed} records')
        return 0
    except Exception as exc:
        raise RuntimeError(f'ChromaDB：{exc}') from exc
