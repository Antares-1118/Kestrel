# gRPC 网关

独立 Python 进程将 protobuf 请求转换为 RESP，连接现有 kvstore，无需修改存储服务。

在项目根目录执行：

```bash
python3 -m venv gateway/.venv
gateway/.venv/bin/pip install -r gateway/requirements.txt
gateway/.venv/bin/python -m grpc_tools.protoc -I gateway \
  --python_out=gateway --grpc_python_out=gateway gateway/kvstore.proto

# 先按原有方式启动 kvstore，再启动网关
gateway/.venv/bin/python gateway/server.py \
  --listen 127.0.0.1:50051 --host 127.0.0.1 --port 2000

# 示例会写入、查询和删除普通 KV 及向量数据
gateway/.venv/bin/python gateway/client_example.py --dim 128
```

接口定义见 `kvstore.proto`，其他语言可据此生成客户端。支持 Set、Get、Delete、VectorAdd、VectorGet、VectorDelete、VectorSearch、Save。

- Set 沿用后端语义：键已存在时返回 ALREADY_EXISTS，不覆盖。
- Get/VectorGet 通过 found 区分不存在与空值。
- VectorSearch 返回 ID、距离、value；距离语义由后端配置决定。
- Save 返回表示后台保存已启动，不能视为落盘完成。
- 默认 8 个工作线程，每个线程独占、复用一个后端连接。后端执行错误返回 FAILED_PRECONDITION；连接错误返回 UNAVAILABLE；超时返回 DEADLINE_EXCEEDED。
- 不自动重试：超时时写请求可能已经执行。
- 默认仅监听本机，使用明文 gRPC；需要跨机器访问时修改 --listen。
- 默认 gRPC 消息大小限制为 4MiB。
