# HNSW 向量引擎

通过 C ABI 接入 hnswlib，普通 KV 引擎与单个向量索引并存。C 代码包含
`src/kvengine/kvs_hnsw.h`；C++ 管理空间对象、HNSW 索引和 ID 对应的向量/字符串。

## 构建与验证

```sh
 git submodule update --init --recursive
 make kvstore -j4
 make test-vector
 python3 test/vector_tcp_test.py
```

最后一个测试启动独立端口的临时服务端，不使用生产配置或数据。
C 文件由 gcc 编译，C++ 文件由 g++ 编译，服务端由 g++ 链接，需要 C++17。

## 命令

服务启动时根据配置自动创建空索引，无需执行 VCREATE。例如下面的命令示例使用：

```ini
[vector]
vector_enabled = 1
vector_metric = l2
vector_dim = 3
vector_capacity = 10000
vector_m = 16
vector_ef_construction = 200
vector_ef_search = 200
```

仓库默认配置为 cosine、128 维、容量 100000，M 和两个 ef 分别为 16、200、200。
设置 vector_enabled=0 可跳过启动创建；VCREATE 保留用于手动创建。
配置非法或创建失败时服务启动失败。插入脚本不再发送 VCREATE，维度需与配置一致，
容量应覆盖所有记录，重复运行需要选择未使用的起始 ID。

以下命令可通过 RESP2 客户端发送；字符串值支持二进制数据。

```text
VADD 1 "hello" 1 0 0
VADD 2 "world" 0 1 0
VSEARCH 2 1 0 0
VGET 1
VDEL 2
VEF 100
VSAVE
```

| 命令 | 参数与行为 |
| --- | --- |
| VCREATE metric dim capacity | 创建索引，已有索引时拒绝；metric 为 l2、ip 或 cosine |
| VADD id value x1 ... xD | 插入向量与值；ID 为无符号 64 位整数，重复 ID 拒绝 |
| VSEARCH k x1 ... xD | 返回按距离升序排列的嵌套数组，每条为 `[ID, distance, value]`，字段为 bulk string |
| VGET id | 返回值；ID 不存在时返回 RESP null |
| VDEL id | 删除，允许后续复用容量；ID 不存在时报错 |
| VEF ef | 设置查询 ef，初始值 200，建议不小于 k |
| VSAVE | 同步保存到配置 `file_path` 加 `.vector` 后缀 |
| VLOAD | 从上述文件加载，只允许在尚未创建索引或索引为空时执行；成功后采用快照参数 |

维度为 1..1021（受现有 RESP 最大参数数 1024 限制），k 为 1..10000。
容量固定，最大允许 10000000；请按可用内存选择，创建索引会预分配内存。
M、ef_construction 和查询 ef 从启动配置读取。所有分量必须为有限浮点数。
L2 返回平方欧氏距离，IP 返回 `1 - dot`，cosine 自动归一化后返回
`1 - cosine_similarity`，拒绝零向量。距离越小越相似。

## 存储与生命周期

内部空间对象比 HNSW 索引存活更久。C API 的 get 返回独立分配的副本，
调用者用 `kvs_hnsw_free` 释放。搜索由调用者提供输出数组，实际数量通过
count 返回。API 错误通过返回值和线程局部 `kvs_hnsw_error()` 暴露。
索引操作使用互斥锁；调用者负责确保销毁时没有其他调用正在执行。
命令层串行访问单个全局索引，快照和搜索会阻塞当前请求处理。

快照保存元数据、原始记录（cosine 保存归一化向量）和字符串，加载时重建图，
不保证重建前后近似搜索结果完全一致。保存使用同目录临时文件和 rename，
但没有 fsync，不承诺断电持久性。格式版本为 KVSVEC01，数字使用本机字节序，
仅用于同架构恢复。快照文件应来自受信任的本地存储。

服务重启后先执行 VLOAD；不会自动加载。普通 SAVE、AOF、主从快照及增量复制
均不包含向量数据。副本拒绝修改向量的命令。该版本的向量功能适用于单机，
需要分布式一致性时应先扩展上述持久化和复制链路。

C++ 分配使用标准分配器，不计入项目自定义内存池统计。记录表和图各保存一份
向量，选容量时需要同时计入这部分内存。VADD 不提供原位更新，修改可通过
VDEL 后 VADD 完成，这两个命令不构成原子事务。

快照加载通过只读私有 mmap 映射读取，逐字段检查边界，完成或失败时自动解除映射。
映射按需调页，不代表一次性把文件全部读入物理内存；向量和字符串仍复制到引擎，
并重建 HNSW 图。加载期间不得原地修改或截断快照文件。
