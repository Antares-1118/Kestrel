<p align="center">
  <img src="assets/kestrel-logo.png" alt="Kestrel Logo" width="900">
</p>

<p align="center"><strong>简体中文</strong> | <a href="README.en.md">English</a></p>

<p align="center"><strong>基于 C / C++ 的键值存储与向量检索服务</strong></p>
<p align="center">Key-value Engine with Similarity search, Tunable, REplication, and Local persistence</p>

## 项目介绍

Kestrel 将键值存储和向量近邻检索集成在同一个服务中。项目使用 NtyCo 协程处理网络连接，通过 RESP2 协议提供访问接口，并提供独立的 Python gRPC 网关，便于其他语言接入。

项目包含从网络通信、内存管理、存储引擎到持久化和复制的实现, 多项性能实测优于Redis, 可用于学习和二次开发。

## 功能特性

- **多种 KV 引擎**：支持哈希表、红黑树、跳表和数组，通过配置选择。
- **向量检索**：基于 hnswlib 实现 HNSW 索引，支持向量写入、查询、删除与近邻搜索。
- **持久化**：支持 RDB 快照、AOF 增量日志，以及向量索引保存与恢复；`SAVE` 启动后台保存。
- **主从复制**：包含全量同步与增量复制，可选择 sendfile 或 RDMA 全量传输，以及 network 或 eBPF 增量转发模式。
- **内存管理**：支持自定义内存池、系统分配器和 jemalloc。
- **多种接入方式**：提供命令行客户端、RESP2 接口和独立 gRPC 网关。

## 快速开始

### 环境与依赖

当前构建面向 Linux，需要 GCC、支持 C++17 的 G++、Make，以及支持 BPF 目标的 Clang。

Ubuntu / Debian 可安装以下构建依赖：

```bash
sudo apt update
sudo apt install build-essential clang llvm liburing-dev libibverbs-dev \
  libbpf-dev libelf-dev zlib1g-dev
```

默认 `make` 也会构建 RDMA 相关代码、eBPF 转发器和 BPF 对象，因此即使使用普通网络复制，也需要对应开发库。运行 RDMA 模式还需要可用的 RDMA 设备或相应软件环境；eBPF 探针加载需要内核支持与相应权限。

### 获取与编译

克隆仓库时添加 `--recurse-submodules`，或在已有仓库中执行：

```bash
git submodule update --init --recursive
make -j"$(nproc)"
```

生成的程序：

| 程序 | 用途 |
| --- | --- |
| `kvstore` | 存储服务 |
| `kvs_forwarder` | 独立 eBPF 增量转发进程 |

默认使用自定义内存池。切换分配器时应先清理再重新编译：

```bash
make clean
make MEMORY=system
# 使用 jemalloc 时，先安装 libjemalloc-dev，再执行 make MEMORY=jemalloc
```

### 启动与连接

在项目根目录执行：

```bash
./kvstore
# 也可以指定配置文件
./kvstore ./config/config.ini
```

Kestrel支持Redis字符串引擎基本操作, 输入以下命令进行体验：

```text
SET hello world
GET hello
MOD hello kestrel
EXIST hello
DEL hello
SAVE
```

`SET` 仅插入新键，键已存在时返回 `EXIST`；更新已有键使用 `MOD`。`SAVE` 返回表示后台保存已启动，不代表落盘完成。

## 配置

主配置文件为 [`config/config.ini`](config/config.ini)，默认使用 HASH 引擎、RDB 持久化、master 角色，并启用 128 维 cosine 向量索引。

| 配置项 | 作用 / 可选值 |
| --- | --- |
| `conn_info.port` | 服务监听端口，默认 `2000` |
| `kvs_engine.ENGINE` | `HASH`、`RBTREE`、`SKIPTABLE`、`ARRAY` |
| `file.file_path` | 持久化文件路径，默认 `kvs_file` |
| `persistence_mode.PERSISTENCE_MODE` | `RDB` 或 `AOF` |
| `replication.role` | `master` 或 `slave` |
| `replication.master_host` | 从节点连接的主节点地址 |
| `replication.sync_transport` | `sendfile` 或 `rdma` |
| `replication.replication_mode` | `network` 或 `ebpf` |
| `vector.vector_enabled` | 是否在启动时创建向量索引 |
| `vector.vector_dim` | 向量维度，默认 `128` |
| `vector.vector_capacity` | 初始索引容量，默认 `100000` |
| `vector.vector_metric` | 距离度量，默认 `cosine` |
| `vector.vector_m` | HNSW 图连接参数，默认 `16` |
| `vector.vector_ef_construction` | 索引构建参数，默认 `200` |
| `vector.vector_ef_search` | 搜索参数，默认 `200` |

部署主从节点时，请将示例配置中的 IP 改成实际地址，并为各实例使用独立的数据文件。从节点拒绝客户端写入。eBPF 转发器使用独立的 [`config/forwarder.ini`](config/forwarder.ini)。

## 向量检索

向量命令与 KV 命令共用服务端口：

| 命令 | 功能 |
| --- | --- |
| `VCREATE metric dimension capacity` | 创建索引，要求当前没有索引 |
| `VADD id value x1 ... xN` | 写入向量及关联值 |
| `VGET id` | 获取向量记录 |
| `VDEL id` | 删除向量记录 |
| `VSEARCH k x1 ... xN` | 查询最近的 k 条记录 |
| `VSAVE` | 保存向量索引 |
| `VLOAD` | 加载向量索引，要求当前索引为空；AOF 模式下不可用 |

`VADD` 和 `VSEARCH` 的向量分量数必须与索引维度一致。默认配置已创建索引，使用时可直接写入向量；若要手动执行 `VCREATE`，先将 `vector_enabled` 设为 `0` 并重启。

## gRPC 接入

网关作为独立 Python 进程，将 protobuf 请求转换为 RESP 请求。支持 Set、Get、Delete、VectorAdd、VectorGet、VectorDelete、VectorSearch 和 Save。

安装、协议生成及启动方式见 [gRPC 网关说明](gateway/README.md)，接口定义见 [`kvstore.proto`](gateway/proto/kvstore.proto)。

## 测试与性能实验

完整实测数据与测试口径见 [性能测试汇总](docs/PERFORMANCE.md)，涵盖 KV 引擎、持久化、内存分配、主从复制、流水线与向量检索。

```bash
# 向量引擎测试
make test-vector

# 构建测试与性能实验工具
make -C test
```

`test/` 还包含数据写入、读取、长命令、内存和向量性能测试工具。传输实验操作方法可参阅 [FULLSYNC.md](test/FULLSYNC.md)。性能结果受硬件、内核、配置及数据规模影响，应在目标环境中实测。

## 目录结构

```text
assets/             项目 Logo 等静态资源
config/             服务与转发器配置
src/
├── client/         命令行客户端
├── RESP2/          协议解析
├── network/        协程网络服务
├── kvengine/       KV 引擎与 HNSW 向量索引
├── persist/        快照、日志与后台保存
└── replication/    全量同步、增量复制与 eBPF 转发
gateway/            Python gRPC 网关与 protobuf 定义
test/               测试与性能实验工具
NtyCo/              协程库子模块
```

## 致谢

- [NtyCo](https://github.com/wangbojing/NtyCo)：协程网络库。
- [hnswlib](https://github.com/nmslib/hnswlib)：HNSW 向量近邻检索库。

第三方组件的许可与使用条件请参阅各自目录及上游仓库。
