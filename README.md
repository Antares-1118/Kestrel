# KESTREL
Key-value Engine with Similarity search, Tunable, REplication, and Local persistence
## 简介
基于协程的网络服务基础设计的KV存储服务, 支持基于字符串和向量的KV数据内存存储和持久化.

## 功能特性
- 存储引擎: 支持字符串索引与向量索引, 支持高效向量存储、索引和检索
- 网络服务: 基于协程(Ntyco)开发的网络服务, 实现异步网络io.
- 全量持久化: 支持将内存中数据全量落盘到二进制快照文件中, 加载数据时解析二进制文件.
- 增量持久化: 支持实时向日志文件中追加用户对数据库的修改操作, 加载数据时解析并回放日志.
- 主从同步: 支持多模式主从同步, 实现高效数据同步.
- 分级页式空闲链表内存池: 对 8 B 至 4KB 的对象采用分级页内分配, 对更大的对象采用页对齐的连续空间分配, 并通过空闲链表实现回收与相邻块合并.
- RESP2: 支持Redis序列化协议.
- 支持批量指令/不限消息长度: 客户端发送RESP2编码后拼接的多命令/超长字节流, 服务端通过双缓冲区机制, 持续将recv到的临时缓冲区的内容搬运到消息缓冲区并动态扩容, 同时解析并消费消息缓冲区中的完整消息.

## 快速开始

### 加载子模块
```
git submodule update --init
```
加载时遇到网络问题可配置代理:
```
git config --global http.proxy http://x.x.x.x:<port>
git config --global https.proxy http://x.x.x.x:<port>
```
### 编译(存储服务和客户端)
```
cd kvstore      #进入项目目录
make            #编译kvstore程序/转发程序/客户端程序
```
编译时提供三种内存池(custom, system, jemalloc), 可以通过替换 `Makefile` 中 `MEMORY` 的值实现, 其中custom表示使用自定义内存池, system表示使用libc提供的内存池, jemalloc表示使用jemalloc

### 服务属性配置
通过修改 `/config/config.ini` 修改服务属性，包括开放端口、持久化文件路径、持久化方式、存储引擎和校验模式。

### 主节点
```
./kvstore               #启动主节点
```
### 从节点
准备连接从节点时，若主节点配置了 `replication_mode = ebpf`，先在主节点机器的独立终端启动转发器：
将 `config/forwarder.ini` 中的 `slave_host` 改为从节点地址，`replication_port` 与从节点配置一致；主从均设置 `replication_mode = ebpf`。
```
sudo ./kvs_forwarder "$(pgrep -x -n kvstore)"
```
在从节点机器启动服务：
```
./kvstore               #将从节点 config/config.ini 中的 role 更改为 slave
```
主节点可以在转发器启动前正常读写；`network` 模式无需启动转发器。

### 客户端操作
```
./kvs_client <ip> <port> #开启客户端并连接节点, 输入命令+空行+回车发送一条完整的命令

SET "key" "value"        #设置键值对
GET "key"                #查找Key
MOD "key"  "value"       #修改键值对
DEL "key"                #删除key所在的键值对
ECHO                     #原样返回传入的字符串
SAVE                     #全量持久化
```
## 通用引擎性能测试

### 编译测试文件
```
cd kvstore/test
make
```
#### 1.对比不同引擎下的qps(多次测试取平均值)

##### 测试方案
使用redis-benchmark测试, 切换不同引擎, 插入10w条随机数据并校验
```
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -r 100000 -q -t set,get
```
##### 测试结果
|method|HASH|ARRAY|RBTREE|SKIPTABLE|redis|
|---|---|---|---|---|---|
|set_qps|35855|8550|28319|24591|36310|
|get_qps|36192|6708|29459|23995|36724|

##### 基础功能的实现
<details>
<summary>基础服务的实现</summary>
1.网络层服务: 节点启动时, 开启监听来自客户端的连接, 启动一个server协程, 持续accpet连接, 并为每个连接创建一个server_reader协程处理消息

2.消息接收与响应: 节点收到来自客户端的消息后, 扩容接收缓冲区, 使用resp_decode_request_inplace_cached()原地解析接收缓冲区RESP协议的消息, 返回消息完整性, 如果不完整, 继续接收后再次解析, 如果完整, 执行命令, 扩容响应缓冲区, 并发送响应

3.统一命令接口: 通过 engines[] 数组集中登记各个引擎的操作接口, 启动时, select_engine() 根据配置文件在这个数组中查找对应引擎, 并初始化 active_engine, 通过调用active_engine.ops->set/get/mod执行对应引擎的操作

4.命令识别与分发: 入口函数kvs_filter_protocol(), 对于接收缓冲区中解析成功的RESP, 首先标准化命令类型, 通过统一操作接口执行操作, 并返回响应
</details>


<summary>HASH引擎</summary>
1. 哈希函数: 基于 FNV‑1a 算法, 简单高效
2. 哈希表支持扩容缩容: 负载高于70%时扩容; 负载低于12.5%时缩容

</details>

#### 2.全量持久化测试

##### 2.1 功能测试
###### 测试方案
将10w条数值作为kv插入服务后保存快照, 服务宕机后, 重新启动并加载快照, 随后校验一致性
```
以RDB持久化模式启动服务:
./kvstore

启动脚本插入10w条数据:
./test/insert_data <ip> <port> <start> <count>

校验数据:
./test/get_data <ip> <port>
```
##### 2.2 SAVE指令对性能的测试
###### 测试方案
将指定数量的记录插入服务后保存快照，QPS = 插入记录数 / 从开始插入到确认保存完成的总秒数。
三种模式均使用客户端单调时钟计时，包含插入、保存请求及等待保存完成的时间，不包含建连。
kvstore 模式发送普通 `SAVE`，读取 `<快照路径>.bgsave.status`，等状态变为 `SAVED` 后结束计时。状态文件只包含 `RUNNING`、`SAVED` 或 `FAILED`，不记录分阶段耗时。整体 QPS = 插入记录数 / 从第一条插入前到检测到保存完成的耗时，包含网络往返和轮询检测延迟。未指定状态文件路径时，自动查找当前目录和上一级目录中的 `*.bgsave.status`；只有找到唯一文件时才使用，未找到或找到多个时提示通过最后一个参数指定。查找在 `SAVE` 请求成功后执行，因此首次保存生成的状态文件也能找到；测试程序需要能够读取服务端的该文件。Redis 后台保存模式同样包含完成状态的轮询检测延迟。
```
启动服务:
./kvstore

运行程序（kvstore 和 Redis 模式统计插入加保存的整体 QPS，insert 模式统计插入 QPS）:
./test/save_qps [kvstore|redis-save|redis-bgsave|insert] <ip> <port> <record-count>

# 不指定模式时默认使用 kvstore
./test/save_qps <ip> <port> <record-count>
./test/save_qps kvstore <ip> <port> <record-count> [status-file]
./test/save_qps redis-save <ip> <port> <record-count>
./test/save_qps redis-bgsave <ip> <port> <record-count>
./test/save_qps insert <ip> <port> <record-count>
```

###### 测试结果

|Data|kvstore|redis-save|redis-bgsave|
|---|---|---|---|
|100w|49266|49512|50426|
|10w|47212|44999|42125|
|1w|32969|23444|17971|
|1k|9454|3835|2629|

kvstore仅插入不保存情况的qps为**49318**

##### 全量持久化的实现
<details>
<summary>保存</summary>
1. BGSAVE: 为了避免save操作阻塞主进程处理消息, 基于写时复制的特性, 使用子进程完成全量持久化, 具体而言, 收到全量持久化指令时, 执行 入口函数kvs_bgsave_start(), 入口函数fork()出一个子进程, 在后台执行持久化
2. 落盘: 采用io_uring 异步提交写请求的策略, 具体而言, 分配两块缓冲区。序列化内存数据并填充一块缓冲区, 填满后，通过 io_uring 提交异步写入，同时继续向另一块缓冲区序列化数据。复用缓冲区前会确认写入完成，避免覆盖尚未写出的数据, 所有写请求完成后，再调用 fsync() 确保文件数据落盘，最后通过 rename() 替换正式快照
</details>
<details>
<summary>加载</summary>
使用mmap映射磁盘中的文件到进程虚拟地址, 读时内核页缓存→用户态，省去read系统调用里的一次缓冲区拷贝, 加载完成后, 按偏移解析记录, 并校验crc, 最后将记录插入存储引擎
</details>

#### 3.增量持久化测试

##### 3.1 功能测试
##### 测试方案
将10w条数值作为kv插入服务, 服务宕机后, 重新启动并加载操作日志, 随后校验一致性
```
以AOF持久化模式启动服务:
./kvstore

启动脚本插入10w条数据:
./test/insert_data <ip> <port> <start> <count>

校验数据:
./test/get_data <ip> <port>
```
##### 3.2 性能测试
##### 测试方案
对比echo/AOF开启/关闭状态下的插入qps
```
以AOF持久化模式启动服务:
./kvstore

使用redis-benchmark进行echo
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -q echo hello

使用redis-benchmark进行插入10w条数据:
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -q -t set
```
##### 测试结果
|method|echo|AOF关闭|AOF开启|
|---|---|---|---|
|kvstore|36643|36589|35663|
|redis|37936|37341|14285|

##### 增量持久化的实现
<details>
<summary>保存</summary>
独立线程负责落盘: AOF模式下, 写成功时落盘, 触发落盘频率高, 为避免落盘阻塞主线程处理请求, 采用独立线程落盘的策略
</details>
<summary>加载</summary>
使用mmap映射磁盘中的文件到进程虚拟地址, 读时内核页缓存→用户态，省去read系统调用里的一次缓冲区拷贝, 加载完成后, 按偏移解析记录, 并校验crc, 最后将记录插入存储引擎
</details>

#### 4.不同内存方案对比

##### 测试方案
保持其他参数不变, 对比自定义内存池/libc内存方案/jemalloc在连续插入删除10w条连续数据时, 节点的虚拟内存/物理内存的起始值/峰值/终止值和
```
./mem_test $(pgrep -n -x kvstore) <ip> <port> <start> <count>
```
##### 测试结果
|custome|Start VmRSS|Peak VmRSS|End VmRSS|Start VmSize|Peak VmSize|End VmSize|
|---|---|---|---|---|---|---|
|首次插入10w条并删除|1528|11188|2880|65616|65632|65616|
|删除后重新插入10w条,第2轮|2880|11188|2880|65616|65632|65616|
|删除后重新插入10w条,第n轮|2880|11188|2880|65616|65632|65616|
|删除后重新插入10w条,第5轮|2880|11188|2880|65616|65632|65616|

|malloc|Start VmRSS|Peak VmRSS|End VmRSS|Start VmSize|Peak VmSize|End VmSize|
|---|---|---|---|---|---|---|
|首次插入10w条并删除|2608|11048|2776|90004|98328|96264|
|删除后重新插入10w条,第2轮|2776|11048|2776|96264|98820|96264|
|删除后重新插入10w条,第n轮|2776|11048|2776|96264|98820|96264|
|删除后重新插入10w条,第5轮|2776|11048|2776|96264|98820|96264|

|jemalloc|Start VmRSS|Peak VmRSS|End VmRSS|Start VmSize|Peak VmSize|End VmSize|
|---|---|---|---|---|---|---|
|首次插入10w条并删除|4716|15052|10056|44844|54076|54060|
|删除后重新插入10w条,第2轮|10056|15492|9140|54060|54076|58156|
|删除后重新插入10w条,第3轮|9140|15248|9880|58156|58172|58156|
|删除后重新插入10w条,第4轮|9880|14522|8796|58156|58172|58156|
|删除后重新插入10w条,第5轮|8796|14522|8444|58156|58172|58156|

##### 内存池实现
<details>
<summary>内存池</summary>
1. 对外接口统一, 底层有三种后端
2. 内存分配: 使用分级页式分配, 

小对象(小于4096B)分配时, 查找该等级还有空闲块的页, 没有可用页时，从大空闲区间中取出一页, 将该页并且切分多个小对象大小的块, 页内每个空闲块的开头存放“下一个空闲块地址”(free_ptr → 空闲块 → 空闲块 → 空闲块 → NULL), 分配时直接摘掉链表头

大对象(大于4096B)分配时, 向上对齐到整页，从空闲区间链表中寻找第一个足够大的区间, 同时创建 large_alloc_t，记录地址和分配大小，便于释放

3.内存释放和回收

小对象先根据地址计算页号, 通过 page_index[] 找到所属页，再把块插回页内空闲链表, 页中还有其他对象：只归还这个小块, 整页全部空闲：移除页描述信息，把整页归还大空闲链表

大对象则查找 large_list，取得分配大小，将整个区间归还

归还区间时，按地址顺序插入，与前后相邻的空闲区间合并。随后调用madvise()

</details>

#### 5.主从同步测试

##### 5.1功能测试
###### 测试方案
分两次插入共计10w条连续数据, 首先启动主节点并插入前5w条数据, 从节点连接主节点进行首次同步, 随后向主节点插入后5w条数据(增量同步), 随后向从节点发送GET请求, 校验数据一致性
```
启动主节点:
./kvstore

启动脚本插入前5w条数据:
./test/insert_data <ip> <port> 1 50000

准备连接从节点前，在主节点机器的独立终端启动转发程序（仅 ebpf 模式）:
sudo ./kvs_forwarder "$(pgrep -x -n kvstore)"           #仅测入口时添加 --capture-only，不启动从节点

启动从节点:
./kvstore                      #从节点 config 中 role = slave

启动脚本插入后5w条数据:
./test/insert_data <ip> <port> 50001 50000

校验数据:
./test/get_data <ip> <port>
```

##### 5.2已有数据同步性能测试
##### 测试方案
使用iperf3测试tcp吞吐, 使用与存储程序相同的sendfile与rdma传输机制测试 1GB文件 传输速度
```
tcp吞吐测试:
sudo ip link set dev <ensxx> mtu 4200    #调整MTU以减少Soft-RoCEv2头部开销
iperf3 -s                                #主节点所在机器运行
iperf3 -c <主节点IP>                      #从节点所在机器运行
```
```
sendfile传输测试: 
./sendfile_bench server <server-ip> <port>              #从节点运行
./sendfile_bench client <server-ip> <port> "file_path"  #主节点运行
```
```
rdma传输测试: 

<server-ip> <port>                  #从节点运行
./rdma_bench client <server-ip> <port> "file_path"      #主节点运行
```

##### 测试结果
|Method|rate|
|---|---|
|iperf3|368 MiB/s|
|sendfile|326 MiB/s|
|rdma|132 MiB/s|

##### 已有数据同步的实现
<details>
<summary>已有数据同步</summary>
两种方案: rdma 和 sendfile

1. rdma: 主节点收到来自从节点的KVS_SYNC指令后, 启动处理同步请求的入口kvs_sync_master(), 调用kvs_sync_snapshot()进行一次bgsave, 等待快照保存后, 创建后台传输线程, 线程回调master_transfer(), 发送端发送文件, 接收端接收并回放快照

2. sendfile: 流程与rdma传输大体一致, master_transfer()中的传输方法采用sendfile

</details>

##### 5.3增量同步性能测试
##### 测试方案
对比ebpf转发和network转发的qps
```
启动主节点:
./kvstore

准备连接从节点前，在主节点机器的独立终端启动转发程序（仅 ebpf 模式）:
sudo ./kvs_forwarder "$(pgrep -x -n kvstore)"           #等待输出 attached

启动从节点:
./kvstore                      #从节点 config 中 role = slave

使用redis-benchmark向主节点插入10w条数据:
redis-benchmark -h <ip> -p <port> -n 100000 -q -t set 
```
##### 测试结果
|Method|qps|
|---|---|
|uprobe空探针|35137|
|ebpf|34199|
|network|34588|

##### 增量同步的实现
<details>
<summary>增量同步</summary>
两种方案: ebpf 和 network

1. ebpf: 使用ebpf捕获写成功的命令, 并通过独立转发进程转发增量数据, 具体而言: ebpf挂载点`kvs_repl_probe()`, 主节点已有数据同步时, `kvs_sync_master()函数中`, 执行bgsave前, 执行`kvs_repl_probe(REPL_BEGIN, ...)`, ebpf转发进程捕获到缓存信号REPL_BEGIN后, 缓存写成功的命令, 避免全量同步期间丢失新数据, 全量同步完成后, 执行`kvs_repl_probe(REPL_READY, ...)`, ebpf转发进程捕获到开始信号REPL_READY后, 发送缓存及后续的增量命令

2. network: 使用独立转发线程, 构建转发会话, 发送增量数据, 具体而言: 主节点在 kvs_sync_master() 中生成快照前，调用 kvs_repl_prepare() 创建复制会话、kvs_repl_begin() 开始缓存。随后通过 kvs_repl_publish() 缓存写成功的命令，避免全量同步期间丢失新数据。从节点加载快照并通知完成后，调用 kvs_repl_ready()，通过原有同步 TCP 连接发送缓存及后续增量命令。

</details>


#### 6.批量指令/超长指令测试

##### 6.1批量指令-测试方案
测试插入10w条数据时, 不同batch(1/10/20/40/80/160S)的SET命令qps
```
启动服务:
./kvstore

使用redis-benchmark向服务插入10w条数据:
redis-benchmark -h <ip> -p <port> -n 100000 -q -P <batch-size> -t set
```
##### 批量指令-测试结果
|method|1|10|20|40|80|160|320|
|---|---|---|---|---|---|---|---|
|kvstore|36697|352112|662251|1250000|2127659|3225806|4354782|
|redis|34989|301204|531914|892857|133333|1754386|2003200|

##### 性能优化
<details>
<summary>批量指令优化</summary>recv
1. socket直接接收到连接缓冲区: 旧接收路径为recv -> 扩容动态recv_buf -> memcpy(tmp_buf, recv_buf) -> 解析批量命令, 现在先给连接接收缓冲区预留空间，然后直接recv, 这样去掉了每个网络接收批次的一次完整 memcpy()
2. 接收和响应缓冲区按2倍扩容
3. 用 offset消费命令，取消逐条 memmove
4. RESP 参数改成原地解析
5. 每个连接复用参数数组
6. 响应缓冲区从逐命令分配改为连接级复用
7. 多条响应聚合后一次发送
</details>

##### 6.2超长指令-测试方案
构造`*1\r\n$N\r\n[N个X]\r\n`超大单元素 RESP 请求; 按 4096 字节分片发送, 每片休眠 1ms; 最后一片和 EXIST 命令合并一次 send 制造粘包; 阻塞依次读取两行 RESP 响应, 校验两条返回是否匹配预期
```
cd kvstore/test
bash run_long_command_test.sh
```

## 向量引擎性能测试

通过 C ABI 接入 hnswlib，普通 KV 引擎与单个向量索引并存。C 代码包含
`src/kvengine/kvs_hnsw.h`；C++ 管理空间对象、HNSW 索引和 ID 对应的向量/字符串。
C 文件由 gcc 编译，C++ 文件由 g++ 编译，服务端由 g++ 链接，需要 C++17。

### 支持命令

| 命令 | 参数与行为 |
| --- | --- |
| VADD id value x1 ... xD | 插入向量与值；ID 为无符号 64 位整数，重复 ID 拒绝 |
| VSEARCH k x1 ... xD | 返回按距离升序排列的嵌套数组，每条为 `[ID, distance, value]`，字段为 bulk string |
| VGET id | 返回值；ID 不存在时返回 RESP null |
| VDEL id | 删除，允许后续复用容量；ID 不存在时报错 |
| VEF ef | 设置查询 ef，初始值 200，建议不小于 k |
| VSAVE | 同步保存到配置 `file_path` 加 `.vector` 后缀 |
| VLOAD | 从上述文件加载，只允许在尚未创建索引或索引为空时执行；成功后采用快照参数 |

### 1.索引性能测试
##### 测试方案
索引: 固定随机种子生成 10 万条 128 维向量，每条附带 100 字节字符串，支持 kvstore、Redis、ChromaDB 三种后端。通过 --batch 控制流水线或批量大小，默认逐条插入并等待响应。排除数据生成耗时，统计请求发送至响应接收完成的耗时，以成功插入条数除以耗时计算 QPS，每完成 1 万条打印进度。
检索: 对已有向量索引执行 10 万次搜索，固定随机种子生成 128 维查询向量，每次返回 Top-10，搜索 ef=200。支持 kvstore、Redis、ChromaDB，通过 --batch 控制流水线或批量大小，默认逐条等待响应。排除查询向量生成耗时，以成功搜索次数除以请求及响应总耗时计算 QPS，每完成 1 万次打印进度。
```
python3 test/vector_insert_qps.py --count 100000 --dim 128 --batch 100
python3 test/vector_search_qps.py --count 100000 --dim 128 --batch 100
chroma run --host 0.0.0.0 --port 8000 --path ./chroma_data --count 100000 --dim 128 --batch 100
```
#### 测试结果
|method|kvstore|redis-8.12|chromadb|
|---|---|---|---|
|insert|2093|1539|964|
|search|1973|1127|1389|

### 2.持久化
文件头：
版本 KVSVEC01（8B）
维度（4B）| 容量（8B）| M（4B）| ef（4B）
距离类型（4B）| 记录数（8B）



### 向量增量持久化

配置 `PERSISTENCE_MODE = AOF` 且 `vector_enabled = 1` 时，主引擎和向量引擎同时启用增量持久化，但使用独立日志：主引擎沿用原 `.log` 路径，向量引擎使用 `<file_path>.vector.log`。

向量写命令 `VADD`、`VDEL`、`VCREATE`、`VEF` 成功后追加 RESP 命令和 CRC32，使用独立后台线程按 128 条或约 10ms 批量写入。返回成功不代表已经 fsync；异常退出可能丢失尚未写出的日志。两个日志之间不提供跨引擎事务保证。

启动时先创建空向量引擎，再校验并重放向量日志；校验或命令执行失败则拒绝启动。AOF 模式禁止 `VLOAD`，以保证恢复不依赖可能变化的外部快照；`VSAVE` 仍可导出快照。恢复时需保持向量维度和距离类型配置一致。
