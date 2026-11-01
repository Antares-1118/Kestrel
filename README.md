# Kvstore

## 简介
以跳表为存储引擎, 以基于协程的网络服务基础设计的KV存储项目, 支持基于字符串的KV数据库的创建和编辑.

## 功能特性
- 存储引擎: 支持数组, 红黑树, 哈希表, 跳表
- 网络服务: 基于协程(Ntyco)开发的网络服务, 实现异步网络io.
- 全量持久化: 通过SAVE操作触发, 并将内存中数据全量落盘到二进制快照文件中, 加载数据时解析二进制文件.
- 增量持久化: 向日志文件中追加用户对数据库的修改操作, 加载数据时解析并回放日志.
- 分级页式空闲链表内存池: 对 8 B 至 4KB 的对象采用分级页内分配, 对更大的对象采用页对齐的连续空间分配, 并通过空闲链表实现回收与相邻块合并.
- RESP2: 支持Redis序列化协议
- 支持多指令/不限消息长度: 客户端发送RESP2编码后拼接的多命令/超长字节流, 服务端通过双缓冲区机制, 持续将recv到的临时缓冲区的内容搬运到消息缓冲区并动态扩容, 同时解析并消费消息缓冲区中的完整消息.
- 主从同步: 采用「首次同步」+「增量同步」机制

## 快速开始

### 加载子模块
```
git submodule update --init
```
加载时遇到网络问题可配置代理:
```
git config --global http.proxy http://x.x.x.1:<port>
git config --global https.proxy http://x.x.x.1:<port>
```
### 创建并把软件RDMA实例(rxe0)绑定到底层物理网卡
```
sudo rdma link add rxe0 type rxe netdev <device>
```
### 编译(存储服务,客户端,转发程序)
```
cd kvstore      #进入项目目录
make            #编译kvstore程序/客户端程序
```
编译时提供三种内存池(custom, system, jemalloc), 可以通过替换Makefile中MEMORY的值实现, 其中custom表示使用自定义内存池, system表示使用libc提供的内存池, jemalloc表示使用jemalloc

### 启动主节点
修改 /kvsotre/config/config.ini 中的 ROLE 的值为 MASTER
```
sudo ./kvstore
```
当 `REPLICATION_MODE = EBPF` 时，在主节点启动后、从节点启动前, 应在运行主节点的机器运行独立转发转发进程：
```
sudo ./repl_forwarder $(pgrep -n -x kvstore)
```

仅统计主节点命令捕获速度时，使用捕获调试模式启动：
```
sudo env KVS_REPL_CAPTURE_DEBUG=1 ./repl_forwarder $(pgrep -n -x kvstore)
```
捕获调试模式不需要启动或连接从节点。该模式只通过每 CPU 计数器统计命令数和字节数，不会把命令写入 ring buffer，也不创建主从转发 IPC。捕获调试模式与正常转发模式互斥；需要主从同步时，应先停止调试进程，再按普通模式启动转发程序。

仅测量 uprobe 陷入与立即返回的开销时，使用空操作调试模式：
```
sudo env KVS_REPL_CAPTURE_DEBUG=uprobe ./repl_forwarder $(pgrep -n -x kvstore)
```
该模式在 `kvs_repl_commit_raw()` 上挂载 uprobe，但每次触发时 BPF 程序只立即返回，不读取函数参数、不访问 BPF map、不写入 ring buffer，也不创建主从转发 IPC。

### 启动从节点
修改 /kvsotre/config/config.ini 中的 ROLE 的值为 SLAVE
```
sudo ./kvstore
```

### 节点属性配置
通过修改 /kvsotre/config/config.ini 修改节点属性, 包括**主节点ip, 开放端口, 持久化文件路径, 节点角色, 持久化方式, 同步方式, 存储引擎, 校验模式**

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
## 性能测试
所有性能测试均在以下配置完成: 
CPU: 4核心4线程(3.5 GHz)
MEM: 8GB 3200 MT/s
SSD: KIOXIA-EXCERIA G2 1TB

### 编译测试文件
```
cd kvstore/test
make
```
#### 1.对比不同引擎下的qps(多次测试取平均值)

##### 测试方案
使用redis-benchmark测试, 切换不同引擎, 插入10w条随机数据并校验
```
redis-benchmark -h <ip> -p <port> -n 100000 -q -t set,get
```
##### 测试结果
|method|HASH|ARRAY|RBTREE|SKIPTABLE|redis|
|---|---|---|---|---|---|
|set_qps|41322|8550|28319|24591|39346|
|get_qps|41118|6708|29459|23995|39416|

##### 性能优化
<details>
<summary>网络与协议优化</summary>
1. socket 数据直接写入连接接收缓冲区: 减少了旧流程中一次额外 memcpy()
2. 接收缓冲区按 2 倍增长并持续复用: 原有流程连续收到较长命令或 pipeline 数据时，可能频繁触发 realloc(), 当前调大初始缓冲区大小并在量不足时按 2 倍增长, 减少了realloc()调用与频繁地旧数据复制
3. 消费请求时只移动 offset，不再逐请求 memmove: 旧实现每处理完一条命令，都要把剩余数据移动到缓冲区头部, 当一次 recv() 包含多条 pipeline 时，会反复移动后面的请求，容易形成接近二次方的数据搬运开销, 现在接收缓冲区增加 offset, 仅在尾部空间不足时，才压缩一次未消费数据；全部消费完成后直接将 offset 重置为 0.
4. RESP 改为原地解析: 旧 RESP 解析器会为命令名和参数分别分配内存并复制, 现在 bulk 参数直接指向接收缓冲区, 消除了额外的复制
5. 每个连接复用 argv 和 argv_len 数组: 可以直接使用连接栈上的缓存，不需要为每条请求动态分配参数指针数组和长度数组
6. 响应缓冲区由请求级分配改为连接级复用
7. 编译器优化级别提高: 提升为 -O3 -march=native -flto -DNDEBUG
<summary>HASH引擎优化</summary>
1. 哈希函数和索引计算优化(高速hash函数计算): 由原来的简单字符累加哈希改成了 64 位 FNV-1a(速度快, 内存开销极低)
2. HASH 表动态扩容(解决了数据量增加时, 性能下降的问题): 当占用槽位数量达到约 70% 时, 表容量翻倍, 扩容时只重新排列节点指针, 不重新分配或复制 key/value. 由于节点保存了完整哈希值, rehash 时不需要再次扫描 key 计算哈希.
3. 节点/key/value 合并为一次分配(减少内存分配器调用次数): 记录内存布局改成 [hashnode_t][key\0][value\0], 相比原来的三次分配减少了分配器调用次数/分配器元数据开销/内存碎片/节点创建过程中的多次 strlen()、memset() 和 strncpy()/删除和销毁时的释放次数. 
4. 节点缓存 hash 和长度: hashnode_t 新增了元数据缓存, 方便下游任务获取节点特征
5. 链地址法改为线性探测(提高 CPU cache 命中率): 桶数组由“链表头数组”变成“开放寻址槽位数组”, 去掉了节点中的 next 指针, 避免链表节点之间的随机内存跳转, 连续访问槽位数组，提高 CPU cache 命中率. 为了支持删除, 引入了墓碑, 删除时不能直接将槽位置空，否则会截断后续元素的探测路径。因此先标记墓碑，后续插入可以复用最早遇到的墓碑槽位.
6. 自动缩容
</details>

#### 2.全量持久化测试

##### 2.1 功能测试
###### 测试方案
将10w条数值作为kv插入主节点后保存快照, 主节点宕机后, 重新启动并加载快照, 随后校验一致性
```
以RDB持久化模式启动主节点:
./kvstore

启动脚本插入10w条数据:
./test/insert_data <ip> <port> <start> <count>

校验数据:
./test/get_data <ip> <port>
```
##### 2.2 SAVE指令对性能的测试
###### 测试方案
将10w条数值作为kv插入主节点后保存快照, 计算快照保存的qps
```
启动主节点:
./kvstore

启动脚本插入数据并记录不同数据规模下SAVE的qps:
./test/save_qps [kvstore|redis-save|redis-bgsave] <ip> <port> <record-count>

# 不指定模式时默认使用 kvstore
./test/save_qps <ip> <port> <record-count>
./test/save_qps kvstore <ip> <port> <record-count> [status-file]
./test/save_qps redis-save <ip> <port> <record-count>
./test/save_qps redis-bgsave <ip> <port> <record-count>
```
###### 测试结果
|Data|kvstore|redis|
|---|---|---|
|100w|6,874,600|1,647,328|
|10w|6,692,544|2,868,648|
|1w|6,816,632|2,756,940|
|1k|3,095,975|525,663|

<details>
<summary>save数据量不同时,每次save操作各步骤平均占比：</summary>
![save_size: 1](./test/test_result/2/2.2/pie-1.png)
![save_size: 1k](./test/test_result/2/2.2/pie-1k.png)
![save_size: 10k](./test/test_result/2/2.2/pie-10k.png)
![save_size: 100k](./test/test_result/2/2.2/pie-100k.png)
</details>

##### 性能优化
<details>
<summary>SAVE操作优化</summary>
1. 从逐记录写请求改为4MiB聚合写(减少了内核块 I/O 请求数量): 多条记录先连续序列化到固定缓冲区，缓冲区满后以一个写请求提交，减少 io_uring SQE/CQE 和内核块 I/O 请求数量
2. SAVE 统一使用两个4MiB缓冲区和 io_uring；快照超过单个缓冲区后，CPU填充一个缓冲区时内核可异步写入另一个缓冲区，实现序列化与写入重叠
3. 消除逐记录临时内存分配，并为缓冲区内可容纳的完整记录提供连续序列化和单次CRC计算快速路径
4. 来自上游HASH引擎改进(HASH 节点缓存 key/value 长度, HASH 节点改为连续内存布局)带来了收益
5. RDB 文件描述符由父进程长期持有并由 BGSAVE 子进程继承复用，每次保存仅执行 ftruncate，避免重复 open/close；fork 前会校验 fd 与当前文件路径仍指向同一 inode
</details>

#### 3.增量持久化测试

##### 3.1 功能测试
##### 测试方案
将10w条数值作为kv插入主节点, 主节点宕机后, 重新启动并加载操作日志, 随后校验一致性
```
以AOF持久化模式启动主节点:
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
以AOF持久化模式启动主节点:
./kvstore

使用redis-benchmark进行echo
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -q echo hello

使用redis-benchmark进行插入10w条数据:
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -q -t set
```
##### 测试结果
|method|echo|AOF关闭|AOF开启|
|---|---|---|---|
|kvstore|35260|34734|34094|
|redis|34674|32916|14285|

##### 性能优化
<details>
<summary>AOF优化</summary>
1. 原始 RESP 直接写入 WAL: 优化了 AOF 路径较为冗余的问题, 减少了多次冗余的解析和分配
2. 逐命令 WAL 请求改为批量缓冲区: 效仿 RDB 的SAVE操作优化逻辑, 将批量 RESP 写入缓冲区后一次提交写请求, 代替逐条提交
3. 后台写盘期间释放 WAL 锁: 磁盘 I/O 和请求处理可以同时进行，前台不会因为后台正在写文件而长时间等待 WAL 锁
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
|首次插入10w条并删除|1476|10932|8880|9010|98404|96336|
|删除后重新插入10w条,第2轮|8880|11424|9504|96336|98944|96880|
|删除后重新插入10w条,第n轮|9504|11424|9504|96880|98944|96880|
|删除后重新插入10w条,第5轮|9504|11424|9504|96880|98944|96880|

|jemalloc|Start VmRSS|Peak VmRSS|End VmRSS|Start VmSize|Peak VmSize|End VmSize|
|---|---|---|---|---|---|---|
|首次插入10w条并删除|4716|15052|10056|44844|54076|54060|
|删除后重新插入10w条,第2轮|10056|15492|9140|54060|54076|58156|
|删除后重新插入10w条,第3轮|9140|15248|9880|58156|58172|58156|
|删除后重新插入10w条,第4轮|9880|14522|8796|58156|58172|58156|
|删除后重新插入10w条,第5轮|8796|14522|8444|58156|58172|58156|

##### 性能优化
<details>
<summary>内存池优化</summary>
1. 小对象释放由遍历查找改为页索引定位: 原来的 mem_free()释放小对象时，需要遍历 9 个大小等级, 每个等级下面还可能存在多个 mem_page_t, 释放时必须逐页判断指针是否落在该页范围内, 当内存池中页数量很多时，释放复杂度会随着页数增加，最差接近 O(页数量), 现在 mem_pool_t增加mem_page_t *page_index[MEM_POOL_PAGE_COUNT], 创建小对象页时，根据页地址计算索引, 释放对象时同样根据地址直接定位所属页, 小对象释放时查找所属页基本变成 O(1)
2. 释放空闲区域时归还物理页: 新增了madvise(ptr, size, MADV_DONTNEED); 当(一个小对象页完全空闲, 一个大对象被释放)时调用, 通知 Linux：这段物理页内容不再需要，可以回收对应物理内存
3. 新增统一mem_calloc(), mem_realloc()
</details>

#### 5.主从同步测试

##### 5.1功能测试
###### 测试方案
分两次插入共计10w条连续数据, 首先启动主节点并插入前5w条数据, 从节点连接主节点进行首次同步, 随后向主节点插入后5w条数据(增量同步), 随后向从节点发送GET请求, 校验数据一致性
```
启动主节点:
./kvstore

启动转发程序:
sudo ./repl_forwarder $(pgrep -n -x kvstore)

启动脚本插入前5w条数据:
./test/insert_data <ip> <port> 1 50000

启动从节点:
./kvstore                      #config中ROLE的值修改为SLAVE

启动脚本插入后5w条数据:
./test/insert_data <ip> <port> 50001 50000

校验数据:
./test/get_data <ip> <port>
```

##### 5.2已有数据同步性能测试
##### 测试方案
对比iperf3网络基准, ib_write_bw带宽, 与已有数据实际传输速度
```
tcp吞吐测试:
sudo ip link set dev <ensxx> mtu 4200   #调整MTU以减少Soft-RoCEv2头部开销
iperf3 -s                               #主节点所在机器运行
iperf3 -c <ip>                          #从节点所在机器运行

Soft-RoCEv2吞吐测试:
ib_write_bw -d <device> -q4             #从节点所在机器运行
ib_write_bw -d <device> -q4 <des-ip>    #主节点所在机器运行

redis已有数据同步性能测试:
redis-server                            #启动redis主节点
./test/insert_data <ip> <port> 1 100000 #向redis插入10w条数据
redis-cli CONFIG SET protected-mode no  #取消保护模式准备向从节点同步数据
redis-server                            #启动redis从节点
bash ./test/measure_redis_sync.sh       #在从节点机器运行脚本
```
##### 测试结果
|Method|rate|
|---|---|
|iperf3|462 MiB/s|
|ib_write_bw|214 MiB/s|
|sendfile|358.10 MiB/s|
|rdma|188 MiB/s|

##### 性能优化
<details>
<summary>已有数据同步优化</summary>
1. 移除 RDMA 路径中的临时文件: 取消了生成并传输临时文件的逻辑, 直接生成内存快照
2. 快照缓冲区改为指数扩容
3. 多个 RDMA Write 组成 WR list 一次提交: 将多个 ibv_send_wr通过 next 串成链表, 然后只调用一次ibv_post_send(qp, &wrs[0], &bad), 一次提交多个 RDMA Write, 减少ibv_post_send()调用次数
4. 不再为每个 WR 生成 CQE: 最初 WR list 中每个 RDMA Write 都设置IBV_SEND_SIGNALED, 如果一次提交 256 个 WR，就会产生 256 个 CQE，CPU 必须轮询和处理所有完成项, 当前每组只对最后一个 WR设置, 减少CQE 数量/CQ 轮询次数/CPU 构造下一组 WR 的时间/单批次之间的空闲间隔
5. 调整 QP、CQ 深度和 chunk 大小
6. 四个 QP、多线程并行传输, QP 共享保护域和快照 MR
7. 调整MTU
</details>

##### 5.3增量同步性能测试
##### 测试方案
对比ebpf转发和network转发的qps
```
启动主节点:
./kvstore

启动转发程序:
sudo ./repl_forwarder $(pgrep -n -x kvstore)

启动从节点:
./kvstore                      #config中ROLE的值修改为SLAVE

使用redis-benchmark向主节点插入10w条数据:
redis-benchmark -h <ip> -p <port> -n 100000 -q -t set 
```
##### 测试结果
|Method|qps|
|---|---|
|uprobe空探针|27555|
|ebpf|31705|
|network|14371|

##### 性能优化
<details>
<summary>增量同步优化</summary>
1. eBPF 事件提交不再逐条唤醒用户态(降低高并发写入时的通知和调度成本): 旧实现中, 每捕获一条写命令, eBPF 都使用bpf_ringbuf_submit(event, 0), 如果每条 SET/MOD/DEL 都产生一次唤醒，会产生大量内核到用户态通知/poll()唤醒/上下文切换epoll/ring buffer事件处理, 现在改为bpf_ringbuf_submit(event, BPF_RB_NO_WAKEUP); eBPF 只把事件写入 ring buffer，不再为每条命令主动唤醒转发器。转发器每 1 ms主动消费一次
2. 转发器从逐命令 send 改成批量 sendmsg(减少系统调用)
3. 实时阶段不再为每条命令分配重组缓冲区
4. 直接捕获成功写命令的原始 RESP
5. 主节点 RESP 原地解析降低复制开启时的额外开销
6. 从节点接收缓冲区直接 recv, 接收缓冲区按2倍扩容
7. 响应缓冲区按连接复用
</details>

#### 6.批量指令/超长指令测试

##### 6.1批量指令-测试方案
测试插入10w条数据时, 不同batch(1/10/20/40/80/160S)的SET命令qps
```
启动主节点:
./kvstore

使用redis-benchmark向主节点插入10w条数据:
redis-benchmark -h <ip> -p <port> -n 100000 -q -P <batch-size> -t set
```
##### 批量指令-测试结果
|method|1|10|20|40|80|160|320|
|---|---|---|---|---|---|---|---|
|kvstore|34506|337837|625000|1204819|2083333|3030303|4354782|
|redis|31675|268096|462962|719424|1020408|1250000|1430857|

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

## 核心功能实现

<details>
<summary>存储引擎的实现</summary>

**功能解决的问题:** 提供 KV 数据的写入、查询、修改、删除和存在性检查，并允许按配置切换底层数据结构。

**功能入口:** `init_kvengine()` 根据 `config/config.ini` 中的 `ENGINE` 初始化 `ARRAY`、`RBTREE`、`HASH` 或 `SKIPTABLE`；`kvs_filter_protocol()` 根据当前引擎分发 `SET/GET/MOD/DEL/EXIST/SAVE`。

**核心步骤:** 网络层识别并缓存命令类型，协议层检查参数数量，再调用当前引擎对应的操作函数。服务退出时由 `dest_kvengine()` 销毁引擎并释放资源。

**关键代码:** `src/kvstore.c`、`src/kvengine/`

</details>

<details>
<summary>全量持久化的实现</summary>

**功能解决的问题:** 将当前内存数据保存为二进制快照，并在下次启动时恢复。

**功能入口:** 配置 `PERSISTENCE_MODE = RDB` 时：

1. `SAVE` 命令调用当前引擎的 `kvs_*_save()`。
2. 启动时 `init_kvengine()` 调用当前引擎的 `kvs_*_create()`，文件存在时继续调用 `kvs_*_load()`。

**核心步骤:**

1. **保存快照:** 以截断方式打开快照文件，初始化 `io_uring`，遍历当前引擎的数据并构造 `key_len + key + value_len + value` 记录，按队列深度批量提交异步写请求，完成后执行 `fsync()`。

2. **校验模式:** `CHECK_MODE = single` 时每条记录末尾保存一个 CRC32；`CHECK_MODE = all` 时不保存逐条 CRC，而是在文件末尾保存整个数据区的 CRC32。

3. **加载快照:** 使用只读 `mmap()` 映射快照，按记录边界解析并校验 CRC32，再写入所选存储引擎；格式错误或校验失败时返回错误。

**关键代码:** `src/persist/kvs_pers.c`、`src/kvengine/kvs_array.c`、`src/kvengine/kvs_rbtree.c`、`src/kvengine/kvs_hash.c`、`src/kvengine/kvs_skiptable.c`

</details>

<details>
<summary>增量持久化的实现</summary>

**功能解决的问题:** 将成功的写命令持续追加到 WAL，启动时通过重放命令恢复数据。

**功能入口:** 配置 `PERSISTENCE_MODE = AOF` 时，`init_kvengine()` 加载并重放日志，然后调用 `wal_init()` 启动后台刷盘线程。

**核心步骤:**

1. **追加日志:** `SET/MOD/DEL` 执行成功后调用 `persist_request()`。网络请求优先复用接收缓冲区中的原始 RESP；没有原始字节流时，使用 `resp_encode_stream()` 重新编码。

2. **记录格式:** 每条 WAL 记录由完整 RESP 命令和该命令的 CRC32 组成。

3. **批量刷盘:** `wal_write()` 将记录加入内存批次；达到 128 条或等待约 10 ms 后，后台线程使用 `pwrite()` 写入。服务销毁 WAL 时会刷出剩余数据并执行 `fsync()`。

4. **日志重放:** 各引擎使用只读 `mmap()` 遍历 WAL，逐条解析 RESP、校验 CRC32，并重放写命令。

**关键代码:** `src/kvstore.c`、`src/kvs_wal.c`、`src/kvengine/`

</details>

<details>
<summary>内存池的实现</summary>

**功能解决的问题:** 复用固定大小页面和对象块，减少业务对象频繁分配、释放带来的开销。

**功能入口:** `mem_init()` 初始化，`mem_destroy()` 销毁，`mem_alloc()/mem_calloc()/mem_realloc()/mem_free()` 提供统一分配接口。编译时可通过 `MEMORY=custom|system|jemalloc` 选择后端。

**自定义后端核心结构:**

1. 启动时通过 `aligned_alloc()` 保留约 400 MiB、按 4 KiB 对齐的底层地址空间，并由有序空闲链表管理连续区间。

2. **小对象（不超过 4096 B）:** 向上归入 16、32、64、128、256、512、1024、2048、4096 B 九种规格。每个 4 KiB Page 按规格切分为 block，并通过页内空闲链表复用。

3. **大对象（超过 4096 B）:** 将大小向上对齐到 4 KiB，从底层空闲链表取得连续空间，并在 `large_list` 中记录地址和实际容量。

4. Page 完全空闲或大对象释放后，空间会合并回底层空闲链表，并通过 `madvise(MADV_DONTNEED)` 归还对应物理页，同时保留虚拟地址供后续复用。

5. 自定义后端使用互斥锁保护分配器状态；`mem_realloc()` 在规格不变时直接复用，否则分配新空间、复制数据并释放旧空间。

**关键代码:** `src/kvs_mempool.c`

</details>

<details>
<summary>RESP2协议的实现</summary>

**功能解决的问题:** 使用 RESP2 数组和 Bulk String 为 TCP 字节流提供明确的命令边界，并支持半包、粘包和批量命令。

**核心逻辑:**

|请求|请求结构体|实际内容|请求字节流|
|---|---|---|---|
|SET "key" "value"|`resp_request_t`：`argc`、`argv`、`argv_len`、原始 RESP 位置和命令编号|`argc = 3`，`argv = ["SET", "key", "value"]`，`argv_len = {3, 3, 5}`|`*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n`|

- `resp_encode_request()`：解析客户端文本命令，支持带空格的双引号参数和 `\"` 转义。
- `resp_encode_stream()`：将请求结构体编码为 RESP2 字节流。
- `resp_decode_request_inplace_cached()`：按 RESP 长度字段原地解析网络缓冲区。最多 8 个参数时复用连接内缓存，更多参数时动态分配参数索引。
- 服务端限制为最多 1024 个参数、单个 Bulk String 最大 1 MiB、单条 RESP 消息最大 4 MiB。

**关键代码:** `src/RESP2/kvs_resp.c`、`src/RESP2/kvs_resp.h`

</details>

<details>
<summary>批量指令多指令识别的实现</summary>

**功能解决的问题:** 正确处理一次 `recv()` 中的多条命令以及跨多次 `recv()` 的长命令，并合并当前接收批次的响应发送。

**核心步骤:**

1. **客户端拼接:** `kvs_client` 逐行读取命令，遇到空行后将多条命令分别编码为 RESP2，并拼接后发送。

2. **接收缓冲区:** `server_reader()` 先为动态接收缓冲区预留空间，再直接将 `recv()` 数据写到尾部；空间不足时按倍数扩容，已消费的前缀可先通过 `memmove()` 回收。

3. **循环解帧:** 原地解析器返回 `RESP_COMPLETE` 时执行并消费一条命令，然后继续解析剩余数据；返回 `RESP_INCOMPLETE` 时保留数据等待下一次接收；返回 `RESP_INVALID` 时返回协议错误并关闭连接。

4. **合并响应:** 当前接收批次内产生的普通客户端响应先追加到响应缓冲区，命令处理完成后通过 `send_all()` 一次性发送。复制连接只负责单向回放，不返回命令响应。

**关键代码:** `src/network/kvs_ntyco.c`、`src/RESP2/kvs_resp.c`

</details>

<details>
<summary>主从同步->首次同步的实现</summary>

**功能解决的问题:** 从节点首次连接主节点时，先获取当前全量快照，再进入增量命令同步阶段。

**功能入口:** `kvs_replication_start()` 在独立 pthread 中根据 `FULL_SYNC_MODE` 选择 `RDMA` 或 `SENDFILE`，避免阻塞 NtyCo 调度线程。

**公共流程:** 主节点通过 `kvs_rdma_rdb_create()` 从当前引擎生成内存快照；从节点接收后调用 `kvs_rdma_rdb_load()` 解析到当前引擎。增量转发在生成快照前启动捕获，并在从节点确认快照加载完成后切换到实时发送。

**RDMA 模式:**

1. 从节点先在服务端口上通过握手标识 RDMA 首次同步；统一监听器把该连接交给同步线程。随后从节点监听同一服务号的 RDMA CM 连接，主节点建立 4 条 RC QP。
2. 主节点生成快照；从节点分配并注册接收缓冲区，将远端地址和 rkey 发给主节点。
3. 主节点把快照分为 4 段，由 4 个工作线程使用 `IBV_WR_RDMA_WRITE` 并行写入从节点内存。每个 WR 最大 64 KiB，并按组产生完成事件。
4. 主节点发送完成消息，从节点解析快照并返回 ACK；收到 ACK 后才进入实时增量转发。

**SENDFILE 模式:**

1. 从节点在服务端口上通过握手标识 SENDFILE 首次同步，统一监听器把连接交给主节点同步线程；主节点使用双缓冲批量写入器把逐条 CRC 快照直接生成到匿名临时文件，避免先构造整块内存快照再复制到文件。
2. 主节点先发送快照长度；从节点分配并预触碰接收内存后返回 `READY`。主节点单独发送 `START`，收到从节点的 `START_ACK` 后才启用 `TCP_CORK` 并用 `sendfile()` 传输临时文件。
3. 从节点发送 `START_ACK` 后开始统计传输时间，完整接收快照后立即返回 `RECEIVED`；随后直接从接收缓冲区解析快照，不再额外复制整块数据，解析完成后返回最终 ACK。主节点收到最终 ACK 后进入实时增量转发。
4. 主节点使用 `FULL_SYNC` 日志分别记录实际 `sendfile()` 调用耗时和等待 `RECEIVED` 的端到端耗时，并使用 `FULL_SYNC_TCP` 日志记录这一传输窗口内的 TCP 重传增量。

**关键代码:** `src/replication/kvs_replication.c`、`src/kvs_sync.c`

</details>

<details>
<summary>主从同步->增量同步的实现</summary>

**功能解决的问题:** 在全量快照生成和传输期间缓存后续写命令，并在快照加载完成后按序发送到从节点。

**功能入口:** `start_repl_forwarder()` 根据 `REPLICATION_MODE` 选择 `EBPF` 或 `NETWORK`；转发器连接从节点服务端口并发送增量握手，统一监听器随后在该连接上单向回放 RESP 命令。

**公共行为:**

1. 从节点拒绝普通客户端的写命令，只允许 `GET/EXIST`；复制连接可以执行写命令，且不会再次触发复制，避免形成循环。
2. 主节点在生成首次同步快照前连接增量通道。快照加载完成并收到 ACK 后，先发送同步期间缓存的命令，再实时转发新命令。
3. 增量通道断开时会通知首次同步线程结束当前会话并清理队列。

**EBPF 模式:**

1. 独立 `repl_forwarder` 加载 BPF 程序，并在 kvstore 的 `kvs_repl_commit_raw()` 上挂载 uprobe。主进程通过 Unix socket 发送从节点地址及 `TARGET/LIVE` 控制消息。
2. 普通客户端的 `SET/MOD/DEL` 执行成功且返回 `+OK` 后，网络层使用保留的原始 RESP 调用 `kvs_repl_commit_raw()`；复制连接不会触发该通知。
3. BPF 事件根据长度使用 256 B、1 KiB、4 KiB 或 128 KiB 分块，单条命令最大 4 MiB。转发进程校验序号和偏移、重组完整 RESP，并通过 TCP 发送；ring buffer 丢失或读取失败时终止当前会话，避免发送残缺命令。
4. 收到 `LIVE` 后，`repl_forwarder` 先发送首次同步期间缓存的 FIFO，再批量发送实时事件。

**NETWORK 模式:**

1. 不需要启动外部 `repl_forwarder`。主进程直接连接从节点的增量同步端口，并启用应用层捕获。
2. 命令执行并返回成功响应后，网络层直接复制请求中的原始 RESP 并加入内存队列，不再重新编码参数。
3. 首次同步收到 ACK 后，主节点批量摘取队列中的命令，并按最多 64 条、约 256 KiB 一组使用 `sendmsg` 顺序发送；连接存活期间继续实时转发。

**关键代码:** `src/network/kvs_ntyco.c`、`src/replication/kvs_replication.c`、`src/ebpf/repl_bpf.c`、`src/ebpf/repl_forwarder.c`

</details>

## 面试题
<details>
<summary>面试题</summary>recv
1. 方案选型: 为什么用ebpf/rdma做增量同步/首次同步?
</details>
