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
## 性能测试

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
|set_qps|32594|8550|28319|24591|33025|
|get_qps|33233|6708|29459|23995|34199|

##### 性能优化
<details>
<summary>基础服务的实现</summary>
1.存储服务: 节点启动时, 开启监听来自客户端的连接, 启动一个server协程, 持续accpet连接, 并为每个连接创建一个server_reader协程处理消息

2.消息接收与响应: 节点收到来自客户端的消息后, 扩容接收缓冲区, 使用resp_decode_request_inplace_cached()原地解析接收缓冲区RESP协议的消息, 返回消息完整性, 如果不完整, 继续接收后再次解析, 如果完整, 执行命令, 扩容响应缓冲区, 并发送响应

3.统一命令接口: 通过 engines[] 数组集中登记各个引擎的操作接口, 启动时, select_engine() 根据配置文件在这个数组中查找对应引擎, 并初始化 active_engine, 通过调用active_engine.ops->set/get/mod执行对应引擎的操作

4.命令识别与分发: 入口函数kvs_filter_protocol(), 对于接收缓冲区中解析成功的RESP, 首先标准化命令类型, 通过统一操作接口执行操作, 并返回响应
</details>
<details>
<summary>网络与协议优化</summary>
1. socket 数据直接写入连接接收缓冲区: 减少了旧流程中一次额外 memcpy()
2. 接收缓冲区按 2 倍增长并持续复用: 原有流程连续收到较长命令或 pipeline 数据时，可能频繁触发 realloc(), 当前调大初始缓冲区大小并在量不足时按 2 倍增长, 减少了realloc()调用与频繁地旧数据复制
3. 消费请求时只移动 offset，不再逐请求 memmove: 旧实现每处理完一条命令，都要把剩余数据移动到缓冲区头部, 当一次 recv() 包含多条 pipeline 时，会反复移动后面的请求，容易形成接近二次方的数据搬运开销, 现在接收缓冲区增加 offset, 仅在尾部空间不足时，才压缩一次未消费数据；全部消费完成后直接将 offset 重置为 0.
4. RESP 改为原地解析: 旧 RESP 解析器会为命令名和参数分别分配内存并复制, 现在 bulk 参数直接指向接收缓冲区, 消除了额外的复制
5. 每个连接复用 argv 和 argv_len 数组: 可以直接使用连接栈上的缓存，不需要为每条请求动态分配参数指针数组和长度数组
6. 响应缓冲区由请求级分配改为连接级复用
7. 编译器优化级别提高: 提升为 -O3 -march=native -flto -DNDEBUG
</details>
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
|100w|45791|44137|42729|
|10w|44246|43256|40627|
|1w|43349|42654|36004|
|1k|35027|35433|16333|

kvstore仅插入不保存情况的qps为**46318**


<details>
<summary>save数据量不同时,每次save操作各步骤平均占比：</summary>
![save_size: 1](./test/test_result/2/2.2/pie-1.png)
![save_size: 100k](./test/test_result/2/2.2/pie-100k.png)

在 `config/config.ini` 中设置 `save_debug = 1`，重新编译并重启服务后生效；默认值为 `0`。
该开关针对 RDB 模式的 SAVE，每次进入保存子进程后，独立输出
`<file_path>.save-<子进程PID>-<单调时钟起始纳秒>.csv`，保留历次记录。
完成报告后，服务端 stderr 会输出总耗时及报告路径。报告使用临时文件写入后重命名发布。
`SAVED` 状态先于调试报告发布，因此看到 `SAVED` 时报告可能尚未出现，以日志中的报告路径为准。
保存失败时若已进入子进程，报告标记为 `FAILED`；fork 前拒绝或失败的请求不生成报告。

CSV 记录每项纳秒耗时和总耗时占比。安装 Python `matplotlib` 后，手动运行：

```bash
python3 test/plot_save_cost.py /path/to/kvs_file.save-1234-567890.csv
# 可指定输出位置
python3 test/plot_save_cost.py /path/to/report.csv -o /tmp/save-cost.png
```
脚本生成 PNG 饼图，并在图右侧和终端完整列出所有阶段的耗时与百分比，包含零耗时阶段；
小扇区不挤占饼图文字，仍在表格中显示占比。图使用英文标签以避免中文字体依赖。

统计范围为 `start_bgsave()` 入口到子进程最终状态文件写完，阶段如下：

| CSV 阶段 | 含义 |
|---|---|
| prepare | 回收检查、引擎检查、父进程快照 fd 校验及路径准备 |
| status_running | 写入并发布 RUNNING 状态文件 |
| fork_and_child_schedule | 从调用 fork 前到子进程开始执行，包含调度等待，不等于父进程阻塞时间 |
| snapshot_create | 创建快照临时文件 |
| writer_init | 两个 1MiB 缓冲区、io_uring、CRC 等初始化 |
| scan_serialize_crc_submit | 扫描槽/节点、序列化、CRC、复制与期间提交 I/O，扣除等待完成事件的时间 |
| io_wait | 等待 io_uring 完成事件的墙钟时间，不等于磁盘全部工作时间 |
| fsync | 同步快照文件 |
| snapshot_rename | 原子替换快照路径 |
| writer_destroy | 销毁 io_uring 并释放缓冲区 |
| snapshot_close | 关闭快照临时 fd，失败时还包含临时文件清理 |
| status_finished | 写入并发布 SAVED/FAILED 状态 |
| other | 剩余控制逻辑、尾块提交及计时开销等未单独归类时间 |
</details>

##### 性能优化
<details>
<summary>SAVE操作优化</summary>
1. 从逐记录写请求改为4MiB聚合写(减少了内核块 I/O 请求数量): 多条记录先连续序列化到固定缓冲区，缓冲区满后以一个写请求提交，减少 io_uring SQE/CQE 和内核块 I/O 请求数量
2. SAVE 统一使用两个4MiB缓冲区和 io_uring；快照超过单个缓冲区后，CPU填充一个缓冲区时内核可异步写入另一个缓冲区，实现序列化与写入重叠
3. 消除逐记录临时内存分配，并为缓冲区内可容纳的完整记录提供连续序列化和单次CRC计算快速路径
4. 来自上游HASH引擎改进(HASH 节点缓存 key/value 长度, HASH 节点改为连续内存布局)带来了收益
5. RDB 保存写入同目录临时文件，等待所有异步写完成后执行 fsync，再通过 rename 原子替换旧快照；写入或 fsync 失败时保留旧快照。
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
|kvstore|34916|34770|33189|
|redis|35625|35460|14285|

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
|uprobe空探针|32113|
|ebpf|32030|
|network|33211|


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
|kvstore|34506|337837|625000|1149425|1923076|2941176|4354782|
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

## 核心功能实现

<details>
<summary>存储引擎的实现</summary>

**功能解决的问题:** 提供 KV 数据的写入、查询、修改、删除和存在性检查，并允许按配置切换底层数据结构。

**功能入口:** `init_kvengine()` 根据 `config/config.ini` 中的 `ENGINE` 初始化 `ARRAY`、`RBTREE`、`HASH` 或 `SKIPTABLE`；`kvs_filter_protocol()` 根据当前引擎分发 `SET/GET/MOD/DEL/EXIST/SAVE`。

**关键代码:** `src/kvstore.c`、`src/kvengine/`

</details>

<details>
<summary>全量持久化的实现</summary>

**功能解决的问题:** 将当前内存数据保存为二进制快照，并在下次启动时恢复。

**功能入口:** 配置 `PERSISTENCE_MODE = RDB` 时：

1. `SAVE` 命令调用当前引擎的 `kvs_*_save()`。
2. 启动时 `init_kvengine()` 调用当前引擎的 `kvs_*_create()`，文件存在时继续调用 `kvs_*_load()`。

**核心步骤:**

1. **保存快照:** 创建同目录临时文件，初始化 `io_uring`，遍历当前引擎的数据并构造 `key_len + key + value_len + value` 记录，按队列深度批量提交异步写请求。收齐所有写完成事件后执行 `fsync()`，成功后 `rename()` 覆盖旧 RDB，最后报告保存完成。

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

4. **合并响应:** 当前接收批次内产生的客户端响应先追加到响应缓冲区，命令处理完成后通过 `send_all()` 一次性发送。

**关键代码:** `src/network/kvs_ntyco.c`、`src/RESP2/kvs_resp.c`

</details>


<details>
<summary>主从同步</summary>
从节点启动时通过主节点的客户端端口建立 TCP 控制连接，发送八字节身份消息
`KVSYNC01`。主节点将连接归类为同步连接并回复确认；从节点收到确认后发送
带魔数、传输方式、引擎名称和校验模式的同步请求。同步连接不会进入 RESP 解析器。

主节点在引擎所属的网络线程中执行 `fork()`，子进程将当时的内存数据保存为独立的
RDB 临时快照。父进程等待期间通过协程让出执行权，继续处理普通请求。快照成功后
启动传输线程，避免直接在线程间并发遍历内存引擎，也不会覆盖常规持久化文件。

- `sendfile`：主节点发送文件长度和 CRC32，然后通过 `sendfile()` 发送文件内容。
  从节点先分配完整文件大小的内存并初始化 io_uring，通知主节点开始发送。
  从节点按实际接收长度推进内存偏移，每次最多接收 1 MiB，全部收齐后立即确认，
  再通过 io_uring 每轮最多提交 8 个 1 MiB 写请求，将内存内容写入临时文件。
  写文件结果另行确认，成功后继续原有 fsync、CRC 校验及引擎加载。
  正常同步只打印文件大小、MiB/s 和 Gbit/s，测速从发送文件内容开始，到内存接收确认为止，
  不包含接收端初始化、写文件、fsync、CRC 校验和引擎加载。
  从节点需要完整快照大小的可用内存，主从两端需同时更新。
- `rdma`：从节点先启动 RDMA 服务线程，建立 TCP 控制连接，根据本地地址自动选择
  RDMA 设备、端口和 GID，创建单个 RC 队列对后发送身份消息。
  收到快照文件大小后，分配并注册完整文件大小的接收内存；主节点使用 8 MiB 发送窗口。
  双方通过该连接交换 QPN、GID、LID、远端地址和 rkey。
  主节点的 RDMA 客户端线程使用 `IBV_WR_RDMA_WRITE`，每批最多提交 8 个 1 MiB WR，
  每次最多收割 8 个 CQE。CQ 先主动轮询 50 微秒，再等待完成事件，保留 30 秒超时。
  每批写入接收内存的不同偏移，整批完成后通过 TCP 通知从节点立即确认，
  主节点收到确认后复用发送窗口，无双缓冲。
  全部接收完成后，从节点通过 io_uring 每轮最多提交 8 个 1 MiB 写请求，将内存内容写入临时文件。
  写入完成确认与后续加载完成消息分别处理，文件写入失败不会继续加载。
  正常传输仅打印文件大小和 RDMA 传输吞吐，吞吐统计文件读取到远端内存接收确认，
  不包含初始化、内存注册、后续 fsync、完整文件校验和引擎加载。
  从节点需预留完整快照大小的内存和足够的 memlock 额度，主从两端需同时更新。
  此实现使用 verbs 和 TCP 交换连接参数，不需要单独的 RDMA CM 监听端口。

从节点校验完整文件后，将快照加载到新建引擎实例，加载成功才替换旧实例并发送同步
完成消息；收到主节点确认后开放客户端服务。传输或加载失败会导致从节点启动失败。
保留 TCP 连接用于后续增量转发；RDMA 资源和临时文件在全量阶段结束后释放。

默认构建同时包含 sendfile 和 RDMA，编译需要安装 libibverbs 和 liburing 开发库。
同步配置默认角色为主节点：

```sh
make kvstore
./kvstore config/config.ini
```

主从节点各使用独立配置文件，统一使用 `port`：本节点监听和连接主节点均使用该端口，
主从配置需保持一致。以下示例用于不同机器上的主从节点：

```ini
port = 2000
file_path = slave.rdb
PERSISTENCE_MODE = RDB
ENGINE = HASH
CHECK_MODE = single
role = slave
master_host = 192.168.175.130
sync_transport = sendfile
```

```sh
./kvstore config/slave.ini
```

当前服务监听所有本地地址，同一网络命名空间内不能启动两个使用相同端口的实例；
同机运行主从需使用独立网络命名空间或虚拟机。

切换 RDMA 时，将从节点的 `sync_transport` 改为 `rdma` 并重启，无需重新编译。
使用 sendfile 时不会初始化 RDMA 设备，因此不要求机器具有 RDMA 网卡。
设备、端口和 GID 无需配置。RoCE 自动匹配同步 TCP 连接的本地 IPv4 地址，优先选择
RoCE v2；原生 InfiniBand 选择可用活动端口。启动日志会打印自动选中的设备和索引。
使用 RoCE 时，`master_host` 应为 RDMA 网卡上的 IPv4 地址，不能用回环地址代替。
未找到匹配设备时同步失败，不会静默降级为 sendfile。

从节点目前要求 RDB 模式，主节点可使用 RDB
或 AOF，但传输快照统一使用 RDB。双方的 `ENGINE`、`CHECK_MODE` 必须相同，快照
记录沿用现有本机字节序格式，因此节点需使用相同字节序。同步后的数据首先保存在
从节点内存中，可通过现有 `SAVE` / `BGSAVE` 保存到从节点的持久化文件。
主节点同时只处理一个全量同步请求，忙时关闭新的同步连接；网络传输和完成确认
采用 30 秒超时，因此超大快照生成或加载超过该时间时会同步失败。

### 增量同步

主从配置相同的 `replication_mode = network` 或 `ebpf`。两种模式只复制执行成功的
`SET`、`MOD`、`DEL`，全量期间继续处理客户端写入，并在从节点加载快照后顺序补发。
`sync_transport` 仍只控制全量快照使用 sendfile 还是 RDMA。

- `network`：master 管理缓存和发送协程，复用全量同步 TCP 连接。
- `ebpf`：master 只通过 `kvs_repl_probe()` 提供事件，不连接 forwarder、不传递 fd。
  `BEGIN` 在快照 fork 前触发，两者之间不让出协程；`DATA` 在写成功后触发，
  长命令按 4 KiB 分块；slave 加载完快照并监听增量端口后通知 master，master 触发
  `READY`。全量失败时触发 `ABORT`，让 forwarder 终止同步。

forwarder 从同一 ring buffer 顺序消费事件：BEGIN 开始缓存，READY 后独立连接 slave，
缓存和新写入始终使用同一个 FIFO。DATA 最多每 5ms 批量消费，控制事件立即唤醒。
slave 接受独立增量连接后，交给现有 `server_reader`，复用 RESP 解析和命令回放。
增量端口只用于复制，不提供鉴权。每条命令收到 `+OK` 后发送下一条，空闲时发送 ECHO 心跳。

主从节点配置：

```ini
replication_mode = ebpf
# slave 使用此端口接收增量；必须不同于客户端 port
replication_port = 6380
```

forwarder 独立配置 `config/forwarder.ini`：

```ini
slave_host = 192.168.175.131
replication_port = 6380
```

启动顺序：

```sh
make
./kvstore config/master.ini
# 另一终端：使用 master 的实际 PID，需要 BPF 权限
sudo ./kvs_forwarder <master-pid> config/forwarder.ini
# 等待输出 attached / waiting for BEGIN，再在从节点启动
./kvstore config/slave.ini
```

命令格式为 `kvs_forwarder [--capture-only] <master-pid> [config [bpf-object]]`。
默认配置为 `config/forwarder.ini`，默认 BPF 对象为 `src/replication/capture.bpf.o`，
探针从 `/proc/<PID>/exe` 的符号表定位，不要 strip 服务端二进制。
`--capture-only` 仅用于入口开销测试，不复制数据；此模式不要启动从节点，
只对 master 压测。master 的成功写入始终经过探针，不再依赖从节点会话。

必须先挂载 forwarder 再启动 slave，否则会错过 BEGIN。master 不再等待或检查
forwarder 是否就绪。slave 加载快照后最多等待独立增量连接 30 秒，失败则退出。
master 重启或重新编译后需重新启动并挂载 forwarder。

当前只支持一个目标 slave。新的 BEGIN 会清理旧缓存和旧连接，开始新的全量同步；
不要同时启动多个 slave。队列上限为 64 MiB，命令上限为 4 MiB，保留分片长度、
丢事件、短写和回复检查。捕获丢失、队列溢出或连接失败时停止复制，重新启动
forwarder 和 slave 进行全量同步；不提供自动重连、断点续传或故障切换。
增量是异步的，master 返回成功时 slave 可能尚未追上。
主从和 forwarder 需使用同一版本，并配置相同引擎及校验模式。

实现入口：`src/replication/incremental.c`（探针及 network 模式）、
`fullsync.c`（快照边界和 slave 增量接入）、`forwarder.c`（独立连接与队列）、
`capture.bpf.c`（事件捕获）、`stream.c`（发送与确认）。

</details>

## 面试题
<details>
<summary>面试题</summary>recv
</details>
