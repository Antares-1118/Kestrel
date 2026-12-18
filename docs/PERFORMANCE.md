# 性能测试汇总

本文整理自项目原始 README 中的实测记录，保留原始数值；未重新运行测试。表中的 `kvstore` 指 Kestrel，QPS 单位为次/秒，1w = 10,000，100w = 1,000,000。

## 测试环境
- Vmware虚拟机-Ubuntu-22.04
- cpu: amd r5-5600 2 cores
- memory: 8GB

## 结果概览

- 单连接 KV 测试：HASH 引擎 SET 为 35,855 QPS，GET 为 36,192 QPS。
- 流水线测试：batch=320 时，Kestrel SET 达到 4,354,782 QPS。
- 向量测试：10 万条 128 维数据，插入为 2,093 QPS，Top-10 检索为 1,973 QPS。
- 1 GB 文件传输：sendfile 为 326 MiB/s，RDMA 为 132 MiB/s。

## 1. KV 引擎

单连接测试，10 万次请求、随机键范围 10 万；原记录说明多次测试取平均值。

```bash
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -r 100000 -q -t set,get
```

|method|HASH|ARRAY|RBTREE|SKIPTABLE|redis|
|---|---|---|---|---|---|
|set_qps|35855|8550|28319|24591|31230|
|get_qps|36192|6708|29459|23995|33255|

## 2. 全量持久化

统计插入加保存的整体 QPS：记录数 / 从首次插入前到确认保存完成的总耗时。不包含建连，包含网络往返、保存请求和后台保存完成状态的轮询延迟。Kestrel 通过读取 `.bgsave.status` 确认保存完成，Redis 后台保存同样包含轮询延迟。

|Data|kvstore|redis-save|redis-bgsave|
|---|---|---|---|
|100w|49266|49512|50426|
|10w|47212|44999|42125|
|1w|32969|23444|17971|
|1k|9454|3835|2629|

Kestrel 仅插入、不保存时为 **49,318 QPS**（原记录未注明该值对应的数据规模）。此表不是单独的快照写盘速度。

```bash
./test/save_qps kvstore <ip> <port> <record-count> [status-file]
./test/save_qps redis-save <ip> <port> <record-count>
./test/save_qps redis-bgsave <ip> <port> <record-count>
./test/save_qps insert <ip> <port> <record-count>
```

## 3. AOF 增量持久化

单连接、10 万次请求，对比 ECHO 与 AOF 开启/关闭时的 SET QPS。

|method|echo|AOF关闭|AOF开启|
|---|---|---|---|
|kvstore|35629|35536|34270|
|redis|34590|31486|14285|

```bash
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -q echo hello
redis-benchmark -h <ip> -p <port> -c 1 -n 100000 -q -t set
```

原记录未说明 Redis 的 appendfsync 配置，不能据此认定两者提供相同的落盘保证。

## 4. 内存分配方案

保持其他参数不变，连续插入并删除 10 万条数据，记录进程物理驻留内存（VmRSS）与虚拟内存（VmSize）的起始、峰值和结束值。原始表未标注单位；这些字段在 Linux `/proc` 中通常以 kB 输出，此处保留原值。

### 自定义内存池

|custome|Start VmRSS|Peak VmRSS|End VmRSS|Start VmSize|Peak VmSize|End VmSize|
|---|---|---|---|---|---|---|
|首次插入10w条并删除|1528|11188|2880|65616|65632|65616|
|删除后重新插入10w条,第2轮|2880|11188|2880|65616|65632|65616|
|删除后重新插入10w条,第n轮|2880|11188|2880|65616|65632|65616|
|删除后重新插入10w条,第5轮|2880|11188|2880|65616|65632|65616|

### 系统 malloc

|malloc|Start VmRSS|Peak VmRSS|End VmRSS|Start VmSize|Peak VmSize|End VmSize|
|---|---|---|---|---|---|---|
|首次插入10w条并删除|2608|11048|2776|90004|98328|96264|
|删除后重新插入10w条,第2轮|2776|11048|2776|96264|98820|96264|
|删除后重新插入10w条,第n轮|2776|11048|2776|96264|98820|96264|
|删除后重新插入10w条,第5轮|2776|11048|2776|96264|98820|96264|

### jemalloc

|jemalloc|Start VmRSS|Peak VmRSS|End VmRSS|Start VmSize|Peak VmSize|End VmSize|
|---|---|---|---|---|---|---|
|首次插入10w条并删除|4716|15052|10056|44844|54076|54060|
|删除后重新插入10w条,第2轮|10056|15492|9140|54060|54076|58156|
|删除后重新插入10w条,第3轮|9140|15248|9880|58156|58172|58156|
|删除后重新插入10w条,第4轮|9880|14522|8796|58156|58172|58156|
|删除后重新插入10w条,第5轮|8796|14522|8444|58156|58172|58156|

原记录中的“第 n 轮”保留原样，未推定具体轮次。自定义内存池在首次删除后 VmRSS 降至 2,880，后续记录的峰值和结束值保持一致。

```bash
./test/mem_test <server-pid> <ip> <port> <start> <count>
```

## 5. 全量同步传输

使用与服务相同的 sendfile / RDMA 机制传输 1 GB 文件，并以 iperf3 测试 TCP 吞吐作为参考。原记录包含 Soft-RoCEv2 场景及 MTU=4200 的设置说明。

|Method|rate|
|---|---|
|iperf3|368 MiB/s|
|sendfile|326 MiB/s|
|rdma|132 MiB/s|

这是文件传输吞吐，不包含完整主从同步的快照生成和数据回放耗时。该环境中 sendfile 快于 RDMA；不能外推为硬件 RDMA 的结论。测试步骤见 [sendfile 测试](../test/sendfile_test.md) 和 [RDMA 测试](../test/RDMA_test.md)。

## 6. 增量复制

向主节点执行 10 万次 SET，对比 uprobe 空探针、eBPF 转发和 network 转发时的 QPS。原命令未显式设置连接数。

|Method|qps|
|---|---|
|uprobe空探针|35137|
|ebpf|34199|
|network|34588|

```bash
redis-benchmark -h <ip> -p <port> -n 100000 -q -t set
```

## 7. 流水线批量写入

10 万次 SET，改变 `redis-benchmark -P` 的流水线大小。各列为 batch size，数值为 QPS。

|method|1|10|20|40|80|160|320|
|---|---|---|---|---|---|---|---|
|kvstore|36697|352112|662251|1250000|2127659|3225806|4354782|
|redis|34989|301204|531914|892857|133333|1754386|2003200|

```bash
redis-benchmark -h <ip> -p <port> -n 100000 -q -P <batch-size> -t set
```

Redis 在 batch=80 时的原始记录为 **133,333**，明显低于相邻档位；此处保留原值，需复测确认。

## 8. 向量插入与检索

- 数据：固定随机种子，10 万条 128 维向量，每条附带 100 字节字符串。
- 插入：排除数据生成时间，以成功插入数 / 请求发送到响应接收完成的耗时计算 QPS。
- 检索：10 万次查询，每次 Top-10，搜索 ef=200；排除查询向量生成时间。
- 使用 `--batch` 控制流水线或批量大小，原示例为 100；结果表未单独确认实际 batch。

|method|kvstore|redis-8.12|chromadb|
|---|---|---|---|
|insert|2093|1539|964|
|search|1973|1127|1389|

Redis 版本标签 `redis-8.12` 沿用原记录，具体版本与模块信息待补充；ChromaDB 版本未记录。原始记录没有召回率数据，不能仅凭 QPS 比较检索质量。

Kestrel 测试示例：

```bash
python3 test/vector_insert_qps.py --count 100000 --dim 128 --batch 100
python3 test/vector_search_qps.py --count 100000 --dim 128 --batch 100
```

## 补充说明

原记录还包含 RDB / AOF 重启恢复、主从数据一致性和超长指令的功能测试方案，但没有对应的性能数值，未纳入性能表。

后续发布可补充硬件与软件版本、服务配置、数据大小、客户端并发与 batch、重复次数、延迟分位数和向量召回率，以便复现和比较。

[返回项目 README](../README.md)
