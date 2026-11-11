# sendfile 接收吞吐测速

单文件实现位于 `test/sendfile_bench.c`，发送逻辑迁自主程序的 sendfile 路径。
接收端按文件大小分配完整内存，每次 recv 最多接收 1 MiB，按实际长度推进内存偏移。
收齐后立即确认内存接收完成，再通过 io_uring 写入临时文件，每轮最多 8 个 1 MiB 请求。
临时文件位于 `/tmp`，创建后解除目录链接，关闭后自动释放，不保留输出文件。
编译需要 liburing 开发库，接收端需要足够的内存和临时文件空间。
已移除预碰触模式，不再需要 `--discard` 参数。
完整内存接收和后续 io_uring 写文件逻辑已同步到主程序；主程序保留 fsync、CRC 校验及引擎加载，
正常同步仅打印文件大小和传输吞吐，测速程序仍保留详细统计。

两端编译并在 test 目录运行：

```bash
make -C test sendfile_bench
cd test
```

接收端：

```bash
./sendfile_bench server 192.168.175.133 2001
```

发送端：

```bash
./sendfile_bench client 192.168.175.133 2001 ../big.txt
```

源文件必须是非空普通文件，只读打开，不修改或删除。服务端每次接收完成后退出。
两端使用更新后的程序，不传入旧的预碰触或诊断选项。

接收端完成内存分配、临时文件和 io_uring 初始化后发送就绪消息，随后客户端开始测速。
计时从开始 sendfile 发送数据，到接收端收齐所有字节并返回内存接收 ACK 为止。
不包含 TCP 建连、文件头交换和后续文件写入，不执行 fsync、CRC 校验或引擎加载。
输出标记为 `memory receive (file write excluded)`，包含字节数、耗时、MiB/s 和 Gbit/s。
客户端随后等待独立的文件写入结果，写入失败不会报告整体传输成功。
发送端仍需读取源文件，因此结果受源文件页缓存状态影响，并非纯内存网络测速。

成功传输后统一打印累计统计：

- 发送端：`sendfile_calls`、`sent_bytes`、`writable_wait`、`ack_wait`。
- 接收端：`recv_calls`、`readable_wait`，模式标记为 `full-memory`。
- 接收端另行输出 `memory_receive`、`file_write`、`write_throughput`（MiB/s）和
  `receive_and_write`，分别为内存接收耗时、写文件耗时、写入吞吐及两阶段合计耗时。

耗时单位为秒；数据调用次数包含 EAGAIN、EINTR 等重试，不包含文件头或 ACK 收发。
可读、可写等待只统计事件等待函数耗时，两端等待可能重叠，不能直接相加。
接收端先发送 ACK 再打印，避免日志影响客户端测速。
文件写入使用缓冲 I/O，不执行 fsync，写入吞吐不代表持久化落盘速度。
若 `/tmp` 位于 tmpfs，写入阶段测到的是内存文件系统性能。两端都需更新后重新编译。
