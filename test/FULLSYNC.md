# RDMA 内存接收吞吐测速

两台机器均需安装编译工具、libibverbs 和 liburing 开发库，并具备可用的 RDMA 设备。
使用 RDMA 网卡对应的 IPv4 地址，确保 TCP 控制端口可达。
不需要启动 kvstore、从节点或 eBPF 转发程序。

两端进入项目的 `test` 目录后编译，后续命令均在该目录执行：

```bash
cd test
make rdma_bench
```

先在接收机器启动，替换为它的实际地址：

```bash
./rdma_bench server 192.168.1.20 19000
```

再在发送机器运行，传入自己准备的非空普通文件路径：

```bash
./rdma_bench client 192.168.1.20 19000 /path/to/snapshot
```

# sendfile 接收吞吐测速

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