#define _GNU_SOURCE
#include "fullsync.h"
#include "rdma_write.h"
#include "incremental.h"
#include "probe.h"
#include "../config.h"
#include "nty_coroutine.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <liburing.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include <zlib.h>

#define SYNC_FILE_MAGIC 0x4b565346U
#define SYNC_FIN "KVSYNC02"
/* 接收就绪、内存接收完成和引擎加载完成分别确认。 */
#define SYNC_RECEIVE_READY 0x4b565232U
#define SYNC_MEMORY_RECEIVED 0x4b564433U
#define RECEIVE_BYTES (1024U * 1024U)
#define BATCH_WR 8U
#define SENDFILE_MODE 1U
#define RDMA_MODE 2U
#define SYNC_TIMEOUT 30000
/* 固定线协议布局：整数使用网络字节序，不传递指针或本机长度类型。 */

struct sync_file {
    uint32_t magic, size_hi, size_lo, crc;
};//主节点发送给从节点的快照文件头

_Static_assert(sizeof(struct sync_file) == 16, "file wire layout");

static int64_t milliseconds(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}//计算当前时间, 用于进一步计算同步超时时间,超过30s算同步失败

void kvs_sync_pause(uint64_t msecs)
{
    nty_coroutine *co = nty_coroutine_get_sched()->curr_thread;
    /* 当前协程库的非零休眠只登记定时器，需要显式让出执行权。 */
    nty_schedule_sched_sleepdown(co, msecs);
    nty_coroutine_yield(co);
    /* 定时器到期时调度器已经移除树节点，此处只清理状态，不能重复摘除。 */
    co->status &= ~(BIT(NTY_COROUTINE_STATUS_SLEEPING) |
                    BIT(NTY_COROUTINE_STATUS_EXPIRED));
    co->status |= BIT(NTY_COROUTINE_STATUS_READY);
}//让出当前协程执行权msecs秒, 原因: 快照生成时从节点同步连接的 server_reader 协程会等待生成结果, 此时主动暂停协程, 避免主节点读写请求被阻塞, 暂停时间到后, 调用 waitpid(child, &status, WNOHANG) 检查子进程是否结束

static int wait_socket(int fd, short events, int64_t deadline)
{
    int64_t left = deadline - milliseconds();
    if (left <= 0) { errno = ETIMEDOUT; return -1; }
    if (nty_coroutine_get_sched()) {
        kvs_sync_pause(2);
        return 0;
    }
    struct pollfd p = {.fd = fd, .events = events};
    int rc = poll(&p, 1, left > INT_MAX ? INT_MAX : (int)left);
    if (rc < 0 && errno == EINTR) return 0;
    return rc > 0 && !(p.revents & (POLLERR | POLLNVAL)) ? 0 : -1;
}//等待fd出现指事件

int sync_io(int fd, void *buf, size_t len, int sending)//进程间通信,通过sending判断收发(非0=send,0=recv), 用于发送从节点身份请求,收发同步请求等
{
    size_t done = 0;
    int64_t deadline = milliseconds() + SYNC_TIMEOUT;
    while (done < len) {
        ssize_t n = sending ?
            syscall(SYS_sendto, fd, (char *)buf + done, len - done,
                    MSG_NOSIGNAL | MSG_DONTWAIT, NULL, 0) :
            syscall(SYS_recvfrom, fd, (char *)buf + done, len - done,
                    MSG_DONTWAIT, NULL, NULL);
        if (n > 0) { done += n; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK) &&
            wait_socket(fd, sending ? POLLOUT : POLLIN, deadline) == 0) continue;
        return -1;
    }
    return 0;
}

static int token(int fd, uint32_t value, int sending)//用于收发和确认一个32位确认标记, 用于流程控制
{
    uint32_t wire = htonl(value);
    if (sync_io(fd, &wire, sizeof(wire), sending)) return -1;
    return sending || ntohl(wire) == value ? 0 : -1;
}

int kvs_sync_config_check(void)//检查主从同步配置是否合法
{
    struct sockaddr_in addr;
    if (!strcmp(g_config.role, "slave") && strcmp(g_config.PERSISTENCE_MODE, "RDB")) {
        fprintf(stderr, "fullsync: slaves currently require PERSISTENCE_MODE=RDB\n");
        return -1;
    }
    if ((strcmp(g_config.role, "master") && strcmp(g_config.role, "slave")) ||
        (strcmp(g_config.replication_mode, "network") && strcmp(g_config.replication_mode, "ebpf")) ||
        (strcmp(g_config.sync_transport, "sendfile") && strcmp(g_config.sync_transport, "rdma")) ||
        g_config.replication_port < 1 || g_config.replication_port > 65535 ||
        g_config.port < 1 || g_config.port > 65535 ||
        inet_pton(AF_INET, g_config.master_host, &addr.sin_addr) != 1) {
        fprintf(stderr, "fullsync: invalid role/transport/replication mode/IPv4 address/port\n");
        return -1;
    }
    return 0;
}

static int file_crc(int fd, uint32_t *crc)//用于文件crc校验
{
    unsigned char buf[65536];
    off_t offset = 0;
    *crc = crc32(0, Z_NULL, 0);
    for (;;) {
        ssize_t n = pread(fd, buf, sizeof(buf), offset);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return -1;
        if (!n) return 0;
        *crc = crc32(*crc, buf, n);
        offset += n;
    }
}

static int send_file(int tcp, int file, uint64_t size)                                      //用于接收快照同步请求,发送快照,校验同步结果
{
    /* 内存及文件写入队列准备完成后再开始网络传输计时。 */
    if (token(tcp, SYNC_RECEIVE_READY, 0)) return -1;                                       //从节点分配好接收整个快照的内存并初始化 io_uring 后, 由主节点接收来自从节点的SYNC_RECEIVE_READY
    const uint64_t file_bytes = size;
    struct timespec started, finished;
    int timed = clock_gettime(CLOCK_MONOTONIC_RAW, &started) == 0;                          //记录同步开始时间,成功返回0
    off_t offset = 0;
    int64_t deadline = milliseconds() + SYNC_TIMEOUT;                                       
    while (size) {                                                                          //使用sendfile循环发送
        ssize_t n = sendfile(tcp, file, &offset, size > 1048576 ? 1048576 : (size_t)size);  //限制每次发送 1MiB
        if (n > 0) { size -= n; deadline = milliseconds() + SYNC_TIMEOUT; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK) &&
            wait_socket(tcp, POLLOUT, deadline) == 0) continue;
        return -1;
    }
    /* sendfile 返回不代表远端已收齐，内存接收确认才是测速终点。 */
    if (token(tcp, SYNC_MEMORY_RECEIVED, 0)) return -1;                                     //发送完成, 由主节点接收来自从节点的SYNC_RECEIVE_RECEIVED
    if (timed && clock_gettime(CLOCK_MONOTONIC_RAW, &finished) == 0) {                      //记录结束时间
        double seconds = (double)(finished.tv_sec - started.tv_sec) +                       //计算同步耗时
                         (finished.tv_nsec - started.tv_nsec) / 1e9;    
        if (seconds > 0)
            /* 已禁用日志：
fprintf(stderr, "fullsync: sendfile bytes=%" PRIu64
                    " throughput=%.3f MiB/s (%.3f Gbit/s)\n",
                    file_bytes, file_bytes / seconds / 1048576.0,
                    file_bytes / seconds * 8.0 / 1e9)
*/ (void)0;
    }
    /* 文件写入结果独立于内存接收确认，失败时不进入加载完成握手。 */
    uint32_t status;
    if (sync_io(tcp, &status, sizeof(status), 0)) return -1;                                //从节点把收到的快照数据写入文件后，成功发送 1，失败发送 0，使用网络字节序, 由主节点接收并校验是否同步写入成功
    if (ntohl(status) != 1) { errno = EIO; return -1; }
    return 0;
}

/* 每轮最多八个带文件偏移的写请求；短写继续补齐，出错也收齐已提交请求。 */
static int write_memory_file(struct io_uring *ring, int file, unsigned char *buffer, uint64_t size)     //从节点发送SYNC_MEMORY_RECEIVED之后调用, 使用io_uring将数据落盘到临时文件
{
    uint64_t position = 0;                                                                              //记录已保存的位置
    while (position < size) {
        uint64_t offsets[BATCH_WR];                                                                     //保存BATCH_WR个写请求的写入偏移数组
        unsigned lengths[BATCH_WR] = {0};                                                               //记录每个写请求尚需写入的字节数
        for (unsigned i = 0; i < BATCH_WR && position < size; ++i) {                                    //遍历和更新写请求offsets数组和lengths数组
            offsets[i] = position;
            lengths[i] = size - position < RECEIVE_BYTES ? (unsigned)(size - position) : RECEIVE_BYTES; //每个wr最多 RECEIVE_BYTES 大小
            position += lengths[i];
        }
        for (;;) {                                                                                      
            unsigned queued = 0, submitted = 0;
            int error = 0;
            for (unsigned i = 0; i < BATCH_WR; ++i) {
                if (!lengths[i]) continue;
                struct io_uring_sqe *sqe = io_uring_get_sqe(ring);                                      //取出一个空闲sqe
                if (!sqe) { errno = EIO; return -1; }
                io_uring_prep_write(sqe, file, buffer + offsets[i], lengths[i], offsets[i]);            //准备写请求
                sqe->user_data = i;                                                                     //记录WR编号
                ++queued;
            }
            if (!queued) break;
            while (submitted < queued) {                                                                //循环提交sqe
                int rc = io_uring_submit(ring);
                if (rc == -EINTR) continue;
                if (rc <= 0) { error = rc < 0 ? -rc : EIO; break; }
                submitted += (unsigned)rc;
            }
            for (unsigned j = 0; j < submitted; ++j) {                                                  //循环收割cqe
                struct io_uring_cqe *cqe;
                int rc;
                do { rc = io_uring_wait_cqe(ring, &cqe); } while (rc == -EINTR);                        //阻塞等待一个cqe
                if (rc < 0) { errno = -rc; return -1; }
                unsigned i = cqe->user_data;                                                            //记录wr编号
                if (i >= BATCH_WR || cqe->res <= 0 || (unsigned)cqe->res > lengths[i]) {
                    if (!error) error = cqe->res < 0 ? -cqe->res : EIO;
                } else {
                    offsets[i] += cqe->res;                                                             //写成功后更新偏移
                    lengths[i] -= cqe->res;
                }
                io_uring_cqe_seen(ring, cqe);                                                           //标记这条 CQE 已消费，内核复用这个槽位
            }
            if (error) { errno = error; return -1; }
        }
    }
    return 0;
}

static int receive_file(int tcp, int file, uint64_t size)                                               
{
    if (size > SIZE_MAX || size > INT64_MAX) { errno = EOVERFLOW; return -1; }
    unsigned char *buffer = malloc(size ? (size_t)size : 1);                                            //分配准备接收的文件大小的buffer
    if (!buffer) return -1;
    struct io_uring ring;
    int rc = io_uring_queue_init(BATCH_WR, &ring, 0);                                                   //初始化BATCH_WR个sqe的ring buffer
    if (rc < 0) { free(buffer); errno = -rc; return -1; }
    int result = -1;
    uint64_t received = 0;
    if (token(tcp, SYNC_RECEIVE_READY, 1)) goto out;                                                    //从节点发送SYNC_RECEIVE_READY, 向主节点请求快照
    int64_t deadline = milliseconds() + SYNC_TIMEOUT;
    while (received < size) {                                                                           //持续接收快照
        size_t capacity = size - received < RECEIVE_BYTES ?                                             //每次最大接收 1MiB
                          (size_t)(size - received) : RECEIVE_BYTES;
        /* 后台线程直接接收，按实际长度推进，不等待一兆字节缓冲区填满。 */
        ssize_t n = syscall(SYS_recvfrom, tcp, buffer + received, capacity,                             //接收函数,返回接收成功的字节数
                            MSG_DONTWAIT, NULL, NULL);
        if (n > 0) {
            received += (uint64_t)n;
            deadline = milliseconds() + SYNC_TIMEOUT;
            continue;
        }
        if (!n) { errno = ECONNRESET; goto out; }
        if (errno == EINTR) continue;
        if ((errno == EAGAIN || errno == EWOULDBLOCK) &&
            wait_socket(tcp, POLLIN, deadline) == 0) continue;
        goto out;
    }
    if (token(tcp, SYNC_MEMORY_RECEIVED, 1)) goto out;                                                    //接收完成后发送SYNC_MEMORY_RECEIVED, 通知主节点接收完成
    rc = write_memory_file(&ring, file, buffer, size);                                                    //落盘内存数据
    int write_error = errno;
    uint32_t status = htonl(rc ? 0 : 1);                                                                  //向主节点发送落盘结果status, 成功发送0,失败发送1
    if (sync_io(tcp, &status, sizeof(status), 1)) goto out;                 
    if (rc) { errno = write_error; goto out; }
    result = 0;
out:
    ;
    int saved = errno;
    /* 写请求引用完整接收内存，先关闭队列，再释放缓冲区。 */
    io_uring_queue_exit(&ring);                                                                            //释放 io_uring 的内核资源、unmap 共享内存，销毁提交 / 完成环
    free(buffer);   
    errno = saved;
    return result;
}

struct transfer {
    int tcp, file, result;
    uint32_t mode;
    atomic_int done;
};//主节点向后台传输线程传递参数、获取结果的结构体, tcp:从节点fd, file:待发送文件的fd, result:传输执行结果, mode:传输方式, done:原子类型保证线程安全的完成标志

static void *master_transfer(void *arg)                                                         //主节点后台传输线程入口函数       
{
    struct transfer *t = arg;
    struct stat st;
    uint32_t crc;
    struct sync_rdma *rdma = NULL;
    t->result = -1;
    if (fstat(t->file, &st) || st.st_size < 0 || file_crc(t->file, &crc)) goto out;             //获取和校验源文件信息
    if (t->mode == RDMA_MODE && !(rdma = sync_rdma_open(t->tcp))) goto out;                     //RDMA模式启动时, 初始化本次全量同步所需 RDMA 资源
    uint64_t size = st.st_size;

    struct sync_file header = {                                                                 //全量快照文件头变量,包括协议标识,文件大小
        htonl(SYNC_FILE_MAGIC), 
        htonl(size >> 32), 
        htonl(size), 
        htonl(crc)
    };

    if (sync_io(t->tcp, &header, sizeof(header), 1)) goto out;                                  //主节点向从节点fd发送rdb文件头
    int rc = rdma ? sync_rdma_transfer(rdma, t->tcp, t->file, size, 1) :                        //RDMA模式下执行sync_rdma_transfer()发送文件,否则执行send_file
                    send_file(t->tcp, t->file, size);
    if (rc) goto out;
    t->result = 0;
out:
    sync_rdma_close(rdma);
    atomic_store(&t->done, 1);
    return NULL;
}

int kvs_sync_master(int fd)                                                                     //处理同步请求的入口函数
{
    static int busy; /* 仅由网络调度线程访问，限制同时生成的同步快照数量。 */
    char path[] = "/tmp/kvs-fullsync-master-XXXXXX";
    int file = -1, status = 0, created = 0, success = 0;
    int handed_off = 0;
    struct repl_session *session = NULL;
    pid_t child = -1;
    if (strcmp(g_config.role, "master") || busy) return 0;
    busy = 1;
    uint32_t mode = !strcmp(g_config.sync_transport, "rdma") ? RDMA_MODE : SENDFILE_MODE;
    file = mkstemp(path);                                                                        //创建唯一临时文件，返回 fd
    if (file < 0) goto out;
    created = 1;
    if (!strcmp(g_config.replication_mode, "ebpf")) {
        /* BEGIN 与 fork 之间不能让出协程，确保缓存从快照边界开始。 */
        kvs_repl_probe(REPL_BEGIN, NULL, 0, 0, 0);
    } else {
        session = kvs_repl_prepare(fd);
        if (!session) goto out;
        kvs_repl_begin(session);
    }
    child = kvs_sync_snapshot(path);                                                             //创建子进程,生成快照
    if (child < 0) goto out;
    for (;;) {                                                                                   //等待子进程结束, 如果子进程未结束, 让出执行权, 避免阻塞主线程点处理客户端消息
        pid_t rc = waitpid(child, &status, WNOHANG);
        if (rc == child) break;
        if (rc < 0 && errno != EINTR) goto out;
        kvs_sync_pause(10);
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status)) goto out;                                      //验证子进程退出状态是否合法
    /* 按路径重新打开文件，兼容持久化实现通过重命名替换文件的情况。 */
    close(file);
    file = open(path, O_RDONLY);
    if (file < 0) goto out;
    /* 协程使用共享栈，后台线程参数必须独立分配，并在线程退出后释放。 */
    struct transfer *transfer = calloc(1, sizeof(*transfer));                                      
    if (!transfer) goto out;
    transfer->tcp = fd;
    transfer->file = file;
    transfer->mode = mode;
    atomic_init(&transfer->done, 0);
    pthread_t worker;
    if (pthread_create(&worker, NULL, master_transfer, transfer)) {                                 //创建后台传输线程, 回调master_transfer
        free(transfer);
        goto out;
    }
    while (!atomic_load(&transfer->done)) kvs_sync_pause(10);                                       //检验传输是否完成, 让出式等待
    pthread_join(worker, NULL);                                                                     //阻塞等待worker结束,回收资源
    int transfer_result = transfer->result;
    free(transfer);
    if (transfer_result) {
        fprintf(stderr, "fullsync: fd=%d transport=%s failed\n", fd,
                mode == RDMA_MODE ? "rdma-write" : "sendfile");
        goto out;
    }
    /* 传输线程退出后，由同步协程接收从节点加载完成通知。 */
    char finished[sizeof(SYNC_FIN) - 1];
    if (sync_io(fd, finished, sizeof(finished), 0) ||
        memcmp(finished, SYNC_FIN, sizeof(finished))) goto out;
    success = 1;
    if (!strcmp(g_config.replication_mode, "ebpf"))
        kvs_repl_probe(REPL_READY, NULL, 0, 0, 0);
    if (success && session) {
        if (kvs_repl_ready(session) == 0) {                                                         //确认从节点加载完成后，通知转发器或启动增量发送协程
            session = NULL;
            handed_off = 1;
        } else success = 0;
    }
out:
    if (!success && !strcmp(g_config.replication_mode, "ebpf"))
        kvs_repl_probe(REPL_ABORT, NULL, 0, 0, 0);
    kvs_repl_abort(session);
    if (!success) fprintf(stderr, "fullsync: fd=%d sync did not complete\n", fd);
    if (file >= 0) close(file);
    if (created) unlink(path);
    busy = 0;
    return handed_off;
}

struct slave_transfer { 
    int tcp, file, result;
};//用于从节点启动流程与后台接收线程之间传递参数和结果

static void *slave_receive(void *arg)                                                                       //从节点快照接收线程
{
    struct slave_transfer *t = arg;
    int use_rdma = !strcmp(g_config.sync_transport, "rdma");                                                //判断是否启用rdma同步
    struct sync_rdma *rdma = NULL;
    t->result = -1;
    /* 先按 TCP 本地地址选择 RDMA 设备，收到文件大小后再注册完整接收内存。 */   
    if (use_rdma && !(rdma = sync_rdma_open(t->tcp))) goto out;                                              //初始化rdma
    struct sync_file header;
    if (sync_io(t->tcp, &header, sizeof(header), 0) || ntohl(header.magic) != SYNC_FILE_MAGIC) goto out;
    uint64_t size = ((uint64_t)ntohl(header.size_hi) << 32) | ntohl(header.size_lo);
    if (size > INT64_MAX) goto out;
    int rc = use_rdma ? sync_rdma_transfer(rdma, t->tcp, t->file, size, 0) :                                 //根据同步模式开始接受
                        receive_file(t->tcp, t->file, size);
    uint32_t crc;
    if (rc || fsync(t->file) || file_crc(t->file, &crc) || crc != ntohl(header.crc)) goto out;
    t->result = 0;
out:
    sync_rdma_close(rdma);
    return NULL;
}

int kvs_sync_slave(void)
{
    if (strcmp(g_config.role, "slave")) return 0;
    char path[] = "/tmp/kvs-fullsync-slave-XXXXXX";

    struct slave_transfer t = {
        .tcp = -1,
        .file = mkstemp(path),
        .result = -1
    };

    if (t.file < 0) return -1;
    pthread_t worker;
    int listener = -1;
    int result = -1;
    /* 启动入口负责建立连接并发起同步，随后交给后台线程接收快照。 */
    t.tcp = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);                                                  //与主节点建立tcp
    if (t.tcp < 0) goto out;
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons(g_config.port)};
    inet_pton(AF_INET, g_config.master_host, &addr.sin_addr);
    if (connect(t.tcp, (struct sockaddr *)&addr, sizeof(addr))) {
        if (errno != EINPROGRESS || wait_socket(t.tcp, POLLOUT, milliseconds() + SYNC_TIMEOUT)) goto out;
        int error = 0;
        socklen_t len = sizeof(error);
        if (getsockopt(t.tcp, SOL_SOCKET, SO_ERROR, &error, &len) || error) goto out;
    }
    char identity[] = KVS_SYNC_ID;
    if (sync_io(t.tcp, identity, sizeof(identity) - 1, 1)) goto out;                                           //发送同步请求
    if (pthread_create(&worker, NULL, slave_receive, &t)) goto out;                                            //创建接收线程进行接收
    pthread_join(worker, NULL);
    if (t.result || kvs_sync_install(path)) goto out;                                                          //加载快照
    /* 加载完快照后先监听，再通知 master READY；增量使用独立连接。 */
    if (!strcmp(g_config.replication_mode, "ebpf")) {
        listener = socket(AF_INET, SOCK_STREAM, 0);
        if (listener < 0) goto out;
        int reuse = 1;
        setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        struct sockaddr_in local = {
            .sin_family = AF_INET,
            .sin_port = htons(g_config.replication_port),
            .sin_addr.s_addr = htonl(INADDR_ANY)
        };
        if (bind(listener, (struct sockaddr *)&local, sizeof(local)) ||
            listen(listener, 1)) goto out;
    }
    char finished[] = SYNC_FIN;
    if (sync_io(t.tcp, finished, sizeof(finished) - 1, 1)) goto out;
    if (listener >= 0) {
        struct pollfd p = {.fd = listener, .events = POLLIN};
        if (poll(&p, 1, SYNC_TIMEOUT) <= 0) goto out;
        int incremental = accept4(listener, NULL, NULL, SOCK_NONBLOCK);
        if (incremental < 0) goto out;
        close(t.tcp);
        t.tcp = incremental;
    }
    kvs_repl_slave_attach(t.tcp); //交给现有 server_reader 接收增量命令
    t.tcp = -1;
    result = 0;
out:
    if (listener >= 0) close(listener);
    if (t.tcp >= 0) close(t.tcp);
    close(t.file);
    unlink(path);
    if (result)
        fprintf(stderr, "fullsync: slave %s\n", result ? "failed (not serving clients)" : "loaded and acknowledged");
    return result;
}
