#include "rdma_write.h"
#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <infiniband/verbs.h>
#include <liburing.h>
#define WINDOW (1024U * 1024U)
#define BATCH_WR 8U
#define BATCH_BYTES (WINDOW * BATCH_WR)
struct sync_rdma {
    struct ibv_context *ctx;                    //已打开的 RDMA 设备上下文
    struct ibv_pd *pd;                          //保护域，关联并隔离队列对、注册内存等资源
    struct ibv_comp_channel *channel;           //完成通知通道，用于通知程序有完成事件
    struct ibv_cq *cq;                          //完成队列，保存操作完成结果
    struct ibv_qp *qp;                          //队列对，用于提交 RDMA 收发请求
    struct ibv_mr *mr;                          //注册内存的信息，包含地址范围和访问密钥
    unsigned char *buf;                         //传输缓冲区，发送端存放待发数据，接收端存放完整快照
    struct io_uring ring;                       //从节点将内存数据写入文件的 io_uring 实例
    int ring_ready;                             //ring 是否初始化成功，决定清理时是否释放
    struct ibv_port_attr port;                  //RDMA 端口属性，如状态、MTU、LID
    union ibv_gid gid;                          //本地端口的全局标识，用于 RDMA 寻址
    uint8_t port_num, gid_index;                //使用的 RDMA 端口编号
};

void sync_rdma_close(struct sync_rdma *r)
{
    if (!r) return;
    /* 写请求引用接收缓冲区，先释放队列，再注销和释放内存。 */
    if (r->ring_ready) io_uring_queue_exit(&r->ring);
    if (r->qp) ibv_destroy_qp(r->qp);
    if (r->mr) ibv_dereg_mr(r->mr);
    if (r->cq) ibv_destroy_cq(r->cq);
    if (r->channel) ibv_destroy_comp_channel(r->channel);
    if (r->pd) ibv_dealloc_pd(r->pd);
    if (r->ctx) ibv_close_device(r->ctx);
    free(r->buf);
    free(r);
}

static int select_device(struct sync_rdma *r, int tcp)//为本次同步选择 RDMA 设备、端口和 GID
{
    int count = 0;
    struct sockaddr_in local;
    socklen_t len = sizeof(local);
    if (getsockname(tcp, (struct sockaddr *)&local, &len) || local.sin_family != AF_INET)
        return -1;
    union ibv_gid expected = {0}, zero = {0};
    expected.raw[10] = expected.raw[11] = 0xff;
    memcpy(expected.raw + 12, &local.sin_addr, 4);
    struct ibv_device **devices = ibv_get_device_list(&count);
    if (!devices) return -1;
    int best = 0;
    /* RoCE 按 TCP 实际本地地址匹配 GID，避免多网卡时误选第一块设备。 */
    for (int i = 0; i < count; ++i) {
        struct ibv_context *ctx = ibv_open_device(devices[i]);
        if (!ctx) continue;
        struct ibv_device_attr device;
        if (ibv_query_device(ctx, &device)) { ibv_close_device(ctx); continue; }
        for (int p = 1; p <= device.phys_port_cnt; ++p) {
            struct ibv_port_attr port;
            if (ibv_query_port(ctx, p, &port) || port.state != IBV_PORT_ACTIVE) continue;
            for (int g = 0; g < port.gid_tbl_len && g < 256; ++g) {
                union ibv_gid gid;
                struct ibv_gid_entry entry;
                int extended = ibv_query_gid_ex(ctx, p, g, &entry, 0) == 0;
                if (extended) gid = entry.gid;
                else if (ibv_query_gid(ctx, p, g, &gid)) continue;
                if (!memcmp(&gid, &zero, sizeof(gid))) continue;
                int score = 1;
                if (port.link_layer == IBV_LINK_LAYER_ETHERNET) {
                    if (memcmp(&gid, &expected, sizeof(gid))) continue;
                    /* 同一地址通常有两种 RoCE GID，优先选择支持路由的 v2。 */
                    score = extended && entry.gid_type == IBV_GID_TYPE_ROCE_V2 ? 3 : 2;
                } else if (port.link_layer != IBV_LINK_LAYER_INFINIBAND) continue;
                if (score <= best) continue;
                if (r->ctx && r->ctx != ctx) ibv_close_device(r->ctx);
                r->ctx = ctx; r->port = port; r->gid = gid;
                r->port_num = p; r->gid_index = g;
                best = score;
            }
        }
        if (ctx != r->ctx) ibv_close_device(ctx);
    }
    ibv_free_device_list(devices);
    if (!r->ctx) return -1;
    return 0;
}

struct sync_rdma *sync_rdma_open(int tcp)                                           //
{
    struct sync_rdma *r = calloc(1, sizeof(*r));                                    //分配 struct sync_rdma
    if (!r || select_device(r, tcp)) goto fail;                                     //选择设备
    r->pd = ibv_alloc_pd(r->ctx);                                                   //创建保护域
    r->channel = ibv_create_comp_channel(r->ctx);                                   //创建完成通知通道
    if (!r->channel) goto fail;
    int flags = fcntl(r->channel->fd, F_GETFL);                                     //读取RDMA 完成通知通道的 fd 的状态标志
    if (flags < 0 || fcntl(r->channel->fd, F_SETFL, flags | O_NONBLOCK)) goto fail; //设置其为非阻塞, 代码循环调用 ibv_get_cq_event()，每次取出一条完成通知, 程序事先不知道有多少条，所以取完最后一条后，还会再调用一次, 设置为非阻塞可以返回EAGAIN退出循环
    r->cq = ibv_create_cq(r->ctx, BATCH_WR * 2, NULL, r->channel, 0);               //创建完成队列
    if (!r->pd || !r->cq) goto fail;
    struct ibv_qp_init_attr init = {                                                //定义队列队QP配置
        .send_cq = r->cq, .recv_cq = r->cq, .qp_type = IBV_QPT_RC,
        .cap = {.max_send_wr = BATCH_WR, .max_recv_wr = 4,
                .max_send_sge = 1, .max_recv_sge = 1}
    };
    r->qp = ibv_create_qp(r->pd, &init);                                            //创建qp
    if (!r->qp) goto fail;
    struct ibv_qp_attr attr = {.qp_state = IBV_QPS_INIT,
        .port_num = r->port_num, .pkey_index = 0,
        .qp_access_flags = IBV_ACCESS_REMOTE_WRITE};
    if (ibv_modify_qp(r->qp, &attr, IBV_QP_STATE | IBV_QP_PORT |                    //按定义好的配置去配置qp
                      IBV_QP_PKEY_INDEX | IBV_QP_ACCESS_FLAGS)) goto fail;
    return r;
fail:
    sync_rdma_close(r);
    fprintf(stderr, "fullsync: RDMA device/port/GID initialization failed\n");
    return NULL;
}

/* 网络字节序描述符：队列对编号、远端密钥、地址高低位、LID、MTU 和 GID。 */
static int connect_qp(struct sync_rdma *r, int fd, uint32_t peer[10])                   //分配并注册传输缓冲区后、正式传输快照前触发, 双方通过 TCP 交换 RDMA 参数, 让本地队列对进入可通信状态
{
    uint64_t addr = (uintptr_t)r->buf;
    uint32_t local[10] = {htonl(r->qp->qp_num), htonl(r->mr->rkey),
        htonl(addr >> 32), htonl(addr), htonl(r->port.lid), htonl(r->port.active_mtu)};
    memcpy(local + 6, r->gid.raw, 16);
    if (sync_io(fd, local, sizeof(local), 1) || sync_io(fd, peer, sizeof(local), 0))
        return -1;
    unsigned mtu = ntohl(peer[5]);
    if (mtu < IBV_MTU_256 || mtu > IBV_MTU_4096) return -1;
    struct ibv_qp_attr a = {.qp_state = IBV_QPS_RTR,
        .path_mtu = mtu < r->port.active_mtu ? mtu : r->port.active_mtu,
        .dest_qp_num = ntohl(peer[0]), .rq_psn = 0,
        .max_dest_rd_atomic = 1, .min_rnr_timer = 12,
        .ah_attr = {.dlid = ntohl(peer[4]), .port_num = r->port_num,
                    .is_global = 1}};
    memcpy(a.ah_attr.grh.dgid.raw, peer + 6, 16);
    a.ah_attr.grh.sgid_index = r->gid_index;
    a.ah_attr.grh.hop_limit = 64;
    if (ibv_modify_qp(r->qp, &a, IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU |
        IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER))
        return -1;
    memset(&a, 0, sizeof(a));
    a.qp_state = IBV_QPS_RTS;
    a.timeout = 14; a.retry_cnt = 7; a.rnr_retry = 7;
    a.max_rd_atomic = 1;
    if (ibv_modify_qp(r->qp, &a, IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
        IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC)) return -1;
    uint32_t ready = htonl(1), ack;
    return sync_io(fd, &ready, 4, 1) || sync_io(fd, &ack, 4, 0) || ack != ready ? -1 : 0;
}

/* 通知可能在 CQ 已被取空后到达，因此允许没有对应完成项的事件。 */
static int consume_cq_events(struct sync_rdma *r)
{
    for (;;) {
        struct ibv_cq *cq;
        void *context;
        if (ibv_get_cq_event(r->channel, &cq, &context)) {
            if (errno == EINTR) continue;
            return errno == EAGAIN || errno == EWOULDBLOCK ? 0 : -1;
        }
        ibv_ack_cq_events(cq, 1);
        if (cq != r->cq) return -1;
    }
}

static int write_batch(struct sync_rdma *r, uint32_t peer[10], size_t n, uint64_t file_offset)  
//r：本地 RDMA 资源，包含发送缓冲区、注册内存、队列对和完成队列, 
// peer[10]：对端的 RDMA 参数
//n：本批次要发送的字节数
//file_offset：本批数据在完整快照中的字节偏移，用于确定写入对端缓冲区的位置
{
    struct ibv_sge sg[BATCH_WR] = {0};                                                          // 定义包含 BATCH_WR 个元素的内存片段描述符数组, 并全部初始化为零
    struct ibv_send_wr wr[BATCH_WR] = {0}, *bad;
    unsigned count = (n + WINDOW - 1) / WINDOW;
    uint64_t remote = ((uint64_t)ntohl(peer[2]) << 32) | ntohl(peer[3]);                        //对端传来的两个 32 位整数，拼回 64 位远端缓冲区起始地址
    /* 每个请求使用独立槽位，通过链表一次提交整批 WR。 */
    for (unsigned i = 0; i < count; ++i) {                                                      //填充整批wr
        size_t offset = (size_t)i * WINDOW;
        sg[i] = (struct ibv_sge){
            .addr = (uintptr_t)(r->buf + offset),
            .length = n - offset < WINDOW ? n - offset : WINDOW, 
            .lkey = r->mr->lkey
        };
        wr[i] = (struct ibv_send_wr){
            .wr_id = i + 1, 
            .sg_list = &sg[i],
            .num_sge = 1, .opcode = IBV_WR_RDMA_WRITE, 
            .send_flags = IBV_SEND_SIGNALED,
            .next = i + 1 < count ? &wr[i + 1] : NULL
        };
        wr[i].wr.rdma.remote_addr = remote + file_offset + offset;
        wr[i].wr.rdma.rkey = ntohl(peer[1]);
    }
    int posted = ibv_post_send(r->qp, wr, &bad);                                                //投递WR, 把WR挂进SQ
    if (posted) { errno = posted; return -1; }
    struct timespec start, now;
    clock_gettime(CLOCK_MONOTONIC, &start);
    int armed = 0;
    unsigned completed = 0;
    unsigned seen = 0;
    for (;;) {                                                                                  //批量收割cqe, completed != count时(未完成), 阻塞等待新的cqe
        struct ibv_wc wc[BATCH_WR];                            
        int rc = ibv_poll_cq(r->cq, BATCH_WR, wc);
        if (rc < 0) return -1;
        /* 一次最多收割整批 CQE，逐项校验，不能收到首个完成就复用缓冲区。 */
        for (int i = 0; i < rc; ++i) {                                                          //批量收割cqe   
            if (wc[i].status != IBV_WC_SUCCESS || wc[i].opcode != IBV_WC_RDMA_WRITE ||
                wc[i].wr_id < 1 || wc[i].wr_id > count) { errno = EIO; return -1; }
            if (wc[i].qp_num != r->qp->qp_num) { errno = EIO; return -1; }
            unsigned bit = 1U << (wc[i].wr_id - 1);
            if (seen & bit) { errno = EIO; return -1; }
            seen |= bit;
            ++completed;
        }
        if (completed == count) {
            if (consume_cq_events(r)) return -1;
            return 0;
        }
        clock_gettime(CLOCK_MONOTONIC, &now);
        int64_t elapsed = (int64_t)(now.tv_sec - start.tv_sec) * 1000000000LL +
                          now.tv_nsec - start.tv_nsec;
        if (elapsed >= 30000000000LL) { errno = ETIMEDOUT; return -1; }                         //超时判断
        /* 先主动轮询 50 微秒，之后等待完成事件，不再定时休眠。 */
        if (rc || elapsed < 50000) continue;
        if (!armed) {
            if (ibv_req_notify_cq(r->cq, 0)) return -1;                                         //开启完成通知
            armed = 1;
            /* 订阅后重新检查 CQ，避免完成发生在检查与订阅之间而漏唤醒。 */
            continue;
        }
        struct pollfd p = {.fd = r->channel->fd, .events = POLLIN};                              
        int timeout = (int)((30000000000LL - elapsed + 999999) / 1000000);
        rc = poll(&p, 1, timeout);                                                              //阻塞等待完成通知通道可读,避免持续轮询cq空耗cpu
        if (rc < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (!rc) { errno = ETIMEDOUT; return -1; }
        if (p.revents & (POLLERR | POLLHUP | POLLNVAL)) return -1;
        if (consume_cq_events(r)) return -1;                                                    //如果有通知, 取走并确认通知, 回到循环调用 ibv_poll_cq() 取出实际完成结果
        armed = 0;
    }
}

/* 每轮最多八个带文件偏移的写请求；短写继续补齐，出错也收齐已提交请求。 */
static int write_memory_file(struct io_uring *ring, int file, unsigned char *buffer, uint64_t size) //使用 io_uring 将内存中的完整快照分批写入文件
{
    uint64_t position = 0;
    while (position < size) {
        uint64_t offsets[BATCH_WR];
        unsigned lengths[BATCH_WR] = {0};
        for (unsigned i = 0; i < BATCH_WR && position < size; ++i) {
            offsets[i] = position;
            lengths[i] = size - position < WINDOW ? (unsigned)(size - position) : WINDOW;
            position += lengths[i];
        }
        for (;;) {
            unsigned queued = 0, submitted = 0;
            int error = 0;
            for (unsigned i = 0; i < BATCH_WR; ++i) {
                if (!lengths[i]) continue;
                struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
                if (!sqe) { errno = EIO; return -1; }
                io_uring_prep_write(sqe, file, buffer + offsets[i], lengths[i], offsets[i]);
                sqe->user_data = i;
                ++queued;
            }
            if (!queued) break;
            while (submitted < queued) {
                int rc = io_uring_submit(ring);
                if (rc == -EINTR) continue;
                if (rc <= 0) { error = rc < 0 ? -rc : EIO; break; }
                submitted += (unsigned)rc;
            }
            for (unsigned j = 0; j < submitted; ++j) {
                struct io_uring_cqe *cqe;
                int rc;
                do { rc = io_uring_wait_cqe(ring, &cqe); } while (rc == -EINTR);
                if (rc < 0) { errno = -rc; return -1; }
                unsigned i = cqe->user_data;
                if (i >= BATCH_WR || cqe->res <= 0 || (unsigned)cqe->res > lengths[i]) {
                    if (!error) error = cqe->res < 0 ? -cqe->res : EIO;
                } else {
                    offsets[i] += cqe->res;
                    lengths[i] -= cqe->res;
                }
                io_uring_cqe_seen(ring, cqe);
            }
            if (error) { errno = error; return -1; }
        }
    }
    return 0;
}

int sync_rdma_transfer(struct sync_rdma *r, int tcp, int file, uint64_t size, int sending)
{
    /* 文件头已到达，此时才能确定接收端完整注册内存的大小。 */
    if (size > SIZE_MAX || size > INT64_MAX) { errno = EOVERFLOW; return -1; }
    size_t buffer_bytes = sending ? BATCH_BYTES : (size ? (size_t)size : 1);
    int rc = posix_memalign((void **)&r->buf, 4096, buffer_bytes);                                  //分配页面对齐的缓冲区
    if (rc) { errno = rc; return -1; }
    r->mr = ibv_reg_mr(r->pd, r->buf, buffer_bytes,
                      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);                            //注册mr
    if (!r->mr) {
        int saved = errno;
        fprintf(stderr, "fullsync: 注册 %zu 字节内存失败：%s\n", buffer_bytes, strerror(saved));
        errno = saved;
        return -1;
    }
    if (!sending) {                                                                                 //sending=0, 从节点初始化io_uring
        rc = io_uring_queue_init(BATCH_WR, &r->ring, 0);
        if (rc < 0) { errno = -rc; return -1; }
        r->ring_ready = 1;
    }
    struct io_uring *ring = sending ? NULL : &r->ring;                                              //sending=0, 从节点分配初始化的ring
    uint32_t peer[10];
    if (connect_qp(r, tcp, peer)) return -1;                                                        //向对端发送本地mr信息
    /* 接收端保留完整文件，内存接收计时与后续文件写入分开。 */
    const uint64_t file_bytes = size;
    struct timespec started, finished;
    int timed = sending && clock_gettime(CLOCK_MONOTONIC_RAW, &started) == 0;
    while (size) {                                                                                  //当剩余字节数存在时
        size_t n = size < BATCH_BYTES ? (size_t)size : BATCH_BYTES;
        uint32_t notice = htonl(n), ack;
        if (sending) {                                                                              //发送端要做的事:
            size_t done = 0;
            while (done < n) {
                ssize_t rc = read(file, r->buf + done, n - done);
                if (rc < 0 && errno == EINTR) continue;
                if (rc <= 0) return -1;
                done += rc;
            }
            if (write_batch(r, peer, n, file_bytes - size)) return -1;                              //发送端通过rdma写入对端内存, 通过tcp通知发送完成,等待确认
            if (sync_io(tcp, &notice, 4, 1)) return -1;
            if (sync_io(tcp, &ack, 4, 0) || ack != notice) return -1;
        } else {                                                                                    //接收端等待tcp通知, 并回复确认
            if (sync_io(tcp, &ack, 4, 0) || ack != notice) return -1;
            /* 数据已进入完整缓冲区的对应偏移，后续批次不会覆盖。 */
            if (sync_io(tcp, &notice, 4, 1)) return -1;
        }
        size -= n;
    }
    int write_result = 0;
    if (!sending) {                                                                                 //接收端io_uring写落盘文件, 并通过tcp告知发送端同步状态
        write_result = write_memory_file(ring, file, r->buf, file_bytes);
        /* 写入状态与逐批接收确认独立，失败时客户端不能报告整体成功。 */
        uint32_t status = htonl(write_result ? 0 : 1);
        int saved = errno;
        if (sync_io(tcp, &status, sizeof(status), 1)) return -1;
        if (write_result) { errno = saved; return -1; }
    }
    /* 只有全部传输成功才输出速率，避免把计划大小当作已传输字节数。 */
    if (timed && clock_gettime(CLOCK_MONOTONIC_RAW, &finished) == 0) {
        double seconds = (double)(finished.tv_sec - started.tv_sec) +
                         (finished.tv_nsec - started.tv_nsec) / 1e9;
        //if (seconds > 0)
            //fprintf(stderr, "fullsync: RDMA bytes=%" PRIu64
                    //" throughput=%.3f MiB/s (%.3f Gbit/s)\n",
                    //file_bytes, file_bytes / seconds / 1048576.0,
                    //file_bytes / seconds * 8.0 / 1e9);
    }
    if (sending) {                                                                                   //发送端接收来自接收端的同步状态
        uint32_t status;
        if (sync_io(tcp, &status, sizeof(status), 0)) return -1;
        if (ntohl(status) != 1) { errno = EIO; return -1; }
    }
    return 0;                                                                                        //同步成功返回0
}
