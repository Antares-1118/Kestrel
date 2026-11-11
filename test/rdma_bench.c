#define _GNU_SOURCE
#include <stdint.h>
#include <liburing.h>
#include <infiniband/verbs.h>
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static int64_t now_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

/* 独立进程使用事件等待控制消息，不依赖协程和引擎。 */
static int sync_io(int fd, void *buf, size_t len, int sending)
{
    size_t done = 0;
    int64_t deadline = now_ms() + 30000;
    while (done < len) {
        ssize_t n = sending ? send(fd, (char *)buf + done, len - done,
                                  MSG_NOSIGNAL | MSG_DONTWAIT) :
                             recv(fd, (char *)buf + done, len - done, MSG_DONTWAIT);
        if (n > 0) { done += n; continue; }
        if (!n) { errno = ECONNRESET; return -1; }
        if (errno == EINTR) continue;
        if (errno != EAGAIN && errno != EWOULDBLOCK) return -1;
        int64_t left = deadline - now_ms();
        if (left <= 0) { errno = ETIMEDOUT; return -1; }
        struct pollfd p = {fd, sending ? POLLOUT : POLLIN, 0};
        int rc = poll(&p, 1, (int)left);
        if (rc < 0 && errno != EINTR) return -1;
    }
    return 0;
}

#define WINDOW (1024U * 1024U)
#define BATCH_WR 8U
#define BATCH_BYTES (WINDOW * BATCH_WR)
/* 批量协议与旧版单窗口协议区分，避免两端缓冲区大小不一致。 */
#define BENCH_MAGIC 0x52424e32U
struct sync_rdma {
    struct ibv_context *ctx;
    struct ibv_pd *pd;
    struct ibv_comp_channel *channel;
    struct ibv_cq *cq;
    struct ibv_qp *qp;
    struct ibv_mr *mr;
    unsigned char *buf;
    struct ibv_port_attr port;
    union ibv_gid gid;
    uint8_t port_num, gid_index;
};

static void sync_rdma_close(struct sync_rdma *r)
{
    if (!r) return;
    if (r->qp) ibv_destroy_qp(r->qp);
    if (r->mr) ibv_dereg_mr(r->mr);
    if (r->cq) ibv_destroy_cq(r->cq);
    if (r->channel) ibv_destroy_comp_channel(r->channel);
    if (r->pd) ibv_dealloc_pd(r->pd);
    if (r->ctx) ibv_close_device(r->ctx);
    free(r->buf);
    free(r);
}

static int select_device(struct sync_rdma *r, int tcp)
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
    fprintf(stderr, "fullsync: auto RDMA device=%s port=%u gid_index=%u\n",
            ibv_get_device_name(r->ctx->device), r->port_num, r->gid_index);
    return 0;
}

static struct sync_rdma *sync_rdma_open(int tcp, size_t buffer_bytes)
{
    struct sync_rdma *r = calloc(1, sizeof(*r));
    if (!r || select_device(r, tcp)) goto fail;
    r->pd = ibv_alloc_pd(r->ctx);
    r->channel = ibv_create_comp_channel(r->ctx);
    if (!r->channel) goto fail;
    int flags = fcntl(r->channel->fd, F_GETFL);
    if (flags < 0 || fcntl(r->channel->fd, F_SETFL, flags | O_NONBLOCK)) goto fail;
    r->cq = ibv_create_cq(r->ctx, BATCH_WR * 2, NULL, r->channel, 0);
    if (!r->pd || !r->cq) goto fail;
    int allocation_error = posix_memalign((void **)&r->buf, 4096, buffer_bytes);
    if (allocation_error) { errno = allocation_error; goto fail; }
    r->mr = ibv_reg_mr(r->pd, r->buf, buffer_bytes,
                       IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    if (!r->mr) {
        int saved = errno;
        fprintf(stderr, "rdma: 注册 %zu 字节内存失败：%s\n", buffer_bytes, strerror(saved));
        errno = saved;
        goto fail;
    }
    struct ibv_qp_init_attr init = {
        .send_cq = r->cq, .recv_cq = r->cq, .qp_type = IBV_QPT_RC,
        .cap = {.max_send_wr = BATCH_WR, .max_recv_wr = 4,
                .max_send_sge = 1, .max_recv_sge = 1}
    };
    r->qp = ibv_create_qp(r->pd, &init);
    if (!r->qp) goto fail;
    struct ibv_qp_attr attr = {.qp_state = IBV_QPS_INIT,
        .port_num = r->port_num, .pkey_index = 0,
        .qp_access_flags = IBV_ACCESS_REMOTE_WRITE};
    if (ibv_modify_qp(r->qp, &attr, IBV_QP_STATE | IBV_QP_PORT |
                      IBV_QP_PKEY_INDEX | IBV_QP_ACCESS_FLAGS)) goto fail;
    return r;
fail:
    ;
    int saved = errno;
    sync_rdma_close(r);
    fprintf(stderr, "fullsync: RDMA device/port/GID initialization failed\n");
    errno = saved;
    return NULL;
}

/* 网络字节序描述符：队列对编号、远端密钥、地址高低位、LID、MTU 和 GID。 */
static int connect_qp(struct sync_rdma *r, int fd, uint32_t peer[10])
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
{
    struct ibv_sge sg[BATCH_WR] = {0};
    struct ibv_send_wr wr[BATCH_WR] = {0}, *bad;
    unsigned count = (n + WINDOW - 1) / WINDOW;
    uint64_t remote = ((uint64_t)ntohl(peer[2]) << 32) | ntohl(peer[3]);
    /* 每个请求使用独立槽位，通过链表一次提交整批 WR。 */
    for (unsigned i = 0; i < count; ++i) {
        size_t offset = (size_t)i * WINDOW;
        sg[i] = (struct ibv_sge){.addr = (uintptr_t)(r->buf + offset),
            .length = n - offset < WINDOW ? n - offset : WINDOW, .lkey = r->mr->lkey};
        wr[i] = (struct ibv_send_wr){.wr_id = i + 1, .sg_list = &sg[i],
            .num_sge = 1, .opcode = IBV_WR_RDMA_WRITE, .send_flags = IBV_SEND_SIGNALED,
            .next = i + 1 < count ? &wr[i + 1] : NULL};
        wr[i].wr.rdma.remote_addr = remote + file_offset + offset;
        wr[i].wr.rdma.rkey = ntohl(peer[1]);
    }
    int posted = ibv_post_send(r->qp, wr, &bad);
    if (posted) { errno = posted; return -1; }
    struct timespec start, now;
    clock_gettime(CLOCK_MONOTONIC, &start);
    int armed = 0;
    unsigned completed = 0;
    unsigned seen = 0;
    for (;;) {
        struct ibv_wc wc[BATCH_WR];
        int rc = ibv_poll_cq(r->cq, BATCH_WR, wc);
        if (rc < 0) return -1;
        /* 一次最多收割整批 CQE，逐项校验，不能收到首个完成就复用缓冲区。 */
        for (int i = 0; i < rc; ++i) {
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
        if (elapsed >= 30000000000LL) { errno = ETIMEDOUT; return -1; }
        /* 先主动轮询 50 微秒，之后等待完成事件，不再定时休眠。 */
        if (rc || elapsed < 50000) continue;
        if (!armed) {
            if (ibv_req_notify_cq(r->cq, 0)) return -1;
            armed = 1;
            /* 订阅后重新检查 CQ，避免完成发生在检查与订阅之间而漏唤醒。 */
            continue;
        }
        struct pollfd p = {.fd = r->channel->fd, .events = POLLIN};
        int timeout = (int)((30000000000LL - elapsed + 999999) / 1000000);
        rc = poll(&p, 1, timeout);
        if (rc < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (!rc) { errno = ETIMEDOUT; return -1; }
        if (p.revents & (POLLERR | POLLHUP | POLLNVAL)) return -1;
        if (consume_cq_events(r)) return -1;
        armed = 0;
    }
}

static uint64_t transfer_now_ns(void)
{
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC_RAW, &t)) return 0;
    return (uint64_t)t.tv_sec * 1000000000ULL + t.tv_nsec;
}

/* 每个阶段只累计耗时，不在逐块传输路径打印日志。 */
static void account_stage(uint64_t *total, uint64_t *previous)
{
    uint64_t now = transfer_now_ns();
    if (*previous && now >= *previous) *total += now - *previous;
    *previous = now;
}

/* 每轮最多八个带文件偏移的写请求；短写继续补齐，出错也收齐已提交请求。 */
static int write_memory_file(struct io_uring *ring, int file, unsigned char *buffer, uint64_t size)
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

static int sync_rdma_transfer(struct sync_rdma *r, int tcp, int file, uint64_t size,
                              int sending, struct io_uring *ring)
{
    uint32_t peer[10];
    if (connect_qp(r, tcp, peer)) return -1;
    /* 接收端保留完整文件，内存接收计时与后续文件写入分开。 */
    const uint64_t file_bytes = size;
    struct timespec started, finished;
    int timed = sending && clock_gettime(CLOCK_MONOTONIC_RAW, &started) == 0;
    uint64_t receive_started = transfer_now_ns();
    uint64_t file_ns = 0, rdma_ns = 0, notice_ns = 0, ack_ns = 0, blocks = 0, batches = 0;
    while (size) {
        size_t n = size < BATCH_BYTES ? (size_t)size : BATCH_BYTES;
        uint32_t notice = htonl(n), ack;
        uint64_t previous = transfer_now_ns();
        if (sending) {
            size_t done = 0;
            while (done < n) {
                ssize_t rc = read(file, r->buf + done, n - done);
                if (rc < 0 && errno == EINTR) continue;
                if (rc <= 0) return -1;
                done += rc;
            }
            account_stage(&file_ns, &previous);
            if (write_batch(r, peer, n, file_bytes - size)) return -1;
            account_stage(&rdma_ns, &previous);
            if (sync_io(tcp, &notice, 4, 1)) return -1;
            account_stage(&notice_ns, &previous);
            if (sync_io(tcp, &ack, 4, 0) || ack != notice) return -1;
            account_stage(&ack_ns, &previous);
        } else {
            if (sync_io(tcp, &ack, 4, 0) || ack != notice) return -1;
            account_stage(&notice_ns, &previous);
            /* 数据已进入完整缓冲区的对应偏移，后续批次不会覆盖。 */
            if (sync_io(tcp, &notice, 4, 1)) return -1;
            account_stage(&ack_ns, &previous);
        }
        size -= n;
        blocks += (n + WINDOW - 1) / WINDOW;
        ++batches;
    }
    uint64_t receive_finished = transfer_now_ns();
    uint64_t write_ns = 0;
    int write_result = 0;
    if (!sending) {
        write_result = write_memory_file(ring, file, r->buf, file_bytes);
        uint64_t finished_ns = transfer_now_ns();
        write_ns = finished_ns - receive_finished;
        /* 写入状态与逐批接收确认独立，失败时客户端不能报告整体成功。 */
        uint32_t status = htonl(write_result ? 0 : 1);
        int saved = errno;
        if (sync_io(tcp, &status, sizeof(status), 1)) return -1;
        if (write_result) { errno = saved; return -1; }
        fprintf(stderr, "rdma-server: write_mode=io_uring memory_receive=%.6f s file_write=%.6f s"
                " write_throughput=%.3f MiB/s"
                " receive_and_write=%.6f s (no fsync)\n",
                (receive_finished - receive_started) / 1e9, write_ns / 1e9,
                write_ns ? file_bytes / 1048576.0 / (write_ns / 1e9) : 0.0,
                (finished_ns - receive_started) / 1e9);
    }
    /* 只有全部传输成功才输出速率，避免把计划大小当作已传输字节数。 */
    if (timed && clock_gettime(CLOCK_MONOTONIC_RAW, &finished) == 0) {
        double seconds = (double)(finished.tv_sec - started.tv_sec) +
                         (finished.tv_nsec - started.tv_nsec) / 1e9;
        if (seconds > 0)
            fprintf(stderr, "rdma: memory receive (file write excluded) bytes=%" PRIu64
                    " elapsed=%.6f s throughput=%.3f MiB/s (%.3f Gbit/s)\n",
                    file_bytes, seconds, file_bytes / seconds / 1048576.0,
                    file_bytes / seconds * 8.0 / 1e9);
    }
    if (sending)
        fprintf(stderr, "fullsync: RDMA sender stages blocks=%" PRIu64
                " batches=%" PRIu64
                " file_read=%.6f s rdma_write_wait=%.6f s"
                " tcp_notice_send=%.6f s tcp_ack_wait=%.6f s\n",
                blocks, batches, file_ns / 1e9, rdma_ns / 1e9, notice_ns / 1e9, ack_ns / 1e9);
    else
        fprintf(stderr, "fullsync: RDMA receiver stages blocks=%" PRIu64
                " batches=%" PRIu64
                " tcp_notice_wait=%.6f s tcp_ack_send=%.6f s mode=full-memory\n",
                blocks, batches, notice_ns / 1e9, ack_ns / 1e9);
    if (sending) {
        uint32_t status;
        if (sync_io(tcp, &status, sizeof(status), 0)) return -1;
        if (ntohl(status) != 1) { errno = EIO; return -1; }
    }
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 4 || (strcmp(argv[1], "client") && strcmp(argv[1], "server"))) {
        fprintf(stderr, "用法：%s server 监听IPv4 端口\n"
                        "      %s client 服务端IPv4 端口 文件\n",
                        argv[0], argv[0]);
        return 1;
    }
    int sending = !strcmp(argv[1], "client");
    char *end;
    long port = strtol(argv[3], &end, 10);
    struct sockaddr_in addr = {.sin_family = AF_INET};
    if (*end || port < 1 || port > 65535 ||
        inet_pton(AF_INET, argv[2], &addr.sin_addr) != 1 ||
        argc != (sending ? 5 : 4)) {
        fprintf(stderr, "参数无效\n");
        return 1;
    }
    addr.sin_port = htons((uint16_t)port);
    int tcp = -1, listener = -1, file = -1, result = 1;
    struct sync_rdma *rdma = NULL;
    struct io_uring ring;
    int ring_ready = 0;
    uint64_t size = 0;
    uint32_t header[3];
    if (sending) {
        file = open(argv[4], O_RDONLY | O_CLOEXEC);
        struct stat st;
        if (file < 0 || fstat(file, &st)) goto out;
        if (!S_ISREG(st.st_mode) || st.st_size <= 0) { errno = EINVAL; goto out; }
        size = st.st_size;
        tcp = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (tcp < 0 || connect(tcp, (struct sockaddr *)&addr, sizeof(addr))) goto out;
        header[0] = htonl(BENCH_MAGIC);
        header[1] = htonl(size >> 32);
        header[2] = htonl(size);
        if (sync_io(tcp, header, sizeof(header), 1)) goto out;
    } else {
        listener = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        int reuse = 1;
        if (listener < 0 || setsockopt(listener, SOL_SOCKET, SO_REUSEADDR,
                                     &reuse, sizeof(reuse)) ||
            bind(listener, (struct sockaddr *)&addr, sizeof(addr)) || listen(listener, 1)) goto out;
        fprintf(stderr, "rdma-server: 监听 %s:%ld，等待一次传输\n", argv[2], port);
        tcp = accept4(listener, NULL, NULL, SOCK_CLOEXEC);
        if (tcp < 0 || sync_io(tcp, header, sizeof(header), 0)) goto out;
        size = ((uint64_t)ntohl(header[1]) << 32) | ntohl(header[2]);
        if (ntohl(header[0]) != BENCH_MAGIC || !size || size > INT64_MAX) {
            errno = EINVAL; goto out;
        }
        if (size > SIZE_MAX) { errno = EOVERFLOW; goto out; }
        char path[] = "/tmp/kvs-rdma-bench-XXXXXX";
        file = mkstemp(path);
        if (file < 0) goto out;
        if (unlink(path)) goto out;
        int rc = io_uring_queue_init(BATCH_WR, &ring, 0);
        if (rc < 0) { errno = -rc; goto out; }
        ring_ready = 1;
        fprintf(stderr, "rdma-server: 完整内存接收，结束后通过 io_uring 写临时文件\n");
    }
    rdma = sync_rdma_open(tcp, sending ? BATCH_BYTES : (size_t)size);
    if (!rdma) goto out;
    fprintf(stderr, "rdma-%s: 文件大小=%" PRIu64 " 字节\n", argv[1], size);
    fprintf(stderr, "rdma-%s: 单 QP，每批最多 %u 个 WR，每个槽位 %u 字节\n",
            argv[1], BATCH_WR, WINDOW);
    if (sync_rdma_transfer(rdma, tcp, file, size, sending, ring_ready ? &ring : NULL)) goto out;
    fprintf(stderr, "rdma-%s: 传输完成\n", argv[1]);
    result = 0;
out:
    if (result) fprintf(stderr, "rdma-%s: 失败（%s），请同时检查两端日志\n",
                        argv[1], strerror(errno));
    /* 先关闭 io_uring，再释放其写请求引用的接收缓冲区。 */
    if (ring_ready) io_uring_queue_exit(&ring);
    sync_rdma_close(rdma);
    if (file >= 0) close(file);
    if (tcp >= 0) close(tcp);
    if (listener >= 0) close(listener);
    return result;
}
