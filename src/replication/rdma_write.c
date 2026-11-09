#include "rdma_write.h"
#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <infiniband/verbs.h>
#define WINDOW (1024U * 1024U)
struct sync_rdma {
    struct ibv_context *ctx;
    struct ibv_pd *pd;
    struct ibv_cq *cq;
    struct ibv_qp *qp;
    struct ibv_mr *mr;
    unsigned char *buf;
    struct ibv_port_attr port;
    union ibv_gid gid;
    uint8_t port_num, gid_index;
};

void sync_rdma_close(struct sync_rdma *r)
{
    if (!r) return;
    if (r->qp) ibv_destroy_qp(r->qp);
    if (r->mr) ibv_dereg_mr(r->mr);
    if (r->cq) ibv_destroy_cq(r->cq);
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

struct sync_rdma *sync_rdma_open(int tcp)
{
    struct sync_rdma *r = calloc(1, sizeof(*r));
    if (!r || select_device(r, tcp)) goto fail;
    r->pd = ibv_alloc_pd(r->ctx);
    r->cq = ibv_create_cq(r->ctx, 8, NULL, NULL, 0);
    if (!r->pd || !r->cq || posix_memalign((void **)&r->buf, 4096, WINDOW)) goto fail;
    r->mr = ibv_reg_mr(r->pd, r->buf, WINDOW,
                       IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    if (!r->mr) goto fail;
    struct ibv_qp_init_attr init = {
        .send_cq = r->cq, .recv_cq = r->cq, .qp_type = IBV_QPT_RC,
        .cap = {.max_send_wr = 4, .max_recv_wr = 4,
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
    sync_rdma_close(r);
    fprintf(stderr, "fullsync: RDMA device/port/GID initialization failed\n");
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

static int write_window(struct sync_rdma *r, uint32_t peer[10], size_t n)
{
    struct ibv_sge sg = {.addr = (uintptr_t)r->buf, .length = n, .lkey = r->mr->lkey};
    struct ibv_send_wr wr = {.wr_id = 1, .sg_list = &sg, .num_sge = 1,
        .opcode = IBV_WR_RDMA_WRITE, .send_flags = IBV_SEND_SIGNALED}, *bad;
    wr.wr.rdma.remote_addr = ((uint64_t)ntohl(peer[2]) << 32) | ntohl(peer[3]);
    wr.wr.rdma.rkey = ntohl(peer[1]);
    if (ibv_post_send(r->qp, &wr, &bad)) return -1;
    struct timespec start, now, pause = {.tv_nsec = 1000000};
    clock_gettime(CLOCK_MONOTONIC, &start);
    for (;;) {
        struct ibv_wc wc;
        int rc = ibv_poll_cq(r->cq, 1, &wc);
        if (rc < 0) return -1;
        if (rc) return wc.status == IBV_WC_SUCCESS && wc.wr_id == 1 ? 0 : -1;
        clock_gettime(CLOCK_MONOTONIC, &now);
        if (now.tv_sec - start.tv_sec >= 30) return -1;
        nanosleep(&pause, NULL);
    }
}

int sync_rdma_transfer(struct sync_rdma *r, int tcp, int file, uint64_t size, int sending)
{
    uint32_t peer[10];
    if (connect_qp(r, tcp, peer)) return -1;
    /* 仅主节点计时，包含文件读写和逐块确认，不包含建连与加载。 */
    const uint64_t file_bytes = size;
    struct timespec started, finished;
    int timed = sending && clock_gettime(CLOCK_MONOTONIC_RAW, &started) == 0;
    while (size) {
        size_t n = size < WINDOW ? (size_t)size : WINDOW;
        uint32_t notice = htonl(n), ack;
        if (sending) {
            size_t done = 0;
            while (done < n) {
                ssize_t rc = read(file, r->buf + done, n - done);
                if (rc < 0 && errno == EINTR) continue;
                if (rc <= 0) return -1;
                done += rc;
            }
            if (write_window(r, peer, n) || sync_io(tcp, &notice, 4, 1) ||
                sync_io(tcp, &ack, 4, 0) || ack != notice) return -1;
        } else {
            if (sync_io(tcp, &ack, 4, 0) || ack != notice) return -1;
            size_t done = 0;
            while (done < n) {
                ssize_t rc = write(file, r->buf + done, n - done);
                if (rc < 0 && errno == EINTR) continue;
                if (rc <= 0) return -1;
                done += rc;
            }
            /* 接收窗口写入文件后才确认，发送端收到确认后才能覆盖该窗口。 */
            if (sync_io(tcp, &notice, 4, 1)) return -1;
        }
        size -= n;
    }
    /* 只有全部传输成功才输出速率，避免把计划大小当作已传输字节数。 */
    if (timed && clock_gettime(CLOCK_MONOTONIC_RAW, &finished) == 0) {
        double seconds = (double)(finished.tv_sec - started.tv_sec) +
                         (finished.tv_nsec - started.tv_nsec) / 1e9;
        if (seconds > 0)
            fprintf(stderr, "fullsync: RDMA file transfer bytes=%" PRIu64
                    " elapsed=%.6f s throughput=%.3f MiB/s (%.3f Gbit/s)\n",
                    file_bytes, seconds, file_bytes / seconds / 1048576.0,
                    file_bytes / seconds * 8.0 / 1e9);
    }
    return 0;
}
