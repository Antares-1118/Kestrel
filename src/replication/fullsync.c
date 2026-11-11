#define _GNU_SOURCE
#include "fullsync.h"
#include "rdma_write.h"
#include "incremental.h"
#include "../config.h"
#include "nty_coroutine.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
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

#define SYNC_MAGIC 0x4b565331U
/* 文件接收完成与引擎加载完成使用不同消息，避免混淆计时边界。 */
#define SYNC_FILE_RECEIVED 0x4b564631U
#define SENDFILE_MODE 1U
#define RDMA_MODE 2U
#define SYNC_TIMEOUT 30000
/* 固定线协议布局：整数使用网络字节序，不传递指针或本机长度类型。 */
struct sync_request {
    uint32_t magic, mode, reserved;
    char engine[16], check[8];
};
struct sync_file {
    uint32_t magic, size_hi, size_lo, crc, incremental;
};
_Static_assert(sizeof(struct sync_request) == 36, "request wire layout");
_Static_assert(sizeof(struct sync_file) == 20, "file wire layout");

static int64_t milliseconds(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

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
}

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
}

int sync_io(int fd, void *buf, size_t len, int sending)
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

static int token(int fd, uint32_t value, int sending)
{
    uint32_t wire = htonl(value);
    if (sync_io(fd, &wire, sizeof(wire), sending)) return -1;
    return sending || ntohl(wire) == value ? 0 : -1;
}

int kvs_sync_config_check(void)
{
    struct sockaddr_in addr;
    if (!strcmp(g_config.role, "slave") && strcmp(g_config.PERSISTENCE_MODE, "RDB")) {
        fprintf(stderr, "fullsync: slaves currently require PERSISTENCE_MODE=RDB\n");
        return -1;
    }
    if ((strcmp(g_config.role, "master") && strcmp(g_config.role, "slave")) ||
        (strcmp(g_config.replication_mode, "network") && strcmp(g_config.replication_mode, "ebpf")) ||
        (strcmp(g_config.sync_transport, "sendfile") && strcmp(g_config.sync_transport, "rdma")) ||
        g_config.master_port < 1 || g_config.master_port > 65535 ||
        inet_pton(AF_INET, g_config.master_host, &addr.sin_addr) != 1) {
        fprintf(stderr, "fullsync: invalid role/transport/replication mode/IPv4 address/port\n");
        return -1;
    }
    return 0;
}

static int file_crc(int fd, uint32_t *crc)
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

static int send_file(int tcp, int file, uint64_t size)
{
    const uint64_t file_bytes = size;
    struct timespec started, finished;
    int timed = clock_gettime(CLOCK_MONOTONIC_RAW, &started) == 0;
    off_t offset = 0;
    int64_t deadline = milliseconds() + SYNC_TIMEOUT;
    while (size) {
        ssize_t n = sendfile(tcp, file, &offset, size > 1048576 ? 1048576 : (size_t)size);
        if (n > 0) { size -= n; deadline = milliseconds() + SYNC_TIMEOUT; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK) &&
            wait_socket(tcp, POLLOUT, deadline) == 0) continue;
        return -1;
    }
    /* sendfile 返回不代表远端已写完，必须等到文件接收确认后停止计时。 */
    if (token(tcp, SYNC_FILE_RECEIVED, 0)) return -1;
    if (timed && clock_gettime(CLOCK_MONOTONIC_RAW, &finished) == 0) {
        double seconds = (double)(finished.tv_sec - started.tv_sec) +
                         (finished.tv_nsec - started.tv_nsec) / 1e9;
        if (seconds > 0)
            fprintf(stderr, "fullsync: sendfile file transfer bytes=%" PRIu64
                    " elapsed=%.6f s throughput=%.3f MiB/s (%.3f Gbit/s)\n",
                    file_bytes, seconds, file_bytes / seconds / 1048576.0,
                    file_bytes / seconds * 8.0 / 1e9);
    }
    return 0;
}

static int receive_file(int tcp, int file, uint64_t size)
{
    char buf[65536];
    while (size) {
        size_t n = size < sizeof(buf) ? (size_t)size : sizeof(buf);
        if (sync_io(tcp, buf, n, 0)) return -1;
        size_t done = 0;
        while (done < n) {
            ssize_t rc = write(file, buf + done, n - done);
            if (rc < 0 && errno == EINTR) continue;
            if (rc <= 0) return -1;
            done += rc;
        }
        size -= n;
    }
    /* 仅确认接收及 write 完成，后续 fsync、校验和引擎加载不计入传输耗时。 */
    return token(tcp, SYNC_FILE_RECEIVED, 1);
}

struct transfer {
    int tcp, file, result;
    uint32_t mode;
    atomic_int done;
};

static void *master_transfer(void *arg)
{
    struct transfer *t = arg;
    struct stat st;
    uint32_t crc;
    struct sync_rdma *rdma = NULL;
    t->result = -1;
    if (fstat(t->file, &st) || st.st_size < 0 || file_crc(t->file, &crc)) goto out;
    if (t->mode == RDMA_MODE && !(rdma = sync_rdma_open(t->tcp))) goto out;
    uint64_t size = st.st_size;
    struct sync_file header = {htonl(SYNC_MAGIC), htonl(size >> 32), htonl(size), htonl(crc),
                               htonl(1)};
    if (sync_io(t->tcp, &header, sizeof(header), 1)) goto out;
    int rc = rdma ? sync_rdma_transfer(rdma, t->tcp, t->file, size, 1) :
                    send_file(t->tcp, t->file, size);
    if (rc || token(t->tcp, SYNC_MAGIC, 0)) goto out;
    /* 回应从节点，确认主节点已经收到加载成功消息。 */
    if (token(t->tcp, SYNC_MAGIC, 1)) goto out;
    t->result = 0;
out:
    sync_rdma_close(rdma);
    atomic_store(&t->done, 1);
    return NULL;
}

int kvs_sync_master(int fd)
{
    static int busy; /* 仅由网络调度线程访问，限制同时生成的同步快照数量。 */
    struct sync_request req;
    char path[] = "/tmp/kvs-fullsync-master-XXXXXX";
    int file = -1, status = 0, created = 0, success = 0;
    int handed_off = 0;
    struct repl_session *session = NULL;
    pid_t child = -1;
    if (strcmp(g_config.role, "master") || busy) return 0;
    busy = 1;
    if (token(fd, SYNC_MAGIC, 1) || sync_io(fd, &req, sizeof(req), 0)) goto out;
    uint32_t mode = ntohl(req.mode);
    if (ntohl(req.magic) != SYNC_MAGIC || req.reserved ||
        (mode != SENDFILE_MODE && mode != RDMA_MODE) ||
        memcmp(req.engine, g_config.ENGINE, sizeof(req.engine)) ||
        memcmp(req.check, g_config.CHECK_MODE, sizeof(req.check))) goto out;
    file = mkstemp(path);
    if (file < 0) goto out;
    created = 1;
    session = kvs_repl_prepare(fd);
    if (!session) goto out;
    /* 在引擎所属线程中先派生快照进程，再启动传输线程，避免并发遍历引擎。 */
    kvs_repl_begin(session);
    child = kvs_sync_snapshot(path);
    if (child < 0) goto out;
    for (;;) {
        pid_t rc = waitpid(child, &status, WNOHANG);
        if (rc == child) break;
        if (rc < 0 && errno != EINTR) goto out;
        kvs_sync_pause(10);
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status)) goto out;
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
    if (pthread_create(&worker, NULL, master_transfer, transfer)) {
        free(transfer);
        goto out;
    }
    while (!atomic_load(&transfer->done)) kvs_sync_pause(10);
    pthread_join(worker, NULL);
    success = transfer->result == 0;
    fprintf(stderr, "fullsync: fd=%d transport=%s %s\n", fd,
            mode == RDMA_MODE ? "rdma-write" : "sendfile",
            transfer->result ? "failed" : "loaded and acknowledged");
    free(transfer);
    if (success && session) {
        if (kvs_repl_ready(session) == 0) {
            session = NULL;
            handed_off = 1;
        } else success = 0;
    }
out:
    kvs_repl_abort(session);
    if (!success) fprintf(stderr, "fullsync: fd=%d sync did not complete\n", fd);
    if (file >= 0) close(file);
    if (created) unlink(path);
    busy = 0;
    return handed_off;
}

struct slave_transfer { int tcp, file, result, incremental; };

static void *slave_receive(void *arg)
{
    struct slave_transfer *t = arg;
    int use_rdma = !strcmp(g_config.sync_transport, "rdma");
    struct sync_rdma *rdma = NULL;
    t->result = -1;
    t->tcp = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (t->tcp < 0) goto out;
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons(g_config.master_port)};
    inet_pton(AF_INET, g_config.master_host, &addr.sin_addr);
    if (connect(t->tcp, (struct sockaddr *)&addr, sizeof(addr))) {
        if (errno != EINPROGRESS || wait_socket(t->tcp, POLLOUT, milliseconds() + SYNC_TIMEOUT)) goto out;
        int error = 0;
        socklen_t len = sizeof(error);
        if (getsockopt(t->tcp, SOL_SOCKET, SO_ERROR, &error, &len) || error) goto out;
    }
    /* 服务线程根据 TCP 本地地址选择 RDMA 设备，在发送身份消息前注册接收窗口。 */
    if (use_rdma && !(rdma = sync_rdma_open(t->tcp))) goto out;
    char identity[] = KVS_SYNC_ID;
    if (sync_io(t->tcp, identity, 8, 1) || token(t->tcp, SYNC_MAGIC, 0)) goto out;
    struct sync_request req = {.magic = htonl(SYNC_MAGIC),
                               .mode = htonl(use_rdma ? RDMA_MODE : SENDFILE_MODE)};
    memcpy(req.engine, g_config.ENGINE, sizeof(req.engine));
    memcpy(req.check, g_config.CHECK_MODE, sizeof(req.check));
    struct sync_file header;
    if (sync_io(t->tcp, &req, sizeof(req), 1) ||
        sync_io(t->tcp, &header, sizeof(header), 0) || ntohl(header.magic) != SYNC_MAGIC) goto out;
    if (ntohl(header.incremental) > 1) goto out;
    t->incremental = ntohl(header.incremental);
    uint64_t size = ((uint64_t)ntohl(header.size_hi) << 32) | ntohl(header.size_lo);
    if (size > INT64_MAX) goto out;
    int rc = use_rdma ? sync_rdma_transfer(rdma, t->tcp, t->file, size, 0) :
                        receive_file(t->tcp, t->file, size);
    uint32_t crc;
    if (rc || fsync(t->file) || file_crc(t->file, &crc) || crc != ntohl(header.crc)) goto out;
    t->result = 0;
out:
    sync_rdma_close(rdma);
    return NULL;
}

int kvs_sync_slave_start(void)
{
    if (strcmp(g_config.role, "slave")) return 0;
    char path[] = "/tmp/kvs-fullsync-slave-XXXXXX";
    struct slave_transfer t = {.tcp = -1, .file = mkstemp(path), .result = -1};
    if (t.file < 0) return -1;
    pthread_t worker;
    int result = -1;
    if (pthread_create(&worker, NULL, slave_receive, &t)) goto out;
    pthread_join(worker, NULL);
    if (t.result || kvs_sync_install(path)) goto out;
    if (token(t.tcp, SYNC_MAGIC, 1) || token(t.tcp, SYNC_MAGIC, 0)) goto out;
    if (t.incremental) {
        kvs_repl_slave_attach(t.tcp);
        t.tcp = -1;
    }
    result = 0;
out:
    if (t.tcp >= 0) close(t.tcp);
    close(t.file);
    unlink(path);
    fprintf(stderr, "fullsync: slave %s\n", result ? "failed (not serving clients)" : "loaded and acknowledged");
    return result;
}
