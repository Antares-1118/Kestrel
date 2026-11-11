#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <liburing.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

/* 仅标识测速协议，不包含版本协商。 */
#define BENCH_MAGIC 0x5346424eU
/* 内存接收确认与文件写入结果分别发送。 */
#define SYNC_MEMORY_RECEIVED 0x4b564433U
#define SYNC_TIMEOUT 30000
#define RECEIVE_BYTES (1024U * 1024U)
#define BATCH_WR 8U

static int64_t milliseconds(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

/* 独立测速进程只等待套接字事件，不依赖主程序协程调度。 */
static int wait_socket(int fd, short events, int64_t deadline)
{
    int64_t left = deadline - milliseconds();
    if (left <= 0) { errno = ETIMEDOUT; return -1; }
    struct pollfd p = {.fd = fd, .events = events};
    int rc = poll(&p, 1, left > INT_MAX ? INT_MAX : (int)left);
    if (rc < 0 && errno == EINTR) return 0;
    if (!rc) { errno = ETIMEDOUT; return -1; }
    if (rc < 0) return -1;
    if (p.revents & (POLLERR | POLLNVAL)) { errno = EIO; return -1; }
    return 0;
}

static int sync_io(int fd, void *buf, size_t len, int sending)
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

/* 使用单调时钟累计阶段耗时，保留系统调用的错误码。 */
static uint64_t now_ns(void)
{
    struct timespec t;
    int saved = errno;
    int rc = clock_gettime(CLOCK_MONOTONIC_RAW, &t);
    errno = saved;
    return rc ? 0 : (uint64_t)t.tv_sec * 1000000000ULL + t.tv_nsec;
}

static uint64_t elapsed_ns(uint64_t start)
{
    uint64_t end = now_ns();
    return start && end >= start ? end - start : 0;
}

/* 以下收发及测速流程迁自主程序的 fullsync.c。 */
static int send_file(int tcp, int file, uint64_t size)
{
    const uint64_t file_bytes = size;
    struct timespec started, finished;
    int timed = clock_gettime(CLOCK_MONOTONIC_RAW, &started) == 0;
    off_t offset = 0;
    int64_t deadline = milliseconds() + SYNC_TIMEOUT;
    uint64_t calls = 0, sent = 0, writable_ns = 0;
    while (size) {
        ++calls;
        ssize_t n = sendfile(tcp, file, &offset, size > 1048576 ? 1048576 : (size_t)size);
        if (n > 0) { sent += n; size -= n; deadline = milliseconds() + SYNC_TIMEOUT; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            uint64_t start = now_ns();
            int rc = wait_socket(tcp, POLLOUT, deadline);
            writable_ns += elapsed_ns(start);
            if (!rc) continue;
        }
        return -1;
    }
    /* sendfile 返回不代表远端已收齐，必须等到数据接收确认后停止计时。 */
    uint64_t ack_started = now_ns();
    uint32_t ack;
    if (sync_io(tcp, &ack, sizeof(ack), 0)) return -1;
    ack = ntohl(ack);
    if (ack != SYNC_MEMORY_RECEIVED) {
        errno = EPROTO;
        return -1;
    }
    uint64_t ack_ns = elapsed_ns(ack_started);
    if (timed && clock_gettime(CLOCK_MONOTONIC_RAW, &finished) == 0) {
        double seconds = (double)(finished.tv_sec - started.tv_sec) +
                         (finished.tv_nsec - started.tv_nsec) / 1e9;
        if (seconds > 0)
            fprintf(stderr, "sendfile: memory receive (file write excluded) bytes=%" PRIu64
                    " elapsed=%.6f s throughput=%.3f MiB/s (%.3f Gbit/s)\n",
                    file_bytes, seconds, file_bytes / seconds / 1048576.0,
                    file_bytes / seconds * 8.0 / 1e9);
    }
    fprintf(stderr, "sendfile-client: stats sendfile_calls=%" PRIu64
            " sent_bytes=%" PRIu64 " writable_wait=%.6f s ack_wait=%.6f s\n",
            calls, sent, writable_ns / 1e9, ack_ns / 1e9);
    /* 写文件另行确认，不计入网络吞吐，但写失败不能报告整体成功。 */
    uint32_t status;
    if (sync_io(tcp, &status, sizeof(status), 0)) return -1;
    if (ntohl(status) != 1) { errno = EIO; return -1; }
    return 0;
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
            lengths[i] = size - position < RECEIVE_BYTES ? (unsigned)(size - position) : RECEIVE_BYTES;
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

static int receive_data(int tcp, int file, uint64_t size, char *buf, struct io_uring *ring)
{
    const uint64_t file_bytes = size;
    uint64_t started = now_ns();
    uint64_t calls = 0, readable_ns = 0;
    while (size) {
        size_t capacity = size < RECEIVE_BYTES ? (size_t)size : RECEIVE_BYTES;
        int64_t deadline = milliseconds() + SYNC_TIMEOUT;
        ssize_t received;
        /* 按实际接收字节数推进，不等待缓冲区填满；无数据时等待可读事件。 */
        for (;;) {
            ++calls;
            received = recv(tcp, buf + (file_bytes - size), capacity, MSG_DONTWAIT);
            if (received > 0) break;
            if (!received) { errno = ECONNRESET; return -1; }
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                uint64_t start = now_ns();
                int rc = wait_socket(tcp, POLLIN, deadline);
                readable_ns += elapsed_ns(start);
                if (!rc) continue;
            }
            return -1;
        }
        size -= (uint64_t)received;
    }
    /* 先确认内存接收完成，再写临时文件，避免将写文件耗时计入网络测速。 */
    if (token(tcp, SYNC_MEMORY_RECEIVED, 1)) return -1;
    uint64_t receive_ns = elapsed_ns(started);
    uint64_t write_started = now_ns();
    int result = write_memory_file(ring, file, (unsigned char *)buf, file_bytes);
    int saved = errno;
    uint64_t write_ns = elapsed_ns(write_started);
    uint32_t status = htonl(result ? 0 : 1);
    if (sync_io(tcp, &status, sizeof(status), 1)) return -1;
    if (result) { errno = saved; return -1; }
    fprintf(stderr, "sendfile-server: stats recv_calls=%" PRIu64
            " readable_wait=%.6f s mode=full-memory\n",
            calls, readable_ns / 1e9);
    fprintf(stderr, "sendfile-server: memory_receive=%.6f s file_write=%.6f s"
            " write_throughput=%.3f MiB/s receive_and_write=%.6f s (no fsync)\n",
            receive_ns / 1e9, write_ns / 1e9,
            write_ns ? file_bytes / 1048576.0 / (write_ns / 1e9) : 0.0,
            (receive_ns + write_ns) / 1e9);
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
    /* sendfile 没有 MSG_NOSIGNAL 参数，断开时交由返回值处理错误。 */
    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR) { perror("signal"); return 1; }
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
    char *buffer = NULL;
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
        int flags = fcntl(tcp, F_GETFL);
        if (flags < 0 || fcntl(tcp, F_SETFL, flags | O_NONBLOCK)) goto out;
        header[0] = htonl(BENCH_MAGIC);
        header[1] = htonl(size >> 32);
        header[2] = htonl(size);
        if (sync_io(tcp, header, sizeof(header), 1)) goto out;
        /* 接收端准备好完整内存和文件后才开始传输计时。 */
        if (token(tcp, BENCH_MAGIC, 0)) goto out;
    } else {
        listener = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        int reuse = 1;
        if (listener < 0 || setsockopt(listener, SOL_SOCKET, SO_REUSEADDR,
                                     &reuse, sizeof(reuse)) ||
            bind(listener, (struct sockaddr *)&addr, sizeof(addr)) || listen(listener, 1)) goto out;
        fprintf(stderr, "sendfile-server: 监听 %s:%ld，等待一次传输\n", argv[2], port);
        tcp = accept4(listener, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (tcp < 0 || sync_io(tcp, header, sizeof(header), 0)) goto out;
        size = ((uint64_t)ntohl(header[1]) << 32) | ntohl(header[2]);
        if (ntohl(header[0]) != BENCH_MAGIC || !size || size > INT64_MAX) {
            errno = EINVAL; goto out;
        }
        if (size > SIZE_MAX) { errno = EOVERFLOW; goto out; }
        buffer = malloc((size_t)size);
        if (!buffer) goto out;
        char path[] = "/tmp/kvs-sendfile-bench-XXXXXX";
        file = mkstemp(path);
        if (file < 0 || unlink(path)) goto out;
        int rc = io_uring_queue_init(BATCH_WR, &ring, 0);
        if (rc < 0) { errno = -rc; goto out; }
        ring_ready = 1;
        fprintf(stderr, "sendfile-server: 完整内存接收，结束后通过 io_uring 写临时文件\n");
        if (token(tcp, BENCH_MAGIC, 1)) goto out;
    }
    fprintf(stderr, "sendfile-%s: 文件大小=%" PRIu64 " 字节\n", argv[1], size);
    int rc = sending ? send_file(tcp, file, size) : receive_data(tcp, file, size, buffer, &ring);
    if (rc) goto out;
    fprintf(stderr, "sendfile-%s: 传输完成\n", argv[1]);
    result = 0;
out:
    if (result) fprintf(stderr, "sendfile-%s: 失败（%s），请同时检查两端日志\n",
                        argv[1], strerror(errno));
    /* 先关闭队列，再释放写请求引用的文件和内存。 */
    if (ring_ready) io_uring_queue_exit(&ring);
    if (file >= 0) close(file);
    if (tcp >= 0) close(tcp);
    if (listener >= 0) close(listener);
    free(buffer);
    return result;
}
