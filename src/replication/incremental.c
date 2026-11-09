#define _GNU_SOURCE
#include "incremental.h"
#include "probe.h"
#include "stream.h"
#include "rdma_write.h"
#include "../config.h"
#include "nty_coroutine.h"
#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <unistd.h>

struct repl_session {
    struct repl_session *next;
    struct repl_stream stream;
    int ipc, capturing;
    uint64_t cookie;
};

static struct repl_session *sessions;
static int guard_fd = -1, upstream = -1;

/* 独立进程在此挂载 uprobe；禁止内联和优化删除，参数在探针触发时有效。 */
__attribute__((noinline, noipa, used, externally_visible))
void kvs_repl_probe(uint64_t cookie, const void *data, unsigned len,
                    unsigned offset, unsigned total)
{
    __asm__ volatile("" : : "r"(cookie), "r"(data), "r"(len),
                     "r"(offset), "r"(total) : "memory");
}

static int ipc_connect(void)
{
    int fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;
    struct sockaddr_un addr = {.sun_family = AF_UNIX};
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", REPL_SOCKET_PATH);
    if (syscall(SYS_connect, fd, &addr, sizeof(addr))) {
        close(fd);
        return -1;
    }
    return fd;
}

/* 通过本机套接字传递同步连接，转发进程取得自己的描述符引用。 */
static int ipc_request(int fd, unsigned op, uint64_t *cookie, int tcp)
{
    struct repl_ipc request = {REPL_IPC_MAGIC, op, *cookie}, reply;
    struct iovec iov = {.iov_base = &request, .iov_len = sizeof(request)};
    union { struct cmsghdr align; char data[CMSG_SPACE(sizeof(int))]; } control;
    memset(&control, 0, sizeof(control));
    struct msghdr msg = {.msg_iov = &iov, .msg_iovlen = 1};
    if (tcp >= 0) {
        msg.msg_control = control.data;
        msg.msg_controllen = sizeof(control.data);
        struct cmsghdr *c = CMSG_FIRSTHDR(&msg);
        c->cmsg_level = SOL_SOCKET; c->cmsg_type = SCM_RIGHTS;
        c->cmsg_len = CMSG_LEN(sizeof(int));
        memcpy(CMSG_DATA(c), &tcp, sizeof(tcp));
    }
    int64_t deadline = repl_now() + 30000;
    for (;;) {
        ssize_t n = syscall(SYS_sendmsg, fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n == sizeof(request)) break;
        if (n < 0 && errno == EINTR) continue;
        if (n >= 0 || (errno != EAGAIN && errno != EWOULDBLOCK) || repl_now() >= deadline)
            return -1;
        if (nty_coroutine_get_sched()) kvs_sync_pause(2);
        else { struct pollfd p = {fd, POLLOUT, 0}; (void)poll(&p, 1, 10); }
    }
    if (sync_io(fd, &reply, sizeof(reply), 0) || reply.magic != REPL_IPC_MAGIC ||
        reply.op != op) return -1;
    *cookie = reply.cookie;
    return 0;
}

int kvs_repl_init(void)
{
    if (strcmp(g_config.role, "master") || strcmp(g_config.replication_mode, "ebpf")) return 0;
    guard_fd = ipc_connect();
    uint64_t pid = getpid();
    if (guard_fd < 0 || ipc_request(guard_fd, REPL_HELLO, &pid, -1)) {
        fprintf(stderr, "replication: start kvs_forwarder before the eBPF master\n");
        kvs_repl_cleanup();
        return -1;
    }
    return 0;
}

void kvs_repl_cleanup(void)
{
    if (guard_fd >= 0) close(guard_fd);
    guard_fd = -1;
    if (upstream >= 0) close(upstream);
    upstream = -1;
}

struct repl_session *kvs_repl_prepare(int fd)
{
    int count = 0;
    for (struct repl_session *s = sessions; s; s = s->next) ++count;
    if (count >= REPL_MAX_SLAVES) return NULL;
    struct repl_session *s = calloc(1, sizeof(*s));
    if (!s) return NULL;
    repl_stream_init(&s->stream, fd);
    s->ipc = -1;
    if (!strcmp(g_config.replication_mode, "ebpf")) {
        s->ipc = ipc_connect();
        if (s->ipc < 0 || ipc_request(s->ipc, REPL_REGISTER, &s->cookie, -1) || !s->cookie) {
            if (s->ipc >= 0) close(s->ipc);
            free(s);
            return NULL;
        }
    }
    s->next = sessions;
    sessions = s;
    return s;
}

void kvs_repl_begin(struct repl_session *s)
{
    if (!s) return;
    /* 此处到 fork 之间不能让出协程，缓存与快照因此具有相同边界。 */
    s->capturing = 1;
    if (s->ipc >= 0) kvs_repl_probe(s->cookie, NULL, 0, 0, 0);
}

void kvs_repl_abort(struct repl_session *s)
{
    if (!s) return;
    struct repl_session **p = &sessions;
    while (*p && *p != s) p = &(*p)->next;
    if (*p) *p = s->next;
    if (s->ipc >= 0) close(s->ipc);
    repl_stream_clear(&s->stream);
    free(s);
}

static void network_forward(void *arg)
{
    struct repl_session *s = arg;
    for (;;) {
        int rc = 0;
        for (int i = 0; i < 64; ++i) {
            rc = repl_stream_step(&s->stream);
            if (rc <= 0) break;
        }
        if (rc < 0) break;
        kvs_sync_pause(1);
    }
    fprintf(stderr, "replication: slave fd=%d disconnected; full resync required\n", s->stream.fd);
    close(s->stream.fd);
    kvs_repl_abort(s);
}

static void watch_forwarder(void *arg)
{
    struct repl_session *s = arg;
    /* 保留控制连接跟踪已移交的从节点，断开后主节点停止为它触发探针。 */
    while (!s->stream.failed) {
        char byte;
        ssize_t n = syscall(SYS_recvfrom, s->ipc, &byte, 1,
                            MSG_PEEK | MSG_DONTWAIT, NULL, NULL);
        if (n >= 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) break;
        kvs_sync_pause(2);
    }
    kvs_repl_abort(s);
}

int kvs_repl_active(void)
{
    for (struct repl_session *s = sessions; s; s = s->next)
        if (s->capturing && !s->stream.failed) return 1;
    return 0;
}

int kvs_repl_ready(struct repl_session *s)
{
    if (!s || s->stream.failed) return -1;
    if (s->ipc >= 0) {
        if (ipc_request(s->ipc, REPL_READY, &s->cookie, s->stream.fd)) return -1;
        nty_coroutine *co;
        if (nty_coroutine_create(&co, watch_forwarder, s)) return -1;
        fprintf(stderr, "replication: fd=%d handed to eBPF forwarder\n", s->stream.fd);
        close(s->stream.fd);
        s->stream.fd = -1;
    } else {
        nty_coroutine *co;
        if (nty_coroutine_create(&co, network_forward, s)) return -1;
        fprintf(stderr, "replication: fd=%d network forwarding started\n", s->stream.fd);
    }
    return 0;
}

void kvs_repl_invalidate(void)
{
    for (struct repl_session *s = sessions; s; s = s->next) s->stream.failed = 1;
    if (!strcmp(g_config.replication_mode, "ebpf"))
        kvs_repl_probe(0, NULL, 0, 0, UINT32_MAX);
}

void kvs_repl_publish(const void *data, size_t len)
{
    if (!strcmp(g_config.replication_mode, "ebpf")) {
        for (size_t offset = 0; offset < len; offset += REPL_CHUNK) {
            unsigned n = len - offset < REPL_CHUNK ? len - offset : REPL_CHUNK;
            kvs_repl_probe(0, (const char *)data + offset, n, offset, len);
        }
        return;
    }
    for (struct repl_session *s = sessions; s; s = s->next) {
        if (s->capturing && !s->stream.failed && repl_enqueue(&s->stream, data, len)) {
            /* 使全量传输中的线程也能感知失败，不能继续确认一个缺失增量的快照。 */
            shutdown(s->stream.fd, SHUT_RDWR);
        }
    }
}

void kvs_repl_slave_attach(int fd) { upstream = fd; }

int kvs_repl_take_upstream(void)
{
    int fd = upstream;
    upstream = -1;
    return fd;
}
