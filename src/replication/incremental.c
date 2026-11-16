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
    struct repl_stream stream;
    int ipc, capturing;
    nty_coroutine *sender;
    int idle;
};//表示主节点维护的一次从节点同步会话 stream:增量发送状态，包括连接 fd、命令队列、发送进度和失败标记 ipc：连接 eBPF 转发器的 Unix Socket fd，-1 表示没有控制连接 
//capturing：是否已开始记录增量命令 sender：普通网络转发模式的发送协程指针；eBPF 模式由转发器发送 idle：发送协程是否因无待发命令而挂起，用于新命令到来时唤醒它

static struct repl_session *session;
static int master_fd = -1;

/* 独立进程在此挂载 uprobe；禁止内联和优化删除，参数在探针触发时有效。 */
__attribute__((noinline, noipa, used, externally_visible))
void kvs_repl_probe(uint64_t kind, const void *data, unsigned len,              //kind：事件类型，REPL_BEGIN 表示开始缓存(主节点开始全量同步时)，REPL_DATA 表示命令数据(主节点捕获命令时)
                    unsigned offset, unsigned total)
{
    __asm__ volatile("" : : "r"(kind), "r"(data), "r"(len),
                     "r"(offset), "r"(total) : "memory");
}

static int ipc_connect(void)                                                     //用于主节点进程连接转发器进程, 转发器地址为REPL_SOCKET_PATH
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
static int ipc_request(int fd, unsigned op, int tcp)                                        //主进程向转发器发送ipc消息
{
    struct repl_ipc request = {
        REPL_IPC_MAGIC, 
        op
    }, reply;

    struct iovec iov = {
        .iov_base = &request, 
        .iov_len = sizeof(request)
    };

    union { 
        struct cmsghdr align; 
        char data[CMSG_SPACE(sizeof(int))]; 
    } control;

    memset(&control, 0, sizeof(control));

    struct msghdr msg = {
        .msg_iov = &iov, 
        .msg_iovlen = 1
    };

    if (tcp >= 0) {                                                                          //构造ipc消息并传入tcp fd
        msg.msg_control = control.data;
        msg.msg_controllen = sizeof(control.data);
        struct cmsghdr *c = CMSG_FIRSTHDR(&msg);
        c->cmsg_level = SOL_SOCKET; c->cmsg_type = SCM_RIGHTS;
        c->cmsg_len = CMSG_LEN(sizeof(int));
        memcpy(CMSG_DATA(c), &tcp, sizeof(tcp));
    }

    int64_t deadline = repl_now() + 30000;
    for (;;) {
        ssize_t n = syscall(SYS_sendmsg, fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT);            //发送ipc消息
        if (n == sizeof(request)) break;
        if (n < 0 && errno == EINTR) continue;
        if (n >= 0 || (errno != EAGAIN && errno != EWOULDBLOCK) || repl_now() >= deadline)
            return -1;
        if (nty_coroutine_get_sched()) kvs_sync_pause(2);
        else { struct pollfd p = {fd, POLLOUT, 0}; (void)poll(&p, 1, 10); }
    }
    if (sync_io(fd, &reply, sizeof(reply), 0) || reply.magic != REPL_IPC_MAGIC ||           //接收转发器的确认回复,成功返回0 
        reply.op != op) return -1;
    return 0;
}

void kvs_repl_cleanup(void)
{
    if (master_fd >= 0) close(master_fd);
    master_fd = -1;
}

struct repl_session *kvs_repl_prepare(int fd)                                                   //为从节点创建同步会话
{
    if (session) {
        fprintf(stderr, "replication: only one slave session is supported\n");
        return NULL;
    }
    struct repl_session *s = calloc(1, sizeof(*s));
    if (!s) return NULL;
    repl_stream_init(&s->stream, fd);                                                           //初始化会话的增量发送状态 s->stream: 清空原有状态, 并把从节点连接 fd 保存到 s->stream.fd，供后续发送增量命令使用
    s->ipc = -1;
    if (!strcmp(g_config.replication_mode, "ebpf")) {                                           //ebpf转发模式下,进行一次ipc通信,返回fd
        s->ipc = ipc_connect();
        /* 连接后只等待转发器的初始化确认，不再发送注册请求或 TCP 副本。 */
        struct repl_ipc reply;                                                                  //转发器与主进程连接后, 转发器完成初始化并发送 REPL_ACCEPTED
        if (s->ipc < 0 || sync_io(s->ipc, &reply, sizeof(reply), 0) ||                          
            reply.magic != REPL_IPC_MAGIC || reply.op != REPL_ACCEPTED) {
            fprintf(stderr, "replication: eBPF forwarder initialization failed; rejecting slave sync\n");
            if (s->ipc >= 0) close(s->ipc);
            free(s);
            return NULL;
        }
    }
    session = s;                                                                                //保存当前会话到全局变量
    return s;
}

void kvs_repl_begin(struct repl_session *s)                                                     //ebpf捕获主节点的这里的函数,将消息通过ring_buf让转发器用户态进程进入缓存模式
{
    if (!s) return;
    /* 此处到 fork 之间不能让出协程，缓存与快照因此具有相同边界。 */
    s->capturing = 1;
    if (s->ipc >= 0) kvs_repl_probe(REPL_BEGIN, NULL, 0, 0, 0);
}

void kvs_repl_abort(struct repl_session *s)                                                     //清空会话
{
    if (!s) return;
    if (session == s) session = NULL;
    if (s->ipc >= 0) close(s->ipc);
    repl_stream_clear(&s->stream);
    free(s);
}

/* 只将空闲发送协程加入就绪队列，连续入队的命令共用一次唤醒。 */
static void wake_sender(struct repl_session *s)                                                 //用于新命令入队后，唤醒因无数据可发而挂起的发送协程
{
    if (!s->idle) return;
    s->idle = 0;
    TAILQ_INSERT_TAIL(&s->sender->sched->ready, s->sender, ready_next);
}

static int wait_stream(struct repl_session *s)                                                  //在连接暂时无法继续收发时，挂起发送协程，等待 socket 就绪
{
    nty_coroutine *co = s->sender;
    struct epoll_event ev = {
        .events = EPOLLIN, 
        .data.fd = s->stream.fd
    };
    if (s->stream.body_sent < s->stream.length) ev.events |= EPOLLOUT;
    if (epoll_ctl(co->sched->poller_fd, EPOLL_CTL_ADD, s->stream.fd, &ev)) return -1;
    /* 超时为零只登记事件等待，不添加休眠定时器。 */
    nty_schedule_sched_wait(co, s->stream.fd,
                           POLLIN | ((ev.events & EPOLLOUT) ? POLLOUT : 0), 0);
    nty_coroutine_yield(co);
    epoll_ctl(co->sched->poller_fd, EPOLL_CTL_DEL, s->stream.fd, NULL);
    nty_schedule_desched_wait(s->stream.fd);
    return 0;
}

static void network_forward(void *arg)                                                              //network转发函数
{
    struct repl_session *s = arg;
    while (!s->stream.failed) {
        if (!s->stream.active && !s->stream.head) {                                                 //无命令待发送/正在发送时, 标记为空闲, 让出协程
            /* 空队列不发心跳、不检查连接，由下一次入队恢复执行。 */
            s->idle = 1;
            nty_coroutine_yield(s->sender);
            continue;
        }
        int rc = 0;
        for (int i = 0; i < 64; ++i) {                                                              //调用 repl_stream_step()，推进一次增量收发流程：取出待发命令、继续发送数据，或接收从节点确认
            rc = repl_stream_step(&s->stream);
            if (rc <= 0 || (!s->stream.active && !s->stream.head)) break;
        }
        if (rc < 0) break;
        if (!s->stream.active && !s->stream.head) continue;
        if (!rc) {
            if (wait_stream(s)) break;
        } else {
            /* 持续有数据时让其他就绪协程运行，不设置定时器。 */
            nty_coroutine_sleep(0);
        }
    }
    fprintf(stderr, "replication: slave fd=%d disconnected; full resync required\n", s->stream.fd);
    close(s->stream.fd);
    kvs_repl_abort(s);
}

int kvs_repl_active(void)//检查同步会话状态
{
    return session && session->capturing && !session->stream.failed;
}

int kvs_repl_ready(struct repl_session *s)//主节点调用, 在从节点加载完快照后发来SYNC_FIN消息时, 启动增量发送
{
    if (!s || s->stream.failed) return -1;
    if (s->ipc >= 0) {
        if (ipc_request(s->ipc, REPL_READY, s->stream.fd)) return -1;
        /* 已禁用日志：
fprintf(stderr, "replication: fd=%d handed to eBPF forwarder\n", s->stream.fd)
*/ (void)0;
        close(s->stream.fd);
        s->stream.fd = -1;
    } else {
        if (nty_coroutine_create(&s->sender, network_forward, s)) return -1;
        /* 已禁用日志：
fprintf(stderr, "replication: fd=%d network forwarding started\n", s->stream.fd)
*/ (void)0;
    }
    return 0;
}

void kvs_repl_invalidate(void)//用于宣告当前增量同步失效，要求重新全量同步
{
    struct repl_session *s = session;
    if (s) {
        s->stream.failed = 1;
        wake_sender(s);                                                             //唤醒发送协程；若存在发送协程，关闭连接的收发方向，使其退出
        if (s->sender) shutdown(s->stream.fd, SHUT_RDWR);
    }
    if (!strcmp(g_config.replication_mode, "ebpf"))
        kvs_repl_probe(REPL_DATA, NULL, 0, 0, UINT32_MAX);                          //eBPF 模式下，发送一个特殊的无效数据事件, 让转发器也将同步判为失败
}

void kvs_repl_publish(const void *data, size_t len)
{
    if (!strcmp(g_config.replication_mode, "ebpf")) {
        for (size_t offset = 0; offset < len; offset += REPL_CHUNK) {
            unsigned n = len - offset < REPL_CHUNK ? len - offset : REPL_CHUNK;
            kvs_repl_probe(REPL_DATA, (const char *)data + offset, n, offset, len); 
            //(const char *)data + offset：当前分片的起始地址，按字节偏移  
            // n：当前分片的字节数 
            // offset：当前分片在完整命令中的起始偏移 
            // len：完整命令的总字节数，用于转发器组装完整命令 
        }
        return;
    }
    struct repl_session *s = session;
    if (s) {
        if (s->capturing && !s->stream.failed && repl_enqueue(&s->stream, data, len)) {
            /* 使全量传输中的线程也能感知失败，不能继续确认一个缺失增量的快照。 */
            shutdown(s->stream.fd, SHUT_RDWR);
        }
        wake_sender(s);//唤醒发送协程
    }
}

void kvs_repl_slave_attach(int fd) { master_fd = fd; }           //把主节点连接的 fd 保存到全局变量 master_fd，供从节点后续接收增量命令使用

int kvs_repl_take_master_fd(void)                                //取出保存的主节点连接 fd，并将 master_fd 设为 -1，表示连接已被取走 , 用于后续取出连接 fd 后，将它交给新建的 server_reader 协程，并设置 from_master = 1，开始接收主节点的增量命令
{
    int fd = master_fd;
    master_fd = -1;
    return fd;
}
