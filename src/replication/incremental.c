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
#include <unistd.h>

struct repl_session {
    struct repl_stream stream;
    int capturing;
    nty_coroutine *sender;
    int idle;
};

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
    session = s;                                                                                //保存当前会话到全局变量
    return s;
}

void kvs_repl_begin(struct repl_session *s)                                                     //network 模式从快照边界开始缓存
{
    if (!s) return;
    /* 此处到 fork 之间不能让出协程，缓存与快照因此具有相同边界。 */
    s->capturing = 1;
}

void kvs_repl_abort(struct repl_session *s)                                                     //清空会话
{
    if (!s) return;
    if (session == s) session = NULL;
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
    return nty_coroutine_create(&s->sender, network_forward, s);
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
        kvs_repl_probe(REPL_ABORT, NULL, 0, 0, 0);                          //通知转发器停止本次同步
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
