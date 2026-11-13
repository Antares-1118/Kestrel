#define _GNU_SOURCE
#include "probe.h"
#include "stream.h"
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <errno.h>
#include <fcntl.h>
#include <gelf.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

struct client {
    int ipc, capturing, ready;  //ipc: Unix Socket 控制连接的文件描述符
    struct repl_stream stream;
};//保存一个本机控制连接机器同步状态的结构体

static struct client slave;      //唯一从节点的同步连接状态
static struct ring_buffer *ring; //用户态读取 BPF 环形缓冲区的管理对象
static int lost_map;             //BPF 丢事件计数 Map 的文件描述符
static pid_t target_pid;         //命令行指定的主节点 PID
static uid_t allowed_uid;        //允许连接本机 IPC 的用户 UID
static uint64_t seen_lost; //上次读取的丢事件总数，用于判断是否出现新增丢失
static char *assembly;     //拼接完整命令的缓冲区指针
static size_t assembled, total; //当前已拼接的字节数;当前完整命令的总字节数
static volatile sig_atomic_t stopping; //信号处理函数设置的退出标志
static int capture_only;               //是否启用仅测探针入口、不捕获数据的模式
static struct stat executable_stat; //目标可执行文件的信息，用于校验文件是否匹配

static void stop(int sig) { (void)sig; stopping = 1; } //这是退出信号的处理函数: 收到信号后把 stopping 设为 1, 通知主循环退出, 并处理退出事物

static void invalidate(void) //转发器发现丢失计数增加后被调用, 标记同步流为失败, 随后主节点关闭连接
{
    fprintf(stderr, "forwarder: capture/queue failure; full resync required\n");
    if (slave.ipc >= 0 || slave.ready)
        slave.stream.failed = 1;
    free(assembly); assembly = NULL; assembled = total = 0;
}

static void close_client(struct client *c)
{
    if (c->ipc >= 0) close(c->ipc); //释放转发器描述符,
    if (c->stream.fd >= 0) close(c->stream.fd);       //关闭关阀器持有的从节点tcp链接描述符
    repl_stream_clear(&c->stream); //释放发送队列
    memset(c, 0, sizeof(*c));      //清空从节点连接控制结构体
    c->ipc = c->stream.fd = -1;
} //关闭客户端链接:

//把 BPF 事件转换成可发送的完整命令
static int on_event(void *ctx, void *data, size_t size)
{
    (void)ctx;
    const struct repl_event *e = data;                              //定义bpf事件
    if (size != sizeof(*e)) { invalidate(); return 0; }             //校验大小,校验事件大小失败时,调用invalidate标记当前同步失败
    if (e->kind == REPL_BEGIN) {                                    //判断是否为同步开始
        if (e->len || e->total || e->offset || assembly) { invalidate(); return 0; } //合法性判断: 判断开始标记的bpf事件是否携带数据, 如果携带, 不合法
        if (slave.ipc >= 0) {
                if (slave.capturing)
                slave.stream.failed = 1;
            slave.capturing = 1;
            }
        return 0;                                                   //处理完成后直接返回
    }
    if (e->kind != REPL_DATA) { invalidate(); return 0; }           //开始事件处理结束后, 只允许普通事件
    if (!slave.capturing)
    {                                                               //清空上一次同步断开后留下的数据事件
        free(assembly); assembly = NULL; assembled = total = 0;
        return 0;
    }
    if (!e->len || e->len > REPL_CHUNK || !e->total || e->total > REPL_MAX_MESSAGE ||
        e->offset > e->total || e->len > e->total - e->offset) {
        invalidate(); return 0;
    }                                                               //事件属性合法判断
    if (!e->offset) {                                               //offset为0也就是第一个数据块, 不应该有已存在的assembly, 如果有, 同步异常, 如果没有, 按完整命令长度分配assembly
        if (assembly) { invalidate(); return 0; }
        assembly = malloc(e->total);
        if (!assembly) { invalidate(); return 0; }                  //assembly分配失败-->同步异常
        total = e->total; assembled = 0;                            //分配成功时记录总长度, 并将已拼接字节数归0
    }
    if (!assembly || total != e->total || assembled != e->offset) { //检查后续每块是否合法
        invalidate(); return 0;
    }
    memcpy(assembly + assembled, e->data, e->len);                  //执行拼接
    assembled += e->len;                                            //更新已拼接数
    if (assembled == total) {                                       //判断完整命令是否拼接完成, 完成后使用repl_enqueue将命令复制到发送队列, 释放缓冲区
        (void)repl_enqueue(&slave.stream, assembly, total);
        free(assembly); assembly = NULL; assembled = total = 0;
    }
    return 0;
}

static int consume_events(void)                                             //读取 bpf ring buf, 触发on_event()处理事件, 并读取 lost 计数
{
    if (capture_only) return 0;                                             //测试模式下直接返回
    unsigned key = 0;
    uint64_t dropped;
    if (ring_buffer__poll(ring, 0) < 0 || ring_buffer__consume(ring) < 0 || //ring_buffer__poll()检查ring_buf就绪事件, ring_buffer__consume()不依赖就绪通知直接消费ring buf事件,
        bpf_map_lookup_elem(lost_map, &key, &dropped)) return -1;           //bpf_map_lookup_elem()检查丢失事件数量
    if (dropped != seen_lost) { seen_lost = dropped; invalidate(); }        //如果历史记录的丢失数量与最新的丢失数量不同, 则发生丢失事件, 更新记录并标记所有链接失效
    return 0;
}

/* 根据 ELF 节区将函数虚拟地址换算为文件偏移，兼容 PIE 和普通可执行文件。 */
static long probe_offset(const char *path) //读取 ELF 符号表, 找到挂载点, 算出其在可执行文件的偏移, 传入path是 /proc/主节点PID/exe
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    Elf *elf = (fd, ELF_C_READ, NULL); //创建 ELF 解析对象,返回指针
    Elf_Scn *section = NULL;           //定义 ELF节 的指针,用于遍历
    long result = -1;
    if (!elf) goto out;
    while ((section = elf_nextscn(elf, section))) {
        GElf_Shdr sh;
        if (!gelf_getshdr(section, &sh) || sh.sh_type != SHT_SYMTAB || !sh.sh_entsize) continue;
        Elf_Data *data = elf_getdata(section, NULL);
        for (size_t i = 0; data && i < sh.sh_size / sh.sh_entsize; ++i) {
            GElf_Sym symbol;
            if (!gelf_getsym(data, i, &symbol)) continue;
            const char *name = elf_strptr(elf, sh.sh_link, symbol.st_name);
            if (!name || strcmp(name, "kvs_repl_probe") || symbol.st_shndx == SHN_UNDEF) continue;
            GElf_Shdr target;
            if (gelf_getshdr(elf_getscn(elf, symbol.st_shndx), &target))
                result = symbol.st_value - target.sh_addr + target.sh_offset;
            goto out;
        }
    }
out:
    if (elf) elf_end(elf);
    close(fd);
    return result;
}

//处理主节点发来的控制消息
static int process_ipc(struct client *c)
{
    struct repl_ipc request;                                                                    //用于存储控制消息的结构体
    struct iovec iov = {&request, sizeof(request)};                                             //定义一个存储控制消息的缓冲区描述: (消息地址, 消息大小)
    union {                                                                                     //定义辅助缓冲区control, 用于接收来自IPC传来的文件描述符
        struct cmsghdr align;                                                                       //socket 附属消息头，用来描述一条控制信息
        char data[CMSG_SPACE(sizeof(int))];                                                         //一个文件描述符所需的空间，包含消息头和对齐填充
    } control;
    struct msghdr msg = {                                                                       //定义 recvmsg() 使用的消息描述结构, 包括控制消息和文件描述符
        .msg_iov = &iov,                                                                        
        .msg_iovlen = 1,
        .msg_control = control.data, 
        .msg_controllen = sizeof(control.data)
    };
    ssize_t n = recvmsg(c->ipc, &msg, MSG_DONTWAIT | MSG_CMSG_CLOEXEC);                         //从 c->ipc 接收主节点的控制消息和 TCP 文件描述符, 由函数自动识别并分别写入 iov 和 control.data
    if (n < 0 && (errno == EAGAIN || errno == EINTR)) return 0;                                 //接受失败并且暂时没有消息或被信号中断时, 返回0
    int received = -1, count = 0;
    if (n >= 0) {
        for (struct cmsghdr *h = CMSG_FIRSTHDR(&msg); h; h = CMSG_NXTHDR(&msg, h)) {            //遍历msg的msg_control标准成员
            if (h->cmsg_level != SOL_SOCKET || h->cmsg_type != SCM_RIGHTS) continue;            //跳过不是 socket 层、类型不是传递文件描述符的附属控制消息。
            size_t bytes = h->cmsg_len - CMSG_LEN(0);                                           //计算数据部分(fd)长度
            for (size_t offset = 0; offset + sizeof(int) <= bytes; offset += sizeof(int)) {     //读取fd到received
                int fd;     
                memcpy(&fd, (char *)CMSG_DATA(h) + offset, sizeof(fd));
                if (++count == 1) received = fd; else close(fd);
            }
        }
    }
    int ok = n == sizeof(request) && !(msg.msg_flags & (MSG_TRUNC | MSG_CTRUNC)) &&              //检测请求长度是否合法, 是否被截断, 协议是否是REPL_IPC_MAGIC
             request.magic == REPL_IPC_MAGIC && count <= 1;
    if (!ok) goto fail;
    if (request.op == REPL_READY && received >= 0 && !c->ready) {
        if (consume_events() || !c->capturing || c->stream.failed) goto fail;                     //在接管 TCP 连接、开始发送增量前检查是否有积压事件/未处理的缓存标记/同步失效
        c->stream.fd = received; received = -1;                                                   //接管fd, 连接控制进入ready状态
        c->ready = 1;
    } else goto fail;
    if (send(c->ipc, &request, sizeof(request), MSG_NOSIGNAL | MSG_DONTWAIT) != sizeof(request))  //将控制消息原样返回, 通知主节点操作完成
        goto fail;
    return 0;
fail:
    if (received >= 0) close(received);
    return -1;
}

int main(int argc, char **argv)                                                                             //主线程, 接收主节点pid作为传入参数
{
    const char *program_name = argv[0];                                                                     //记录主节点pid
    if (argc > 1 && !strcmp(argv[1], "--capture-only")) {                                                   //判断是否启用测试模式
        capture_only = 1;
        --argc;
        ++argv;
    }
    if (argc < 2 || argc > 4) {                                                                             //参数数量不合法
        fprintf(stderr, "Usage: %s [--capture-only] <master-pid> [binary [bpf-object]]\n", program_name);
        return 1;
    }
    char *end;
    errno = 0;
    long parsed_pid = strtol(argv[1], &end, 10);                                                            //将pid的十进制转化为长整型
    if (!argv[1][0] || strspn(argv[1], "0123456789") != strlen(argv[1]) ||                                  //合法性判断
        *end || errno == ERANGE || parsed_pid <= 0 || parsed_pid > INT_MAX) {
        fprintf(stderr, "forwarder: invalid master PID: %s\n", argv[1]);
        return 1;
    }
    target_pid = (pid_t)parsed_pid;
    char process_exe[64];
    snprintf(process_exe, sizeof(process_exe), "/proc/%d/exe", target_pid);
    /* 默认从目标进程的实际可执行文件定位符号，不依赖当前目录中的副本。 */
    const char *binary = argc > 2 ? argv[2] : process_exe;                                                  //主节点可执行文件路径
    const char *object_path = argc > 3 ? argv[3] : "./src/replication/capture.bpf.o";                       //bpf 对象文件路径           
    const char *socket_path = REPL_SOCKET_PATH;                                                             //主节点与转发器进行本机 ipc 通信的 unix socket 路径(/tmp/kvstore-forwarder.sock)
    int listener = -1, timer = -1, timer_active = 0, bound = 0, result = 1;
    struct bpf_object *object = NULL;
    struct bpf_link *link = NULL;
    slave.ipc = -1;
        repl_stream_init(&slave.stream, -1);                                                                //初始化从节点发送状态：将 slave.stream 清零，并把连接描述符设为 -1，表示尚未接管从节点 TCP 连接
    signal(SIGPIPE, SIG_IGN);                                                                               
    signal(SIGINT, stop); 
    signal(SIGTERM, stop);
    allowed_uid = getenv("SUDO_UID") ? strtoul(getenv("SUDO_UID"), NULL, 10) : getuid();                    //确定允许连接转发器 IPC 的用户 UID
    struct rlimit limit = {RLIM_INFINITY, RLIM_INFINITY};                                                   //定义资源限制结构体 limit，将软限制和硬限制都设为无限, 试解除锁定内存额度限制，避免 BPF 加载因额度不足失败
    (void)setrlimit(RLIMIT_MEMLOCK, &limit);                                                                //设置进程内存锁上限，忽略返回值。
    if (elf_version(EV_CURRENT) == EV_NONE) goto out;
    if (stat(binary, &executable_stat)) {                                                                   //获取文件 主节点可执行文件 的状态，失败则打印错误并跳转到 out。
        fprintf(stderr, "forwarder: cannot access executable %s\n", binary);
        goto out;
    }
    struct stat target_stat;                                                                                //检查准备挂载探针的可执行文件，是否就是目标 PID 正在运行的文件
    if (stat(process_exe, &target_stat) || target_stat.st_ino != executable_stat.st_ino ||
        target_stat.st_dev != executable_stat.st_dev) {
        fprintf(stderr, "forwarder: executable does not match master PID %d\n", target_pid);
        goto out;
    }
    long offset = probe_offset(binary);                                                                     //从 ELF 获取挂载函数在 可执行文件 中的偏移
    if (offset < 0) { fprintf(stderr, "forwarder: probe symbol not found\n"); goto out; }
    object = bpf_object__open_file(object_path, NULL);                                                      //打开 BPF 程序
    if (libbpf_get_error(object)) {
        fprintf(stderr, "forwarder: cannot open BPF object %s\n", object_path);
        object = NULL;
        goto out;
    }
    unsigned int probe_only = capture_only;                                                                 //加载 BPF 时，内核据此决定探针是正常捕获，还是只执行入口后立即返回
    struct bpf_map *settings = NULL;
    struct bpf_map *map;
    /* 旧版 libbpf 会为内部只读映射加上对象名前缀，不能用 ELF 节名直接查找。 */
    bpf_object__for_each_map(map, object) {                                                                 //遍历 BPF 对象中的所有 Map,找到名称以 .rodata 结尾的内部只读 Map,并把它保存到 settings;这个 Map 用于写入 capture_only 的初始配置
        const char *name = bpf_map__name(map);
        size_t len = strlen(name);
        if (bpf_map__is_internal(map) && len >= 7 && !strcmp(name + len - 7, ".rodata")) {
            settings = map;
            break;
        }
    }
    if (!settings) {
        fprintf(stderr, "forwarder: BPF read-only settings missing; rebuild %s\n", object_path);
        errno = ENOENT;
        goto out;
    }
    int settings_error = bpf_map__set_initial_value(settings, &probe_only, sizeof(probe_only));
    if (settings_error) {
        fprintf(stderr, "forwarder: cannot initialize BPF settings map %s\n", bpf_map__name(settings));
        errno = -settings_error;
        goto out;
    }
    if (bpf_object__load(object)) goto out;                                                                 //加载bpf程序
    struct bpf_program *program = bpf_object__find_program_by_name(object, "capture");
    if (!program) goto out;
    link = bpf_program__attach_uprobe(program, false, target_pid, binary, offset);                          //给指定 pid 的 binary 在 offset 处挂载 uprobe
    if (libbpf_get_error(link)) { link = NULL; goto out; }
    lost_map = bpf_object__find_map_fd_by_name(object, "lost");                                             //找到lost这个map并返回其用户态fd
    if (!capture_only)
        ring = ring_buffer__new(bpf_object__find_map_fd_by_name(object, "events"), on_event, NULL, NULL);   //找到events这个map并返回其用户态fd, 并创建ring buf, 并注册on_event回调, 用于把bpf时间处理成可转发的命令
    if ((!capture_only && !ring) || lost_map < 0) goto out;
    timer = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);                                    //创建定时器: 定时器用于让转发器周期性检查和处理 BPF 事件，因为普通命令使用 BPF_RB_NO_WAKEUP，不会主动唤醒转发器
    if (timer < 0) goto out;
    listener = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);                           //创建unix socket监听
    if (listener < 0) goto out;
    struct sockaddr_un addr = {                                                                             //定义一个unix socket地址
        .sun_family = AF_UNIX                                                                       
    };                                                  
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", socket_path);                                      //将 socket_path 字符串安全地复制到 Unix Socket 地址的路径字段 addr.sun_path 中
    umask(0077);
    if (bind(listener, (struct sockaddr *)&addr, sizeof(addr))) goto out;                                   //不绑定就没有可供主节点连接的地址, 无法建立 IPC, 绑定完成后创建/tmp/kvstore-forwarder.sock
    bound = 1;
    if ((geteuid() == 0 && chown(socket_path, allowed_uid, -1)) || listen(listener, 16)) goto out;          //sudo启动时, 不执行 chown()普通用户运行的主节点会因权限不足连接失败, 所以必须变更socket持有者为先前记录的才行
    fprintf(stderr, "forwarder: ready on %s; master PID=%d; waiting for slave sync requests\n", socket_path, target_pid);
    if (capture_only)
        fprintf(stderr, "forwarder: capture-only mode; BPF returns immediately, no data copied or submitted\n");
    while (!stopping) {
        if (consume_events()) goto out;                                                                     //消费事件
        int fd = accept4(listener, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);                               //从 listener 接收主节点的新 IPC 连接
        if (fd >= 0) {
            if (slave.ipc < 0 && !slave.ready) {
                /* 尚未接入新会话时清空旧事件，主节点等待确认期间不会发开始标记。 */
                if (consume_events()) {
                    close(fd);
                    goto out;
                }
                close_client(&slave);
                slave.ipc = fd;
                if (capture_only) slave.capturing = 1;
                struct repl_ipc reply = {REPL_IPC_MAGIC, REPL_ACCEPTED};
                ssize_t sent;
                do {
                    sent = send(fd, &reply, sizeof(reply), MSG_NOSIGNAL | MSG_DONTWAIT);
                } while (sent < 0 && errno == EINTR);
                if (sent != sizeof(reply)) close_client(&slave);
            } else {
                close(fd);
            }
        }
        struct client *c = &slave;
        if (c->ipc >= 0 || c->ready)                                                                   
        {
            int failed = c->stream.failed || (c->ipc >= 0 && process_ipc(c));                               //建立 IPC 连接 → 设置 ipc → 接收控制消息
            if (!failed && c->ready) {
                for (int step = 0; step < 64; ++step) {                                                     //如果同步未失败且全量同步已完成，就最多推进 64 次增量收发操作
                    int rc = repl_stream_step(&c->stream);                                  
                    if (rc < 0) failed = 1;
                    if (rc <= 0) break;
                }
            }
            if (failed) {
                fprintf(stderr, "forwarder: slave session closed; full resync required\n");
                close_client(c);
            }
        }
        int active = slave.ipc >= 0 || slave.ready; //连接初始化后启用定时器
        struct pollfd p[5];                                                                                 //为了让转发器在没事可做时阻塞等待，有事发生时再继续处理, 用poll监听事件
        nfds_t count = 0;
        p[count++] = (struct pollfd){listener, POLLIN, 0};
        p[count++] = (struct pollfd){ring ? ring_buffer__epoll_fd(ring) : -1, POLLIN, 0};
        p[count++] = (struct pollfd){timer, POLLIN, 0};
        /* 空闲时也监听已有控制连接，及时处理全量完成通知和主节点退出。 */
        if (c->ipc >= 0) p[count++] = (struct pollfd){c->ipc, POLLIN, 0};
        if (c->ready) {
            short events = POLLIN;
            if ((!c->stream.active && c->stream.head) ||
                (c->stream.active && c->stream.body_sent < c->stream.length))
                events |= POLLOUT;
            p[count++] = (struct pollfd){c->stream.fd, events, 0};
        }
        if (active != timer_active) {
            struct itimerspec interval = {0};
            if (active) {
                interval.it_value.tv_nsec = 5000000;
                interval.it_interval.tv_nsec = 5000000;
            }
            if (timerfd_settime(timer, 0, &interval, NULL)) goto out;
            timer_active = active;
        }
        int rc = poll(p, count, -1);                                                                    //阻塞等待事件
        if (rc < 0 && errno != EINTR) goto out;                                                         //出错退出
        if (rc > 0 && (p[2].revents & POLLIN)) {                                                        //返回了就绪事件并且定时器发生了可读事件(时间到), 清除通知, 进入下一轮循环
            /* 多次到期合并处理，不逐次补跑已经错过的周期。 */
            uint64_t expirations;
            ssize_t n;
            do { n = read(timer, &expirations, sizeof(expirations)); } while (n < 0 && errno == EINTR);
            if (n != sizeof(expirations) && !(n < 0 && errno == EAGAIN)) goto out;
        }
    }
    result = 0;
out:
    if (result) {
        char error[256];
        /* libbpf 错误码不一定属于系统 errno，使用库接口转换错误信息。 */
        libbpf_strerror(errno, error, sizeof(error));
        fprintf(stderr, "forwarder: stopped: %s\n", error);
    }
    close_client(&slave);
    free(assembly);
    if (listener >= 0) close(listener);
    if (timer >= 0) close(timer);
    if (bound) unlink(socket_path);
    ring_buffer__free(ring);
    bpf_link__destroy(link);
    bpf_object__close(object);
    return result;
}
