#define _GNU_SOURCE
#include "probe.h"
#include "stream.h"
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <errno.h>
#include <arpa/inet.h>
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
    int ipc, capturing, ready, registered;
    pid_t pid;
    struct repl_stream stream;
};//保存一个本机控制连接机器同步状态的结构体

static struct client clients[REPL_MAX_SLAVES];
static struct ring_buffer *ring;
static int lost_map;
static pid_t target_pid;
static struct in_addr slave_ip;
static uid_t allowed_uid;
static uint64_t seen_lost;
static char *assembly;
static size_t assembled, total;
static volatile sig_atomic_t stopping;
static int capture_only;
static struct stat executable_stat;

static void stop(int sig) { (void)sig; stopping = 1; }

static void invalidate(void)
{
    fprintf(stderr, "forwarder: capture/queue failure; full resync required\n");
    for (size_t i = 0; i < REPL_MAX_SLAVES; ++i)
        if (clients[i].ipc >= 0 || clients[i].ready) clients[i].stream.failed = 1;
    free(assembly); assembly = NULL; assembled = total = 0;
}

static void close_client(struct client *c)
{
    if (c->ipc >= 0) close(c->ipc);
    if (c->stream.fd >= 0) close(c->stream.fd);
    repl_stream_clear(&c->stream);
    memset(c, 0, sizeof(*c));
    c->ipc = c->stream.fd = -1;
}

static int on_event(void *ctx, void *data, size_t size)
{
    (void)ctx;
    const struct repl_event *e = data;
    if (size != sizeof(*e)) { invalidate(); return 0; }
    if (e->kind == REPL_BEGIN) {
        if (e->len || e->total || e->offset || assembly) { invalidate(); return 0; }
        for (size_t i = 0; i < REPL_MAX_SLAVES; ++i) {
            struct client *c = &clients[i];
            if (c->ipc >= 0 && c->registered) {
                if (c->capturing) c->stream.failed = 1;
                c->capturing = 1;
            }
        }
        return 0;
    }
    if (e->kind != REPL_DATA) { invalidate(); return 0; }
    int active = 0;
    for (size_t i = 0; i < REPL_MAX_SLAVES; ++i)
        if (clients[i].capturing) active = 1;
    if (!active) {
        free(assembly); assembly = NULL; assembled = total = 0;
        return 0;
    }
    if (!e->len || e->len > REPL_CHUNK || !e->total || e->total > REPL_MAX_MESSAGE ||
        e->offset > e->total || e->len > e->total - e->offset) {
        invalidate(); return 0;
    }
    if (!e->offset) {
        if (assembly) { invalidate(); return 0; }
        assembly = malloc(e->total);
        if (!assembly) { invalidate(); return 0; }
        total = e->total; assembled = 0;
    }
    if (!assembly || total != e->total || assembled != e->offset) {
        invalidate(); return 0;
    }
    memcpy(assembly + assembled, e->data, e->len);
    assembled += e->len;
    if (assembled == total) {
        for (size_t i = 0; i < REPL_MAX_SLAVES; ++i) {
            struct client *c = &clients[i];
            if (c->capturing) (void)repl_enqueue(&c->stream, assembly, total);
        }
        free(assembly); assembly = NULL; assembled = total = 0;
    }
    return 0;
}

static int consume_events(void)
{
    if (capture_only) return 0;
    unsigned key = 0;
    uint64_t dropped;
    /* 同时清理 epoll 中的通知，避免消费后残留的就绪事件造成重复唤醒。 */
    if (ring_buffer__poll(ring, 0) < 0 || ring_buffer__consume(ring) < 0 ||
        bpf_map_lookup_elem(lost_map, &key, &dropped)) return -1;
    if (dropped != seen_lost) { seen_lost = dropped; invalidate(); }
    return 0;
}

/* 根据 ELF 节区将函数虚拟地址换算为文件偏移，兼容 PIE 和普通可执行文件。 */
static long probe_offset(const char *path)
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    Elf *elf = elf_begin(fd, ELF_C_READ, NULL);
    Elf_Scn *section = NULL;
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

static int process_ipc(struct client *c)
{
    struct repl_ipc request;
    struct iovec iov = {&request, sizeof(request)};
    union { struct cmsghdr align; char data[CMSG_SPACE(sizeof(int) * 4)]; } control;
    struct msghdr msg = {.msg_iov = &iov, .msg_iovlen = 1,
        .msg_control = control.data, .msg_controllen = sizeof(control.data)};
    ssize_t n = recvmsg(c->ipc, &msg, MSG_DONTWAIT | MSG_CMSG_CLOEXEC);
    if (n < 0 && (errno == EAGAIN || errno == EINTR)) return 0;
    int received = -1, count = 0;
    if (n >= 0) {
        for (struct cmsghdr *h = CMSG_FIRSTHDR(&msg); h; h = CMSG_NXTHDR(&msg, h)) {
            if (h->cmsg_level != SOL_SOCKET || h->cmsg_type != SCM_RIGHTS) continue;
            size_t bytes = h->cmsg_len - CMSG_LEN(0);
            for (size_t offset = 0; offset + sizeof(int) <= bytes; offset += sizeof(int)) {
                int fd;
                memcpy(&fd, (char *)CMSG_DATA(h) + offset, sizeof(fd));
                if (++count == 1) received = fd; else close(fd);
            }
        }
    }
    int ok = n == sizeof(request) && !(msg.msg_flags & (MSG_TRUNC | MSG_CTRUNC)) &&
             request.magic == REPL_IPC_MAGIC && count <= 1;
    if (!ok) goto fail;
    if (c->pid != target_pid) goto fail;
    if (request.op == REPL_REGISTER && !c->registered && received >= 0) {
        struct sockaddr_in peer;
        socklen_t peer_len = sizeof(peer);
        if (getpeername(received, (struct sockaddr *)&peer, &peer_len) ||
            peer.sin_family != AF_INET || peer.sin_addr.s_addr != slave_ip.s_addr) {
            fprintf(stderr, "forwarder: sync peer does not match configured slave IP\n");
            goto fail;
        }
        close(received);
        received = -1;
        /* 清空上一会话遗留事件，注册成功后主节点才会发出新的开始标记。 */
        if (consume_events()) goto fail;
        c->registered = 1;
        if (capture_only) c->capturing = 1;
    } else if (request.op == REPL_READY && c->registered && received >= 0 && !c->ready) {
        /* 先消费开始标记及缓存，再接管 TCP，不能越过仍在环形缓冲区中的事件。 */
        if (consume_events() || !c->capturing || c->stream.failed) goto fail;
        c->stream.fd = received; received = -1;
        c->ready = 1;
    } else goto fail;
    if (send(c->ipc, &request, sizeof(request), MSG_NOSIGNAL | MSG_DONTWAIT) != sizeof(request))
        goto fail;
    return 0;
fail:
    if (received >= 0) close(received);
    return -1;
}

int main(int argc, char **argv)
{
    const char *program_name = argv[0];
    if (argc > 1 && !strcmp(argv[1], "--capture-only")) {
        capture_only = 1;
        --argc;
        ++argv;
    }
    if (argc < 3 || argc > 5) {
        fprintf(stderr, "Usage: %s [--capture-only] <master-pid> <slave-ip> [binary [bpf-object]]\n", program_name);
        return 1;
    }
    char *end;
    errno = 0;
    long parsed_pid = strtol(argv[1], &end, 10);
    if (!argv[1][0] || strspn(argv[1], "0123456789") != strlen(argv[1]) ||
        *end || errno == ERANGE || parsed_pid <= 0 || parsed_pid > INT_MAX) {
        fprintf(stderr, "forwarder: invalid master PID: %s\n", argv[1]);
        return 1;
    }
    target_pid = (pid_t)parsed_pid;
    if (inet_pton(AF_INET, argv[2], &slave_ip) != 1) {
        fprintf(stderr, "forwarder: invalid slave IPv4 address: %s\n", argv[2]);
        return 1;
    }
    char process_exe[64];
    snprintf(process_exe, sizeof(process_exe), "/proc/%d/exe", target_pid);
    /* 默认从目标进程的实际可执行文件定位符号，不依赖当前目录中的副本。 */
    const char *binary = argc > 3 ? argv[3] : process_exe;
    const char *object_path = argc > 4 ? argv[4] : "./src/replication/capture.bpf.o";
    const char *socket_path = REPL_SOCKET_PATH;
    int listener = -1, timer = -1, timer_active = 0, bound = 0, result = 1;
    struct bpf_object *object = NULL;
    struct bpf_link *link = NULL;
    for (size_t i = 0; i < REPL_MAX_SLAVES; ++i) {
        clients[i].ipc = -1;
        repl_stream_init(&clients[i].stream, -1);
    }
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, stop); signal(SIGTERM, stop);
    allowed_uid = getenv("SUDO_UID") ? strtoul(getenv("SUDO_UID"), NULL, 10) : getuid();
    struct rlimit limit = {RLIM_INFINITY, RLIM_INFINITY};
    (void)setrlimit(RLIMIT_MEMLOCK, &limit);
    if (elf_version(EV_CURRENT) == EV_NONE) goto out;
    if (stat(binary, &executable_stat)) {
        fprintf(stderr, "forwarder: cannot access executable %s\n", binary);
        goto out;
    }
    struct stat target_stat;
    if (stat(process_exe, &target_stat) || target_stat.st_ino != executable_stat.st_ino ||
        target_stat.st_dev != executable_stat.st_dev) {
        fprintf(stderr, "forwarder: executable does not match master PID %d\n", target_pid);
        goto out;
    }
    long offset = probe_offset(binary);
    if (offset < 0) { fprintf(stderr, "forwarder: probe symbol not found\n"); goto out; }
    object = bpf_object__open_file(object_path, NULL);
    if (libbpf_get_error(object)) {
        fprintf(stderr, "forwarder: cannot open BPF object %s\n", object_path);
        object = NULL;
        goto out;
    }
    unsigned int probe_only = capture_only;
    struct bpf_map *settings = NULL, *map;
    /* 旧版 libbpf 会为内部只读映射加上对象名前缀，不能用 ELF 节名直接查找。 */
    bpf_object__for_each_map(map, object) {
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
    if (bpf_object__load(object)) goto out;
    struct bpf_program *program = bpf_object__find_program_by_name(object, "capture");
    if (!program) goto out;
    link = bpf_program__attach_uprobe(program, false, target_pid, binary, offset);
    if (libbpf_get_error(link)) { link = NULL; goto out; }
    lost_map = bpf_object__find_map_fd_by_name(object, "lost");
    if (!capture_only)
        ring = ring_buffer__new(bpf_object__find_map_fd_by_name(object, "events"), on_event, NULL, NULL);
    if ((!capture_only && !ring) || lost_map < 0) goto out;
    timer = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (timer < 0) goto out;
    listener = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listener < 0) goto out;
    struct sockaddr_un addr = {.sun_family = AF_UNIX};
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", socket_path);
    umask(0077);
    if (bind(listener, (struct sockaddr *)&addr, sizeof(addr))) goto out;
    bound = 1;
    if ((geteuid() == 0 && chown(socket_path, allowed_uid, -1)) || listen(listener, 16)) goto out;
    fprintf(stderr, "forwarder: ready on %s; master PID=%d; slave=%s; waiting for slave sync requests\n", socket_path, target_pid, argv[2]);
    if (capture_only)
        fprintf(stderr, "forwarder: capture-only mode; BPF returns immediately, no data copied or submitted\n");
    while (!stopping) {
        if (consume_events()) goto out;
        int fd = accept4(listener, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd >= 0) {
            struct ucred peer;
            socklen_t len = sizeof(peer);
            int placed = 0;
            if (!getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) && peer.uid == allowed_uid && peer.pid == target_pid) {
                for (size_t i = 0; i < REPL_MAX_SLAVES; ++i) {
                    if (clients[i].ipc < 0 && !clients[i].ready) {
                        clients[i].ipc = fd; clients[i].pid = peer.pid;
                        placed = 1; break;
                    }
                }
            }
            if (!placed) close(fd);
        }
        for (size_t i = 0; i < REPL_MAX_SLAVES; ++i) {
            struct client *c = &clients[i];
            if (c->ipc < 0 && !c->ready) continue;
            int failed = c->stream.failed || (c->ipc >= 0 && process_ipc(c));
            if (!failed && c->ready) {
                for (int step = 0; step < 64; ++step) {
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
        /* 注册同步会话后启用定时器，覆盖开始标记丢失时的检测；无会话则停用。 */
        int active = 0;
        struct pollfd p[2 * (REPL_MAX_SLAVES) + 3];
        nfds_t count = 0;
        p[count++] = (struct pollfd){listener, POLLIN, 0};
        p[count++] = (struct pollfd){ring ? ring_buffer__epoll_fd(ring) : -1, POLLIN, 0};
        p[count++] = (struct pollfd){timer, POLLIN, 0};
        for (size_t i = 0; i < REPL_MAX_SLAVES; ++i) {
            struct client *c = &clients[i];
            if (c->registered && (c->ipc >= 0 || c->ready)) active = 1;
            /* 空闲时也监听已有控制连接，及时处理注册请求和主节点退出。 */
            if (c->ipc >= 0) p[count++] = (struct pollfd){c->ipc, POLLIN, 0};
            if (c->ready) {
                short events = POLLIN;
                if ((!c->stream.active && c->stream.head) ||
                    (c->stream.active && c->stream.body_sent < c->stream.length))
                    events |= POLLOUT;
                p[count++] = (struct pollfd){c->stream.fd, events, 0};
            }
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
        int rc = poll(p, count, -1);
        if (rc < 0 && errno != EINTR) goto out;
        if (rc > 0 && (p[2].revents & POLLIN)) {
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
    for (size_t i = 0; i < REPL_MAX_SLAVES; ++i) close_client(&clients[i]);
    free(assembly);
    if (listener >= 0) close(listener);
    if (timer >= 0) close(timer);
    if (bound) unlink(socket_path);
    ring_buffer__free(ring);
    bpf_link__destroy(link);
    bpf_object__close(object);
    return result;
}
