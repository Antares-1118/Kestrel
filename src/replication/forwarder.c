#define _GNU_SOURCE
#include "probe.h"
#include "stream.h"
#include "fullsync.h"
#include "../config.h"
#include <arpa/inet.h>
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <errno.h>
#include <fcntl.h>
#include <gelf.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static struct repl_stream stream;
static int capturing, ready;
static char *assembly;
static unsigned assembled, total;
static volatile sig_atomic_t stopping;

static void stop(int sig) { (void)sig; stopping = 1; }

static void reset_stream(void)
{
    if (stream.fd >= 0) close(stream.fd);
    repl_stream_clear(&stream);
    repl_stream_init(&stream, -1);
    free(assembly);
    assembly = NULL;
    assembled = total = 0;
    capturing = ready = 0;
}

/* 只在 READY 后连接：此时 slave 已经加载快照并监听服务端口。 */
static int connect_slave(void)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (fd < 0) return -1;
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons(g_config.port)
    };
    if (inet_pton(AF_INET, g_config.slave_host, &addr.sin_addr) != 1) goto fail;
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr))) {
        if (errno != EINPROGRESS) goto fail;
        struct pollfd p = {fd, POLLOUT, 0};
        int error = 0;
        socklen_t len = sizeof(error);
        if (poll(&p, 1, 3000) <= 0 ||
            getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) || error)
            goto fail;
    }
    /* 身份标记和后续 RESP 共用同一个 TCP 字节流。 */
    const char *identity = KVS_REPL_ID;
    size_t sent = 0;
    while (sent < sizeof(KVS_REPL_ID) - 1) {
        ssize_t n = send(fd, identity + sent, sizeof(KVS_REPL_ID) - 1 - sent, MSG_NOSIGNAL);
        if (n > 0) { sent += n; continue; }
        if (n < 0 && errno == EINTR) continue;
        struct pollfd p = {fd, POLLOUT, 0};
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK) && poll(&p, 1, 3000) > 0)
            continue;
        goto fail;
    }
    return fd;
fail:
    close(fd);
    return -1;
}

static int on_event(void *ctx, void *data, size_t size)
{
    (void)ctx;
    const struct repl_event *e = data;
    if (size != sizeof(*e)) goto fail;
    switch (e->kind) {
    case REPL_BEGIN:
        reset_stream();
        capturing = 1;
        fprintf(stderr, "forwarder: BEGIN, buffering writes\n");
        return 0;
    case REPL_READY:
        if (!capturing || assembly) goto fail;
        ready = 1;
        return 0;
    case REPL_ABORT:
        if (capturing) goto fail;
        return 0;
    case REPL_DATA:
        if (!capturing) return 0;
        break;
    default:
        goto fail;
    }
    if (!e->len || e->len > REPL_CHUNK || !e->total ||
        e->total > REPL_MAX_MESSAGE || e->offset > e->total ||
        e->len > e->total - e->offset) goto fail;
    if (!e->offset) {
        if (assembly) goto fail;
        assembly = malloc(e->total);
        if (!assembly) goto fail;
        total = e->total;
        assembled = 0;
    }
    if (!assembly || total != e->total || assembled != e->offset) goto fail;
    memcpy(assembly + assembled, e->data, e->len);
    assembled += e->len;
    if (assembled == total) {
        int rc = repl_enqueue(&stream, assembly, total);
        free(assembly);
        assembly = NULL;
        assembled = total = 0;
        if (rc) goto fail;
    }
    return 0;
fail:
    stream.failed = 1;
    return -1;
}
static long probe_offset(const char *path) //读取 ELF 符号表, 找到挂载点, 算出其在可执行文件的偏移, 传入path是 /proc/主节点PID/exe
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    Elf *elf = elf_begin(fd, ELF_C_READ, NULL); //创建 ELF 解析对象,返回指针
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

int main(int argc, char **argv)
{
    const char *name = argv[0];
    unsigned capture_only = 0;
    if (argc > 1 && !strcmp(argv[1], "--capture-only")) {
        capture_only = 1;
        --argc;
        ++argv;
    }
    if (argc < 2 || argc > 4) {
        fprintf(stderr, "Usage: %s [--capture-only] <master-pid> [config [bpf-object]]\n", name);
        return 1;
    }
    int pid = atoi(argv[1]);
    if (pid <= 0) return 1;
    config_init(&g_config);
    if (config_load(argc > 2 ? argv[2] : "config/forwarder.ini", &g_config) ||
        g_config.port < 1 || g_config.port > 65535) return 1;
    char binary[64];
    snprintf(binary, sizeof(binary), "/proc/%d/exe", pid);
    const char *object_path = argc > 3 ? argv[3] : "src/replication/capture.bpf.o";
    struct bpf_object *object = NULL;
    struct bpf_link *link = NULL;
    struct ring_buffer *ring = NULL;
    int result = 1;
    repl_stream_init(&stream, -1);
    signal(SIGINT, stop);
    signal(SIGTERM, stop);
    if (elf_version(EV_CURRENT) == EV_NONE) goto out;
    long offset = probe_offset(binary);
    if (offset < 0) { fprintf(stderr, "forwarder: probe symbol not found\n"); goto out; }
    object = bpf_object__open_file(object_path, NULL);
    if (libbpf_get_error(object)) { object = NULL; goto out; }
    struct bpf_map *map;
    bpf_object__for_each_map(map, object) {
        const char *map_name = bpf_map__name(map);
        size_t len = strlen(map_name);
        if (bpf_map__is_internal(map) && len >= 7 &&
            !strcmp(map_name + len - 7, ".rodata")) {
            if (bpf_map__set_initial_value(map, &capture_only, sizeof(capture_only))) goto out;
        }
    }
    if (bpf_object__load(object)) goto out;
    struct bpf_program *program = bpf_object__find_program_by_name(object, "capture");
    if (!program) goto out;
    ring = ring_buffer__new(bpf_object__find_map_fd_by_name(object, "events"), on_event, NULL, NULL);
    if (!ring) goto out;
    int lost = bpf_object__find_map_fd_by_name(object, "lost");
    if (lost < 0) goto out;
    link = bpf_program__attach_uprobe(program, false, pid, binary, offset);
    if (libbpf_get_error(link)) { link = NULL; goto out; }
    fprintf(stderr, "forwarder: attached to PID %d; slave %s:%d; %s\n", pid,
            g_config.slave_host, g_config.port,
            capture_only ? "capture-only (no replication)" : "waiting for BEGIN");
    while (!stopping) {
        unsigned key = 0;
        unsigned long long dropped = 0;
        if (ring_buffer__consume(ring) < 0 ||
            bpf_map_lookup_elem(lost, &key, &dropped) || dropped || stream.failed) {
            fprintf(stderr, "forwarder: capture/queue failure; full resync required\n");
            goto out;
        }
        if (ready && stream.fd < 0) {
            stream.fd = connect_slave();
            if (stream.fd < 0) { perror("forwarder: connect slave"); goto out; }
            fprintf(stderr, "forwarder: READY, forwarding buffered and new writes\n");
        }
        if (ready) {
            for (int i = 0; i < 64; ++i) {
                int rc = repl_stream_step(&stream);
                if (rc < 0) goto out;
                if (!rc) break;
            }
        }
        short events = POLLIN;
        if (ready && ((!stream.active && stream.head) ||
            (stream.active && stream.body_sent < stream.length))) events |= POLLOUT;
        struct pollfd p[] = {
            {ring_buffer__epoll_fd(ring), POLLIN, 0},
            {stream.fd, events, 0}
        };
        /* DATA 不逐条唤醒，最多每 5ms 消费一次；控制事件立即唤醒。 */
        if (poll(p, 2, 5) < 0 && errno != EINTR) goto out;
        if (kill(pid, 0) && errno == ESRCH) goto out;
    }
    result = 0;
out:
    reset_stream();
    bpf_link__destroy(link);
    ring_buffer__free(ring);
    bpf_object__close(object);
    return result;
}
