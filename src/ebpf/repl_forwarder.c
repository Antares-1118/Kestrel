#include <bpf/bpf.h>
#include <bpf/libbpf.h>

#include <arpa/inet.h>
#include <elf.h>
#include <errno.h>
#include <fcntl.h>
#include <gelf.h>
#include <libelf.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#include "repl_common.h"
#include "repl_ipc.h"

#define REPL_RING_POLL_TIMEOUT_MS 1
#define REPL_LIVE_BATCH_BYTES (256U * 1024U)
#define REPL_LIVE_BATCH_IOV 64U

typedef struct repl_message {
    char *data;
    size_t len;
    struct repl_message *next;
} repl_message_t;

typedef struct {
    repl_message_t *head;
    repl_message_t *tail;
    char *assembly;
    uint64_t sequence;
    uint32_t total_len;
    uint32_t received;
    int live;
    int live_pending;
    int failed;
    char live_batch[REPL_LIVE_BATCH_BYTES];
    struct iovec live_iov[REPL_LIVE_BATCH_IOV];
    size_t live_batch_bytes;
    size_t live_iov_count;
} forward_state_t;

typedef struct {
    struct repl_debug_stats *percpu_values;
    int cpu_count;
    uint64_t commands;
    uint64_t bytes;
    struct timespec start;
    int active;
} capture_debug_state_t;

typedef enum {
    CAPTURE_DEBUG_DISABLED = 0,
    CAPTURE_DEBUG_STATS,
    CAPTURE_DEBUG_UPROBE_ONLY,
} capture_debug_mode_t;

static volatile sig_atomic_t running = 1;
static int listen_fd = -1;
static int client_fd = -1;
static int replica_fd = -1;
static char socket_path[sizeof(((struct sockaddr_un *)0)->sun_path)];

static double elapsed_seconds(const struct timespec *start,
                              const struct timespec *end)
{
    return (double)(end->tv_sec - start->tv_sec) +
           (double)(end->tv_nsec - start->tv_nsec) / 1000000000.0;
}

static int read_capture_debug_stats(int stats_fd,
                                    capture_debug_state_t *state,
                                    uint64_t *commands, uint64_t *bytes)
{
    uint32_t key = 0;
    int cpu;

    if (bpf_map_lookup_elem(stats_fd, &key, state->percpu_values) != 0)
        return -1;
    *commands = 0;
    *bytes = 0;
    for (cpu = 0; cpu < state->cpu_count; cpu++) {
        *commands += state->percpu_values[cpu].commands;
        *bytes += state->percpu_values[cpu].bytes;
    }
    return 0;
}

static int capture_debug_begin(int stats_fd, capture_debug_state_t *state)
{
    state->cpu_count = libbpf_num_possible_cpus();
    if (state->cpu_count <= 0)
        return -1;
    state->percpu_values = calloc((size_t)state->cpu_count,
                                  sizeof(*state->percpu_values));
    if (state->percpu_values == NULL ||
        read_capture_debug_stats(stats_fd, state, &state->commands,
                                 &state->bytes) != 0 ||
        clock_gettime(CLOCK_MONOTONIC, &state->start) != 0)
        return -1;
    state->active = 1;
    return 0;
}

static void capture_debug_report(int stats_fd, capture_debug_state_t *state,
                                 int force)
{
    struct timespec now;
    uint64_t commands;
    uint64_t bytes;
    uint64_t command_delta;
    uint64_t byte_delta;
    double seconds;

    if (!state->active || clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        return;
    seconds = elapsed_seconds(&state->start, &now);
    if (!force && seconds < 1.0)
        return;
    if (read_capture_debug_stats(stats_fd, state, &commands, &bytes) != 0)
        return;
    command_delta = commands - state->commands;
    byte_delta = bytes - state->bytes;
    if (command_delta == 0) {
        state->commands = commands;
        state->bytes = bytes;
        state->start = now;
        return;
    }
    fprintf(stderr,
            "UPROBE_CAPTURE commands=%llu bytes=%llu elapsed_ms=%.3f "
            "rate=%.2f ops/s bandwidth=%.2f MiB/s\n",
            (unsigned long long)command_delta,
            (unsigned long long)byte_delta,
            seconds * 1000.0,
            seconds > 0.0
                ? (double)command_delta / seconds : 0.0,
            seconds > 0.0
                ? (double)byte_delta /
                      (1024.0 * 1024.0) / seconds : 0.0);
    state->commands = commands;
    state->bytes = bytes;
    state->start = now;
}

static int read_bpf_stats(int stats_fd, struct repl_bpf_stats *stats)
{
    uint32_t key = 0;

    memset(stats, 0, sizeof(*stats));
    return bpf_map_lookup_elem(stats_fd, &key, stats);
}

static void handle_signal(int signo)
{
    (void)signo;
    running = 0;
    if (listen_fd >= 0)
        shutdown(listen_fd, SHUT_RDWR);
    if (client_fd >= 0)
        shutdown(client_fd, SHUT_RDWR);
}

static int read_all(int fd, void *buffer, size_t len)
{
    char *p = buffer;
    size_t received = 0;

    while (received < len) {
        ssize_t ret = recv(fd, p + received, len - received, 0);
        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0)
            return -1;
        received += (size_t)ret;
    }
    return 0;
}

static int send_all(int fd, const void *buffer, size_t len)
{
    const char *p = buffer;
    size_t sent = 0;

    while (sent < len) {
        ssize_t ret = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0)
            return -1;
        sent += (size_t)ret;
    }
    return 0;
}

static long find_function_offset(const char *path, const char *function_name)
{
    int fd = -1;
    Elf *elf = NULL;
    Elf_Scn *section = NULL;
    GElf_Ehdr ehdr;
    long result = -1;

    if (elf_version(EV_CURRENT) == EV_NONE)
        return -1;
    fd = open(path, O_RDONLY);
    if (fd < 0)
        return -1;
    elf = elf_begin(fd, ELF_C_READ, NULL);
    if (elf == NULL || gelf_getehdr(elf, &ehdr) == NULL)
        goto cleanup;
    while ((section = elf_nextscn(elf, section)) != NULL) {
        GElf_Shdr shdr;
        Elf_Data *data;

        if (gelf_getshdr(section, &shdr) == NULL ||
            (shdr.sh_type != SHT_SYMTAB && shdr.sh_type != SHT_DYNSYM))
            continue;
        data = elf_getdata(section, NULL);
        if (data == NULL || shdr.sh_entsize == 0)
            continue;
        for (size_t i = 0; i < shdr.sh_size / shdr.sh_entsize; i++) {
            GElf_Sym symbol;
            const char *name;

            if (gelf_getsym(data, (int)i, &symbol) == NULL)
                continue;
            name = elf_strptr(elf, shdr.sh_link, symbol.st_name);
            if (name == NULL || strcmp(name, function_name) != 0)
                continue;
            for (size_t j = 0; j < ehdr.e_phnum; j++) {
                GElf_Phdr phdr;

                if (gelf_getphdr(elf, (int)j, &phdr) == NULL ||
                    phdr.p_type != PT_LOAD)
                    continue;
                if (symbol.st_value >= phdr.p_vaddr &&
                    symbol.st_value < phdr.p_vaddr + phdr.p_memsz) {
                    result = (long)(phdr.p_offset + symbol.st_value -
                                    phdr.p_vaddr);
                    goto cleanup;
                }
            }
        }
    }

cleanup:
    if (elf != NULL)
        elf_end(elf);
    if (fd >= 0)
        close(fd);
    return result;
}

static int connect_replica(const struct repl_ipc_target *target)
{
    struct sockaddr_in address = {0};
    int fd = -1;

    address.sin_family = AF_INET;
    address.sin_port = htons(target->port);
    if (inet_pton(AF_INET, target->ip, &address.sin_addr) != 1)
        return -1;
    for (int retry = 0; retry < 30; retry++) {
        fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd >= 0 &&
            connect(fd, (struct sockaddr *)&address, sizeof(address)) == 0) {
            struct kvs_repl_handshake handshake = {
                .magic = htonl(KVS_REPL_HANDSHAKE_MAGIC),
                .type = htonl(KVS_REPL_INCREMENTAL),
            };

            if (send_all(fd, &handshake, sizeof(handshake)) == 0)
                return fd;
        }
        if (fd >= 0)
            close(fd);
        fd = -1;
        usleep(100000);
    }
    return -1;
}

static void queue_clear(forward_state_t *state)
{
    repl_message_t *message = state->head;

    while (message != NULL) {
        repl_message_t *next = message->next;
        free(message->data);
        free(message);
        message = next;
    }
    state->head = NULL;
    state->tail = NULL;
    free(state->assembly);
    state->assembly = NULL;
}

static int queue_push(forward_state_t *state, char *data, size_t len)
{
    repl_message_t *message = calloc(1, sizeof(*message));

    if (message == NULL)
        return -1;
    message->data = data;
    message->len = len;
    if (state->tail == NULL)
        state->head = message;
    else
        state->tail->next = message;
    state->tail = message;
    return 0;
}

static int queue_flush(forward_state_t *state)
{
    while (state->head != NULL) {
        repl_message_t *message = state->head;

        if (send_all(replica_fd, message->data, message->len) != 0)
            return -1;
        state->head = message->next;
        if (state->head == NULL)
            state->tail = NULL;
        free(message->data);
        free(message);
    }
    return 0;
}

static int flush_live_batch(forward_state_t *state)
{
    struct msghdr message = {
        .msg_iov = state->live_iov,
        .msg_iovlen = state->live_iov_count,
    };

    while (message.msg_iovlen != 0) {
        ssize_t sent = sendmsg(replica_fd, &message, MSG_NOSIGNAL);

        if (sent < 0 && errno == EINTR)
            continue;
        if (sent <= 0)
            return -1;
        while (message.msg_iovlen != 0 &&
               (size_t)sent >= message.msg_iov[0].iov_len) {
            sent -= (ssize_t)message.msg_iov[0].iov_len;
            message.msg_iov++;
            message.msg_iovlen--;
        }
        if (message.msg_iovlen != 0 && sent != 0) {
            message.msg_iov[0].iov_base =
                (char *)message.msg_iov[0].iov_base + sent;
            message.msg_iov[0].iov_len -= (size_t)sent;
        }
    }
    state->live_batch_bytes = 0;
    state->live_iov_count = 0;
    return 0;
}

static int append_live_batch(forward_state_t *state, const char *data,
                             size_t len)
{
    struct iovec *iov;

    if (len > sizeof(state->live_batch))
        return -1;
    if (state->live_iov_count == REPL_LIVE_BATCH_IOV ||
        len > sizeof(state->live_batch) - state->live_batch_bytes) {
        if (flush_live_batch(state) != 0)
            return -1;
    }
    memcpy(state->live_batch + state->live_batch_bytes, data, len);
    iov = &state->live_iov[state->live_iov_count++];
    iov->iov_base = state->live_batch + state->live_batch_bytes;
    iov->iov_len = len;
    state->live_batch_bytes += len;
    return 0;
}

static int forward_live_chunk(forward_state_t *state,
                              const struct repl_chunk_header *event,
                              const char *payload)
{
    if (state->received == 0) {
        if (event->offset != 0)
            return -1;
        state->sequence = event->sequence;
        state->total_len = event->total_len;
    }
    if (event->sequence != state->sequence ||
        event->total_len != state->total_len ||
        event->offset != state->received || replica_fd < 0 ||
        append_live_batch(state, payload, event->chunk_len) != 0)
        return -1;

    state->received += event->chunk_len;
    if (state->received == state->total_len) {
        state->received = 0;
        state->total_len = 0;
    }
    return 0;
}

static int handle_chunk(void *context, void *data, size_t data_size)
{
    forward_state_t *state = context;
    const struct repl_chunk_header *event = data;
    const char *payload = (const char *)data + sizeof(*event);
    size_t payload_capacity;
    char *complete;

    if (data_size != sizeof(struct repl_tiny_chunk_event) &&
        data_size != sizeof(struct repl_medium_chunk_event) &&
        data_size != sizeof(struct repl_chunk_event) &&
        data_size != sizeof(struct repl_large_chunk_event)) {
        state->failed = 1;
        return -1;
    }
    payload_capacity = data_size - sizeof(*event);
    if (event->total_len == 0 ||
        event->total_len > REPL_MAX_MESSAGE_SIZE ||
        event->chunk_len == 0 || event->chunk_len > payload_capacity ||
        event->offset > event->total_len ||
        event->chunk_len > event->total_len - event->offset) {
        state->failed = 1;
        return -1;
    }
    if (state->live) {
        if (forward_live_chunk(state, event, payload) != 0) {
            state->failed = 1;
            return -1;
        }
        return 0;
    }
    if (state->assembly == NULL) {
        if (event->offset != 0) {
            state->failed = 1;
            return -1;
        }
        state->assembly = malloc(event->total_len);
        if (state->assembly == NULL) {
            state->failed = 1;
            return -1;
        }
        state->sequence = event->sequence;
        state->total_len = event->total_len;
        state->received = 0;
    }
    if (event->sequence != state->sequence ||
        event->total_len != state->total_len ||
        event->offset != state->received) {
        state->failed = 1;
        return -1;
    }
    memcpy(state->assembly + event->offset, payload, event->chunk_len);
    state->received += event->chunk_len;
    if (state->received != state->total_len)
        return 0;

    complete = state->assembly;
    state->assembly = NULL;
    state->received = 0;
    state->total_len = 0;
    if (queue_push(state, complete, event->total_len) != 0) {
        free(complete);
        state->failed = 1;
        return -1;
    }
    if (state->live_pending) {
        if (queue_flush(state) != 0) {
            state->failed = 1;
            return -1;
        }
        state->live_pending = 0;
        state->live = 1;
    }
    return 0;
}

static int set_capture_flags(int enabled_fd, uint32_t flags)
{
    uint32_t key = 0;
    return bpf_map_update_elem(enabled_fd, &key, &flags, BPF_ANY);
}

static int stats_are_clean(int stats_fd)
{
    uint32_t key = 0;
    struct repl_bpf_stats stats = {0};

    if (bpf_map_lookup_elem(stats_fd, &key, &stats) != 0)
        return 0;
    if (stats.dropped_commands == 0 && stats.read_errors == 0 &&
        stats.ring_full == 0 && stats.tail_call_failures == 0)
        return 1;
    fprintf(stderr,
            "repl_forwarder: eBPF 捕获失败，参数错误=%llu，读取失败=%llu，"
            "ring满=%llu，tail-call失败=%llu\n",
            (unsigned long long)stats.dropped_commands,
            (unsigned long long)stats.read_errors,
            (unsigned long long)stats.ring_full,
            (unsigned long long)stats.tail_call_failures);
    return 0;
}

static int handle_control(forward_state_t *state, int enabled_fd)
{
    struct repl_ipc_header header;

    if (read_all(client_fd, &header, sizeof(header)) != 0)
        return -1;
    if (header.type == REPL_IPC_TARGET &&
        header.length == sizeof(struct repl_ipc_target)) {
        struct repl_ipc_target target;
        struct repl_ipc_status status = {.status = -1};

        if (read_all(client_fd, &target, sizeof(target)) != 0)
            return -1;
        if (replica_fd >= 0)
            close(replica_fd);
        replica_fd = connect_replica(&target);
        uint32_t flags = REPL_FLAG_CAPTURE;

        if (replica_fd >= 0 && set_capture_flags(enabled_fd, flags) == 0)
            status.status = 0;
        if (send_all(client_fd, &status, sizeof(status)) != 0 ||
            status.status != 0)
            return -1;
        return 0;
    }
    if (header.type == REPL_IPC_LIVE && header.length == 0) {
        if (replica_fd < 0)
            return -1;
        if (state->assembly != NULL) {
            state->live_pending = 1;
        } else {
            if (queue_flush(state) != 0)
                return -1;
            state->live = 1;
        }
        return 0;
    }
    return -1;
}

static int serve_client(struct ring_buffer *ring, forward_state_t *state,
                        int enabled_fd, int stats_fd)
{
    struct pollfd fds[3] = {
        {.fd = ring_buffer__epoll_fd(ring), .events = POLLIN},
        {.fd = client_fd, .events = POLLIN},
        {.fd = -1, .events = POLLIN},
    };
    int result = -1;

    while (running) {
        int ready;

        fds[2].fd = replica_fd;
        ready = poll(fds, 3, REPL_RING_POLL_TIMEOUT_MS);

        if (ready < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        /* NO_WAKEUP 模式下按周期批量消费，避免每条写命令唤醒一次。 */
        if (ring_buffer__consume(ring) < 0)
            break;
        if (state->live_iov_count != 0 && flush_live_batch(state) != 0) {
            state->failed = 1;
            break;
        }
        if (state->failed || !stats_are_clean(stats_fd))
            break;
        if (fds[1].revents & POLLIN) {
            if (handle_control(state, enabled_fd) != 0)
                break;
        }
        if (fds[1].revents & (POLLERR | POLLHUP | POLLNVAL))
            break;
        if (fds[2].revents & (POLLERR | POLLHUP | POLLNVAL))
            break;
        if (fds[2].revents & POLLIN) {
            char byte;
            ssize_t received = recv(replica_fd, &byte, sizeof(byte),
                                    MSG_PEEK | MSG_DONTWAIT);

            if (received == 0 ||
                (received < 0 && errno != EAGAIN && errno != EWOULDBLOCK &&
                 errno != EINTR))
                break;
        }
    }
    if (!running)
        result = 0;
    (void)set_capture_flags(enabled_fd, 0);
    return result;
}

int main(int argc, char **argv)
{
    const char *bpf_path = "src/ebpf/repl_bpf.o";
    struct bpf_object *object = NULL;
    struct bpf_program *program;
    struct bpf_program *debug_program;
    struct bpf_program *noop_program;
    struct bpf_program *chunk_program;
    struct bpf_link *link = NULL;
    struct ring_buffer *ring = NULL;
    struct bpf_uprobe_opts options = {0};
    struct sockaddr_un address = {0};
    forward_state_t state = {0};
    capture_debug_state_t debug_state = {0};
    char exe_link[64];
    char exe_path[4096];
    ssize_t exe_len;
    long offset;
    int events_fd = -1;
    int enabled_fd = -1;
    int stats_fd = -1;
    int debug_stats_fd = -1;
    int programs_fd = -1;
    int chunk_program_fd = -1;
    capture_debug_mode_t capture_debug_mode = CAPTURE_DEBUG_DISABLED;
    pid_t target_pid;
    int result = 1;

    if (argc < 2 || argc > 3) {
        fprintf(stderr, "用法: %s <kvstore-pid> [repl_bpf.o]\n", argv[0]);
        return 1;
    }
    {
        const char *value = getenv("KVS_REPL_CAPTURE_DEBUG");

        if (value != NULL && value[0] != '\0' && strcmp(value, "0") != 0) {
            capture_debug_mode = strcmp(value, "uprobe") == 0 ||
                                 strcmp(value, "noop") == 0
                                     ? CAPTURE_DEBUG_UPROBE_ONLY
                                     : CAPTURE_DEBUG_STATS;
        }
    }
    target_pid = (pid_t)strtol(argv[1], NULL, 10);
    if (target_pid <= 0)
        return 1;
    if (argc == 3)
        bpf_path = argv[2];

    snprintf(exe_link, sizeof(exe_link), "/proc/%d/exe", target_pid);
    exe_len = readlink(exe_link, exe_path, sizeof(exe_path) - 1);
    if (exe_len <= 0) {
        perror("读取主进程可执行文件");
        goto cleanup;
    }
    exe_path[exe_len] = '\0';
    offset = find_function_offset(exe_path, "kvs_repl_uprobe_commit_point");
    if (offset < 0) {
        fprintf(stderr, "找不到 kvs_repl_uprobe_commit_point 符号\n");
        goto cleanup;
    }

    object = bpf_object__open_file(bpf_path, NULL);
    if (libbpf_get_error(object)) {
        object = NULL;
        fprintf(stderr, "打开 %s 失败\n", bpf_path);
        goto cleanup;
    }
    {
        int load_error = bpf_object__load(object);

        if (load_error != 0) {
            int saved_errno = errno;
            char libbpf_error[128];

            if (libbpf_strerror(load_error, libbpf_error,
                                sizeof(libbpf_error)) != 0)
                snprintf(libbpf_error, sizeof(libbpf_error),
                         "未知 libbpf 错误");
            fprintf(stderr,
                    "加载 eBPF 失败: libbpf=%d (%s), errno=%d (%s), euid=%ld\n",
                    load_error, libbpf_error, saved_errno,
                    strerror(saved_errno), (long)geteuid());
            fprintf(stderr,
                    "请查看上方 verifier 日志中 processed 行之前的首条错误。\n");
            goto cleanup;
        }
    }
    program = bpf_object__find_program_by_name(object,
                                               "capture_committed_resp");
    debug_program = bpf_object__find_program_by_name(object,
                                                     "count_committed_resp");
    noop_program = bpf_object__find_program_by_name(object, "uprobe_noop");
    chunk_program = bpf_object__find_program_by_name(object,
                                                     "emit_large_chunk");
    events_fd = bpf_object__find_map_fd_by_name(object, "repl_events");
    enabled_fd = bpf_object__find_map_fd_by_name(object, "repl_enabled");
    stats_fd = bpf_object__find_map_fd_by_name(object, "repl_stats");
    debug_stats_fd = bpf_object__find_map_fd_by_name(object,
                                                      "repl_debug_stats");
    programs_fd = bpf_object__find_map_fd_by_name(object,
                                                  "repl_chunk_programs");
    if (capture_debug_mode != CAPTURE_DEBUG_DISABLED) {
        if (capture_debug_mode == CAPTURE_DEBUG_UPROBE_ONLY) {
            if (noop_program == NULL)
                goto cleanup;
            program = noop_program;
        } else {
            if (debug_program == NULL || debug_stats_fd < 0)
                goto cleanup;
            program = debug_program;
        }
    } else {
        if (program == NULL || enabled_fd < 0)
            goto cleanup;
        if (chunk_program == NULL || events_fd < 0 || stats_fd < 0 ||
            programs_fd < 0)
            goto cleanup;
        chunk_program_fd = bpf_program__fd(chunk_program);
        {
            uint32_t key = 0;

            if (chunk_program_fd < 0 ||
                bpf_map_update_elem(programs_fd, &key, &chunk_program_fd,
                                    BPF_ANY) != 0) {
                perror("注册 eBPF 分块 tail-call 程序");
                goto cleanup;
            }
        }
        ring = ring_buffer__new(events_fd, handle_chunk, &state, NULL);
        if (libbpf_get_error(ring)) {
            ring = NULL;
            goto cleanup;
        }
    }
    options.sz = sizeof(options);
    link = bpf_program__attach_uprobe_opts(program, target_pid, exe_path,
                                           (size_t)offset, &options);
    if (libbpf_get_error(link)) {
        link = NULL;
        fprintf(stderr, "挂载 kvs_repl_uprobe_commit_point uprobe 失败\n");
        goto cleanup;
    }
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    if (capture_debug_mode != CAPTURE_DEBUG_DISABLED) {
        if (capture_debug_mode == CAPTURE_DEBUG_STATS) {
            if (capture_debug_begin(debug_stats_fd, &debug_state) != 0) {
                fprintf(stderr, "启动捕获调试统计失败\n");
                goto cleanup;
            }
        }
        while (running) {
            int ready = poll(NULL, 0, 1000);

            if (ready < 0 && errno != EINTR)
                break;
            if (capture_debug_mode == CAPTURE_DEBUG_STATS)
                capture_debug_report(debug_stats_fd, &debug_state, 0);
        }
        if (capture_debug_mode == CAPTURE_DEBUG_STATS)
            capture_debug_report(debug_stats_fd, &debug_state, 1);
        if (!running)
            result = 0;
        goto cleanup;
    }
    snprintf(socket_path, sizeof(socket_path), "%s%d.sock",
             REPL_IPC_SOCKET_PREFIX, target_pid);
    unlink(socket_path);
    listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (listen_fd < 0)
        goto cleanup;
    address.sun_family = AF_UNIX;
    snprintf(address.sun_path, sizeof(address.sun_path), "%s", socket_path);
    if (bind(listen_fd, (struct sockaddr *)&address, sizeof(address)) != 0 ||
        listen(listen_fd, 1) != 0) {
        perror("监听主进程 IPC");
        goto cleanup;
    }
    /* 转发器通常以 root 身份启动，而 kvstore 使用普通用户运行。这里放开
     * Unix socket 权限，避免 kvstore 连接时因权限不足失败。socket 路径包含
     * 目标进程 PID，并会在转发器退出时删除。 */
    if (chmod(socket_path, 0666) != 0) {
        perror("设置主进程 IPC 权限");
        goto cleanup;
    }

    while (running) {
        struct pollfd listener = {.fd = listen_fd, .events = POLLIN};
        int ready = poll(&listener, 1, -1);

        if (ready < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (listener.revents & (POLLERR | POLLHUP | POLLNVAL))
            break;
        client_fd = accept(listen_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        (void)serve_client(ring, &state, enabled_fd, stats_fd);
        queue_clear(&state);
        memset(&state, 0, sizeof(state));
        if (replica_fd >= 0) {
            close(replica_fd);
            replica_fd = -1;
        }
        close(client_fd);
        client_fd = -1;
        /* 丢弃禁用捕获前已经进入 ring buffer 的旧会话事件。 */
        (void)ring_buffer__consume(ring);
        queue_clear(&state);
    }
    if (!running)
        result = 0;

cleanup:
    if (enabled_fd >= 0)
        (void)set_capture_flags(enabled_fd, 0);
    free(debug_state.percpu_values);
    queue_clear(&state);
    if (replica_fd >= 0)
        close(replica_fd);
    if (client_fd >= 0)
        close(client_fd);
    if (listen_fd >= 0)
        close(listen_fd);
    if (socket_path[0] != '\0')
        unlink(socket_path);
    if (link != NULL)
        bpf_link__destroy(link);
    if (ring != NULL)
        ring_buffer__free(ring);
    if (object != NULL)
        bpf_object__close(object);
    return result;
}
