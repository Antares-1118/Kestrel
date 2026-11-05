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

#define REPL_BATCH_MESSAGES 64U
#define REPL_BATCH_BYTES (REPL_BATCH_MESSAGES * REPL_MAX_MESSAGE_SIZE)

struct repl_message {
    char *data;
    size_t len;
    struct repl_message *next;
};

struct forward_state {
    struct repl_message *head;
    struct repl_message *tail;
    int replica_fd;
    int live;
    int failed;
    size_t queued_messages;
    size_t queued_bytes;
    char batch_data[REPL_BATCH_BYTES];
    struct iovec batch_iov[REPL_BATCH_MESSAGES];
    size_t batch_count;
    size_t batch_bytes;
    struct {
        int enabled;
        uint64_t started_ns;
        uint64_t events;
        uint64_t bytes;
        uint64_t bpf_ns;
        uint64_t bpf_max_ns;
        uint64_t ring_ns;
        uint64_t ring_max_ns;
        uint64_t handler_ns;
        uint64_t handler_max_ns;
        uint64_t send_ns;
        uint64_t send_max_ns;
        uint64_t send_calls;
        uint64_t send_messages;
        uint64_t send_syscalls;
    } profile;
};

struct bpf_profile_reader {
    struct repl_bpf_stats *percpu;
    struct repl_bpf_stats previous;
    int cpu_count;
};

static volatile sig_atomic_t running = 1;
static char socket_path[sizeof(((struct sockaddr_un *)0)->sun_path)];

static uint64_t monotonic_ns(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        return 0;
    return (uint64_t)now.tv_sec * 1000000000ULL + (uint64_t)now.tv_nsec;
}

static void update_max(uint64_t *maximum, uint64_t value)
{
    if (value > *maximum)
        *maximum = value;
}

static void handle_signal(int signo)
{
    (void)signo;
    running = 0;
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
    struct kvs_repl_handshake handshake = {
        .magic = htonl(KVS_REPL_HANDSHAKE_MAGIC),
        .type = htonl(KVS_REPL_INCREMENTAL),
    };
    int fd = -1;

    address.sin_family = AF_INET;
    address.sin_port = htons(target->port);
    if (inet_pton(AF_INET, target->ip, &address.sin_addr) != 1)
        return -1;

    for (int retry = 0; retry < 30; retry++) {
        fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd >= 0 &&
            connect(fd, (struct sockaddr *)&address, sizeof(address)) == 0 &&
            send_all(fd, &handshake, sizeof(handshake)) == 0)
            return fd;
        if (fd >= 0)
            close(fd);
        fd = -1;
        usleep(100000);
    }
    return -1;
}

static void queue_clear(struct forward_state *state)
{
    struct repl_message *message = state->head;

    while (message != NULL) {
        struct repl_message *next = message->next;

        free(message->data);
        free(message);
        message = next;
    }
    state->head = NULL;
    state->tail = NULL;
    state->queued_messages = 0;
    state->queued_bytes = 0;
}

static int queue_push(struct forward_state *state, const char *data, size_t len)
{
    struct repl_message *message = calloc(1, sizeof(*message));

    if (message == NULL)
        return -1;
    message->data = malloc(len);
    if (message->data == NULL) {
        free(message);
        return -1;
    }
    memcpy(message->data, data, len);
    message->len = len;
    if (state->tail == NULL)
        state->head = message;
    else
        state->tail->next = message;
    state->tail = message;
    state->queued_messages++;
    state->queued_bytes += len;
    return 0;
}

static int flush_batch(struct forward_state *state)
{
    struct msghdr message = {
        .msg_iov = state->batch_iov,
        .msg_iovlen = state->batch_count,
    };
    uint64_t started_ns = state->profile.enabled ? monotonic_ns() : 0;
    size_t message_count = state->batch_count;

    if (message_count == 0)
        return 0;

    while (message.msg_iovlen != 0) {
        ssize_t sent;

        if (state->profile.enabled)
            state->profile.send_syscalls++;
        sent = sendmsg(state->replica_fd, &message, MSG_NOSIGNAL);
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

    if (state->profile.enabled) {
        uint64_t send_ns = monotonic_ns() - started_ns;

        state->profile.send_ns += send_ns;
        state->profile.send_calls++;
        state->profile.send_messages += message_count;
        update_max(&state->profile.send_max_ns, send_ns);
    }
    state->batch_count = 0;
    state->batch_bytes = 0;
    return 0;
}

static int append_batch(struct forward_state *state, const char *data,
                        size_t len)
{
    struct iovec *iov;

    if (len > REPL_BATCH_BYTES)
        return -1;
    if (state->batch_count == REPL_BATCH_MESSAGES ||
        len > REPL_BATCH_BYTES - state->batch_bytes) {
        if (flush_batch(state) != 0)
            return -1;
    }

    memcpy(state->batch_data + state->batch_bytes, data, len);
    iov = &state->batch_iov[state->batch_count++];
    iov->iov_base = state->batch_data + state->batch_bytes;
    iov->iov_len = len;
    state->batch_bytes += len;
    return 0;
}

static int queue_flush(struct forward_state *state)
{
    uint64_t started_ns = state->profile.enabled ? monotonic_ns() : 0;
    size_t messages = state->queued_messages;
    size_t bytes = state->queued_bytes;

    while (state->head != NULL) {
        struct repl_message *message = state->head;

        if (append_batch(state, message->data, message->len) != 0)
            return -1;
        state->head = message->next;
        if (state->head == NULL)
            state->tail = NULL;
        state->queued_messages--;
        state->queued_bytes -= message->len;
        free(message->data);
        free(message);
    }
    if (flush_batch(state) != 0)
        return -1;
    if (state->profile.enabled && messages != 0) {
        uint64_t elapsed_ns = monotonic_ns() - started_ns;

        fprintf(stderr,
                "REPL_FLUSH messages=%zu bytes=%zu elapsed_ms=%.3f "
                "avg_us=%.3f\n",
                messages, bytes, (double)elapsed_ns / 1000000.0,
                (double)elapsed_ns / (double)messages / 1000.0);
    }
    return 0;
}

static int forward_event(void *context, void *data, size_t data_size)
{
    struct forward_state *state = context;
    const struct repl_event *event = data;
    uint64_t handler_started_ns = 0;
    uint64_t now_ns;
    int result;

    if (data_size != sizeof(*event) || event->len == 0 ||
        event->len > REPL_MAX_MESSAGE_SIZE) {
        state->failed = 1;
        return -1;
    }

    if (state->profile.enabled) {
        handler_started_ns = monotonic_ns();
        state->profile.events++;
        state->profile.bytes += event->len;
        state->profile.bpf_ns += event->bpf_ns;
        update_max(&state->profile.bpf_max_ns, event->bpf_ns);
        if (event->capture_ns != 0 &&
            handler_started_ns >= event->capture_ns + event->bpf_ns) {
            uint64_t ring_ns = handler_started_ns - event->capture_ns -
                               event->bpf_ns;

            state->profile.ring_ns += ring_ns;
            update_max(&state->profile.ring_max_ns, ring_ns);
        }
    }

    if (state->live)
        result = append_batch(state, event->data, event->len);
    else
        result = queue_push(state, event->data, event->len);
    if (result != 0) {
        state->failed = 1;
        return -1;
    }
    if (state->profile.enabled) {
        now_ns = monotonic_ns();
        if (now_ns >= handler_started_ns) {
            uint64_t handler_ns = now_ns - handler_started_ns;

            state->profile.handler_ns += handler_ns;
            update_max(&state->profile.handler_max_ns, handler_ns);
        }
    }
    return 0;
}

static int set_capture(int enabled_fd, uint32_t flags)
{
    uint32_t key = 0;

    return bpf_map_update_elem(enabled_fd, &key, &flags, BPF_ANY);
}

static int read_bpf_stats(int stats_fd, struct bpf_profile_reader *reader,
                          struct repl_bpf_stats *total)
{
    uint32_t key = 0;

    memset(total, 0, sizeof(*total));
    if (bpf_map_lookup_elem(stats_fd, &key, reader->percpu) != 0)
        return -1;
    for (int cpu = 0; cpu < reader->cpu_count; cpu++) {
        total->attempted += reader->percpu[cpu].attempted;
        total->submitted += reader->percpu[cpu].submitted;
        total->ring_full += reader->percpu[cpu].ring_full;
        total->read_errors += reader->percpu[cpu].read_errors;
        total->oversized += reader->percpu[cpu].oversized;
    }
    return 0;
}

static void report_profile(struct forward_state *state, int stats_fd,
                           struct bpf_profile_reader *reader)
{
    struct repl_bpf_stats current;
    uint64_t now_ns;
    uint64_t elapsed_ns;
    uint64_t events;

    if (!state->profile.enabled)
        return;
    now_ns = monotonic_ns();
    elapsed_ns = now_ns - state->profile.started_ns;
    if (elapsed_ns < 1000000000ULL)
        return;
    if (read_bpf_stats(stats_fd, reader, &current) != 0)
        return;

    events = state->profile.events;
    fprintf(stderr,
            "REPL_PROFILE mode=%s rate=%.0f/s events=%llu bytes=%llu "
            "bpf_avg_us=%.3f bpf_max_us=%.3f "
            "ring_avg_us=%.3f ring_max_us=%.3f "
            "handler_avg_us=%.3f handler_max_us=%.3f "
            "sendmsg_avg_us=%.3f sendmsg_max_us=%.3f "
            "send_per_message_us=%.3f batch_avg_messages=%.1f "
            "sendmsg_calls=%llu send_syscalls=%llu "
            "attempted=%llu submitted=%llu ring_full=%llu "
            "read_errors=%llu oversized=%llu queued=%zu/%zuB\n",
            state->live ? "live" : "buffering",
            elapsed_ns == 0 ? 0.0
                            : (double)events * 1000000000.0 / elapsed_ns,
            (unsigned long long)events,
            (unsigned long long)state->profile.bytes,
            events == 0 ? 0.0
                        : (double)state->profile.bpf_ns / events / 1000.0,
            (double)state->profile.bpf_max_ns / 1000.0,
            events == 0 ? 0.0
                        : (double)state->profile.ring_ns / events / 1000.0,
            (double)state->profile.ring_max_ns / 1000.0,
            events == 0 ? 0.0
                        : (double)state->profile.handler_ns / events / 1000.0,
            (double)state->profile.handler_max_ns / 1000.0,
            state->profile.send_calls == 0
                ? 0.0
                : (double)state->profile.send_ns /
                      state->profile.send_calls / 1000.0,
            (double)state->profile.send_max_ns / 1000.0,
            state->profile.send_messages == 0
                ? 0.0
                : (double)state->profile.send_ns /
                      state->profile.send_messages / 1000.0,
            state->profile.send_calls == 0
                ? 0.0
                : (double)state->profile.send_messages /
                      state->profile.send_calls,
            (unsigned long long)state->profile.send_calls,
            (unsigned long long)state->profile.send_syscalls,
            (unsigned long long)(current.attempted - reader->previous.attempted),
            (unsigned long long)(current.submitted - reader->previous.submitted),
            (unsigned long long)(current.ring_full - reader->previous.ring_full),
            (unsigned long long)(current.read_errors - reader->previous.read_errors),
            (unsigned long long)(current.oversized - reader->previous.oversized),
            state->queued_messages, state->queued_bytes);

    reader->previous = current;
    state->profile.started_ns = now_ns;
    state->profile.events = 0;
    state->profile.bytes = 0;
    state->profile.bpf_ns = 0;
    state->profile.bpf_max_ns = 0;
    state->profile.ring_ns = 0;
    state->profile.ring_max_ns = 0;
    state->profile.handler_ns = 0;
    state->profile.handler_max_ns = 0;
    state->profile.send_ns = 0;
    state->profile.send_max_ns = 0;
    state->profile.send_calls = 0;
    state->profile.send_messages = 0;
    state->profile.send_syscalls = 0;
}

static int handle_control(int client_fd, struct forward_state *state,
                          int enabled_fd)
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
        target.ip[sizeof(target.ip) - 1] = '\0';
        state->replica_fd = connect_replica(&target);
        if (state->replica_fd >= 0 &&
            set_capture(enabled_fd,
                        REPL_FLAG_CAPTURE |
                            (state->profile.enabled ? REPL_FLAG_PROFILE : 0)) == 0)
            status.status = 0;
        if (send_all(client_fd, &status, sizeof(status)) != 0 ||
            status.status != 0)
            return -1;
        return 0;
    }

    if (header.type == REPL_IPC_LIVE && header.length == 0) {
        if (state->replica_fd < 0 || queue_flush(state) != 0)
            return -1;
        state->live = 1;
        return 0;
    }
    return -1;
}

static int serve_client(int client_fd, struct ring_buffer *ring,
                        struct forward_state *state, int enabled_fd,
                        int stats_fd, struct bpf_profile_reader *reader)
{
    while (running && !state->failed) {
        struct pollfd fds[3] = {
            {.fd = ring_buffer__epoll_fd(ring), .events = POLLIN},
            {.fd = client_fd, .events = POLLIN},
            {.fd = state->replica_fd, .events = POLLIN},
        };
        int ready = poll(fds, 3, 1);

        if (ready < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        /* BPF 不逐条唤醒；每毫秒批量消费，并在 LIVE 前清空已捕获事件。 */
        if (ring_buffer__consume(ring) < 0)
            break;
        if (flush_batch(state) != 0) {
            state->failed = 1;
            break;
        }
        if (fds[1].revents & POLLIN) {
            if (handle_control(client_fd, state, enabled_fd) != 0)
                break;
        }
        if (fds[1].revents & (POLLERR | POLLHUP | POLLNVAL))
            break;
        if (fds[2].revents & (POLLERR | POLLHUP | POLLNVAL))
            break;
        if (fds[2].revents & POLLIN) {
            char byte;
            ssize_t received = recv(state->replica_fd, &byte, sizeof(byte),
                                    MSG_PEEK | MSG_DONTWAIT);

            if (received == 0 ||
                (received < 0 && errno != EAGAIN && errno != EWOULDBLOCK &&
                 errno != EINTR))
                break;
        }
        report_profile(state, stats_fd, reader);
    }
    report_profile(state, stats_fd, reader);
    (void)set_capture(enabled_fd, 0);
    return state->failed ? -1 : 0;
}

int main(int argc, char **argv)
{
    const char *bpf_path = "src/ebpf/repl_bpf.o";
    struct bpf_object *object = NULL;
    struct bpf_program *program;
    struct bpf_link *link = NULL;
    struct ring_buffer *ring = NULL;
    struct bpf_uprobe_opts options = {0};
    struct sockaddr_un address = {0};
    struct forward_state state = {.replica_fd = -1};
    struct bpf_profile_reader profile_reader = {0};
    char exe_link[64];
    char exe_path[4096];
    char *end;
    long pid_value;
    long offset;
    ssize_t exe_len;
    int events_fd;
    int enabled_fd;
    int stats_fd;
    int listen_fd = -1;
    int profile_enabled;
    int result = 1;

    if (argc < 2 || argc > 3) {
        fprintf(stderr, "用法: %s <kvstore-pid> [repl_bpf.o]\n", argv[0]);
        return 1;
    }
    errno = 0;
    pid_value = strtol(argv[1], &end, 10);
    if (errno != 0 || *end != '\0' || pid_value <= 0)
        return 1;
    if (argc == 3)
        bpf_path = argv[2];
    {
        const char *value = getenv("KVS_REPL_PROFILE");

        profile_enabled = value != NULL && value[0] != '\0' &&
                          strcmp(value, "0") != 0;
        state.profile.enabled = profile_enabled;
        state.profile.started_ns = monotonic_ns();
    }

    snprintf(exe_link, sizeof(exe_link), "/proc/%ld/exe", pid_value);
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
        goto cleanup;
    }
    if (bpf_object__load(object) != 0)
        goto cleanup;
    program = bpf_object__find_program_by_name(object,
                                               "capture_committed_resp");
    events_fd = bpf_object__find_map_fd_by_name(object, "repl_events");
    enabled_fd = bpf_object__find_map_fd_by_name(object, "repl_enabled");
    stats_fd = bpf_object__find_map_fd_by_name(object, "repl_stats");
    if (program == NULL || events_fd < 0 || enabled_fd < 0 || stats_fd < 0)
        goto cleanup;

    if (profile_enabled) {
        profile_reader.cpu_count = libbpf_num_possible_cpus();
        if (profile_reader.cpu_count <= 0)
            goto cleanup;
        profile_reader.percpu = calloc((size_t)profile_reader.cpu_count,
                                       sizeof(*profile_reader.percpu));
        if (profile_reader.percpu == NULL ||
            read_bpf_stats(stats_fd, &profile_reader,
                           &profile_reader.previous) != 0)
            goto cleanup;
    }

    ring = ring_buffer__new(events_fd, forward_event, &state, NULL);
    if (libbpf_get_error(ring)) {
        ring = NULL;
        goto cleanup;
    }
    options.sz = sizeof(options);
    link = bpf_program__attach_uprobe_opts(program, (pid_t)pid_value, exe_path,
                                           (size_t)offset, &options);
    if (libbpf_get_error(link)) {
        link = NULL;
        goto cleanup;
    }

    snprintf(socket_path, sizeof(socket_path), "%s%ld.sock",
             REPL_IPC_SOCKET_PREFIX, pid_value);
    unlink(socket_path);
    listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (listen_fd < 0)
        goto cleanup;
    address.sun_family = AF_UNIX;
    snprintf(address.sun_path, sizeof(address.sun_path), "%s", socket_path);
    if (bind(listen_fd, (struct sockaddr *)&address, sizeof(address)) != 0 ||
        listen(listen_fd, 1) != 0 || chmod(socket_path, 0666) != 0)
        goto cleanup;

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    while (running) {
        struct pollfd listener = {.fd = listen_fd, .events = POLLIN};
        int ready = poll(&listener, 1, 100);
        int client_fd;

        if (ready < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (ready == 0)
            continue;
        client_fd = accept(listen_fd, NULL, NULL);
        if (client_fd < 0)
            continue;
        if (profile_enabled) {
            (void)read_bpf_stats(stats_fd, &profile_reader,
                                 &profile_reader.previous);
            state.profile.started_ns = monotonic_ns();
        }
        (void)serve_client(client_fd, ring, &state, enabled_fd, stats_fd,
                           &profile_reader);
        close(client_fd);
        if (state.replica_fd >= 0)
            close(state.replica_fd);
        queue_clear(&state);
        memset(&state, 0, sizeof(state));
        state.replica_fd = -1;
        state.profile.enabled = profile_enabled;
        state.profile.started_ns = monotonic_ns();
        (void)ring_buffer__consume(ring);
    }
    if (!running)
        result = 0;

cleanup:
    if (listen_fd >= 0)
        close(listen_fd);
    if (socket_path[0] != '\0')
        unlink(socket_path);
    if (state.replica_fd >= 0)
        close(state.replica_fd);
    queue_clear(&state);
    free(profile_reader.percpu);
    if (link != NULL)
        bpf_link__destroy(link);
    if (ring != NULL)
        ring_buffer__free(ring);
    if (object != NULL)
        bpf_object__close(object);
    return result;
}
