#define _POSIX_C_SOURCE 200809L
#define INSERT_DATA_NO_MAIN
#include "insert_data.c"
#include <time.h>
#include <glob.h>

#define BGSAVE_POLL_INTERVAL_US 100
#define BGSAVE_TIMEOUT_SECONDS 600

typedef enum {
    MODE_KVSTORE,
    MODE_REDIS_SAVE,
    MODE_REDIS_BGSAVE,
    MODE_ECHO,
    MODE_INSERT
} save_mode_t;

static uint64_t monotonic_ns(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        return 0;
    return (uint64_t)now.tv_sec * UINT64_C(1000000000) +
           (uint64_t)now.tv_nsec;
}

static void poll_pause(void)
{
    struct timespec delay = {
        .tv_sec = BGSAVE_POLL_INTERVAL_US / 1000000,
        .tv_nsec = (BGSAVE_POLL_INTERVAL_US % 1000000) * 1000
    };

    while (nanosleep(&delay, &delay) != 0 && errno == EINTR)
        ;
}

static int recv_exact(int connfd, recv_buffer_t *buffer,
                      char *output, size_t length)
{
    size_t copied = 0;

    while (copied < length) {
        size_t available;
        size_t chunk;

        if (buffer->offset == buffer->length &&
            recv_buffer_fill(connfd, buffer) != 0)
            return -1;
        available = buffer->length - buffer->offset;
        chunk = available < length - copied ? available : length - copied;
        memcpy(output + copied, buffer->data + buffer->offset, chunk);
        buffer->offset += chunk;
        copied += chunk;
    }
    return 0;
}

static int resp_bulk_command(int connfd, recv_buffer_t *buffer,
                             const char *command, char **payload)
{
    resp_request_t request = {0};
    char *encoded = NULL;
    size_t encoded_len = 0;
    char header[MAX_MSG_LENGTH];
    char *end;
    unsigned long long bulk_length;
    char *body = NULL;
    int header_len;
    int result = -1;

    *payload = NULL;
    if (resp_encode_request(command, &request) != 0 ||
        resp_encode_stream(&request, &encoded, &encoded_len) != 0)
        goto cleanup;
    if (send_msg(connfd, encoded, (int)encoded_len) != (int)encoded_len)
        goto cleanup;

    header_len = recv_line(connfd, buffer, header, sizeof(header));
    if (header_len < 4 || header[0] != '$') {
        if (header_len > 0)
            fprintf(stderr, "unexpected '%s' response: %s", command, header);
        goto cleanup;
    }
    header[header_len - 2] = '\0';
    errno = 0;
    bulk_length = strtoull(header + 1, &end, 10);
    if (errno == ERANGE || *end != '\0' || bulk_length > SIZE_MAX - 2)
        goto cleanup;

    body = mem_alloc((size_t)bulk_length + 2);
    if (body == NULL ||
        recv_exact(connfd, buffer, body, (size_t)bulk_length + 2) != 0 ||
        body[bulk_length] != '\r' || body[bulk_length + 1] != '\n')
        goto cleanup;
    body[bulk_length] = '\0';
    *payload = body;
    body = NULL;
    result = 0;

cleanup:
    if (body != NULL)
        mem_free(body);
    if (encoded != NULL)
        mem_free(encoded);
    resp_request_free(&request);
    return result;
}

static int wait_redis_bgsave(int connfd, recv_buffer_t *buffer)
{
    uint64_t begin = monotonic_ns();

    for (;;) {
        char *info = NULL;
        int finished;
        int succeeded;

        if (resp_bulk_command(connfd, buffer, "INFO persistence", &info) != 0)
            return -1;
        finished = strstr(info, "rdb_bgsave_in_progress:0") != NULL;
        succeeded = strstr(info, "rdb_last_bgsave_status:ok") != NULL;
        mem_free(info);

        if (finished)
            return succeeded ? 0 : -1;
        if (begin == 0 || monotonic_ns() - begin >=
                          (uint64_t)BGSAVE_TIMEOUT_SECONDS *
                          UINT64_C(1000000000)) {
            fprintf(stderr, "Redis BGSAVE timed out\n");
            return -1;
        }
        poll_pause();
    }
}

static int parse_mode(const char *text, save_mode_t *mode)
{
    if (strcmp(text, "kvstore") == 0)
        *mode = MODE_KVSTORE;
    else if (strcmp(text, "redis-save") == 0)
        *mode = MODE_REDIS_SAVE;
    else if (strcmp(text, "redis-bgsave") == 0)
        *mode = MODE_REDIS_BGSAVE;
    else if (strcmp(text, "echo") == 0)
        *mode = MODE_ECHO;
    else if (strcmp(text, "insert") == 0)
        *mode = MODE_INSERT;
    else
        return -1;
    return 0;
}

static int valid_record_count(uint64_t count)
{
    return count == UINT64_C(1000000) ||
           count == UINT64_C(100000) ||
           count == UINT64_C(10000) ||
           count == UINT64_C(1000);
}

static int wait_bgsave_complete(const char *path)
{
    uint64_t begin = monotonic_ns();
    if (!begin) return -1;
    for (;;) {
        char status[32];
        FILE *file = fopen(path, "r");
        if (!file) {
            perror(path);
            return -1;
        }
        int read_ok = fgets(status, sizeof(status), file) != NULL;
        fclose(file);
        if (!read_ok) return -1;
        if (!strcmp(status, "SAVED\n")) return 0;
        if (strcmp(status, "RUNNING\n")) {
            fprintf(stderr, "background SAVE failed or invalid status: %s", status);
            return -1;
        }
        uint64_t now = monotonic_ns();
        if (!now || now - begin >= (uint64_t)BGSAVE_TIMEOUT_SECONDS * UINT64_C(1000000000)) {
            fprintf(stderr, "background SAVE timed out\n");
            return -1;
        }
        poll_pause();
    }
}

static int wait_bgsave_auto(const char *path)
{
    if (path) return wait_bgsave_complete(path);

    glob_t matches = {0};
    int rc = glob("*.bgsave.status", GLOB_ERR, NULL, &matches);
    if (rc != 0 && rc != GLOB_NOMATCH) {
        fprintf(stderr, "cannot search current directory for SAVE status\n");
        globfree(&matches);
        return -1;
    }
    rc = glob("../*.bgsave.status", GLOB_ERR | GLOB_APPEND, NULL, &matches);
    if (rc != 0 && rc != GLOB_NOMATCH) {
        fprintf(stderr, "cannot search parent directory for SAVE status\n");
        globfree(&matches);
        return -1;
    }
    if (matches.gl_pathc != 1) {
        fprintf(stderr, "found %zu SAVE status files in current/parent directories; "
                        "specify the server's status-file path\n", matches.gl_pathc);
        for (size_t i = 0; i < matches.gl_pathc; ++i)
            fprintf(stderr, "  %s\n", matches.gl_pathv[i]);
        globfree(&matches);
        return -1;
    }
    rc = wait_bgsave_complete(matches.gl_pathv[0]);
    globfree(&matches);
    return rc;
}

static int resp_echo_direct(int connfd, recv_buffer_t *buffer)
{
    static char request[] =
        "*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n";
    char header[MAX_MSG_LENGTH];
    char response[MAX_MSG_LENGTH];
    char *end = NULL;
    unsigned long long length;

    if (send_msg(connfd, request, sizeof(request) - 1) != (int)(sizeof(request) - 1))
        return -1;
    int header_len = recv_line(connfd, buffer, header, sizeof(header));
    if (header_len < 4 || header[0] != '$')
        return -1;
    header[header_len - 2] = '\0';
    errno = 0;
    length = strtoull(header + 1, &end, 10);
    if (errno || end == header + 1 || *end || length != 5)
        return -1;
    int response_len = recv_line(connfd, buffer, response, sizeof(response));
    return response_len == 7 && !memcmp(response, "hello\r\n", 7) ? 0 : -1;
}

int main(int argc, char *argv[])
{
    recv_buffer_t recv_buffer = {0};
    save_mode_t mode = MODE_KVSTORE;
    uint64_t port;
    uint64_t record_count;
    uint64_t save_interval;
    const char *server_ip;
    const char *status_path = NULL;
    int argument_base = 1;
    int connfd;
    int ret = -1;

    if (argc > 1 && parse_mode(argv[1], &mode) == 0)
        argument_base = 2;
    if (argc != argument_base + 3 &&
        !(mode == MODE_KVSTORE && argc == argument_base + 4)) {
        fprintf(stderr, "usage: %s [kvstore|redis-save|redis-bgsave|echo|insert] "
                        "<server-ip> <server-port> <save-interval> [status-file]\n", argv[0]);
        fprintf(stderr, "save-interval: 1000, 10000, 100000 or 1000000; always insert 1000000 records; echo/insert use this argument as record-count\n");
        return -1;
    }
    server_ip = argv[argument_base];
    if (argc == argument_base + 4) status_path = argv[argument_base + 3];

    if (parse_uint64(argv[argument_base + 1], &port) != 0 ||
        port == 0 || port > 65535) {
        fprintf(stderr, "invalid server port: %s\n", argv[argument_base + 1]);
        return -1;
    }
    if (parse_uint64(argv[argument_base + 2], &record_count) != 0 ||
        (mode == MODE_ECHO ? record_count == 0 : !valid_record_count(record_count))) {
        fprintf(stderr, "invalid record count: %s\n", argv[argument_base + 2]);
        return -1;
    }

    save_interval = record_count;
    if (mode != MODE_ECHO && mode != MODE_INSERT)
        record_count = UINT64_C(1000000);

    if (mem_init() != 0)
        return -1;

    connfd = connect_tcp_server(server_ip, (unsigned short)port);
    if (connfd < 0)
        goto out_mem;

    /* ECHO 直接构造固定 RESP，逐条发送并验证回复，不触发保存。 */
    if (mode == MODE_ECHO) {
        uint64_t begin = monotonic_ns();
        if (!begin) goto out_socket;
        for (uint64_t i = 0; i < record_count; ++i) {
            if (resp_echo_direct(connfd, &recv_buffer) != 0)
                goto out_socket;
        }
        uint64_t end = monotonic_ns();
        if (!end || end < begin) goto out_socket;
        double seconds = (end - begin) / 1e9;
        printf("requests=%" PRIu64 ", echo_time=%.6f s, qps=%.3f\n",
               record_count, seconds, seconds > 0 ? record_count / seconds : 0.0);
        ret = 0;
        goto out_socket;
    }

    /* 从第一条插入前开始计时，insert 模式在最后一条回复后结束。 */
    uint64_t insert_started_ns = monotonic_ns();
    if (!insert_started_ns) goto out_socket;
    for (uint64_t value = 1; value <= record_count; value++) {
        if (resp_insert_value(connfd, &recv_buffer, value) != 0)
            goto out_socket;
        if (mode != MODE_INSERT && value % save_interval == 0) {
        if (mode == MODE_KVSTORE) {
            if (resp_insert(connfd, &recv_buffer, "SAVE") != 0 ||
                wait_bgsave_auto(status_path) != 0)
                goto out_socket;
        } else {
            uint64_t start_ns = monotonic_ns();
            const char *command = mode == MODE_REDIS_SAVE ? "SAVE" : "BGSAVE";
    
            if (start_ns == 0 ||
                resp_insert(connfd, &recv_buffer, command) != 0 ||
                (mode == MODE_REDIS_BGSAVE &&
                 wait_redis_bgsave(connfd, &recv_buffer) != 0)) {
                fprintf(stderr, "%s failed after %" PRIu64 " inserts\n",
                        command, value);
                goto out_socket;
            }
        }
        }
    }

    if (mode == MODE_INSERT) {
        /* 仅插入模式不发送保存命令。 */
        uint64_t end = monotonic_ns();
        if (!end || end < insert_started_ns) goto out_socket;
        double seconds = (end - insert_started_ns) / 1e9;
        printf("requests=%" PRIu64 ", insert_time=%.6f s, qps=%.3f\n",
               record_count, seconds, seconds > 0 ? record_count / seconds : 0.0);
        ret = 0;
        goto out_socket;
    }


    uint64_t completed_ns = monotonic_ns();
    if (!completed_ns || completed_ns < insert_started_ns) goto out_socket;
    double seconds = (completed_ns - insert_started_ns) / 1e9;
    printf("records=%" PRIu64 ", save_interval=%" PRIu64
           ", saves=%" PRIu64 ", insert_and_save_time=%.6f s, qps=%.3f\n",
           record_count, save_interval, record_count / save_interval,
           seconds, seconds > 0 ? record_count / seconds : 0.0);
    ret = 0;
    remove("../kvs_file");
    remove("../kvs_file.bgsave.status");
    remove("/home/hjz/linux_hyper/kvstore/dump.rdb");
out_socket:
    close(connfd);
out_mem:
    mem_destroy();
    return ret;
}
