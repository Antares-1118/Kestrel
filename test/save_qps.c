#define _POSIX_C_SOURCE 200809L
#define INSERT_DATA_NO_MAIN
#include "insert_data.c"
#include <time.h>

#define DEFAULT_BGSAVE_STATUS_FILE "kvs_file.bgsave.status"
#define BGSAVE_POLL_INTERVAL_US 100
#define BGSAVE_TIMEOUT_SECONDS 600

typedef enum {
    MODE_KVSTORE,
    MODE_REDIS_SAVE,
    MODE_REDIS_BGSAVE,
    MODE_ECHO,
    MODE_INSERT
} save_mode_t;

typedef struct {
    uint64_t open_ns;
    uint64_t writer_init_ns;
    uint64_t writer_setup_ns;
    uint64_t buffer_alloc_ns;
    uint64_t ring_init_ns;
    uint64_t crc_init_ns;
    uint64_t serialize_ns;
    uint64_t io_wait_ns;
    uint64_t buffer_wait_ns;
    uint64_t fdatasync_ns;
    uint64_t rename_ns;
    uint64_t writer_destroy_ns;
    uint64_t close_ns;
} save_metrics_t;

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

static int wait_bgsave_complete(const char *status_path,
                                uint64_t *save_time_ns,
                                save_metrics_t *metrics)
{
    struct timeval begin;

    gettimeofday(&begin, NULL);
    for (;;) {
        struct timeval now;
        char status[512];
        FILE *file = fopen(status_path, "r");

        if (file != NULL) {
            if (fgets(status, sizeof(status), file) != NULL) {
                uint64_t start_ns;
                uint64_t finish_ns;

                if (sscanf(status,
                           "SAVED %" SCNu64 " %" SCNu64
                           " %" SCNu64 " %" SCNu64 " %" SCNu64
                           " %" SCNu64 " %" SCNu64 " %" SCNu64
                           " %" SCNu64 " %" SCNu64 " %" SCNu64
                           " %" SCNu64 " %" SCNu64 " %" SCNu64
                           " %" SCNu64,
                           &start_ns, &finish_ns,
                           &metrics->open_ns,
                           &metrics->writer_init_ns,
                           &metrics->writer_setup_ns,
                           &metrics->buffer_alloc_ns,
                           &metrics->ring_init_ns,
                           &metrics->crc_init_ns,
                           &metrics->serialize_ns,
                           &metrics->io_wait_ns,
                           &metrics->buffer_wait_ns,
                           &metrics->fdatasync_ns,
                           &metrics->rename_ns,
                           &metrics->writer_destroy_ns,
                           &metrics->close_ns) == 15) {
                    fclose(file);
                    if (finish_ns < start_ns) {
                        fprintf(stderr, "invalid background SAVE timing\n");
                        return -1;
                    }
                    *save_time_ns = finish_ns - start_ns;
                    return 0;
                }
                if (strcmp(status, "FAILED\n") == 0) {
                    fclose(file);
                    fprintf(stderr, "background SAVE failed\n");
                    return -1;
                }
            }
            fclose(file);
        }

        gettimeofday(&now, NULL);
        if (now.tv_sec - begin.tv_sec >= BGSAVE_TIMEOUT_SECONDS) {
            fprintf(stderr, "background SAVE timed out\n");
            return -1;
        }
        poll_pause();
    }
}

int main(int argc, char *argv[])
{
    recv_buffer_t recv_buffer = {0};
    save_mode_t mode = MODE_KVSTORE;
    save_metrics_t metrics = {0};
    uint64_t port;
    uint64_t record_count;
    uint64_t total_qps;
    uint64_t save_time_ns;
    uint64_t total_time_us;
    const char *status_path;
    const char *server_ip;
    int argument_base = 1;
    int connfd;
    int ret = -1;

    if (argc > 1 && parse_mode(argv[1], &mode) == 0)
        argument_base = 2;
    if (argc < argument_base + 3 || argc > argument_base + 4 ||
        (mode != MODE_KVSTORE && argc != argument_base + 3)) {
        fprintf(stderr, "usage: %s [kvstore|redis-save|redis-bgsave|echo|insert] "
                        "<server-ip> <server-port> <record-count> "
                        "[status-file]\n", argv[0]);
        fprintf(stderr, "record-count: 1000000, 100000, 10000 or 1000; echo accepts any positive count\n");
        return -1;
    }
    server_ip = argv[argument_base];
    status_path = argc == argument_base + 4
                      ? argv[argument_base + 3]
                      : DEFAULT_BGSAVE_STATUS_FILE;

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

    if (mem_init() != 0)
        return -1;

    connfd = connect_tcp_server(server_ip, (unsigned short)port);
    if (connfd < 0)
        goto out_mem;

    /* ECHO 使用原有解析和编码流程，逐条发送并验证回复，不触发保存。 */
    if (mode == MODE_ECHO) {
        uint64_t begin = monotonic_ns();
        if (!begin) goto out_socket;
        for (uint64_t i = 0; i < record_count; ++i) {
            char *payload = NULL;
            if (resp_bulk_command(connfd, &recv_buffer, "ECHO hello", &payload) != 0)
                goto out_socket;
            int matched = strcmp(payload, "hello") == 0;
            mem_free(payload);
            if (!matched) {
                fprintf(stderr, "invalid ECHO response at request %" PRIu64 "\n", i + 1);
                goto out_socket;
            }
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
        char command[64];

        snprintf(command, sizeof(command), "SET %06" PRIu64
                 " user%06" PRIu64, value, value);
        if (resp_insert(connfd, &recv_buffer, command) != 0) {
            fprintf(stderr, "insert stopped at value %" PRIu64 "\n", value);
            goto out_socket;
        }
    }

    if (mode == MODE_INSERT) {
        /* 仅插入模式不发送保存命令，也不访问或删除状态文件。 */
        uint64_t end = monotonic_ns();
        if (!end || end < insert_started_ns) goto out_socket;
        double seconds = (end - insert_started_ns) / 1e9;
        printf("requests=%" PRIu64 ", insert_time=%.6f s, qps=%.3f\n",
               record_count, seconds, seconds > 0 ? record_count / seconds : 0.0);
        ret = 0;
        goto out_socket;
    }

    if (mode == MODE_KVSTORE) {
        if (resp_insert(connfd, &recv_buffer, "SAVE") != 0 ||
            wait_bgsave_complete(status_path, &save_time_ns, &metrics) != 0)
            goto out_socket;
    } else {
        uint64_t start_ns = monotonic_ns();
        const char *command = mode == MODE_REDIS_SAVE ? "SAVE" : "BGSAVE";

        if (start_ns == 0 ||
            resp_insert(connfd, &recv_buffer, command) != 0 ||
            (mode == MODE_REDIS_BGSAVE &&
             wait_redis_bgsave(connfd, &recv_buffer) != 0)) {
            fprintf(stderr, "%s failed after %" PRIu64 " inserts\n",
                    command, record_count);
            goto out_socket;
        }
        save_time_ns = monotonic_ns() - start_ns;
    }

    uint64_t completed_ns = monotonic_ns();
    if (!completed_ns || completed_ns < insert_started_ns) goto out_socket;
    total_time_us = (completed_ns - insert_started_ns) / UINT64_C(1000);
    if (total_time_us == 0)
        total_time_us = 1;
    total_qps = record_count * UINT64_C(1000000) / total_time_us;

    printf("records=%" PRIu64 ", insert_and_save_time=%" PRIu64
           " us, qps=%" PRIu64 "\n",
           record_count, total_time_us, total_qps);
    if (mode == MODE_KVSTORE) {
        uint64_t writer_init_parts_ns = metrics.writer_setup_ns +
                                        metrics.buffer_alloc_ns +
                                        metrics.ring_init_ns +
                                        metrics.crc_init_ns;
        uint64_t writer_init_other_ns =
            metrics.writer_init_ns > writer_init_parts_ns
                ? metrics.writer_init_ns - writer_init_parts_ns : 0;
        uint64_t categorized_ns = metrics.open_ns +
                                  metrics.writer_init_ns +
                                  metrics.serialize_ns +
                                  metrics.io_wait_ns +
                                  metrics.fdatasync_ns +
                                  metrics.rename_ns +
                                  metrics.writer_destroy_ns +
                                  metrics.close_ns;
        uint64_t other_ns = save_time_ns > categorized_ns
                                ? save_time_ns - categorized_ns : 0;

        printf("stages_us: open=%" PRIu64 ", writer_init=%" PRIu64
               ", serialize=%" PRIu64 ", io_wait=%" PRIu64
               ", buffer_wait=%" PRIu64
               ", fsync=%" PRIu64 ", rename=%" PRIu64
               ", writer_destroy=%" PRIu64 ", close=%" PRIu64
               ", other=%" PRIu64 "\n",
               metrics.open_ns / UINT64_C(1000),
               metrics.writer_init_ns / UINT64_C(1000),
               metrics.serialize_ns / UINT64_C(1000),
               metrics.io_wait_ns / UINT64_C(1000),
               metrics.buffer_wait_ns / UINT64_C(1000),
               metrics.fdatasync_ns / UINT64_C(1000),
               metrics.rename_ns / UINT64_C(1000),
               metrics.writer_destroy_ns / UINT64_C(1000),
               metrics.close_ns / UINT64_C(1000),
               other_ns / UINT64_C(1000));
        printf("writer_init_ns: setup=%" PRIu64
               ", buffer_alloc=%" PRIu64 ", ring_init=%" PRIu64
               ", crc_init=%" PRIu64 ", other=%" PRIu64 "\n",
               metrics.writer_setup_ns,
               metrics.buffer_alloc_ns,
               metrics.ring_init_ns,
               metrics.crc_init_ns,
               writer_init_other_ns);
    }

    if (mode == MODE_KVSTORE) {
        remove(status_path);
    }
    ret = 0;

out_socket:
    close(connfd);
out_mem:
    mem_destroy();
    return ret;
}
