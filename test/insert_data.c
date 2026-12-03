#include <string.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdio.h>
#include <arpa/inet.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <errno.h>
#include <inttypes.h>
#include <stdint.h>
#include "../src/kvstore.h"
#include "../src/RESP2/kvs_resp.h"

#define MAX_MSG_LENGTH 1024
#define RECV_BUFFER_SIZE 8192
#define TIME_SUB_MS(tv1, tv2) \
    (((tv1).tv_sec - (tv2).tv_sec) * 1000L + \
     ((tv1).tv_usec - (tv2).tv_usec) / 1000L)

extern int mem_init(void);
extern int mem_destroy(void);

int send_msg(int connfd, char *msg, int length)
{
    int sent = 0;

    while (sent < length) {
        int ret = send(connfd, msg + sent, (size_t)(length - sent), 0);
        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0)
            return -1;
        sent += ret;
    }
    return sent;
}

typedef struct recv_buffer_s {
    char data[RECV_BUFFER_SIZE];
    size_t offset;
    size_t length;
} recv_buffer_t;

static int recv_buffer_fill(int connfd, recv_buffer_t *buffer)
{
    int ret;

    do {
        ret = recv(connfd, buffer->data, sizeof(buffer->data), 0);
    } while (ret < 0 && errno == EINTR);

    if (ret == 0) {
        fprintf(stderr, "server closed the connection\n");
        return -1;
    }
    if (ret < 0) {
        perror("recv failed");
        return -1;
    }

    buffer->offset = 0;
    buffer->length = (size_t)ret;
    return 0;
}

static int recv_line(int connfd, recv_buffer_t *buffer,
                     char *line, size_t capacity)
{
    size_t line_len = 0;

    while (line_len + 1 < capacity) {
        size_t available;
        size_t copy_len;
        char *newline;

        if (buffer->offset == buffer->length &&
            recv_buffer_fill(connfd, buffer) != 0)
            return -1;

        available = buffer->length - buffer->offset;
        newline = memchr(buffer->data + buffer->offset, '\n', available);
        copy_len = newline != NULL
                       ? (size_t)(newline - (buffer->data + buffer->offset)) + 1
                       : available;

        if (copy_len > capacity - line_len - 1) {
            fprintf(stderr, "response line exceeds %zu bytes; received prefix (hex):",
                    capacity - 1);
            size_t preview = available < 64 ? available : 64;
            for (size_t i = 0; i < preview; ++i)
                fprintf(stderr, " %02x", (unsigned char)buffer->data[buffer->offset + i]);
            fprintf(stderr, "\n");
            return -1;
        }

        memcpy(line + line_len, buffer->data + buffer->offset, copy_len);
        buffer->offset += copy_len;
        line_len += copy_len;

        if (newline != NULL) {
            if (line_len < 2 || line[line_len - 2] != '\r') {
                fprintf(stderr, "invalid RESP line (expected CRLF): %.*s",
                        (int)line_len, line);
                return -1;
            }
            line[line_len] = '\0';
            return (int)line_len;
        }
    }

    return -1;
}

int connect_tcp_server(const char *ip, unsigned short port)
{
    int connfd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in serv_addr;

    if (connfd < 0)
        return -1;

    memset(&serv_addr, 0, sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_addr.s_addr = inet_addr(ip);
    serv_addr.sin_port = htons(port);

    if (connect(connfd, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) != 0) {
        perror("Connect failed");
        close(connfd);
        return -1;
    }
    return connfd;
}

/* 编码并发送请求，然后完整读取一条 RESP 简单字符串响应。 */
static int resp_insert(int connfd, recv_buffer_t *buffer, const char *command)
{
    resp_request_t request = {0};
    char *encoded = NULL;
    size_t encoded_len = 0;
    char response[MAX_MSG_LENGTH];
    int ret;

    if (resp_encode_request(command, &request) != 0 ||
        resp_encode_stream(&request, &encoded, &encoded_len) != 0) {
        resp_request_free(&request);
        return -1;
    }

    ret = send_msg(connfd, encoded, (int)encoded_len);
    mem_free(encoded);
    resp_request_free(&request);
    if (ret != (int)encoded_len)
        return -1;

    ret = recv_line(connfd, buffer, response, sizeof(response));
    if (ret < 0) {
        fprintf(stderr, "failed to receive complete response for: %s\n",
                command);
        return -1;
    }

    if (response[0] != '+') {
        fprintf(stderr, "server rejected '%s': %s", command, response);
        return -1;
    }

    return 0;
}

#ifndef INSERT_DATA_NO_MAIN
static int resp_echo(int connfd, recv_buffer_t *buffer, const char *payload)
{
    resp_request_t request = {0};
    char command[64];
    char header[MAX_MSG_LENGTH] = {0};
    char response[MAX_MSG_LENGTH] = {0};
    char *encoded = NULL;
    size_t encoded_len = 0;
    size_t payload_len = strlen(payload);
    int ret = -1;

    snprintf(command, sizeof(command), "ECHO %s", payload);
    if (resp_encode_request(command, &request) != 0 ||
        resp_encode_stream(&request, &encoded, &encoded_len) != 0)
        goto cleanup;
    if (send_msg(connfd, encoded, (int)encoded_len) != (int)encoded_len)
        goto cleanup;

    if (recv_line(connfd, buffer, header, sizeof(header)) < 0 ||
        header[0] != '$' || strtoull(header + 1, NULL, 10) != payload_len) {
        fprintf(stderr, "invalid ECHO header for '%s': %s", payload, header);
        goto cleanup;
    }
    if (recv_line(connfd, buffer, response, sizeof(response)) < 0 ||
        strlen(response) != payload_len + 2 ||
        memcmp(response, payload, payload_len) != 0 ||
        response[payload_len] != '\r' || response[payload_len + 1] != '\n') {
        fprintf(stderr, "invalid ECHO response for '%s'\n", payload);
        goto cleanup;
    }

    ret = 0;

cleanup:
    if (encoded != NULL)
        mem_free(encoded);
    resp_request_free(&request);
    return ret;
}
#endif

static int parse_uint64(const char *text, uint64_t *value)
{
    char *end = NULL;
    unsigned long long parsed;

    if (text[0] == '\0' || text[0] == '-')
        return -1;

    errno = 0;
    parsed = strtoull(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || parsed > UINT64_MAX)
        return -1;

    *value = (uint64_t)parsed;
    return 0;
}

static int resp_insert_value(int connfd, recv_buffer_t *buffer, uint64_t value)
{
    /* uint64_t 最多 20 位；使用栈上缓冲区直接构造 RESP。 */
    char key[21];
    char encoded[128];
    char response[MAX_MSG_LENGTH];

    int key_len = snprintf(key, sizeof(key), "%06" PRIu64, value);
    if (key_len < 0 || (size_t)key_len >= sizeof(key))
        return -1;
    /* 直接构造 RESP，不再解析文本命令或逐条申请编码内存。
     * %06 是最小宽度，超过六位时按实际长度填写 bulk string 头。 */
    int encoded_len = snprintf(encoded, sizeof(encoded),
                               "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n"
                               "$%d\r\nuser%s\r\n",
                               key_len, key, key_len + 4, key);
    if (encoded_len < 0 || (size_t)encoded_len >= sizeof(encoded))
        return -1;
    if (send_msg(connfd, encoded, encoded_len) != encoded_len) {
        fprintf(stderr, "send stopped at value %" PRIu64 "\n", value);
        return -1;
    }
    if (recv_line(connfd, buffer, response, sizeof(response)) < 0) {
        fprintf(stderr, "failed to receive complete response at value %" PRIu64 "\n", value);
        return -1;
    }
    if (response[0] != '+') {
        fprintf(stderr, "server rejected value %" PRIu64 ": %s", value, response);
        return -1;
    }

    return 0;
}

#ifndef INSERT_DATA_NO_MAIN
static int insert_testcase(int connfd, recv_buffer_t *buffer,
                           uint64_t start, uint64_t count)
{
    struct timeval tv_begin;
    struct timeval tv_end;

    gettimeofday(&tv_begin, NULL);

    for (uint64_t offset = 0; offset < count; offset++) {
        uint64_t value = start + offset;

        if (resp_insert_value(connfd, buffer, value) != 0)
            return -1;

        if ((offset + 1) % 10000 == 0 || offset + 1 == count) {
            printf("sent %" PRIu64 "/%" PRIu64 "\n", offset + 1, count);
            fflush(stdout);
        }
    }
    gettimeofday(&tv_end, NULL);

    long time_used = TIME_SUB_MS(tv_end, tv_begin);
    if (time_used <= 0)
        time_used = 1;

    printf("insert start=%" PRIu64 ", count=%" PRIu64
           ", time used=%ld ms, qps=%" PRIu64 "\n",
           start, count, time_used, count * 1000 / (uint64_t)time_used);

    return 0;
}

static int echo_testcase(int connfd, recv_buffer_t *buffer,
                         uint64_t start, uint64_t count)
{
    char payload[32];
    struct timeval tv_begin;
    struct timeval tv_end;

    gettimeofday(&tv_begin, NULL);
    for (uint64_t offset = 0; offset < count; offset++) {
        uint64_t value = start + offset;

        snprintf(payload, sizeof(payload), "user%06" PRIu64, value);
        if (resp_echo(connfd, buffer, payload) != 0) {
            fprintf(stderr, "ECHO stopped at value %" PRIu64 "\n", value);
            return -1;
        }

        if ((offset + 1) % 10000 == 0 || offset + 1 == count) {
            printf("echoed %" PRIu64 "/%" PRIu64 "\n", offset + 1, count);
            fflush(stdout);
        }
    }
    gettimeofday(&tv_end, NULL);

    long time_used = TIME_SUB_MS(tv_end, tv_begin);
    if (time_used <= 0)
        time_used = 1;
    printf("echo start=%" PRIu64 ", count=%" PRIu64
           ", time used=%ld ms, qps=%" PRIu64 "\n",
           start, count, time_used, count * 1000 / (uint64_t)time_used);
    return 0;
}

static int delete_testcase(int connfd, recv_buffer_t *buffer,
                           uint64_t start, uint64_t count)
{
    char command[32];

    for (uint64_t offset = 0; offset < count; offset++) {
        uint64_t value = start + offset;

        snprintf(command, sizeof(command), "DEL %06" PRIu64, value);
        if (resp_insert(connfd, buffer, command) != 0) {
            fprintf(stderr, "delete stopped at value %" PRIu64 "\n", value);
            return -1;
        }

        if ((offset + 1) % 10000 == 0 || offset + 1 == count) {
            printf("deleted %" PRIu64 "/%" PRIu64 "\n", offset + 1, count);
            fflush(stdout);
        }
    }

    return 0;
}

int main(int argc, char *argv[])
{
    int connfd;
    int ret;
    uint64_t start;
    uint64_t count;
    uint64_t port;
    int delete_only;
    int echo_only;
    recv_buffer_t recv_buffer = {0};

    if (argc != 5 && argc != 6) {
        fprintf(stderr,
                "usage: %s <server-ip> <server-port> <start> <count>"
                " [--delete-only|--echo]\n",
                argv[0]);
        return -1;
    }

    delete_only = argc == 6 && strcmp(argv[5], "--delete-only") == 0;
    echo_only = argc == 6 && strcmp(argv[5], "--echo") == 0;
    if (argc == 6 && !delete_only && !echo_only) {
        fprintf(stderr, "unknown option: %s\n", argv[5]);
        return -1;
    }

    if (parse_uint64(argv[2], &port) != 0 || port == 0 || port > 65535) {
        fprintf(stderr, "invalid server port: %s\n", argv[2]);
        return -1;
    }

    if (parse_uint64(argv[3], &start) != 0) {
        fprintf(stderr, "invalid start value: %s\n", argv[3]);
        return -1;
    }

    if (parse_uint64(argv[4], &count) != 0 || count == 0) {
        fprintf(stderr, "invalid insert count: %s\n", argv[4]);
        return -1;
    }

    if (start > UINT64_MAX - (count - 1)) {
        fprintf(stderr, "insert range exceeds uint64_t: start=%" PRIu64
                        ", count=%" PRIu64 "\n",
                start, count);
        return -1;
    }

    if (mem_init() != 0)
        return -1;

    connfd = connect_tcp_server(argv[1], (unsigned short)port);
    printf("connfd = %d\n", connfd);
    if (connfd < 0) {
        mem_destroy();
        return -1;
    }

    if (delete_only)
        ret = delete_testcase(connfd, &recv_buffer, start, count);
    else if (echo_only)
        ret = echo_testcase(connfd, &recv_buffer, start, count);
    else
        ret = insert_testcase(connfd, &recv_buffer, start, count);

    if (ret == 0 && !delete_only && !echo_only) {
        /* 插入完成后执行一次全量保存。 */
        if (resp_insert(connfd, &recv_buffer, "SAVE") != 0) {
            fprintf(stderr, "SAVE request failed\n");
            ret = -1;
        } else {
            printf("SAVE request finished\n");
        }
    }

    close(connfd);
    mem_destroy();

    if (ret == 0)
        printf("finished %s %" PRIu64 " records\n",
               delete_only ? "deleting" : echo_only ? "echoing" : "sending",
               count);
    return ret;
}
#endif
