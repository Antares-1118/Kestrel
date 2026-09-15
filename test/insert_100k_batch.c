#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include "../src/kvstore.h"
#include "../src/RESP2/kvs_resp.h"

/* 修改此宏即可调整每次拼接并一次性发送的命令数。 */
#define BATCH_COMMAND_COUNT 100

#define RESPONSE_BUFFER_SIZE 8192
#define RESPONSE_LINE_SIZE   1024
#define TIME_SUB_MS(tv1, tv2) \
    (((tv1).tv_sec - (tv2).tv_sec) * 1000L + \
     ((tv1).tv_usec - (tv2).tv_usec) / 1000L)

extern int mem_init(void);
extern int mem_destroy(void);

typedef struct {
    char *data;
    size_t length;
    size_t capacity;
} send_buffer_t;

typedef struct {
    char data[RESPONSE_BUFFER_SIZE];
    size_t offset;
    size_t length;
} recv_buffer_t;

typedef struct {
    int fd;
    uint64_t start;
    uint64_t count;
    int status;
} receiver_context_t;

static int parse_uint64(const char *text, uint64_t *value)
{
    char *end = NULL;
    unsigned long long parsed;

    if (text == NULL || text[0] == '\0' || text[0] == '-')
        return -1;

    errno = 0;
    parsed = strtoull(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || parsed > UINT64_MAX)
        return -1;

    *value = (uint64_t)parsed;
    return 0;
}

static int connect_tcp_server(const char *ip, unsigned short port)
{
    struct sockaddr_in address = {0};
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0)
        return -1;

    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &address.sin_addr) != 1) {
        fprintf(stderr, "invalid IPv4 address: %s\n", ip);
        close(fd);
        return -1;
    }
    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) != 0) {
        perror("connect failed");
        close(fd);
        return -1;
    }
    return fd;
}

static int send_all(int fd, const char *data, size_t length)
{
    size_t sent = 0;

    while (sent < length) {
        ssize_t ret = send(fd, data + sent, length - sent, MSG_NOSIGNAL);

        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0) {
            if (ret < 0)
                perror("send failed");
            return -1;
        }
        sent += (size_t)ret;
    }
    return 0;
}

static int send_buffer_append(send_buffer_t *buffer,
                              const char *data, size_t length)
{
    size_t required;

    if (length > SIZE_MAX - buffer->length)
        return -1;
    required = buffer->length + length;

    if (required > buffer->capacity) {
        size_t new_capacity = buffer->capacity == 0 ? 4096 : buffer->capacity;
        char *new_data;

        while (new_capacity < required) {
            if (new_capacity > SIZE_MAX / 2) {
                new_capacity = required;
                break;
            }
            new_capacity *= 2;
        }
        new_data = realloc(buffer->data, new_capacity);
        if (new_data == NULL)
            return -1;
        buffer->data = new_data;
        buffer->capacity = new_capacity;
    }

    memcpy(buffer->data + buffer->length, data, length);
    buffer->length += length;
    return 0;
}

static int recv_buffer_fill(int fd, recv_buffer_t *buffer)
{
    ssize_t ret;

    do {
        ret = recv(fd, buffer->data, sizeof(buffer->data), 0);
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

static int recv_line(int fd, recv_buffer_t *buffer,
                     char *line, size_t capacity)
{
    size_t line_length = 0;

    while (line_length + 1 < capacity) {
        size_t available;
        size_t copy_length;
        char *newline;

        if (buffer->offset == buffer->length &&
            recv_buffer_fill(fd, buffer) != 0)
            return -1;

        available = buffer->length - buffer->offset;
        newline = memchr(buffer->data + buffer->offset, '\n', available);
        copy_length = newline == NULL
                          ? available
                          : (size_t)(newline -
                                     (buffer->data + buffer->offset)) + 1;
        if (copy_length > capacity - line_length - 1)
            return -1;

        memcpy(line + line_length, buffer->data + buffer->offset,
               copy_length);
        buffer->offset += copy_length;
        line_length += copy_length;

        if (newline != NULL) {
            if (line_length < 2 || line[line_length - 2] != '\r')
                return -1;
            line[line_length] = '\0';
            return (int)line_length;
        }
    }
    return -1;
}

static int check_simple_response(int fd, recv_buffer_t *buffer,
                                 uint64_t value)
{
    char response[RESPONSE_LINE_SIZE];

    if (recv_line(fd, buffer, response, sizeof(response)) < 0) {
        fprintf(stderr, "failed to receive response for value %" PRIu64 "\n",
                value);
        return -1;
    }
    if (response[0] != '+') {
        fprintf(stderr, "server rejected value %" PRIu64 ": %s",
                value, response);
        return -1;
    }
    return 0;
}

static void *response_receiver(void *argument)
{
    receiver_context_t *context = argument;
    recv_buffer_t recv_buffer = {0};

    context->status = -1;
    for (uint64_t offset = 0; offset < context->count; offset++) {
        if (check_simple_response(context->fd, &recv_buffer,
                                  context->start + offset) != 0) {
            /* 唤醒可能阻塞在 send() 中的主线程。 */
            shutdown(context->fd, SHUT_RDWR);
            return NULL;
        }
    }

    context->status = 0;
    return NULL;
}

static int append_set_request(send_buffer_t *buffer, uint64_t value)
{
    resp_request_t request = {0};
    char command[64];
    char *encoded = NULL;
    size_t encoded_length = 0;
    int ret = -1;

    snprintf(command, sizeof(command), "SET %06" PRIu64 " user%06" PRIu64,
             value, value);

    if (resp_encode_request(command, &request) != 0 ||
        resp_encode_stream(&request, &encoded, &encoded_length) != 0)
        goto cleanup;
    if (send_buffer_append(buffer, encoded, encoded_length) != 0)
        goto cleanup;

    ret = 0;

cleanup:
    if (encoded != NULL)
        mem_free(encoded);
    resp_request_free(&request);
    return ret;
}

static int insert_batch_testcase(int fd, uint64_t start, uint64_t count)
{
    send_buffer_t send_buffer = {0};
    receiver_context_t receiver_context = {
        .fd = fd,
        .start = start,
        .count = count,
        .status = -1,
    };
    pthread_t receiver_thread;
    struct timeval begin;
    struct timeval end;
    uint64_t completed = 0;
    int receiver_started = 0;
    int ret = -1;
    int thread_ret;

    gettimeofday(&begin, NULL);

    thread_ret = pthread_create(&receiver_thread, NULL, response_receiver,
                                &receiver_context);
    if (thread_ret != 0) {
        fprintf(stderr, "failed to create response receiver: %s\n",
                strerror(thread_ret));
        goto cleanup;
    }
    receiver_started = 1;

    while (completed < count) {
        uint64_t batch_count = count - completed;

        if (batch_count > BATCH_COMMAND_COUNT)
            batch_count = BATCH_COMMAND_COUNT;
        send_buffer.length = 0;

        for (uint64_t i = 0; i < batch_count; i++) {
            if (append_set_request(&send_buffer, start + completed + i) != 0) {
                fprintf(stderr, "failed to encode value %" PRIu64 "\n",
                        start + completed + i);
                goto stop_receiver;
            }
        }

        /* 本批所有 RESP 命令只通过这一次 send_all 发送。 */
        if (send_all(fd, send_buffer.data, send_buffer.length) != 0)
            goto stop_receiver;

        completed += batch_count;
        if (completed % 10000 == 0 || completed == count) {
            printf("sent %" PRIu64 "/%" PRIu64 "\n", completed, count);
            fflush(stdout);
        }
    }

    thread_ret = pthread_join(receiver_thread, NULL);
    receiver_started = 0;
    if (thread_ret != 0) {
        fprintf(stderr, "failed to join response receiver: %s\n",
                strerror(thread_ret));
        goto cleanup;
    }
    if (receiver_context.status != 0)
        goto cleanup;

    gettimeofday(&end, NULL);
    {
        long time_used = TIME_SUB_MS(end, begin);

        if (time_used <= 0)
            time_used = 1;
        printf("batch insert start=%" PRIu64 ", count=%" PRIu64
               ", commands/send=%d, time used=%ld ms, qps=%" PRIu64 "\n",
               start, count, BATCH_COMMAND_COUNT, time_used,
               count * 1000 / (uint64_t)time_used);
    }
    ret = 0;
    goto cleanup;

stop_receiver:
    shutdown(fd, SHUT_RDWR);

cleanup:
    if (receiver_started) {
        thread_ret = pthread_join(receiver_thread, NULL);
        if (thread_ret != 0)
            fprintf(stderr, "failed to join response receiver: %s\n",
                    strerror(thread_ret));
    }
    free(send_buffer.data);
    return ret;
}

int main(int argc, char **argv)
{
    uint64_t start;
    uint64_t count;
    uint64_t port;
    int fd;
    int ret;

    if (argc != 5) {
        fprintf(stderr,
                "usage: %s <master-ip> <master-port> <start> <count>\n",
                argv[0]);
        return 1;
    }
    if (BATCH_COMMAND_COUNT <= 0) {
        fprintf(stderr, "BATCH_COMMAND_COUNT must be greater than zero\n");
        return 1;
    }
    if (parse_uint64(argv[2], &port) != 0 || port == 0 || port > 65535) {
        fprintf(stderr, "invalid master port: %s\n", argv[2]);
        return 1;
    }
    if (parse_uint64(argv[3], &start) != 0) {
        fprintf(stderr, "invalid start value: %s\n", argv[3]);
        return 1;
    }
    if (parse_uint64(argv[4], &count) != 0 || count == 0) {
        fprintf(stderr, "invalid insert count: %s\n", argv[4]);
        return 1;
    }
    if (start > UINT64_MAX - (count - 1)) {
        fprintf(stderr, "insert range exceeds uint64_t\n");
        return 1;
    }
    if (mem_init() != 0) {
        fprintf(stderr, "memory pool init failed\n");
        return 1;
    }

    fd = connect_tcp_server(argv[1], (unsigned short)port);
    printf("connfd = %d\n", fd);
    if (fd < 0) {
        mem_destroy();
        return 1;
    }

    ret = insert_batch_testcase(fd, start, count);

    close(fd);
    mem_destroy();
    if (ret == 0)
        printf("finished sending %" PRIu64 " records in batches\n", count);
    return ret == 0 ? 0 : 1;
}
