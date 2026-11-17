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
#include "../src/kvstore.h"
#include "../src/RESP2/kvs_resp.h"

#define MAX_MSG_LENGTH 1024
#define RECV_BUFFER_SIZE 8192
#define GET_COUNT      100000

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

    if (ret <= 0)
        return -1;

    buffer->offset = 0;
    buffer->length = (size_t)ret;
    return 0;
}

static int recv_buffer_read(int connfd, recv_buffer_t *buffer,
                            char *msg, size_t length)
{
    size_t received = 0;

    while (received < length) {
        size_t available;
        size_t copy_len;

        if (buffer->offset == buffer->length &&
            recv_buffer_fill(connfd, buffer) != 0)
            return -1;

        available = buffer->length - buffer->offset;
        copy_len = length - received;
        if (copy_len > available)
            copy_len = available;

        memcpy(msg + received, buffer->data + buffer->offset, copy_len);
        buffer->offset += copy_len;
        received += copy_len;
    }

    return (int)received;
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

        if (copy_len > capacity - line_len - 1)
            return -1;

        memcpy(line + line_len, buffer->data + buffer->offset, copy_len);
        buffer->offset += copy_len;
        line_len += copy_len;

        if (newline != NULL) {
            if (line_len < 2 || line[line_len - 2] != '\r')
                return -1;
            line[line_len] = '\0';
            return (int)line_len;
        }
    }

    return -1;
}


/* 接收并校验一条 RESP Bulk String。 */
static int check_get_response(int connfd, recv_buffer_t *buffer,
                              const char *expected)
{
    char line[MAX_MSG_LENGTH];
    char value[MAX_MSG_LENGTH];
    char crlf[2];
    char *end = NULL;
    long bulk_len;

    if (recv_line(connfd, buffer, line, sizeof(line)) < 0 || line[0] != '$')
        return -1;

    errno = 0;
    bulk_len = strtol(line + 1, &end, 10);
    if (errno != 0 || end == line + 1 || bulk_len < 0 ||
        bulk_len >= (long)sizeof(value))
        return -1;

    if (recv_buffer_read(connfd, buffer, value, (size_t)bulk_len) != bulk_len ||
        recv_buffer_read(connfd, buffer, crlf, sizeof(crlf)) !=
            (int)sizeof(crlf) ||
        crlf[0] != '\r' || crlf[1] != '\n')
        return -1;

    value[bulk_len] = '\0';
    return strcmp(value, expected) == 0 ? 0 : -1;
}

static int resp_get(int connfd, recv_buffer_t *buffer,
                    const char *key, const char *expected)
{
    /* 与 save_qps 的 resp_insert_value 一致，直接在栈上构造 RESP。 */
    char encoded[128];
    int encoded_len = snprintf(encoded, sizeof(encoded),
                               "*2\r\n$3\r\nGET\r\n$%zu\r\n%s\r\n",
                               strlen(key), key);
    if (encoded_len < 0 || (size_t)encoded_len >= sizeof(encoded))
        return -1;
    if (send_msg(connfd, encoded, encoded_len) != encoded_len)
        return -1;

    return check_get_response(connfd, buffer, expected);
}

static int get_data_testcase(int connfd)
{
    char key[32];
    char expected[32];
    recv_buffer_t recv_buffer = {0};
    struct timeval tv_begin;
    struct timeval tv_end;

    gettimeofday(&tv_begin, NULL);

    for (int i = 1; i <= GET_COUNT; i++) {
        snprintf(key, sizeof(key), "%06d", i);
        snprintf(expected, sizeof(expected), "user%06d", i);

        if (resp_get(connfd, &recv_buffer, key, expected) != 0) {
            fprintf(stderr,
                    "FAILED at record %d: key=%06d, expected=%s\n",
                    i, i, expected);
            return -1;
        }

        if (i % 10000 == 0) {
            printf("checked %d/%d\n", i, GET_COUNT);
            fflush(stdout);
        }
    }

    gettimeofday(&tv_end, NULL);

    long time_used = TIME_SUB_MS(tv_end, tv_begin);
    if (time_used <= 0)
        time_used = 1;

    printf("get count=%d, time used=%ld ms, qps=%ld\n",
           GET_COUNT, time_used,
           (long)GET_COUNT * 1000L / time_used);

    return 0;
}

int main(int argc, char *argv[])
{
    int connfd;
    int ret;

    if (argc != 3) {
        printf("usage: %s <server-ip> <server-port>\n", argv[0]);
        return -1;
    }

    if (mem_init() != 0)
        return -1;

    connfd = connect_tcp_server(argv[1], (unsigned short)atoi(argv[2]));
    printf("connfd = %d\n", connfd);
    if (connfd < 0) {
        mem_destroy();
        return -1;
    }

    ret = get_data_testcase(connfd);
    close(connfd);
    mem_destroy();

    if (ret == 0)
        printf("PASS: all %d records matched\n", GET_COUNT);
    return ret;
}
