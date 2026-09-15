#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

/* 也可直接修改这两个默认值，命令行参数的优先级更高。 */
#define DEFAULT_PAYLOAD_BYTES  (256U * 1024U)
#define DEFAULT_FRAGMENT_BYTES 4096U
#define SOCKET_TIMEOUT_SECONDS 10
#define RESPONSE_LINE_SIZE     1024

static const char boundary_request[] =
    "*2\r\n$5\r\nEXIST\r\n$37\r\n__long_command_boundary_missing_key__\r\n";

static int parse_size(const char *text, size_t *value)
{
    char *end = NULL;
    unsigned long long parsed;

    if (text == NULL || text[0] == '\0' || text[0] == '-')
        return -1;
    errno = 0;
    parsed = strtoull(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || parsed == 0 ||
        parsed > SIZE_MAX)
        return -1;
    *value = (size_t)parsed;
    return 0;
}

static int connect_tcp_server(const char *ip, unsigned short port)
{
    struct sockaddr_in address = {0};
    struct timeval timeout = {.tv_sec = SOCKET_TIMEOUT_SECONDS};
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
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO,
                   &timeout, sizeof(timeout)) != 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO,
                   &timeout, sizeof(timeout)) != 0) {
        perror("setsockopt timeout");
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
        ssize_t ret = send(fd, data + sent, length - sent, 0);

        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0) {
            if (ret < 0)
                perror("send failed");
            else
                fprintf(stderr, "send returned zero\n");
            return -1;
        }
        sent += (size_t)ret;
    }
    return 0;
}

static int recv_line(int fd, char *line, size_t capacity)
{
    size_t length = 0;

    while (length + 1 < capacity) {
        ssize_t ret = recv(fd, line + length, 1, 0);

        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0) {
            if (ret < 0)
                perror("recv failed");
            else
                fprintf(stderr, "server closed the connection\n");
            return -1;
        }
        length++;
        if (length >= 2 && line[length - 2] == '\r' &&
            line[length - 1] == '\n') {
            line[length] = '\0';
            return 0;
        }
    }

    fprintf(stderr, "response line is too long\n");
    return -1;
}

static int build_long_request(size_t payload_bytes,
                              char **request, size_t *request_length)
{
    char header[64];
    int header_length;
    size_t total;
    char *data;

    header_length = snprintf(header, sizeof(header),
                             "*1\r\n$%zu\r\n", payload_bytes);
    if (header_length < 0 || (size_t)header_length >= sizeof(header) ||
        payload_bytes > SIZE_MAX - (size_t)header_length - 2)
        return -1;

    total = (size_t)header_length + payload_bytes + 2;
    data = malloc(total);
    if (data == NULL)
        return -1;

    memcpy(data, header, (size_t)header_length);
    memset(data + header_length, 'X', payload_bytes);
    memcpy(data + header_length + payload_bytes, "\r\n", 2);

    *request = data;
    *request_length = total;
    return 0;
}

static int run_test(int fd, size_t payload_bytes, size_t fragment_bytes)
{
    static const char expected_long_response[] = "-ERR Wrong CMD!\r\n";
    static const char expected_boundary_response[] = "+NO EXIST\r\n";
    char response[RESPONSE_LINE_SIZE];
    char *long_request = NULL;
    char *sticky_tail = NULL;
    size_t long_length;
    size_t offset = 0;
    size_t fragment_count = 0;
    int ret = -1;

    if (build_long_request(payload_bytes, &long_request, &long_length) != 0) {
        fprintf(stderr, "failed to build long RESP request\n");
        goto cleanup;
    }
    if (fragment_bytes >= long_length) {
        fprintf(stderr,
                "fragment bytes (%zu) must be smaller than request bytes (%zu)\n",
                fragment_bytes, long_length);
        goto cleanup;
    }

    /*
     * 前面的 send 强制制造应用层分片。短暂停顿让服务端有机会在请求
     * 未完整时进入解析路径；TCP 本身不保证保留 send 的边界。
     */
    while (long_length - offset > fragment_bytes) {
        struct timespec pause = {.tv_nsec = 1000 * 1000};

        if (send_all(fd, long_request + offset, fragment_bytes) != 0)
            goto cleanup;
        offset += fragment_bytes;
        fragment_count++;
        nanosleep(&pause, NULL);
    }

    /* 最后一个长请求分片和完整 EXIST 放在同一次 send 中，制造粘包。 */
    {
        size_t tail_length = long_length - offset;
        size_t sticky_length = tail_length + sizeof(boundary_request) - 1;

        sticky_tail = malloc(sticky_length);
        if (sticky_tail == NULL)
            goto cleanup;
        memcpy(sticky_tail, long_request + offset, tail_length);
        memcpy(sticky_tail + tail_length, boundary_request,
               sizeof(boundary_request) - 1);
        if (send_all(fd, sticky_tail, sticky_length) != 0)
            goto cleanup;
        fragment_count++;
    }

    if (recv_line(fd, response, sizeof(response)) != 0)
        goto cleanup;
    if (strcmp(response, expected_long_response) != 0) {
        fprintf(stderr, "unexpected long-command response: %s", response);
        goto cleanup;
    }

    if (recv_line(fd, response, sizeof(response)) != 0)
        goto cleanup;
    if (strcmp(response, expected_boundary_response) != 0) {
        fprintf(stderr, "unexpected sticky EXIST response: %s", response);
        goto cleanup;
    }

    printf("PASS: payload=%zu bytes, RESP request=%zu bytes, fragments=%zu\n",
           payload_bytes, long_length, fragment_count);
    printf("PASS: final fragment and EXIST were sent in the same send buffer\n");
    ret = 0;

cleanup:
    free(sticky_tail);
    free(long_request);
    return ret;
}

int main(int argc, char **argv)
{
    size_t payload_bytes = DEFAULT_PAYLOAD_BYTES;
    size_t fragment_bytes = DEFAULT_FRAGMENT_BYTES;
    size_t parsed_port;
    int fd;
    int ret;

    if (argc != 3 && argc != 5) {
        fprintf(stderr,
                "usage: %s <master-ip> <master-port> "
                "[payload-bytes fragment-bytes]\n",
                argv[0]);
        return 1;
    }
    if (parse_size(argv[2], &parsed_port) != 0 || parsed_port > 65535) {
        fprintf(stderr, "invalid master port: %s\n", argv[2]);
        return 1;
    }
    if (argc == 5 &&
        (parse_size(argv[3], &payload_bytes) != 0 ||
         parse_size(argv[4], &fragment_bytes) != 0)) {
        fprintf(stderr, "payload-bytes and fragment-bytes must be positive\n");
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);
    fd = connect_tcp_server(argv[1], (unsigned short)parsed_port);
    if (fd < 0)
        return 1;

    printf("connected: fd=%d, payload=%zu, fragment=%zu\n",
           fd, payload_bytes, fragment_bytes);
    ret = run_test(fd, payload_bytes, fragment_bytes);
    close(fd);
    return ret == 0 ? 0 : 1;
}
