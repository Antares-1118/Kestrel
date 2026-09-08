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
#define INSERT_COUNT   100000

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

int recv_msg(int connfd, char *msg, int length)
{
    int res = recv(connfd, msg, (size_t)length, 0);
    if (res < 0)
        perror("recv");
    return res;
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

/* 仿照 resp_testcase() 编码和收发，但不检查响应内容。 */
static int resp_insert(int connfd, const char *command)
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

    /* 只消费响应，防止 TCP 接收缓冲区塞满。 */
    ret = recv_msg(connfd, response, sizeof(response));
    return ret > 0 ? 0 : -1;
}

static int insert_100k_testcase(int connfd)
{
    char command[64];
    struct timeval tv_begin;
    struct timeval tv_end;

    gettimeofday(&tv_begin, NULL);

    for (int i = 1; i <= INSERT_COUNT; i++) {
        snprintf(command, sizeof(command), "SET %06d user%06d", i, i);

        if (resp_insert(connfd, command) != 0) {
            fprintf(stderr, "send stopped at record %d\n", i);
            return -1;
        }

        if (i % 10000 == 0) {
            printf("sent %d/%d\n", i, INSERT_COUNT);
            fflush(stdout);
        }
    }
    gettimeofday(&tv_end, NULL);

    long time_used = TIME_SUB_MS(tv_end, tv_begin);
    if (time_used <= 0)
        time_used = 1;

    printf("insert count=%d, time used=%ld ms, qps=%ld\n",
           INSERT_COUNT, time_used,
           (long)INSERT_COUNT * 1000L / time_used);

    return 0;
}

int main(int argc, char *argv[])
{
    int connfd;
    int ret;

    if (argc != 3) {
        printf("usage: %s <master-ip> <master-port>\n", argv[0]);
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

    ret = insert_100k_testcase(connfd);

    if (ret == 0) {
        /* 插入完成后执行一次全量保存；这里只消费响应，不校验响应内容。 */
        if (resp_insert(connfd, "SAVE") != 0) {
            fprintf(stderr, "SAVE request failed\n");
            ret = -1;
        } else {
            printf("SAVE request finished\n");
        }
    }

    close(connfd);
    mem_destroy();

    if (ret == 0)
        printf("finished sending %d records\n", INSERT_COUNT);
    return ret;
}
