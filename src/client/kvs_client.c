#define _POSIX_C_SOURCE 200809L

#include "../RESP2/kvs_resp.h"
#include "../kvstore.h"

#include <arpa/inet.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

typedef struct {
    char *data;
    size_t len;
    size_t capacity;
} send_buffer_t;


static int send_buffer_append(send_buffer_t *buffer,
                              const char *data, size_t len)//发送缓冲区动态扩容函数
{
    if (buffer->len + len > buffer->capacity) {
        size_t new_capacity = buffer->capacity == 0 ? 1024 : buffer->capacity;//设置新的缓冲区: 如果数据长度为0,发送缓冲区容量初始设置为1024,否则仍然设置为buffer->capacity
        char *new_data;

        while (new_capacity < buffer->len + len)//如果新的缓冲区长度小于 缓冲区内已有有效数据+数据长度,扩容2倍
            new_capacity *= 2;

        new_data = mem_realloc(buffer->data, new_capacity);//重新分配缓冲区给新数据
        if (new_data == NULL)
            return -1;

        buffer->data = new_data;//修改结构体参数
        buffer->capacity = new_capacity;//修改结构体参数
    }

    memcpy(buffer->data + buffer->len, data, len);//分配完成后,将新数据拷贝至缓冲区
    buffer->len += len;
    return 0;
}

static int send_all(int fd, const char *buf, size_t len){
//send_all函数,确保buf内期望长度的数据在这个函数的生命周期内发送
    size_t sent = 0;

    while (sent < len) {
        ssize_t ret = send(fd, buf + sent, len - sent, 0);//

        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0)
            return -1;

        sent += (size_t)ret;
    }

    return 0;
}

static int receive_response(FILE *server){
//接收服务器响应并输出
    char *line = NULL;
    size_t capacity = 0;
    ssize_t len = getline(&line, &capacity, server);

    if (len < 0) {
        free(line);
        return -1;
    }

    while (len > 0 && (line[len - 1] == '\r' || line[len - 1] == '\n')) {
    //持续判断line最后一位是否是\r或\n, 如果是, 替换为\0
        line[--len] = '\0';
    }

    if (line[0] == '$') {//判断Bulk String标识, 如果是, 转化为64位有符号长整型, 
        long long bulk_len = strtoll(line + 1, NULL, 10);
        char chunk[4096];

        free(line);

        if (bulk_len < 0) {//处理GET不存在的key的情况:"$-1\r\n"
            puts("nil");
            return 0;
        }

        while (bulk_len > 0) { 
            //如果还有数据, 输出数据, 并更新bulk_len
            size_t need = bulk_len > (long long)sizeof(chunk)? sizeof(chunk) : (size_t)bulk_len;
            if (fread(chunk, 1, need, server) != need)
                return -1;
            fwrite(chunk, 1, need, stdout);
            bulk_len -= (long long)need;
        }

        if (fread(chunk, 1, 2, server) != 2)
            return -1;
        putchar('\n');
        return 0;
    }

    if (line[0] == '-')
    //判断错误标识
        printf("(error) %s\n", line + 1);
    else if (line[0] == '+' || line[0] == ':')
    //判断错误标识Simple String和Integer
        printf("%s\n", line + 1);
    else
    //其它类型
        printf("%s\n", line);

    free(line);
    return 0;
}

static int send_batch(int fd, FILE *server, send_buffer_t *buffer, size_t *command_count){
//批量发送数据,并针对每条命令打印响应
    if (*command_count == 0)
        return 0;

    if (send_all(fd, buffer->data, buffer->len) != 0)//发送数据
        return -1;

    for (size_t i = 0; i < *command_count; i++) {//针对每条命令,打印响应
        printf("[%zu] ", i + 1);//%zu: size_t类型
        fflush(stdout);
        if (receive_response(server) != 0)//接收响应并打印
            return -1;
    }

    buffer->len = 0;
    *command_count = 0;
    return 0;
}

int main(int argc, char **argv){

    struct sockaddr_in address = {0};
    send_buffer_t send_buffer = {0};
    size_t command_count = 0;
    char *line = NULL;
    size_t line_capacity = 0;
    int fd;
    int read_fd;
    FILE *server;

    if (argc != 3) {
        fprintf(stderr, "usage: %s <ip> <port>\n", argv[0]);
        return 1;
    }

    if (mem_init() != 0) {
        fprintf(stderr, "memory pool init failed\n");
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);//忽略SIGPIPE信号, 对端socket关闭时，继续写->报错, 而不是直接被kill
    fd = socket(AF_INET, SOCK_STREAM, 0);
    address.sin_family = AF_INET;
    address.sin_port = htons((unsigned short)atoi(argv[2]));

    if (fd < 0 || inet_pton(AF_INET, argv[1], &address.sin_addr) != 1 ||
        connect(fd, (struct sockaddr *)&address, sizeof(address)) != 0) {
        perror("connect");
        if (fd >= 0)
            close(fd);
        mem_destroy();
        return 1;
    }

    read_fd = dup(fd);
    if (read_fd < 0) {
        perror("dup");
        close(fd);
        mem_destroy();
        return 1;
    }
    server = fdopen(read_fd, "r");//复制与服务端连接的fd
    if (server == NULL) {
        close(read_fd);
        close(fd);
        mem_destroy();
        return 1;
    }

    puts("Enter one command per line. Empty line sends the batch. .quit exits.");

    while (1) {//持续读取用户输入追加到发送缓冲区
        ssize_t line_len;
        resp_request_t request = {0};
        char *encoded = NULL;
        size_t encoded_len = 0;

        printf("kvs[%zu]> ", command_count + 1);
        fflush(stdout);//无换行风格, 需要强制刷新到stdout

        line_len = getline(&line, &line_capacity, stdin);
        if (line_len < 0)
            break;

        while (line_len > 0 &&
               (line[line_len - 1] == '\n' || line[line_len - 1] == '\r')) {
            line[--line_len] = '\0';
        }//去除用户输入末尾的多余的\r\n

        if (strcmp(line, ".quit") == 0)//判断退出
            break;

        if (line_len == 0) {
            //用户输出空行+回车时, 触发send_batch
            if (send_batch(fd, server, &send_buffer, &command_count) != 0) {
                fprintf(stderr, "connection error\n");
                break;
            }
            continue;
        }

        if (resp_encode_request(line, &request) != 0 ||
            resp_encode_stream(&request, &encoded, &encoded_len) != 0)
        {//编码用户命令->request结构体->resp字节流
            fprintf(stderr, "invalid command\n");
            resp_request_free(&request);
            continue;
        }

        if (send_buffer_append(&send_buffer, encoded, encoded_len) != 0) 
        {//缓冲区动态扩容
            fprintf(stderr, "out of memory\n");
            mem_free(encoded);
            resp_request_free(&request);
            break;
        }

        mem_free(encoded);
        resp_request_free(&request);
        command_count++;
    }

    if (command_count > 0){
        send_batch(fd, server, &send_buffer, &command_count);
    }
    
    free(line);
    mem_free(send_buffer.data);
    fclose(server);
    close(fd);
    mem_destroy();
    return 0;
}
