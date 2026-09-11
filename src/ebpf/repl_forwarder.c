#include <bpf/libbpf.h>

#include <arpa/inet.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "repl_common.h"
#include "../src/RESP2/kvs_resp.h"

static volatile sig_atomic_t running = 1;

static const char *replica_ip;
static unsigned short replica_port;
static int replica_fd = -1;

typedef struct {
    char *data;
    size_t len;
    size_t capacity;
} send_buffer_t;

typedef struct {
    char *data;
    size_t len;
    size_t capacity;
} cb_arg_t;


static int send_buffer_append(send_buffer_t *buffer,
                              const char *data, size_t len)//发送缓冲区动态扩容函数
{
    if (buffer->len + len > buffer->capacity) {
        size_t new_capacity = buffer->capacity == 0 ? 1024 : buffer->capacity;//设置新的缓冲区: 如果数据长度为0,发送缓冲区容量初始设置为1024,否则仍然设置为buffer->capacity
        char *new_data;

        while (new_capacity < buffer->len + len)//如果新的缓冲区长度小于 缓冲区内已有有效数据+数据长度,扩容2倍
            new_capacity *= 2;

        new_data = realloc(buffer->data, new_capacity);//重新分配缓冲区给新数据
        if (new_data == NULL)
            return -1;

        buffer->data = new_data;//修改结构体参数
        buffer->capacity = new_capacity;//修改结构体参数
    }

    memcpy(buffer->data + buffer->len, data, len);//分配完成后,将新数据拷贝至缓冲区
    buffer->len += len;
    return 0;
}

int handle_event(void *arg, void *data, size_t data_size){
    reader_arg_t *reader_arg = arg;
    replica_fd = reader_arg->fd;
    char *encoded = NULL;
    size_t encoded_len = 0;
    const struct repl_event *event = data;
    send_buffer_t send_buffer = {0};

    void(ctx);

    if(data_size != sizeof(*event)){
        return 0;
    }
    printf("捕获命令: pid = %u, command = %s, key = %s, value = %s\n",
        event->pid,
        event->command,
        event->key,
        event->value);
    resp_request_t request;
    resp_encode_request(event->command, &request);
    resp_encode_stream(&request, &encoded, &encoded_len);
    send_buffer_append(&send_buffer, encoded, encoded_len);
    send_all(replica_fd, send_buffer->data, send_buffer->len);
}

