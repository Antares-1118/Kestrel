



#include "nty_coroutine.h"
#include "../config.h"
#include "../kvstore.h"
#include "../replication/kvs_replication.h"
#include "../RESP2/kvs_resp.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define REPL_TCP_PORT 2003
#define CLIENT_READ_BUFFER_SIZE 8192
#define CLIENT_ARG_CACHE_SIZE 8

typedef struct{
	char *buf;
	int capacity;//总容量
	int offset;//未消费数据起始偏移
	int len;//当前数据长度
}recv_buf_t;//动态扩容缓冲区

typedef struct {
	int fd;
	int is_replication;
} reader_arg_t;//链接类型结构体,用于判断某连接是否来自主从同步服务

static msg_alloc_handler kvs_handler;

int slave_fd = -1;

//========================================动态缓冲区接口↓=====================================================
void recv_buf_init(recv_buf_t *recv_buf)//动态缓冲区定义
{
    recv_buf->buf = NULL;
    recv_buf->capacity = 0;
    recv_buf->offset = 0;
    recv_buf->len = 0;
}

void recv_buf_free(recv_buf_t *recv_buf)//释放缓冲区
{
    if (recv_buf->buf)
    {
        mem_free(recv_buf->buf);
        recv_buf->buf = NULL;
    }
    recv_buf->capacity = 0;
    recv_buf->offset = 0;
    recv_buf->len = 0;
}

int recv_buf_append(recv_buf_t *recv_buf, const char *tmp_buf, int recv_len){//缓冲区扩容
	if (recv_buf == NULL || tmp_buf == NULL || recv_len <= 0) return -1;
	size_t required = (size_t)recv_buf->offset + (size_t)recv_buf->len +
	                  (size_t)recv_len;
	if (required > (size_t)recv_buf->capacity && recv_buf->offset > 0) {
		memmove(recv_buf->buf, recv_buf->buf + recv_buf->offset,
		        (size_t)recv_buf->len);
		recv_buf->offset = 0;
		required = (size_t)recv_buf->len + (size_t)recv_len;
	}
	if (required > (size_t)recv_buf->capacity) {
		//容量不足时按 2 倍增长，减少频繁 realloc 和数据复制。
		int new_capacity = recv_buf->capacity > 0 ? recv_buf->capacity : CLIENT_READ_BUFFER_SIZE;
		while ((size_t)new_capacity < required) {
			if (new_capacity > INT_MAX / 2) {
				new_capacity = required > (size_t)INT_MAX ? 0 : (int)required;
				break;
			}
			new_capacity *= 2;
		}
		if (new_capacity == 0) return -1;
		char *new_buf = mem_realloc(recv_buf->buf, (size_t)new_capacity + 1);
		if (new_buf == NULL) return -1;
		recv_buf->buf = new_buf;
		recv_buf->capacity = new_capacity;
	}
	memcpy(recv_buf->buf + recv_buf->offset + recv_buf->len,
	       tmp_buf, (size_t)recv_len);
	recv_buf->len += recv_len;
	recv_buf->buf[recv_buf->offset + recv_buf->len] = '\0';
	return recv_buf->len;
}

static int recv_buf_reserve(recv_buf_t *recv_buf, int extra)
{
	if (recv_buf == NULL || extra <= 0 || recv_buf->len < 0)
		return -1;

	size_t required = (size_t)recv_buf->offset + (size_t)recv_buf->len +
                  (size_t)extra;
	if (required > (size_t)INT_MAX)
		return -1;
	if (required > (size_t)recv_buf->capacity && recv_buf->offset > 0) {
		memmove(recv_buf->buf, recv_buf->buf + recv_buf->offset,
		        (size_t)recv_buf->len);
		recv_buf->offset = 0;
		required = (size_t)recv_buf->len + (size_t)extra;
	}
	if (required <= (size_t)recv_buf->capacity)
		return 0;

	int new_capacity = recv_buf->capacity > 0
		? recv_buf->capacity : CLIENT_READ_BUFFER_SIZE;
	while ((size_t)new_capacity < required) {
		if (new_capacity > INT_MAX / 2) {
			new_capacity = (int)required;
			break;
		}
		new_capacity *= 2;
	}

	char *new_buf = mem_realloc(recv_buf->buf, (size_t)new_capacity + 1);
	if (new_buf == NULL)
		return -1;
	recv_buf->buf = new_buf;
	recv_buf->capacity = new_capacity;
	return 0;
}

static void recv_buf_consume(recv_buf_t *recv_buf, size_t consumed){//缓冲区消费
	//移除已解析请求,保留缓冲区中尚未处理的粘包数据。
	if (consumed > (size_t)recv_buf->len)
		return;
	recv_buf->offset += (int)consumed;
	recv_buf->len -= (int)consumed;
	if (recv_buf->len == 0) {
		recv_buf->offset = 0;
		recv_buf->buf[0] = '\0';
	} else {
		recv_buf->buf[recv_buf->offset + recv_buf->len] = '\0';
	}
}

static int send_all(int fd, const char *buf, size_t len){//send指定长度
	size_t sent = 0;
	//循环发送直到完整写出,并在信号中断时继续重试。
	while (sent < len) {
		ssize_t ret = send(fd, buf + sent, len - sent, 0);
		if (ret < 0 && errno == EINTR)
			continue;
		if (ret <= 0)
			return -1;
		sent += (size_t)ret;
	}
	return 0;
}
//=========================================动态缓冲区接口↑=====================================================

static int is_read_command(resp_request_t *request)
{
	if (request == NULL || request->argc == 0 || request->argv[0] == NULL)
		return 0;

	//从节点仅允许执行不会修改数据的命令。
	return request->command_id == KVS_CMD_GET ||
	       request->command_id == KVS_CMD_EXIST;
}

/* 稳定的语义 uprobe 挂载点，守护进程会在函数返回前复制 RESP。 */
static void resp_request_set_delimiters(resp_request_t *request, char value)
{
	if (request == NULL || !request->argv_inplace)
		return;
	for (int i = 0; i < request->argc; i++)
		request->argv[i][request->argv_len[i]] = value;
}

//=======================================客户端服务↓===============================================
void server_reader(void *arg) {
	reader_arg_t *reader_arg = arg;
	int fd = reader_arg->fd;
	int is_replication = reader_arg->is_replication;
	mem_free(reader_arg);
	recv_buf_t recv_buf;
	recv_buf_t response_buf;
	response_buffer_t response = {0};
	char *argv_cache[CLIENT_ARG_CACHE_SIZE];
	size_t argv_len_cache[CLIENT_ARG_CACHE_SIZE];
	recv_buf_init(&recv_buf);
	recv_buf_init(&response_buf);
	int connection_error = 0;

	while (!connection_error) {//接收请求字节流并扩容缓冲区
		if (recv_buf_reserve(&recv_buf, CLIENT_READ_BUFFER_SIZE) != 0)
			break;
		int ret = recv(fd, recv_buf.buf + recv_buf.offset + recv_buf.len,
		               (size_t)recv_buf.capacity -
		               (size_t)recv_buf.offset - (size_t)recv_buf.len, 0);
		if (ret <= 0)
			break;
		recv_buf.len += ret;
		recv_buf.buf[recv_buf.offset + recv_buf.len] = '\0';

		while (recv_buf.len > 0) {//处理请求
			resp_request_t request = {0};
			size_t consumed = 0;
			int status = resp_decode_request_inplace_cached(
				recv_buf.buf + recv_buf.offset,
				(size_t)recv_buf.len, &request,
				argv_cache, argv_len_cache, CLIENT_ARG_CACHE_SIZE,
				&consumed);

			if (status == RESP_INCOMPLETE) {
				//当前请求尚未接收完整,保留缓冲区等待下一批数据。
				resp_request_free(&request);
				break;
			}
			if (status == RESP_INVALID) {
				//协议错误后关闭连接,避免在失去帧边界的字节流上继续解析。
				static const char error[] = "-ERR protocol error\r\n";
				if (recv_buf_append(&response_buf, error,
				                    sizeof(error) - 1) <= 0)
					connection_error = 1;
				resp_request_free(&request);
				connection_error = 1;
				break;
			}
			if (consumed == 0 || consumed > (size_t)recv_buf.len) {
				resp_request_free(&request);
				connection_error = 1;
				break;
			}
			request.raw = recv_buf.buf + recv_buf.offset;
			request.raw_len = consumed;
			request.command_id = kvs_identify_command(
				request.argv[0], request.argv_len[0]);

			if(strcmp(g_config.ROLE, "SLAVE")==0){
			//从节点拒绝客户端写请求,但允许主节点复制流写入。
					if (!is_replication && !is_read_command(&request)) {
						static const char readonly[] = "-READONLY replica\r\n";
						if (recv_buf_append(&response_buf, readonly,
						                    sizeof(readonly) - 1) <= 0)
							connection_error = 1;
					resp_request_free(&request);
					recv_buf_consume(&recv_buf, consumed);
					if (connection_error)
						break;
					continue;
				}
			}

			/* 主节点执行成功后的命令，
			 * 后续应写入 RDMA 发送队列；这里保留的 TCP 仅用于普通客户端。 */

			//执行当前完整请求。普通客户端需要响应，复制连接只负责单向回放。
			int response_len = execute_request(&request, &response);
			if (response_len < 0 || response.data == NULL) {
				connection_error = 1;
			} else {
				/* 只有 SET/MOD/DEL 修改存储成功，并且启用持久化时持久化也成功，
				 * 才会返回 +OK。 */
				if (!is_replication && response_len == 5 &&
				    memcmp(response.data, "+OK\r\n", 5) == 0) {
					resp_request_set_delimiters(&request, '\r');
					kvs_repl_commit_raw(recv_buf.buf + recv_buf.offset, consumed);
					resp_request_set_delimiters(&request, '\0');
				}
				if (!is_replication &&
				    recv_buf_append(&response_buf, response.data,
				                    response_len) <= 0)
					connection_error = 1;
				/* 2000 端口上的普通客户端仍然需要命令响应。
				 * 2003 端口是主节点到从节点的单向复制流，不发送 +OK，
				 * 普通客户端响应先拼接，当前接收批次处理完后统一发送。 */
			}

			resp_request_free(&request);
			recv_buf_consume(&recv_buf, consumed);

			if (connection_error)
				break;
		}

		if (response_buf.len > 0) {
			if (send_all(fd, response_buf.buf,
			             (size_t)response_buf.len) != 0)
				connection_error = 1;
			response_buf.len = 0;
		}
	}

	close(fd);
	if (is_replication)
		kvs_replication_notify_disconnect();
	if (response.data != NULL)
		mem_free(response.data);
	recv_buf_free(&recv_buf);
	recv_buf_free(&response_buf);
}

void server(void *arg) {

	unsigned short port = *(unsigned short *)arg;

	int fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0) return ;

	struct sockaddr_in local, remote;
	local.sin_family = AF_INET;
	local.sin_port = htons(port);
	local.sin_addr.s_addr = INADDR_ANY;
	if (bind(fd, (struct sockaddr*)&local, sizeof(struct sockaddr_in)) != 0 ||
	    listen(fd, 20) != 0) {
		perror("client server bind/listen");
		close(fd);
		return;
	}
	//printf("监听端口: %d\n", port);


	while (1) {
		socklen_t len = sizeof(struct sockaddr_in);
		int cli_fd = accept(fd, (struct sockaddr*)&remote, &len);
		if (cli_fd < 0)
			continue;
		int enabled = 1;
		if (setsockopt(cli_fd, IPPROTO_TCP, TCP_NODELAY,
		               &enabled, sizeof(enabled)) != 0) {
			perror("client TCP_NODELAY");
			close(cli_fd);
			continue;
		}

		//每个客户端连接由独立协程持续处理请求流。
		reader_arg_t *reader_arg = mem_alloc(sizeof(*reader_arg));
		if (reader_arg == NULL) {
			close(cli_fd);
			continue;
		}
		reader_arg->fd = cli_fd;
		reader_arg->is_replication = 0;

		nty_coroutine *read_co;
		if (nty_coroutine_create(&read_co, server_reader, reader_arg) != 0) {
			mem_free(reader_arg);
			close(cli_fd);
		}

	}

}
//=======================================客户端服务↑===============================================

//===================================从节点增量同步监听服务↓=======================================

void replication_server(void *arg)
{
	unsigned short port = *(unsigned short *)arg;
	int fd = socket(AF_INET, SOCK_STREAM, 0);
	struct sockaddr_in local = {0};

	if (fd < 0) {
		perror("增量同步 socket");
		return;
	}
	local.sin_family = AF_INET;
	local.sin_port = htons(port);
	local.sin_addr.s_addr = htonl(INADDR_ANY);
	if (bind(fd, (struct sockaddr *)&local, sizeof(local)) != 0 ||
	    listen(fd, 8) != 0) {
		perror("增量同步 bind/listen");
		close(fd);
		return;
	}
	//printf("从节点增量同步监听端口: %u\n", port);
	while (1) {
		struct sockaddr_in remote = {0};
		socklen_t remote_len = sizeof(remote);
		int conn_fd = accept(fd, (struct sockaddr *)&remote, &remote_len);
		reader_arg_t *reader_arg;
		nty_coroutine *reader = NULL;
		if (conn_fd < 0)
			continue;
		reader_arg = mem_alloc(sizeof(*reader_arg));
		if (reader_arg == NULL) {
			close(conn_fd);
			continue;
		}
		reader_arg->fd = conn_fd;
		reader_arg->is_replication = 1;
		//("从节点: 主节点已连接增量同步端口，fd=%d\n", conn_fd);
		if (nty_coroutine_create(&reader, server_reader, reader_arg) != 0) {
			mem_free(reader_arg);
			close(conn_fd);
		}
	}
}
//===================================从节点增量同步监听服务↑=======================================

int ntyco_start(int port_1, int port_2, msg_alloc_handler handler) {

	kvs_handler = handler;

	//if(argc != 2) return 0;

	//int port = atoi(argv[1]);

	nty_coroutine *co = NULL;
	nty_coroutine *repl_co = NULL;
	unsigned short repl_port = g_config.m2s_port;

	if(strcmp(g_config.ROLE, "MASTER")==0){
		// 普通客户端由 NtyCo 协程处理；RDMA CM 在独立线程中运行,避免阻塞整个协程调度器
		nty_coroutine_create(&co, server, &port_1);
		if (kvs_replication_start((unsigned short)port_2, 1) != 0)
			fprintf(stderr, "主节点首次同步线程启动失败\n");
	}

	if(strcmp(g_config.ROLE, "SLAVE")==0){
		//从节点客户端服务和 RDMA 主从连接也分别运行，互不阻塞。
		nty_coroutine_create(&co, server, &port_1);
		//2003 专门接收 eBPF 转发的增量命令,不对普通客户端使用
		nty_coroutine_create(&repl_co, replication_server, &repl_port);
		if (kvs_replication_start((unsigned short)port_2, 0) != 0)
			fprintf(stderr, "从节点首次同步线程启动失败\n");
	}
	nty_schedule_run();
	return 0;
}
