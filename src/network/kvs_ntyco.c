



#include "nty_coroutine.h"
#include "../kvstore.h"
#include "../persist/kvs_bgsave.h"
#include "../config.h"
#include "../RESP2/kvs_resp.h"
#include "../replication/fullsync.h"
#include "../replication/incremental.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CLIENT_READ_BUFFER_SIZE 8192

typedef struct{
	char *buf;									//起始地址
	int capacity;								//总容量
	int offset;									//未消费数据起始偏移
	int len;									//当前数据长度
}recv_buf_t;									//动态扩容缓冲区

typedef struct {
	int fd;
	int from_master;
} reader_arg_t;

static msg_alloc_handler kvs_handler;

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

int response_buf_append(recv_buf_t *response_buf, const char *tmp_buf, int recv_len){//缓冲区扩容
	if (response_buf == NULL || tmp_buf == NULL || recv_len <= 0) return -1;
	size_t required = (size_t)response_buf->offset + (size_t)response_buf->len +
	                  (size_t)recv_len;
	if (required > (size_t)response_buf->capacity) {
		//容量不足时按 2 倍增长，减少频繁 realloc 和数据复制。
		int new_capacity = response_buf->capacity > 0 ? response_buf->capacity : CLIENT_READ_BUFFER_SIZE;
		while ((size_t)new_capacity < required) {
			if (new_capacity > INT_MAX / 2) {
				new_capacity = required > (size_t)INT_MAX ? 0 : (int)required;
				break;
			}
			new_capacity *= 2;
		}
		if (new_capacity == 0) return -1;
		char *new_buf = mem_realloc(response_buf->buf, (size_t)new_capacity + 1);
		if (new_buf == NULL) return -1;
		response_buf->buf = new_buf;
		response_buf->capacity = new_capacity;
	}
	memcpy(response_buf->buf + response_buf->offset + response_buf->len,
	       tmp_buf, (size_t)recv_len);
	response_buf->len += recv_len;
	response_buf->buf[response_buf->offset + response_buf->len] = '\0';
	return response_buf->len;
}

static int recv_buf_reserve(recv_buf_t *recv_buf, int extra)							//函数确保缓冲区在已有数据之外，还能容纳至少 extra 字节的新数据；空间不足时扩容
{
	if (recv_buf == NULL || extra <= 0 || recv_buf->len < 0)
		return -1;

	size_t required = (size_t)recv_buf->offset + (size_t)recv_buf->len + (size_t)extra;	// |--已有数据--|offset|--尚未处理的数据(len)--|--新数据(extra)--|
	if (required > (size_t)INT_MAX)
		return -1;
	if (required <= (size_t)recv_buf->capacity)
		return 0;

	int new_capacity = recv_buf->capacity > 0 ? recv_buf->capacity : CLIENT_READ_BUFFER_SIZE;
	while ((size_t)new_capacity < required) {
		if (new_capacity > INT_MAX / 2) {												//扩容
			new_capacity = (int)required;
			break;
		}
		new_capacity *= 2;
	}

	char *new_buf = mem_realloc(recv_buf->buf, (size_t)new_capacity + 1);				//调整已分配内存的大小
	if (new_buf == NULL)
		return -1;
	recv_buf->buf = new_buf;
	recv_buf->capacity = new_capacity;
	return 0;
}

static void recv_buf_consume(recv_buf_t *recv_buf, size_t consumed){					//移除已解析请求,保留缓冲区中尚未处理的粘包数据, consumed 表示已经处理完、需要从接收缓冲区中移除的字节数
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

static int send_all(int fd, const char *buf, size_t len){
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

//=======================================客户端服务↓===============================================
void server_reader(void *arg) {
	reader_arg_t *reader_arg = arg;
	int fd = reader_arg->fd;
	int from_master = reader_arg->from_master;
	mem_free(reader_arg);
	recv_buf_t recv_buf;
	recv_buf_t response_buf;
	response_buffer_t response = {0};
	recv_buf_init(&recv_buf);
	recv_buf_init(&response_buf);
	int connection_error = 0;
	const char *failure_reason = "unknown error";
	int failure_errno = 0;
	int classified = from_master;
	int handed_off = 0;

	while (!connection_error) {//接收请求字节流并扩容缓冲区
		if (recv_buf_reserve(&recv_buf, CLIENT_READ_BUFFER_SIZE) != 0) {
			failure_reason = "receive buffer allocation failed";
			break;
		}
		int ret = recv(fd, recv_buf.buf + recv_buf.offset + recv_buf.len,
		               (size_t)recv_buf.capacity -
		               (size_t)recv_buf.offset - (size_t)recv_buf.len, 0);
		if (ret < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
			continue;
		if (ret <= 0) {
			failure_reason = ret == 0 ? "upstream closed connection" : "receive failed";
			failure_errno = ret < 0 ? errno : 0;
			break;
		}
		recv_buf.len += ret;
		recv_buf.buf[recv_buf.offset + recv_buf.len] = '\0';

		if (!classified) {
			if (recv_buf.buf[0] == KVS_SYNC_ID[0]) {//首字节是"K",判断是否是同步连接
				if (recv_buf.len < 8) continue;
				if (!memcmp(recv_buf.buf, KVS_REPL_ID, 8) &&
				    !strcmp(g_config.role, "slave") &&
				    !strcmp(g_config.replication_mode, "ebpf")) {//从节点判断这是否是ebpf转发连接
					from_master = 1;
					recv_buf_consume(&recv_buf, 8);
				} else {
					if (recv_buf.len == 8 && !memcmp(recv_buf.buf, KVS_SYNC_ID, 8))//主节点判断这是否是从节点发来的首次同步请求
						handed_off = kvs_sync_master(fd);
					break;
				}
			}
			classified = 1;
		}

		while (recv_buf.len > 0) {//处理请求
			resp_request_t request = {0};
			size_t consumed = 0;
			int status = resp_decode_request_inplace(
				recv_buf.buf + recv_buf.offset,
				(size_t)recv_buf.len, &request,
				&consumed);

			if (status == RESP_INCOMPLETE) {
				//当前请求尚未接收完整,保留缓冲区等待下一批数据。
				resp_request_free(&request);
				break;
			}
			if (status == RESP_INVALID) {
				failure_reason = "invalid RESP command or parser allocation failed";
				//协议错误后关闭连接,避免在失去帧边界的字节流上继续解析。
				static const char error[] = "-ERR protocol error\r\n";
				if (response_buf_append(&response_buf, error,
				                    sizeof(error) - 1) <= 0)
					connection_error = 1;
				resp_request_free(&request);
				connection_error = 1;
				break;
			}
			if (consumed == 0 || consumed > (size_t)recv_buf.len) {
				failure_reason = "invalid RESP consumed length";
				resp_request_free(&request);
				connection_error = 1;
				break;
			}
			request.raw = recv_buf.buf + recv_buf.offset;
			request.raw_len = consumed;
			request.from_master = from_master;
			request.command_id = kvs_identify_command(
					request.argv[0], request.argv_len[0]);

			int response_len = kvs_handler(&request, &response);
			if (from_master && request.command_id != KVS_CMD_ECHO &&
			    (response_len != 5 || response.data == NULL || memcmp(response.data, "+OK\r\n", 5))) {
				failure_reason = "incremental command replay failed";
				fprintf(stderr, "replication: replay command_id=%d response=%.*s\n",
				        request.command_id,
				        response_len > 0 ? (response_len < 128 ? response_len : 128) : 0,
				        response.data ? response.data : "");
				connection_error = 1;
			}
			if (response_len < 0 || response.data == NULL) {
				failure_reason = "command handler failed";
				connection_error = 1;
			} else if (response_buf_append(&response_buf, response.data,
			                               response_len) <= 0) {
				failure_reason = "response buffer allocation failed";
				connection_error = 1;
			}

			resp_request_free(&request);
			recv_buf_consume(&recv_buf, consumed);

			if (connection_error)
				break;
		}

		if (response_buf.len > 0) {
			if (send_all(fd, response_buf.buf,
			             (size_t)response_buf.len) != 0) {
				if (!connection_error) {
					failure_reason = "sending replication acknowledgement failed";
					failure_errno = errno;
				}
				connection_error = 1;
			}
			response_buf.len = 0;
		}
	}

	if (!handed_off) close(fd);
	if (response.data != NULL)
		mem_free(response.data);
	recv_buf_free(&recv_buf);
	recv_buf_free(&response_buf);
	if (from_master) {
		fprintf(stderr, "replication: upstream failed: %s", failure_reason);
		if (failure_errno)
			fprintf(stderr, " (errno=%d: %s)", failure_errno, strerror(failure_errno));
		fprintf(stderr, "; restart slave for full resync\n");
		exit(EXIT_FAILURE);
	}
}

void server(void *arg) {//取走客户端连接,为每个客户端连接创建server_reader

	int fd = *(int *)arg;
	struct sockaddr_in remote;
	mem_free(arg);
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
		}//关闭向cli_fd发送时的 Nagle 算法

		//每个客户端连接由独立协程持续处理请求流。
		reader_arg_t *reader_arg = mem_alloc(sizeof(*reader_arg));
		if (reader_arg == NULL) {
			close(cli_fd);
			continue;
		}
		reader_arg->fd = cli_fd;
		reader_arg->from_master = 0;

		nty_coroutine *read_co;
		if (nty_coroutine_create(&read_co, server_reader, reader_arg) != 0) {
			mem_free(reader_arg);
			close(cli_fd);
		}

	}

}
//=======================================客户端服务↑===============================================

int ntyco_start(int port, msg_alloc_handler handler) {

	kvs_handler = handler;

	nty_coroutine *co = NULL;
	struct sockaddr_in local = {0};
	int *listen_fd = mem_alloc(sizeof(*listen_fd));
	int reuse = 1;

	if (listen_fd == NULL)
		return -1;
	*listen_fd = socket(AF_INET, SOCK_STREAM, 0);
	if (*listen_fd < 0) {
		perror("client server socket");
		mem_free(listen_fd);
		return -1;
	}
	//取消端口TIME_WAIT
	if (setsockopt(*listen_fd, SOL_SOCKET, SO_REUSEADDR,
	               &reuse, sizeof(reuse)) != 0) {
		perror("client server SO_REUSEADDR");
		close(*listen_fd);
		mem_free(listen_fd);
		return -1;
	}
	local.sin_family = AF_INET;
	local.sin_port = htons((unsigned short)port);
	local.sin_addr.s_addr = htonl(INADDR_ANY);
	if (bind(*listen_fd, (struct sockaddr *)&local, sizeof(local)) != 0 ||
	    listen(*listen_fd, 20) != 0) {
		perror("client server bind/listen");
		close(*listen_fd);
		mem_free(listen_fd);
		return -1;
	}

	if (kvs_sync_slave_ready() != 0) {//从节点: 如果当前是从节点, 此时全量同步已经完成, 从节点进入监听, 取走并关闭全量同步的master_fd, 向主节点发送首次同步完成的消息, 准备进入增量同步
		close(*listen_fd);
		mem_free(listen_fd);
		return -1;
	}

	if (nty_coroutine_create(&co, server, listen_fd) != 0) {//主/从节点: 启动协程,accpet被监听到的连接,并为其创建server_reader,接收消息
		close(*listen_fd);
		mem_free(listen_fd);
		return -1;
	}
	int master_fd = kvs_repl_take_master_fd();//从节点: 如果master_fd未被关闭(不是ebpf转发模式),则为其创建一个用于network转发接收消息的的协程
	if (master_fd >= 0) {
		reader_arg_t *reader_arg = mem_alloc(sizeof(*reader_arg));
		if (!reader_arg) { close(master_fd); return -1; }
		reader_arg->fd = master_fd;
		reader_arg->from_master = 1;
		if (nty_coroutine_create(&co, server_reader, reader_arg) != 0) {
			mem_free(reader_arg);
			close(master_fd);
			return -1;
		}
	}
	if (kvs_bgsave_reaper_start() != 0) {//启动一个非阻塞式轮询回收bgsave子进程的协程
		fprintf(stderr, "failed to create BGSAVE reaper coroutine\n");
		return -1;
	}
	nty_schedule_run();
	return 0;
}
