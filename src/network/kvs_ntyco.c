



#include "nty_coroutine.h"
#include "../config.h"
#include "../ebpf/repl_ipc.h"
#include "../kvstore.h"
#include "../replication/kvs_replication.h"
#include "../RESP2/kvs_resp.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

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

struct profile_metric {
	uint64_t count;
	uint64_t total_ns;
	uint64_t max_ns;
};

static struct {
	int checked;
	int enabled;
	uint64_t started_ns;
	uint64_t commands;
	struct profile_metric decode;
	struct profile_metric execute;
	struct profile_metric capture;
	struct profile_metric reply;
} server_profile;

static uint64_t server_monotonic_ns(void)
{
	struct timespec now;

	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
		return 0;
	return (uint64_t)now.tv_sec * 1000000000ULL + (uint64_t)now.tv_nsec;
}

static int server_profile_enabled(void)
{
	if (!server_profile.checked) {
		const char *value = getenv("KVS_REPL_PROFILE");

		server_profile.enabled = value != NULL && value[0] != '\0' &&
		                         strcmp(value, "0") != 0;
		server_profile.started_ns = server_monotonic_ns();
		server_profile.checked = 1;
	}
	return server_profile.enabled;
}

static void profile_metric_add(struct profile_metric *metric, uint64_t ns)
{
	metric->count++;
	metric->total_ns += ns;
	if (ns > metric->max_ns)
		metric->max_ns = ns;
}

static double profile_average_us(const struct profile_metric *metric)
{
	return metric->count == 0
		? 0.0 : (double)metric->total_ns / metric->count / 1000.0;
}

static void server_profile_report(void)
{
	uint64_t now_ns;
	uint64_t elapsed_ns;

	if (!server_profile_enabled())
		return;
	now_ns = server_monotonic_ns();
	elapsed_ns = now_ns - server_profile.started_ns;
	if (elapsed_ns < 1000000000ULL)
		return;

	fprintf(stderr,
	        "SERVER_PROFILE rate=%.0f/s commands=%llu "
	        "decode_avg_us=%.3f decode_max_us=%.3f "
	        "execute_avg_us=%.3f execute_max_us=%.3f "
	        "capture_avg_us=%.3f capture_max_us=%.3f capture_calls=%llu "
	        "reply_avg_us=%.3f reply_max_us=%.3f\n",
	        elapsed_ns == 0 ? 0.0
	                        : (double)server_profile.commands *
	                              1000000000.0 / elapsed_ns,
	        (unsigned long long)server_profile.commands,
	        profile_average_us(&server_profile.decode),
	        (double)server_profile.decode.max_ns / 1000.0,
	        profile_average_us(&server_profile.execute),
	        (double)server_profile.execute.max_ns / 1000.0,
	        profile_average_us(&server_profile.capture),
	        (double)server_profile.capture.max_ns / 1000.0,
	        (unsigned long long)server_profile.capture.count,
	        profile_average_us(&server_profile.reply),
	        (double)server_profile.reply.max_ns / 1000.0);

	server_profile.started_ns = now_ns;
	server_profile.commands = 0;
	memset(&server_profile.decode, 0, sizeof(server_profile.decode));
	memset(&server_profile.execute, 0, sizeof(server_profile.execute));
	memset(&server_profile.capture, 0, sizeof(server_profile.capture));
	memset(&server_profile.reply, 0, sizeof(server_profile.reply));
}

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

static int recv_buf_reserve(recv_buf_t *recv_buf, int extra)
{
	if (recv_buf == NULL || extra <= 0 || recv_buf->len < 0)
		return -1;

	size_t required = (size_t)recv_buf->offset + (size_t)recv_buf->len +
                  (size_t)extra;//buffer总容量
	if (required > (size_t)INT_MAX)
		return -1;
	if (required <= (size_t)recv_buf->capacity)
		return 0;

	int new_capacity = recv_buf->capacity > 0 ? recv_buf->capacity : CLIENT_READ_BUFFER_SIZE;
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

static int send_all(int fd, const char *buf, size_t len){//发送指定长度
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
	int close_fd = 1;
	int connection_classified = is_replication;
	int profile = server_profile_enabled();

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
			if (!connection_classified) {
				struct kvs_repl_handshake handshake;

				if (recv_buf.len >= (int)sizeof(handshake)) {
					memcpy(&handshake, recv_buf.buf + recv_buf.offset,
					       sizeof(handshake));
					if (ntohl(handshake.magic) == KVS_REPL_HANDSHAKE_MAGIC) {
						uint32_t type = ntohl(handshake.type);

						recv_buf_consume(&recv_buf, sizeof(handshake));
						connection_classified = 1;
						if (type == KVS_REPL_INCREMENTAL &&
						    strcmp(g_config.ROLE, "SLAVE") == 0) {
							is_replication = 1;
							continue;
						}
						if ((type == KVS_REPL_FULL_RDMA ||
						     type == KVS_REPL_FULL_SENDFILE) &&
						    strcmp(g_config.ROLE, "MASTER") == 0 &&
						    recv_buf.len == 0 &&
						    kvs_replication_accept_full_sync(fd, type) == 0) {
							close_fd = 0;
							connection_error = 1;
							break;
						}
						connection_error = 1;
						break;
					}
					connection_classified = 1;
				} else if ((unsigned char)recv_buf.buf[recv_buf.offset] ==
				           (unsigned char)(KVS_REPL_HANDSHAKE_MAGIC >> 24)) {
					break;
				} else {
					connection_classified = 1;
				}
			}
				resp_request_t request = {0};
				size_t consumed = 0;
				uint64_t decode_started_ns = profile ? server_monotonic_ns() : 0;
				int status = resp_decode_request_inplace_cached(
				recv_buf.buf + recv_buf.offset,
				(size_t)recv_buf.len, &request,
					argv_cache, argv_len_cache, CLIENT_ARG_CACHE_SIZE,
					&consumed);
				if (profile)
					profile_metric_add(&server_profile.decode,
					                   server_monotonic_ns() - decode_started_ns);

			if (status == RESP_INCOMPLETE) {
				//当前请求尚未接收完整,保留缓冲区等待下一批数据。
				resp_request_free(&request);
				break;
			}
			if (status == RESP_INVALID) {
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
				resp_request_free(&request);
				connection_error = 1;
				break;
			}
			request.raw = recv_buf.buf + recv_buf.offset;
			request.raw_len = consumed;
				request.command_id = kvs_identify_command(
					request.argv[0], request.argv_len[0]);
				if (profile)
					server_profile.commands++;

			if(strcmp(g_config.ROLE, "SLAVE")==0){
			//从节点拒绝客户端写请求,但允许主节点复制流写入。
					if (!is_replication && !is_read_command(&request)) {
						static const char readonly[] = "-READONLY replica\r\n";
						if (response_buf_append(&response_buf, readonly,
						                    sizeof(readonly) - 1) <= 0)
							connection_error = 1;
					resp_request_free(&request);
					recv_buf_consume(&recv_buf, consumed);
					if (connection_error)
						break;
					continue;
				}
			}

			//执行当前完整请求。普通客户端需要响应，复制连接只负责单向回放。
				uint64_t execute_started_ns = profile ? server_monotonic_ns() : 0;
				int response_len = execute_request(&request, &response);
				if (profile)
					profile_metric_add(&server_profile.execute,
					                   server_monotonic_ns() - execute_started_ns);
			if (response_len < 0 || response.data == NULL) {
				connection_error = 1;
			} else {
				/* 捕获修改成功的命令以及键已存在的 SET 命令。 */
				if (!is_replication && ((response_len == 5 && memcmp(response.data, "+OK\r\n", 5) == 0) ||
				     (request.command_id == KVS_CMD_SET && response_len == 8 && memcmp(response.data, "+EXIST\r\n", 8) == 0))) {
						resp_request_set_delimiters(&request, '\r');
						kvs_repl_enqueue_raw_resp(recv_buf.buf + recv_buf.offset,
						                          consumed);
						uint64_t capture_started_ns =
							profile ? server_monotonic_ns() : 0;
						kvs_repl_uprobe_commit_point(recv_buf.buf + recv_buf.offset,
						                              consumed);
						if (profile)
							profile_metric_add(
								&server_profile.capture,
								server_monotonic_ns() - capture_started_ns);
					resp_request_set_delimiters(&request, '\0');
				}
				if (!is_replication &&
				    response_buf_append(&response_buf, response.data,
				                    response_len) <= 0)
					connection_error = 1;
				/* 普通客户端仍然需要命令响应。
				 * 同端口上的主从复制流是单向的，不发送 +OK，
				 * 普通客户端响应先拼接，当前接收批次处理完后统一发送。 */
			}

			resp_request_free(&request);
			recv_buf_consume(&recv_buf, consumed);

			if (connection_error)
				break;
		}

			if (response_buf.len > 0) {
				uint64_t reply_started_ns = profile ? server_monotonic_ns() : 0;
				int send_result = send_all(fd, response_buf.buf,
				                           (size_t)response_buf.len);

				if (profile)
					profile_metric_add(&server_profile.reply,
					                   server_monotonic_ns() - reply_started_ns);
				if (send_result != 0)
					connection_error = 1;
				response_buf.len = 0;
			}
			if (profile)
				server_profile_report();
	}

	if (close_fd)
		close(fd);
	if (is_replication)
		kvs_replication_notify_disconnect();
	if (response.data != NULL)
		mem_free(response.data);
	recv_buf_free(&recv_buf);
	recv_buf_free(&response_buf);
}

void server(void *arg) {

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
		reader_arg->is_replication = 0;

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
	/* 监听套接字在协程调度器启动前创建，需要显式启用地址复用，
	 * 否则进程重启时旧连接的等待关闭状态会阻止端口重新绑定。 */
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

	if(strcmp(g_config.ROLE, "MASTER")==0){
		// 普通客户端由 NtyCo 协程处理；RDMA CM 在独立线程中运行,避免阻塞整个协程调度器
		if (nty_coroutine_create(&co, server, listen_fd) != 0) {
			close(*listen_fd);
			mem_free(listen_fd);
			return -1;
		}
		if (kvs_replication_start((unsigned short)port, 1) != 0)
			fprintf(stderr, "主节点首次同步线程启动失败\n");
	}

	if(strcmp(g_config.ROLE, "SLAVE")==0){
		//从节点客户端服务和 RDMA 主从连接也分别运行，互不阻塞。
		if (nty_coroutine_create(&co, server, listen_fd) != 0) {
			close(*listen_fd);
			mem_free(listen_fd);
			return -1;
		}
		if (kvs_replication_start((unsigned short)port, 0) != 0)
			fprintf(stderr, "从节点首次同步线程启动失败\n");
	}
	if (co == NULL) {
		fprintf(stderr, "无效的 ROLE: %s，必须是 MASTER 或 SLAVE\n",
		        g_config.ROLE);
		close(*listen_fd);
		mem_free(listen_fd);
		return -1;
	}
	nty_schedule_run();
	return 0;
}
