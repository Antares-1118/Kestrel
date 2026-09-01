



#include "nty_coroutine.h"
#include "../kvstore.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include "../kvstore.h"
#include "../RESP2/kvs_resp.h"

typedef struct{
	char *buf;
	int capacity;//总容量
	int len;//当前数据长度
}recv_buf_t;

typedef struct {
	int fd;
	int is_replication;
} reader_arg_t;

static msg_alloc_handler kvs_handler;

int slave_fd = -1;

void recv_buf_init(recv_buf_t *recv_buf)
{
    recv_buf->buf = NULL;
    recv_buf->capacity = 0;
    recv_buf->len = 0;
}

void recv_buf_free(recv_buf_t *recv_buf)
{
    if (recv_buf->buf)
    {
        free(recv_buf->buf);
        recv_buf->buf = NULL;
    }
    recv_buf->capacity = 0;
    recv_buf->len = 0;
}

int recv_buf_append(recv_buf_t *recv_buf, const char *tmp_buf, int recv_len){
	if (recv_buf == NULL || tmp_buf == NULL || recv_len <= 0) return -1;
	if (recv_buf->len + recv_len > recv_buf->capacity) {
		int new_capacity = recv_buf->len + recv_len;
		char *new_buf = realloc(recv_buf->buf, (size_t)new_capacity + 1);
		if (new_buf == NULL) return -1;
		recv_buf->buf = new_buf;
		recv_buf->capacity = new_capacity;
	}
	memcpy(recv_buf->buf + recv_buf->len, tmp_buf, (size_t)recv_len);
	recv_buf->len += recv_len;
	recv_buf->buf[recv_buf->len] = '\0';
	return recv_buf->len;
}

static void recv_buf_consume(recv_buf_t *recv_buf, size_t consumed){
	memmove(recv_buf->buf, recv_buf->buf + consumed,
	        (size_t)recv_buf->len - consumed);
	recv_buf->len -= (int)consumed;
	recv_buf->buf[recv_buf->len] = '\0';
}
/*
char* recv_buf_get_line(recv_buf_t *recv_buf){
	if(recv_buf==NULL) return NULL;

	if (recv_buf->buf == NULL || recv_buf->len == 0) return NULL;
	char *p = recv_buf->buf;
	
	while(p < (recv_buf->buf + recv_buf->len)){
		if(*p=='\n'){
			size_t consumed = (size_t)(p - recv_buf->buf) + 1;
			size_t len = consumed - 1;
			if (len > 0 && recv_buf->buf[len - 1] == '\r')
				len--;
			char *msg = mem_alloc(len + 1);
			if(msg==NULL) return NULL;
			memcpy(msg, recv_buf->buf, len);
			msg[len] = '\0';
			memmove(recv_buf->buf, recv_buf->buf + consumed,
			        recv_buf->len - consumed);
			recv_buf->len -= consumed;
			recv_buf->buf[recv_buf->len] = '\0';
			return msg;
		}
		p++;
	}
	return NULL;
}
*/

static int send_all(int fd, const char *buf, size_t len){
	size_t sent = 0;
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

static int is_read_command(resp_request_t *request)
{
	if (request == NULL || request->argc == 0 || request->argv[0] == NULL)
		return 0;

	return strcmp(request->argv[0], "GET") == 0 ||
	       strcmp(request->argv[0], "EXIST") == 0 ||
	       strcmp(request->argv[0], "SGET") == 0 ||
	       strcmp(request->argv[0], "SEXIST") == 0;
}

void server_reader(void *arg) {
	reader_arg_t *reader_arg = arg;
	int fd = reader_arg->fd;
	int is_replication = reader_arg->is_replication;
	free(reader_arg);
	recv_buf_t recv_buf;
	recv_buf_init(&recv_buf);
	int connection_error = 0;

	while (!connection_error) {//接收请求字节流并扩容缓冲区
		char tmp_buf[1024];
		int ret = recv(fd, tmp_buf, sizeof(tmp_buf), 0);
		if (ret <= 0)
			break;
		if (recv_buf_append(&recv_buf, tmp_buf, ret) <= 0) {
			connection_error = 1;
			break;
		}

		while (recv_buf.len > 0) {//处理请求
			resp_request_t request = {0};
			size_t consumed = 0;
			char *response = NULL;
			int status = resp_decode_request(recv_buf.buf,
			                                 (size_t)recv_buf.len,
			                                 &request, &consumed);

			if (status == RESP_INCOMPLETE) {
				resp_request_free(&request);
				break;
			}
			if (status == RESP_INVALID) {
				static const char error[] = "-ERR protocol error\r\n";
				send_all(fd, error, sizeof(error) - 1);
				resp_request_free(&request);
				connection_error = 1;
				break;
			}
			if (consumed == 0 || consumed > (size_t)recv_buf.len) {
				resp_request_free(&request);
				connection_error = 1;
				break;
			}

#if ROLE_MASTER == 0
			if (!is_replication && !is_read_command(&request)) {
				static const char readonly[] = "-READONLY replica\r\n";
				if (send_all(fd, readonly, sizeof(readonly) - 1) != 0)
					connection_error = 1;
				recv_buf_consume(&recv_buf, consumed);
				resp_request_free(&request);
				if (connection_error)
					break;
				continue;
			}
#endif

#if ROLE_MASTER
			if (slave_fd != -1 && !is_read_command(&request)) {
				char *out_buf = NULL;
				size_t out_len = 0;
				if (resp_encode_stream(&request, &out_buf, &out_len) != 0 ||
				    send_all(slave_fd, out_buf, out_len) != 0)
					printf("sync failed\n");
				if (out_buf != NULL)
					mem_free(out_buf);
			}
#endif

			int response_len = execute_request(&request, &response);
			if (response_len < 0 || response == NULL ||
			    send_all(fd, response, (size_t)response_len) != 0)
				connection_error = 1;

			if (response != NULL)
				mem_free(response);
			recv_buf_consume(&recv_buf, consumed);
			resp_request_free(&request);

			if (connection_error)
				break;
		}
	}

	close(fd);
	recv_buf_free(&recv_buf);
}


void server(void *arg) {

	unsigned short port = *(unsigned short *)arg;

	int fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0) return ;

	struct sockaddr_in local, remote;
	local.sin_family = AF_INET;
	local.sin_port = htons(port);
	local.sin_addr.s_addr = INADDR_ANY;
	bind(fd, (struct sockaddr*)&local, sizeof(struct sockaddr_in));

	listen(fd, 20);
	printf("listen port : %d\n", port);


	while (1) {
		socklen_t len = sizeof(struct sockaddr_in);
		int cli_fd = accept(fd, (struct sockaddr*)&remote, &len);
		if (cli_fd < 0)
			continue;

		reader_arg_t *reader_arg = malloc(sizeof(*reader_arg));
		if (reader_arg == NULL) {
			close(cli_fd);
			continue;
		}
		reader_arg->fd = cli_fd;
		reader_arg->is_replication = 0;

		nty_coroutine *read_co;
		if (nty_coroutine_create(&read_co, server_reader, reader_arg) != 0) {
			free(reader_arg);
			close(cli_fd);
		}

	}
	
}

void m_server(void *arg) {

	int node_fds[128] = {-1};

	unsigned short port = *(unsigned short *)arg;

	int fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0) return ;

	struct sockaddr_in local, remote;
	local.sin_family = AF_INET;
	local.sin_port = htons(port);
	local.sin_addr.s_addr = INADDR_ANY;
	bind(fd, (struct sockaddr*)&local, sizeof(struct sockaddr_in));

	listen(fd, 20);
	printf("listen port for slave: %d\n", port);
	while (1) {
		socklen_t len = sizeof(struct sockaddr_in);
		slave_fd = accept(fd, (struct sockaddr*)&remote, &len);
		if(cur_state == STATE_WORK){
			len = strlen(file_path);
			char response[strlen(file_path)];
			strncpy(response, file_path, len);
			int ret = send(slave_fd, response, len, 0);
			ret = recv(slave_fd, response, sizeof(response), 0);
			if(ret == len){
				ret = kvs_psync(slave_fd, log_path, response, 1024);
				if(ret > 0){
					ret = kvs_psync(slave_fd, tmplog_path, response, 1024);
				}
			}

		}
		printf("slave connected: %d\n", slave_fd);
	}
	
}

void s_server(void *arg) {

	unsigned short port = *(unsigned short *)arg;

	int fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0) return ;

	struct sockaddr_in serv;
	serv.sin_family = AF_INET;
	serv.sin_port = htons(port);
	inet_pton(AF_INET, "192.168.175.130", &serv.sin_addr);
	
	int ret = connect(fd, (struct sockaddr*)&serv, sizeof(serv));
	char buf[1024]={0};
	printf("master port : %d\n", port);
	if(ret == 0){
		cur_state = STATE_WORK;
	}
	if(ret==-1){
		perror("connect");
		close(fd);
		return;		
	}
	ret = recv(fd, buf, sizeof(buf), 0);
	if(ret > 0){
		ret = send(fd, buf, sizeof(buf), 0);
	}
	memcpy(file_path, buf, sizeof(buf));

	reader_arg_t *reader_arg = malloc(sizeof(*reader_arg));
	if (reader_arg == NULL) {
		close(fd);
		return;
	}
	reader_arg->fd = fd;
	reader_arg->is_replication = 1;

	nty_coroutine *read_co;
	if (nty_coroutine_create(&read_co, server_reader, reader_arg) != 0) {
		free(reader_arg);
		close(fd);
	}

}


int ntyco_start(int port_1, int port_2, msg_alloc_handler handler) {

	kvs_handler = handler;

	//if(argc != 2) return 0;

	//int port = atoi(argv[1]);
	
	nty_coroutine *co = NULL;
	nty_coroutine *co_ = NULL;
#if ROLE_MASTER
	nty_coroutine_create(&co, server, &port_1);
	nty_coroutine_create(&co_, m_server, &port_2);
#endif

#if ROLE_MASTER==0
	nty_coroutine_create(&co, server, &port_1);
	nty_coroutine_create(&co_, s_server, &port_2);
#endif
	nty_schedule_run();

}

