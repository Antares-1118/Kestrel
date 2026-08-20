



#include "nty_coroutine.h"
#include "../kvstore.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include "../kvstore.h"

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

extern int kvs_split_cmd(char *msg, char *cmds[]);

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
	return 0;
}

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

	/* Keep an incomplete TCP frame until the next recv(). */
	return NULL;

}

static int send_all(int fd, const char *buf, size_t len)
{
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

static int is_read_command(const char *cmd)
{
	const char *end;
	size_t len;

	if (cmd == NULL)
		return 0;
	while (*cmd == ' ' || *cmd == '\t')
		cmd++;
	end = cmd;
	while (*end != '\0' && *end != ' ' && *end != '\t')
		end++;
	len = (size_t)(end - cmd);

	return (len == 4 && memcmp(cmd, "SGET", 4) == 0) ||
	       (len == 6 && memcmp(cmd, "SEXIST", 6) == 0);
}

void server_reader(void *arg) {
	reader_arg_t *reader_arg = arg;
	int fd = reader_arg->fd;
	int is_replication = reader_arg->is_replication;
	free(reader_arg);
	recv_buf_t recv_buf;
	recv_buf_init(&recv_buf);

	while (1) {
		char tmp_buf[1024] = {0};
		int ret = recv(fd, tmp_buf, sizeof(tmp_buf), 0);
		if (ret <= 0) {
			if (ret == 0)
				close(fd);
			break;
		}
		if (recv_buf_append(&recv_buf, tmp_buf, ret) != 0)
			break;

		int connection_error = 0;
		char *cmd;
		while ((cmd = recv_buf_get_line(&recv_buf)) != NULL) {
			printf("read from server: %s\n", cmd);

#if ROLE_MASTER
			if (slave_fd != -1 &&
			    (send_all(slave_fd, cmd, strlen(cmd)) != 0 ||
			     send_all(slave_fd, "\r\n", 2) != 0))
				printf("sync failed: %s\n", cmd);
#endif

			char *cmds[KVS_MAX_CMDS] = {0};
			int cmd_count = kvs_split_cmd(cmd, cmds);
			for (int i = 0; i < cmd_count; i++) {
			#if ROLE_MASTER == 0
				if (!is_replication && !is_read_command(cmds[i])) {
					static const char readonly_response[] =
						"READONLY replica\r\n";
					if (send_all(fd, readonly_response,
					             sizeof(readonly_response) - 1) != 0)
						connection_error = 1;
					if (connection_error)
						break;
					continue;
				}
			#endif
				char *response = NULL;
				int cmd_len = strlen(cmds[i]);
				int response_len = kvs_handler(cmds[i], cmd_len, &response);
				if (response_len > 0 &&
				    send_all(fd, response, (size_t)response_len) != 0)
					connection_error = 1;
				if (response != NULL)
					mem_free(response);
				if (connection_error)
					break;
			}
			mem_free(cmd);
			if (connection_error)
				break;
		}
		if (connection_error) {
			close(fd);
			break;
		}
	}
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

void s_server(void *arg) {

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
		char response[1024]={0};
		if(cur_state == STATE_WORK){
			len = strlen(file_path);
			strncpy(response, file_path, len);
			int ret = send(slave_fd, response, len, 0);
			ret = recv(slave_fd, response, sizeof(response), 0);
			if(ret = len){
				ret = kvs_psync(slave_fd, log_path, response, 1024);
				ret = kvs_psync(slave_fd, tmplog_path, response, 1024);
			}

		}
		printf("slave connected: %d\n", slave_fd);
	}
	
}

void m_server(void *arg) {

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
	nty_coroutine_create(&co_, s_server, &port_2);
#endif

#if ROLE_MASTER==0
	nty_coroutine_create(&co, server, &port_1);
	nty_coroutine_create(&co_, m_server, &port_2);
#endif
	nty_schedule_run();

}




