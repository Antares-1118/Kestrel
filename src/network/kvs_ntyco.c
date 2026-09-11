



#include "nty_coroutine.h"
#include "../kvstore.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include "../kvstore.h"
#include "../RESP2/kvs_resp.h"
#include "../config.h"
#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>
#include <pthread.h>
#include "kvs_sync.h"
#include <bpf/libbpf.h>
#include <arpa/inet.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <bpf/bpf.h>

#include "../ebpf/repl_common.h"
#define QP_DEPTH 16
#define CQ_DEPTH 16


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

typedef struct {
    uint64_t remote_va;
    uint32_t remote_rkey;
} RdmaInfo;

/* 主节点通过 SEND 只发送元数据，真正的快照内容由从节点 RDMA READ。 */
typedef struct {
	uint64_t remote_addr;
	uint32_t remote_rkey;
	uint32_t data_len;
} snapshot_info_t;

typedef struct {
	uint32_t ok;
} snapshot_ack_t;

/*
 * RDMA 连接上下文。
 *
 * 这里先只保存建立 QP 所必须的三个对象。后续真正发送快照时，
 * 还需要在这个结构中加入内存注册(MR)、发送/接收缓冲区以及 CQ
 * 轮询线程。本版本的目标是先把 QP 按正确流程连接起来，避免
 * “两端各自 create_qp 但彼此没有连接”的问题。
 */
typedef struct {
	struct rdma_event_channel *ec;
	struct rdma_cm_id *id;
	struct ibv_pd *pd;
	struct ibv_cq *cq;
} rdma_conn_t;

static int rdma_setup_qp(rdma_conn_t *conn)
{
	struct ibv_qp_init_attr attr;

	if (conn == NULL || conn->id == NULL || conn->id->verbs == NULL)
		return -1;

	conn->pd = ibv_alloc_pd(conn->id->verbs);
	if (conn->pd == NULL) {
		perror("ibv_alloc_pd");
		return -1;
	}

	conn->cq = ibv_create_cq(conn->id->verbs, CQ_DEPTH, NULL, NULL, 0);
	if (conn->cq == NULL) {
		perror("ibv_create_cq");
		ibv_dealloc_pd(conn->pd);
		conn->pd = NULL;
		return -1;
	}

	memset(&attr, 0, sizeof(attr));
	attr.send_cq = conn->cq;
	attr.recv_cq = conn->cq;
	attr.qp_type = IBV_QPT_RC;
	attr.cap.max_send_wr = QP_DEPTH;
	attr.cap.max_recv_wr = QP_DEPTH;
	attr.cap.max_send_sge = 1;
	attr.cap.max_recv_sge = 1;

	/* 使用 rdma_cm 创建 QP。CM 会负责 RESET/INIT/RTR/RTS 状态迁移，
	 * 不再需要手工交换 QPN、PSN、LID/GID。 */
	if (rdma_create_qp(conn->id, conn->pd, &attr) != 0) {
		perror("rdma_create_qp");
		ibv_destroy_cq(conn->cq);
		ibv_dealloc_pd(conn->pd);
		conn->cq = NULL;
		conn->pd = NULL;
		return -1;
	}
	return 0;
}

static void rdma_conn_cleanup(rdma_conn_t *conn)
{
	if (conn == NULL)
		return;
	if (conn->id != NULL) {
		/* rdma_create_qp() 创建的 QP 必须先销毁，否则 destroy_id
		 * 可能因为连接资源仍在使用而失败。 */
		if (conn->id->qp != NULL)
			rdma_destroy_qp(conn->id);
		rdma_destroy_id(conn->id);
		conn->id = NULL;
	}
	if (conn->cq != NULL) {
		ibv_destroy_cq(conn->cq);
		conn->cq = NULL;
	}
	if (conn->pd != NULL) {
		ibv_dealloc_pd(conn->pd);
		conn->pd = NULL;
	}
	if (conn->ec != NULL) {
		rdma_destroy_event_channel(conn->ec);
		conn->ec = NULL;
	}
}

static int rdma_next_event(rdma_conn_t *conn, enum rdma_cm_event_type expected)
{
	struct rdma_cm_event *event = NULL;
	int ret;

	ret = rdma_get_cm_event(conn->ec, &event);
	if (ret != 0)
		return -1;
	if (event->event != expected) {
		fprintf(stderr, "RDMA CM event error: got %s, expected %s\n",
			rdma_event_str(event->event), rdma_event_str(expected));
		rdma_ack_cm_event(event);
		return -1;
	}
	rdma_ack_cm_event(event);
	return 0;
}

/* 等待一次 RDMA 操作完成。RDMA 的发送/读取都是异步的，
 * 只有 CQ 返回 SUCCESS 后，缓冲区内容才可以安全使用或释放。 */
static int rdma_wait_cq(struct ibv_cq *cq)
{
	struct ibv_wc wc;
	int n;
	do {
		n = ibv_poll_cq(cq, 1, &wc);
	} while (n == 0);
	return (n < 0 || wc.status != IBV_WC_SUCCESS) ? -1 : 0;
}

static int rdma_post_recv(rdma_conn_t *conn, void *buf, size_t len,
						struct ibv_mr **mr_out)
{
	struct ibv_mr *mr;
	struct ibv_sge sge = {0};
	struct ibv_recv_wr wr = {0}, *bad = NULL;
	if (len == 0) return -1;
	mr = ibv_reg_mr(conn->pd, buf, len, IBV_ACCESS_LOCAL_WRITE);
	if (mr == NULL) return -1;
	sge.addr = (uintptr_t)buf;
	sge.length = (uint32_t)len;
	sge.lkey = mr->lkey;
	wr.wr_id = (uintptr_t)buf;
	wr.sg_list = &sge;
	wr.num_sge = 1;
	if (ibv_post_recv(conn->id->qp, &wr, &bad) != 0) {
		ibv_dereg_mr(mr);
		return -1;
	}
	*mr_out = mr;
	return 0;
}

static int rdma_send(rdma_conn_t *conn, void *buf, size_t len)
{
	struct ibv_mr *mr;
	struct ibv_sge sge = {0};
	struct ibv_send_wr wr = {0}, *bad = NULL;
	int ret;
	mr = ibv_reg_mr(conn->pd, buf, len, 0);
	if (mr == NULL) return -1;
	sge.addr = (uintptr_t)buf;
	sge.length = (uint32_t)len;
	sge.lkey = mr->lkey;
	wr.wr_id = (uintptr_t)buf;
	wr.opcode = IBV_WR_SEND;
	wr.send_flags = IBV_SEND_SIGNALED;
	wr.sg_list = &sge;
	wr.num_sge = 1;
	ret = ibv_post_send(conn->id->qp, &wr, &bad);
	if (ret == 0) ret = rdma_wait_cq(conn->cq);
	ibv_dereg_mr(mr);
	return ret;
}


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
		//容量不足时扩展到恰好能容纳本次接收数据的大小。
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
	//移除已解析请求,保留缓冲区中尚未处理的粘包数据。
	memmove(recv_buf->buf, recv_buf->buf + consumed,
	        (size_t)recv_buf->len - consumed);
	recv_buf->len -= (int)consumed;
	recv_buf->buf[recv_buf->len] = '\0';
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

static int is_read_command(resp_request_t *request)
{
	if (request == NULL || request->argc == 0 || request->argv[0] == NULL)
		return 0;

	//从节点仅允许执行不会修改数据的命令。
	return strcmp(request->argv[0], "GET") == 0 ||
	       strcmp(request->argv[0], "EXIST") == 0;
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
				//当前请求尚未接收完整,保留缓冲区等待下一批数据。
				resp_request_free(&request);
				break;
			}
			if (status == RESP_INVALID) {
				//协议错误后关闭连接,避免在失去帧边界的字节流上继续解析。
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

			if(strcmp(g_config.ROLE, "SLAVE")==0){
			//从节点拒绝客户端写请求,但允许主节点复制流写入。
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
			}

			/* 主节点执行成功后的命令，
			 * 后续应写入 RDMA 发送队列；这里保留的 TCP 仅用于普通客户端。 */

			//执行当前完整请求并将结果全部返回客户端。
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

void server_sender(void *arg) {
	reader_arg_t *reader_arg = arg;
	int fd = reader_arg->fd;
	int is_replication = reader_arg->is_replication;
	free(reader_arg);
	int exit_code;

	const char *kvstore_path;
	int master_pid;
	struct bpf_object *object = NULL;
	struct bpf_program *program = NULL;
	struct bpf_link *link = NULL;
	struct ring_buffer *ring = NULL;
	int events_fd;

	master_pid = getpid();
	kvstore_path = g_config.file_path;
	int connection_error = 0;


	object = bpf_object__open_file("ebpf/repl.bpf.o", NULL);
	if(libbpf_get_error(object)){
		printf("打开repl.bpf.o失败\n");
		object = NULL;
		goto cleanup;
	}
	if(bpf_object__load(object) != 0){
		printf("加载eBPF程序失败\n");	
		goto cleanup;	
	}
	program = bpf_object__find_program_by_name(object, "capture_write_command");

	if(program == NULL){
		printf("找不到capture_write_command\n");
		goto cleanup;
	}
	/*指定被挂载函数和主节点pid*/
	LIBBPF_OPTS(bpf_uprobe_opts, options, .retprobe = false, .func_name = "execute_request");

	link = bpf_program__attach_uprobe_opts(program, master_pid, kvstore_path, 0, &options);
	if(libbpf_get_error(link)){
		printf("挂载execute_request uprobe失败\n");
		link = NULL;

		goto cleanup;		
	}

	if(events_fd < 0){
		printf("找不到 events map\n");
		goto cleanup;			
	}
	ring = ring_buffer__new(events_fd, handle_event, arg, NULL);

	if(ring == NULL){
		printf("创建ringbuff失败\n");
		goto cleanup;			
	}		
	
	while (!connection_error) {//接收请求字节流并扩容缓冲区
		int ret = ring_buffer__poll(ring, 100);
		if(ret == -EINTR)
			continue;
		if(ret < 0){
			printf("读取ringbuffer失败""%d\n", ret);
			break;		
		}
	}
	exit_code = 0;

cleanup:
	if (reader_arg->fd >= 0)
	close(reader_arg->fd);

	ring_buffer__free(ring);
	bpf_link__destroy(link);
	bpf_object__close(object);

	return exit_code;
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

		//每个客户端连接由独立协程持续处理请求流。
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

/*
 * 主节点 RDMA 服务：监听一个从节点并建立 RC QP。
 *
 * 整个握手只使用 RDMA CM，不再创建 TCP socket，也不再通过 TCP
 * 交换 QPN/LID/GID。rdma_accept() 成功后，CM 会把双方 QP 自动推进
 * 到可通信状态；收到 ESTABLISHED 才表示 QP 真正连好。
 */
void m_server(void *arg)
{
	unsigned short port = *(unsigned short *)arg;
	struct rdma_event_channel *ec = NULL;
	struct rdma_cm_id *listen_id = NULL;
	struct rdma_cm_event *event = NULL;
	rdma_conn_t conn = {0};
	struct sockaddr_in addr = {0};
	struct sockaddr_in remote = {0};
	struct rdma_conn_param param = {0};

	ec = rdma_create_event_channel();
	if (ec == NULL) { perror("rdma_create_event_channel"); return; }
	if (rdma_create_id(ec, &listen_id, NULL, RDMA_PS_TCP) != 0) {
		perror("rdma_create_id");
		goto cleanup;
	}

	addr.sin_family = AF_INET;
	addr.sin_port = htons(port);
	addr.sin_addr.s_addr = htonl(INADDR_ANY);
	if (rdma_bind_addr(listen_id, (struct sockaddr *)&addr) != 0) {
		perror("rdma_bind_addr");
		goto cleanup;
	}
	if (rdma_listen(listen_id, 8) != 0) {
		perror("rdma_listen");
		goto cleanup;
	}
	printf("主节点 RDMA 监听端口: %u\n", port);

	/* 等待从节点发来的连接请求。event->id 是新连接专用 id，
	 * listen_id 仍然只是监听器，两者不能混用。 */
	if (rdma_get_cm_event(ec, &event) != 0) {
		perror("rdma_get_cm_event");
		goto cleanup;
	}
	if (event->event != RDMA_CM_EVENT_CONNECT_REQUEST) {
		fprintf(stderr, "RDMA 事件错误: %s\n", rdma_event_str(event->event));
		rdma_ack_cm_event(event);
		event = NULL;
		goto cleanup;
	}
	conn.ec = ec;
	conn.id = event->id;
	if (rdma_setup_qp(&conn) != 0) {
		rdma_ack_cm_event(event);
		event = NULL;
		goto cleanup;
	}

	param.initiator_depth = 1;      /* 允许从节点发起一个 RDMA Read */
	param.responder_resources = 1;  /* 为对端 RDMA Read 保留一个资源 */
	param.retry_count = 7;
	param.rnr_retry_count = 7;      /* 对端尚未投递 RECV 时持续重试 */
	if (rdma_accept(conn.id, &param) != 0) {
		perror("rdma_accept");
		rdma_ack_cm_event(event);
		event = NULL;
		goto cleanup;
	}
	rdma_ack_cm_event(event);
	event = NULL;

	if (rdma_next_event(&conn, RDMA_CM_EVENT_ESTABLISHED) != 0)
		goto cleanup;
	printf("主节点: RDMA QP 已连接\n");

	/* 首次同步：先准备 ACK 接收缓冲区，避免从节点发送 ACK 时没有
	 * 已投递的 RECV；然后把快照元数据 SEND 给从节点。 */
	snapshot_ack_t ack = {0};
	struct ibv_mr *ack_mr = NULL;
	if (rdma_post_recv(&conn, &ack, sizeof(ack), &ack_mr) != 0)
		goto cleanup;

	void *inst = NULL;
	if (strcmp(g_config.ENGINE, "ARRAY") == 0) inst = &global_array;
	else if (strcmp(g_config.ENGINE, "RBTREE") == 0) inst = &global_rbtree;
	else if (strcmp(g_config.ENGINE, "HASH") == 0) inst = &global_hash;
	else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) inst = &global_skiptable;
	char *snapshot = NULL;
	size_t snapshot_len = 0;
	if (inst == NULL || kvs_rdma_rdb_create(inst, &snapshot, &snapshot_len) != 0 ||
	    snapshot_len > UINT32_MAX)
		goto sync_cleanup;

	struct ibv_mr *snapshot_mr = NULL;
	/* 空数据库没有内容可读，此时只发送 data_len=0 的元数据，
	 * 不能调用 ibv_reg_mr 注册一个 0 字节缓冲区。 */
	if (snapshot_len != 0) {
		snapshot_mr = ibv_reg_mr(conn.pd, snapshot, snapshot_len,
				IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
		if (snapshot_mr == NULL)
			goto sync_cleanup;
	}
	snapshot_info_t info = {
		.remote_addr = snapshot_mr == NULL ? 0 : (uint64_t)snapshot_mr->addr,
		.remote_rkey = snapshot_mr == NULL ? 0 : snapshot_mr->rkey,
		.data_len = (uint32_t)snapshot_len
	};
	printf("主节点: 发送首次快照，大小=%zu 字节\n", snapshot_len);
	if (rdma_send(&conn, &info, sizeof(info)) != 0)
		goto snapshot_cleanup;
	/* 等待从节点完成 RDMA READ 后的 ACK，确保此时不能释放 MR。 */
	if (rdma_wait_cq(conn.cq) == 0)
		printf("主节点: 从节点已完成首次同步\n");

	/* 同步完成后建立tcp链接进行增量同步 */
	int sockfd = socket(AF_INET, SOCK_STREAM, 0);
	if(bind(sockfd, (struct sockaddr*)&addr, sizeof(addr)) < 0){
		printf("bind\n");
		goto cleanup;
	}
	if(listen(sockfd, 5)<0){
		printf("listen\n");
		goto cleanup;
	}
	printf("listen for slave on: %d\n", htons(port));

	while(1){
		socklen_t len = sizeof(struct sockaddr_in);
		int slave_fd = accept(sockfd, (struct sockaddr*)&remote, &len);
		if (slave_fd < 0)
			continue;

		//每个客户端连接由独立协程持续处理请求流。
		reader_arg_t *reader_arg = malloc(sizeof(*reader_arg));
		if (reader_arg == NULL) {
			close(slave_fd);
			continue;
		}
		reader_arg->fd = slave_fd;
		reader_arg->is_replication = 1;

		nty_coroutine *read_co;
		if (nty_coroutine_create(&read_co, server_reader, reader_arg) != 0) {
			free(reader_arg);
			close(slave_fd);
		}		
	}


snapshot_cleanup:
	if (snapshot_mr != NULL) ibv_dereg_mr(snapshot_mr);
sync_cleanup:
	if (snapshot != NULL) free(snapshot);
	if (ack_mr != NULL) ibv_dereg_mr(ack_mr);

cleanup:
	/* conn 和监听器共用 ec，所以这里手工释放，避免重复释放 ec。 */
	if (conn.id != NULL) {
		if (conn.id->qp != NULL) rdma_destroy_qp(conn.id);
		rdma_destroy_id(conn.id);
	}
	if (conn.cq != NULL) ibv_destroy_cq(conn.cq);
	if (conn.pd != NULL) ibv_dealloc_pd(conn.pd);
	if (listen_id != NULL) rdma_destroy_id(listen_id);
	if (ec != NULL) rdma_destroy_event_channel(ec);
}

/* 从节点 RDMA 客户端：解析主节点地址、创建 QP 并发起连接。 */
void s_server(void *arg)
{
	unsigned short port = *(unsigned short *)arg;
	rdma_conn_t conn = {0};
	struct sockaddr_in dst = {0};
	struct rdma_conn_param param = {0};

	conn.ec = rdma_create_event_channel();
	if (conn.ec == NULL) { perror("rdma_create_event_channel"); return; }
	if (rdma_create_id(conn.ec, &conn.id, NULL, RDMA_PS_TCP) != 0) {
		perror("rdma_create_id");
		rdma_conn_cleanup(&conn);
		return;
	}

	dst.sin_family = AF_INET;
	dst.sin_port = htons(port);
	dst.sin_addr.s_addr = htonl(INADDR_ANY);
	if (inet_pton(AF_INET, g_config.server_ip, &dst.sin_addr) != 1) {
		fprintf(stderr, "主节点 IP 地址无效: %s\n", g_config.server_ip);
		rdma_conn_cleanup(&conn);
		return;
	}

	if (rdma_resolve_addr(conn.id, NULL, (struct sockaddr *)&dst, 3000) != 0 ||
	    rdma_next_event(&conn, RDMA_CM_EVENT_ADDR_RESOLVED) != 0) {
		perror("rdma_resolve_addr");
		rdma_conn_cleanup(&conn);
		return;
	}
	if (rdma_resolve_route(conn.id, 3000) != 0 ||
	    rdma_next_event(&conn, RDMA_CM_EVENT_ROUTE_RESOLVED) != 0) {
		perror("rdma_resolve_route");
		rdma_conn_cleanup(&conn);
		return;
	}

	/* 必须等路由解析完成后再创建 QP，此时 id->verbs 才可靠。 */
	if (rdma_setup_qp(&conn) != 0) {
		rdma_conn_cleanup(&conn);
		return;
	}
	param.initiator_depth = 1;
	param.responder_resources = 1;
	param.retry_count = 7;
	param.rnr_retry_count = 7;
	if (rdma_connect(conn.id, &param) != 0 ||
	    rdma_next_event(&conn, RDMA_CM_EVENT_ESTABLISHED) != 0) {
		perror("rdma_connect");
		rdma_conn_cleanup(&conn);
		return;
	}
	printf("从节点: 已通过 RDMA 连接主节点 %s:%u\n",
	       g_config.server_ip, port);

	/* 从节点必须先投递 RECV，主节点随后才会 SEND 快照元数据。 */
	snapshot_info_t info = {0};
	struct ibv_mr *info_mr = NULL;
	if (rdma_post_recv(&conn, &info, sizeof(info), &info_mr) != 0)
		goto cleanup;
	if (rdma_wait_cq(conn.cq) != 0)
		goto sync_cleanup;
	printf("从节点: 收到快照元数据，大小=%u 字节\n", info.data_len);
	if (info.data_len > 0) {
		char *snapshot = malloc(info.data_len);
		struct ibv_mr *local_mr = NULL;
		struct ibv_sge sge = {0};
		struct ibv_send_wr wr = {0}, *bad = NULL;
		if (snapshot == NULL)
			goto sync_cleanup;
		local_mr = ibv_reg_mr(conn.pd, snapshot, info.data_len, IBV_ACCESS_LOCAL_WRITE);
		if (local_mr == NULL) {
			free(snapshot);
			goto sync_cleanup;
		}
		sge.addr = (uintptr_t)snapshot;
		sge.length = info.data_len;
		sge.lkey = local_mr->lkey;
		wr.wr_id = (uintptr_t)snapshot;
		wr.opcode = IBV_WR_RDMA_READ;
		wr.send_flags = IBV_SEND_SIGNALED;
		wr.sg_list = &sge;
		wr.num_sge = 1;
		wr.wr.rdma.remote_addr = info.remote_addr;
		wr.wr.rdma.rkey = info.remote_rkey;
		if (ibv_post_send(conn.id->qp, &wr, &bad) != 0 || rdma_wait_cq(conn.cq) != 0) {
			ibv_dereg_mr(local_mr);
			free(snapshot);
			goto sync_cleanup;
		}
		/* RDMA READ 完成后，快照内存才是完整的，才能交给解析器。 */
		void *inst = NULL;
		if (strcmp(g_config.ENGINE, "ARRAY") == 0) inst = &global_array;
		else if (strcmp(g_config.ENGINE, "RBTREE") == 0) inst = &global_rbtree;
		else if (strcmp(g_config.ENGINE, "HASH") == 0) inst = &global_hash;
		else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) inst = &global_skiptable;
		if (inst == NULL || kvs_rdma_rdb_load(inst, snapshot, info.data_len) != 0) {
			fprintf(stderr, "从节点: 快照解析失败\n");
			ibv_dereg_mr(local_mr);
			free(snapshot);
			goto sync_cleanup;
		}
		printf("从节点: 首次快照加载完成\n");
		ibv_dereg_mr(local_mr);
		free(snapshot);
	}
	/* 用 SEND 告诉主节点：本次 RDMA READ 和本地回放已经完成。 */
	snapshot_ack_t ack = {.ok = 1};
	(void)rdma_send(&conn, &ack, sizeof(ack));

	/* 完成RDMA首次同步, 与主节点建立长连接进行增量同步 */
	int sockfd = socket(AF_INET, SOCK_STREAM, 0);
	if(connect(sockfd, (struct sockaddr*)&dst, sizeof(dst))<0){
		printf("connect\n");
		goto cleanup;
	}

sync_cleanup:
	if (info_mr != NULL) ibv_dereg_mr(info_mr);
cleanup:
	rdma_conn_cleanup(&conn);
}

/*
 * RDMA CM 使用 rdma_get_cm_event() 阻塞等待连接事件。
 * NtyCo 的所有协程共用一个调度线程，如果直接在协程中调用这个
 * 阻塞函数，普通客户端的 accept/recv 协程也会一起停止运行。
 *
 * 因此主从 RDMA 连接放到独立 pthread 中。这个线程只处理主从
 * RDMA，不是 TCP 复制兜底；客户端端口仍然使用原来的 TCP 协议。
 */
typedef struct {
	unsigned short port;
	int is_master;
} rdma_thread_arg_t;

static void *rdma_thread_main(void *arg)
{
	rdma_thread_arg_t *thread_arg = arg;
	unsigned short port;
	int is_master;

	if (thread_arg == NULL)
		return NULL;
	port = thread_arg->port;
	is_master = thread_arg->is_master;
	free(thread_arg);

	if (is_master)
		m_server(&port);
	else
		s_server(&port);
	return NULL;
}

static int start_rdma_thread(unsigned short port, int is_master)
{
	pthread_t thread;
	rdma_thread_arg_t *arg = malloc(sizeof(*arg));

	if (arg == NULL)
		return -1;
	arg->port = port;
	arg->is_master = is_master;

	if (pthread_create(&thread, NULL, rdma_thread_main, arg) != 0) {
		perror("pthread_create RDMA");
		free(arg);
		return -1;
	}

	/* RDMA 线程与服务器生命周期一致，不需要主线程 join。
	 * detach 后线程退出时由系统自动回收线程资源。 */
	pthread_detach(thread);
	return 0;
}


int ntyco_start(int port_1, int port_2, msg_alloc_handler handler) {

	kvs_handler = handler;

	//if(argc != 2) return 0;

	//int port = atoi(argv[1]);

	nty_coroutine *co = NULL;
	if(strcmp(g_config.ROLE, "MASTER")==0){
		/* 普通客户端由 NtyCo 协程处理；RDMA CM 在独立线程中运行，
		 * 避免阻塞整个协程调度器。 */
		nty_coroutine_create(&co, server, &port_1);
		if (start_rdma_thread((unsigned short)port_2, 1) != 0)
			fprintf(stderr, "主节点 RDMA 线程启动失败\n");
		nty_coroutine_create(&co, server_sender, &port_2);
	}



	if(strcmp(g_config.ROLE, "SLAVE")==0){
		//从节点客户端服务和 RDMA 主从连接也分别运行，互不阻塞。
		nty_coroutine_create(&co, server, &port_1);
		if (start_rdma_thread((unsigned short)port_2, 0) != 0)
			fprintf(stderr, "从节点 RDMA 线程启动失败\n");
	}
	nty_schedule_run();

}
