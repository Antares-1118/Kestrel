



#include "nty_coroutine.h"
#include "../kvstore.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include "../kvstore.h"
#include "../RESP2/kvs_resp.h"
#include "../config.h"
#include <infiniband/verbs.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <rdma/rdma_cma.h>
#include <pthread.h>
#include "kvs_sync.h"
#include <stdatomic.h>
#include <sys/un.h>
#include <sys/sendfile.h>
#include <time.h>
#include "../ebpf/repl_ipc.h"
#define QP_DEPTH 16
#define CQ_DEPTH 16
#define REPL_TCP_PORT 2003
#define CLIENT_READ_BUFFER_SIZE 8192
#define CLIENT_ARG_CACHE_SIZE 8
#define RDMA_WRITE_CHUNK_SIZE (1024U * 1024U)
#define RDMA_WRITE_WR_LIST_DEPTH \
	(QP_DEPTH < CQ_DEPTH ? QP_DEPTH : CQ_DEPTH)

static double elapsed_seconds(const struct timespec *start,
			      const struct timespec *end)
{
	return (double)(end->tv_sec - start->tv_sec) +
	       (double)(end->tv_nsec - start->tv_nsec) / 1000000000.0;
}

static void log_sync_rate(const char *mode, const char *side,
			  size_t bytes, const struct timespec *start,
			  const struct timespec *end)
{
	double seconds = elapsed_seconds(start, end);
	double mib_per_sec = seconds > 0.0
		? (double)bytes / (1024.0 * 1024.0) / seconds : 0.0;

	fprintf(stderr,
	        "FULL_SYNC mode=%s side=%s bytes=%zu elapsed_ms=%.3f rate=%.2f MiB/s\n",
	        mode, side, bytes, seconds * 1000.0, mib_per_sec);
}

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

static int tcp_recv_all(int fd, void *buffer, size_t length);
static int connect_tcp_port(const char *ip, int port);

int slave_fd = -1;

//==========================================首次同步/RDMA接口↓================================================
// RDMA 控制消息类型。
enum {
	RDMA_SYNC_REQUEST = 1,
	RDMA_SYNC_METADATA = 2,
	RDMA_SYNC_REGION = 3,
	RDMA_SYNC_FINISHED = 4,
	RDMA_SYNC_ACK = 5
};

// 从节点发给主节点的同步请求。
typedef struct {
	uint32_t type;
	uint32_t reserved;
} rdma_sync_request_t;

// 主节点发给从节点的临时文件元数据。
typedef struct {
	uint32_t type;
	uint32_t status;
	uint64_t data_len;
} rdma_sync_metadata_t;

// 从节点发给主节点的远程写入区域描述。
typedef struct {
	uint32_t type;
	uint32_t data_len;
	uint64_t remote_addr;
	uint32_t remote_rkey;
	uint32_t reserved;
} rdma_sync_region_t;

// 主节点通知从节点数据已全部写入，或从节点返回最终状态。
typedef struct {
	uint32_t type;
	uint32_t status;
} rdma_sync_result_t;

// RDMA 连接上下文，保存建立 QP 所需的资源。

typedef struct {
	struct rdma_event_channel *ec;	// 事件通道
	struct rdma_cm_id *id;			// 连接管理器标识
	struct ibv_pd *pd;				// 保护域
	struct ibv_cq *cq;				// 完成队列
} rdma_conn_t;


static int rdma_setup_qp(rdma_conn_t *conn)//为连接管理器分配保护域,创建完成队列,并绑定qp
{
	struct ibv_qp_init_attr attr;//QP的属性

	if (conn == NULL || conn->id == NULL || conn->id->verbs == NULL)
		return -1;

	conn->pd = ibv_alloc_pd(conn->id->verbs);//1.分配保护域,返回pd句柄
	if (conn->pd == NULL) {
		perror("ibv_alloc_pd");
		return -1;
	}

	conn->cq = ibv_create_cq(conn->id->verbs, CQ_DEPTH, NULL, NULL, 0);//2.为连接管理器创建任务完成队列cq
	if (conn->cq == NULL) {
		perror("ibv_create_cq");
		ibv_dealloc_pd(conn->pd);
		conn->pd = NULL;
		return -1;
	}

	memset(&attr, 0, sizeof(attr));//3.初始化ibv_qp_init_attr的参数
	attr.send_cq = conn->cq;
	attr.recv_cq = conn->cq;
	attr.qp_type = IBV_QPT_RC;//IBV: InfiniBand Verbs：InfiniBand 的动词接口，RDMA 用户态标准 API 集合，用来操作网卡硬件资源（QP/MR/CQ/PD）。
	attr.cap.max_send_wr = QP_DEPTH;
	attr.cap.max_recv_wr = QP_DEPTH;
	attr.cap.max_send_sge = 1;
	attr.cap.max_recv_sge = 1;

	/* 使用 rdma_cm 创建 QP。CM 会负责 RESET/INIT/RTR/RTS 状态迁移, 不再需要手工交换 QPN、PSN、LID/GID。 */
	if (rdma_create_qp(conn->id, conn->pd, &attr) != 0) {//4.根据attr为conn新建qp
		perror("rdma_create_qp");
		ibv_destroy_cq(conn->cq);
		ibv_dealloc_pd(conn->pd);
		conn->cq = NULL;
		conn->pd = NULL;
		return -1;
	}
	return 0;
}

static void rdma_conn_cleanup(rdma_conn_t *conn)//销毁qp,cq,pd,ec
{
	if (conn == NULL)
		return;
	if (conn->id != NULL) {
		/* rdma_create_qp() 创建的 QP 必须先销毁，否则 destroy_id可能因为连接资源仍在使用而失败。 */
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

static int rdma_next_event(rdma_conn_t *conn, enum rdma_cm_event_type expected)//阻塞等待rdma事件
{
	struct rdma_cm_event *event = NULL;
	int ret;

	ret = rdma_get_cm_event(conn->ec, &event);//阻塞从rdma事件通道获取一个cm事件
	if (ret != 0)
		return -1;
	if (event->event != expected) {
		fprintf(stderr, "RDMA CM event error: got %s, expected %s\n",
			rdma_event_str(event->event), rdma_event_str(expected));
		rdma_ack_cm_event(event);//释放获取的事件资源,返回失败
		return -1;
	}
	rdma_ack_cm_event(event);
	return 0;
}

//等待一次 RDMA 操作完成。RDMA 的发送/读取都是异步的，只有 CQ 返回 SUCCESS 后，缓冲区内容才可以安全使用或释放。
static int rdma_wait_cq(struct ibv_cq *cq)
{
	struct ibv_wc wc;
	int n;
	do {
		n = ibv_poll_cq(cq, 1, &wc);//轮询完成队列,获取已完成的rdma工作请求
	} while (n == 0);
	return (n < 0 || wc.status != IBV_WC_SUCCESS) ? -1 : 0;//判断n合法且wc完成状态
}

static int rdma_wait_cq_count(struct ibv_cq *cq, unsigned int expected)
{
	struct ibv_wc wc[CQ_DEPTH];
	unsigned int completed = 0;

	while (completed < expected) {
		unsigned int remaining = expected - completed;
		int batch = remaining > CQ_DEPTH ? CQ_DEPTH : (int)remaining;
		int n = ibv_poll_cq(cq, batch, wc);

		if (n < 0)
			return -1;
		if (n == 0)
			continue;
		for (int i = 0; i < n; ++i) {
			if (wc[i].status != IBV_WC_SUCCESS)
				return -1;
		}
		completed += (unsigned int)n;
	}
	return 0;
}

static int rdma_post_recv(rdma_conn_t *conn, void *buf, size_t len,//注册接收缓冲区内存,填充 sge 与 recv WR,投递到QP,投递失败则注销 mr,成功返回 mr
						struct ibv_mr **mr_out)
{
	struct ibv_mr *mr;
	struct ibv_sge sge = {0};
	struct ibv_recv_wr wr = {0}, *bad = NULL;
	if (len == 0) return -1;
	mr = ibv_reg_mr(conn->pd, buf, len, IBV_ACCESS_LOCAL_WRITE);//注册接收内存,生成rmda可用内存区域mr和key
	if (mr == NULL) return -1;
	sge.addr = (uintptr_t)buf;
	sge.length = (uint32_t)len;
	sge.lkey = mr->lkey;
	wr.wr_id = (uintptr_t)buf;
	wr.sg_list = &sge;
	wr.num_sge = 1;
	if (ibv_post_recv(conn->id->qp, &wr, &bad) != 0) {//向rdma队列对投递接收wr,接受远端数据
		ibv_dereg_mr(mr);//投递失败注销内存注册 mr,释放网卡对该内存的注册权限
		return -1;
	}
	*mr_out = mr;//返回注册内存
	return 0;
}

static int rdma_send(rdma_conn_t *conn, void *buf, size_t len)//注册发送缓冲区,构造SEND类型发送WR并投递QP,等待CQ完,注销MR后返回结果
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
//=========================================首次同步/RDMA接口↓================================================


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

//=========================================增量同步接口↓=====================================================

typedef struct repl_message {//同步副本结构体
	char *data;
	size_t len;
	struct repl_message *next;
} repl_message_t;

static _Atomic int repl_network_capture_enabled;
static pthread_mutex_t repl_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t repl_queue_cond = PTHREAD_COND_INITIALIZER;
static repl_message_t *repl_queue_head;
static repl_message_t *repl_queue_tail;
static pthread_mutex_t repl_disconnect_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t repl_disconnect_cond = PTHREAD_COND_INITIALIZER;
static uint64_t repl_disconnect_generation;

typedef struct {
	int forward_fd;
	int daemon_mode;
} repl_forwarder_t;

static int is_replication_write_request(resp_request_t *request)
{
	if (request == NULL || request->argv == NULL || request->argc < 2 ||
	    request->argv[0] == NULL)
		return 0;
	if (request->command_id == KVS_CMD_DEL)
		return request->argc == 2;
	if (request->command_id == KVS_CMD_SET ||
	    request->command_id == KVS_CMD_MOD)
		return request->argc == 3;
	return 0;
}

static int ipc_send_all(int fd, const void *buffer, size_t len)
{
	const char *p = buffer;
	size_t sent = 0;

	while (sent < len) {
		ssize_t ret = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
		if (ret < 0 && errno == EINTR)
			continue;
		if (ret <= 0)
			return -1;
		sent += (size_t)ret;
	}
	return 0;
}

static int ipc_read_all(int fd, void *buffer, size_t len)
{
	char *p = buffer;
	size_t received = 0;

	while (received < len) {
		ssize_t ret = recv(fd, p + received, len - received, 0);
		if (ret < 0 && errno == EINTR)
			continue;
		if (ret <= 0)
			return -1;
		received += (size_t)ret;
	}
	return 0;
}

static int ipc_send_message(int fd, uint32_t type,
			    const void *payload, size_t len)
{
	struct repl_ipc_header header = {
		.type = type,
		.length = len,
	};

	if (ipc_send_all(fd, &header, sizeof(header)) != 0)
		return -1;
	if (len != 0 && ipc_send_all(fd, payload, len) != 0)
		return -1;
	return 0;
}

static void repl_queue_push(resp_request_t *request)
{
	repl_message_t *message = mem_alloc(sizeof(*message));

	if (message == NULL)
		return;
	message->data = NULL;
	message->len = 0;
	message->next = NULL;
	if (resp_encode_stream(request, &message->data, &message->len) != 0) {
		mem_free(message);
		return;
	}
	pthread_mutex_lock(&repl_queue_mutex);
	if (repl_queue_tail == NULL)
		repl_queue_head = message;
	else
		repl_queue_tail->next = message;
	repl_queue_tail = message;
	pthread_cond_signal(&repl_queue_cond);
	pthread_mutex_unlock(&repl_queue_mutex);
}

void repl_capture_request(resp_request_t *request)
{
	if (request == NULL)
		return;
	if (atomic_load_explicit(&repl_network_capture_enabled,
	                         memory_order_acquire)) {
		if (is_replication_write_request(request))
			repl_queue_push(request);
	}
}

static int repl_peer_disconnected(int fd)
{
	struct pollfd pfd = {.fd = fd, .events = POLLIN};
	char byte;
	int ready = poll(&pfd, 1, 0);

	if (ready < 0)
		return errno != EINTR;
	if (ready == 0)
		return 0;
	if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL))
		return 1;
	if (pfd.revents & POLLIN) {
		ssize_t received = recv(fd, &byte, sizeof(byte),
		                        MSG_PEEK | MSG_DONTWAIT);
		return received == 0 ||
		       (received < 0 && errno != EAGAIN && errno != EWOULDBLOCK &&
		        errno != EINTR);
	}
	return 0;
}

static repl_message_t *repl_queue_pop(int forward_fd, int *disconnected)
{
	repl_message_t *message;

	*disconnected = 0;
	pthread_mutex_lock(&repl_queue_mutex);
	while (repl_queue_head == NULL) {
		struct timespec deadline;

		clock_gettime(CLOCK_REALTIME, &deadline);
		deadline.tv_nsec += 100000000;
		if (deadline.tv_nsec >= 1000000000) {
			deadline.tv_sec++;
			deadline.tv_nsec -= 1000000000;
		}
		(void)pthread_cond_timedwait(&repl_queue_cond, &repl_queue_mutex,
		                             &deadline);
		if (repl_queue_head == NULL) {
			pthread_mutex_unlock(&repl_queue_mutex);
			if (repl_peer_disconnected(forward_fd)) {
				*disconnected = 1;
				return NULL;
			}
			pthread_mutex_lock(&repl_queue_mutex);
		}
	}
	message = repl_queue_head;
	repl_queue_head = message->next;
	if (repl_queue_head == NULL)
		repl_queue_tail = NULL;
	pthread_mutex_unlock(&repl_queue_mutex);
	return message;
}

static void repl_queue_clear(void)
{
	repl_message_t *message;

	pthread_mutex_lock(&repl_queue_mutex);
	message = repl_queue_head;
	repl_queue_head = NULL;
	repl_queue_tail = NULL;
	pthread_mutex_unlock(&repl_queue_mutex);
	while (message != NULL) {
		repl_message_t *next = message->next;
		mem_free(message->data);
		mem_free(message);
		message = next;
	}
}

static void stop_repl_forwarder(repl_forwarder_t *forwarder)
{
	if (forwarder == NULL)
		return;
	atomic_store_explicit(&repl_network_capture_enabled, 0,
	                      memory_order_release);
	if (forwarder->forward_fd >= 0)
		close(forwarder->forward_fd);
	forwarder->forward_fd = -1;
}

static int start_daemon_forwarder(const char *slave_ip,
				  repl_forwarder_t *forwarder)
{
	struct sockaddr_un address = {0};
	struct repl_ipc_target target = {.port = g_config.m2s_port};
	struct repl_ipc_status status = {.status = -1};
	int last_errno = ENOENT;

	address.sun_family = AF_UNIX;
	snprintf(address.sun_path, sizeof(address.sun_path), "%s%d.sock",
	         REPL_IPC_SOCKET_PREFIX, getpid());
	snprintf(target.ip, sizeof(target.ip), "%s", slave_ip);
	/* eBPF 加载和校验发生在 repl_forwarder 创建套接字之前，因此为守护
	 * 进程预留足够的启动时间，避免固定三秒等待导致 RDMA 握手失败。 */
	for (int retry = 0; retry < 300; retry++) {
		forwarder->forward_fd = socket(AF_UNIX, SOCK_STREAM, 0);
		if (forwarder->forward_fd >= 0 &&
		    connect(forwarder->forward_fd, (struct sockaddr *)&address,
		            sizeof(address)) == 0)
			break;
		if (forwarder->forward_fd >= 0) {
			last_errno = errno;
			close(forwarder->forward_fd);
		} else {
			last_errno = errno;
		}
		forwarder->forward_fd = -1;
		usleep(100000);
	}
	if (forwarder->forward_fd < 0) {
		fprintf(stderr, "连接 repl_forwarder 失败: %s (%s)\n",
		        address.sun_path, strerror(last_errno));
		return -1;
	}
	if (ipc_send_message(forwarder->forward_fd, REPL_IPC_TARGET,
	                     &target, sizeof(target)) != 0 ||
	    ipc_read_all(forwarder->forward_fd, &status, sizeof(status)) != 0 ||
	    status.status != 0) {
		fprintf(stderr, "repl_forwarder 握手失败: %s\n",
		        status.status < 0 ? strerror(errno) : "目标从节点连接失败");
		close(forwarder->forward_fd);
		forwarder->forward_fd = -1;
		return -1;
	}
	forwarder->daemon_mode = 1;
	return 0;
}

static int start_network_forwarder(const char *slave_ip,
				   repl_forwarder_t *forwarder)
{
	struct sockaddr_in address = {0};

	address.sin_family = AF_INET;
	address.sin_port = htons(g_config.m2s_port);
	if (inet_pton(AF_INET, slave_ip, &address.sin_addr) != 1)
		return -1;
	for (int retry = 0; retry < 30; retry++) {
		forwarder->forward_fd = socket(AF_INET, SOCK_STREAM, 0);
		if (forwarder->forward_fd >= 0 &&
		    connect(forwarder->forward_fd, (struct sockaddr *)&address,
		            sizeof(address)) == 0)
			break;
		if (forwarder->forward_fd >= 0)
			close(forwarder->forward_fd);
		forwarder->forward_fd = -1;
		usleep(100000);
	}
	if (forwarder->forward_fd < 0)
		return -1;
	atomic_store_explicit(&repl_network_capture_enabled, 1,
	                      memory_order_release);
	return 0;
}

static int start_repl_forwarder(const char *slave_ip,
				 repl_forwarder_t *forwarder)
{
	int result;

	if (forwarder == NULL)
		return -1;
	memset(forwarder, 0, sizeof(*forwarder));
	forwarder->forward_fd = -1;
	if (strcmp(g_config.REPLICATION_MODE, "EBPF") == 0)
		result = start_daemon_forwarder(slave_ip, forwarder);
	else if (strcmp(g_config.REPLICATION_MODE, "NETWORK") == 0)
		result = start_network_forwarder(slave_ip, forwarder);
	else {
		fprintf(stderr, "无效的 REPLICATION_MODE: %s\n",
		        g_config.REPLICATION_MODE);
		result = -1;
	}
	if (result != 0)
		stop_repl_forwarder(forwarder);
	return result;
}

static void run_repl_forwarder(repl_forwarder_t *forwarder)
{
	if (forwarder->daemon_mode) {
		char byte;

		if (ipc_send_message(forwarder->forward_fd, REPL_IPC_LIVE,
		                     NULL, 0) != 0)
			return;
		while (recv(forwarder->forward_fd, &byte, sizeof(byte), 0) < 0 &&
		       errno == EINTR)
			;
		return;
	}

	while (1) {
		int disconnected;
		repl_message_t *message = repl_queue_pop(forwarder->forward_fd,
		                                        &disconnected);

		if (message == NULL) {
			if (disconnected)
				break;
			continue;
		}
		if (send_all(forwarder->forward_fd,
		             message->data, message->len) != 0) {
			mem_free(message->data);
			mem_free(message);
			fprintf(stderr, "增量同步 TCP 发送失败\n");
			break;
		}
		mem_free(message->data);
		mem_free(message);
	}
}

static uint64_t repl_disconnect_snapshot(void)
{
	uint64_t generation;

	pthread_mutex_lock(&repl_disconnect_mutex);
	generation = repl_disconnect_generation;
	pthread_mutex_unlock(&repl_disconnect_mutex);
	return generation;
}

static void wait_for_repl_disconnect(uint64_t generation)
{
	pthread_mutex_lock(&repl_disconnect_mutex);
	while (repl_disconnect_generation == generation)
		pthread_cond_wait(&repl_disconnect_cond, &repl_disconnect_mutex);
	pthread_mutex_unlock(&repl_disconnect_mutex);
}

static int is_read_command(resp_request_t *request)
{
	if (request == NULL || request->argc == 0 || request->argv[0] == NULL)
		return 0;

	//从节点仅允许执行不会修改数据的命令。
	return request->command_id == KVS_CMD_GET ||
	       request->command_id == KVS_CMD_EXIST;
}

/* 稳定的语义 uprobe 挂载点，守护进程会在函数返回前复制 RESP。 */
__attribute__((noinline, used))
void kvs_repl_commit_raw(const void *resp, size_t len)
{
	__asm__ __volatile__("" : : "r"(resp), "r"(len) : "memory");
}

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
	if (is_replication) {
		pthread_mutex_lock(&repl_disconnect_mutex);
		repl_disconnect_generation++;
		pthread_cond_broadcast(&repl_disconnect_cond);
		pthread_mutex_unlock(&repl_disconnect_mutex);
	}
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

//=====================================主节点 RDMA 服务↓===========================================
static int rdma_create_snapshot(char **snapshot, size_t *snapshot_len)
{
	void *inst = NULL;

	if (snapshot == NULL || snapshot_len == NULL)
		return -1;
	if (strcmp(g_config.ENGINE, "ARRAY") == 0) inst = &global_array;
	else if (strcmp(g_config.ENGINE, "RBTREE") == 0) inst = &global_rbtree;
	else if (strcmp(g_config.ENGINE, "HASH") == 0) inst = &global_hash;
	else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) inst = &global_skiptable;
	return inst == NULL ? -1
		: kvs_rdma_rdb_create(inst, snapshot, snapshot_len);
}

static int rdma_write_snapshot(rdma_conn_t *conn, const char *snapshot,
	                           size_t snapshot_len,
	                           const rdma_sync_region_t *region)
{
	struct ibv_mr *mr = NULL;
	int ret = -1;

	if (snapshot_len == 0)
		return 0;
	if (conn == NULL || snapshot == NULL || region == NULL)
		return -1;
	mr = ibv_reg_mr(conn->pd, (void *)snapshot, snapshot_len, 0);
	if (mr == NULL)
		return -1;
	for (size_t offset = 0; offset < snapshot_len;) {
		struct ibv_sge sges[RDMA_WRITE_WR_LIST_DEPTH] = {0};
		struct ibv_send_wr wrs[RDMA_WRITE_WR_LIST_DEPTH] = {0};
		struct ibv_send_wr *bad = NULL;
		unsigned int wr_count = 0;
		int post_ret;

		while (wr_count < RDMA_WRITE_WR_LIST_DEPTH &&
		       offset < snapshot_len) {
			size_t left = snapshot_len - offset;
			uint32_t length = left > RDMA_WRITE_CHUNK_SIZE
				? RDMA_WRITE_CHUNK_SIZE : (uint32_t)left;

			sges[wr_count].addr = (uintptr_t)(snapshot + offset);
			sges[wr_count].length = length;
			sges[wr_count].lkey = mr->lkey;
			wrs[wr_count].wr_id = (uintptr_t)(snapshot + offset);
			wrs[wr_count].opcode = IBV_WR_RDMA_WRITE;
			wrs[wr_count].send_flags = IBV_SEND_SIGNALED;
			wrs[wr_count].sg_list = &sges[wr_count];
			wrs[wr_count].num_sge = 1;
			wrs[wr_count].wr.rdma.remote_addr =
				region->remote_addr + offset;
			wrs[wr_count].wr.rdma.rkey = region->remote_rkey;
			if (wr_count != 0)
				wrs[wr_count - 1].next = &wrs[wr_count];
			offset += length;
			wr_count++;
		}

		post_ret = ibv_post_send(conn->id->qp, &wrs[0], &bad);
		if (post_ret != 0) {
			unsigned int posted = 0;

			while (posted < wr_count && &wrs[posted] != bad)
				posted++;
			if (posted != 0)
				(void)rdma_wait_cq_count(conn->cq, posted);
			goto cleanup;
		}
		if (rdma_wait_cq_count(conn->cq, wr_count) != 0)
			goto cleanup;
	}
	ret = 0;
cleanup:
	ibv_dereg_mr(mr);
	return ret;
}

static int rdma_master_client_session(unsigned short port)
{
	int control_listen_fd = -1;
	int control_fd = -1;
	struct sockaddr_in control_addr = {0};
	struct sockaddr_in slave_addr = {0};
	socklen_t slave_addr_len = sizeof(slave_addr);
	struct rdma_cm_event *event = NULL;
	rdma_conn_t conn = {0};
	struct rdma_conn_param param = {0};
	rdma_sync_request_t request = {0};
	rdma_sync_metadata_t metadata = {0};
	rdma_sync_region_t region = {0};
	rdma_sync_result_t finished = {.type = RDMA_SYNC_FINISHED};
	rdma_sync_result_t ack = {0};
	struct ibv_mr *region_mr = NULL;
	struct ibv_mr *ack_mr = NULL;
	char *snapshot = NULL;
	size_t snapshot_len = 0;
	repl_forwarder_t forwarder = {.forward_fd = -1};
	int forwarder_started = 0;
	int ret = -1;

	control_listen_fd = socket(AF_INET, SOCK_STREAM, 0);
	if (control_listen_fd < 0)
		goto cleanup;
	{
		int reuse = 1;
		setsockopt(control_listen_fd, SOL_SOCKET, SO_REUSEADDR,
		           &reuse, sizeof(reuse));
	}
	control_addr.sin_family = AF_INET;
	control_addr.sin_port = htons(port);
	control_addr.sin_addr.s_addr = htonl(INADDR_ANY);
	if (bind(control_listen_fd, (struct sockaddr *)&control_addr,
	         sizeof(control_addr)) != 0 || listen(control_listen_fd, 8) != 0)
		goto cleanup;
	control_fd = accept(control_listen_fd, (struct sockaddr *)&slave_addr,
	                    &slave_addr_len);
	if (control_fd < 0 ||
	    tcp_recv_all(control_fd, &request, sizeof(request)) != 0 ||
	    request.type != RDMA_SYNC_REQUEST)
		goto cleanup;
	close(control_fd);
	control_fd = -1;
	close(control_listen_fd);
	control_listen_fd = -1;

	conn.ec = rdma_create_event_channel();
	if (conn.ec == NULL ||
	    rdma_create_id(conn.ec, &conn.id, NULL, RDMA_PS_TCP) != 0)
		goto cleanup;
	slave_addr.sin_port = htons(port);
	if (rdma_resolve_addr(conn.id, NULL, (struct sockaddr *)&slave_addr, 3000) != 0 ||
	    rdma_next_event(&conn, RDMA_CM_EVENT_ADDR_RESOLVED) != 0 ||
	    rdma_resolve_route(conn.id, 3000) != 0 ||
	    rdma_next_event(&conn, RDMA_CM_EVENT_ROUTE_RESOLVED) != 0 ||
	    rdma_setup_qp(&conn) != 0)
		goto cleanup;
	param.initiator_depth = 1;
	param.responder_resources = 1;
	param.retry_count = 7;
	param.rnr_retry_count = 7;
	if (rdma_connect(conn.id, &param) != 0 ||
	    rdma_get_cm_event(conn.ec, &event) != 0 ||
	    event->event != RDMA_CM_EVENT_ESTABLISHED)
		goto cleanup;
	rdma_ack_cm_event(event);
	event = NULL;
	{
		char slave_ip[INET_ADDRSTRLEN];
		if (inet_ntop(AF_INET, &slave_addr.sin_addr, slave_ip,
		              sizeof(slave_ip)) == NULL ||
		    start_repl_forwarder(slave_ip, &forwarder) != 0)
			goto cleanup;
		forwarder_started = 1;
	}
	if (rdma_create_snapshot(&snapshot, &snapshot_len) != 0 ||
	    snapshot_len > UINT32_MAX)
		goto cleanup;
	metadata.type = RDMA_SYNC_METADATA;
	metadata.status = 0;
	metadata.data_len = snapshot_len;
	if (rdma_send(&conn, &metadata, sizeof(metadata)) != 0 ||
	    rdma_post_recv(&conn, &region, sizeof(region), &region_mr) != 0 ||
	    rdma_wait_cq(conn.cq) != 0 || region.type != RDMA_SYNC_REGION ||
	    region.data_len != snapshot_len ||
	    rdma_write_snapshot(&conn, snapshot, snapshot_len, &region) != 0)
		goto cleanup;
	if (rdma_send(&conn, &finished, sizeof(finished)) != 0 ||
	    rdma_post_recv(&conn, &ack, sizeof(ack), &ack_mr) != 0 ||
	    rdma_wait_cq(conn.cq) != 0 || ack.type != RDMA_SYNC_ACK ||
	    ack.status != 0)
		goto cleanup;
	run_repl_forwarder(&forwarder);
	ret = 0;
cleanup:
	if (event != NULL) rdma_ack_cm_event(event);
	if (region_mr != NULL) ibv_dereg_mr(region_mr);
	if (ack_mr != NULL) ibv_dereg_mr(ack_mr);
	if (forwarder_started) stop_repl_forwarder(&forwarder);
	repl_queue_clear();
	if (snapshot != NULL) mem_free(snapshot);
	if (control_fd >= 0) close(control_fd);
	if (control_listen_fd >= 0) close(control_listen_fd);
	rdma_conn_cleanup(&conn);
	return ret;
}

void m_sync_client(void *arg)
{
	unsigned short port = *(unsigned short *)arg;
	for (;;) {
		rdma_master_client_session(port);
		sleep(1);
	}
}

//======================================从节点 RDMA 服务===============================================
static int rdma_slave_server_session(unsigned short port)
{
	int control_fd = -1;
	struct rdma_event_channel *ec = NULL;
	struct rdma_cm_id *listen_id = NULL;
	rdma_conn_t conn = {0};
	struct sockaddr_in addr = {0};
	struct rdma_conn_param param = {0};
	struct rdma_cm_event *event = NULL;
	rdma_sync_request_t request = {.type = RDMA_SYNC_REQUEST};
	rdma_sync_metadata_t metadata = {0};
	rdma_sync_region_t region = {0};
	rdma_sync_result_t result = {0};
	struct ibv_mr *metadata_mr = NULL;
	struct ibv_mr *result_mr = NULL;
	char *snapshot = NULL;
	struct ibv_mr *snapshot_mr = NULL;
	void *inst = NULL;
	struct timespec transfer_start = {0};
	struct timespec transfer_end = {0};
	int ret = -1;

	ec = rdma_create_event_channel();
	if (ec == NULL || rdma_create_id(ec, &listen_id, NULL, RDMA_PS_TCP) != 0)
		goto cleanup;
	addr.sin_family = AF_INET;
	addr.sin_port = htons(port);
	addr.sin_addr.s_addr = htonl(INADDR_ANY);
	if (rdma_bind_addr(listen_id, (struct sockaddr *)&addr) != 0 ||
	    rdma_listen(listen_id, 8) != 0)
		goto cleanup;
	control_fd = connect_tcp_port(g_config.server_ip, port);
	if (control_fd < 0 ||
	    send_all(control_fd, (const char *)&request, sizeof(request)) != 0)
		goto cleanup;
	close(control_fd);
	control_fd = -1;
	if (rdma_get_cm_event(ec, &event) != 0 ||
	    event->event != RDMA_CM_EVENT_CONNECT_REQUEST)
		goto cleanup;
	conn.ec = ec;
	conn.id = event->id;
	if (rdma_setup_qp(&conn) != 0 ||
	    rdma_post_recv(&conn, &metadata, sizeof(metadata), &metadata_mr) != 0)
		goto cleanup;
	param.initiator_depth = 1;
	param.responder_resources = 1;
	param.retry_count = 7;
	param.rnr_retry_count = 7;
	if (rdma_accept(conn.id, &param) != 0)
		goto cleanup;
	rdma_ack_cm_event(event);
	event = NULL;
	if (rdma_next_event(&conn, RDMA_CM_EVENT_ESTABLISHED) != 0 ||
	    rdma_wait_cq(conn.cq) != 0 || metadata.type != RDMA_SYNC_METADATA ||
	    metadata.status != 0 || metadata.data_len > SIZE_MAX)
		goto cleanup;
	if (metadata.data_len > UINT32_MAX)
		goto cleanup;
	if (metadata.data_len != 0) {
		snapshot = mem_alloc((size_t)metadata.data_len);
		if (snapshot == NULL)
			goto cleanup;
		snapshot_mr = ibv_reg_mr(conn.pd, snapshot, (size_t)metadata.data_len,
		                          IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
		if (snapshot_mr == NULL)
			goto cleanup;
	}
	region.type = RDMA_SYNC_REGION;
	region.data_len = (uint32_t)metadata.data_len;
	region.remote_addr = snapshot_mr == NULL ? 0 : (uint64_t)snapshot_mr->addr;
	region.remote_rkey = snapshot_mr == NULL ? 0 : snapshot_mr->rkey;
	if (rdma_send(&conn, &region, sizeof(region)) != 0 ||
	    rdma_post_recv(&conn, &result, sizeof(result), &result_mr) != 0 ||
	    clock_gettime(CLOCK_MONOTONIC, &transfer_start) != 0 ||
	    rdma_wait_cq(conn.cq) != 0 || result.type != RDMA_SYNC_FINISHED ||
	    result.status != 0)
		goto cleanup;
	if (clock_gettime(CLOCK_MONOTONIC, &transfer_end) != 0)
		goto cleanup;
	log_sync_rate("RDMA", "slave", (size_t)metadata.data_len,
	              &transfer_start, &transfer_end);
	if (strcmp(g_config.ENGINE, "ARRAY") == 0) inst = &global_array;
	else if (strcmp(g_config.ENGINE, "RBTREE") == 0) inst = &global_rbtree;
	else if (strcmp(g_config.ENGINE, "HASH") == 0) inst = &global_hash;
	else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) inst = &global_skiptable;
	if (inst == NULL)
		goto cleanup;
	if (metadata.data_len != 0 &&
	    kvs_rdma_rdb_load(inst, snapshot, (size_t)metadata.data_len) != 0)
		goto cleanup;
	result.type = RDMA_SYNC_ACK;
	result.status = 0;
	if (rdma_send(&conn, &result, sizeof(result)) != 0)
		goto cleanup;
	ret = 0;
cleanup:
	if (event != NULL) rdma_ack_cm_event(event);
	if (conn.id != NULL && conn.id->qp != NULL)
		rdma_destroy_qp(conn.id);
	if (metadata_mr != NULL) ibv_dereg_mr(metadata_mr);
	if (result_mr != NULL) ibv_dereg_mr(result_mr);
	if (snapshot_mr != NULL) ibv_dereg_mr(snapshot_mr);
	if (snapshot != NULL) mem_free(snapshot);
	if (control_fd >= 0) close(control_fd);
	if (conn.id != NULL) {
		rdma_destroy_id(conn.id);
	}
	if (conn.cq != NULL) ibv_destroy_cq(conn.cq);
	if (conn.pd != NULL) ibv_dealloc_pd(conn.pd);
	if (listen_id != NULL) rdma_destroy_id(listen_id);
	if (ec != NULL) rdma_destroy_event_channel(ec);
	return ret;
}

void s_sync_server(void *arg)
{
	unsigned short port = *(unsigned short *)arg;
	for (;;) {
		uint64_t generation = repl_disconnect_snapshot();

		if (rdma_slave_server_session(port) == 0)
			wait_for_repl_disconnect(generation);
		sleep(1);
	}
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

static int sendfile_sync_master(void);
static int sendfile_sync_slave(void);

static void *rdma_thread_main(void *arg)
{
	rdma_thread_arg_t *thread_arg = arg;
	unsigned short port;
	int is_master;

	if (thread_arg == NULL)
		return NULL;
	port = thread_arg->port;
	is_master = thread_arg->is_master;
	mem_free(thread_arg);
	if (strcmp(g_config.FULL_SYNC_MODE, "SENDFILE") == 0) {
		if (is_master) {
			for (;;) {
				if (sendfile_sync_master() != 0)
					fprintf(stderr, "主节点 sendfile 首次同步失败\n");
				sleep(1);
			}
		} else {
			for (;;) {
				uint64_t generation = repl_disconnect_snapshot();

				if (sendfile_sync_slave() == 0)
					wait_for_repl_disconnect(generation);
				else
					fprintf(stderr, "从节点 sendfile 首次同步失败\n");
				sleep(1);
			}
		}
	} else if (strcmp(g_config.FULL_SYNC_MODE, "RDMA") != 0) {
		fprintf(stderr, "无效的 FULL_SYNC_MODE: %s，必须是 RDMA 或 SENDFILE\n",
		        g_config.FULL_SYNC_MODE);
	} else if (is_master) {
		m_sync_client(&port);
	} else {
		s_sync_server(&port);
	}
	return NULL;
}

static int start_rdma_thread(unsigned short port, int is_master)
{
	pthread_t thread;
	rdma_thread_arg_t *arg = mem_alloc(sizeof(*arg));

	if (arg == NULL)
		return -1;
	arg->port = port;
	arg->is_master = is_master;

	if (pthread_create(&thread, NULL, rdma_thread_main, arg) != 0) {
		perror("pthread_create RDMA");
		mem_free(arg);
		return -1;
	}

	// RDMA 线程与服务器生命周期一致,不需要主线程 join. detach 后线程退出时由系统自动回收线程资源
	pthread_detach(thread);
	return 0;
}

static void *sync_engine_instance(void)
{
	if (strcmp(g_config.ENGINE, "ARRAY") == 0) return &global_array;
	if (strcmp(g_config.ENGINE, "RBTREE") == 0) return &global_rbtree;
	if (strcmp(g_config.ENGINE, "HASH") == 0) return &global_hash;
	if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) return &global_skiptable;
	return NULL;
}

static int tcp_recv_all(int fd, void *buffer, size_t length)
{
	char *p = buffer;
	size_t received = 0;
	while (received < length) {
		ssize_t n = recv(fd, p + received, length - received, 0);
		if (n < 0 && errno == EINTR) continue;
		if (n <= 0) return -1;
		received += (size_t)n;
	}
	return 0;
}

static uint64_t host_to_net64(uint64_t value)
{
	uint32_t high = htonl((uint32_t)(value >> 32));
	uint32_t low = htonl((uint32_t)value);
	return ((uint64_t)low << 32) | high;
}

static uint64_t net_to_host64(uint64_t value)
{
	return host_to_net64(value);
}

static int connect_tcp_port(const char *ip, int port)
{
	struct sockaddr_in address = {0};
	int fd = -1;
	address.sin_family = AF_INET;
	address.sin_port = htons((unsigned short)port);
	if (inet_pton(AF_INET, ip, &address.sin_addr) != 1) return -1;
	for (int retry = 0; retry < 50; retry++) {
		fd = socket(AF_INET, SOCK_STREAM, 0);
		if (fd >= 0 && connect(fd, (struct sockaddr *)&address,
		                       sizeof(address)) == 0) return fd;
		if (fd >= 0) close(fd);
		fd = -1;
		usleep(100000);
	}
	return -1;
}

static int sendfile_sync_master(void)
{
	int listen_fd = -1, client_fd = -1, file_fd = -1, result = -1;
	struct sockaddr_in address = {0}, peer = {0};
	socklen_t peer_len = sizeof(peer);
	char *snapshot = NULL;
	size_t snapshot_len = 0;
	void *inst = sync_engine_instance();
	repl_forwarder_t forwarder = {.forward_fd = -1};
	int forwarder_started = 0;

	listen_fd = socket(AF_INET, SOCK_STREAM, 0);
	if (listen_fd < 0) return -1;
	int reuse = 1;
	setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
	address.sin_family = AF_INET;
	address.sin_port = htons((unsigned short)g_config.m2s_port);
	address.sin_addr.s_addr = htonl(INADDR_ANY);
	if (bind(listen_fd, (struct sockaddr *)&address, sizeof(address)) != 0 ||
	    listen(listen_fd, 1) != 0) goto cleanup;
	client_fd = accept(listen_fd, (struct sockaddr *)&peer, &peer_len);
	if (client_fd < 0) goto cleanup;
	{
		char slave_ip[INET_ADDRSTRLEN];
		if (inet_ntop(AF_INET, &peer.sin_addr, slave_ip, sizeof(slave_ip)) == NULL ||
		    start_repl_forwarder(slave_ip, &forwarder) != 0) goto cleanup;
		forwarder_started = 1;
	}
	if (inst == NULL || kvs_rdma_rdb_create(inst, &snapshot, &snapshot_len) != 0)
		goto cleanup;
	{
		FILE *tmp = tmpfile();
		uint64_t net_len = host_to_net64((uint64_t)snapshot_len);
		off_t offset = 0;
		if (tmp == NULL || (snapshot_len != 0 &&
		    fwrite(snapshot, 1, snapshot_len, tmp) != snapshot_len) ||
		    fflush(tmp) != 0) {
			if (tmp != NULL) fclose(tmp);
			goto cleanup;
		}
		file_fd = dup(fileno(tmp));
		fclose(tmp);
		if (file_fd < 0 || send_all(client_fd, (const char *)&net_len,
		                            sizeof(net_len)) != 0) goto cleanup;
		while ((size_t)offset < snapshot_len) {
			size_t left = snapshot_len - (size_t)offset;
			ssize_t sent = sendfile(client_fd, file_fd, &offset, left);
			if (sent <= 0) goto cleanup;
		}
	}
	{
		char ack;
		if (tcp_recv_all(client_fd, &ack, 1) != 0 || ack != 1) goto cleanup;
	}
	run_repl_forwarder(&forwarder);
	result = 0;
cleanup:
	if (forwarder_started) stop_repl_forwarder(&forwarder);
	repl_queue_clear();
	if (file_fd >= 0) close(file_fd);
	if (client_fd >= 0) close(client_fd);
	if (listen_fd >= 0) close(listen_fd);
	mem_free(snapshot);
	return result;
}

static int sendfile_sync_slave(void)
{
	int fd = connect_tcp_port(g_config.server_ip, g_config.m2s_port);
	uint64_t net_len, snapshot_len;
	struct timespec transfer_start, transfer_end;
	char *snapshot = NULL;
	void *inst = sync_engine_instance();
	char ack = 1;
	if (fd < 0 || inst == NULL) return -1;
	if (tcp_recv_all(fd, &net_len, sizeof(net_len)) != 0) goto fail;
	snapshot_len = net_to_host64(net_len);
	if (snapshot_len > SIZE_MAX) goto fail;
	if (clock_gettime(CLOCK_MONOTONIC, &transfer_start) != 0) goto fail;
	if (snapshot_len != 0) {
		snapshot = mem_alloc((size_t)snapshot_len);
		if (snapshot == NULL || tcp_recv_all(fd, snapshot, (size_t)snapshot_len) != 0)
			goto fail;
	}
	if (clock_gettime(CLOCK_MONOTONIC, &transfer_end) != 0) goto fail;
	log_sync_rate("SENDFILE", "slave", (size_t)snapshot_len,
	              &transfer_start, &transfer_end);
	if (snapshot_len != 0) {
		if (kvs_rdma_rdb_load(inst, snapshot, (size_t)snapshot_len) != 0) {
			fprintf(stderr, "从节点: sendfile 快照解析失败 engine=%s len=%zu\n",
			        g_config.ENGINE, (size_t)snapshot_len);
			goto fail;
		}
	}
	if (send_all(fd, &ack, 1) != 0) goto fail;
	if (snapshot != NULL) mem_free(snapshot);
	close(fd);
	return 0;
fail:
	if (snapshot != NULL) mem_free(snapshot);
	close(fd);
	return -1;
}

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
		if (start_rdma_thread((unsigned short)port_2, 1) != 0)
			fprintf(stderr, "主节点首次同步线程启动失败\n");
	}

	if(strcmp(g_config.ROLE, "SLAVE")==0){
		//从节点客户端服务和 RDMA 主从连接也分别运行，互不阻塞。
		nty_coroutine_create(&co, server, &port_1);
		//2003 专门接收 eBPF 转发的增量命令,不对普通客户端使用
		nty_coroutine_create(&repl_co, replication_server, &repl_port);
		if (start_rdma_thread((unsigned short)port_2, 0) != 0)
			fprintf(stderr, "从节点首次同步线程启动失败\n");
	}
	nty_schedule_run();

}
