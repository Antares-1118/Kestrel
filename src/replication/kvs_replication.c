#include "kvs_replication.h"

#include "../config.h"
#include "../ebpf/repl_ipc.h"
#include "../kvstore.h"
#include "../kvs_sync.h"
#include "../RESP2/kvs_resp.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <infiniband/verbs.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <rdma/rdma_cma.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define RDMA_DATA_QP_COUNT 2
#define QP_DEPTH 128
#define CQ_DEPTH 128
#define RDMA_WRITE_CHUNK_SIZE (64U * 1024U)
#define RDMA_WRITE_SIGNAL_INTERVAL 32U
#define REPL_NETWORK_BATCH_BYTES (256U * 1024U)
#define RDMA_WRITE_WR_LIST_DEPTH \
	(QP_DEPTH < CQ_DEPTH ? QP_DEPTH : CQ_DEPTH)

static int tcp_recv_all(int fd, void *buffer, size_t length);
static int connect_tcp_port(const char *ip, int port);
static int sync_send_all(int fd, const void *buffer, size_t len);

static int wait_socket_ready(int fd, short events)
{
	struct pollfd pfd = {.fd = fd, .events = events};

	for (;;) {
		int ready = poll(&pfd, 1, -1);

		if (ready < 0 && errno == EINTR)
			continue;
		if (ready <= 0 ||
		    (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
			if (ready > 0)
				errno = ECONNRESET;
			return -1;
		}
		if ((pfd.revents & events) != 0)
			return 0;
	}
}

static pthread_mutex_t full_sync_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t full_sync_cond = PTHREAD_COND_INITIALIZER;
static int full_sync_fd = -1;
static uint32_t full_sync_type;

static int send_repl_handshake(int fd, uint32_t type)
{
	struct kvs_repl_handshake handshake = {
		.magic = htonl(KVS_REPL_HANDSHAKE_MAGIC),
		.type = htonl(type),
	};

	return sync_send_all(fd, &handshake, sizeof(handshake));
}

int kvs_replication_accept_full_sync(int fd, uint32_t type)
{
	int result = 0;
	int flags;

	if (fd < 0 || (type != KVS_REPL_FULL_RDMA &&
	               type != KVS_REPL_FULL_SENDFILE))
		return -1;
	/* NtyCo 会将已接受的套接字设为非阻塞模式。全量同步连接移交给
	 * 独立线程后，sendfile 和 recv 按阻塞方式使用该连接。 */
	flags = fcntl(fd, F_GETFL, 0);
	if (flags < 0 || fcntl(fd, F_SETFL, flags & ~O_NONBLOCK) != 0)
		return -1;
	pthread_mutex_lock(&full_sync_mutex);
	if (full_sync_fd >= 0) {
		result = -1;
	} else {
		full_sync_fd = fd;
		full_sync_type = type;
		pthread_cond_signal(&full_sync_cond);
	}
	pthread_mutex_unlock(&full_sync_mutex);
	return result;
}

static int wait_full_sync_connection(uint32_t expected_type)
{
	int fd;

	pthread_mutex_lock(&full_sync_mutex);
	for (;;) {
		while (full_sync_fd < 0)
			pthread_cond_wait(&full_sync_cond, &full_sync_mutex);
		fd = full_sync_fd;
		full_sync_fd = -1;
		if (full_sync_type == expected_type)
			break;
		close(fd);
	}
	pthread_mutex_unlock(&full_sync_mutex);
	return fd;
}

static int sync_send_all(int fd, const void *buffer, size_t len)
{
	const char *p = buffer;
	size_t sent = 0;

	while (sent < len) {
		ssize_t ret = send(fd, p + sent, len - sent, MSG_NOSIGNAL);

		if (ret < 0 && errno == EINTR)
			continue;
		if (ret < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
			if (wait_socket_ready(fd, POLLOUT) == 0)
				continue;
			return -1;
		}
		if (ret <= 0)
			return -1;
		sent += (size_t)ret;
	}
	return 0;
}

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

//==========================================首次同步/RDMA接口↓================================================
// RDMA 控制消息类型。
enum {
	RDMA_SYNC_METADATA = 2,
	RDMA_SYNC_REGION = 3,
	RDMA_SYNC_FINISHED = 4,
	RDMA_SYNC_ACK = 5
};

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
	int owns_pd;
} rdma_conn_t;


static int rdma_setup_qp(rdma_conn_t *conn)//为连接管理器分配保护域,创建完成队列,并绑定qp
{
	struct ibv_qp_init_attr attr;//QP的属性

	if (conn == NULL || conn->id == NULL || conn->id->verbs == NULL)
		return -1;

	if (conn->pd == NULL) {
		conn->pd = ibv_alloc_pd(conn->id->verbs);//1.分配保护域,返回pd句柄
		if (conn->pd == NULL) {
			perror("ibv_alloc_pd");
			return -1;
		}
		conn->owns_pd = 1;
	}

	conn->cq = ibv_create_cq(conn->id->verbs, CQ_DEPTH, NULL, NULL, 0);//2.为连接管理器创建任务完成队列cq
	if (conn->cq == NULL) {
		perror("ibv_create_cq");
		if (conn->owns_pd)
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
		if (conn->owns_pd)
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
	if (conn->pd != NULL && conn->owns_pd) {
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


//=========================================增量同步接口↓=====================================================

/* NETWORK 模式按页连续保存 RESP 字节流，避免每条命令单独分配节点。 */
typedef struct repl_buffer {
	struct repl_buffer *next;
	size_t consumed;
	size_t length;
	char data[REPL_NETWORK_BATCH_BYTES];
} repl_buffer_t;

static _Atomic int repl_network_capture_enabled;
static _Atomic int repl_network_capture_failed;
static pthread_mutex_t repl_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t repl_queue_cond = PTHREAD_COND_INITIALIZER;
static repl_buffer_t *repl_queue_head;
static repl_buffer_t *repl_queue_tail;
static size_t repl_queue_bytes;
static pthread_mutex_t repl_disconnect_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t repl_disconnect_cond = PTHREAD_COND_INITIALIZER;
static uint64_t repl_disconnect_generation;

typedef struct {
	int forward_fd;
	int daemon_mode;
} repl_forwarder_t;

static int ipc_sync_send_all(int fd, const void *buffer, size_t len)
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

	if (ipc_sync_send_all(fd, &header, sizeof(header)) != 0)
		return -1;
	if (len != 0 && ipc_sync_send_all(fd, payload, len) != 0)
		return -1;
	return 0;
}

void repl_capture_raw(const void *resp, size_t len)
{
	const char *source = resp;
	repl_buffer_t *new_head = NULL;
	repl_buffer_t *new_tail = NULL;
	size_t tail_space;
	size_t remaining;
	int was_empty;

	if (resp == NULL || len == 0 ||
	    !atomic_load_explicit(&repl_network_capture_enabled,
	                          memory_order_acquire))
		return;

	pthread_mutex_lock(&repl_queue_mutex);
	if (!atomic_load_explicit(&repl_network_capture_enabled,
	                          memory_order_acquire)) {
		pthread_mutex_unlock(&repl_queue_mutex);
		return;
	}
	if (len > SIZE_MAX - repl_queue_bytes) {
		atomic_store_explicit(&repl_network_capture_failed, 1,
		                      memory_order_release);
		atomic_store_explicit(&repl_network_capture_enabled, 0,
		                      memory_order_release);
		pthread_cond_signal(&repl_queue_cond);
		pthread_mutex_unlock(&repl_queue_mutex);
		return;
	}

	tail_space = repl_queue_tail == NULL
		? 0 : REPL_NETWORK_BATCH_BYTES - repl_queue_tail->length;
	remaining = len > tail_space ? len - tail_space : 0;
	while (remaining != 0) {
		repl_buffer_t *buffer = mem_alloc(sizeof(*buffer));

		if (buffer == NULL) {
			atomic_store_explicit(&repl_network_capture_failed, 1,
			                      memory_order_release);
			atomic_store_explicit(&repl_network_capture_enabled, 0,
			                      memory_order_release);
			pthread_cond_signal(&repl_queue_cond);
			pthread_mutex_unlock(&repl_queue_mutex);
			while (new_head != NULL) {
				buffer = new_head->next;
				mem_free(new_head);
				new_head = buffer;
			}
			return;
		}
		buffer->next = NULL;
		buffer->consumed = 0;
		buffer->length = 0;
		if (new_tail == NULL)
			new_head = buffer;
		else
			new_tail->next = buffer;
		new_tail = buffer;
		remaining -= remaining < REPL_NETWORK_BATCH_BYTES
			? remaining : REPL_NETWORK_BATCH_BYTES;
	}

	was_empty = repl_queue_bytes == 0;
	remaining = len;
	if (tail_space != 0) {
		size_t copied = remaining < tail_space ? remaining : tail_space;

		memcpy(repl_queue_tail->data + repl_queue_tail->length,
		       source, copied);
		repl_queue_tail->length += copied;
		source += copied;
		remaining -= copied;
	}
	if (new_head != NULL) {
		repl_buffer_t *buffer;

		if (repl_queue_tail == NULL)
			repl_queue_head = new_head;
		else
			repl_queue_tail->next = new_head;
		repl_queue_tail = new_tail;
		for (buffer = new_head; buffer != NULL; buffer = buffer->next) {
			size_t copied = remaining < REPL_NETWORK_BATCH_BYTES
				? remaining : REPL_NETWORK_BATCH_BYTES;

			memcpy(buffer->data, source, copied);
			buffer->length = copied;
			source += copied;
			remaining -= copied;
		}
	}
	repl_queue_bytes += len;
	if (was_empty)
		pthread_cond_signal(&repl_queue_cond);
	pthread_mutex_unlock(&repl_queue_mutex);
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

static int repl_queue_peek(int forward_fd, repl_buffer_t **buffer,
			   size_t *offset, size_t *len, int *disconnected)
{
	*buffer = NULL;
	*offset = 0;
	*len = 0;
	*disconnected = 0;
	pthread_mutex_lock(&repl_queue_mutex);
	while (repl_queue_bytes == 0 &&
	       !atomic_load_explicit(&repl_network_capture_failed,
	                             memory_order_acquire)) {
		struct timespec deadline;

		clock_gettime(CLOCK_REALTIME, &deadline);
		deadline.tv_nsec += 100000000;
		if (deadline.tv_nsec >= 1000000000) {
			deadline.tv_sec++;
			deadline.tv_nsec -= 1000000000;
		}
		(void)pthread_cond_timedwait(&repl_queue_cond, &repl_queue_mutex,
		                             &deadline);
		if (repl_queue_bytes == 0) {
			pthread_mutex_unlock(&repl_queue_mutex);
			if (repl_peer_disconnected(forward_fd)) {
				*disconnected = 1;
				return -1;
			}
			pthread_mutex_lock(&repl_queue_mutex);
		}
	}
	if (atomic_load_explicit(&repl_network_capture_failed,
	                         memory_order_acquire)) {
		pthread_mutex_unlock(&repl_queue_mutex);
		return -1;
	}
	*buffer = repl_queue_head;
	*offset = repl_queue_head->consumed;
	*len = repl_queue_head->length - repl_queue_head->consumed;
	pthread_mutex_unlock(&repl_queue_mutex);
	return 0;
}

static void repl_queue_consume(repl_buffer_t *buffer, size_t len)
{
	int release = 0;

	/* 发送期间生产端只能在 length 之后追加，因此仅消费发送前快照。 */
	pthread_mutex_lock(&repl_queue_mutex);
	if (buffer == repl_queue_head &&
	    len <= buffer->length - buffer->consumed) {
		buffer->consumed += len;
		repl_queue_bytes -= len;
		if (buffer->consumed == buffer->length) {
			if (buffer == repl_queue_tail) {
				buffer->consumed = 0;
				buffer->length = 0;
			} else {
				repl_queue_head = buffer->next;
				release = 1;
			}
		}
	}
	pthread_mutex_unlock(&repl_queue_mutex);
	if (release)
		mem_free(buffer);
}

static void repl_queue_clear(void)
{
	repl_buffer_t *buffer;

	pthread_mutex_lock(&repl_queue_mutex);
	buffer = repl_queue_head;
	repl_queue_head = NULL;
	repl_queue_tail = NULL;
	repl_queue_bytes = 0;
	pthread_mutex_unlock(&repl_queue_mutex);
	while (buffer != NULL) {
		repl_buffer_t *next = buffer->next;

		mem_free(buffer);
		buffer = next;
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
	struct repl_ipc_target target = {.port = g_config.port};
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
			fprintf(stderr, "EBPF 转发器连接失败: %s\n", strerror(last_errno));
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
	address.sin_port = htons(g_config.port);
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
	if (forwarder->forward_fd < 0) {
		fprintf(stderr, "NETWORK 增量同步连接从节点失败: %s:%d: %s\n",
		        slave_ip, g_config.port, strerror(errno));
			return -1;
	}
	if (send_repl_handshake(forwarder->forward_fd,
	                        KVS_REPL_INCREMENTAL) != 0) {
		close(forwarder->forward_fd);
		forwarder->forward_fd = -1;
		return -1;
	}
	atomic_store_explicit(&repl_network_capture_failed, 0,
	                      memory_order_release);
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

static int repl_send_buffer(int fd, const char *buffer, size_t len)
{
	size_t sent_total = 0;

	while (sent_total < len) {
		ssize_t sent = send(fd, buffer + sent_total, len - sent_total,
		                    MSG_NOSIGNAL);

		if (sent < 0 && errno == EINTR)
			continue;
		if (sent <= 0)
			return -1;
		sent_total += (size_t)sent;
	}
	return 0;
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
		repl_buffer_t *buffer;
		size_t offset;
		size_t len;
		int disconnected;

		if (repl_queue_peek(forwarder->forward_fd, &buffer, &offset,
		                    &len, &disconnected) != 0) {
			if (disconnected)
				break;
			if (atomic_load_explicit(&repl_network_capture_failed,
			                         memory_order_acquire))
				fprintf(stderr, "增量同步缓冲区分配失败\n");
			return;
		}
		if (repl_send_buffer(forwarder->forward_fd,
		                     buffer->data + offset, len) != 0) {
			fprintf(stderr, "增量同步 TCP 批量发送失败\n");
			return;
		}
		repl_queue_consume(buffer, len);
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

void kvs_replication_notify_disconnect(void)
{
	pthread_mutex_lock(&repl_disconnect_mutex);
	repl_disconnect_generation++;
	pthread_cond_broadcast(&repl_disconnect_cond);
	pthread_mutex_unlock(&repl_disconnect_mutex);
}

__attribute__((noinline, used))
void kvs_repl_commit_raw(const void *resp, size_t len)
{
	__asm__ __volatile__("" : : "r"(resp), "r"(len) : "memory");
}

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

static int rdma_write_segment(rdma_conn_t *conn, const struct ibv_mr *mr,
	                          const char *snapshot, size_t segment_offset,
	                          size_t segment_len, uint64_t remote_addr,
	                          uint32_t remote_rkey,
	                          struct timespec *transfer_start,
	                          struct timespec *transfer_end)
{
	struct ibv_sge sges[RDMA_WRITE_WR_LIST_DEPTH] = {0};
	struct ibv_send_wr wrs[RDMA_WRITE_WR_LIST_DEPTH] = {0};
	unsigned int group_counts[RDMA_WRITE_WR_LIST_DEPTH] = {0};
	unsigned int group_head = 0, group_tail = 0, group_count = 0;
	unsigned int slot_tail = 0, outstanding = 0;
	size_t next_offset = segment_offset;
	size_t segment_end = segment_offset + segment_len;
	int qp_needs_destroy = 0;
	int timing_started = 0;
	int ret = -1;

	if (segment_len == 0)
		return 0;
	if (conn == NULL || mr == NULL || snapshot == NULL ||
	    segment_offset > SIZE_MAX - segment_len)
		return -1;
	while (next_offset < segment_end || group_count != 0) {
		/* 填满可用窗口；每组最后一个 WR 产生一个 CQE。 */
		while (next_offset < segment_end &&
		       outstanding < RDMA_WRITE_WR_LIST_DEPTH) {
			struct ibv_send_wr *bad = NULL;
			unsigned int start = slot_tail;
			unsigned int wr_count = 0;

			while (wr_count < RDMA_WRITE_SIGNAL_INTERVAL &&
			       wr_count < RDMA_WRITE_WR_LIST_DEPTH - outstanding &&
			       next_offset < segment_end) {
				size_t left = segment_end - next_offset;
				uint32_t length = left > RDMA_WRITE_CHUNK_SIZE
					? RDMA_WRITE_CHUNK_SIZE : (uint32_t)left;
				unsigned int slot = (slot_tail + wr_count) %
					RDMA_WRITE_WR_LIST_DEPTH;

				sges[slot].addr = (uintptr_t)(snapshot + next_offset);
				sges[slot].length = length;
				sges[slot].lkey = mr->lkey;
				wrs[slot] = (struct ibv_send_wr){0};
				wrs[slot].wr_id = (uintptr_t)(snapshot + next_offset);
				wrs[slot].opcode = IBV_WR_RDMA_WRITE;
				wrs[slot].sg_list = &sges[slot];
				wrs[slot].num_sge = 1;
				wrs[slot].wr.rdma.remote_addr = remote_addr + next_offset;
				wrs[slot].wr.rdma.rkey = remote_rkey;
				if (wr_count != 0)
					wrs[(slot_tail + wr_count - 1) %
						RDMA_WRITE_WR_LIST_DEPTH].next = &wrs[slot];
				next_offset += length;
				wr_count++;
			}
			wrs[(slot_tail + wr_count - 1) % RDMA_WRITE_WR_LIST_DEPTH]
				.send_flags = IBV_SEND_SIGNALED;
			if (!timing_started) {
				if (clock_gettime(CLOCK_MONOTONIC, transfer_start) != 0)
					goto cleanup;
				timing_started = 1;
			}
			if (ibv_post_send(conn->id->qp, &wrs[start], &bad) != 0) {
				qp_needs_destroy = 1;
				goto cleanup;
			}
			group_counts[group_tail] = wr_count;
			group_tail = (group_tail + 1) % RDMA_WRITE_WR_LIST_DEPTH;
			group_count++;
			slot_tail = (slot_tail + wr_count) % RDMA_WRITE_WR_LIST_DEPTH;
			outstanding += wr_count;
		}

		if (group_count != 0) {
			struct ibv_wc wc;
			int n;
			do {
				n = ibv_poll_cq(conn->cq, 1, &wc);
			} while (n == 0);
			if (n < 0 || wc.status != IBV_WC_SUCCESS) {
				qp_needs_destroy = 1;
				goto cleanup;
			}
			/* 带完成信号的 WR 按 RC 顺序完成，释放该组占用的槽位。 */
			outstanding -= group_counts[group_head];
			group_head = (group_head + 1) % RDMA_WRITE_WR_LIST_DEPTH;
			group_count--;
		}
	}
	if (!timing_started ||
	    clock_gettime(CLOCK_MONOTONIC, transfer_end) != 0)
		goto cleanup;
	ret = 0;
cleanup:
	/* 提交部分成功时，先销毁 QP，避免注销仍被在途 WR 引用的 MR。 */
	if (qp_needs_destroy && conn->id->qp != NULL)
		rdma_destroy_qp(conn->id);
	return ret;
}

typedef struct {
	pthread_mutex_t mutex;
	pthread_cond_t cond;
	unsigned int ready;
	int start;
	int abort;
} rdma_worker_gate_t;

typedef struct {
	rdma_conn_t *conn;
	const struct ibv_mr *mr;
	const char *snapshot;
	size_t offset;
	size_t length;
	uint64_t remote_addr;
	uint32_t remote_rkey;
	rdma_worker_gate_t *gate;
	struct timespec start_time;
	struct timespec end_time;
	int timing_valid;
	int result;
} rdma_write_task_t;

static void *rdma_write_worker(void *arg)
{
	rdma_write_task_t *task = arg;

	pthread_mutex_lock(&task->gate->mutex);
	task->gate->ready++;
	pthread_cond_broadcast(&task->gate->cond);
	while (!task->gate->start)
		pthread_cond_wait(&task->gate->cond, &task->gate->mutex);
	if (task->gate->abort) {
		pthread_mutex_unlock(&task->gate->mutex);
		task->result = -1;
		return NULL;
	}
	pthread_mutex_unlock(&task->gate->mutex);

	task->result = rdma_write_segment(task->conn, task->mr, task->snapshot,
	                                  task->offset, task->length,
	                                  task->remote_addr,
	                                  task->remote_rkey,
	                                  &task->start_time,
	                                  &task->end_time);
	if (task->result == 0)
		task->timing_valid = 1;
	return NULL;
}

static int timespec_before(const struct timespec *left,
	                       const struct timespec *right)
{
	return left->tv_sec < right->tv_sec ||
	       (left->tv_sec == right->tv_sec && left->tv_nsec < right->tv_nsec);
}

static int rdma_write_snapshot(rdma_conn_t conns[RDMA_DATA_QP_COUNT],
	                           const char *snapshot, size_t snapshot_len,
	                           const rdma_sync_region_t *region,
	                           struct timespec *transfer_start,
	                           struct timespec *transfer_end)
{
	struct ibv_mr *mr = NULL;
	rdma_write_task_t tasks[RDMA_DATA_QP_COUNT] = {0};
	pthread_t workers[RDMA_DATA_QP_COUNT];
	rdma_worker_gate_t gate = {0};
	unsigned int started = 0;
	size_t segment_size;
	int timing_set = 0;
	int ret = -1;

	if (snapshot == NULL || snapshot_len == 0 || region == NULL ||
	    transfer_start == NULL || transfer_end == NULL ||
	    conns[0].pd == NULL)
		return -1;
	if (pthread_mutex_init(&gate.mutex, NULL) != 0)
		return -1;
	if (pthread_cond_init(&gate.cond, NULL) != 0) {
		pthread_mutex_destroy(&gate.mutex);
		return -1;
	}
	mr = ibv_reg_mr(conns[0].pd, (void *)snapshot, snapshot_len, 0);
	if (mr == NULL)
		goto cleanup;
	segment_size = (snapshot_len + RDMA_DATA_QP_COUNT - 1) /
		RDMA_DATA_QP_COUNT;
	for (unsigned int i = 0; i < RDMA_DATA_QP_COUNT; ++i) {
		size_t offset = i * segment_size;
		size_t length = offset < snapshot_len ? snapshot_len - offset : 0;

		if (length > segment_size)
			length = segment_size;
		tasks[i] = (rdma_write_task_t){
			.conn = &conns[i], .mr = mr, .snapshot = snapshot,
			.offset = offset, .length = length,
			.remote_addr = region->remote_addr,
			.remote_rkey = region->remote_rkey, .gate = &gate,
			.result = -1
		};
		if (pthread_create(&workers[i], NULL, rdma_write_worker,
		                   &tasks[i]) != 0)
			break;
		started++;
	}
	pthread_mutex_lock(&gate.mutex);
	if (started == RDMA_DATA_QP_COUNT) {
		while (gate.ready < started)
			pthread_cond_wait(&gate.cond, &gate.mutex);
	} else {
		gate.abort = 1;
	}
	gate.start = 1;
	pthread_cond_broadcast(&gate.cond);
	pthread_mutex_unlock(&gate.mutex);
	for (unsigned int i = 0; i < started; ++i)
		pthread_join(workers[i], NULL);
	if (started == RDMA_DATA_QP_COUNT) {
		ret = 0;
		for (unsigned int i = 0; i < RDMA_DATA_QP_COUNT; ++i) {
			if (tasks[i].result != 0 || !tasks[i].timing_valid) {
				ret = -1;
				continue;
			}
			if (!timing_set || timespec_before(&tasks[i].start_time,
			                                        transfer_start))
				*transfer_start = tasks[i].start_time;
			if (!timing_set || timespec_before(transfer_end,
			                                        &tasks[i].end_time))
				*transfer_end = tasks[i].end_time;
			timing_set = 1;
		}
		if (!timing_set)
			ret = -1;
	}
cleanup:
	if (mr != NULL)
		ibv_dereg_mr(mr);
	pthread_cond_destroy(&gate.cond);
	pthread_mutex_destroy(&gate.mutex);
	return ret;
}

static int rdma_master_client_session(unsigned short port)
{
	int control_fd = -1;
	struct sockaddr_in local_addr = {0};
	struct sockaddr_in slave_addr = {0};
	socklen_t slave_addr_len = sizeof(slave_addr);
	socklen_t local_addr_len = sizeof(local_addr);
	struct rdma_cm_event *event = NULL;
	rdma_conn_t conns[RDMA_DATA_QP_COUNT] = {0};
	struct rdma_conn_param param = {0};
	rdma_sync_metadata_t metadata = {0};
	rdma_sync_region_t region = {0};
	rdma_sync_result_t finished = {.type = RDMA_SYNC_FINISHED};
	rdma_sync_result_t ack = {0};
	struct ibv_mr *region_mr = NULL;
	struct ibv_mr *ack_mr = NULL;
	char *snapshot = NULL;
	size_t snapshot_len = 0;
	struct timespec transfer_start = {0};
	struct timespec transfer_end = {0};
	repl_forwarder_t forwarder = {.forward_fd = -1};
	int forwarder_started = 0;
	int ret = -1;

	control_fd = wait_full_sync_connection(KVS_REPL_FULL_RDMA);
	if (control_fd < 0 ||
	    getpeername(control_fd, (struct sockaddr *)&slave_addr,
	                &slave_addr_len) != 0)
		goto cleanup;
	if (getsockname(control_fd, (struct sockaddr *)&local_addr,
	                &local_addr_len) != 0)
		goto cleanup;
	close(control_fd);
	control_fd = -1;

	slave_addr.sin_port = htons(port);
	local_addr.sin_port = 0;
	param.initiator_depth = 1;
	param.responder_resources = 1;
	param.retry_count = 7;
	param.rnr_retry_count = 7;
	for (unsigned int i = 0; i < RDMA_DATA_QP_COUNT; ++i) {
		conns[i].ec = rdma_create_event_channel();
		if (conns[i].ec == NULL ||
		    rdma_create_id(conns[i].ec, &conns[i].id, NULL, RDMA_PS_TCP) != 0 ||
		    rdma_bind_addr(conns[i].id, (struct sockaddr *)&local_addr) != 0 ||
		    rdma_resolve_addr(conns[i].id, (struct sockaddr *)&local_addr,
		                      (struct sockaddr *)&slave_addr, 3000) != 0 ||
		    rdma_next_event(&conns[i], RDMA_CM_EVENT_ADDR_RESOLVED) != 0 ||
		    rdma_resolve_route(conns[i].id, 3000) != 0 ||
		    rdma_next_event(&conns[i], RDMA_CM_EVENT_ROUTE_RESOLVED) != 0)
			goto cleanup;
		if (i != 0)
			conns[i].pd = conns[0].pd;
		if (rdma_setup_qp(&conns[i]) != 0 ||
		    rdma_connect(conns[i].id, &param) != 0 ||
		    rdma_get_cm_event(conns[i].ec, &event) != 0 ||
		    event->event != RDMA_CM_EVENT_ESTABLISHED)
			goto cleanup;
		rdma_ack_cm_event(event);
		event = NULL;
	}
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
	if (rdma_send(&conns[0], &metadata, sizeof(metadata)) != 0 ||
	    rdma_post_recv(&conns[0], &region, sizeof(region), &region_mr) != 0 ||
	    rdma_wait_cq(conns[0].cq) != 0 || region.type != RDMA_SYNC_REGION ||
	    region.data_len != snapshot_len)
		goto cleanup;
	if (snapshot_len != 0) {
		if (rdma_write_snapshot(conns, snapshot, snapshot_len, &region,
		                        &transfer_start, &transfer_end) != 0)
			goto cleanup;
		log_sync_rate("RDMA", "master", snapshot_len,
		              &transfer_start, &transfer_end);
	}
	if (rdma_send(&conns[0], &finished, sizeof(finished)) != 0 ||
	    rdma_post_recv(&conns[0], &ack, sizeof(ack), &ack_mr) != 0 ||
	    rdma_wait_cq(conns[0].cq) != 0 || ack.type != RDMA_SYNC_ACK ||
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
	for (int i = RDMA_DATA_QP_COUNT - 1; i >= 0; --i)
		rdma_conn_cleanup(&conns[i]);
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
	rdma_conn_t conns[RDMA_DATA_QP_COUNT] = {0};
	struct sockaddr_in addr = {0};
	struct rdma_conn_param param = {0};
	struct rdma_cm_event *event = NULL;
	rdma_sync_metadata_t metadata = {0};
	rdma_sync_region_t region = {0};
	rdma_sync_result_t result = {0};
	struct ibv_mr *metadata_mr = NULL;
	struct ibv_mr *result_mr = NULL;
	char *snapshot = NULL;
	struct ibv_mr *snapshot_mr = NULL;
	void *inst = NULL;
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
	    send_repl_handshake(control_fd, KVS_REPL_FULL_RDMA) != 0)
		goto cleanup;
	close(control_fd);
	control_fd = -1;
	param.initiator_depth = 1;
	param.responder_resources = 1;
	param.retry_count = 7;
	param.rnr_retry_count = 7;
	for (unsigned int i = 0; i < RDMA_DATA_QP_COUNT; ++i) {
		if (rdma_get_cm_event(ec, &event) != 0 ||
		    event->event != RDMA_CM_EVENT_CONNECT_REQUEST)
			goto cleanup;
		conns[i].id = event->id;
		if (i != 0)
			conns[i].pd = conns[0].pd;
		if (rdma_setup_qp(&conns[i]) != 0 ||
		    (i == 0 && rdma_post_recv(&conns[i], &metadata,
		                              sizeof(metadata), &metadata_mr) != 0) ||
		    rdma_accept(conns[i].id, &param) != 0)
			goto cleanup;
		rdma_ack_cm_event(event);
		event = NULL;
		conns[i].ec = ec;
		if (rdma_next_event(&conns[i], RDMA_CM_EVENT_ESTABLISHED) != 0)
			goto cleanup;
		conns[i].ec = NULL;
	}
	if (rdma_wait_cq(conns[0].cq) != 0 || metadata.type != RDMA_SYNC_METADATA ||
	    metadata.status != 0 || metadata.data_len > SIZE_MAX)
		goto cleanup;
	if (metadata.data_len > UINT32_MAX)
		goto cleanup;
	if (metadata.data_len != 0) {
		snapshot = mem_alloc((size_t)metadata.data_len);
		if (snapshot == NULL)
			goto cleanup;
		snapshot_mr = ibv_reg_mr(conns[0].pd, snapshot, (size_t)metadata.data_len,
		                          IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
		if (snapshot_mr == NULL)
			goto cleanup;
	}
	region.type = RDMA_SYNC_REGION;
	region.data_len = (uint32_t)metadata.data_len;
	region.remote_addr = snapshot_mr == NULL ? 0 : (uint64_t)snapshot_mr->addr;
	region.remote_rkey = snapshot_mr == NULL ? 0 : snapshot_mr->rkey;
	if (rdma_send(&conns[0], &region, sizeof(region)) != 0 ||
	    rdma_post_recv(&conns[0], &result, sizeof(result), &result_mr) != 0 ||
	    rdma_wait_cq(conns[0].cq) != 0 || result.type != RDMA_SYNC_FINISHED ||
	    result.status != 0)
		goto cleanup;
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
	if (rdma_send(&conns[0], &result, sizeof(result)) != 0)
		goto cleanup;
	ret = 0;
cleanup:
	if (event != NULL) rdma_ack_cm_event(event);
	for (int i = RDMA_DATA_QP_COUNT - 1; i >= 0; --i) {
		if (conns[i].id != NULL && conns[i].id->qp != NULL)
			rdma_destroy_qp(conns[i].id);
	}
	if (metadata_mr != NULL) ibv_dereg_mr(metadata_mr);
	if (result_mr != NULL) ibv_dereg_mr(result_mr);
	if (snapshot_mr != NULL) ibv_dereg_mr(snapshot_mr);
	if (snapshot != NULL) mem_free(snapshot);
	if (control_fd >= 0) close(control_fd);
	for (int i = RDMA_DATA_QP_COUNT - 1; i >= 0; --i) {
		if (conns[i].id != NULL)
			rdma_destroy_id(conns[i].id);
		if (conns[i].cq != NULL)
			ibv_destroy_cq(conns[i].cq);
	}
	if (conns[0].pd != NULL) ibv_dealloc_pd(conns[0].pd);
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
				uint64_t generation = repl_disconnect_snapshot();
				if (sendfile_sync_slave() != 0) {
					fprintf(stderr, "从节点 sendfile 首次同步失败\n");
					return NULL;
				}
				/* 首次快照完成后不再重复执行首同步；主节点断开只报告一次。 */
				wait_for_repl_disconnect(generation);
				fprintf(stderr, "从节点: 主节点连接已断开，停止 sendfile 重试\n");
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

int kvs_replication_start(unsigned short port, int is_master)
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

	// RDMA 线程与服务器生命周期一致，不需要主线程等待；分离后由系统在线程退出时自动回收资源。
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
		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
			if (wait_socket_ready(fd, POLLIN) == 0)
				continue;
			return -1;
		}
		if (n == 0) {
			errno = ECONNRESET;
			return -1;
		}
		if (n < 0) return -1;
		received += (size_t)n;
	}
	return 0;
}

static void prefault_receive_buffer(void *buffer, size_t length)
{
	long configured_page_size;
	size_t page_size;
	uintptr_t start;
	uintptr_t end;
	uintptr_t address;

	if (buffer == NULL || length == 0)
		return;
	configured_page_size = sysconf(_SC_PAGESIZE);
	page_size = configured_page_size > 0
		? (size_t)configured_page_size : 4096U;
	start = (uintptr_t)buffer;
	if (length > UINTPTR_MAX - start)
		return;
	end = start + length;

	/* 先触碰缓冲区首地址，再触碰后续每个虚拟内存页的起始地址。 */
	*(volatile unsigned char *)start = 0;
	address = start - start % page_size;
	if (address > UINTPTR_MAX - page_size)
		return;
	address += page_size;
	while (address < end) {
		*(volatile unsigned char *)address = 0;
		if (address > UINTPTR_MAX - page_size)
			break;
		address += page_size;
	}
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

enum {
	SENDFILE_SYNC_READY = 1,
	SENDFILE_SYNC_START = 2,
	SENDFILE_SYNC_START_ACK = 3,
	SENDFILE_SYNC_RECEIVED = 4,
	SENDFILE_SYNC_ACK = 5
};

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
	int client_fd = -1, file_fd = -1, result = -1;
	int saved_errno = 0;
	const char *stage = "等待从节点全量同步连接";
	struct sockaddr_in peer = {0};
	socklen_t peer_len = sizeof(peer);
	size_t snapshot_len = 0;
	void *inst = sync_engine_instance();
	repl_forwarder_t forwarder = {.forward_fd = -1};
	int forwarder_started = 0;
	int tcp_cork_enabled = 0;

	client_fd = wait_full_sync_connection(KVS_REPL_FULL_SENDFILE);
	stage = "读取从节点地址";
	if (client_fd < 0 ||
	    getpeername(client_fd, (struct sockaddr *)&peer, &peer_len) != 0)
		goto cleanup;
	{
		char slave_ip[INET_ADDRSTRLEN];
		stage = "建立增量同步通道";
		if (inet_ntop(AF_INET, &peer.sin_addr, slave_ip, sizeof(slave_ip)) == NULL ||
		    start_repl_forwarder(slave_ip, &forwarder) != 0) goto cleanup;
		forwarder_started = 1;
	}
	{
		FILE *tmp = tmpfile();
		uint64_t net_len;
		off_t offset = 0;
		stage = "创建临时快照文件";
		if (tmp == NULL) {
			goto cleanup;
		}
		stage = "直接生成临时文件快照";
		if (inst == NULL ||
		    kvs_sendfile_rdb_create(inst, fileno(tmp), &snapshot_len) != 0) {
			if (tmp != NULL) fclose(tmp);
			goto cleanup;
		}
		net_len = host_to_net64((uint64_t)snapshot_len);
		file_fd = dup(fileno(tmp));
		fclose(tmp);
		if (file_fd < 0)
			goto cleanup;
		stage = "发送快照长度";
		if (sync_send_all(client_fd, (const char *)&net_len,
		                  sizeof(net_len)) != 0) goto cleanup;
		stage = "等待从节点 READY";
		{
			uint8_t ready;

			if (tcp_recv_all(client_fd, &ready, sizeof(ready)) != 0)
				goto cleanup;
			if (ready != SENDFILE_SYNC_READY) {
				errno = EPROTO;
				goto cleanup;
			}
		}
		stage = "发送 START";
		{
			uint8_t start = SENDFILE_SYNC_START;

			if (sync_send_all(client_fd, &start, sizeof(start)) != 0)
				goto cleanup;
		}
		stage = "等待从节点 START_ACK";
		{
			uint8_t start_ack;

			if (tcp_recv_all(client_fd, &start_ack,
			                 sizeof(start_ack)) != 0)
				goto cleanup;
			if (start_ack != SENDFILE_SYNC_START_ACK) {
				errno = EPROTO;
				goto cleanup;
			}
		}
		stage = "启用 TCP_CORK";
		{
			int enabled = 1;

			if (setsockopt(client_fd, IPPROTO_TCP, TCP_CORK,
			               &enabled, sizeof(enabled)) != 0)
				goto cleanup;
			tcp_cork_enabled = 1;
		}
		stage = "sendfile 发送快照";
		while ((size_t)offset < snapshot_len) {
			size_t left = snapshot_len - (size_t)offset;
			ssize_t sent = sendfile(client_fd, file_fd, &offset, left);
			if (sent < 0 && errno == EINTR) continue;
			if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
				if (wait_socket_ready(client_fd, POLLOUT) == 0)
					continue;
				goto cleanup;
			}
			if (sent <= 0) {
				if (sent == 0) errno = EIO;
				goto cleanup;
			}
		}
		stage = "关闭 TCP_CORK";
		{
			int enabled = 0;

			if (setsockopt(client_fd, IPPROTO_TCP, TCP_CORK,
			               &enabled, sizeof(enabled)) != 0)
				goto cleanup;
			tcp_cork_enabled = 0;
		}
	}
	{
		uint8_t received;
		stage = "等待从节点 RECEIVED";
		if (tcp_recv_all(client_fd, &received, sizeof(received)) != 0)
			goto cleanup;
		if (received != SENDFILE_SYNC_RECEIVED) {
			errno = EPROTO;
			goto cleanup;
		}
	}
	{
		uint8_t ack;
		stage = "等待从节点快照 ACK";
		if (tcp_recv_all(client_fd, &ack, sizeof(ack)) != 0)
			goto cleanup;
		if (ack != SENDFILE_SYNC_ACK) {
			errno = EPROTO;
			goto cleanup;
		}
	}
	stage = "运行增量同步";
	run_repl_forwarder(&forwarder);
	result = 0;
cleanup:
	saved_errno = errno;
	if (tcp_cork_enabled && client_fd >= 0) {
		int enabled = 0;

		(void)setsockopt(client_fd, IPPROTO_TCP, TCP_CORK,
		                 &enabled, sizeof(enabled));
	}
	if (result != 0)
		fprintf(stderr, "主节点 sendfile 同步阶段失败: %s%s%s\n", stage,
		        saved_errno != 0 ? ": " : "",
		        saved_errno != 0 ? strerror(saved_errno) : "");
	if (forwarder_started) stop_repl_forwarder(&forwarder);
	repl_queue_clear();
	if (file_fd >= 0) close(file_fd);
	if (client_fd >= 0) close(client_fd);
	return result;
}

static int sendfile_sync_slave(void)
{
	int fd = connect_tcp_port(g_config.server_ip, g_config.port);
	int saved_errno = 0;
	const char *stage = "连接主节点";
	uint64_t net_len, snapshot_len;
	struct timespec transfer_start, transfer_end;
	char *snapshot = NULL;
	void *inst = sync_engine_instance();
	uint8_t ready = SENDFILE_SYNC_READY;
	uint8_t start;
	uint8_t start_ack = SENDFILE_SYNC_START_ACK;
	uint8_t received = SENDFILE_SYNC_RECEIVED;
	uint8_t ack = SENDFILE_SYNC_ACK;
	if (fd < 0 || inst == NULL ||
	    send_repl_handshake(fd, KVS_REPL_FULL_SENDFILE) != 0) {
		fprintf(stderr, "从节点 sendfile connect %s:%d 失败或引擎无效: %s\n",
		        g_config.server_ip, g_config.port,
		        fd < 0 ? strerror(errno) : g_config.ENGINE);
		if (fd >= 0) close(fd);
		return -1;
	}
	stage = "接收快照长度";
	if (tcp_recv_all(fd, &net_len, sizeof(net_len)) != 0) goto fail;
	snapshot_len = net_to_host64(net_len);
	if (snapshot_len > SIZE_MAX) {
		errno = EOVERFLOW;
		goto fail;
	}
	if (snapshot_len != 0) {
		stage = "分配快照接收内存";
		snapshot = mem_alloc((size_t)snapshot_len);
		if (snapshot == NULL) {
			errno = ENOMEM;
			goto fail;
		}
		stage = "预触碰快照接收内存";
		prefault_receive_buffer(snapshot, (size_t)snapshot_len);
	}
	stage = "发送 READY";
	if (sync_send_all(fd, &ready, sizeof(ready)) != 0) goto fail;
	stage = "等待 START";
	if (tcp_recv_all(fd, &start, sizeof(start)) != 0) goto fail;
	if (start != SENDFILE_SYNC_START) {
		errno = EPROTO;
		goto fail;
	}
	stage = "发送 START_ACK";
	if (sync_send_all(fd, &start_ack, sizeof(start_ack)) != 0) goto fail;
	stage = "启动传输计时";
	if (clock_gettime(CLOCK_MONOTONIC, &transfer_start) != 0) goto fail;
	if (snapshot_len != 0) {
		stage = "接收快照数据";
		if (tcp_recv_all(fd, snapshot, (size_t)snapshot_len) != 0)
			goto fail;
	}
	stage = "结束传输计时";
	if (clock_gettime(CLOCK_MONOTONIC, &transfer_end) != 0) goto fail;
	stage = "发送 RECEIVED";
	if (sync_send_all(fd, &received, sizeof(received)) != 0) goto fail;
	log_sync_rate("SENDFILE", "slave", (size_t)snapshot_len,
	              &transfer_start, &transfer_end);
	if (snapshot_len != 0) {
		stage = "加载内存快照";
		if (kvs_rdma_rdb_load(inst, snapshot, (size_t)snapshot_len) != 0) {
			fprintf(stderr, "从节点: sendfile 快照解析失败 engine=%s len=%zu\n",
			        g_config.ENGINE, (size_t)snapshot_len);
			goto fail;
		}
	}
	stage = "发送快照 ACK";
	if (sync_send_all(fd, &ack, sizeof(ack)) != 0) goto fail;
	if (snapshot != NULL) mem_free(snapshot);
	close(fd);
	return 0;
fail:
	saved_errno = errno;
	fprintf(stderr, "从节点 sendfile 同步阶段失败: %s%s%s\n", stage,
	        saved_errno != 0 ? ": " : "",
	        saved_errno != 0 ? strerror(saved_errno) : "");
	if (snapshot != NULL) mem_free(snapshot);
	close(fd);
	return -1;
}
