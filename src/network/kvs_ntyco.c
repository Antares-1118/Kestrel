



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
#include <rdma/rdma_cma.h>
#include <pthread.h>
#include "kvs_sync.h"
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <fcntl.h>
#include <gelf.h>
#include <libelf.h>
#include <stdatomic.h>
#include <sys/syscall.h>
#include "../ebpf/repl_common.h"
#define QP_DEPTH 16
#define CQ_DEPTH 16
#define REPL_TCP_PORT 2003
#define CLIENT_READ_BUFFER_SIZE 8192

typedef struct{
	char *buf;
	int capacity;//总容量
	int len;//当前数据长度
}recv_buf_t;//动态扩容缓冲区

typedef struct {
	int fd;
	int is_replication;
} reader_arg_t;//链接类型结构体,用于判断某连接是否来自主从同步服务

static msg_alloc_handler kvs_handler;

int slave_fd = -1;

//==========================================首次同步/RDMA接口↓================================================
// 主节点通过 RDMA CM private_data 交换快照元数据，真正的快照内容由从节点 RDMA READ
typedef struct {
	uint64_t remote_addr;
	uint32_t remote_rkey;
	uint32_t data_len;
} snapshot_info_t;

typedef struct {
	uint32_t ok;
} snapshot_ack_t;

//RDMA 连接上下文
//还需要在这个结构中加入内存注册(MR)/发送/接收缓冲区以及 CQ, 这里先只保存建立 QP 所必须的三个对象。后续真正发送快照时， 轮询线程。

typedef struct {
	struct rdma_event_channel *ec;	//事件通道
	struct rdma_cm_id *id;			//连接管理器id
	struct ibv_pd *pd;				//保护域
	struct ibv_cq *cq;				//完成队列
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
    recv_buf->len = 0;
}

void recv_buf_free(recv_buf_t *recv_buf)//释放缓冲区
{
    if (recv_buf->buf)
    {
        free(recv_buf->buf);
        recv_buf->buf = NULL;
    }
    recv_buf->capacity = 0;
    recv_buf->len = 0;
}

int recv_buf_append(recv_buf_t *recv_buf, const char *tmp_buf, int recv_len){//缓冲区扩容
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

static void recv_buf_consume(recv_buf_t *recv_buf, size_t consumed){//缓冲区消费
	//移除已解析请求,保留缓冲区中尚未处理的粘包数据。
	memmove(recv_buf->buf, recv_buf->buf + consumed,
	        (size_t)recv_buf->len - consumed);
	recv_buf->len -= (int)consumed;
	recv_buf->buf[recv_buf->len] = '\0';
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

//=========================================增量同步/ebpf接口↓=====================================================
/*
 * 根据 ELF 符号表找到 execute_request() 在可执行文件中的文件偏移。
 * 当前系统的 libbpf 版本较旧，不能通过 func_name 自动查找 uprobe
 * 函数，因此这里使用 libelf 做一次简单的符号解析。
 */
static long find_function_offset(const char *path, const char *function_name)
{
	int fd = -1;
	Elf *elf = NULL;
	Elf_Scn *section = NULL;
	GElf_Ehdr ehdr;
	long result = -1;

	if (elf_version(EV_CURRENT) == EV_NONE)
		return -1;
	fd = open(path, O_RDONLY);
	if (fd < 0)
		return -1;
	elf = elf_begin(fd, ELF_C_READ, NULL);
	if (elf == NULL || gelf_getehdr(elf, &ehdr) == NULL)
		goto cleanup;

	while ((section = elf_nextscn(elf, section)) != NULL) {
		GElf_Shdr shdr;
		Elf_Data *data;
		if (gelf_getshdr(section, &shdr) == NULL ||
		    (shdr.sh_type != SHT_SYMTAB && shdr.sh_type != SHT_DYNSYM))
			continue;
		data = elf_getdata(section, NULL);
		if (data == NULL || shdr.sh_entsize == 0)
			continue;
		for (size_t i = 0; i < shdr.sh_size / shdr.sh_entsize; i++) {
			GElf_Sym symbol;
			const char *name;
			if (gelf_getsym(data, (int)i, &symbol) == NULL)
				continue;
			name = elf_strptr(elf, shdr.sh_link, symbol.st_name);
			if (name == NULL || strcmp(name, function_name) != 0)
				continue;

			/* st_value 是虚拟地址，uprobe 需要文件偏移，因此找到包含
			 * 该符号的 PT_LOAD 段后进行地址换算。 */
			for (size_t j = 0; j < ehdr.e_phnum; j++) {
				GElf_Phdr phdr;
				if (gelf_getphdr(elf, (int)j, &phdr) == NULL ||
				    phdr.p_type != PT_LOAD)
					continue;
				if (symbol.st_value >= phdr.p_vaddr &&
				    symbol.st_value < phdr.p_vaddr + phdr.p_memsz) {
					result = (long)(phdr.p_offset + symbol.st_value - phdr.p_vaddr);
					goto cleanup;
				}
			}
		}
	}

cleanup:
	if (elf != NULL) elf_end(elf);
	if (fd >= 0) close(fd);
	return result;
}

typedef struct repl_message {//同步副本结构体
	char *data;
	size_t len;
	struct repl_message *next;
} repl_message_t;

//捕获开关在首次同步生成快照前发布。execute_request() 运行在线程/协程侧，发送循环运行在后台线程，因此状态使用原子变量，消息链表使用互斥锁和条件变量保护。

static _Atomic int repl_write_marks_fd = -1;//原子变量,存放ebpf的write_marks映射文件描述符
static _Atomic int repl_network_capture_enabled;//NETWORK模式下控制应用层直接捕获
static pthread_mutex_t repl_queue_mutex = PTHREAD_MUTEX_INITIALIZER;//互斥锁,保护复制消息链表的并发读写
static pthread_cond_t repl_queue_cond = PTHREAD_COND_INITIALIZER;//条件变量
static repl_message_t *repl_queue_head;//副本消息头指针,用于快速取出
static repl_message_t *repl_queue_tail;//副本消息尾指针,用于快速插入

static int is_replication_write_request(resp_request_t *request)
{
	if (request == NULL || request->argv == NULL || request->argc < 2 ||
	    request->argv[0] == NULL)
		return 0;

	if (strcmp(request->argv[0], "DEL") == 0)
		return request->argc == 2;
	if (strcmp(request->argv[0], "SET") == 0 ||
	    strcmp(request->argv[0], "MOD") == 0)
		return request->argc == 3;
	return 0;
}

static void repl_queue_push(resp_request_t *request)
{
	repl_message_t *message;

	message = mem_alloc(sizeof(*message));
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

//在 execute_request() 函数体入口调用。NETWORK 模式直接识别写命令，EBPF 模式消费 uprobe 留下的标记。
void repl_capture_request(resp_request_t *request)
{
	struct repl_write_mark mark = {0};
	uint64_t pid_tgid;
	int map_fd = atomic_load_explicit(&repl_write_marks_fd, memory_order_acquire);//保证并发下原子读取

	if (request == NULL)
		return;
	if (atomic_load_explicit(&repl_network_capture_enabled,
	                         memory_order_acquire)) {
		if (is_replication_write_request(request))
			repl_queue_push(request);
		return;
	}
	if (map_fd < 0)
		return;
	pid_tgid = ((uint64_t)(uint32_t)getpid() << 32) |
	            (uint32_t)syscall(SYS_gettid);
	if (bpf_map_lookup_elem(map_fd, &pid_tgid, &mark) != 0)//eBPF 辅助函数,按pid_tgid查找 bpf_map,找到返回repl_write_mark指针
		return;
	//标记只允许消费一次,无论地址检查和后续内存分配是否成功
	(void)bpf_map_delete_elem(map_fd, &pid_tgid);
	if (mark.request_addr != (uint64_t)(uintptr_t)request)
		return;
	repl_queue_push(request);
}

static repl_message_t *repl_queue_pop(void)//出队函数
{
	repl_message_t *message;
	pthread_mutex_lock(&repl_queue_mutex);
	while (repl_queue_head == NULL)
		pthread_cond_wait(&repl_queue_cond, &repl_queue_mutex);
	message = repl_queue_head;
	repl_queue_head = message->next;
	if (repl_queue_head == NULL)
		repl_queue_tail = NULL;
	pthread_mutex_unlock(&repl_queue_mutex);
	return message;
}

typedef struct {
	struct bpf_object *object;
	struct bpf_link *link;
	int forward_fd;
} repl_forwarder_t;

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
	atomic_store_explicit(&repl_write_marks_fd, -1, memory_order_release);
	if (forwarder->link != NULL)
		bpf_link__destroy(forwarder->link);
	if (forwarder->object != NULL)
		bpf_object__close(forwarder->object);
	if (forwarder->forward_fd >= 0)
		close(forwarder->forward_fd);
	forwarder->link = NULL;
	forwarder->object = NULL;
	forwarder->forward_fd = -1;
}

/* 在生成快照前建立增量连接。NETWORK 模式直接开启应用层捕获，
 * EBPF 模式继续加载 uprobe；两种模式在首次同步结束前都只入队。 */
static int start_repl_forwarder(const char *slave_ip,
				repl_forwarder_t *forwarder)
{
	const char *exe_path = "/proc/self/exe";
	struct bpf_program *program;
	struct bpf_uprobe_opts options = {0};
	struct sockaddr_in address = {0};
	long offset;
	int marks_fd = -1;

	if (forwarder == NULL)
		return -1;
	memset(forwarder, 0, sizeof(*forwarder));
	forwarder->forward_fd = -1;

	address.sin_family = AF_INET;
	address.sin_port = htons(g_config.m2s_port);
	if (inet_pton(AF_INET, slave_ip, &address.sin_addr) != 1)
		goto error;
	//从节点的 RDMA 线程和 2003 监听协程并发启动，监听端口可能稍晚准备好，因此做少量重试，避免首次同步成功后连接失败。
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
		perror("连接从节点增量端口");
		goto error;
	}

	if (strcmp(g_config.REPLICATION_MODE, "NETWORK") == 0) {
		atomic_store_explicit(&repl_network_capture_enabled, 1,
		                      memory_order_release);
		return 0;
	}
	if (strcmp(g_config.REPLICATION_MODE, "EBPF") != 0) {
		fprintf(stderr, "无效的 REPLICATION_MODE: %s\n",
		        g_config.REPLICATION_MODE);
		goto error;
	}
	
	forwarder->object = bpf_object__open_file("src/ebpf/repl_bpf.o", NULL);
	if (libbpf_get_error(forwarder->object)) {
		forwarder->object = NULL;
		fprintf(stderr, "打开 src/ebpf/repl_bpf.o 失败\n");
		goto error;
	}
	if (bpf_object__load(forwarder->object) != 0) {
		fprintf(stderr, "加载 eBPF 失败，请使用 root 或授予 BPF 权限\n");
		goto error;
	}
	program = bpf_object__find_program_by_name(forwarder->object,
	                                           "capture_write_command");
	marks_fd = bpf_object__find_map_fd_by_name(forwarder->object,
	                                            "write_marks");
	offset = find_function_offset(exe_path, "execute_request");
	if (program == NULL || marks_fd < 0 || offset < 0) {
		fprintf(stderr, "找不到 execute_request 符号或 write_marks map\n");
		goto error;
	}
	options.sz = sizeof(options);
	options.retprobe = false;
	forwarder->link = bpf_program__attach_uprobe_opts(program, getpid(),
	                                                  exe_path,
	                                                  (size_t)offset,
	                                                  &options);
	if (libbpf_get_error(forwarder->link)) {
		forwarder->link = NULL;
		fprintf(stderr, "挂载 execute_request uprobe 失败\n");
		goto error;
	}

	atomic_store_explicit(&repl_write_marks_fd, marks_fd, memory_order_release);
	return 0;

error:
	stop_repl_forwarder(forwarder);
	return -1;
}

//首次同步 ACK 后消费同步期间的缓存，并继续转发后续实时增量。
static void run_repl_forwarder(repl_forwarder_t *forwarder)
{
	while (1) {
		repl_message_t *message = repl_queue_pop();
		//请求已经在 execute_request() 中深拷贝,这里只负责完整发送,不接收从节点响应,单条命令只调用一次 send_all()
		if (send_all(forwarder->forward_fd, message->data, message->len) != 0) {
			mem_free(message->data);
			mem_free(message);
			fprintf(stderr, "增量同步 TCP 发送失败\n");
			break;
		}
		mem_free(message->data);
		mem_free(message);
	}
}

static int is_read_command(resp_request_t *request)
{
	if (request == NULL || request->argc == 0 || request->argv[0] == NULL)
		return 0;

	//从节点仅允许执行不会修改数据的命令。
	return strcmp(request->argv[0], "GET") == 0 ||
	       strcmp(request->argv[0], "EXIST") == 0;
}

//=======================================客户端服务↓===============================================
void server_reader(void *arg) {
	reader_arg_t *reader_arg = arg;
	int fd = reader_arg->fd;
	int is_replication = reader_arg->is_replication;
	mem_free(reader_arg);
	recv_buf_t recv_buf;
	recv_buf_t response_buf;
	recv_buf_init(&recv_buf);
	recv_buf_init(&response_buf);
	int connection_error = 0;

	while (!connection_error) {//接收请求字节流并扩容缓冲区
		char tmp_buf[CLIENT_READ_BUFFER_SIZE];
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

			if(strcmp(g_config.ROLE, "SLAVE")==0){
			//从节点拒绝客户端写请求,但允许主节点复制流写入。
					if (!is_replication && !is_read_command(&request)) {
						static const char readonly[] = "-READONLY replica\r\n";
						if (recv_buf_append(&response_buf, readonly,
						                    sizeof(readonly) - 1) <= 0)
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

			//执行当前完整请求。普通客户端需要响应，复制连接只负责单向回放。
			int response_len = execute_request(&request, &response);
			if (response_len < 0 || response == NULL) {
				connection_error = 1;
			} else if (!is_replication &&
			           recv_buf_append(&response_buf, response,
			                           response_len) <= 0) {
				/* 2000 端口上的普通客户端仍然需要命令响应。
				 * 2003 端口是主节点到从节点的单向复制流，不发送 +OK，
				 * 普通客户端响应先拼接，当前接收批次处理完后统一发送。 */
				connection_error = 1;
			}

			if (response != NULL)
				mem_free(response);
			recv_buf_consume(&recv_buf, consumed);
			resp_request_free(&request);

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
	//printf("listen port : %d\n", port);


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
void m_sync_server(void *arg)
{
	unsigned short port = *(unsigned short *)arg;
	struct rdma_event_channel *ec = NULL;
	struct rdma_cm_id *listen_id = NULL;
	struct rdma_cm_event *event = NULL;
	rdma_conn_t conn = {0};
	struct sockaddr_in addr = {0};
	struct rdma_conn_param param = {0};

	// 首次同步相关资源。现在 snapshot_info_t 不再通过 IBV_WR_SEND 发送，而是作为 rdma_accept() 的 private_data 随连接建立过程交给从节点
	snapshot_ack_t ack = {0};
	struct ibv_mr *ack_mr = NULL;
	void *inst = NULL;
	char *snapshot = NULL;
	size_t snapshot_len = 0;
	struct ibv_mr *snapshot_mr = NULL;
	snapshot_info_t info = {0};
	repl_forwarder_t forwarder = {.forward_fd = -1};
	int forwarder_started = 0;

	ec = rdma_create_event_channel();//创建 RDMA 连接管理事件通道
	if (ec == NULL) { perror("rdma_create_event_channel"); return; }
	if (rdma_create_id(ec, &listen_id, NULL, RDMA_PS_TCP) != 0) {//创建连接管理器,分配listen_id
		perror("rdma_create_id");
		goto cleanup;
	}

	addr.sin_family = AF_INET;
	addr.sin_port = htons(port);
	addr.sin_addr.s_addr = htonl(INADDR_ANY);
	if (rdma_bind_addr(listen_id, (struct sockaddr *)&addr) != 0) {//绑定地址
		perror("rdma_bind_addr");
		goto cleanup;
	}
	if (rdma_listen(listen_id, 8) != 0) {//监听rdma链接
		perror("rdma_listen");
		goto cleanup;
	}
	//printf("主节点 RDMA 监听端口: %u\n", port);

	//阻塞等待从节点发来的连接请求,event->id 是新连接专用 id，listen_id 仍然只是监听器，两者不能混用。
	if (rdma_get_cm_event(ec, &event) != 0) {
		perror("rdma_get_cm_event");
		goto cleanup;
	}
	if (event->event != RDMA_CM_EVENT_CONNECT_REQUEST) {
		fprintf(stderr, "RDMA 事件错误: %s\n", rdma_event_str(event->event));
		goto cleanup;
	}

	conn.ec = ec;
	conn.id = event->id;
	if (rdma_setup_qp(&conn) != 0)//创建PD保护域,创建完成队列CQ,绑定队列对(SQ,RQ)
		goto cleanup;

	/* 在生成快照之前开始捕获。RDMA 同步完成前不发送，写命令只会
	 * 积压在 repl_queue 中，收到从节点 ACK 后再按原顺序转发。 */
	{
		struct sockaddr *peer = rdma_get_peer_addr(conn.id);
		char slave_ip[INET_ADDRSTRLEN];

		if (peer == NULL || peer->sa_family != AF_INET ||
		    inet_ntop(AF_INET, &((struct sockaddr_in *)peer)->sin_addr,
		              slave_ip, sizeof(slave_ip)) == NULL ||
		    start_repl_forwarder(slave_ip, &forwarder) != 0) {
			fprintf(stderr, "主节点: 增量捕获启动失败\n");
			goto sync_cleanup;
		}
		forwarder_started = 1;
	}

	//private_data 必须在 rdma_accept() 时就准备好，所以主节点要先生成快照、注册 MR，得到 remote_addr/rkey/data_len。真正的快照数据仍不通过 SEND 发送。
	if (strcmp(g_config.ENGINE, "ARRAY") == 0) inst = &global_array;
	else if (strcmp(g_config.ENGINE, "RBTREE") == 0) inst = &global_rbtree;
	else if (strcmp(g_config.ENGINE, "HASH") == 0) inst = &global_hash;
	else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) inst = &global_skiptable;

	if (inst == NULL || kvs_rdma_rdb_create(inst, &snapshot, &snapshot_len) != 0 ||
	    snapshot_len > UINT32_MAX)
		goto sync_cleanup;

	//空数据库没有内容可读，data_len=0 时不注册 0 字节 MR。
	if (snapshot_len != 0) {
		snapshot_mr = ibv_reg_mr(conn.pd, snapshot, snapshot_len,
				IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
		if (snapshot_mr == NULL)
			goto sync_cleanup;
	}

	info.remote_addr = snapshot_mr == NULL ? 0 : (uint64_t)snapshot_mr->addr;
	info.remote_rkey = snapshot_mr == NULL ? 0 : snapshot_mr->rkey;
	info.data_len = (uint32_t)snapshot_len;

	//从节点拿到 private_data 后可能立刻 RDMA READ 并 SEND ACK，因此在 accept 之前先把 ACK 的 RECV 挂到 RQ。
	if (rdma_post_recv(&conn, &ack, sizeof(ack), &ack_mr) != 0)
		goto snapshot_cleanup;

	param.initiator_depth = 1;      //允许从节点发起一个 RDMA Read
	param.responder_resources = 1;  //为对端 RDMA Read 保留一个资源
	param.retry_count = 7;
	param.rnr_retry_count = 7;
	param.private_data = &info;
	param.private_data_len = sizeof(info);

	// 接受连接时把 addr/rkey/len 一并交给从节点，不再额外 rdma_send(info)
	if (rdma_accept(conn.id, &param) != 0) {
		perror("rdma_accept");
		goto snapshot_cleanup;
	}

	// CONNECT_REQUEST 事件直到 rdma_accept() 返回后才能确认
	rdma_ack_cm_event(event);
	event = NULL;

	if (rdma_next_event(&conn, RDMA_CM_EVENT_ESTABLISHED) != 0)
		goto snapshot_cleanup;
	//printf("主节点: RDMA QP 已连接, 快照元数据已通过 CM private_data 交给从节点\n");

	 
	if (rdma_wait_cq(conn.cq) != 0 || ack.ok != 1) {//轮询完成队列, 仅提交过接收从节点ack的请求
	//此时主节点不再 SEND 快照元数据, 也不 SEND 快照本体, 从节点使用 private_data 中的 addr/rkey/len 直接执行 RDMA READ
		fprintf(stderr, "主节点: 从节点首次同步失败\n");
		goto snapshot_cleanup;
	}

	//首次同步完成，现在开始发送同步期间缓存的命令，随后持续实时转发。
	run_repl_forwarder(&forwarder);
	stop_repl_forwarder(&forwarder);
	forwarder_started = 0;

snapshot_cleanup:
	if (snapshot_mr != NULL) {
		ibv_dereg_mr(snapshot_mr);
		snapshot_mr = NULL;
	}
sync_cleanup:
	if (forwarder_started) {
		stop_repl_forwarder(&forwarder);
		repl_queue_clear();
		forwarder_started = 0;
	}
	if (snapshot != NULL) {
		free(snapshot);
		snapshot = NULL;
	}
	if (ack_mr != NULL) {
		ibv_dereg_mr(ack_mr);
		ack_mr = NULL;
	}

cleanup:
	/* event 中的 private_data/连接参数由 CM 管理，ack event 后才释放。 */
	if (event != NULL) {
		rdma_ack_cm_event(event);
		event = NULL;
	}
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

//======================================从节点 RDMA 服务===============================================
void s_sync_server(void *arg)
{
	unsigned short port = *(unsigned short *)arg;
	rdma_conn_t conn = {0};
	struct sockaddr_in dst = {0};
	struct rdma_conn_param param = {0};
	struct rdma_cm_event *event = NULL;
	snapshot_info_t info = {0};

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

	//必须等路由解析完成后再创建 QP,此时 id->verbs 才可靠
	if (rdma_setup_qp(&conn) != 0) {
		rdma_conn_cleanup(&conn);
		return;
	}

	param.initiator_depth = 1;
	param.responder_resources = 1;
	param.retry_count = 7;
	param.rnr_retry_count = 7;
	if (rdma_connect(conn.id, &param) != 0) {
		perror("rdma_connect");
		goto cleanup;
	}

	// 不能再用 rdma_next_event() 等 ESTABLISHED, 因为它会立即 ack event, 而 private_data 的生命周期只到 rdma_ack_cm_event() 为止
	// 所以这里手工取事件, 先 memcpy 出 snapshot_info_t，再 ack
	if (rdma_get_cm_event(conn.ec, &event) != 0) {
		perror("rdma_get_cm_event");
		goto cleanup;
	}
	if (event->event != RDMA_CM_EVENT_ESTABLISHED) {
		fprintf(stderr, "RDMA 事件错误: got %s, expected ESTABLISHED\n",
		        rdma_event_str(event->event));
		goto cleanup;
	}
	if (event->param.conn.private_data == NULL ||
	    event->param.conn.private_data_len < sizeof(info)) {
		fprintf(stderr, "从节点: ESTABLISHED 事件没有有效的 snapshot_info private_data\n");
		goto cleanup;
	}
	memcpy(&info, event->param.conn.private_data, sizeof(info));
	rdma_ack_cm_event(event);
	event = NULL;

	//printf("从节点: 已连接主节点，快照大小=%u 字节\n", info.data_len);

	if (info.data_len > 0) {
		char *snapshot = mem_alloc(info.data_len);
		struct ibv_mr *local_mr = NULL;
		struct ibv_sge sge = {0};
		struct ibv_send_wr wr = {0}, *bad = NULL;
		void *inst = NULL;

		if (info.remote_addr == 0 || info.remote_rkey == 0) {
			fprintf(stderr, "从节点: 快照元数据无效\n");
			goto cleanup;
		}
		if (snapshot == NULL)
			goto cleanup;

		local_mr = ibv_reg_mr(conn.pd, snapshot, info.data_len, IBV_ACCESS_LOCAL_WRITE);
		if (local_mr == NULL) {
			mem_free(snapshot);
			goto cleanup;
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

		if (ibv_post_send(conn.id->qp, &wr, &bad) != 0 ||
		    rdma_wait_cq(conn.cq) != 0) {
			ibv_dereg_mr(local_mr);
			mem_free(snapshot);
			goto cleanup;
		}

		/* RDMA READ 完成后，快照内存才是完整的，才能交给解析器。 */
		if (strcmp(g_config.ENGINE, "ARRAY") == 0) inst = &global_array;
		else if (strcmp(g_config.ENGINE, "RBTREE") == 0) inst = &global_rbtree;
		else if (strcmp(g_config.ENGINE, "HASH") == 0) inst = &global_hash;
		else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) inst = &global_skiptable;

		if (inst == NULL || kvs_rdma_rdb_load(inst, snapshot, info.data_len) != 0) {
			fprintf(stderr, "从节点: 快照解析失败\n");
			ibv_dereg_mr(local_mr);
			mem_free(snapshot);
			goto cleanup;
		}

		ibv_dereg_mr(local_mr);
		mem_free(snapshot);
	}

	/* 仍保留应用层 ACK：告诉主节点 RDMA READ + 本地快照加载已经完成。
	 * 主节点没有发送快照数据；这个 SEND 方向是从节点 -> 主节点。 */
	{
		snapshot_ack_t ack = {.ok = 1};
		if (rdma_send(&conn, &ack, sizeof(ack)) != 0)
			fprintf(stderr, "从节点: 首次同步 ACK 发送失败\n");
	}

cleanup:
	if (event != NULL) {
		rdma_ack_cm_event(event);
		event = NULL;
	}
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
	mem_free(thread_arg);

	if (is_master)
		m_sync_server(&port);
	else
		s_sync_server(&port);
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
			fprintf(stderr, "主节点 RDMA 线程启动失败\n");
	}

	if(strcmp(g_config.ROLE, "SLAVE")==0){
		//从节点客户端服务和 RDMA 主从连接也分别运行，互不阻塞。
		nty_coroutine_create(&co, server, &port_1);
		//2003 专门接收 eBPF 转发的增量命令,不对普通客户端使用
		nty_coroutine_create(&repl_co, replication_server, &repl_port);
		if (start_rdma_thread((unsigned short)port_2, 0) != 0)
			fprintf(stderr, "从节点 RDMA 线程启动失败\n");
	}
	nty_schedule_run();

}
