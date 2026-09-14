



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
// 主节点通过 SEND 只发送元数据，真正的快照内容由从节点 RDMA READ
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

//=========================================增量同步/ebpf接口↑=====================================================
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

/*
 * eBPF map fd 只在主节点完成首次同步并加载探针后有效。
 * execute_request() 运行在线程/协程侧，发送循环运行在后台线程，
 * 因此 fd 使用原子变量，消息链表使用互斥锁和条件变量保护。
 */
static _Atomic int repl_write_marks_fd = -1;//原子变量,存放ebpf的write_marks 映射文件描述符
static pthread_mutex_t repl_queue_mutex = PTHREAD_MUTEX_INITIALIZER;//互斥锁,保护复制消息链表的并发读写
static pthread_cond_t repl_queue_cond = PTHREAD_COND_INITIALIZER;//条件变量
static repl_message_t *repl_queue_head;//副本消息头指针,用于快速取出
static repl_message_t *repl_queue_tail;//副本消息尾指针,用于快速插入

//把请求深拷贝成一块连续 RESP2 内存,所有长度来自 argv_len,既不依赖 strlen,也不设置 key/value 固定上限。
/*static int encode_repl_request(const resp_request_t *request,
			       char **out_data, size_t *out_len)
{
	char number[32];
	size_t total = 0;
	char *data;
	char *cursor;
	int n;

	if (request == NULL || out_data == NULL || out_len == NULL ||
	    request->argc <= 0 || request->argv == NULL || request->argv_len == NULL)
		return -1;

	n = snprintf(number, sizeof(number), "*%d\r\n", request->argc);
	if (n <= 0 || (size_t)n >= sizeof(number))
		return -1;
	total = (size_t)n;
	for (int i = 0; i < request->argc; i++) {
		size_t arg_len = request->argv_len[i];
		if (request->argv[i] == NULL)
			return -1;
		n = snprintf(number, sizeof(number), "$%zu\r\n", arg_len);
		if (n <= 0 || (size_t)n >= sizeof(number) ||
		    total > SIZE_MAX - (size_t)n ||
		    total + (size_t)n > SIZE_MAX - arg_len ||
		    total + (size_t)n + arg_len > SIZE_MAX - 2)
			return -1;
		total += (size_t)n + arg_len + 2;
	}

	//sprintf 会写入临时的字符串结尾，额外保留一个字节
	data = malloc(total + 1);
	if (data == NULL)
		return -1;
	cursor = data;
	cursor += sprintf(cursor, "*%d\r\n", request->argc);
	for (int i = 0; i < request->argc; i++) {
		cursor += sprintf(cursor, "$%zu\r\n", request->argv_len[i]);
		memcpy(cursor, request->argv[i], request->argv_len[i]);
		cursor += request->argv_len[i];
		memcpy(cursor, "\r\n", 2);
		cursor += 2;
	}
	*out_data = data;
	*out_len = total;
	return 0;
}
*/

/*
 * 在 execute_request() 函数体入口调用。
 * uprobe 先于函数体执行，所以 map 中应该已经存在本线程的写命令标记。
 * 地址必须与当前 request 完全一致，避免线程 ID 复用或旧标记造成误复制。
 */
void repl_capture_request(resp_request_t *request)//根据pid寻找repl_bpf.c已注册请求地址,对比当前处理的请求地址是否一致,并拷贝到复制队列
{
	struct repl_write_mark mark = {0};
	repl_message_t *message;
	uint64_t pid_tgid;
	int map_fd = atomic_load_explicit(&repl_write_marks_fd, memory_order_acquire);//保证并发下原子读取

	if (map_fd < 0 || request == NULL)
		return;
	pid_tgid = ((uint64_t)(uint32_t)getpid() << 32) |
	            (uint32_t)syscall(SYS_gettid);
	if (bpf_map_lookup_elem(map_fd, &pid_tgid, &mark) != 0)//eBPF 辅助函数,按pid_tgid查找 bpf_map,找到返回repl_write_mark指针
		return;
	//标记只允许消费一次,无论地址检查和后续内存分配是否成功
	(void)bpf_map_delete_elem(map_fd, &pid_tgid);
	if (mark.request_addr != (uint64_t)(uintptr_t)request)
		return;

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

//加载 BPF、挂载当前进程的 execute_request(),然后持续消费事件. 本函数运行在主节点后台线程中,因此 kvstore 仍只有一个 main
static void run_ebpf_forwarder(const char *slave_ip){

	const char *exe_path = "/proc/self/exe";
	struct bpf_object *object = NULL;
	struct bpf_program *program;
	struct bpf_link *link = NULL;
	struct bpf_uprobe_opts options = {0};
	struct sockaddr_in address = {0};
	int forward_fd = -1;
	long offset;
	int marks_fd = -1;

	address.sin_family = AF_INET;
	address.sin_port = htons(g_config.m2s_port);
	if (inet_pton(AF_INET, slave_ip, &address.sin_addr) != 1)
		goto cleanup;
	//从节点的 RDMA 线程和 2003 监听协程并发启动，监听端口可能稍晚准备好，因此做少量重试，避免首次同步成功后偶发连接失败。
	for (int retry = 0; retry < 30; retry++) {
		forward_fd = socket(AF_INET, SOCK_STREAM, 0);
		if (forward_fd >= 0 &&
		    connect(forward_fd, (struct sockaddr *)&address, sizeof(address)) == 0)
			break;
		if (forward_fd >= 0) close(forward_fd);
		forward_fd = -1;
		usleep(100000);
	}
	if (forward_fd < 0) {
		perror("连接从节点增量端口");
		goto cleanup;
	}
	
	object = bpf_object__open_file("src/ebpf/repl_bpf.o", NULL);
	if (libbpf_get_error(object)) {
		object = NULL;
		fprintf(stderr, "打开 src/ebpf/repl_bpf.o 失败\n");
		goto cleanup;
	}
	if (bpf_object__load(object) != 0) {
		fprintf(stderr, "加载 eBPF 失败，请使用 root 或授予 BPF 权限\n");
		goto cleanup;
	}
	program = bpf_object__find_program_by_name(object, "capture_write_command");
	marks_fd = bpf_object__find_map_fd_by_name(object, "write_marks");
	offset = find_function_offset(exe_path, "execute_request");
	if (program == NULL || marks_fd < 0 || offset < 0) {
		fprintf(stderr, "找不到 execute_request 符号或 write_marks map\n");
		goto cleanup;
	}
	//先公开 map fd,再挂载探针. 探针尚未挂载时查询只会返回不存在;反过来会产生探针已经写入、用户态却尚不能消费标记的窗口
	atomic_store_explicit(&repl_write_marks_fd, marks_fd, memory_order_release);
	options.sz = sizeof(options);
	options.retprobe = false;
	link = bpf_program__attach_uprobe_opts(program, getpid(), exe_path,
	                                        (size_t)offset, &options);
	if (libbpf_get_error(link)) {
		link = NULL;
		fprintf(stderr, "挂载 execute_request uprobe 失败\n");
		goto cleanup;
	}
	//printf("主节点: eBPF 增量同步已启动，从节点=%s:%d\n",
	       slave_ip, REPL_TCP_PORT);
	while (1) {
		repl_message_t *message = repl_queue_pop();
		/* 请求已经在 execute_request() 中深拷贝，这里只负责完整发送。
		 * 不接收从节点响应，单条命令只调用一次 send_all()。 */
		if (send_all(forward_fd, message->data, message->len) != 0) {
			mem_free(message->data);
			mem_free(message);
			fprintf(stderr, "增量同步 TCP 发送失败\n");
			break;
		}
		mem_free(message->data);
		mem_free(message);
	}

cleanup:
	atomic_store_explicit(&repl_write_marks_fd, -1, memory_order_release);
	bpf_link__destroy(link);
	bpf_object__close(object);
	if (forward_fd >= 0) close(forward_fd);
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

			//执行当前完整请求。普通客户端需要响应，复制连接只负责单向回放。
			int response_len = execute_request(&request, &response);
			if (response_len < 0 || response == NULL) {
				connection_error = 1;
			} else if (!is_replication &&
			           send_all(fd, response, (size_t)response_len) != 0) {
				/* 2000 端口上的普通客户端仍然需要命令响应。
				 * 2003 端口是主节点到从节点的单向复制流，不发送 +OK，
				 * 避免主节点不接收响应时塞满从节点的 TCP 发送缓冲区。 */
				connection_error = 1;
			}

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
	//printf("listen port : %d\n", port);


	while (1) {
		socklen_t len = sizeof(struct sockaddr_in);
		int cli_fd = accept(fd, (struct sockaddr*)&remote, &len);
		if (cli_fd < 0)
			continue;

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

	ec = rdma_create_event_channel();//创建 RDMA 事件通道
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

	//阻塞等待从节点发来的连接请求,尚未hook到协程库,event->id 是新连接专用 id，listen_id 仍然只是监听器，两者不能混用。
	if (rdma_get_cm_event(ec, &event) != 0) {
		perror("rdma_get_cm_event");
		goto cleanup;
	}
	if (event->event != RDMA_CM_EVENT_CONNECT_REQUEST) {//判断是否是连接请求
		fprintf(stderr, "RDMA 事件错误: %s\n", rdma_event_str(event->event));
		rdma_ack_cm_event(event);//错误处理:确认事件,释放资源
		event = NULL;
		goto cleanup;
	}
	conn.ec = ec;
	conn.id = event->id;
	if (rdma_setup_qp(&conn) != 0) {//初始化连接(分配保护域,创建完成队列,绑定队列对(SQ,RQ))
		rdma_ack_cm_event(event);//错误处理:确认事件,释放资源
		event = NULL;
		goto cleanup;
	}

	param.initiator_depth = 1;      //允许从节点发起一个 RDMA Read
	param.responder_resources = 1;  //为对端 RDMA Read 保留一个资源
	param.retry_count = 7;
	param.rnr_retry_count = 7;      //对端尚未投递 RECV 时持续重试
	if (rdma_accept(conn.id, &param) != 0) {//接收rdma连接请求,向对端发送链接接受报文,建立队列
		perror("rdma_accept");
		rdma_ack_cm_event(event);
		event = NULL;
		goto cleanup;
	}
	rdma_ack_cm_event(event);//链接已建立,释放事件资源
	event = NULL;

	if (rdma_next_event(&conn, RDMA_CM_EVENT_ESTABLISHED) != 0)
		goto cleanup;
	//printf("主节点: RDMA QP 已连接\n");

	//首次同步:先准备 ACK 接收缓冲区,避免从节点发送 ACK 时没有已投递的 RECV;然后把快照元数据 SEND 给从节点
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
	//空数据库没有内容可读，此时只发送 data_len=0 的元数据,不能调用 ibv_reg_mr 注册一个 0 字节缓冲区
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
	//printf("主节点: 发送首次快照，大小=%zu 字节\n", snapshot_len);
	if (rdma_send(&conn, &info, sizeof(info)) != 0)
		goto snapshot_cleanup;
	
	if (rdma_wait_cq(conn.cq) == 0)//等待从节点完成 RDMA READ 后的 ACK,确保此时不能释放 MR.
		//printf("主节点: 从节点已完成首次同步\n");

	//首次同步结束后,在同一后台线程启动 eBPF 增量转发. RDMA CM 已经提供了从节点地址,直接使用它连接 2003 端口.
	struct sockaddr *peer = rdma_get_peer_addr(conn.id);
	if (peer != NULL && peer->sa_family == AF_INET) {
		char slave_ip[INET_ADDRSTRLEN];
		struct sockaddr_in *peer4 = (struct sockaddr_in *)peer;
		if (inet_ntop(AF_INET, &peer4->sin_addr, slave_ip,
		              sizeof(slave_ip)) != NULL)
			run_ebpf_forwarder(slave_ip);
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

//======================================从节点 RDMA 服务===============================================
void s_sync_server(void *arg)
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

	if (rdma_resolve_addr(conn.id, NULL, (struct sockaddr *)&dst, 3000) != 0 ||//主节点地址解析
	    rdma_next_event(&conn, RDMA_CM_EVENT_ADDR_RESOLVED) != 0) {
		perror("rdma_resolve_addr");
		rdma_conn_cleanup(&conn);
		return;
	}
	if (rdma_resolve_route(conn.id, 3000) != 0 ||//查询rdma路由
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
	if (rdma_connect(conn.id, &param) != 0 ||//建立连接
	    rdma_next_event(&conn, RDMA_CM_EVENT_ESTABLISHED) != 0) {
		perror("rdma_connect");
		rdma_conn_cleanup(&conn);
		return;
	}
	//printf("从节点: 已通过 RDMA 连接主节点 %s:%u\n",
	       g_config.server_ip, port);

	//从节点必须先投递 RECV，主节点随后才会 SEND 快照元数据。
	snapshot_info_t info = {0};
	struct ibv_mr *info_mr = NULL;
	if (rdma_post_recv(&conn, &info, sizeof(info), &info_mr) != 0)//投递接受队列,用info接收数据长度
		goto cleanup;
	if (rdma_wait_cq(conn.cq) != 0)
		goto sync_cleanup;
	//printf("从节点: 收到快照元数据，大小=%u 字节\n", info.data_len);
	if (info.data_len > 0) {
		char *snapshot = mem_alloc(info.data_len);
		struct ibv_mr *local_mr = NULL;
		struct ibv_sge sge = {0};
		struct ibv_send_wr wr = {0}, *bad = NULL;
		if (snapshot == NULL)
			goto sync_cleanup;
		local_mr = ibv_reg_mr(conn.pd, snapshot, info.data_len, IBV_ACCESS_LOCAL_WRITE);
		if (local_mr == NULL) {
			mem_free(snapshot);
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
		if (ibv_post_send(conn.id->qp, &wr, &bad) != 0 || rdma_wait_cq(conn.cq) != 0) {//读请求提交到发送队列
			ibv_dereg_mr(local_mr);
			mem_free(snapshot);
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
			mem_free(snapshot);
			goto sync_cleanup;
		}
		//printf("从节点: 首次快照加载完成\n");
		ibv_dereg_mr(local_mr);
		mem_free(snapshot);
	}
	/* 用 SEND 告诉主节点：本次 RDMA READ 和本地回放已经完成。 */
	snapshot_ack_t ack = {.ok = 1};
	(void)rdma_send(&conn, &ack, sizeof(ack));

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
