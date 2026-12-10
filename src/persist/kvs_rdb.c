#include <string.h>
#include <stdio.h>
#include "config.h"
#include "./kvstore.h"
#include "kvs_rdb.h"
#include <zlib.h>
#include "../config.h"
#include <fcntl.h>
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <liburing.h>

static rdb_save_metrics_t g_rdb_metrics;
static uint64_t g_serialize_start_ns;
static uint64_t g_serialize_io_wait_start_ns;
static uint64_t g_serialize_writer_init_start_ns;
static int g_rdb_snapshot_fd = -1;
static _Thread_local char g_rdb_temp_path[PATH_MAX];

int rdb_snapshot_fd_init(const char *path)
{
    struct stat fd_stat;
    struct stat path_stat;

    if (path == NULL)
        return -1;
    if (g_rdb_snapshot_fd >= 0 &&
        fstat(g_rdb_snapshot_fd, &fd_stat) == 0 &&
        stat(path, &path_stat) == 0 &&
        fd_stat.st_dev == path_stat.st_dev &&
        fd_stat.st_ino == path_stat.st_ino)
        return 0;
    rdb_snapshot_fd_destroy();
    g_rdb_snapshot_fd = open(path, O_RDWR | O_CREAT, 0644);
    return g_rdb_snapshot_fd >= 0 ? 0 : -1;
}

void rdb_snapshot_fd_destroy(void)
{
    if (g_rdb_snapshot_fd >= 0)
        close(g_rdb_snapshot_fd);
    g_rdb_snapshot_fd = -1;
}

int rdb_snapshot_fd_prepare(const char *path)
{
    /* 临时文件与目标位于同一目录，保存失败时不会破坏旧快照。 */
    if (!path) { errno = EINVAL; return -1; }
    int n = snprintf(g_rdb_temp_path, sizeof(g_rdb_temp_path), "%s.tmp-XXXXXX", path);
    if (n < 0 || (size_t)n >= sizeof(g_rdb_temp_path)) {
        g_rdb_temp_path[0] = '\0';
        errno = ENAMETOOLONG;
        return -1;
    }
    int fd = mkstemp(g_rdb_temp_path);
    if (fd < 0) g_rdb_temp_path[0] = '\0';
    return fd;
}

int rdb_snapshot_fd_commit(int fd, const char *path)
{
    /* 调用方已收齐全部写完成事件，先同步文件，再原子替换旧快照。 */
    uint64_t start = rdb_metrics_now_ns();
    int rc;
    do { rc = fsync(fd); } while (rc < 0 && errno == EINTR);
    /* 保留状态文件字段布局，该字段现在记录 fsync 耗时。 */
    g_rdb_metrics.fdatasync_ns += rdb_metrics_now_ns() - start;
    if (rc < 0) return -1;
    start = rdb_metrics_now_ns();
    rc = rename(g_rdb_temp_path, path);
    g_rdb_metrics.rename_ns += rdb_metrics_now_ns() - start;
    if (rc == 0) g_rdb_temp_path[0] = '\0';
    return rc;
}

void rdb_snapshot_fd_release(int fd)
{
    int saved = errno;
    if (fd >= 0 && fd != g_rdb_snapshot_fd)
        close(fd);
    if (g_rdb_temp_path[0]) {
        unlink(g_rdb_temp_path);
        g_rdb_temp_path[0] = '\0';
    }
    errno = saved;
}

uint64_t rdb_metrics_now_ns(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        return 0;
    return (uint64_t)now.tv_sec * UINT64_C(1000000000) +
           (uint64_t)now.tv_nsec;
}

static uint64_t metrics_elapsed(uint64_t start)
{
    uint64_t finish = rdb_metrics_now_ns();

    return start != 0 && finish >= start ? finish - start : 0;
}

void rdb_save_metrics_reset(void)
{
    memset(&g_rdb_metrics, 0, sizeof(g_rdb_metrics));
    g_serialize_start_ns = 0;
    g_serialize_io_wait_start_ns = 0;
    g_serialize_writer_init_start_ns = 0;
}

const rdb_save_metrics_t *rdb_save_metrics_get(void)
{
    return &g_rdb_metrics;
}

void rdb_save_metrics_add_open(uint64_t elapsed_ns)
{
    g_rdb_metrics.open_ns += elapsed_ns;
}

void rdb_save_metrics_add_writer_init(uint64_t elapsed_ns)
{
    g_rdb_metrics.writer_init_ns += elapsed_ns;
}

void rdb_save_metrics_serialize_begin(void)
{
    g_serialize_start_ns = rdb_metrics_now_ns();
    g_serialize_io_wait_start_ns = g_rdb_metrics.io_wait_ns;
    g_serialize_writer_init_start_ns = g_rdb_metrics.writer_init_ns;
}

void rdb_save_metrics_serialize_end(void)
{
    uint64_t elapsed;
    uint64_t io_wait_elapsed;
    uint64_t writer_init_elapsed;

    if (g_serialize_start_ns == 0)
        return;
    elapsed = metrics_elapsed(g_serialize_start_ns);
    io_wait_elapsed = g_rdb_metrics.io_wait_ns -
                      g_serialize_io_wait_start_ns;
    writer_init_elapsed = g_rdb_metrics.writer_init_ns -
                          g_serialize_writer_init_start_ns;
    g_rdb_metrics.serialize_ns +=
        elapsed > io_wait_elapsed + writer_init_elapsed
            ? elapsed - io_wait_elapsed - writer_init_elapsed : 0;
    g_serialize_start_ns = 0;
    g_serialize_io_wait_start_ns = 0;
    g_serialize_writer_init_start_ns = 0;
}

void rdb_save_metrics_add_rename(uint64_t elapsed_ns)
{
    g_rdb_metrics.rename_ns += elapsed_ns;
}

void rdb_save_metrics_add_writer_destroy(uint64_t elapsed_ns)
{
    g_rdb_metrics.writer_destroy_ns += elapsed_ns;
}

void rdb_save_metrics_add_close(uint64_t elapsed_ns)
{
    g_rdb_metrics.close_ns += elapsed_ns;
}

rdb_write_req_t *build_record_sv(const char*key, const char*value, off_t offset){//将kv记录二进制化到堆中的结构体中每条追加crc

    uint32_t key_len = (uint32_t)strlen(key);
    uint32_t value_len = (uint32_t)strlen(value);

    size_t payload_len = sizeof(key_len) + key_len +sizeof(value_len) + value_len;
    size_t record_len = payload_len + sizeof(uint32_t);

    rdb_write_req_t *req = mem_calloc(1, sizeof(*req));//在堆上分配结构体
    if(req==NULL) return NULL;

    req->buf = mem_alloc(record_len);
    if(req->buf==NULL){
        mem_free(req);
        return NULL;
    }
    char *cursor = req->buf;
    memcpy(cursor, &key_len, sizeof(key_len));
    cursor += sizeof(key_len);

    memcpy(cursor, key, key_len);
    cursor += key_len;

    memcpy(cursor, &value_len, sizeof(value_len));
    cursor += sizeof(value_len);

    memcpy(cursor, value, value_len);
    cursor += value_len;

    uint32_t crc = (uint32_t)crc32(
        crc32(0, Z_NULL, 0),(const Bytef *)req->buf,payload_len);

    memcpy(cursor, &crc, sizeof(crc));

    req->len = record_len;
    req->written = 0;
    req->file_offset = offset;

    return req;
}

rdb_write_req_t *build_record_av(const char*key, const char*value, off_t offset){//将kv记录二进制化到堆中的结构体中,不用每条追加crc
//将kv记录二进制化到堆中的结构体中
    uint32_t key_len = (uint32_t)strlen(key);
    uint32_t value_len = (uint32_t)strlen(value);

    size_t payload_len = sizeof(key_len) + key_len +sizeof(value_len) + value_len;
    size_t record_len = payload_len;

    rdb_write_req_t *req = mem_calloc(1, sizeof(*req));//在堆上分配结构体
    if(req==NULL) return NULL;

    req->buf = mem_alloc(record_len);
    if(req->buf==NULL){
        mem_free(req);
        return NULL;
    }
    char *cursor = req->buf;
    memcpy(cursor, &key_len, sizeof(key_len));
    cursor += sizeof(key_len);

    memcpy(cursor, key, key_len);
    cursor += key_len;

    memcpy(cursor, &value_len, sizeof(value_len));
    cursor += sizeof(value_len);

    memcpy(cursor, value, value_len);

    req->len = record_len;
    req->written = 0;
    req->file_offset = offset;

    return req;
}

rdb_write_req_t *build_record(const char*key, const char*value, off_t offset){
    if(strcmp(g_config.CHECK_MODE, "single")==0){
        return build_record_sv(key, value, offset);
    }else if(strcmp(g_config.CHECK_MODE, "all")==0){
        return build_record_av(key, value, offset);
    }
    return NULL;
}

int submit_write(int fd, struct io_uring *ring, rdb_write_req_t *req){
//将堆中的结构体保存的二进制数据提交到写请求,并将结构体指针存入sqe的user_data
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if(sqe == NULL) return -1;
    //参数解释: 提交写请求的buf起始位置从已经完的位置开始算起(req->buf + req->written)
    //          写请求的写入数量=记录总长度-已写入长度(req->len - req->written)
    //          写入偏移=记录在相应的文件偏移+已写入长度(req->file_offset +(off_t)req->written)
    io_uring_prep_write(sqe, fd, req->buf + req->written,
        req->len - req->written, req->file_offset +(off_t)req->written);
    
    io_uring_sqe_set_data(sqe, req);//把req指针存进 sqe 的user_data字段。
    return 0;
}

int handle_write_cqe(int fd, struct io_uring *ring, struct io_uring_cqe *cqe){
//从完成队列中取出一个完成请求,如果未完成,继续提交请求,如果完成,释放buf
    rdb_write_req_t *req = io_uring_cqe_get_data(cqe);
    if(req == NULL){
        io_uring_cqe_seen(ring, cqe);
        return -1;
    }
    if(cqe->res < 0){
        if(req->system_buf) free(req->buf);
        else mem_free(req->buf);
        mem_free(req);
        io_uring_cqe_seen(ring, cqe);
        return -1;
    }
    req->written += (size_t)cqe->res;
    io_uring_cqe_seen(ring, cqe);

    if(req->written < req->len){
        if(submit_write(fd,ring,req)!=0){
            return -1;
        }
        if(io_uring_submit(ring) < 0){
            return -1;
        }
        return 1;
    }
    if(req->system_buf) free(req->buf);
    else mem_free(req->buf);
    mem_free(req);
    return 0;
}
/*组织并提交写请求*/
static int batch_submit(rdb_batch_writer_t *writer,
                        rdb_batch_buffer_t *buffer)
{
    struct io_uring_sqe *sqe;

    if (buffer->in_flight || buffer->written >= buffer->len)
        return -1;
    sqe = io_uring_get_sqe(&writer->ring);                                          //获取提交项队列中一个空的sqe
    if (sqe == NULL)
        return -1;
    io_uring_prep_write(sqe, writer->fd, buffer->data + buffer->written,
                        buffer->len - buffer->written,
                        buffer->file_offset + (off_t)buffer->written);              //准备写请求
    io_uring_sqe_set_data(sqe, buffer);                                             //为 sqe 绑定一个自定义指针 buf,用于判断完成
    buffer->in_flight = 1;
    return io_uring_submit(&writer->ring) == 1 ? 0 : -1;                            //提交异步写请求
}

static int batch_wait_one(rdb_batch_writer_t *writer)
{
    struct io_uring_cqe *cqe;
    rdb_batch_buffer_t *buffer;
    int result;
    uint64_t wait_start;

    wait_start = rdb_metrics_now_ns();
    if (io_uring_wait_cqe(&writer->ring, &cqe) < 0)             //阻塞等待，直到有一条 IO 完成，拿到对应的 CQE
        return -1;
    g_rdb_metrics.io_wait_ns += metrics_elapsed(wait_start);
    buffer = io_uring_cqe_get_data(cqe);                        //获取绑定的缓冲区
    result = cqe->res;                                          //获取 IO 操作的返回结果, 取出本次实际写入字节数
    io_uring_cqe_seen(&writer->ring, cqe);                      //释放该完成事件
    if (buffer == NULL || result <= 0)                          //缓冲区为空或写入字节数 ≤ 0, 返回错误
        return -1;

    buffer->in_flight = 0;                                      //提交写入时设为 1，处理完成通知时设为 0
    buffer->written += (size_t)result;                          //更新本次写入的字节数
    if (buffer->written < buffer->len)                          //处理短写, 调用 batch_submit()，继续写剩余数据
        return batch_submit(writer, buffer);                     
    return 0;
}
/*等待指定缓冲区的写入全部完成*/
static int batch_wait_buffer(rdb_batch_writer_t *writer,
                             rdb_batch_buffer_t *buffer)
{
    while (buffer->in_flight) {
        if (batch_wait_one(writer) != 0)
            return -1;
    }
    return 0;
}
/*提交当前缓冲区，并切换到另一块缓冲区*/
static int batch_flush_current(rdb_batch_writer_t *writer)
{
    rdb_batch_buffer_t *buffer = &writer->buffers[writer->current];     //取得当前缓冲区

    if (buffer->len == 0)                                               //判断是否为空
        return 0;
    buffer->written = 0;                                                //written 清零，设置本次写入的文件偏移
    buffer->file_offset = writer->next_file_offset;                     
    if ((off_t)buffer->len < 0 ||
        writer->next_file_offset > (off_t)(LLONG_MAX - buffer->len))    //检查偏移是否溢出，推进下一次写入位置
        return -1;
    writer->next_file_offset += (off_t)buffer->len;
    if (batch_submit(writer, buffer) != 0)                              //batch_submit() 提交异步写入
        return -1;

    writer->current ^= 1;                                               //切换缓冲区
    buffer = &writer->buffers[writer->current];
    if (buffer->in_flight) {                                            
        uint64_t wait_start = rdb_metrics_now_ns();

        if (batch_wait_buffer(writer, buffer) != 0) {                    //如果一块仍在写, 等待其完成
            g_rdb_metrics.buffer_wait_ns += metrics_elapsed(wait_start);
            return -1;
        }
        g_rdb_metrics.buffer_wait_ns += metrics_elapsed(wait_start);
    }
    buffer->len = 0;                                                     //清零另一块的 len 和 written
    buffer->written = 0;
    return 0;
}
/*复制数据到writer的缓冲区*/
static int batch_append_bytes(rdb_batch_writer_t *writer,
                              const void *data, size_t len, int checksum)
{
    const unsigned char *source = data;

    if (checksum && writer->check_all && len > 0)
        writer->total_crc = (uint32_t)crc32(writer->total_crc, source,
                                            (uInt)len);
    while (len > 0) {
        rdb_batch_buffer_t *buffer = &writer->buffers[writer->current];
        size_t available = writer->buffer_size - buffer->len;
        size_t copied = len < available ? len : available;

        memcpy(buffer->data + buffer->len, source, copied);
        buffer->len += copied;
        source += copied;
        len -= copied;
        if (buffer->len == writer->buffer_size &&
            batch_flush_current(writer) != 0)//缓冲区满时,
            return -1;
    }
    return 0;
}
/*初始化写入器, 包括文件fd, 缓冲区大小, io_uring初始化等*/
static int rdb_batch_writer_init_mode(rdb_batch_writer_t *writer, int fd,
                                      int check_single, int check_all)
{
    uint64_t phase_start;

    if (writer == NULL || fd < 0)
        return -1;
    phase_start = rdb_metrics_now_ns();
    memset(writer, 0, sizeof(*writer));
    writer->fd = fd;
    writer->buffer_size = KVS_PERSIST_BUFFER_SIZE;
    writer->check_single = check_single;
    writer->check_all = check_all;
    g_rdb_metrics.writer_setup_ns += metrics_elapsed(phase_start);

    phase_start = rdb_metrics_now_ns();
    writer->buffers[0].data = malloc(writer->buffer_size);
    writer->buffers[1].data = malloc(writer->buffer_size);
    g_rdb_metrics.buffer_alloc_ns += metrics_elapsed(phase_start);
    if (writer->buffers[0].data == NULL || writer->buffers[1].data == NULL)
        goto fail;
    phase_start = rdb_metrics_now_ns();
    if (io_uring_queue_init(2, &writer->ring, 0) != 0) {
        g_rdb_metrics.ring_init_ns += metrics_elapsed(phase_start);
        goto fail;
    }
    g_rdb_metrics.ring_init_ns += metrics_elapsed(phase_start);
    writer->ring_initialized = 1;
    phase_start = rdb_metrics_now_ns();
    writer->total_crc = (uint32_t)crc32(0, Z_NULL, 0);
    g_rdb_metrics.crc_init_ns += metrics_elapsed(phase_start);
    return 0;

fail:
    rdb_batch_writer_destroy(writer);
    return -1;
}
/*向量引擎初始化写入器*/
int rdb_batch_writer_init_raw(rdb_batch_writer_t *writer, int fd)
{
    return rdb_batch_writer_init_mode(writer, fd, 0, 0);
}
/*数据写入入口,外部调用,用于向写入器的缓冲区填充数据*/
int rdb_batch_writer_write(rdb_batch_writer_t *writer, const void *data, size_t len)
{
    if (!writer || writer->failed || (!data && len)) return -1;
    if (batch_append_bytes(writer, data, len, 0) != 0) {
        writer->failed = 1;
        return -1;
    }
    return 0;
}
/*主引擎初始化写入器*/
int rdb_batch_writer_init(rdb_batch_writer_t *writer, int fd)
{
    if (strcmp(g_config.CHECK_MODE, "single") != 0 &&
        strcmp(g_config.CHECK_MODE, "all") != 0) return -1;
    return rdb_batch_writer_init_mode(
        writer, fd,
        strcmp(g_config.CHECK_MODE, "single") == 0,
        strcmp(g_config.CHECK_MODE, "all") == 0);
}

int rdb_batch_writer_init_single(rdb_batch_writer_t *writer, int fd)
{
    return rdb_batch_writer_init_mode(writer, fd, 1, 0);
}

int rdb_batch_writer_append(rdb_batch_writer_t *writer,
                            const char *key, size_t key_len,
                            const char *value, size_t value_len)
{
    rdb_batch_buffer_t *buffer;
    unsigned char *cursor;
    size_t payload_len, record_len, available;
    uint32_t key_len32, value_len32, record_crc;
    uLong crc;

    if (writer == NULL || writer->failed || key == NULL || value == NULL ||
        key_len > UINT32_MAX || value_len > UINT32_MAX ||
        key_len > SIZE_MAX - value_len ||
        key_len + value_len > SIZE_MAX - sizeof(key_len32) -
                              sizeof(value_len32))
        return -1;
    key_len32 = (uint32_t)key_len;
    value_len32 = (uint32_t)value_len;
    payload_len = sizeof(key_len32) + key_len +
                  sizeof(value_len32) + value_len;
    if (writer->check_single && payload_len > SIZE_MAX - sizeof(record_crc))
        return -1;
    record_len = payload_len +
                 (writer->check_single ? sizeof(record_crc) : 0);

    buffer = &writer->buffers[writer->current];
    available = writer->buffer_size - buffer->len;
    if (record_len <= available) {
        cursor = (unsigned char *)buffer->data + buffer->len;
        memcpy(cursor, &key_len32, sizeof(key_len32));
        cursor += sizeof(key_len32);
        memcpy(cursor, key, key_len);
        cursor += key_len;
        memcpy(cursor, &value_len32, sizeof(value_len32));
        cursor += sizeof(value_len32);
        memcpy(cursor, value, value_len);

        if (writer->check_single) {
            record_crc = (uint32_t)crc32(
                crc32(0, Z_NULL, 0),
                (const Bytef *)buffer->data + buffer->len,
                (uInt)payload_len);
            memcpy(cursor + value_len, &record_crc, sizeof(record_crc));
        } else {
            writer->total_crc = (uint32_t)crc32(
                writer->total_crc,
                (const Bytef *)buffer->data + buffer->len,
                (uInt)payload_len);
        }

        buffer->len += record_len;
        if (buffer->len == writer->buffer_size &&
            batch_flush_current(writer) != 0) {
            writer->failed = 1;
            return -1;
        }
        return 0;
    }

    if (writer->check_single) {
        crc = crc32(0, Z_NULL, 0);
        crc = crc32(crc, (const Bytef *)&key_len32, sizeof(key_len32));
        crc = crc32(crc, (const Bytef *)key, key_len32);
        crc = crc32(crc, (const Bytef *)&value_len32, sizeof(value_len32));
        crc = crc32(crc, (const Bytef *)value, value_len32);
        record_crc = (uint32_t)crc;
    }

    if (batch_append_bytes(writer, &key_len32, sizeof(key_len32), 1) != 0 ||
        batch_append_bytes(writer, key, key_len, 1) != 0 ||
        batch_append_bytes(writer, &value_len32, sizeof(value_len32), 1) != 0 ||
        batch_append_bytes(writer, value, value_len, 1) != 0 ||
        (writer->check_single &&
         batch_append_bytes(writer, &record_crc, sizeof(record_crc), 0) != 0)) {
        writer->failed = 1;
        return -1;
    }
    return 0;
}
/*收尾写入并等待所有异步写入完成*/
int rdb_batch_writer_finish(rdb_batch_writer_t *writer)
{
    if (writer == NULL || writer->failed)
        return -1;
    if (writer->check_all &&
        batch_append_bytes(writer, &writer->total_crc,
                           sizeof(writer->total_crc), 0) != 0)  //如果是全文件校验模式，将总 CRC 追加到末尾
        goto fail;
    if (batch_flush_current(writer) != 0)                       //提交当前缓冲区中剩余的数据，即使缓冲区没满
        goto fail;
    if (batch_wait_buffer(writer, &writer->buffers[0]) != 0 ||
        batch_wait_buffer(writer, &writer->buffers[1]) != 0)    //等待两块缓冲区的异步写入全部完
        goto fail;
    return 0;

fail:
    writer->failed = 1;
    return -1;
}

void rdb_batch_writer_destroy(rdb_batch_writer_t *writer)
{
    if (writer == NULL)
        return;
    if (writer->ring_initialized)
        io_uring_queue_exit(&writer->ring);
    free(writer->buffers[0].data);
    free(writer->buffers[1].data);
    writer->buffers[0].data = NULL;
    writer->buffers[1].data = NULL;
    writer->ring_initialized = 0;
}
