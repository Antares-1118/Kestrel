#include <stdio.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <pthread.h>
#include <zlib.h>
#include "kvstore.h"
#include "kvs_aof.h"

struct kvs_aof_writer {
    pthread_t flush_thread;
    char *batch;
    char *spare_batch;
    int fd;
    off_t offset;
    pthread_mutex_t lock;
    pthread_cond_t cond;
    int thread_started;
    int stop;
    int error;
    size_t batch_len;
    size_t batch_capacity;
    unsigned int batch_records;
    size_t spare_capacity;
};
static struct kvs_aof_writer main_writer = {.fd = -1, .lock = PTHREAD_MUTEX_INITIALIZER, .cond = PTHREAD_COND_INITIALIZER};
#define WAL_FLUSH_INTERVAL_NS (10L * 1000L * 1000L)
#define WAL_BATCH_RECORDS 128U
#define WAL_BATCH_INITIAL_CAPACITY (64U * 1024U)

static int wal_write_batch(kvs_aof_writer_t *writer, const char *buf, size_t len, off_t offset)//写入一个批次的wal日志
{
    size_t written = 0;

    while(written < len){
        ssize_t ret = pwrite(writer->fd, buf + written, len - written,
                             offset + (off_t)written);
        if(ret < 0 && errno == EINTR)
            continue;
        if(ret <= 0)
            return -1;
        written += (size_t)ret;
    }
    return 0;
}

static void *wal_flush_main(void *arg){//WAL 后台刷盘线程，双缓冲批量落盘
    kvs_aof_writer_t *writer = arg;
    for(;;){
        char *batch;
        size_t batch_len;
        size_t batch_capacity;
        off_t batch_offset;
        int stop_after_flush;
        int write_failed = 0;
        struct timespec deadline;

        pthread_mutex_lock(&writer->lock);//前台追加日志的线程和后台写文件的线程, 会同时访问同一组缓冲区变量, 需要加锁
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_nsec += WAL_FLUSH_INTERVAL_NS;
        if(deadline.tv_nsec >= 1000000000L){
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }

        while(!writer->stop && writer->batch_records < WAL_BATCH_RECORDS){// (收到停止信号/攒够一批日志/时间到，超时)则退出循环
            int ret = pthread_cond_timedwait(&writer->cond, &writer->lock,
                                             &deadline);
            if(ret == ETIMEDOUT)
                break;
        }

        batch = writer->batch;
        batch_len = writer->batch_len;
        batch_capacity = writer->batch_capacity;
        batch_offset = writer->offset;
        writer->batch = NULL;
        writer->batch_len = 0;
        writer->batch_capacity = 0;
        writer->batch_records = 0;
        writer->offset += (off_t)batch_len;
        stop_after_flush = writer->stop;
        pthread_mutex_unlock(&writer->lock);

        if(batch_len > 0 && wal_write_batch(writer, batch, batch_len,
                                            batch_offset) != 0)//执行日志写入
            write_failed = 1;

        /* 刷盘期间前台使用另一块缓冲区，完成后回收本批次供下轮复用。 */
        pthread_mutex_lock(&writer->lock);
        if(write_failed)
            writer->error = 1;
        if(writer->spare_batch == NULL){
            writer->spare_batch = batch;
            writer->spare_capacity = batch_capacity;
            batch = NULL;
        }
        pthread_mutex_unlock(&writer->lock);
        mem_free(batch);

        if(stop_after_flush)
            break;
    }
    return NULL;
}

static int writer_init(kvs_aof_writer_t *writer, const char *log_path){//增量持久化入口
    writer->fd = open(log_path, O_WRONLY | O_CREAT, 0644);
    if(writer->fd < 0) return -1;

    writer->offset = lseek(writer->fd, 0, SEEK_END);
    if(writer->offset == (off_t)-1){
        close(writer->fd);
        writer->fd = -1;
        return -1;
    }

    writer->stop = 0;
    writer->error = 0;
    writer->batch = NULL;
    writer->batch_len = 0;
    writer->batch_capacity = 0;
    writer->batch_records = 0;
    writer->spare_batch = NULL;
    writer->spare_capacity = 0;
    if(pthread_create(&writer->flush_thread, NULL, wal_flush_main, writer) != 0){//创建后台刷盘线程
        close(writer->fd);
        writer->fd = -1;
        return -1;
    }
    writer->thread_started = 1;
    return 0;
}

void kvs_aof_writer_close(kvs_aof_writer_t *writer){
    if(writer->thread_started){
        pthread_mutex_lock(&writer->lock);
        writer->stop = 1;
        pthread_cond_signal(&writer->cond);
        pthread_mutex_unlock(&writer->lock);
        pthread_join(writer->flush_thread, NULL);
        writer->thread_started = 0;
    }

    pthread_mutex_lock(&writer->lock);
    if(writer->fd >= 0){
        fsync(writer->fd);
        close(writer->fd);
    }
    writer->fd = -1;
    writer->offset = 0;
    mem_free(writer->batch);
    writer->batch = NULL;
    writer->batch_len = 0;
    writer->batch_capacity = 0;
    writer->batch_records = 0;
    mem_free(writer->spare_batch);
    writer->spare_batch = NULL;
    writer->spare_capacity = 0;
    pthread_mutex_unlock(&writer->lock);
}

char *kvs_aof_path(const char *path){
    //拷贝副本接收kv文件路径
    size_t path_len = strlen(path);
    char *copy = mem_alloc(path_len + 1);
    if (!copy) return NULL;
    strcpy(copy, path);
    //获取kv文件名
    char *prefix = strrchr(copy, '.');
    if (prefix != NULL) {
        *prefix = '\0'; 
    }
    //
    size_t res_len = strlen(copy);
    char *result = mem_alloc(res_len + 5);
    if (!result) {
        mem_free(copy);
        return NULL;
    }
    sprintf(result, "%s.log", copy);
    mem_free(copy);
    return result;
}

int kvs_aof_writer_append(kvs_aof_writer_t *writer, const char *buf, size_t len){//AOF 追加写入函数，前台线程把一条日志放进批量缓冲区
    if(buf == NULL || len == 0 || len > UINT_MAX ||
       len > SIZE_MAX - sizeof(uint32_t))
        return -1;

    size_t record_len = len + sizeof(uint32_t);
    uint32_t crc = (uint32_t)crc32(0, (const Bytef *)buf, (uInt)len);//算出本条 crc

    pthread_mutex_lock(&writer->lock);
    if(writer->fd < 0 || !writer->thread_started || writer->stop || writer->error ||
       writer->batch_len > SIZE_MAX - record_len){
        pthread_mutex_unlock(&writer->lock);
        return -1;
    }

    if(writer->batch == NULL && writer->spare_batch != NULL){
        writer->batch = writer->spare_batch;
        writer->batch_capacity = writer->spare_capacity;
        writer->spare_batch = NULL;
        writer->spare_capacity = 0;
    }//如果当前 batch 为空、有备用缓冲区，直接复用备用块，减少分配

    size_t required = writer->batch_len + record_len;
    if(required > writer->batch_capacity){//空间不够就扩容：初始容量不够就二倍扩容，直到装下数据
        size_t capacity = writer->batch_capacity;
        if(capacity == 0)
            capacity = WAL_BATCH_INITIAL_CAPACITY;
        while(capacity < required){
            if(capacity > SIZE_MAX / 2){
                capacity = required;
                break;
            }
            capacity *= 2;
        }

        char *new_batch = mem_realloc(writer->batch, capacity);
        if(new_batch == NULL){
            pthread_mutex_unlock(&writer->lock);
            return -1;
        }
        writer->batch = new_batch;
        writer->batch_capacity = capacity;
    }

    memcpy(writer->batch + writer->batch_len, buf, len);
    memcpy(writer->batch + writer->batch_len + len, &crc, sizeof(crc));//拷贝：先写业务数据，紧接着写 crc；更新 batch 长度、记录计数
    writer->batch_len = required;
    writer->batch_records++;

    if(writer->batch_records >= WAL_BATCH_RECORDS)//如果记录条数达到批量阈值，发 pthread_cond_signal 唤醒后台刷盘线程
        pthread_cond_signal(&writer->cond);

    pthread_mutex_unlock(&writer->lock);//解锁返回，前台不阻塞等磁盘写完
    return 0;
}

int kvs_aof_init(const char *path) { return writer_init(&main_writer, path); }
void kvs_aof_close(void) { kvs_aof_writer_close(&main_writer); }
int kvs_aof_append(const char *buf, size_t len) {
    return kvs_aof_writer_append(&main_writer, buf, len);
}
kvs_aof_writer_t *kvs_aof_writer_open(const char *path) {
    kvs_aof_writer_t *writer = calloc(1, sizeof(*writer));
    if (!writer) return NULL;
    writer->fd = -1;
    pthread_mutex_init(&writer->lock, NULL);
    pthread_cond_init(&writer->cond, NULL);
    if (writer_init(writer, path) != 0) {
        kvs_aof_writer_destroy(writer);
        return NULL;
    }
    return writer;
}
void kvs_aof_writer_destroy(kvs_aof_writer_t *writer) {
    if (!writer) return;
    kvs_aof_writer_close(writer);
    pthread_cond_destroy(&writer->cond);
    pthread_mutex_destroy(&writer->lock);
    free(writer);
}
