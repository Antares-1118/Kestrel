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

static int g_wal_fd = -1;
static off_t g_wal_offset = 0;
static pthread_t g_wal_flush_thread;
static pthread_mutex_t g_wal_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_wal_cond = PTHREAD_COND_INITIALIZER;
static int g_wal_thread_started = 0;
static int g_wal_stop = 0;
static int g_wal_error = 0;
static char *g_wal_batch = NULL;
static size_t g_wal_batch_len = 0;
static size_t g_wal_batch_capacity = 0;
static unsigned int g_wal_batch_records = 0;
static char *g_wal_spare_batch = NULL;
static size_t g_wal_spare_capacity = 0;

#define WAL_FLUSH_INTERVAL_NS (10L * 1000L * 1000L)
#define WAL_BATCH_RECORDS 128U
#define WAL_BATCH_INITIAL_CAPACITY (64U * 1024U)

static int wal_write_batch(const char *buf, size_t len, off_t offset)//写入一个批次的wal日志
{
    size_t written = 0;

    while(written < len){
        ssize_t ret = pwrite(g_wal_fd, buf + written, len - written,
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
    (void)arg;
    for(;;){
        char *batch;
        size_t batch_len;
        size_t batch_capacity;
        off_t batch_offset;
        int stop_after_flush;
        int write_failed = 0;
        struct timespec deadline;

        pthread_mutex_lock(&g_wal_lock);//前台追加日志的线程和后台写文件的线程, 会同时访问同一组缓冲区变量, 需要加锁
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_nsec += WAL_FLUSH_INTERVAL_NS;
        if(deadline.tv_nsec >= 1000000000L){
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }

        while(!g_wal_stop && g_wal_batch_records < WAL_BATCH_RECORDS){// (收到停止信号/攒够一批日志/时间到，超时)则退出循环
            int ret = pthread_cond_timedwait(&g_wal_cond, &g_wal_lock,
                                             &deadline);
            if(ret == ETIMEDOUT)
                break;
        }

        batch = g_wal_batch;
        batch_len = g_wal_batch_len;
        batch_capacity = g_wal_batch_capacity;
        batch_offset = g_wal_offset;
        g_wal_batch = NULL;
        g_wal_batch_len = 0;
        g_wal_batch_capacity = 0;
        g_wal_batch_records = 0;
        g_wal_offset += (off_t)batch_len;
        stop_after_flush = g_wal_stop;
        pthread_mutex_unlock(&g_wal_lock);

        if(batch_len > 0 && wal_write_batch(batch, batch_len,
                                            batch_offset) != 0)//执行日志写入
            write_failed = 1;

        /* 刷盘期间前台使用另一块缓冲区，完成后回收本批次供下轮复用。 */
        pthread_mutex_lock(&g_wal_lock);
        if(write_failed)
            g_wal_error = 1;
        if(g_wal_spare_batch == NULL){
            g_wal_spare_batch = batch;
            g_wal_spare_capacity = batch_capacity;
            batch = NULL;
        }
        pthread_mutex_unlock(&g_wal_lock);
        mem_free(batch);

        if(stop_after_flush)
            break;
    }
    return NULL;
}

int kvs_aof_init(const char *log_path){//增量持久化入口
    g_wal_fd = open(log_path, O_WRONLY | O_CREAT, 0644);
    if(g_wal_fd < 0) return -1;

    g_wal_offset = lseek(g_wal_fd, 0, SEEK_END);
    if(g_wal_offset == (off_t)-1){
        close(g_wal_fd);
        g_wal_fd = -1;
        return -1;
    }

    g_wal_stop = 0;
    g_wal_error = 0;
    g_wal_batch = NULL;
    g_wal_batch_len = 0;
    g_wal_batch_capacity = 0;
    g_wal_batch_records = 0;
    g_wal_spare_batch = NULL;
    g_wal_spare_capacity = 0;
    if(pthread_create(&g_wal_flush_thread, NULL, wal_flush_main, NULL) != 0){//创建后台刷盘线程
        close(g_wal_fd);
        g_wal_fd = -1;
        return -1;
    }
    g_wal_thread_started = 1;
    return 0;
}

void kvs_aof_close(void){
    if(g_wal_thread_started){
        pthread_mutex_lock(&g_wal_lock);
        g_wal_stop = 1;
        pthread_cond_signal(&g_wal_cond);
        pthread_mutex_unlock(&g_wal_lock);
        pthread_join(g_wal_flush_thread, NULL);
        g_wal_thread_started = 0;
    }

    pthread_mutex_lock(&g_wal_lock);
    if(g_wal_fd >= 0){
        fsync(g_wal_fd);
        close(g_wal_fd);
    }
    g_wal_fd = -1;
    g_wal_offset = 0;
    mem_free(g_wal_batch);
    g_wal_batch = NULL;
    g_wal_batch_len = 0;
    g_wal_batch_capacity = 0;
    g_wal_batch_records = 0;
    mem_free(g_wal_spare_batch);
    g_wal_spare_batch = NULL;
    g_wal_spare_capacity = 0;
    pthread_mutex_unlock(&g_wal_lock);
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

int kvs_aof_append(const char *buf, size_t len){//AOF 追加写入函数，前台线程把一条日志放进批量缓冲区
    if(buf == NULL || len == 0 || len > UINT_MAX ||
       len > SIZE_MAX - sizeof(uint32_t))
        return -1;

    size_t record_len = len + sizeof(uint32_t);
    uint32_t crc = (uint32_t)crc32(0, (const Bytef *)buf, (uInt)len);//算出本条 crc

    pthread_mutex_lock(&g_wal_lock);
    if(g_wal_fd < 0 || !g_wal_thread_started || g_wal_stop || g_wal_error ||
       g_wal_batch_len > SIZE_MAX - record_len){
        pthread_mutex_unlock(&g_wal_lock);
        return -1;
    }

    if(g_wal_batch == NULL && g_wal_spare_batch != NULL){
        g_wal_batch = g_wal_spare_batch;
        g_wal_batch_capacity = g_wal_spare_capacity;
        g_wal_spare_batch = NULL;
        g_wal_spare_capacity = 0;
    }//如果当前 batch 为空、有备用缓冲区，直接复用备用块，减少分配

    size_t required = g_wal_batch_len + record_len;
    if(required > g_wal_batch_capacity){//空间不够就扩容：初始容量不够就二倍扩容，直到装下数据
        size_t capacity = g_wal_batch_capacity;
        if(capacity == 0)
            capacity = WAL_BATCH_INITIAL_CAPACITY;
        while(capacity < required){
            if(capacity > SIZE_MAX / 2){
                capacity = required;
                break;
            }
            capacity *= 2;
        }

        char *new_batch = mem_realloc(g_wal_batch, capacity);
        if(new_batch == NULL){
            pthread_mutex_unlock(&g_wal_lock);
            return -1;
        }
        g_wal_batch = new_batch;
        g_wal_batch_capacity = capacity;
    }

    memcpy(g_wal_batch + g_wal_batch_len, buf, len);
    memcpy(g_wal_batch + g_wal_batch_len + len, &crc, sizeof(crc));//拷贝：先写业务数据，紧接着写 crc；更新 batch 长度、记录计数
    g_wal_batch_len = required;
    g_wal_batch_records++;

    if(g_wal_batch_records >= WAL_BATCH_RECORDS)//如果记录条数达到批量阈值，发 pthread_cond_signal 唤醒后台刷盘线程
        pthread_cond_signal(&g_wal_cond);

    pthread_mutex_unlock(&g_wal_lock);//解锁返回，前台不阻塞等磁盘写完
    return 0;
}
