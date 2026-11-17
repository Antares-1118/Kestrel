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
#include "kvs_wal.h"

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

static int wal_write_batch(const char *buf, size_t len, off_t offset)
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

static void *wal_flush_main(void *arg){
    (void)arg;
    for(;;){
        char *batch;
        size_t batch_len;
        size_t batch_capacity;
        off_t batch_offset;
        int stop_after_flush;
        int write_failed = 0;
        struct timespec deadline;

        pthread_mutex_lock(&g_wal_lock);
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_nsec += WAL_FLUSH_INTERVAL_NS;
        if(deadline.tv_nsec >= 1000000000L){
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }

        while(!g_wal_stop && g_wal_batch_records < WAL_BATCH_RECORDS){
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
                                            batch_offset) != 0)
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

int wal_init(const char *log_path){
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
    if(pthread_create(&g_wal_flush_thread, NULL, wal_flush_main, NULL) != 0){
        close(g_wal_fd);
        g_wal_fd = -1;
        return -1;
    }
    g_wal_thread_started = 1;
    return 0;
}

void wal_destroy(void){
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

char *file2log(const char *path){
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

char *get_filename(const char *path){
    char *p = strrchr(path, '/');
    if (p == NULL)
        return (char *)path;
    char *token = strtok(p, ".");
    return token;
}

int wal_dir_has_file(char *wal_name){
    char buf[256] = {0};
    sprintf(buf, "wal/%s", wal_name);  
    if (access(buf, F_OK) == 0)
        return 1;
    return 0;
}

char* init_wal(char* file_path){

    char *log_path = file2log(file_path);
    if(log_path==NULL) return NULL;
    
    FILE *log = fopen(log_path, "w");
    if(log==NULL) {
        mem_free(log_path);
        return NULL;
    }

    fclose(log);

    return log_path;
}

char *get_wal(char *log_name){
    if(log_name==NULL) return NULL;

    int ret = wal_dir_has_file(log_name);
    if(ret == 1){//查找成功
        char *log_path = mem_alloc(256);
        sprintf(log_path, "wal/%s.log", log_name);
        return log_path;
    }else{
        char *log_path = init_wal(log_name);
        return log_path;
    }
}

int wal_write(const char *log_path, const char *buf, size_t len){
    (void)log_path;
    if(buf == NULL || len == 0 || len > UINT_MAX ||
       len > SIZE_MAX - sizeof(uint32_t))
        return -1;

    size_t record_len = len + sizeof(uint32_t);
    uint32_t crc = (uint32_t)crc32(0, (const Bytef *)buf, (uInt)len);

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
    }

    size_t required = g_wal_batch_len + record_len;
    if(required > g_wal_batch_capacity){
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
    memcpy(g_wal_batch + g_wal_batch_len + len, &crc, sizeof(crc));
    g_wal_batch_len = required;
    g_wal_batch_records++;

    /* 达到批量阈值只唤醒后台线程，请求线程不等待磁盘完成。 */
    if(g_wal_batch_records >= WAL_BATCH_RECORDS)
        pthread_cond_signal(&g_wal_cond);

    pthread_mutex_unlock(&g_wal_lock);
    return 0;
}
