#include <stdio.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include "kvstore.h"
#include "kvs_wal.h"
#include "kvs_sync.h"
#include "persist/kvs_pers.h"
#include <liburing.h>

static int g_wal_fd = -1;
static struct io_uring g_wal_ring;
static unsigned int g_wal_pending = 0;
static off_t g_wal_offset = 0;
static int g_wal_ring_ready = 0;
static pthread_t g_wal_flush_thread;
static pthread_mutex_t g_wal_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_wal_cond = PTHREAD_COND_INITIALIZER;
static int g_wal_thread_started = 0;
static int g_wal_stop = 0;
static int g_wal_error = 0;

#define WAL_FLUSH_INTERVAL_NS (10L * 1000L * 1000L)

static int wal_flush(void){
    int result = 0;

    if(!g_wal_ring_ready || g_wal_pending == 0) return 0;

    if(io_uring_submit(&g_wal_ring) < 0) return -1;

    while(g_wal_pending > 0){
        struct io_uring_cqe *cqe;
        if(io_uring_wait_cqe(&g_wal_ring, &cqe) < 0) return -1;

        int ret = handle_write_cqe(g_wal_fd, &g_wal_ring, cqe);
        if(ret == 0){
            g_wal_pending--;
        }else if(ret < 0){
            g_wal_pending--;
            result = -1;
        }
    }

    return result;
}

static void *wal_flush_main(void *arg){
    (void)arg;
    pthread_mutex_lock(&g_wal_lock);
    while(!g_wal_stop){
        struct timespec deadline;
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_nsec += WAL_FLUSH_INTERVAL_NS;
        if(deadline.tv_nsec >= 1000000000L){
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }
        pthread_cond_timedwait(&g_wal_cond, &g_wal_lock, &deadline);
        if(!g_wal_stop && wal_flush() != 0)
            g_wal_error = 1;
    }
    pthread_mutex_unlock(&g_wal_lock);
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

    if(io_uring_queue_init(KVS_PERSIST_QUEUE_DEPTH, &g_wal_ring, 0) != 0){
        close(g_wal_fd);
        g_wal_fd = -1;
        return -1;
    }

    g_wal_pending = 0;
    g_wal_ring_ready = 1;
    g_wal_stop = 0;
    g_wal_error = 0;
    if(pthread_create(&g_wal_flush_thread, NULL, wal_flush_main, NULL) != 0){
        io_uring_queue_exit(&g_wal_ring);
        close(g_wal_fd);
        g_wal_fd = -1;
        g_wal_ring_ready = 0;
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
    if(g_wal_ring_ready){
        wal_flush();
        if(g_wal_fd >= 0) fsync(g_wal_fd);
        io_uring_queue_exit(&g_wal_ring);
        g_wal_ring_ready = 0;
    }
    if(g_wal_fd >= 0) close(g_wal_fd);
    g_wal_fd = -1;
    g_wal_pending = 0;
    g_wal_offset = 0;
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
    if(log==NULL) return NULL;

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
    if(buf == NULL || len == 0)
        return -1;

    rdb_write_req_t *req = calloc(1, sizeof(*req));
    if(req == NULL) return -1;

    size_t record_len = len + sizeof(uint32_t);
    req->buf = malloc(record_len);
    if(req->buf == NULL){
        free(req);
        return -1;
    }

    memcpy(req->buf, buf, len);
    uint32_t crc = (uint32_t)crc32(0, (const Bytef *)buf, (uInt)len);
    memcpy(req->buf + len, &crc, sizeof(crc));
    req->len = record_len;
    req->written = 0;
    req->system_buf = 1;

    pthread_mutex_lock(&g_wal_lock);
    if(g_wal_fd < 0 || !g_wal_ring_ready || g_wal_error){
        pthread_mutex_unlock(&g_wal_lock);
        free(req->buf);
        free(req);
        return -1;
    }
    req->file_offset = g_wal_offset;

    if(submit_write(g_wal_fd, &g_wal_ring, req) != 0){
        pthread_mutex_unlock(&g_wal_lock);
        free(req->buf);
        free(req);
        return -1;
    }

    g_wal_offset += (off_t)record_len;
    g_wal_pending++;

    int ret = 0;
    if(g_wal_pending == KVS_PERSIST_QUEUE_DEPTH)
        ret = wal_flush();

    pthread_mutex_unlock(&g_wal_lock);
    return ret;
}
