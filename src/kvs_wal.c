#include <stdio.h>
#include <errno.h>
#include <fcntl.h>
#include <liburing.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include "kvstore.h"
#include "kvs_wal.h"
#include "kvs_sync.h"

#define WAL_RING_ENTRIES 64

typedef struct {
    int fd;
    off_t offset;
    int initialized;
    struct io_uring ring;
} wal_io_context_t;

static wal_io_context_t g_wal_io = {
    .fd = -1
};

static int wal_wait_completion(void)
{
    struct io_uring_cqe *cqe;
    int ret = io_uring_wait_cqe(&g_wal_io.ring, &cqe);

    if (ret < 0)
        return ret;

    ret = cqe->res;
    io_uring_cqe_seen(&g_wal_io.ring, cqe);
    return ret;
}

int wal_io_init(const char *log_path)
{
    int ret;

    if (log_path == NULL)
        return -1;
    if (g_wal_io.initialized)
        return 0;

    g_wal_io.fd = open(log_path, O_WRONLY | O_CREAT, 0644);
    if (g_wal_io.fd < 0)
        return -1;

    g_wal_io.offset = lseek(g_wal_io.fd, 0, SEEK_END);
    if (g_wal_io.offset < 0) {
        close(g_wal_io.fd);
        g_wal_io.fd = -1;
        return -1;
    }

    ret = io_uring_queue_init(WAL_RING_ENTRIES, &g_wal_io.ring, 0);
    if (ret < 0) {
        close(g_wal_io.fd);
        g_wal_io.fd = -1;
        return -1;
    }

    g_wal_io.initialized = 1;
    return 0;
}

void wal_io_destroy(void)
{
    if (!g_wal_io.initialized)
        return;

    io_uring_queue_exit(&g_wal_io.ring);
    close(g_wal_io.fd);
    g_wal_io.fd = -1;
    g_wal_io.offset = 0;
    g_wal_io.initialized = 0;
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
    size_t written = 0;

    (void)log_path;
    if (!g_wal_io.initialized || buf == NULL || len == 0)
        return -1;

    while (written < len) {
        struct io_uring_sqe *sqe = io_uring_get_sqe(&g_wal_io.ring);
        int result;

        if (sqe == NULL)
            return -1;

        io_uring_prep_write(sqe, g_wal_io.fd, buf + written,
                            len - written, g_wal_io.offset);
        do {
            result = io_uring_submit(&g_wal_io.ring);
        } while (result == -EINTR);
        if (result <= 0)
            return -1;

        do {
            result = wal_wait_completion();
        } while (result == -EINTR);
        if (result <= 0)
            return -1;

        written += (size_t)result;
        g_wal_io.offset += (off_t)result;
    }

    /* WRITE CQE only means page-cache completion. DATASYNC makes the WAL
     * durable before the command is acknowledged to the client. */
    struct io_uring_sqe *sqe = io_uring_get_sqe(&g_wal_io.ring);
    if (sqe == NULL)
        return -1;

    io_uring_prep_fsync(sqe, g_wal_io.fd, IORING_FSYNC_DATASYNC);
    int result;
    do {
        result = io_uring_submit(&g_wal_io.ring);
    } while (result == -EINTR);
    if (result <= 0)
        return -1;

    do {
        result = wal_wait_completion();
    } while (result == -EINTR);
    return result < 0 ? -1 : 0;
}
