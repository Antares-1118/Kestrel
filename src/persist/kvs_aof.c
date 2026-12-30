#include <stdio.h>
#include <fcntl.h>
#include <sys/stat.h>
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
    int fd;
    pthread_mutex_t lock;
};
static struct kvs_aof_writer main_writer = {
    .fd = -1, .lock = PTHREAD_MUTEX_INITIALIZER
};

static void wal_write_fatal(void)
{
    static const char message[] = "fatal: WAL write failed; terminating process\n";
    if (write(STDERR_FILENO, message, sizeof(message) - 1) < 0)
        _exit(EXIT_FAILURE);
    _exit(EXIT_FAILURE);
}

/* The caller holds the writer lock across the command and its checksum. */
static void wal_write_all(int fd, const void *data, size_t len)
{
    const char *buf = data;
    while (len > 0) {
        ssize_t written = write(fd, buf, len);
        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0)
            wal_write_fatal();
        buf += written;
        len -= (size_t)written;
    }
}

static int writer_init(kvs_aof_writer_t *writer, const char *log_path)
{
    writer->fd = open(log_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    return writer->fd < 0 ? -1 : 0;
}

void kvs_aof_writer_close(kvs_aof_writer_t *writer)
{
    if (writer == NULL) return;
    pthread_mutex_lock(&writer->lock);
    if (writer->fd >= 0) {
        int ret;
        do { ret = fsync(writer->fd); } while (ret < 0 && errno == EINTR);
        if (ret < 0)
            wal_write_fatal();
        if (close(writer->fd) < 0)
            wal_write_fatal();
        writer->fd = -1;
    }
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

/* Write and fsync each RESP command and CRC before reporting success. */
int kvs_aof_writer_append(kvs_aof_writer_t *writer, const char *buf, size_t len)
{
    if (writer == NULL || buf == NULL || len == 0 || len > UINT_MAX)
        return -1;
    uint32_t crc = (uint32_t)crc32(0, (const Bytef *)buf, (uInt)len);
    pthread_mutex_lock(&writer->lock);
    if (writer->fd < 0) {
        pthread_mutex_unlock(&writer->lock);
        return -1;
    }
    wal_write_all(writer->fd, buf, len);
    wal_write_all(writer->fd, &crc, sizeof(crc));
    int ret;
    do {
        ret = fsync(writer->fd);
    } while (ret < 0 && errno == EINTR);
    if (ret < 0)
        wal_write_fatal();
    pthread_mutex_unlock(&writer->lock);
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
    if (writer_init(writer, path) != 0) {
        kvs_aof_writer_destroy(writer);
        return NULL;
    }
    return writer;
}
void kvs_aof_writer_destroy(kvs_aof_writer_t *writer) {
    if (!writer) return;
    kvs_aof_writer_close(writer);
    pthread_mutex_destroy(&writer->lock);
    free(writer);
}
