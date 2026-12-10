#ifndef KVS_RDB_H
#define KVS_RDB_H

#include <stdint.h>
#include <stdio.h>
#include <zlib.h>
#include <liburing.h>

#ifndef KVS_PERSIST_BUFFER_SIZE
#define KVS_PERSIST_BUFFER_SIZE (1024U * 1024U)
#endif

typedef struct{
    uint32_t key_len;
    uint32_t value_len;
    uint32_t crc32;
}KvRecord;

typedef struct rdb_write_req{
    char *buf;
    size_t len;
    size_t written;
    size_t file_offset;
    int system_buf;
}rdb_write_req_t;

typedef struct rdb_batch_buffer {
    char *data;
    size_t len;
    size_t written;
    off_t file_offset;
    int in_flight;
} rdb_batch_buffer_t;

typedef struct rdb_batch_writer {
    int fd;
    struct io_uring ring;
    rdb_batch_buffer_t buffers[2];
    size_t buffer_size;
    off_t next_file_offset;
    uint32_t total_crc;
    int current;
    int check_single;
    int check_all;
    int ring_initialized;
    int failed;
} rdb_batch_writer_t;

typedef struct rdb_save_metrics {
    uint64_t open_ns;
    uint64_t writer_init_ns;
    uint64_t writer_setup_ns;
    uint64_t buffer_alloc_ns;
    uint64_t ring_init_ns;
    uint64_t crc_init_ns;
    uint64_t serialize_ns;
    uint64_t io_wait_ns;
    uint64_t buffer_wait_ns;
    uint64_t fdatasync_ns;
    uint64_t rename_ns;
    uint64_t writer_destroy_ns;
    uint64_t close_ns;
} rdb_save_metrics_t;

#ifdef __cplusplus
extern "C" {
#endif

uint64_t rdb_metrics_now_ns(void);
void rdb_save_metrics_reset(void);
const rdb_save_metrics_t *rdb_save_metrics_get(void);
void rdb_save_metrics_add_open(uint64_t elapsed_ns);
void rdb_save_metrics_add_writer_init(uint64_t elapsed_ns);
void rdb_save_metrics_serialize_begin(void);
void rdb_save_metrics_serialize_end(void);
void rdb_save_metrics_add_rename(uint64_t elapsed_ns);
void rdb_save_metrics_add_writer_destroy(uint64_t elapsed_ns);
void rdb_save_metrics_add_close(uint64_t elapsed_ns);
int rdb_snapshot_fd_init(const char *path);
void rdb_snapshot_fd_destroy(void);
int rdb_snapshot_fd_prepare(const char *path);
int rdb_snapshot_fd_commit(int fd, const char *path);
void rdb_snapshot_fd_release(int fd);

rdb_write_req_t *build_record(const char*key, const char*value, off_t offset);
rdb_write_req_t *build_record_sv(const char*key, const char*value, off_t offset);
int submit_write(int fd, struct io_uring *ring, rdb_write_req_t *req);
int handle_write_cqe(int fd, struct io_uring *ring, struct io_uring_cqe *cqe);
int rdb_batch_writer_init(rdb_batch_writer_t *writer, int fd);
/* 原始字节流模式，不追加 KV 校验字段。 */
int rdb_batch_writer_init_raw(rdb_batch_writer_t *writer, int fd);
int rdb_batch_writer_write(rdb_batch_writer_t *writer, const void *data, size_t len);
int rdb_batch_writer_init_single(rdb_batch_writer_t *writer, int fd);
int rdb_batch_writer_append(rdb_batch_writer_t *writer,
                            const char *key, size_t key_len,
                            const char *value, size_t value_len);
int rdb_batch_writer_finish(rdb_batch_writer_t *writer);
void rdb_batch_writer_destroy(rdb_batch_writer_t *writer);

#ifdef __cplusplus
}
#endif

#endif
