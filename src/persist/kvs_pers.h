#ifndef KVS_PERS_H
#define KVS_PERS_H

#include <stdint.h>
#include <stdio.h>
#include <zlib.h>
#include <liburing.h>

#ifndef KVS_PERSIST_BUFFER_SIZE
#define KVS_PERSIST_BUFFER_SIZE (4U * 1024U * 1024U)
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



rdb_write_req_t *build_record(const char*key, const char*value, off_t offset);
rdb_write_req_t *build_record_sv(const char*key, const char*value, off_t offset);
int submit_write(int fd, struct io_uring *ring, rdb_write_req_t *req);
int handle_write_cqe(int fd, struct io_uring *ring, struct io_uring_cqe *cqe);
int rdb_batch_writer_init(rdb_batch_writer_t *writer, int fd);
int rdb_batch_writer_append(rdb_batch_writer_t *writer,
                            const char *key, size_t key_len,
                            const char *value, size_t value_len);
int rdb_batch_writer_finish(rdb_batch_writer_t *writer);
void rdb_batch_writer_destroy(rdb_batch_writer_t *writer);

#endif
