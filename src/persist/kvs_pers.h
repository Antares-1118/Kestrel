#ifndef KVS_PERS_H
#define KVS_PERS_H

#include <stdint.h>
#include <stdio.h>
#include <zlib.h>
#include <liburing.h>

#ifndef KVS_PERSIST_QUEUE_DEPTH
#define KVS_PERSIST_QUEUE_DEPTH 128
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



rdb_write_req_t *build_record(const char*key, const char*value, off_t offset);
rdb_write_req_t *build_record_sv(const char*key, const char*value, off_t offset);
int submit_write(int fd, struct io_uring *ring, rdb_write_req_t *req);
int handle_write_cqe(int fd, struct io_uring *ring, struct io_uring_cqe *cqe);

#endif
