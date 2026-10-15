#include <string.h>
#include <stdio.h>
#include "config.h"
#include "./kvstore.h"
#include "kvs_pers.h"
#include "./kvs_wal.h"
#include <zlib.h>
#include "../config.h"
#include <fcntl.h>
#include <unistd.h>
#include <liburing.h>


rdb_write_req_t *build_record_sv(const char*key, const char*value, off_t offset){
//将kv记录二进制化到堆中的结构体中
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

rdb_write_req_t *build_record_av(const char*key, const char*value, off_t offset){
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
