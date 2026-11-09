#ifndef KVS_RESP_H
#define KVS_RESP_H

#include <stddef.h>
#include <string.h>
#include <stdio.h>


typedef struct resp_request {
      int argc;                 //参数量
      char **argv;              //指向参数内容的指针
      size_t *argv_len;         //参数长度
      int argv_inplace;         //参数是否直接引用可写输入缓冲区
      int argv_owned;           //argv 和 argv_len 是否由请求拥有
      int command_id;           //缓存的命令编号
      int from_master;          //仅由网络层标记已完成全量同步的主节点连接
      const char *raw;          //接收缓冲区中的原始 RESP 请求
      size_t raw_len;           //原始 RESP 请求长度
} resp_request_t;

enum resp_parse_result {        //参数是否完整与有效
    RESP_INCOMPLETE=-1,            //半包,继续等待recv
    RESP_COMPLETE=0,              //完整命令
    RESP_INVALID=1                //非法
};


char* substr_ptr(const char *start, const char *end);

//char* resp_encode_request(const char *cmd, resp_request_t* request);

int resp_encode_request(const char *cmd, resp_request_t* request);

int resp_decode_request(const char *buf, size_t buf_len, resp_request_t *request, size_t *consumed);
int resp_decode_request_inplace(char *buf, size_t buf_len,
                                resp_request_t *request, size_t *consumed);
int resp_decode_request_inplace_cached(char *buf, size_t buf_len,
                                       resp_request_t *request,
                                       char **argv_cache,
                                       size_t *argv_len_cache,
                                       size_t cache_capacity,
                                       size_t *consumed);

void resp_request_free(resp_request_t *request);

int resp_encode_stream(const resp_request_t *request, char **out_buf, size_t *out_len);

#endif
