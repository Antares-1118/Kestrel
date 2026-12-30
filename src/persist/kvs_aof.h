#ifndef KVS_AOF_H
#define KVS_AOF_H

#include <stddef.h>

typedef struct kvs_aof_writer kvs_aof_writer_t;
kvs_aof_writer_t *kvs_aof_writer_open(const char *path);
void kvs_aof_writer_close(kvs_aof_writer_t *writer);
void kvs_aof_writer_destroy(kvs_aof_writer_t *writer);
int kvs_aof_writer_append(kvs_aof_writer_t *writer, const char *buf, size_t len);

/* 从快照路径生成 .log 路径；调用方使用 mem_free 释放。 */
char *kvs_aof_path(const char *path);
int kvs_aof_init(const char *log_path);
void kvs_aof_close(void);
/* Write one RESP command and CRC directly; success does not imply fsync. */
int kvs_aof_append(const char *buf, size_t len);

#endif
