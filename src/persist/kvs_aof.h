#ifndef KVS_AOF_H
#define KVS_AOF_H

#include <stddef.h>

/* 从快照路径生成 .log 路径；调用方使用 mem_free 释放。 */
char *kvs_aof_path(const char *path);
int kvs_aof_init(const char *log_path);
void kvs_aof_close(void);
/* 追加 RESP 命令和 CRC，保持现有日志格式与批量写入策略。 */
int kvs_aof_append(const char *buf, size_t len);

#endif
