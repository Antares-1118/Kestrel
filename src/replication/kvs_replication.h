#ifndef KVS_REPLICATION_H
#define KVS_REPLICATION_H

#include <stddef.h>
#include <stdint.h>

int kvs_replication_start(unsigned short port, int is_master);
int kvs_replication_accept_full_sync(int fd, uint32_t type);
void kvs_replication_notify_disconnect(void);
void kvs_repl_enqueue_raw_resp(const void *resp, size_t len);

/* 外部 eBPF 转发器使用的稳定 uprobe 挂载点。 */
void kvs_repl_uprobe_commit_point(const void *resp, size_t len);

#endif
