#ifndef KVS_REPLICATION_H
#define KVS_REPLICATION_H

#include <stddef.h>
#include <stdint.h>

typedef struct resp_request resp_request_t;

int kvs_replication_start(unsigned short port, int is_master);
int kvs_replication_accept_full_sync(int fd, uint32_t type);
void kvs_replication_notify_disconnect(void);
void repl_capture_request(resp_request_t *request);

/* Stable uprobe target used by the external eBPF forwarder. */
void kvs_repl_commit_raw(const void *resp, size_t len);

#endif
