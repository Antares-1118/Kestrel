#ifndef KVS_RDMA_WRITE_H
#define KVS_RDMA_WRITE_H
#include <stddef.h>
#include <stdint.h>
struct sync_rdma;
struct sync_rdma *sync_rdma_open(int tcp);
void sync_rdma_close(struct sync_rdma *r);
int sync_rdma_transfer(struct sync_rdma *r, int tcp, int file,
                       uint64_t size, int sending);
int sync_io(int fd, void *buf, size_t len, int sending);
#endif
