#ifndef KVS_SYNC_H
#define KVS_SYNC_H
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include <errno.h>
#include <limits.h>
#include <stdarg.h>
#include "kvstore.h"
#include "RESP2/kvs_resp.h"
#include "kvs_wal.h"
#include <sys/socket.h>
#include <sys/types.h>
#include "config.h"
#include "./persist/kvs_pers.h"


int kvs_rdma_rdb_create(void *inst, char **out_buf, size_t *out_len);
int kvs_sendfile_rdb_create(void *inst, int fd, size_t *out_len);
int kvs_rdma_rdb_load(void *inst, const char *rdb_buf, size_t buf_len);
#endif
