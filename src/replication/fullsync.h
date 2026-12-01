#ifndef KVS_FULLSYNC_H
#define KVS_FULLSYNC_H
#include <sys/types.h>

/* 身份消息首字节区别于 RESP，网络层收齐八字节后将连接归类为同步连接。 */
#define KVS_SYNC_ID "KVS_SYNC"
#define KVS_REPL_ID "KVS_REPL"
/* slave 的服务端口监听后，通知 master 可以转发增量。 */
int kvs_sync_slave_ready(void);
int kvs_sync_config_check(void);
int kvs_sync_slave(void);
/* 返回 1 表示连接已交给增量转发流程，调用方不再关闭该描述符。 */
int kvs_sync_master(int fd);
/* 只能在引擎所属线程中调用，或在对客户端提供服务前调用。 */
pid_t kvs_sync_snapshot(const char *path);
int kvs_sync_install(const char *path);
#endif
