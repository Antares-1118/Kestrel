#ifndef KVS_PERSIST_H
#define KVS_PERSIST_H

struct resp_request;
int kvs_vector_persist_init(const char *path);
int kvs_vector_persist_command(const char *cmd);
int kvs_vector_persist_record(struct resp_request *request);
/* 当前引擎的 create 回调同时初始化实例并按配置恢复数据。 */
typedef int (*kvs_persist_restore_fn)(void *instance, const char *path);

/* 管理文件路径，先恢复数据，再打开追加日志等持久化资源。 */
int kvs_persist_init(const char *path, void *instance,
                     kvs_persist_restore_fn restore);
/* 成功修改内存后调用；非 AOF 模式无需追加日志。 */
int kvs_persist_record(struct resp_request *request);
/* 刷出待写日志并关闭持久化资源，释放路径；不销毁引擎实例。 */
void kvs_persist_close(void);

#endif
