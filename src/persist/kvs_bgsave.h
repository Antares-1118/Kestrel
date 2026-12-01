#ifndef KVS_BGSAVE_H
#define KVS_BGSAVE_H

/* 保存回调在 fork 后的子进程中执行。 */
typedef int (*kvs_bgsave_save_fn)(void *instance, const char *path);

/* 返回 0：已启动；1：已有保存任务；-1：启动失败。 */
int kvs_bgsave_start(void *instance, kvs_bgsave_save_fn save, const char *path);
/* 非阻塞地检查并回收一次。 */
void kvs_bgsave_reap(void);
/* 启动定期回收子进程的协程。 */
int kvs_bgsave_reaper_start(void);

#endif
