#ifndef KVS_BGSAVE_H
#define KVS_BGSAVE_H

/* 保存回调在 fork 后的子进程中执行。 */
typedef int (*kvs_bgsave_save_fn)(void *instance, const char *path);

/* 返回 0：已启动；1：已有保存任务；-1：启动失败。 */
int kvs_bgsave_start(void *instance, kvs_bgsave_save_fn save, const char *path);
/* 在普通执行上下文消费子进程退出结果，更新状态和日志。 */
void kvs_bgsave_reap(void);
/* 在线程创建之前调用，让所有线程继承屏蔽的 SIGCHLD。 */
int kvs_bgsave_events_init(void);
/* 工作线程创建后，仅在主线程启用 SIGCHLD 处理。 */
int kvs_bgsave_events_enable(void);
void kvs_bgsave_events_close(void);

#endif
