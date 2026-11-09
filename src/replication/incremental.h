#ifndef KVS_INCREMENTAL_H
#define KVS_INCREMENTAL_H
#include <stddef.h>
#include <stdint.h>
struct repl_session;
int kvs_repl_init(void);
int kvs_repl_active(void);
void kvs_repl_cleanup(void);
struct repl_session *kvs_repl_prepare(int fd);
void kvs_repl_begin(struct repl_session *s);
int kvs_repl_ready(struct repl_session *s);
void kvs_repl_abort(struct repl_session *s);
void kvs_repl_publish(const void *data, size_t len);
void kvs_repl_invalidate(void);
void kvs_repl_slave_attach(int fd);
int kvs_repl_take_upstream(void);
void kvs_sync_pause(uint64_t msecs);
#endif
