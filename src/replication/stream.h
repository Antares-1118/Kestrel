#ifndef KVS_REPL_STREAM_H
#define KVS_REPL_STREAM_H
#include <stddef.h>
#include <stdint.h>

#define REPL_BATCH_COMMANDS 64
#define REPL_BATCH_BYTES (256U * 1024U)
#define REPL_MAX_MESSAGE (4U * 1024U * 1024U)
#define REPL_QUEUE_LIMIT (64U * 1024U * 1024U)
#define REPL_MAX_SLAVES 16

struct repl_batch {
    struct repl_batch *next;
    size_t len, capacity;
    unsigned count;
    char data[];
};

/* 两种转发方式共用队列和非阻塞发送状态机，队列包含尚未确认的数据。 */
struct repl_stream {
    int fd, failed, active;
    struct repl_batch *head, *tail;
    size_t bytes, length, body_sent, ack_read, ack_length;
    unsigned batch_count;
    char *batch;
    char ack[REPL_BATCH_COMMANDS * 5];
    int64_t deadline, heartbeat;
};

int64_t repl_now(void);
void repl_stream_init(struct repl_stream *s, int fd);
void repl_stream_clear(struct repl_stream *s);
int repl_enqueue(struct repl_stream *s, const void *data, size_t len);
/* 返回 1 表示取得进展，0 表示等待，-1 表示连接或数据已失效。 */
int repl_stream_step(struct repl_stream *s);
#endif
