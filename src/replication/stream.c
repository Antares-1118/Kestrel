#define _GNU_SOURCE
#include "stream.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

int64_t repl_now(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

void repl_stream_init(struct repl_stream *s, int fd)
{
    memset(s, 0, sizeof(*s));
    s->fd = fd;
}

static void pop(struct repl_stream *s)
{
    struct repl_batch *m = s->head;
    s->head = m->next;
    if (!s->head) s->tail = NULL;
    s->bytes -= sizeof(*m) + m->capacity;
    free(m);
}

void repl_stream_clear(struct repl_stream *s)
{
    while (s->head) pop(s);
    s->batch = NULL;
}

int repl_enqueue(struct repl_stream *s, const void *data, size_t len)
{
    if (s->failed) return -1;
    if (!len || len > REPL_MAX_MESSAGE) goto fail;
    struct repl_batch *m = s->tail;
    /* 正在发送的批次保持不变，新命令只追加到未发送的尾批次。 */
    if (!m || (s->active && s->batch_count && m == s->head) ||
        m->count == REPL_BATCH_COMMANDS || len > m->capacity - m->len) {
        size_t capacity = len > REPL_BATCH_BYTES ? len : REPL_BATCH_BYTES;
        /* 按实际保留容量计算上限，避免大量未填满批次突破内存限制。 */
        if (sizeof(*m) + capacity > REPL_QUEUE_LIMIT - s->bytes) goto fail;
        m = malloc(sizeof(*m) + capacity);
        if (!m) goto fail;
        m->next = NULL; m->len = 0; m->capacity = capacity; m->count = 0;
        if (s->tail) s->tail->next = m;
        else s->head = m;
        s->tail = m;
        s->bytes += sizeof(*m) + capacity;
    }
    memcpy(m->data + m->len, data, len);
    m->len += len;
    ++m->count;
    return 0;
fail:
    s->failed = 1;
    return -1;
}

/* 每次只推进一次系统调用，慢从节点不会阻塞客户端或其他从节点。 */
static int advance(int fd, void *buf, size_t len, size_t *offset, int sending)
{
    ssize_t n = sending ? syscall(SYS_sendto, fd, (char *)buf + *offset,
        len - *offset, MSG_NOSIGNAL | MSG_DONTWAIT, NULL, 0) :
        syscall(SYS_recvfrom, fd, (char *)buf + *offset, len - *offset,
                MSG_DONTWAIT, NULL, NULL);
    if (n > 0) { *offset += n; return 1; }
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) return 0;
    return -1;
}

int repl_stream_step(struct repl_stream *s)
{
    int64_t now = repl_now();
    if (s->failed) return -1;
    if (!s->active) {
        if (!s->head && now < s->heartbeat) return 0;
        static char heartbeat[] = "*2\r\n$4\r\nECHO\r\n$2\r\nOK\r\n";
        /* 入队时已完成拼接，直接发送队列内存，确认后才释放整个批次。 */
        s->batch_count = s->head ? s->head->count : 0;
        s->length = s->head ? s->head->len : sizeof(heartbeat) - 1;
        s->batch = s->head ? s->head->data : heartbeat;
        s->ack_length = s->batch_count ? s->batch_count * 5 : 8;
        s->body_sent = s->ack_read = 0;
        s->deadline = now + 30000;
        s->active = 1;
    }
    if (now >= s->deadline) return -1;
    int progress = 0;
    if (s->body_sent < s->length) {
        progress = advance(s->fd, s->batch, s->length, &s->body_sent, 1);
        if (progress < 0) return -1;
    }
    /* 边发送边收取回复，避免接收端批量回复时双方缓冲区相互等待。 */
    if (s->ack_read < s->ack_length) {
        size_t previous = s->ack_read;
        int rc = advance(s->fd, s->ack, s->ack_length, &s->ack_read, 0);
        if (rc < 0) return -1;
        progress |= rc;
        for (size_t i = previous; i < s->ack_read; ++i) {
            char expected = s->batch_count ? "+OK\r\n"[i % 5] : "$2\r\nOK\r\n"[i];
            if (s->ack[i] != expected) return -1;
        }
    }
    if (s->body_sent < s->length || s->ack_read < s->ack_length) return progress;
    if (s->batch_count) pop(s);
    s->batch = NULL;
    s->active = 0;
    s->heartbeat = now + 1000;
    return 1;
}
