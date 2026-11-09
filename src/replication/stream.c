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
    struct repl_message *m = s->head;
    s->head = m->next;
    if (!s->head) s->tail = NULL;
    s->bytes -= sizeof(*m) + m->len;
    free(m);
}

void repl_stream_clear(struct repl_stream *s)
{
    while (s->head) pop(s);
    free(s->batch);
    s->batch = NULL;
}

int repl_enqueue(struct repl_stream *s, const void *data, size_t len)
{
    if (s->failed) return -1;
    if (!len || len > REPL_MAX_MESSAGE ||
        s->bytes + sizeof(struct repl_message) + len > REPL_QUEUE_LIMIT) goto fail;
    struct repl_message *m = malloc(sizeof(*m) + len);
    if (!m) goto fail;
    m->next = NULL; m->len = len;
    memcpy(m->data, data, len);
    if (s->tail) s->tail->next = m;
    else s->head = m;
    s->tail = m;
    s->bytes += sizeof(*m) + len;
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
        s->batch_count = 0;
        s->length = 0;
        /* 直接拼接普通 RESP 命令，让 server_reader 使用现有批量回复机制。 */
        for (struct repl_message *m = s->head; m; m = m->next) {
            if (s->batch_count == REPL_BATCH_COMMANDS ||
                (s->batch_count && s->length + m->len > REPL_BATCH_BYTES)) break;
            s->length += m->len;
            ++s->batch_count;
        }
        static const char heartbeat[] = "*2\r\n$4\r\nECHO\r\n$2\r\nOK\r\n";
        if (!s->batch_count) s->length = sizeof(heartbeat) - 1;
        s->batch = malloc(s->length);
        if (!s->batch) return -1;
        size_t offset = 0;
        struct repl_message *m = s->head;
        for (unsigned i = 0; i < s->batch_count; ++i, m = m->next) {
            memcpy(s->batch + offset, m->data, m->len);
            offset += m->len;
        }
        if (!s->batch_count) memcpy(s->batch, heartbeat, s->length);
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
    for (unsigned i = 0; i < s->batch_count; ++i) pop(s);
    free(s->batch);
    s->batch = NULL;
    s->active = 0;
    s->heartbeat = now + 1000;
    return 1;
}
