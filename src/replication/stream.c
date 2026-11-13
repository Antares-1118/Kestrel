#define _GNU_SOURCE
#include "stream.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdio.h>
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
    s->message = NULL;
}

int repl_enqueue(struct repl_stream *s, const void *data, size_t len)
{
    if (s->failed) return -1;
    if (!len || len > REPL_MAX_MESSAGE) {
        fprintf(stderr, "replication: invalid queued command length=%zu\n", len);
        goto fail;
    }
    struct repl_message *m;
    if (sizeof(*m) + len > REPL_QUEUE_LIMIT - s->bytes) {
        fprintf(stderr, "replication: queue limit exceeded: reserved=%zu requested=%zu limit=%u\n",
                s->bytes, sizeof(*m) + len, REPL_QUEUE_LIMIT);
        goto fail;
    }
    m = malloc(sizeof(*m) + len);
    if (!m) {
        fprintf(stderr, "replication: message allocation failed: length=%zu\n", len);
        goto fail;
    }
    m->next = NULL;
    m->len = len;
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
    if (n < 0)
        fprintf(stderr, "replication: stream %s failed: %s\n",
                sending ? "send" : "receive", strerror(errno));
    else
        fprintf(stderr, "replication: stream peer closed connection\n");
    return -1;
}

int repl_stream_step(struct repl_stream *s)
{
    int64_t now = repl_now();
    if (s->failed) return -1;
    if (!s->active) {
        if (!s->head && now < s->heartbeat) return 0;
        static char heartbeat[] = "*2\r\n$4\r\nECHO\r\n$2\r\nOK\r\n";
        /* 每次只发送一条命令，收到确认后才释放并推进下一条。 */
        s->sending_command = s->head != NULL;
        s->length = s->head ? s->head->len : sizeof(heartbeat) - 1;
        s->message = s->head ? s->head->data : heartbeat;
        s->ack_length = s->sending_command ? 5 : 8;
        s->body_sent = s->ack_read = 0;
        s->deadline = now + 30000;
        s->active = 1;
    }
    if (now >= s->deadline) {
        fprintf(stderr, "replication: stream timeout: sent=%zu/%zu ack=%zu/%zu\n",
                s->body_sent, s->length, s->ack_read, s->ack_length);
        return -1;
    }
    int progress = 0;
    if (s->body_sent < s->length) {
        progress = advance(s->fd, s->message, s->length, &s->body_sent, 1);
        if (progress < 0) return -1;
    }
    /* 保留短写和分段确认的进度，不阻塞其他从节点。 */
    if (s->ack_read < s->ack_length) {
        size_t previous = s->ack_read;
        int rc = advance(s->fd, s->ack, s->ack_length, &s->ack_read, 0);
        if (rc < 0) return -1;
        progress |= rc;
        for (size_t i = previous; i < s->ack_read; ++i) {
            char expected = s->sending_command ? "+OK\r\n"[i] : "$2\r\nOK\r\n"[i];
            if (s->ack[i] != expected) {
                fprintf(stderr, "replication: unexpected acknowledgement at byte=%zu: got=0x%02x expected=0x%02x command=%d\n",
                        i, (unsigned char)s->ack[i], (unsigned char)expected, s->sending_command);
                return -1;
            }
        }
    }
    if (s->body_sent < s->length || s->ack_read < s->ack_length) return progress;
    if (s->sending_command) pop(s);
    s->message = NULL;
    s->active = 0;
    s->heartbeat = now + 1000;
    return 1;
}
