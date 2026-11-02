#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

#include "repl_common.h"

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, REPL_RING_SIZE);
} repl_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, __u32);
} repl_enabled SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, __u64);
} repl_sequence SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, struct repl_bpf_stats);
} repl_stats SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, struct repl_debug_stats);
} repl_debug_stats SEC(".maps");

struct repl_capture_state {
    __u64 resp;
    __u64 sequence;
    __u32 total_len;
    __u32 offset;
};

struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, struct repl_capture_state);
} repl_capture_state SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_PROG_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, __u32);
} repl_chunk_programs SEC(".maps");

/* 仅用于测量 uprobe 陷入本身的开销，不读取参数或访问 BPF map。 */
SEC("uprobe/kvs_repl_uprobe_commit_point_noop")
int uprobe_noop(struct pt_regs *ctx)
{
    (void)ctx;
    return 0;
}

static __always_inline void record_drop(void)
{
    __u32 key = 0;
    struct repl_bpf_stats *stats = bpf_map_lookup_elem(&repl_stats, &key);

    if (stats != 0)
        __sync_fetch_and_add(&stats->dropped_commands, 1);
}

#define DEFINE_EMIT_EVENT(function_name, event_type)                         \
static __always_inline int function_name(const char *resp, __u32 len,       \
                                          __u64 sequence)                    \
{                                                                            \
    struct event_type *event;                                                \
                                                                             \
    event = bpf_ringbuf_reserve(&repl_events, sizeof(*event), 0);            \
    if (event == 0)                                                          \
        return -1;                                                           \
    event->header.sequence = sequence;                                       \
    event->header.total_len = len;                                           \
    event->header.offset = 0;                                                \
    event->header.chunk_len = len;                                           \
    event->header.reserved = 0;                                              \
    if (bpf_probe_read_user(event->data, len, resp) != 0) {                  \
        bpf_ringbuf_discard(event, 0);                                       \
        return -2;                                                           \
    }                                                                        \
    bpf_ringbuf_submit(event, BPF_RB_NO_WAKEUP);                             \
    return 0;                                                                \
}

DEFINE_EMIT_EVENT(emit_tiny_event, repl_tiny_chunk_event)
DEFINE_EMIT_EVENT(emit_medium_event, repl_medium_chunk_event)
DEFINE_EMIT_EVENT(emit_small_event, repl_chunk_event)

static __always_inline void record_emit_result(struct repl_bpf_stats *stats,
                                                int result)
{
    if (result == -2)
        __sync_fetch_and_add(&stats->read_errors, 1);
    else if (result != 0)
        __sync_fetch_and_add(&stats->ring_full, 1);
}

SEC("uprobe/repl_emit_large_chunk")
int emit_large_chunk(struct pt_regs *ctx)
{
    struct repl_capture_state *state;
    struct repl_large_chunk_event *event;
    struct repl_bpf_stats *stats = 0;
    __u32 verifier_remaining;
    __u32 remaining;
    __u32 chunk_len;
    __u32 next_offset;
    __u32 key = 0;

    state = bpf_map_lookup_elem(&repl_capture_state, &key);
    stats = bpf_map_lookup_elem(&repl_stats, &key);
    if (state == 0 || stats == 0)
        return 0;
    if (state->resp == 0 || state->total_len == 0 ||
        state->total_len > REPL_MAX_MESSAGE_SIZE ||
        state->offset >= state->total_len) {
        __sync_fetch_and_add(&stats->dropped_commands, 1);
        return 0;
    }

    remaining = state->total_len - state->offset;
    if (remaining >= REPL_LARGE_CHUNK_SIZE) {
        chunk_len = REPL_LARGE_CHUNK_SIZE;
    } else {
        verifier_remaining = remaining;
        __asm__ __volatile__("" : "+r"(verifier_remaining));
        chunk_len = verifier_remaining & (REPL_LARGE_CHUNK_SIZE - 1U);
    }
    if (chunk_len == 0)
        return 0;

    event = bpf_ringbuf_reserve(&repl_events, sizeof(*event), 0);
    if (event == 0) {
        __sync_fetch_and_add(&stats->ring_full, 1);
        return 0;
    }
    event->header.sequence = state->sequence;
    event->header.total_len = state->total_len;
    event->header.offset = state->offset;
    event->header.chunk_len = chunk_len;
    event->header.reserved = 0;
    if (bpf_probe_read_user(event->data, chunk_len,
                            (const char *)state->resp + state->offset) != 0) {
        bpf_ringbuf_discard(event, 0);
        __sync_fetch_and_add(&stats->read_errors, 1);
        return 0;
    }
    bpf_ringbuf_submit(event, BPF_RB_NO_WAKEUP);

    next_offset = state->offset + chunk_len;
    if (next_offset < state->total_len) {
        state->offset = next_offset;
        bpf_tail_call(ctx, &repl_chunk_programs, 0);
        __sync_fetch_and_add(&stats->tail_call_failures, 1);
    }
    return 0;
}

/* 调试模式只统计提交次数和字节数，不执行捕获与 ring buffer 操作。 */
SEC("uprobe/kvs_repl_uprobe_commit_point_debug")
int count_committed_resp(struct pt_regs *ctx)
{
    __u64 len = (__u64)PT_REGS_PARM2(ctx);
    struct repl_debug_stats *stats;
    __u32 key = 0;

    stats = bpf_map_lookup_elem(&repl_debug_stats, &key);
    if (stats != 0) {
        stats->commands++;
        stats->bytes += len;
    }
    return 0;
}

/* 正常模式只在客户端写操作成功提交后捕获原始 RESP。 */
SEC("uprobe/kvs_repl_uprobe_commit_point")
int capture_committed_resp(struct pt_regs *ctx)
{
    const char *resp = (const char *)PT_REGS_PARM1(ctx);
    __u64 len = (__u64)PT_REGS_PARM2(ctx);
    struct repl_bpf_stats *stats = 0;
    __u64 *counter;
    __u64 sequence;
    __u32 *enabled;
    __u32 key = 0;

    enabled = bpf_map_lookup_elem(&repl_enabled, &key);
    if (enabled == 0)
        return 0;
    if (!(*enabled & REPL_FLAG_CAPTURE))
        return 0;
    if (resp == 0 || len == 0 || len > REPL_MAX_MESSAGE_SIZE) {
        record_drop();
        return 0;
    }
    counter = bpf_map_lookup_elem(&repl_sequence, &key);
    stats = bpf_map_lookup_elem(&repl_stats, &key);
    if (counter == 0 || stats == 0)
        return 0;
    sequence = __sync_fetch_and_add(counter, 1) + 1;

    if (len <= REPL_TINY_CHUNK_SIZE) {
        record_emit_result(stats,
                           emit_tiny_event(resp, (__u32)len, sequence));
        return 0;
    }
    if (len <= REPL_MEDIUM_CHUNK_SIZE) {
        record_emit_result(stats,
                           emit_medium_event(resp, (__u32)len, sequence));
        return 0;
    }
    if (len <= REPL_CHUNK_SIZE) {
        record_emit_result(stats,
                           emit_small_event(resp, (__u32)len, sequence));
        return 0;
    }

    {
        struct repl_capture_state *state;

        state = bpf_map_lookup_elem(&repl_capture_state, &key);
        if (state == 0) {
            __sync_fetch_and_add(&stats->dropped_commands, 1);
            return 0;
        }
        state->resp = (__u64)resp;
        state->sequence = sequence;
        state->total_len = (__u32)len;
        state->offset = 0;
        bpf_tail_call(ctx, &repl_chunk_programs, 0);
        __sync_fetch_and_add(&stats->tail_call_failures, 1);
    }
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
