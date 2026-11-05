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
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, struct repl_bpf_stats);
} repl_stats SEC(".maps");

SEC("uprobe/kvs_repl_uprobe_commit_point")
int capture_committed_resp(struct pt_regs *ctx)
{
    const char *resp = (const char *)PT_REGS_PARM1(ctx);
    __u64 len = (__u64)PT_REGS_PARM2(ctx);
    struct repl_event *event;
    struct repl_bpf_stats *stats = 0;
    __u64 start_ns = 0;
    __u32 key = 0;
    __u32 *enabled;

    enabled = bpf_map_lookup_elem(&repl_enabled, &key);
    if (enabled == 0 || !(*enabled & REPL_FLAG_CAPTURE))
        return 0;

    if (*enabled & REPL_FLAG_PROFILE) {
        start_ns = bpf_ktime_get_ns();
        stats = bpf_map_lookup_elem(&repl_stats, &key);
        if (stats != 0)
            stats->attempted++;
    }

    if (resp == 0 || len == 0 || len > REPL_MAX_MESSAGE_SIZE) {
        if (stats != 0)
            stats->oversized++;
        return 0;
    }

    event = bpf_ringbuf_reserve(&repl_events, sizeof(*event), 0);
    if (event == 0) {
        if (stats != 0)
            stats->ring_full++;
        return 0;
    }

    event->capture_ns = start_ns;
    event->len = (__u32)len;
    if (bpf_probe_read_user(event->data, len, resp) != 0) {
        bpf_ringbuf_discard(event, 0);
        if (stats != 0)
            stats->read_errors++;
        return 0;
    }

    event->bpf_ns = start_ns == 0 ? 0 : bpf_ktime_get_ns() - start_ns;
    if (stats != 0)
        stats->submitted++;

    bpf_ringbuf_submit(event, BPF_RB_NO_WAKEUP);
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
