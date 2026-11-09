#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include "probe.h"

/* 加载前设置，只测探针入口时不执行过滤、拷贝或环形缓冲区操作。 */
const volatile unsigned int capture_only = 0;

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 16 * 1024 * 1024);
} events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, unsigned int);
    __type(value, unsigned int);
} master_pid SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, unsigned int);
    __type(value, unsigned long long);
} lost SEC(".maps");

static __always_inline void record_loss(void)
{
    unsigned int key = 0;
    unsigned long long *count = bpf_map_lookup_elem(&lost, &key);
    if (count) __sync_fetch_and_add(count, 1);
}

SEC("uprobe/kvs_repl_probe")
int capture(struct pt_regs *ctx)
{
    if (capture_only) return 0;
    unsigned int key = 0;
    unsigned int *pid = bpf_map_lookup_elem(&master_pid, &key);
    if (!pid || !*pid || *pid != (bpf_get_current_pid_tgid() >> 32)) return 0;
    /* 探针参数来自 64 位寄存器，必须检查完整宽度，不能只约束低 32 位。 */
    __u64 len = PT_REGS_PARM3(ctx);
    if (len > REPL_CHUNK) { record_loss(); return 0; }
    struct repl_event *e = bpf_ringbuf_reserve(&events, sizeof(*e), 0);
    if (!e) { record_loss(); return 0; }
    e->cookie = PT_REGS_PARM1(ctx);
    e->offset = PT_REGS_PARM4(ctx);
    e->total = PT_REGS_PARM5(ctx);
    e->len = len;
    e->reserved = 0;
    /* 开始标记与写成功的数据块共用环形缓冲区，保留探针的触发顺序。 */
    if (len && bpf_probe_read_user(e->data, len, (void *)PT_REGS_PARM2(ctx))) {
        bpf_ringbuf_discard(e, BPF_RB_NO_WAKEUP);
        record_loss();
        return 0;
    }
    /* 普通数据交给定时器批量消费，开始缓存标记立即通知转发进程。 */
    unsigned long flags = e->cookie ? BPF_RB_FORCE_WAKEUP : BPF_RB_NO_WAKEUP;
    bpf_ringbuf_submit(e, flags);
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
