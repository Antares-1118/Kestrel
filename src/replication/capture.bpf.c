#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include "probe.h"

/* 加载前设置，只测探针入口时不执行拷贝或环形缓冲区操作。 */
const volatile unsigned int capture_only = 0; //探针入口性能测试开关

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 16 * 1024 * 1024);
} events SEC(".maps");//定义一个名为 events , 容量为 16MiB 的 bpf ring buffer, SEC(".maps")代表将变量放入 ELF 的 .maps 节, 从而使libbpf识别并创建唤醒缓冲区的 BPF Map

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, unsigned int);
    __type(value, unsigned long long);
} lost SEC(".maps");//定义一个名为 lost 的 bpf 数组, 用于保存丢失的事件数量

static void record_loss(void)
{
    unsigned int key = 0;
    unsigned long long *count = bpf_map_lookup_elem(&lost, &key);//根据key查找lost的值,并返回值的指针
    if (count) __sync_fetch_and_add(count, 1);//原子加法, 将 *count 加 1
}//

/* 保留 uprobe/ 前缀以兼容当前 libbpf；实际 PID 和偏移由转发器显式指定。 */
SEC("uprobe/kvs_repl_probe")
int capture(struct pt_regs *ctx)
{
    if (capture_only) return 0;                                             //探针入口性能测试, 陷入uprobe后立即退出
    /* 探针参数来自 64 位寄存器，必须检查完整宽度，不能只约束低 32 位。 */
    __u64 len = PT_REGS_PARM3(ctx);                                         //[1.从探针触发时的寄存器上下文 ctx 中, 读取被探测函数的第 3 个参数, 保存为64位无符号整数 len
    if (len > REPL_CHUNK) { record_loss(); return 0; }                      //如果长度超过单块上限, 丢弃事件并退出, 避免越界
    struct repl_event *e = bpf_ringbuf_reserve(&events, sizeof(*e), 0);     //定义事件e, 使用bpf_ringbuf_reserve()分配一块大小为struct repl_event的空间, 用于向 ring buffer 填充主节点通过 bpf 交给转发器的单个数据块
    if (!e) { record_loss(); return 0; }                    
    e->kind = PT_REGS_PARM1(ctx);                                         //[2.同步会话标识, 给每个从节点分配的唯一编号, 用于识别哪个从节点正在同步
    e->offset = PT_REGS_PARM4(ctx);                                         //[3.该块在完整命令中的offset
    e->total = PT_REGS_PARM5(ctx);                                          //[4.该快所在的完整命令的长度
    e->len = len;                                                           //[5.当前数据块长度
    e->reserved = 0;
    /* 开始标记与写成功的数据块共用环形缓冲区，保留探针的触发顺序。 */
    if (len && bpf_probe_read_user(e->data, len, (void *)PT_REGS_PARM2(ctx))) { //[6.读取ctx指向的用户态内存(寄存器读出来是整数,主动化为指针),然后填充数据部分
        bpf_ringbuf_discard(e, BPF_RB_NO_WAKEUP);                           //填充失败-->丢弃事件e
        record_loss();                                                      //填充失败-->丢失记录+1
        return 0;
    }
    /* 普通数据交给定时器消费，开始缓存标记立即通知转发进程。 */
    unsigned long flags = e->kind == REPL_BEGIN ? BPF_RB_FORCE_WAKEUP : BPF_RB_NO_WAKEUP;
    bpf_ringbuf_submit(e, flags);                                           //将填好的事件 e 提交到环形缓冲区，供用户态转发器读取, 并按 flags 决定是否唤醒它
    return 0;
}

char LICENSE[] SEC("license") = "GPL";                                      //在 ELF 的 license 节声明该 bpf 程序 采用 gpl许可, 内核判断其能否使用 bpf 功能
