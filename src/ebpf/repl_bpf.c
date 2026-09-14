#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

#include "repl_common.h"

struct  resp_request{
    int argc;
    char **argv;
    unsigned long *argv_len;
};//用户态resp_request_t在ebpf的布局, 保持字段顺序和类型一致

//key 是执行写命令的 pid/tid, value 是本次 request 的地址. uprobe 返回后, execute_request() 函数体立即查询并删除这个标记。

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 4096);
    __type(key, __u64);
    __type(value, struct repl_write_mark);
} write_marks SEC(".maps");

static __always_inline int command_equal(
    const char *command,
    char c0,
    char c1,
    char c2)
{
    return command[0] == c0 &&
            command[1] == c1 &&
            command[2] == c2 &&
            command[3] == '\0';
}

//挂载到execute_request()入口, 并获取第一个参数resp_request_t *request
//x86-64 下使用 PT_REGS_PARM1(ctx) 获取第一个参数。
SEC("uprobe/execute_request")
int capture_write_command(struct pt_regs *ctx){
    struct resp_request *request;
    char **argv = NULL;
    char *command_ptr = NULL;
    char command[8] = {};

    int argc = 0;
    int command_len;
    __u64 pid_tgid;
    struct repl_write_mark mark = {};

    //获取excute_request()的第一个参数

    request = (struct resp_request *)PT_REGS_PARM1(ctx);

    if(request == NULL)
        return 0;
    
    //===========uprobe访问用户态程序内存, 使用bpf_probe_read_user()获取请求信息到event中===============
    if(bpf_probe_read_user(&argc, sizeof(argc), &request->argc)!=0){
        return 0;//首先获取参数量, 获取失败返回0
    }//读取参数量
    if(argc < 2 || argc > 3)
        return 0;//校验参数量, SET/MODE有三个参数,DEL有两个,参数量不匹配返回0;
    if(bpf_probe_read_user(&argv, sizeof(argv), &request->argv)!=0){
        return 0;//获取指向参数数组的指针地址
    }
    if(argv == NULL)
        return 0;//校验地址
    if(bpf_probe_read_user(&command_ptr, sizeof(command_ptr),&argv[0])!=0){
        return 0;//获取第一个参数/命令的地址
    }
    if(command_ptr==NULL)
        return 0;
    command_len = bpf_probe_read_user_str(command, sizeof(command), command_ptr);//从用户态读取命令字符串
    if(command_len <= 0) 
        return 0;
    int is_set = command_equal(command, 'S', 'E', 'T');
    int is_mod = command_equal(command, 'M', 'O', 'D');
    int is_del = command_equal(command, 'D', 'E', 'L');
    //忽略其他命令(GET,EXIST...)
    if(!is_set && !is_mod && !is_del)
        return 0;
    if((is_set || is_mod) && argc != 3)
        return 0;
    if(is_del &&argc !=2)
        return 0;

    /*
     * 到这里已经确认是 SET/MOD/DEL。只记录发现结果和 request 地址，
     * 不读取 key/value，因此单条命令不再受 eBPF 固定事件大小限制。
     */
    pid_tgid = bpf_get_current_pid_tgid();
    mark.request_addr = (__u64)request;
    bpf_map_update_elem(&write_marks, &pid_tgid, &mark, BPF_ANY);
    return 0;
}
char LICENSE[] SEC("license") = "GPL";//声明 eBPF 程序的许可证
