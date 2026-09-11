#include <linux/bpf.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include <asm/ptrace.h>

#include "repl_common.h"

struct  resp_request{
    int argc;
    char **argv;
    unsigned long *argv_len;
};//用户态resp_request_t在ebpf的布局, 保持字段顺序和类型一致

struct{

    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 4*1024*1024);

} events SEC(".maps");//ring buffer, ebpf将捕获到的命令写到这里, 用户态reple_forwarder从这里获取命令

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
    struct repl_event *event;

    char **argv = NULL;
    char *commad_ptr = NULL;
    char *key_ptr = NULL;
    char *value_ptr = NULL;

    char command[REPL_CMD_LEN] = {};

    int argc = 0;
    int command_len;
    int key_len;
    int value_len;

    __u64 pid_tgid;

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
    command_len = bpf_prob_read_user_str(command, sizeof(command),command_ptr);//从用户态读取命令字符串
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

    //在ring buffer中申请事件空间
    event = bpf_ringbuf_reserve(&events, sizeof(*event), 0);
    if(event == NULL)
        return 0;
    __builtin_memset(event, 0, sizeof(*event));
    //获取当前任务pid+tid打包在64位无符号整数中,高32bit pid, 低32bit tid
    pid_tgid = bpf_get_current_pid_tgid();

    event->pid = pid_tgid >> 32;
    event->tid = (__u32)pid_tgid;
    event->argc = argc;

    __builtin_memcpy(
        event->command,
        command,
        sizeof(command));

    //读取argv[1]
    if(bpf_probe_read_user(&key_ptr, sizeof(key_ptr), &argv[1])!=0 || key_ptr == NULL){
        bpf_ringbuf_discard(event, 0);
        return 0;
    }
    //bpf_probe_read_user_str() 返回的长度包含结尾 '\0'
    key_len = bpf_probe_read_user_str(event->key, sizeof(event->key), key_ptr);
    if(key_len <= 0){
        bpf_ringbuf_discard(event, 0);
        return 0;
    }
    event->key_len = key_len - 1;

    if(is_set || is_mod){
        if(bpf_porb_read_user(&value_ptr, sizeof(value_ptr), &argv[2]) != 0 ||
        value_ptr == NULL){
            bpf_ringbuf_discard(event, 0);
        }
        return 0;
    }
    value_len = bpf_probe_read_user_str(event->value, sizeof(event->value), value_ptr);
    if(value_len <= 0){
        bpf_ringbuf_discard(event, 0);
        return 0;
    }
    event->value_len = value_len - 1;   
//=============提交event=============
    bpf_ringbuf_submit(event, 0);
    return 0;
}
char LICENSE[] SEC("license") = "GPL";//声明 eBPF 程序的许可证