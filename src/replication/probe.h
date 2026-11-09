#ifndef KVS_REPL_PROBE_H
#define KVS_REPL_PROBE_H

#define REPL_CHUNK 4096
#define REPL_IPC_MAGIC 0x4b564550U
#define REPL_SOCKET_PATH "/tmp/kvstore-forwarder.sock"
enum repl_ipc_op { REPL_HELLO = 1, REPL_REGISTER, REPL_READY };

/* 本机 IPC 和 BPF 事件使用固定宽度字段，不包含进程指针。 */
struct repl_ipc {
    unsigned int magic, op;
    unsigned long long cookie;
};

struct repl_event {
    unsigned long long cookie;
    unsigned int offset, total, len, reserved;
    char data[REPL_CHUNK];
};
#endif
