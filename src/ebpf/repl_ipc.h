#ifndef REPL_IPC_H
#define REPL_IPC_H

#include <stdint.h>

#define REPL_IPC_SOCKET_PREFIX "/tmp/kvstore-repl-"
#define REPL_IPC_IP_LEN 64

enum repl_ipc_message_type {
    REPL_IPC_TARGET = 1,
    REPL_IPC_LIVE = 2,
};

struct repl_ipc_header {
    uint32_t type;
    uint32_t reserved;
    uint64_t length;
};

struct repl_ipc_target {
    uint16_t port;
    uint16_t reserved;
    char ip[REPL_IPC_IP_LEN];
};

struct repl_ipc_status {
    int32_t status;
};

#endif
