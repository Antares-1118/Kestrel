#ifndef REPL_COMMON_H
#define REPL_COMMON_H

#include <linux/types.h>

#define REPL_CMD_LEN        8
#define REPL_KEY_LEN        128
#define REPL_VALUE_LEN      512

struct repl_evnt{

    __u32 pid;
    __u32 tid;

    __u32 argc;
    __u32 key_len;
    __u32 value_len;

    char command[REPL_CMD_LEN];
    char key[REPL_KEY_LEN];
    char value[REPL_VALUE_LEN];

};
int handle_event(void *arg, void *data, size_t data_size);
#endif