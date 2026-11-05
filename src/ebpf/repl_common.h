#ifndef REPL_COMMON_H
#define REPL_COMMON_H

#include <linux/types.h>

#define REPL_MAX_MESSAGE_SIZE 4096U
#define REPL_RING_SIZE (1U * 1024U * 1024U)
#define REPL_FLAG_CAPTURE 1U
#define REPL_FLAG_PROFILE 2U

struct repl_event {
    __u64 capture_ns;
    __u64 bpf_ns;
    __u32 len;
    char data[REPL_MAX_MESSAGE_SIZE];
};

struct repl_bpf_stats {
    __u64 attempted;
    __u64 submitted;
    __u64 ring_full;
    __u64 read_errors;
    __u64 oversized;
};

#endif
