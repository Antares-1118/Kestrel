#ifndef REPL_COMMON_H
#define REPL_COMMON_H

#include <linux/types.h>

#define REPL_TINY_CHUNK_SIZE 256U
#define REPL_MEDIUM_CHUNK_SIZE 1024U
#define REPL_CHUNK_SIZE 4096U
#define REPL_LARGE_CHUNK_SIZE (128U * 1024U)
#define REPL_MAX_MESSAGE_SIZE (4U * 1024U * 1024U)
#define REPL_RING_SIZE (16U * 1024U * 1024U)

#define REPL_FLAG_CAPTURE (1U << 0)
#define REPL_FLAG_DEBUG   (1U << 1)

struct repl_chunk_header {
    __u64 sequence;
    __u32 total_len;
    __u32 offset;
    __u32 chunk_len;
    __u32 reserved;
};

struct repl_chunk_event {
    struct repl_chunk_header header;
    char data[REPL_CHUNK_SIZE];
};

struct repl_tiny_chunk_event {
    struct repl_chunk_header header;
    char data[REPL_TINY_CHUNK_SIZE];
};

struct repl_medium_chunk_event {
    struct repl_chunk_header header;
    char data[REPL_MEDIUM_CHUNK_SIZE];
};

struct repl_large_chunk_event {
    struct repl_chunk_header header;
    char data[REPL_LARGE_CHUNK_SIZE];
};

struct repl_bpf_stats {
    __u64 dropped_commands;
    __u64 read_errors;
    __u64 ring_full;
    __u64 tail_call_failures;
    __u64 uprobe_hits;
    __u64 uprobe_bytes;
};
#endif
