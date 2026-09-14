#ifndef REPL_COMMON_H
#define REPL_COMMON_H

#include <linux/types.h>

/*
 * eBPF 只判断当前请求是不是写命令，不再复制 key/value。
 * value 保存 execute_request() 收到的 request 地址。用户态在函数体刚
 * 开始、request 仍然有效时核对该地址，然后自行深拷贝完整请求。
 */
struct repl_write_mark {
    __u64 request_addr;
};
#endif
