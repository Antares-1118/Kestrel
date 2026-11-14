CC := gcc
CFLAGS := -Wall -Wextra -O2
INCLUDES := -I../src -I../src/RESP2

COMMON_SRCS := ../src/RESP2/kvs_resp.c ../src/kvs_mempool.c
TARGETS := insert_data save_qps long_command_test get_data mem_test rdma_bench sendfile_bench replication_queue_test

.PHONY: all clean

all: $(TARGETS)

replication_queue_test: replication_queue_test.c ../src/replication/stream.c ../src/replication/stream.h
	$(CC) $(CFLAGS) $(INCLUDES) replication_queue_test.c ../src/replication/stream.c -o $@

insert_data: insert_data.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

save_qps: save_qps.c insert_data.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $< $(COMMON_SRCS) -o $@

long_command_test: long_command_test.c
	$(CC) $(CFLAGS) $^ -o $@

get_data: get_data.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

mem_test: mem_test.c insert_data
	$(CC) $(CFLAGS) $< -o $@

# 测速程序独立编译，输出到当前 test 目录。
rdma_bench: rdma_bench.c
	$(CC) $(CFLAGS) -g $< -o $@ -libverbs -luring

sendfile_bench: sendfile_bench.c
	$(CC) $(CFLAGS) -g $< -o $@ -luring

clean:
	rm -f $(TARGETS)
