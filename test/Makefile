CC := gcc
CFLAGS := -Wall -Wextra -O2
INCLUDES := -I../src -I../src/RESP2

COMMON_SRCS := ../src/RESP2/kvs_resp.c ../src/kvs_mempool.c
TARGETS := insert_data save_qps long_command_test get_data mem_test

.PHONY: all clean

all: $(TARGETS)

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

clean:
	rm -f $(TARGETS)
