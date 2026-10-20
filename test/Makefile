CC := gcc
CFLAGS := -Wall -Wextra -O2
INCLUDES := -I../src -I../src/RESP2

COMMON_SRCS := ../src/RESP2/kvs_resp.c ../src/kvs_mempool.c
TARGETS := insert_data save_qps insert_100k_batch long_command_test get_data

.PHONY: all clean

all: $(TARGETS)

insert_data: insert_data.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

save_qps: save_qps.c insert_data.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $< $(COMMON_SRCS) -o $@

insert_100k_batch: insert_100k_batch.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ -pthread

long_command_test: long_command_test.c
	$(CC) $(CFLAGS) $^ -o $@

get_data: get_data.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

clean:
	rm -f $(TARGETS)
