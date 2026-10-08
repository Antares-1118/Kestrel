CC := gcc
CFLAGS := -Wall -Wextra -O2
INCLUDES := -I../src -I../src/RESP2

COMMON_SRCS := ../src/RESP2/kvs_resp.c ../src/kvs_mempool.c
TARGETS := insert_100k insert_2m_save_qps insert_100k_batch long_command_test get_100k

.PHONY: all clean

all: $(TARGETS)

insert_100k: insert_100k.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

insert_2m_save_qps: insert_2m_save_qps.c insert_100k.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $< $(COMMON_SRCS) -o $@

insert_100k_batch: insert_100k_batch.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ -pthread

long_command_test: long_command_test.c
	$(CC) $(CFLAGS) $^ -o $@

get_100k: get_100k.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

clean:
	rm -f $(TARGETS)
