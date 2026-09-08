CC := gcc
CFLAGS := -Wall -Wextra -O2
INCLUDES := -I../src -I../src/RESP2

COMMON_SRCS := ../src/RESP2/kvs_resp.c ../src/kvs_mempool.c
TARGETS := insert_100k get_100k

.PHONY: all clean

all: $(TARGETS)

insert_100k: insert_100k.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

get_100k: get_100k.c $(COMMON_SRCS)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@

clean:
	rm -f $(TARGETS)
