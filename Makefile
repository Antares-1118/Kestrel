CC = gcc
CFLAGS_MASTER = -DROLE_MASTER=1
CFLAGS_SLAVE  = -DROLE_MASTER=0
TARGET_MASTER = kvstore_master
TARGET_SLAVE = kvstore_slave
TARGET_CLIENT = kvs_client
SRCS =  ./src/persist/kvs_pers.c ./src/config.c ./src/RESP2/kvs_resp.c ./src/kvs_mempool.c ./src/kvstore.c ./src/network/kvs_reactor.c ./src/network/kvs_proactor.c ./src/network/kvs_ntyco.c ./src/kvengine/kvs_array.c ./src/kvengine/kvs_rbtree.c ./src/kvengine/kvs_hash.c ./src/kvengine/kvs_skiptable.c ./src/kvs_wal.c ./src/tools/kvs_mem_tracker.c
CLI_SRCS = src/client/kvs_client.c src/RESP2/kvs_resp.c src/kvs_mempool.c
INC = -I NtyCo/core -I./src -I./src/RESP2
LIBS = -L NtyCo -lntyco -luring -lpthread -ldl -lz

.PHONY: all ntyco clean

all: ntyco $(TARGET_MASTER) $(TARGET_SLAVE) $(TARGET_CLIENT)

ntyco:
	$(MAKE) -C NtyCo

$(TARGET_MASTER): $(SRCS)
	$(CC) $(CFLAGS_MASTER) $(INC) $(SRCS) -o $(TARGET_MASTER) $(LIBS)

$(TARGET_SLAVE): $(SRCS)
	$(CC) $(CFLAGS_SLAVE) $(INC) $(SRCS) -o $(TARGET_SLAVE) $(LIBS)

$(TARGET_CLIENT):  $(CLI_SRCS)
	$(CC) $(INC) $(CLI_SRCS) -o $(TARGET_CLIENT) $(LIBS)

clean: 
	rm -rf $(TARGET_MASTER) $(TARGET_SLAVE) $(TARGET_CLIENT)
	$(MAKE) -C NtyCo clean