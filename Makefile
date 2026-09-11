CC = gcc
TARGET_SERVER = kvstore
TARGET_CLIENT = kvs_client

#内存池控制
MEMORY ?= custom
ifeq ($(MEMORY), custom)
MEM_CFLAGS := -DMEM_BACKEND=MEM_BACKEND_CUSTOM
MEM_LIBS :=
else ifeq ($(MEMORY), system)
MEM_CFLAGS := -DMEM_BACKEND=MEM_BACKEND_SYSTEM
MEM_LIBS :=
else ifeq ($(MEMORY), jemalloc)
MEM_CFLAGS := -DMEM_BACKEND=MEM_BACKEND_JEMALLOC
MEM_LIBS := -ljemalloc
else
$(error Unsupported MEMORY=$(MEMORY))
endif

SRCS =  ./src/kvs_sync.c ./src/persist/kvs_pers.c ./src/config.c ./src/RESP2/kvs_resp.c ./src/kvs_mempool.c ./src/kvstore.c  ./src/network/kvs_ntyco.c ./src/kvengine/kvs_array.c ./src/kvengine/kvs_rbtree.c ./src/kvengine/kvs_hash.c ./src/kvengine/kvs_skiptable.c ./src/kvs_wal.c ./src/tools/kvs_mem_tracker.c
CLI_SRCS = src/client/kvs_client.c src/RESP2/kvs_resp.c src/kvs_mempool.c
INC = -I NtyCo/core -I./src -I./src/RESP2
CFLAGS += $(MEM_CFLAGS) -g -O0
SERVER_LIBS = -L NtyCo -lntyco -luring -lrdmacm -libverbs -lpthread -ldl -lz $(MEM_LIBS)
CLIENT_LIBS = $(MEM_LIBS)

.PHONY: all ntyco clean

all: $(TARGET_SERVER) $(TARGET_CLIENT)

ntyco:
	$(MAKE) -C NtyCo

$(TARGET_SERVER): ntyco $(SRCS)
	$(CC) $(CFLAGS) $(INC) $(SRCS) -o $(TARGET_SERVER) $(SERVER_LIBS)

$(TARGET_CLIENT):  $(CLI_SRCS)
	$(CC) $(CFLAGS) $(INC) $(CLI_SRCS) -o $(TARGET_CLIENT) $(CLIENT_LIBS)

clean: 
	rm -rf $(TARGET_SERVER)  $(TARGET_CLIENT)
	$(MAKE) -C NtyCo clean
