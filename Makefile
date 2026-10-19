CC = gcc
CLANG ?= clang
TARGET_SERVER = kvstore
TARGET_CLIENT = kvs_client
TARGET_FORWARDER = repl_forwarder
BPF_OBJ = src/ebpf/repl_bpf.o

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

SRCS =   ./src/kvs_sync.c ./src/persist/kvs_pers.c ./src/config.c ./src/RESP2/kvs_resp.c ./src/kvs_mempool.c ./src/kvstore.c ./src/network/kvs_ntyco.c ./src/replication/kvs_replication.c ./src/kvengine/kvs_array.c ./src/kvengine/kvs_rbtree.c ./src/kvengine/kvs_hash.c ./src/kvengine/kvs_skiptable.c ./src/kvs_wal.c
CLI_SRCS = src/client/kvs_client.c src/RESP2/kvs_resp.c src/kvs_mempool.c
INC = -I NtyCo/core -I./src -I./src/RESP2
CFLAGS += $(MEM_CFLAGS) -g -O3 -march=native -flto -DNDEBUG
SERVER_LIBS = -L NtyCo -lntyco -luring -lrdmacm -libverbs -lpthread -ldl -lz $(MEM_LIBS)
CLIENT_LIBS = $(MEM_LIBS)
FORWARDER_LIBS = -lbpf -lelf

.PHONY: all ntyco clean

all: $(TARGET_SERVER) $(TARGET_CLIENT) $(TARGET_FORWARDER)

ntyco:
	$(MAKE) -C NtyCo

$(BPF_OBJ): src/ebpf/repl_bpf.c src/ebpf/repl_common.h
	$(CLANG) -O2 -g -target bpf -D__TARGET_ARCH_x86 \
		-I/usr/include/x86_64-linux-gnu -c $< -o $@

$(TARGET_SERVER): ntyco $(SRCS)
	$(CC) $(CFLAGS) $(INC) $(SRCS) -o $(TARGET_SERVER) $(SERVER_LIBS)

$(TARGET_CLIENT):  $(CLI_SRCS)
	$(CC) $(CFLAGS) $(INC) $(CLI_SRCS) -o $(TARGET_CLIENT) $(CLIENT_LIBS)

$(TARGET_FORWARDER): src/ebpf/repl_forwarder.c src/ebpf/repl_ipc.h $(BPF_OBJ)
	$(CC) $(CFLAGS) -I./src/ebpf src/ebpf/repl_forwarder.c \
		-o $(TARGET_FORWARDER) $(FORWARDER_LIBS)

clean: 
	rm -rf $(TARGET_SERVER) $(TARGET_CLIENT) $(TARGET_FORWARDER) $(BPF_OBJ)
	$(MAKE) -C NtyCo clean
