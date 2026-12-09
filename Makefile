.DEFAULT_GOAL := all
CC = gcc
CXX = g++
CXXFLAGS += -std=c++17 -O3 -g -pthread
CLANG ?= clang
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

SRCS =   ./src/persist/kvs_bgsave.c ./src/persist/kvs_persist.c ./src/persist/kvs_rdb.c ./src/config.c ./src/RESP2/kvs_resp.c ./src/kvs_mempool.c ./src/kvstore.c ./src/network/kvs_ntyco.c ./src/kvengine/kvs_array.c ./src/kvengine/kvs_rbtree.c ./src/kvengine/kvs_hash.c ./src/kvengine/kvs_skiptable.c ./src/persist/kvs_aof.c
CLI_SRCS = src/client/kvs_client.c src/RESP2/kvs_resp.c src/kvs_mempool.c
INC = -I NtyCo/core -I./src -I./src/RESP2
CFLAGS += $(MEM_CFLAGS) -g -O3 -march=native -flto -DNDEBUG
SERVER_LIBS = -L NtyCo -lntyco -luring -lpthread -ldl -lz $(MEM_LIBS)
CLIENT_LIBS = $(MEM_LIBS)
SRCS += src/replication/fullsync.c src/replication/rdma_write.c src/replication/incremental.c src/replication/stream.c
SERVER_LIBS += -libverbs

.PHONY: all ntyco clean

all: $(TARGET_SERVER) $(TARGET_CLIENT) kvs_forwarder src/replication/capture.bpf.o

# eBPF 转发进程与服务端分别运行，编译不会加载或挂载探针。
BPF_ARCH := $(shell uname -m | sed 's/x86_64/x86/;s/aarch64/arm64/')
BPF_INC := -I/usr/include/$(shell $(CC) -dumpmachine)

src/replication/capture.bpf.o: src/replication/capture.bpf.c src/replication/probe.h
	$(CLANG) -target bpf -D__TARGET_ARCH_$(BPF_ARCH) -O2 -g $(BPF_INC) -c $< -o $@

kvs_forwarder: src/replication/fullsync.h src/config.c src/config.h src/replication/forwarder.c src/replication/stream.c src/replication/stream.h src/replication/probe.h
	$(CC) -O2 -g -Wall -Wextra src/replication/forwarder.c src/replication/stream.c src/config.c -o $@ -lbpf -lelf -lz

ntyco:
	$(MAKE) -C NtyCo -j1

SERVER_OBJS = $(SRCS:.c=.o) src/kvengine/kvs_hnsw.o src/kvengine/kvs_vector_protocol.o

%.o: %.c
	$(CC) $(CFLAGS) $(INC) -MMD -MP -c $< -o $@

%.o: %.cpp
	$(CXX) $(CXXFLAGS) $(INC) -MMD -MP -c $< -o $@

-include $(SERVER_OBJS:.o=.d)

$(TARGET_SERVER): ntyco $(SERVER_OBJS) $(wildcard src/replication/*.h) $(wildcard src/persist/*.h) src/config.h
	$(CXX) $(CFLAGS) $(SERVER_OBJS) -o $(TARGET_SERVER) $(SERVER_LIBS)

$(TARGET_CLIENT):  $(CLI_SRCS)
	$(CC) $(CFLAGS) $(INC) $(CLI_SRCS) -o $(TARGET_CLIENT) $(CLIENT_LIBS)

clean: 
	rm -f $(SERVER_OBJS) $(SERVER_OBJS:.o=.d) test/hnsw_test
	rm -rf $(TARGET_SERVER) $(TARGET_CLIENT)
	rm -f kvs_forwarder src/replication/capture.bpf.o
	$(MAKE) -C NtyCo clean

.PHONY: test-vector
test-vector: test/hnsw_test.cpp src/kvengine/kvs_hnsw.o src/kvengine/kvs_vector_protocol.o
	$(CXX) -std=c++17 -O2 -g -pthread -I./src $^ -o test/hnsw_test
	./test/hnsw_test
