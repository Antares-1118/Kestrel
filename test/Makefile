CC = gcc
INCS =  -I../src -I../src/RESP2
SRCS = testcase.c ../src/RESP2/kvs_resp.c ../src/tools/mem_tracker.c ../src/mempool.c
TARGET = testcase

all: $(TARGET)

$(TARGET): $(SRCS)
	$(CC) $(INCS) $(SRCS) -o $(TARGET)

clean:
	rm -f $(TARGET)
