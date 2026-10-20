#define INSERT_DATA_NO_MAIN
#include "insert_data.c"

#define TIME_SUB_US(tv1, tv2) \
    (((tv1).tv_sec - (tv2).tv_sec) * 1000000L + \
     ((tv1).tv_usec - (tv2).tv_usec))

static int valid_record_count(uint64_t count)
{
    return count == UINT64_C(1000000) ||
           count == UINT64_C(100000) ||
           count == UINT64_C(10000) ||
           count == UINT64_C(1000);
}

int main(int argc, char *argv[])
{
    recv_buffer_t recv_buffer = {0};
    struct timeval tv_begin;
    struct timeval tv_end;
    uint64_t port;
    uint64_t record_count;
    uint64_t save_qps;
    long save_time_us;
    int connfd;
    int ret = -1;

    if (argc != 4) {
        fprintf(stderr, "usage: %s <master-ip> <master-port> "
                        "<record-count>\n", argv[0]);
        fprintf(stderr, "record-count: 1000000, 100000, 10000 or 1000\n");
        return -1;
    }

    if (parse_uint64(argv[2], &port) != 0 || port == 0 || port > 65535) {
        fprintf(stderr, "invalid master port: %s\n", argv[2]);
        return -1;
    }
    if (parse_uint64(argv[3], &record_count) != 0 ||
        !valid_record_count(record_count)) {
        fprintf(stderr, "invalid record count: %s\n", argv[3]);
        return -1;
    }

    if (mem_init() != 0)
        return -1;

    connfd = connect_tcp_server(argv[1], (unsigned short)port);
    if (connfd < 0)
        goto out_mem;

    for (uint64_t value = 1; value <= record_count; value++) {
        char command[64];

        snprintf(command, sizeof(command), "SET %06" PRIu64
                 " user%06" PRIu64, value, value);
        if (resp_insert(connfd, &recv_buffer, command) != 0) {
            fprintf(stderr, "insert stopped at value %" PRIu64 "\n", value);
            goto out_socket;
        }
    }

    gettimeofday(&tv_begin, NULL);
    if (resp_insert(connfd, &recv_buffer, "SAVE") != 0) {
        fprintf(stderr, "SAVE failed after %" PRIu64 " inserts\n",
                record_count);
        goto out_socket;
    }
    gettimeofday(&tv_end, NULL);

    save_time_us = TIME_SUB_US(tv_end, tv_begin);
    if (save_time_us <= 0)
        save_time_us = 1;
    save_qps = record_count * UINT64_C(1000000) /
               (uint64_t)save_time_us;

    printf("records=%" PRIu64 ", save time=%ld us, save_qps=%" PRIu64 "\n",
           record_count, save_time_us, save_qps);

    remove("../kvs_file");
    ret = 0;

out_socket:
    close(connfd);
out_mem:
    mem_destroy();
    return ret;
}
