#define INSERT_100K_NO_MAIN
#include "insert_100k.c"

#define TOTAL_INSERT_COUNT UINT64_C(1000000)

static int valid_save_interval(uint64_t interval)
{
    return interval == UINT64_C(1000000) ||
           interval == UINT64_C(100000) ||
           interval == UINT64_C(10000) ||
           interval == UINT64_C(1000);
}

int main(int argc, char *argv[])
{
    recv_buffer_t recv_buffer = {0};
    struct timeval tv_begin;
    struct timeval tv_end;
    uint64_t port;
    uint64_t save_interval;
    uint64_t save_count = 0;
    long time_used;
    int connfd;
    int ret = -1;

    if (argc != 4) {
        fprintf(stderr, "usage: %s <master-ip> <master-port> "
                        "<save-interval>\n", argv[0]);
        fprintf(stderr, "save-interval: 1000000, 100000, 10000 or 1000\n");
        return -1;
    }

    if (parse_uint64(argv[2], &port) != 0 || port == 0 || port > 65535) {
        fprintf(stderr, "invalid master port: %s\n", argv[2]);
        return -1;
    }
    if (parse_uint64(argv[3], &save_interval) != 0 ||
        !valid_save_interval(save_interval)) {
        fprintf(stderr, "invalid save interval: %s\n", argv[3]);
        return -1;
    }

    if (mem_init() != 0)
        return -1;

    connfd = connect_tcp_server(argv[1], (unsigned short)port);
    if (connfd < 0)
        goto out_mem;

    gettimeofday(&tv_begin, NULL);
    for (uint64_t value = 1; value <= TOTAL_INSERT_COUNT; value++) {
        char command[64];

        snprintf(command, sizeof(command), "SET %06" PRIu64
                 " user%06" PRIu64, value, value);
        if (resp_insert(connfd, &recv_buffer, command) != 0) {
            fprintf(stderr, "insert stopped at value %" PRIu64 "\n", value);
            goto out_socket;
        }

        if (value % save_interval == 0) {
            if (resp_insert(connfd, &recv_buffer, "SAVE") != 0) {
                fprintf(stderr, "SAVE failed after %" PRIu64 " inserts\n",
                        value);
                goto out_socket;
            }
            save_count++;
            printf("inserted %" PRIu64 "/%" PRIu64
                   ", SAVE %" PRIu64 " finished\n",
                   value, TOTAL_INSERT_COUNT, save_count);
            fflush(stdout);
        }
    }
    gettimeofday(&tv_end, NULL);

    time_used = TIME_SUB_MS(tv_end, tv_begin);
    if (time_used <= 0)
        time_used = 1;

    printf("total=%" PRIu64 ", save interval=%" PRIu64
           ", save count=%" PRIu64 ", time used=%ld ms, qps=%" PRIu64 "\n",
           TOTAL_INSERT_COUNT, save_interval, save_count, time_used,
           TOTAL_INSERT_COUNT * UINT64_C(1000) / (uint64_t)time_used);
    ret = 0;

out_socket:
    close(connfd);
out_mem:
    mem_destroy();
    return ret;
}
