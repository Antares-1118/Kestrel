#include <string.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdio.h>
#include <arpa/inet.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>
#include <errno.h>
#include "../src/kvstore.h"
#include "../src/RESP2/kvs_resp.h"

#define MAX_MASG_LENGTH         1024

#define TIME_SUB_MS(tv1, tv2)  ((tv1.tv_sec - tv2.tv_sec) * 1000 + (tv1.tv_usec - tv2.tv_usec) / 1000)

typedef struct {
    unsigned long vm_size_kb;
    unsigned long vm_rss_kb;
} mem_usage_t;

extern int mem_usage_read(mem_usage_t *usage);
extern int mem_init(void);
extern int mem_destroy(void);

int send_msg(int connfd, char *msg, int length){

    int res = send(connfd, msg, length, 0);
    if(res<0){
        perror("send<0\n");
        exit(1);
    }
    return res;

}

int recv_msg(int connfd, char *msg, int length){

    int res = recv(connfd, msg, length, 0);
    if(res<0){
        perror("send<0\n");
        exit(1);
    }   
    return res;
}

void testcase(int connfd, char *msg, char *pattern, char *casename){

    if(msg==NULL||pattern==NULL||casename==NULL) return;

    send_msg(connfd, msg, strlen(msg));

    char result[MAX_MASG_LENGTH] = {0};

    recv_msg(connfd, result, MAX_MASG_LENGTH);

    if(strcmp(result, pattern) == 0){
        //printf("==> PASS -> %s\n", casename);
    }else{
        printf("==> FAILED -> %s, '%s' != '%s'\n", casename, result, pattern);
        exit(1);
    }

}

int connect_tcp_server(const char *ip, unsigned short port){

    int connfd = socket(AF_INET, SOCK_STREAM, 0);

    struct sockaddr_in serv_addr;
    memset(&serv_addr, 0 ,sizeof(struct sockaddr_in));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_addr.s_addr = inet_addr(ip);
    serv_addr.sin_port = htons(port);

    if(0 != connect(connfd, (struct sockaddr*)&serv_addr, sizeof(struct sockaddr_in))){
        perror("Connect failed\n");
        return -1;
    }


    return connfd;
}


void skiptable_testcase_1w(int connfd){

    int count = 15000;
    int i=0;
    
    struct timeval tv_begin;
    gettimeofday(&tv_begin, NULL);
    testcase(connfd, "SCREATE /home/hjz/linux_hyper/9.1/teacher3.csv", "CREATED\r\n", "SCREATE");

    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"SSET Student%d hanjinzhi%d",i,i);
        testcase(connfd, cmd, "OK\r\n", "SSET_Student");
    }
    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"SGET Student%d",i);
        char result[128] = {0};   
        snprintf(result,128,"hanjinzhi%d\r\n",i);     
        testcase(connfd, cmd, result, "SGET_Student");
    }
    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"SMOD Student%d hjz%d",i,i);
        testcase(connfd, cmd, "OK\r\n", "SMOD_Student");
    }

    testcase(connfd, "SSAVE", "SAVED\r\n", "SSAVE");
    testcase(connfd, "SCLOSE", "CLOSED\r\n", "CLOSE");
    testcase(connfd, "SLOAD /home/hjz/linux_hyper/9.1/teacher3.csv", "LOADED\r\n", "SLOAD");
    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"SSET teacher%d hanjinzhi%d",i,i);
        testcase(connfd, cmd, "OK\r\n", "RSET_taecher");
    }
    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"SGET teacher%d",i);
        char result[128] = {0};   
        snprintf(result,128,"hanjinzhi%d\r\n",i);     
        testcase(connfd, cmd, result, "SGET_taecher");
    }
    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"SMOD teacher%d hjz%d",i,i);
        testcase(connfd, cmd, "OK\r\n", "SMOD_taecher");
    }

    testcase(connfd, "SSAVE", "SAVED\r\n", "SSAVE");
    testcase(connfd, "SCLOSE", "CLOSED\r\n", "CLOSE");
    struct timeval tv_end;
    gettimeofday(&tv_end, NULL);
    int time_used = TIME_SUB_MS(tv_end, tv_begin);

    printf("time used: %d, qps: %d\n", time_used, 90000*1000/time_used);

}

static int resp_testcase(int connfd, const char *command,
                         const char *expected)
{
    resp_request_t request = {0};
    char *encoded = NULL;
    size_t encoded_len = 0;
    char response[MAX_MASG_LENGTH] = {0};
    int ret;

    if (resp_encode_request(command, &request) != 0 ||
        resp_encode_stream(&request, &encoded, &encoded_len) != 0) {
        resp_request_free(&request);
        return -1;
    }

    ret = send_msg(connfd, encoded, (int)encoded_len);
    mem_free(encoded);
    resp_request_free(&request);
    if (ret != (int)encoded_len)
        return -1;

    ret = recv_msg(connfd, response, sizeof(response) - 1);
    if (ret <= 0)
        return -1;
    response[ret] = '\0';

    if (strcmp(response, expected) != 0) {
        printf("==> FAILED -> %s, '%s' != '%s'\n",
               command, response, expected);
        return -1;
    }

    return 0;
}

void resp_qps_testcase(int connfd, int count)
{
    struct timeval tv_begin;
    struct timeval tv_end;
    mem_usage_t mem_begin;
    mem_usage_t mem_end;
    int completed = 0;
    char file_path[256];
    char command[512];

    if (connfd < 0 || count <= 0)
        return;

    snprintf(file_path, sizeof(file_path),
             "/tmp/kvs_qps_%ld.csv", (long)getpid());

    mem_usage_read(&mem_begin);
    gettimeofday(&tv_begin, NULL);

    snprintf(command, sizeof(command), "CREATE \"%s\"", file_path);
    if (resp_testcase(connfd, command, "+CREATED\r\n") != 0)
        goto done;

    for (int i = 0; i < count; i++) {
        char command[128];
        char expected[128];
        char value[64];

        snprintf(command, sizeof(command),
                 "SET qps_key_%d value_%d", i, i);
        if (resp_testcase(connfd, command, "+OK\r\n") != 0)
            goto done;

        snprintf(command, sizeof(command), "GET qps_key_%d", i);
        snprintf(value, sizeof(value), "value_%d", i);
        snprintf(expected, sizeof(expected), "$%zu\r\n%s\r\n",
                 strlen(value), value);
        if (resp_testcase(connfd, command, expected) != 0)
            goto done;

        snprintf(command, sizeof(command),
                 "MOD qps_key_%d modified_%d", i, i);
        if (resp_testcase(connfd, command, "+OK\r\n") != 0)
            goto done;

        snprintf(command, sizeof(command), "GET qps_key_%d", i);
        snprintf(value, sizeof(value), "modified_%d", i);
        snprintf(expected, sizeof(expected), "$%zu\r\n%s\r\n",
                 strlen(value), value);
        if (resp_testcase(connfd, command, expected) != 0)
            goto done;

        completed += 4;
    }

    if (resp_testcase(connfd, "SAVE", "+SAVED\r\n") != 0)
        goto done;
    resp_testcase(connfd, "CLOSE", "+CLOSED\r\n");

done:
    unlink(file_path);

    gettimeofday(&tv_end, NULL);
    mem_usage_read(&mem_end);

    long time_used = (long)TIME_SUB_MS(tv_end, tv_begin);
    if (time_used <= 0)
        time_used = 1;

    printf("RESP qps test: count=%d, time used=%ld ms, qps=%ld\n",
           completed, time_used,
           (long)completed * 1000L / time_used);
    printf("memory: VmSize %lu -> %lu KB (%+ld KB), "
           "VmRSS %lu -> %lu KB (%+ld KB)\n",
           mem_begin.vm_size_kb, mem_end.vm_size_kb,
           (long)mem_end.vm_size_kb - (long)mem_begin.vm_size_kb,
           mem_begin.vm_rss_kb, mem_end.vm_rss_kb,
           (long)mem_end.vm_rss_kb - (long)mem_begin.vm_rss_kb);
}
//testcase 192.168.175.130: 2000
int main(int argc, char* argv[]){

    if(argc != 4){
        printf("arg error\n");
        return -1;
    }

    char *ip = argv[1];
    int port = atoi(argv[2]);//输入的char变成int
    int mode = atoi(argv[3]);

    int connfd = connect_tcp_server(ip, port);
    printf("connfd = %d, mode = %d\n", connfd, mode);
    if(connfd < 0) return -1;

    if(mode == 0){
        if(mem_init() != 0){
            close(connfd);
            return -1;
        }
        resp_qps_testcase(connfd, 250000);
        mem_destroy();
    }

    close(connfd);

    return 0;

}
