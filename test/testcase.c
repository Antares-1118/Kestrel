#include <string.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdio.h>
#include <arpa/inet.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

#define MAX_MASG_LENGTH         1024

#define TIME_SUB_MS(tv1, tv2)  ((tv1.tv_sec - tv2.tv_sec) * 1000 + (tv1.tv_usec - tv2.tv_usec) / 1000)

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

void array_testcase(int connfd){
    testcase(connfd, "SET Student hanjinzhi", "OK\r\n", "SET_Student");
    testcase(connfd, "GET Student", "hanjinzhi\r\n", "GET_Student");
    testcase(connfd, "MOD Student hjz", "OK\r\n", "MOD_Student");
    testcase(connfd, "GET Student", "hjz\r\n", "GET_Student");
    testcase(connfd, "EXIST Student", "EXIST\r\n", "EXIST_Student");
    testcase(connfd, "DEL Student", "OK\r\n", "DEL_Student");
    testcase(connfd, "GET Student", "NO EXIST\r\n", "GET_Student");
    testcase(connfd, "EXIST Student", "NO EXIST\r\n", "EXIST_Student");
    testcase(connfd, "MOD Student hjz", "NO EXIST\r\n", "MOD_Student");    
}

void array_testcase_1w(int connfd){

    int count = 10000;
    int i=0;

    struct timeval tv_begin;
    gettimeofday(&tv_begin, NULL);

    for(i=0;i<count;i++){

        testcase(connfd, "SET Student hanjinzhi", "OK\r\n", "SET_Student");
        testcase(connfd, "GET Student", "hanjinzhi\r\n", "GET_Student");
        testcase(connfd, "MOD Student hjz", "OK\r\n", "MOD_Student");
        testcase(connfd, "GET Student", "hjz\r\n", "GET_Student");
        testcase(connfd, "EXIST Student", "EXIST\r\n", "EXIST_Student");
        testcase(connfd, "DEL Student", "OK\r\n", "DEL_Student");
        testcase(connfd, "GET Student", "NO EXIST\r\n", "GET_Student");
        testcase(connfd, "EXIST Student", "NO EXIST\r\n", "EXIST_Student");
        testcase(connfd, "MOD Student hjz", "NO EXIST\r\n", "MOD_Student");

    }

    struct timeval tv_end;
    gettimeofday(&tv_end, NULL);

    int time_used = TIME_SUB_MS(tv_end, tv_begin);
    printf("time used: %d, qps: %d\n", time_used, 90000*1000/time_used);

}

void rbtree_testcase(int connfd){
    testcase(connfd, "RSET Student hanjinzhi", "OK\r\n", "RSET_Student");
    testcase(connfd, "RGET Student", "hanjinzhi\r\n", "RGET_Student");
    testcase(connfd, "RMOD Student hjz", "OK\r\n", "RMOD_Student");
    testcase(connfd, "RGET Student", "hjz\r\n", "RGET_Student");
    testcase(connfd, "REXIST Student", "EXIST\r\n", "REXIST_Student");
    testcase(connfd, "RDEL Student", "OK\r\n", "RDEL_Student");
    testcase(connfd, "RGET Student", "NO EXIST\r\n", "RGET_Student");
    testcase(connfd, "REXIST Student", "NO EXIST\r\n", "REXIST_Student");
    testcase(connfd, "RMOD Student hjz", "NO EXIST\r\n", "RMOD_Student");    
}

void rbtree_testcase_1w(int connfd){

    int count = 10000;
    int i=0;

    struct timeval tv_begin;
    gettimeofday(&tv_begin, NULL);

    for(i=0;i<count;i++){
        testcase(connfd, "RSET Student hanjinzhi", "OK\r\n", "RSET_Student");
        testcase(connfd, "RGET Student", "hanjinzhi\r\n", "RGET_Student");
        testcase(connfd, "RMOD Student hjz", "OK\r\n", "RMOD_Student");
        testcase(connfd, "RGET Student", "hjz\r\n", "RGET_Student");
        testcase(connfd, "REXIST Student", "EXIST\r\n", "REXIST_Student");
        testcase(connfd, "RDEL Student", "OK\r\n", "RDEL_Student");
        testcase(connfd, "RGET Student", "NO EXIST\r\n", "RGET_Student");
        testcase(connfd, "REXIST Student", "NO EXIST\r\n", "REXIST_Student");
        testcase(connfd, "RMOD Student hjz", "NO EXIST\r\n", "RMOD_Student"); 

    }

    struct timeval tv_end;
    gettimeofday(&tv_end, NULL);

    int time_used = TIME_SUB_MS(tv_end, tv_begin);
    printf("time used: %d, qps: %d\n", time_used, 90000*1000/time_used);

}

void rbtree_testcase_1w_0(int connfd){

    int count = 10000;
    int i=0;

    struct timeval tv_begin;
    gettimeofday(&tv_begin, NULL);

    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"RSET Student%d hanjinzhi%d",i,i);
        testcase(connfd, cmd, "OK\r\n", "RSET_Student");
    }
    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"RGET Student%d",i);
        char result[128] = {0};   
        snprintf(result,128,"hanjinzhi%d\r\n",i);     
        testcase(connfd, cmd, result, "RGET_Student");
    }
    for(i=0;i<count;i++){
        char cmd[128] = {0};
        snprintf(cmd,128,"RMOD Student%d hjz%d",i,i);
        testcase(connfd, cmd, "OK\r\n", "RMOD_Student");
    }

    struct timeval tv_end;
    gettimeofday(&tv_end, NULL);

    int time_used = TIME_SUB_MS(tv_end, tv_begin);
    printf("time used: %d, qps: %d\n", time_used, 90000*1000/time_used);

}

void hash_testcase(int connfd){
    testcase(connfd, "HSET Student hanjinzhi", "OK\r\n", "1.HSET_Student");
    testcase(connfd, "HGET Student", "hanjinzhi\r\n", "2.HGET_Student");
    testcase(connfd, "HMOD Student hjz", "OK\r\n", "3.HMOD_Student");
    testcase(connfd, "HGET Student", "hjz\r\n", "4.HGET_Student");
    testcase(connfd, "HEXIST Student", "EXIST\r\n", "5.HEXIST_Student");
    testcase(connfd, "HDEL Student", "OK\r\n", "6.HDEL_Student");
    testcase(connfd, "HGET Student", "NO EXIST\r\n", "7.HGET_Student");
    testcase(connfd, "HEXIST Student", "NO EXIST\r\n", "8.HEXIST_Student");
    testcase(connfd, "HMOD Student hjz", "NO EXIST\r\n", "9.HMOD_Student");    
}

void skiptable_testcase(int connfd){
    testcase(connfd, "SSET Student hanjinzhi", "OK\r\n", "1.SSET_Student");
    testcase(connfd, "SGET Student", "hanjinzhi\r\n", "2.SGET_Student");
    testcase(connfd, "SMOD Student hjz", "OK\r\n", "3.SMOD_Student");
    testcase(connfd, "SGET Student", "hjz\r\n", "4.SGET_Student");
    testcase(connfd, "SEXIST Student", "EXIST\r\n", "5.SEXIST_Student");
    testcase(connfd, "SDEL Student", "OK\r\n", "6.SDEL_Student");
    testcase(connfd, "SGET Student", "NO EXIST\r\n", "7.SGET_Student");
    testcase(connfd, "SEXIST Student", "NO EXIST\r\n", "8.SEXIST_Student");
    testcase(connfd, "SMOD Student hjz", "NO EXIST\r\n", "9.SMOD_Student");    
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
    if(mode == 0){
        rbtree_testcase_1w(connfd);
    }
    if(mode == 1){
        array_testcase_1w(connfd);
    }
    if(mode == 2){
        rbtree_testcase_1w_0(connfd);
    }if(mode == 3){
        hash_testcase(connfd);
    }if(mode == 4){
        skiptable_testcase_1w(connfd);
    }

    close(connfd);

    return 0;

}



