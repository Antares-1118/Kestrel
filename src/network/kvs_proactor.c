#include <errno.h>
#include <stdio.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/time.h>
#include <liburing.h>
#include <linux/io_uring.h>

#define ENTRIES_LENGTH 1024
#define EVENT_ACCEPT  0
#define EVENT_READ  1
#define EVENT_WRITE 2
#define BUFFER_LENGTH 1024

typedef int (*msg_handler)(char *msg, int length, char *kvs_response);
static msg_handler kvs_handler;

extern int kvs_protocol(char *rmsg, int length, char *kvs_response);

struct conn_info{
    int fd;
    int event;
};

int init_tcp_server(int port){

    int sockfd = socket(AF_INET, SOCK_STREAM, 0);

    struct sockaddr_in servaddr;
    memset(&servaddr, 0, sizeof(struct sockaddr_in));

    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = htonl(INADDR_ANY);
    servaddr.sin_port = htons(port);
    
    if(-1 == bind(sockfd, (struct sockaddr*)&servaddr, sizeof(struct sockaddr))){
        perror("bind");
        return -1;
    }

    listen(sockfd, 10);

    return sockfd;

}

int set_event_accpet(struct io_uring *ring, int fd, struct sockaddr *addr, socklen_t *addrlen, int flags){

    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);

    struct conn_info accept_info = {
        .fd = fd,
        .event = EVENT_ACCEPT,
    };

    io_uring_prep_accept(sqe, fd, (struct sockaddr*)addr, addrlen, flags);
    memcpy(&sqe->user_data, &accept_info, sizeof(struct conn_info));

}


int set_event_recv(struct io_uring *ring, int fd, void *buf, size_t len, int flags){

    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);

    struct conn_info accept_info = {
        .fd = fd,
        .event = EVENT_READ,
    };

    io_uring_prep_recv(sqe, fd, buf, len, flags);
    memcpy(&sqe->user_data, &accept_info, sizeof(struct conn_info));

}


int set_event_send(struct io_uring *ring, int fd, void *buf, size_t len, int flags){

    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);

    struct conn_info accept_info = {
        .fd = fd,
        .event = EVENT_WRITE,
    };

    io_uring_prep_send(sqe, fd, buf, len, flags);
    memcpy(&sqe->user_data, &accept_info, sizeof(struct conn_info));

}



int proactor_start(int port, msg_handler handler){

    kvs_handler = handler;

    //unsigned short port = 2000;

    int sockfd = init_tcp_server(port);

    struct io_uring_params params;
    memset(&params, 0, sizeof(struct io_uring_params));

    struct io_uring ring;
    io_uring_queue_init_params(ENTRIES_LENGTH, &ring, &params);

#if 0
    struct sockaddr_in clientaddr;
    socklen_t len = sizeof(clientaddr);
    accept(sockfd, (struct sockaddr*)&clientaddr, &len);
#elif 1

    struct sockaddr_in clientaddr;
    socklen_t len = sizeof(clientaddr);
    set_event_accpet(&ring, sockfd, (struct sockaddr*)&clientaddr, &len, 0);

#endif
    
    char buffer[BUFFER_LENGTH] = {0};
    char response[BUFFER_LENGTH] = {0};

    while(1){

        io_uring_submit(&ring);

        struct io_uring_cqe *cqe;
        io_uring_wait_cqe(&ring, &cqe);

        struct io_uring_cqe *cqes[128];
        int nready = io_uring_peek_batch_cqe(&ring, cqes, 128);

        int i = 0;
        for(i=0;i<nready;i++){


            struct io_uring_cqe *entries = cqes[i];

            struct conn_info res_info;
            memcpy(&res_info, &entries->user_data, sizeof(struct conn_info));

            if(res_info.event == EVENT_ACCEPT){
                
                set_event_accpet(&ring, sockfd, (struct sockaddr*)&clientaddr, &len, 0);
                //printf("set_event_accpet\n");

                int clientfd = entries->res;

                set_event_recv(&ring, clientfd, buffer, BUFFER_LENGTH, 0);


            } else if(res_info.event == EVENT_READ){

                int ret = entries->res; 

                if(ret == 0){
                    close(res_info.fd);
                }else if(ret > 0){

                    //printf("set_event_recv, ret: %d, buffer: %s\n", ret, buffer);

                    ret = kvs_handler(buffer, ret, response);
                    
                    set_event_send(&ring, res_info.fd, response, ret, 0);
                }

                
            } else if(res_info.event == EVENT_WRITE){

                int ret = entries->res; 
                //printf("set_event_send, ret: %d, buffer: %s\n", ret, buffer);

                set_event_recv(&ring, res_info.fd, buffer, BUFFER_LENGTH, 0);

            }

        }

        io_uring_cq_advance(&ring, nready);
    }

}