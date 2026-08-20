#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include "kvstore.h"
#include "wal.h"
#include <sys/socket.h>
#include <sys/types.h>

char *file_path = NULL;
char *tmplog_path = NULL;
char *log_path = NULL;
State cur_state = STATE_IDLE;


#if ENABLE_ARRAY
extern kvs_array_t global_array;
#endif

#if ENABLE_RBTREE
extern kvs_rbtree_t global_rbtree;
#endif

#if ENABLE_HASH
extern kvs_hash_t global_hash;
#endif

#if ENABLE_SKIPTABLE
extern kvs_skiptable_t global_skiptable;
#endif

extern int mem_track();

const char *command[] = {
    "SET", "GET", "DEL", "MOD", "EXIST", 
    "RSET", "RGET", "RDEL", "RMOD", "REXIST",
    "HSET", "HGET", "HDEL", "HMOD", "HEXIST", 
    "SSET", "SGET", "SDEL", "SMOD", "SEXIST", "SSAVE","SLOAD","SCLOSE","SCREATE",
};

enum {
    KVS_CMD_START = 0,
    // array
    KVS_CMD_SET = KVS_CMD_START,
    KVS_CMD_GET,
    KVS_CMD_DEL,
    KVS_CMD_MOD,
    KVS_CMD_EXIST,
    // rbtree
    KVS_CMD_RSET,
    KVS_CMD_RGET,
    KVS_CMD_RDEL,
    KVS_CMD_RMOD,
    KVS_CMD_REXIST,
    // hash
    KVS_CMD_HSET,
    KVS_CMD_HGET,
    KVS_CMD_HDEL,
    KVS_CMD_HMOD,
    KVS_CMD_HEXIST,
    // skiptable
    KVS_CMD_SSET,
    KVS_CMD_SGET,
    KVS_CMD_SDEL,
    KVS_CMD_SMOD,
    KVS_CMD_SEXIST,
    KVS_CMD_SSAVE,
    KVS_CMD_SLOAD,
    KVS_CMD_SCLOSE,
    KVS_CMD_SCREATE,

    KVS_CMD_COUNT,
};

const char *response[] = {

};

int init_kvengine(void){

    file_path = mem_alloc(1024);

#if ENABLE_ARRAY
    memset(&global_array, 0 ,sizeof(kvs_array_t));
    kvs_array_create(&global_array);
#endif

#if ENABLE_RBTREE
    memset(&global_rbtree, 0 ,sizeof(kvs_rbtree_t));
    kvs_rbtree_create(&global_rbtree);
#endif

#if ENABLE_HASH
    memset(&global_hash, 0 ,sizeof(kvs_hash_t));
    kvs_hash_create(&global_hash);
#endif

#if ENABLE_SKIPTABLE
    memset(&global_skiptable, 0 ,sizeof(kvs_skiptable_t));
    kvs_st_init(&global_skiptable);
#endif

    return 0;
}

void dest_kvengine(void){
#if ENABLE_ARRAY
    kvs_array_destroy(&global_array);
#endif

#if ENABLE_RBTREE
    kvs_rbtree_destroy(&global_rbtree);
#endif

#if ENABLE_HASH
    kvs_hash_destroy(&global_hash);
#endif

#if ENABLE_SKIPTABLE
    kvs_st_destory(&global_skiptable);
#endif
    mem_free(file_path);
}

int kvs_split_cmd(char *msg, char *cmds[]){
    if(msg == NULL || cmds == NULL) return -1;

    int cmd_idx = 0;
    char *cmd = strtok(msg, "\r\n");
    while(cmd!=NULL){
        cmds[cmd_idx++] = cmd;
        cmd = strtok(NULL, "\r\n");
    }

    return cmd_idx;
}

int kvs_split_token(char *cmd, char *tokens[]){
    if(cmd == NULL || tokens == NULL) return -1;

    int idx=0;
    char *token = strtok(cmd, " ");

    while(token!=NULL){
        //printf("idx: %d, token: %s\n",idx,token);
        
        size_t len = strlen(token);
        if(len>0 && token[0]=='\''){
            token++;
            len--;
            if(len>0 && token[len-1]=='\''){
                token[len-1] = '\0';
            }
        }

        if (idx >= KVS_MAX_TROKENS - 1) return -1;
        tokens[idx++] = token;   
        printf("%s\n", token);
        token = strtok(NULL, " ");  
        
    }

    return idx;

}

//SET KEY VALUE
//tokens[0]:SET
//tokens[1]:KEY
//tokens[2]:VALUE

int kvs_filter_protocol(char **tokens, int count, char *response, char* msg){

    if(tokens[0]==NULL || count==0 || response==NULL) return -1;


    int cmd = KVS_CMD_START;
    for(cmd = KVS_CMD_START;cmd<KVS_CMD_COUNT;cmd++){
        if(strcmp(tokens[0], command[cmd]) == 0) {
            break;
        }
    }

    int length = 0;
    int ret = 0;
    char *opnd_1 = tokens[1];
    char *opnd_2 = tokens[2];

    switch(cmd){
#if ENABLE_ARRAY
        case KVS_CMD_SET:
            ret = kvs_array_set(&global_array, opnd_1, opnd_2);

            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "EXIST\r\n");
            }                     
            break;

        case KVS_CMD_GET:{
            char * result = kvs_array_get(&global_array, opnd_1);
            if(result == NULL){
                length = sprintf(response, "NO EXIST\r\n");
            }
            else{
                length = sprintf(response, "%s\r\n", result);
            }
            break;
        }
        case KVS_CMD_DEL:
            ret = kvs_array_del(&global_array, opnd_1);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }     
            break;

        case KVS_CMD_MOD:
            ret = kvs_array_mod(&global_array, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }   
            break;
        
        case KVS_CMD_EXIST:
            ret = kvs_array_exist(&global_array, opnd_1);
            if(ret == 0){
                length = sprintf(response, "EXIST\r\n");
            }
            else if(ret == 1){
                length = sprintf(response, "NO EXIST\r\n");
            }
            break;
#endif

#if ENABLE_RBTREE
//rbtree
        case KVS_CMD_RSET:
            ret = kvs_rbtree_set(&global_rbtree, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "EXIST\r\n");
            }                 
            break;

        case KVS_CMD_RGET:{
            char * result = kvs_rbtree_get(&global_rbtree, opnd_1);
            if(result == NULL){
                length = sprintf(response, "NO EXIST\r\n");
            }
            else{
                length = sprintf(response, "%s\r\n", result);
            }
            break;
        }
        case KVS_CMD_RDEL:
            ret = kvs_rbtree_del(&global_rbtree, opnd_1);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }     
            break;

        case KVS_CMD_RMOD:
            ret = kvs_rbtree_mod(&global_rbtree, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }   
            break;
        
        case KVS_CMD_REXIST:

            ret = kvs_rbtree_exist(&global_rbtree, opnd_1);
            if(ret == 0){
                length = sprintf(response, "EXIST\r\n");
            }
            else if(ret == 1){
                length = sprintf(response, "NO EXIST\r\n");
            }
            break;
#endif

#if ENABLE_HASH
//rbtree
        case KVS_CMD_HSET:
            ret = kvs_hash_set(&global_hash, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "EXIST\r\n");
            }                 
            break;

        case KVS_CMD_HGET:{
            char * result = kvs_hash_get(&global_hash, opnd_1);
            if(result == NULL){
                length = sprintf(response, "NO EXIST\r\n");
            }
            else{
                length = sprintf(response, "%s\r\n", result);
            }
            break;
        }
        case KVS_CMD_HDEL:
            ret = kvs_hash_delete(&global_hash, opnd_1);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }     
            break;

        case KVS_CMD_HMOD:
            ret = kvs_hash_mod(&global_hash, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }   
            break;
        
        case KVS_CMD_HEXIST:

            ret = kvs_hash_exist(&global_hash, opnd_1);
            if(ret == 0){
                length = sprintf(response, "EXIST\r\n");
            }
            else if(ret == 1){
                length = sprintf(response, "NO EXIST\r\n");
            }
            break;
#endif

#if ENABLE_SKIPTABLE
//rbtree
        case KVS_CMD_SCREATE:
            if(cur_state == STATE_WORK) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            int ret = kvs_st_create(&global_skiptable, opnd_1);
            if(ret == 0){
                mem_free(file_path);
                file_path = mem_alloc(strlen(opnd_1)+1);
                strcpy(file_path, opnd_1);
                if(file_path==NULL){
                    length=sprintf(response, "Error\r\n");
                    break;
                }
                mem_free(tmplog_path);
                mem_free(log_path);
                tmplog_path = file2tmplog(file_path);
                log_path = file2log(file_path);
                FILE *fp = fopen(tmplog_path, "w");
                if(fp){
                    fclose(fp);
                }
                length = sprintf(response, "CREATED\r\n");
                cur_state = STATE_WORK;
            }else{
                length = sprintf(response, "Error\r\n");
                mem_free(file_path);
            }
            break;

        case KVS_CMD_SLOAD:
            if(cur_state == STATE_WORK) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            ret = kvs_st_load(&global_skiptable, opnd_1);

            char sync_response[1024] = {0};
            int sync_ret = kvs_psync(slave_fd, log_path, sync_response,
                                     sizeof(sync_response));
		    if(sync_ret==0) break;
		    sync_ret = kvs_psync(slave_fd, tmplog_path, sync_response,
                                 sizeof(sync_response));
		    if(sync_ret==0) break;

            if(ret == 0){
                mem_free(file_path);
                file_path = mem_alloc(strlen(opnd_1)+1);
                strcpy(file_path, opnd_1);
                if(file_path==NULL){
                    length=sprintf(response, "Error\r\n");
                    break;
                }
                mem_free(tmplog_path);
                mem_free(log_path);
                tmplog_path = file2tmplog(file_path);
                log_path = file2log(file_path);
                FILE *fp = fopen(tmplog_path, "w");
                if(fp){
                    fclose(fp);
                }
                length = sprintf(response, "LOADED\r\n");
                cur_state = STATE_WORK;
            }
            else if(ret != 0){
                length = sprintf(response, "ERROR\r\n");
            }
            break;

        case KVS_CMD_SCLOSE:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            ret = mem_track();
            ret = kvs_st_destory(&global_skiptable);
            mem_free(file_path);
            file_path = NULL;
            mem_free(log_path);
            mem_free(tmplog_path);
            log_path = NULL;
            tmplog_path = NULL;
            FILE *fp = fopen(tmplog_path, "w");
            if(fp){
                fclose(fp);
            }
            if(ret == 0){
                length = sprintf(response, "CLOSED\r\n");
                cur_state = STATE_IDLE;
            }
            break;

        case KVS_CMD_SSET:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            ret = kvs_st_set(&global_skiptable, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = strlen(msg);
                char buf[length + 2];
                sprintf(buf, "%s\n", msg);
                ret = wal_write(tmplog_path, buf);
                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "EXIST\r\n");
            }                 
            break;

        case KVS_CMD_SGET:{
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            char * result = kvs_st_get(&global_skiptable, opnd_1);
            if(result == NULL){
                length = sprintf(response, "NO EXIST\r\n");
            }
            else{
                length = sprintf(response, "%s\r\n", result);
            }
            break;
        }
        case KVS_CMD_SDEL:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            ret = kvs_st_delete(&global_skiptable, opnd_1);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){

                length = strlen(msg);
                char buf[length + 2];
                sprintf(buf, "%s\n", msg);
                ret = wal_write(tmplog_path, buf);

                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }
            break;

        case KVS_CMD_SMOD:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            ret = kvs_st_mod(&global_skiptable, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "ERROR\r\n");
            }
            else if(ret == 0){
                length = strlen(msg);
                char buf[length + 2];
                sprintf(buf, "%s\n", msg);
                ret = wal_write(tmplog_path, buf);

                length = sprintf(response, "OK\r\n");
            }
            else{
                length = sprintf(response, "NO EXIST\r\n");
            }   
            break;
        
        case KVS_CMD_SEXIST:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            ret = kvs_st_exist(&global_skiptable, opnd_1);
            if(ret == 0){
                length = sprintf(response, "EXIST\r\n");
            }
            else if(ret == 1){
                length = sprintf(response, "NO EXIST\r\n");
            }
            break;

        case KVS_CMD_SSAVE:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "ERROR\r\n");
                break;
            }
            ret = kvs_st_save(&global_skiptable, file_path);
            if(ret == 0){
                length = sprintf(response, "SAVED\r\n");
                ret = wal_copy(log_path, tmplog_path);
            }
            else if(ret != 0){
                length = sprintf(response, "ERROR\r\n");
            }
            break;


#endif

        default:
            length = sprintf(response, "ERROR\r\n");
            break;
        }

    return length;

}


/*
int kvs_protocol(char *msg, int length, char *response){
    if(msg==NULL || length<=0 || response==NULL)return -1;

    char *_msg = mem_alloc(length + 1);
    if (_msg == NULL)
        return -1;
    memcpy(_msg, msg, length);
    _msg[length] = '\0';

    msg[length] = '\0';
    //printf("recv %d: %s\n", length, cmd);

    char *tokens[KVS_MAX_TROKENS] = {0};

    int count = kvs_split_token(msg, tokens);
    if(count == -1) return -1;

    //memcpy(response, msg, length);

    int ret =  kvs_filter_protocol(tokens, count, response, _msg);
    mem_free(_msg);
    _msg = NULL;

    return ret;
}
*/
static size_t kvs_response_capacity(char **tokens, int count, int msg_length)
{
    size_t capacity = (size_t)msg_length + 3;
    char *result = NULL;

    if (capacity < 32)
        capacity = 32;
    if (count < 2)
        return capacity;

#if ENABLE_ARRAY
    if (strcmp(tokens[0], "GET") == 0)
        result = kvs_array_get(&global_array, tokens[1]);
#endif
#if ENABLE_RBTREE
    if (strcmp(tokens[0], "RGET") == 0)
        result = kvs_rbtree_get(&global_rbtree, tokens[1]);
#endif
#if ENABLE_HASH
    if (strcmp(tokens[0], "HGET") == 0)
        result = kvs_hash_get(&global_hash, tokens[1]);
#endif
#if ENABLE_SKIPTABLE
    if (strcmp(tokens[0], "SGET") == 0)
        result = kvs_st_get(&global_skiptable, tokens[1]);
#endif

    if (result != NULL && strlen(result) + 3 > capacity)
        capacity = strlen(result) + 3;
    return capacity;
}

int kvs_protocol(char *msg, int length, char **response)
{
    if (msg == NULL || length <= 0 || response == NULL)
        return -1;

    char *original_msg = mem_alloc((size_t)length + 1);
    if (original_msg == NULL)
        return -1;
    memcpy(original_msg, msg, (size_t)length);
    original_msg[length] = '\0';
    msg[length] = '\0';

    char *tokens[KVS_MAX_TROKENS] = {0};
    int count = kvs_split_token(msg, tokens);
    if (count <= 0) {
        mem_free(original_msg);
        return -1;
    }

    size_t capacity = kvs_response_capacity(tokens, count, length);
    *response = mem_alloc(capacity);
    if (*response == NULL) {
        mem_free(original_msg);
        return -1;
    }
    memset(*response, 0, capacity);

    int ret = kvs_filter_protocol(tokens, count, *response, original_msg);
    mem_free(original_msg);
    return ret;
}

int kvs_psync(int fd, char* path, char* response, size_t response_size){
    if(fd<0 || path==NULL || response==NULL) return -1;

    size_t offset = 0;
    FILE *fp = fopen(path, "r");
    char buf[128];
    while(fgets(buf, sizeof(buf), fp)!=NULL){
        size_t len = strlen(buf);
        if(offset + len >= response_size)
                break;
        memcpy(response + offset, buf, len);
        offset += len;
    }
    response[offset] = '\0';
    fclose(fp);
    int ret = send(fd, response, offset, 0);
    //printf("send len:%ld\n", offset);
    return ret;
}


//port, kvs_protocol
int main(int argc, char *argv[]){

    if(argc != 3) return -1;

    mem_init();

    int port_1 = atoi(argv[1]);
    int port_2 = atoi(argv[2]);

    init_kvengine();

#if (NETWORK_SELECT == NETWORK_REACTOR)
    reactor_start(port, kvs_protocol);

#elif (NETWORK_SELECT == NETWORK_PROACTOR)
    proactor_start(port, kvs_protocol);

#elif (NETWORK_SELECT == NETWORK_NTYCO)
    ntyco_start(port_1, port_2, kvs_protocol);

#endif

    mem_destroy();

    dest_kvengine();

}
