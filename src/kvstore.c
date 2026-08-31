#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include <errno.h>
#include <limits.h>
#include "kvstore.h"
#include "RESP2/kvs_resp.h"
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
    "ASET", "AGET", "ADEL", "AMOD", "AEXIST", 
    "RSET", "RGET", "RDEL", "RMOD", "REXIST",
    "HSET", "HGET", "HDEL", "HMOD", "HEXIST", 
    "SET", "GET", "DEL", "MOD", "EXIST", "SAVE","LOAD","CLOSE","CREATE",
};

enum {
    KVS_CMD_START = 0,
    // array
    KVS_CMD_ASET = KVS_CMD_START,
    KVS_CMD_AGET,
    KVS_CMD_ADEL,
    KVS_CMD_AMOD,
    KVS_CMD_AEXIST,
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
    KVS_CMD_SET,
    KVS_CMD_GET,
    KVS_CMD_DEL,
    KVS_CMD_MOD,
    KVS_CMD_EXIST,
    KVS_CMD_SAVE,
    KVS_CMD_LOAD,
    KVS_CMD_CLOSE,
    KVS_CMD_CREATE,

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
        //printf("%s\n", token);
        token = strtok(NULL, " ");  
        
    }

    return idx;

}

//SET KEY VALUE
//tokens[0]:SET
//tokens[1]:KEY
//tokens[2]:VALUE

int kvs_filter_protocol(char **tokens, int count, char *response, resp_request_t* request){

    if(tokens[0]==NULL || count==0 || response==NULL) return -1;

    int cmd = KVS_CMD_START;

    for(cmd = KVS_CMD_START;cmd<KVS_CMD_COUNT;cmd++){
        if(strcmp(request->argv[0], command[cmd]) == 0) {
            break;
        }
    }

    int length = 0;
    int ret = 0;
    char *opnd_1;
    char *opnd_2;
    //printf("%s",request->argv[0]);
    if(request->argc>1){
        opnd_1 = request->argv[1];
        //printf("%s",request->argv[1]);
    }
    if(request->argc>2){
        opnd_2 = request->argv[2];
        //printf("%s",request->argv[2]);
    }

    switch(cmd){
#if ENABLE_ARRAY
        case KVS_CMD_ASET:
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

        case KVS_CMD_AGET:{
            char * result = kvs_array_get(&global_array, opnd_1);
            if(result == NULL){
                length = sprintf(response, "NO EXIST\r\n");
            }
            else{
                length = sprintf(response, "%s\r\n", result);
            }
            break;
        }
        case KVS_CMD_ADEL:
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

        case KVS_CMD_AMOD:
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
        
        case KVS_CMD_AEXIST:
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
        case KVS_CMD_CREATE:
            if(cur_state == STATE_WORK) {
                length = sprintf(response, "-ERR Working on file now!\r\n");
                break;
            }
            int ret = kvs_st_create(&global_skiptable, opnd_1);
            if(ret == 0){
                mem_free(file_path);
                file_path = mem_alloc(strlen(opnd_1)+1);
                strcpy(file_path, opnd_1);
                if(file_path==NULL){
                    length=sprintf(response, "-ERR File_path error!\r\n");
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
                length = sprintf(response, "+CREATED\r\n");
                cur_state = STATE_WORK;
            }else{
                length = sprintf(response, "-ERR Create failed!\r\n");
                mem_free(file_path);
            }
            break;

        case KVS_CMD_LOAD:
            if(cur_state == STATE_WORK) {
                length = sprintf(response, "-ERR Working on file now!\r\n");
                break;
            }
            ret = kvs_st_load(&global_skiptable, opnd_1);

            char sync_response[1024] = {0};
            int sync_ret = kvs_psync(slave_fd, log_path, sync_response,
                                     sizeof(sync_response));
		    if(sync_ret==0) return -1;
		    sync_ret = kvs_psync(slave_fd, tmplog_path, sync_response,
                                 sizeof(sync_response));
		    if(sync_ret==0) return -1;

            if(ret == 0){
                mem_free(file_path);
                file_path = mem_alloc(strlen(opnd_1)+1);
                strcpy(file_path, opnd_1);
                if(file_path==NULL){
                    length=sprintf(response, "-ERR File_path error\r\n");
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
                length = sprintf(response, "+LOADED\r\n");
                cur_state = STATE_WORK;
            }
            else if(ret != 0){
                length = sprintf(response, "-ERR Load failed!\r\n");
            }
            break;

        case KVS_CMD_CLOSE:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "-ERR No file opened!\r\n");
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
                length = sprintf(response, "+CLOSED\r\n");
                cur_state = STATE_IDLE;
            }
            break;

        case KVS_CMD_SET:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "-ERR No file opened!\r\n");
                break;
            }
            ret = kvs_st_set(&global_skiptable, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "-ERR Set failed\r\n");
            }
            else if(ret == 0){
                char *encoded = NULL;
                size_t encoded_len = 0;
                ret = resp_encode_stream(request, &encoded, &encoded_len);
                ret = wal_write(tmplog_path, encoded, encoded_len);
                length = sprintf(response, "+OK\r\n");
            }
            else{
                length = sprintf(response, "+EXIST\r\n");
            }                 
            break;

        case KVS_CMD_GET:{
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "-ERR No file opened!\r\n");
                break;
            }
            char *result = kvs_st_get(&global_skiptable, opnd_1);
            if(result == NULL){
                length = sprintf(response, "+NO EXIST\r\n");
            }
            else{
                length = sprintf(response, "$%ld\r\n%s\r\n", strlen(result), result);
            }
            break;
        }
        case KVS_CMD_DEL:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "-ERR No file opened\r\n");
                break;
            }
            ret = kvs_st_delete(&global_skiptable, opnd_1);
            if(ret < 0){
                length = sprintf(response, "-ERR Delete failed\r\n");
            }
            else if(ret == 0){
                char *encoded = NULL;
                size_t encoded_len = 0;
                ret = resp_encode_stream(request, &encoded, &encoded_len);
                ret = wal_write(tmplog_path, encoded, encoded_len);
                length = sprintf(response, "+OK\r\n");
            }
            else{
                length = sprintf(response, "+NO EXIST\r\n");
            }
            break;

        case KVS_CMD_MOD:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "-ERR No file opened\r\n");
                break;
            }
            ret = kvs_st_mod(&global_skiptable, opnd_1, opnd_2);
            if(ret < 0){
                length = sprintf(response, "-ERR Mod failed\r\n");
            }
            else if(ret == 0){
                char *encoded = NULL;
                size_t encoded_len = 0;
                ret = resp_encode_stream(request, &encoded, &encoded_len);
                ret = wal_write(tmplog_path, encoded, encoded_len);
                length = sprintf(response, "+OK\r\n");
            }
            else{
                length = sprintf(response, "+NO EXIST\r\n");
            }   
            break;
        
        case KVS_CMD_EXIST:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "-ERR No file opened\r\n");
                break;
            }
            ret = kvs_st_exist(&global_skiptable, opnd_1);
            if(ret == 0){
                length = sprintf(response, "+EXIST\r\n");
            }
            else if(ret == 1){
                length = sprintf(response, "+NO EXIST\r\n");
            }
            break;

        case KVS_CMD_SAVE:
            if(cur_state == STATE_IDLE) {
                length = sprintf(response, "-ERR No file opened\r\n");
                break;
            }
            ret = kvs_st_save(&global_skiptable, file_path);
            if(ret == 0){
                length = sprintf(response, "+SAVED\r\n");
                ret = wal_copy(log_path, tmplog_path);
            }
            else if(ret != 0){
                length = sprintf(response, "-ERR Save failed\r\n");
            }
            break;


#endif

        default:
            length = sprintf(response, "-ERR Wrong CMD!\r\n");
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
size_t kvs_response_capacity(char **tokens, int count, int msg_length)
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

/*int kvs_protocol(char *msg, int length, char **response)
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
*/
int execute_request(resp_request_t *request, char **response){

	if(request==NULL||response==NULL) return -1;
    char *tokens[request->argc];
	size_t request_len=0;
	for(size_t i=0;i<request->argc;i++){
		tokens[i] = request->argv[i];
		request_len += request->argv_len[i]+1;
	}
	size_t capacity = kvs_response_capacity(tokens, request->argc, request_len);
	*response = mem_alloc(capacity);
    if (*response == NULL) {
        return -1;
    }
	memset(*response, 0, capacity);
	int ret = kvs_filter_protocol(tokens, request->argc, *response, request);
	return ret;
}

int kvs_psync(int fd, char* path, char* response, size_t response_size){
    if(fd<0 || path==NULL || response==NULL) return -1;

    char *sync_buf = NULL;
    size_t sync_capacity = 0;
    size_t offset = 0;
    FILE *fp = fopen(path, "r");
    if (fp == NULL)
        return -1;

    char *line = NULL;
    size_t line_capacity = 0;
    ssize_t line_len;
    while ((line_len = getline(&line, &line_capacity, fp)) != -1) {
        size_t len = (size_t)line_len;
        if (len + offset> ((size_t)-1)) {
            free(line);
            free(sync_buf);
            fclose(fp);
            return -1;
        }

        size_t required = offset + len;
        if (required > sync_capacity) {
            size_t new_capacity = sync_capacity == 0 ? 1024 : sync_capacity;
            while (new_capacity < required) {
                if (new_capacity > (size_t)-1 / 2) {
                    new_capacity = required;
                    break;
                }
                new_capacity *= 2;
            }

            char *new_buf = realloc(sync_buf, new_capacity);
            if (new_buf == NULL) {
                free(line);
                free(sync_buf);
                fclose(fp);
                return -1;
            }
            sync_buf = new_buf;
            sync_capacity = new_capacity;
        }

        memcpy(sync_buf + offset, line, len);
        offset += len;
    }

    free(line);
    if (ferror(fp) || offset > INT_MAX) {
        free(sync_buf);
        fclose(fp);
        return -1;
    }
    fclose(fp);

    size_t sent = 0;
    while (sent < offset) {
        ssize_t ret = send(fd, sync_buf + sent, offset - sent, 0);
        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0) {
            free(sync_buf);
            return -1;
        }
        sent += (size_t)ret;
    }

    free(sync_buf);
    (void)response_size;
    return (int)sent;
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
    ntyco_start(port_1, port_2, execute_request);

#endif

    mem_destroy();

    dest_kvengine();

}
