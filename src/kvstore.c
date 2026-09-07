#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include <errno.h>
#include <limits.h>
#include "kvstore.h"
#include "RESP2/kvs_resp.h"
#include "kvs_wal.h"
#include <sys/socket.h>
#include <sys/types.h>
#include "config.h"
#include "./persist/kvs_pers.h"

extern int config_load(const char *filename, AppConfig *config);
extern void config_init(AppConfig *config);

char *file_path = NULL;
char *tmplog_path = NULL;
char *log_path = NULL;


extern kvs_array_t global_array;

extern kvs_rbtree_t global_rbtree;

extern kvs_hash_t global_hash;

extern kvs_skiptable_t global_skiptable;

extern int mem_track();

const char *command[] = {
    "ASET", "AGET", "ADEL", "AMOD", "AEXIST", "ASAVE",
    "RSET", "RGET", "RDEL", "RMOD", "REXIST", "RSAVE",
    "HSET", "HGET", "HDEL", "HMOD", "HEXIST", "HSAVE",
    "SSET", "SGET", "SDEL", "SMOD", "SEXIST", "SSAVE",
};

enum {
    KVS_CMD_START = 0,
    // array
    KVS_CMD_ASET = KVS_CMD_START,
    KVS_CMD_AGET,
    KVS_CMD_ADEL,
    KVS_CMD_AMOD,
    KVS_CMD_AEXIST,
    KVS_CMD_ASAVE,
    // rbtree
    KVS_CMD_RSET,
    KVS_CMD_RGET,
    KVS_CMD_RDEL,
    KVS_CMD_RMOD,
    KVS_CMD_REXIST,
    KVS_CMD_RSAVE,
    // hash
    KVS_CMD_HSET,
    KVS_CMD_HGET,
    KVS_CMD_HDEL,
    KVS_CMD_HMOD,
    KVS_CMD_HEXIST,
    KVS_CMD_HSAVE,
    // skiptable
    KVS_CMD_SSET,
    KVS_CMD_SGET,
    KVS_CMD_SDEL,
    KVS_CMD_SMOD,
    KVS_CMD_SEXIST,
    KVS_CMD_SSAVE,

    KVS_CMD_COUNT,
};

const char *response[] = {

};



int init_kvengine(void){

    //===================日志初始化==========================
    if(file_path != NULL){
        mem_free(file_path);
    }
    file_path = mem_alloc(strlen(g_config.file_path)+1);
    strcpy(file_path, g_config.file_path);
    printf("%s\n", file_path);
    if(file_path==NULL){
        printf("File_path error!\n");
        return -1;
    }
    mem_free(tmplog_path);
    mem_free(log_path);
    tmplog_path = file2tmplog(file_path);
    log_path = file2log(file_path);
    FILE *fp = fopen(tmplog_path, "a");
    if(fp){
        fclose(fp);
    }
    //===================日志初始化结束==========================

    if(strcmp(g_config.ENGINE, "ARRAY")==0){
        memset(&global_array, 0 ,sizeof(kvs_array_t));
        if(kvs_array_create(&global_array, file_path) != 0) return -1;
    }

    else if(strcmp(g_config.ENGINE, "RBTREE")==0){
        memset(&global_rbtree, 0 ,sizeof(kvs_rbtree_t));
        if(kvs_rbtree_create(&global_rbtree, file_path) != 0) return -1;
    }

    else if(strcmp(g_config.ENGINE, "HASH")==0){
        memset(&global_hash, 0 ,sizeof(kvs_hash_t));
        if(kvs_hash_create(&global_hash, file_path) != 0) return -1;
    }

    else if(strcmp(g_config.ENGINE, "SKIPTABLE")==0){
        memset(&global_skiptable, 0 ,sizeof(kvs_skiptable_t));
        //kvs_st_init(&global_skiptable);
        //int ret = kvs_st_load(&global_skiptable, file_path);
        int ret = kvs_st_create(&global_skiptable, file_path);
        if(ret != 0){
            printf("File load failed: load_file\n");
            return -1;
        }
    }
    else{
        printf("Error engine type\n");
        return -1;
    }

    return 0;
}

void dest_kvengine(void){

    if(strcmp(g_config.ENGINE, "ARRAY")==0){
        kvs_array_destroy(&global_array);
        free(file_path);
    }

    if(strcmp(g_config.ENGINE, "RBTREE")==0){
        kvs_rbtree_destroy(&global_rbtree);
        free(file_path);
    }


    if(strcmp(g_config.ENGINE, "HASH")==0){
        kvs_hash_destroy(&global_hash);
        free(file_path);
    }

    if(strcmp(g_config.ENGINE, "SKIPTABLE")==0){
        kvs_st_destory(&global_skiptable);
    }

    mem_free(file_path);
    mem_free(log_path);
    mem_free(tmplog_path);
    file_path = NULL;
    log_path = NULL;
    tmplog_path = NULL;
}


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
    char *opnd_1=NULL;
    char *opnd_2=NULL;
    //printf("%s",request->argv[0]);
    if(request->argc>1){
        
        opnd_1 = request->argv[1];
        //printf("%s",request->argv[1]);
    }
    if(request->argc>2){
        
        opnd_2 = request->argv[2];
        //printf("%s",request->argv[2]);
    }

    
    if(strcmp(g_config.ENGINE, "ARRAY")==0){
        switch(cmd){
            case KVS_CMD_ASET:
                if(opnd_1 == NULL||opnd_2 == NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_set(&global_array, opnd_1, opnd_2);

                if(ret < 0){
                    length = sprintf(response, "-ERR Set failed\r\n\r\n");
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

            case KVS_CMD_AGET:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                char * result = kvs_array_get(&global_array, opnd_1);
                if(result == NULL){
                    length = sprintf(response, "+NO EXIST\r\n");
                }
                else{
                    length = sprintf(response, "$%ld\r\n%s\r\n", strlen(result), result);
                }
                break;
            
            case KVS_CMD_ADEL:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_del(&global_array, opnd_1);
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

            case KVS_CMD_AMOD:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_mod(&global_array, opnd_1, opnd_2);
                if(ret < 0){
                    length = sprintf(response, "-ERR Mod failed\r\n");
                }
                else if(ret == 0){
                    char *encoded = NULL;
                    size_t encoded_len = 0;
                    ret = resp_encode_stream(request, &encoded, &encoded_len);
                    ret = wal_write(tmplog_path, encoded, encoded_len);
                    length = sprintf(response, "+OK\r\n");
                    length = sprintf(response, "OK\r\n");
                }
                else{
                    length = sprintf(response, "NO EXIST\r\n");
                }   
                break;
            
            case KVS_CMD_AEXIST:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_exist(&global_array, opnd_1);
                if(ret == 0){
                    length = sprintf(response, "+EXIST\r\n");
                }
                else if(ret == 1){
                    length = sprintf(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_ASAVE:
                if(opnd_1 != NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_save(&global_array, file_path);
                if(ret == 0){
                    length = sprintf(response, "+SAVED\r\n");
                    ret = wal_copy(log_path, tmplog_path);
                }
                else if(ret != 0){
                    length = sprintf(response, "-ERR Save failed\r\n");
                }
                break;
                
            default:
                length = sprintf(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }

    if(strcmp(g_config.ENGINE, "RBTREE")==0){
//rbtree
        switch(cmd){
            case KVS_CMD_RSET:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_set(&global_rbtree, opnd_1, opnd_2);
                if(ret < 0){
                    length = sprintf(response, "-ERR Set failed\r\n");
                }
                else if(ret == 0){
                    char *encoded = NULL;
                    size_t encoded_len = 0;
                    if(resp_encode_stream(request, &encoded, &encoded_len) != 0 ||
                       wal_write(tmplog_path, encoded, encoded_len) != 0)
                        length = sprintf(response, "-ERR WAL write failed\r\n");
                    else
                        length = sprintf(response, "+OK\r\n");
                    if(encoded != NULL) mem_free(encoded);
                }
                else{
                    length = sprintf(response, "+EXIST\r\n");
                }                 
                break;

            case KVS_CMD_RGET:{
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                char * result = kvs_rbtree_get(&global_rbtree, opnd_1);
                if(result == NULL){
                    length = sprintf(response, "+NO EXIST\r\n");
                }
                else{
                    length = sprintf(response, "$%zu\r\n%s\r\n", strlen(result), result);
                }
                break;
            }
            case KVS_CMD_RDEL:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_del(&global_rbtree, opnd_1);
                if(ret < 0){
                    length = sprintf(response, "-ERR Delete failed\r\n");
                }
                else if(ret == 0){
                    char *encoded = NULL;
                    size_t encoded_len = 0;
                    if(resp_encode_stream(request, &encoded, &encoded_len) != 0 ||
                       wal_write(tmplog_path, encoded, encoded_len) != 0)
                        length = sprintf(response, "-ERR WAL write failed\r\n");
                    else
                        length = sprintf(response, "+OK\r\n");
                    if(encoded != NULL) mem_free(encoded);
                }
                else{
                    length = sprintf(response, "+NO EXIST\r\n");
                }     
                break;

            case KVS_CMD_RMOD:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_mod(&global_rbtree, opnd_1, opnd_2);
                if(ret < 0){
                    length = sprintf(response, "-ERR Mod failed\r\n");
                }
                else if(ret == 0){
                    char *encoded = NULL;
                    size_t encoded_len = 0;
                    if(resp_encode_stream(request, &encoded, &encoded_len) != 0 ||
                       wal_write(tmplog_path, encoded, encoded_len) != 0)
                        length = sprintf(response, "-ERR WAL write failed\r\n");
                    else
                        length = sprintf(response, "+OK\r\n");
                    if(encoded != NULL) mem_free(encoded);
                }
                else{
                    length = sprintf(response, "+NO EXIST\r\n");
                }   
                break;
            
            case KVS_CMD_REXIST:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_exist(&global_rbtree, opnd_1);
                if(ret == 0){
                    length = sprintf(response, "+EXIST\r\n");
                }
                else if(ret == 1){
                    length = sprintf(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_RSAVE:
                if(opnd_1 != NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_save(&global_rbtree, file_path);
                if(ret == 0){
                    length = sprintf(response, "+SAVED\r\n");
                    if(wal_copy(log_path, tmplog_path) != 0)
                        length = sprintf(response, "-ERR WAL save failed\r\n");
                }else{
                    length = sprintf(response, "-ERR Save failed\r\n");
                }
                break;
                
            default:
                length = sprintf(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }

    if(strcmp(g_config.ENGINE, "HASH")==0){
        switch(cmd){
            case KVS_CMD_HSET:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_set(&global_hash, opnd_1, opnd_2);
                if(ret < 0){
                    length = sprintf(response, "-ERR Set failed\r\n");
                }
                else if(ret == 0){
                    char *encoded = NULL;
                    size_t encoded_len = 0;
                    if(resp_encode_stream(request, &encoded, &encoded_len) != 0 ||
                       wal_write(tmplog_path, encoded, encoded_len) != 0)
                        length = sprintf(response, "-ERR WAL write failed\r\n");
                    else
                        length = sprintf(response, "+OK\r\n");
                    if(encoded != NULL) mem_free(encoded);
                }
                else{
                    length = sprintf(response, "+EXIST\r\n");
                }                 
                break;

            case KVS_CMD_HGET:{
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                char * result = kvs_hash_get(&global_hash, opnd_1);
                if(result == NULL){
                    length = sprintf(response, "+NO EXIST\r\n");
                }
                else{
                    length = sprintf(response, "$%zu\r\n%s\r\n", strlen(result), result);
                }
                break;
            }
            case KVS_CMD_HDEL:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_delete(&global_hash, opnd_1);
                if(ret == 0){
                    char *encoded = NULL;
                    size_t encoded_len = 0;
                    if(resp_encode_stream(request, &encoded, &encoded_len) != 0 ||
                       wal_write(tmplog_path, encoded, encoded_len) != 0)
                        length = sprintf(response, "-ERR WAL write failed\r\n");
                    else
                        length = sprintf(response, "+OK\r\n");
                    if(encoded != NULL) mem_free(encoded);
                }
                else{
                    length = sprintf(response, "+NO EXIST\r\n");
                }     
                break;

            case KVS_CMD_HMOD:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_mod(&global_hash, opnd_1, opnd_2);
                if(ret < 0){
                    length = sprintf(response, "-ERR Mod failed\r\n");
                }
                else if(ret == 0){
                    char *encoded = NULL;
                    size_t encoded_len = 0;
                    if(resp_encode_stream(request, &encoded, &encoded_len) != 0 ||
                       wal_write(tmplog_path, encoded, encoded_len) != 0)
                        length = sprintf(response, "-ERR WAL write failed\r\n");
                    else
                        length = sprintf(response, "+OK\r\n");
                    if(encoded != NULL) mem_free(encoded);
                }
                else{
                    length = sprintf(response, "+NO EXIST\r\n");
                }   
                break;
            
            case KVS_CMD_HEXIST:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_exist(&global_hash, opnd_1);
                if(ret == 0){
                    length = sprintf(response, "+EXIST\r\n");
                }
                else if(ret == 1){
                    length = sprintf(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_HSAVE:
                if(opnd_1 != NULL || opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_save(&global_hash, file_path);
                if(ret == 0){
                    length = sprintf(response, "+SAVED\r\n");
                    if(wal_copy(log_path, tmplog_path) != 0)
                        length = sprintf(response, "-ERR WAL save failed\r\n");
                }else{
                    length = sprintf(response, "-ERR Save failed\r\n");
                }
                break;

            default:
                length = sprintf(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }
//SKIPTABLE
    if(strcmp(g_config.ENGINE, "SKIPTABLE")==0){
        switch(cmd){
            case KVS_CMD_SSET:
                if(opnd_1 == NULL||opnd_2 == NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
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

            case KVS_CMD_SGET:{
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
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
            case KVS_CMD_SDEL:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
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

            case KVS_CMD_SMOD:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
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
            
            case KVS_CMD_SEXIST:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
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

            case KVS_CMD_SSAVE:
                if(opnd_1 != NULL||opnd_2 != NULL){
                    length = sprintf(response, "-ERR Wrong CMD!\r\n");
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

            default:
                length = sprintf(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }
    return length;
}

size_t kvs_response_capacity(char **tokens, int count, int msg_length)
{
    size_t capacity = (size_t)msg_length + 3;
    char *result = NULL;

    if (capacity < 32)
        capacity = 32;
    if (count < 2)
        return capacity;

    if(strcmp(g_config.ENGINE, "ARRAY")==0){
        if (strcmp(tokens[0], "AGET") == 0)
            result = kvs_array_get(&global_array, tokens[1]);
    }

    if(strcmp(g_config.ENGINE, "RBTREE")==0){
        if (strcmp(tokens[0], "RGET") == 0)
            result = kvs_rbtree_get(&global_rbtree, tokens[1]);
    }

    if(strcmp(g_config.ENGINE, "HASH")==0){
        if (strcmp(tokens[0], "HGET") == 0)
            result = kvs_hash_get(&global_hash, tokens[1]);
    }

    if(strcmp(g_config.ENGINE, "SKIPTABLE")==0){
        if (strcmp(tokens[0], "SGET") == 0)
            result = kvs_st_get(&global_skiptable, tokens[1]);
    }

    if (result != NULL && strlen(result) + 32 > capacity)
        capacity = strlen(result) + 32;
    return capacity;
}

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
int main(){

    mem_init();

    config_init(&g_config);

    int ret = config_load("./config/config.ini", &g_config);

    int port_1 = g_config.port;
    int port_2 = g_config.m2s_port;

    if(init_kvengine() != 0){
        mem_destroy();
        return 1;
    }

    ntyco_start(port_1, port_2, execute_request);

    dest_kvengine();

    mem_destroy();

}
