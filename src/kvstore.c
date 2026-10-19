#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include <errno.h>
#include <limits.h>
#include <stdarg.h>
#include "kvstore.h"
#include "replication/kvs_replication.h"
#include "RESP2/kvs_resp.h"
#include "kvs_wal.h"
#include <sys/socket.h>
#include <sys/types.h>
#include "config.h"
#include "./persist/kvs_pers.h"
#include "kvs_sync.h"

extern int config_load(const char *filename, AppConfig *config);
extern void config_init(AppConfig *config);

char *file_path = NULL;
char *log_path = NULL;


extern kvs_array_t global_array;

extern kvs_rbtree_t global_rbtree;

extern kvs_hash_t global_hash;

extern kvs_skiptable_t global_skiptable;

extern int mem_track();

int kvs_identify_command(const char *name, size_t length)
{
    if (name == NULL)
        return KVS_CMD_COUNT;

    switch (length) {
    case 3:
        switch (name[0]) {
        case 'S':
            if (memcmp(name, "SET", 3) == 0) return KVS_CMD_SET;
            break;
        case 'G':
            if (memcmp(name, "GET", 3) == 0) return KVS_CMD_GET;
            break;
        case 'D':
            if (memcmp(name, "DEL", 3) == 0) return KVS_CMD_DEL;
            break;
        case 'M':
            if (memcmp(name, "MOD", 3) == 0) return KVS_CMD_MOD;
            break;
        default:
            break;
        }
        break;
    case 4:
        if (name[0] == 'S' && memcmp(name, "SAVE", 4) == 0)
            return KVS_CMD_SAVE;
        if (name[0] == 'E' && memcmp(name, "ECHO", 4) == 0)
            return KVS_CMD_ECHO;
        break;
    case 5:
        if (name[0] == 'E' && memcmp(name, "EXIST", 5) == 0)
            return KVS_CMD_EXIST;
        break;
    default:
        break;
    }

    return KVS_CMD_COUNT;
}

enum kvs_engine_type {
    KVS_ENGINE_INVALID = 0,
    KVS_ENGINE_ARRAY,
    KVS_ENGINE_RBTREE,
    KVS_ENGINE_HASH,
    KVS_ENGINE_SKIPTABLE,
};

static enum kvs_engine_type active_engine;

static enum kvs_engine_type identify_engine(const char *name)
{
    if (strcmp(name, "ARRAY") == 0) return KVS_ENGINE_ARRAY;
    if (strcmp(name, "RBTREE") == 0) return KVS_ENGINE_RBTREE;
    if (strcmp(name, "HASH") == 0) return KVS_ENGINE_HASH;
    if (strcmp(name, "SKIPTABLE") == 0) return KVS_ENGINE_SKIPTABLE;
    return KVS_ENGINE_INVALID;
}

int init_kvengine(void){
	active_engine = identify_engine(g_config.ENGINE);

    //===================日志初始化==========================
    if(file_path != NULL){
        mem_free(file_path);
    }
    file_path = mem_alloc(strlen(g_config.file_path)+1);
    strcpy(file_path, g_config.file_path);
    //printf("%s\n", file_path);
    if(file_path==NULL){
        printf("File_path error!\n");
        return -1;
    }
    mem_free(log_path);
    log_path = file2log(file_path);
    if (log_path == NULL) {
        printf("WAL path init failed\n");
        return -1;
    }
    //===================日志初始化结束==========================

    if(active_engine == KVS_ENGINE_ARRAY){
        memset(&global_array, 0 ,sizeof(kvs_array_t));
        if(kvs_array_create(&global_array, file_path) != 0) return -1;
    }

    else if(active_engine == KVS_ENGINE_RBTREE){
        memset(&global_rbtree, 0 ,sizeof(kvs_rbtree_t));
        if(kvs_rbtree_create(&global_rbtree, file_path) != 0) return -1;
    }

    else if(active_engine == KVS_ENGINE_HASH){
        memset(&global_hash, 0 ,sizeof(kvs_hash_t));
        if(kvs_hash_create(&global_hash, file_path) != 0) return -1;
    }

    else if(active_engine == KVS_ENGINE_SKIPTABLE){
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

    if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0 &&
       wal_init(log_path) != 0){
        printf("WAL file open failed\n");
        return -1;
    }

    return 0;
}

void dest_kvengine(void){

    wal_destroy();

    if(active_engine == KVS_ENGINE_ARRAY){
        kvs_array_destroy(&global_array);
        mem_free(file_path);
    }

    if(active_engine == KVS_ENGINE_RBTREE){
        kvs_rbtree_destroy(&global_rbtree);
        mem_free(file_path);
    }


    if(active_engine == KVS_ENGINE_HASH){
        kvs_hash_destroy(&global_hash);
        mem_free(file_path);
    }

    if(active_engine == KVS_ENGINE_SKIPTABLE){
        kvs_st_destory(&global_skiptable);
    }

    mem_free(file_path);
    mem_free(log_path);
    file_path = NULL;
    log_path = NULL;
}


static int set_response(response_buffer_t *response, const char *format, ...)
{
    va_list args;
    va_list copy;
    int length;

    if (response == NULL || format == NULL)
        return -1;

    va_start(args, format);
    va_copy(copy, args);
    length = vsnprintf(response->data, response->capacity, format, copy);
    va_end(copy);
    if (length < 0) {
        va_end(args);
        return -1;
    }

    if ((size_t)length >= response->capacity) {
        char *buffer = mem_alloc((size_t)length + 1);
        if (buffer == NULL) {
            va_end(args);
            return -1;
        }
        vsnprintf(buffer, (size_t)length + 1, format, args);
        if (response->data != NULL)
            mem_free(response->data);
        response->data = buffer;
        response->capacity = (size_t)length + 1;
    }
    va_end(args);
    return length;
}

static int persist_request(resp_request_t *request)
{
    char *encoded = NULL;
    size_t encoded_len = 0;
    int ret;

    if (strcmp(g_config.PERSISTENCE_MODE, "AOF") != 0)
        return 0;

    if (request->raw != NULL && request->raw_len > 0 &&
        request->argv_inplace) {
        /* 原地解析会把 bulk 结尾的 '\r' 临时改成 '\0'，写入前恢复原始 RESP。 */
        for (int i = 0; i < request->argc; i++)
            request->argv[i][request->argv_len[i]] = '\r';
        ret = wal_write(log_path, request->raw, request->raw_len);
        for (int i = 0; i < request->argc; i++)
            request->argv[i][request->argv_len[i]] = '\0';
        return ret;
    }

    /* 非网络来源没有原始字节流，保留编码路径作为兼容兜底。 */
    ret = resp_encode_stream(request, &encoded, &encoded_len);
    if (ret == 0)
        ret = wal_write(log_path, encoded, encoded_len);
    if (encoded != NULL)
        mem_free(encoded);
    return ret;
}

int kvs_filter_protocol(char **tokens, int count,
                        response_buffer_t *response,
                        resp_request_t *request){

    if(tokens == NULL || count == 0 || tokens[0] == NULL ||
       response == NULL || request == NULL)
        return -1;

	int cmd = request->command_id;
	if (cmd < 0 || cmd >= KVS_CMD_COUNT) {
		cmd = kvs_identify_command(request->argv[0], request->argv_len[0]);
		request->command_id = cmd;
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

    /* ECHO 与存储引擎无关，并且不写入 AOF。 */
    if (cmd == KVS_CMD_ECHO) {
        if (request->argc != 2 || opnd_1 == NULL)
            return set_response(response, "-ERR wrong number of arguments for 'echo' command\r\n");
        return set_response(response, "$%zu\r\n%s\r\n",
                            request->argv_len[1], opnd_1);
    }

    
    if(active_engine == KVS_ENGINE_ARRAY){
        switch(cmd){
            case KVS_CMD_SET:
                if(opnd_1 == NULL||opnd_2 == NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_set(&global_array, opnd_1, opnd_2);

                if(ret < 0){
                    length = set_response(response, "-ERR Set failed\r\n\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+EXIST\r\n");
                }                     
                break;

            case KVS_CMD_GET:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                char * result = kvs_array_get(&global_array, opnd_1);
                if(result == NULL){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                else{
                    length = set_response(response, "$%zu\r\n%s\r\n", strlen(result), result);
                }
                break;
            
            case KVS_CMD_DEL:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_del(&global_array, opnd_1);
                if(ret < 0){
                    length = set_response(response, "-ERR Delete failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }     
                break;

            case KVS_CMD_MOD:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_mod(&global_array, opnd_1, opnd_2);
                if(ret < 0){
                    length = set_response(response, "-ERR Mod failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }   
                break;
            
            case KVS_CMD_EXIST:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_exist(&global_array, opnd_1);
                if(ret == 0){
                    length = set_response(response, "+EXIST\r\n");
                }
                else if(ret == 1){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_SAVE:
                if(opnd_1 != NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_array_save(&global_array, file_path);
                if(ret == 0){
                    length = set_response(response, "+SAVED\r\n");
                }
                else if(ret != 0){
                    length = set_response(response, "-ERR Save failed\r\n");
                }
                break;
                
            default:
                length = set_response(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }

    if(active_engine == KVS_ENGINE_RBTREE){
//rbtree
        switch(cmd){
            case KVS_CMD_SET:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_set(&global_rbtree, opnd_1, opnd_2);
                if(ret < 0){
                    length = set_response(response, "-ERR Set failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+EXIST\r\n");
                }                 
                break;

            case KVS_CMD_GET:{
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                char * result = kvs_rbtree_get(&global_rbtree, opnd_1);
                if(result == NULL){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                else{
                    length = set_response(response, "$%zu\r\n%s\r\n", strlen(result), result);
                }
                break;
            }
            case KVS_CMD_DEL:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_del(&global_rbtree, opnd_1);
                if(ret < 0){
                    length = set_response(response, "-ERR Delete failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }     
                break;

            case KVS_CMD_MOD:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_mod(&global_rbtree, opnd_1, opnd_2);
                if(ret < 0){
                    length = set_response(response, "-ERR Mod failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }   
                break;
            
            case KVS_CMD_EXIST:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_exist(&global_rbtree, opnd_1);
                if(ret == 0){
                    length = set_response(response, "+EXIST\r\n");
                }
                else if(ret == 1){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_SAVE:
                if(opnd_1 != NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_rbtree_save(&global_rbtree, file_path);
                if(ret == 0){
                    length = set_response(response, "+SAVED\r\n");
                }else{
                    length = set_response(response, "-ERR Save failed\r\n");
                }
                break;
                
            default:
                length = set_response(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }

    if(active_engine == KVS_ENGINE_HASH){
        switch(cmd){
            case KVS_CMD_SET:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_set(&global_hash, opnd_1, opnd_2);
                if(ret < 0){
                    length = set_response(response, "-ERR Set failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+EXIST\r\n");
                }                 
                break;

            case KVS_CMD_GET:{
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                char * result = kvs_hash_get(&global_hash, opnd_1);
                if(result == NULL){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                else{
                    length = set_response(response, "$%zu\r\n%s\r\n", strlen(result), result);
                }
                break;
            }
            case KVS_CMD_DEL:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_delete(&global_hash, opnd_1);
                if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }     
                break;

            case KVS_CMD_MOD:
                if(opnd_1 == NULL || opnd_2 == NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_mod(&global_hash, opnd_1, opnd_2);
                if(ret < 0){
                    length = set_response(response, "-ERR Mod failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }   
                break;
            
            case KVS_CMD_EXIST:
                if(opnd_1 == NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_exist(&global_hash, opnd_1);
                if(ret == 0){
                    length = set_response(response, "+EXIST\r\n");
                }
                else if(ret == 1){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_SAVE:
                if(opnd_1 != NULL || opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;
                }
                ret = kvs_hash_save(&global_hash, file_path);
                if(ret == 0){
                    length = set_response(response, "+SAVED\r\n");
                }else{
                    length = set_response(response, "-ERR Save failed\r\n");
                }
                break;

            default:
                length = set_response(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }
//SKIPTABLE
    if(active_engine == KVS_ENGINE_SKIPTABLE){
        switch(cmd){
            case KVS_CMD_SET:
                if(opnd_1 == NULL||opnd_2 == NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_st_set(&global_skiptable, opnd_1, opnd_2);
                if(ret < 0){
                    length = set_response(response, "-ERR Set failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+EXIST\r\n");
                }                 
                break;

            case KVS_CMD_GET:{
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                char *result = kvs_st_get(&global_skiptable, opnd_1);
                if(result == NULL){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                else{
                    length = set_response(response, "$%zu\r\n%s\r\n", strlen(result), result);
                }
                break;
            }
            case KVS_CMD_DEL:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_st_delete(&global_skiptable, opnd_1);
                if(ret < 0){
                    length = set_response(response, "-ERR Delete failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_MOD:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_st_mod(&global_skiptable, opnd_1, opnd_2);
                if(ret < 0){
                    length = set_response(response, "-ERR Mod failed\r\n");
                }
                else if(ret == 0){
                    if (persist_request(request) != 0)
                        length = set_response(response, "-ERR WAL write failed\r\n");
                    else
                        length = set_response(response, "+OK\r\n");
                }
                else{
                    length = set_response(response, "+NO EXIST\r\n");
                }   
                break;
            
            case KVS_CMD_EXIST:
                if(opnd_1 == NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_st_exist(&global_skiptable, opnd_1);
                if(ret == 0){
                    length = set_response(response, "+EXIST\r\n");
                }
                else if(ret == 1){
                    length = set_response(response, "+NO EXIST\r\n");
                }
                break;

            case KVS_CMD_SAVE:
                if(opnd_1 != NULL||opnd_2 != NULL){
                    length = set_response(response, "-ERR Wrong CMD!\r\n");
                    break;               
                }
                ret = kvs_st_save(&global_skiptable, file_path);
                if(ret == 0){
                    length = set_response(response, "+SAVED\r\n");
                }
                else if(ret != 0){
                    length = set_response(response, "-ERR Save failed\r\n");
                }
                break;

            default:
                length = set_response(response, "-ERR Wrong CMD!\r\n");
                break;
        }
    }
    return length;
}

int execute_request(resp_request_t *request, response_buffer_t *response){
	if(request == NULL || response == NULL || request->argc <= 0 ||
	   request->argv == NULL)
		return -1;
	//NETWORK 模式直接识别请求；EBPF 模式在成功响应后捕获原始 RESP。
	repl_capture_request(request);
	int ret = kvs_filter_protocol(request->argv, request->argc,
	                              response, request);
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
            mem_free(sync_buf);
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

            char *new_buf = mem_realloc(sync_buf, new_capacity);
            if (new_buf == NULL) {
                free(line);
                mem_free(sync_buf);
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
        mem_free(sync_buf);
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
            mem_free(sync_buf);
            return -1;
        }
        sent += (size_t)ret;
    }

    mem_free(sync_buf);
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
