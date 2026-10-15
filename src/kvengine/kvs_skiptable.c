#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdint.h>
#include <time.h>
#include <sys/stat.h>
#include "../kvstore.h"
#include "../kvs_wal.h"
#include "../persist/kvs_pers.h"
#include "../RESP2/kvs_resp.h"
#include <zlib.h>
#include "../config.h"
#include <fcntl.h>
#include <unistd.h>
#include <liburing.h>
#include <sys/mman.h>
#include <sys/stat.h>


kvs_skiptable_t global_skiptable;



kvs_st_node_t *sentinel_init(void)
{
    kvs_st_node_t *node = mem_calloc(1, sizeof(kvs_st_node_t));
    if (node == NULL) {
        return NULL;
    }

    node->key = NULL;
    node->value = NULL;

    return node;
}

kvs_st_node_t* node_init(char*key, char*value){
    if(key==NULL||value==NULL) return NULL;

    kvs_st_node_t *node = mem_alloc(sizeof(kvs_st_node_t));
    if(node==NULL) return NULL;
    memset(node, 0, sizeof(kvs_st_node_t));

    char *copyk = mem_alloc(strlen(key)+1);
    if(copyk==NULL) {
        mem_free(node);
        return NULL;
    }
    strcpy(copyk, key);

    char *copyv = mem_alloc(strlen(value)+1);
    if(copyv==NULL){
        mem_free(copyk);
        mem_free(node);
        return NULL;
    }
    strcpy(copyv, value);

    node->key = copyk;
    node->value = copyv;

    return node;
}

int kvs_st_init(kvs_skiptable_t *inst){

    if(inst == NULL) return -1;
    memset(inst, 0, sizeof(kvs_skiptable_t));
    inst->current_max_level = 0;

    kvs_st_node_t *node = sentinel_init();
    if(node==NULL) return -1;

    inst->sentinel_node = node;
    
    

    return 0;

}


int node_level_init(int max_table_deep){
    int node_level = 0;
    int i=0;
    for(i=0;i<max_table_deep-1;i++){
        float x = (float)rand()/RAND_MAX;
        if(x<0.5f){
            node_level++;
        }else {
            break;
        }
    }
    return node_level;
}

int kvs_st_create(kvs_skiptable_t *inst, const char* file_path){
    if(inst == NULL) return -1;

    int ret = kvs_st_init(inst);
    if(ret!=0) return -1;

    if(access(file_path, F_OK) == 0){
        return kvs_st_load(inst, file_path);
    }
    
    FILE *fp = fopen(file_path, "w");
    if(fp==NULL) return -1;
    fclose(fp);

    char* log_path = file2log(file_path);
    FILE *log = fopen(log_path, "w");
    fclose(log);
    return 0;

}

int node_insert(kvs_skiptable_t *inst, char *key, char *value){
    if(inst==NULL||key==NULL||value==NULL) return -1;
    kvs_st_node_t *node = node_init(key, value);
    if(node==NULL) return -1;

    int node_level = node_level_init(MAX_LEVEL);
    if(node_level > inst->current_max_level){
        inst->current_max_level = node_level;
    }
    //记录前驱结点
    kvs_st_node_t *pre_node[MAX_LEVEL] = {0};
    
    kvs_st_node_t *p = inst->sentinel_node;
    for(int i=inst->current_max_level;i>=0;i--){
        while(p->next[i]!=NULL && strcmp(p->next[i]->key, node->key)<0){
            p = p->next[i];
        }
        pre_node[i] = p;
    }
    //如果找到了key所在的节点, 返回1(exist)
    if(p->next[0] != NULL && strcmp(p->next[0]->key, node->key) == 0){
        mem_free(node->key);
        mem_free(node->value);
        mem_free(node);
        return 1;//遍历后找到了,节点已存在
    }

    for(int i=node_level;i>=0;i--){
        node->next[i] = pre_node[i]->next[i];
        pre_node[i]->next[i] = node;
    }

    return 0;
}

int kvs_st_destory(kvs_skiptable_t *inst){
    if (inst == NULL || inst->sentinel_node == NULL) return -1;

    kvs_st_node_t *sentinel = inst->sentinel_node;
    kvs_st_node_t *node = sentinel->next[0];
    while (node != NULL) {
        kvs_st_node_t *next = node->next[0];
        mem_free(node->key);
        mem_free(node->value);
        mem_free(node);
        node = next;
    }
    mem_free(sentinel);
    inst->sentinel_node = NULL;
    inst->current_max_level = 0;
    return 0;
}

int kvs_st_set(kvs_skiptable_t *inst, char *key, char *value){
    if(inst==NULL||key==NULL||value==NULL){
        return -1;
    }
    return node_insert(inst, key, value);
}

kvs_st_node_t* st_search(kvs_skiptable_t *inst, char *key){

    if(inst==NULL||key==NULL) return NULL;
    int i = inst->current_max_level;
    kvs_st_node_t *p = inst->sentinel_node;

    for(i=inst->current_max_level;i>=0;i--){
        while(p->next[i]!=NULL && strcmp(p->next[i]->key, key)<0){
            p = p->next[i];
        }
    }
    kvs_st_node_t *target = p->next[0];
    if (target!=NULL && target->key!=NULL && (strcmp(target->key, key) == 0)){
        return target; 
    }
    return NULL;
}


int kvs_st_delete(kvs_skiptable_t *inst, char *key){
    if(inst==NULL||key==NULL) return -1;

    kvs_st_node_t *pre_node[MAX_LEVEL] = {0};
    int i = inst->current_max_level;
    //记录前驱结点
    kvs_st_node_t *p = inst->sentinel_node;
    for(i=inst->current_max_level;i>=0;i--){
        while(p->next[i]!=NULL && strcmp(p->next[i]->key, key)<0){
            p = p->next[i];
        }
        pre_node[i] = p;
    }
    kvs_st_node_t *target = p->next[0];
    if(target == NULL || strcmp(target->key, key) != 0){
        return 1;
    }
    for(i=inst->current_max_level;i>=0;i--){
        if(pre_node[i]->next[i] == target){
            pre_node[i]->next[i] = target->next[i];
        }
    }
    mem_free(target->key);
    mem_free(target->value);
    mem_free(target);
    return 0;
}

int kvs_st_mod(kvs_skiptable_t *inst, char *key, char *value){
    
    if(inst==NULL||key==NULL||value==NULL) return -1;

    kvs_st_node_t *node = st_search(inst, key);
    if(node==NULL) return 1;

    char *new_value = mem_alloc(strlen(value) + 1);
    if (new_value == NULL) return -1;
    strcpy(new_value, value);
    mem_free(node->value);
    node->value = new_value;
    return 0;

}

char* kvs_st_get(kvs_skiptable_t *inst, char *key){

    if(inst==NULL||key==NULL) return NULL;

    kvs_st_node_t *node = st_search(inst, key);
    if(node==NULL){
        return NULL;
    }else{
        return node->value;
    }

}

int kvs_st_exist(kvs_skiptable_t *inst, char *key){

    if(inst==NULL||key==NULL) return -1;

    kvs_st_node_t *node = st_search(inst, key);
    if(node==NULL){
        return 1;
    }
    return 0;
}

int kvs_file_parase(char *msg, char *tokens[]){
    if(msg == NULL || tokens == NULL) return -1;

    int idx=0;
    char *token = strtok(msg, ",");
    while(token!=NULL){
        //printf("idx: %d, token: %s\n",idx,token);
        if (idx >= KVS_MAX_TROKENS) return -1;
        tokens[idx++] = token;
        token = strtok(NULL, ",");        
    }

    return idx;
}

static int load_snapshot(kvs_skiptable_t *inst, const char *file_path)
{
    FILE *fp = fopen(file_path, "r");
    char *buf = NULL;
    size_t capacity = 0;
    ssize_t line_len;

    if(fp == NULL) return -1;

    while((line_len = getline(&buf, &capacity, fp)) != -1){
        char *comma = strchr(buf, ',');
        if(comma == NULL) continue;

        *comma = '\0';
        char *key = buf;
        char *value = comma + 1;
        value[strcspn(value, "\r\n")] = '\0';

        if(kvs_st_set(inst, key, value) != 0){
            free(buf);
            fclose(fp);
            return -1;
        }
    }

    free(buf);
    if(ferror(fp)){
        fclose(fp);
        return -1;
    }
    fclose(fp);
    return 0;
}

static int replay_request(kvs_skiptable_t *inst, resp_request_t *request)
{
    if(request->argc == 3 && strcmp(request->argv[0], "SET") == 0){
        int ret = kvs_st_set(inst, request->argv[1], request->argv[2]);
        return ret == 1 ? 0 : ret;
    }

    if(request->argc == 2 && strcmp(request->argv[0], "DEL") == 0){
        int ret = kvs_st_delete(inst, request->argv[1]);
        return ret == 1 ? 0 : ret;
    }

    if(request->argc == 3 && strcmp(request->argv[0], "MOD") == 0){
        int ret = kvs_st_mod(inst, request->argv[1], request->argv[2]);
        return ret == 1 ? 0 : ret;
    }

    return -1;
}

static int replay_resp_log(kvs_skiptable_t *inst, const char *log_path)
{
    int fd = -1;
    void *mapping = MAP_FAILED;
    struct stat st;
    size_t offset = 0;
    int result = -1;

    if(log_path == NULL || access(log_path, F_OK) != 0)
        return 0;

    fd = open(log_path, O_RDONLY);
    if(fd <0) return -1;

    if(fstat(fd, &st) < 0){
        goto cleanup;
    }

    if(st.st_size == 0){
        result = 0;
        goto cleanup;
    }

    if(st.st_size <= 0){
        goto cleanup;
    }

    size_t file_len = (size_t)st.st_size;

    mapping = mmap(NULL, file_len, PROT_READ, MAP_PRIVATE, fd, 0);
    if(mapping == MAP_FAILED){
        goto cleanup;
    }

    const char *data = mapping;

    while(offset < file_len){
        resp_request_t request = {0};
        size_t consumed = 0;

        int ret = resp_decode_request(data + offset, file_len - offset,
        &request, &consumed);

        if(ret != RESP_COMPLETE || consumed == 0){
            resp_request_free(&request);
            goto cleanup;
        }

        if(file_len - offset - consumed < sizeof(uint32_t)){
            resp_request_free(&request);
            goto cleanup;
        }
        uint32_t saved_crc;
        memcpy(&saved_crc, data + offset + consumed, sizeof(saved_crc));
        uint32_t calc_crc = (uint32_t)crc32(0,
            (const Bytef *)data + offset, (uInt)consumed);
        if(saved_crc != calc_crc){
            resp_request_free(&request);
            goto cleanup;
        }

        ret = replay_request(inst, &request);
        resp_request_free(&request);

        if(ret!=0) goto cleanup;

        offset += consumed + sizeof(saved_crc);
    }

    result = 0;

cleanup:
    if(mapping != MAP_FAILED)
        munmap(mapping, (size_t)st.st_size);
    if(fd >=0)
        close(fd);
    return result;
}

//================================全量持久化================================
static int kvs_st_rdb_load(kvs_skiptable_t *inst, const char* file_path){
    if(inst==NULL||file_path==NULL) return -1;
    
    int fd = -1;
    void *mapping = MAP_FAILED;
    int result = -1;

    fd = open(file_path, O_RDONLY | O_CREAT,  0644);
    if(fd < 0)
        goto cleanup;

    struct stat st;
    if(fstat(fd, &st)<0)
        goto cleanup;
    size_t data_len;
    size_t file_len = (size_t)st.st_size;

    
    if(strcmp(g_config.CHECK_MODE, "all")==0){
        data_len = file_len - sizeof(uint32_t);
    }else{
        data_len = file_len;
    }

    if(file_len == 0){
        result = 0;
        goto cleanup;
    }

    mapping = mmap(NULL, st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);

    if(mapping == MAP_FAILED){
        goto cleanup;
    }
    
    size_t offset = 0;
    uint32_t calc_crc = (uint32_t)crc32(0, Z_NULL, 0);
    while(offset < data_len){
        size_t record_start = offset;
        uint32_t key_len, value_len, saved_crc;
        char *key = NULL;
        char *value = NULL;       
        
        if(file_len - offset < sizeof(uint32_t))
            goto cleanup;
        memcpy(&key_len, mapping + offset, sizeof(key_len));
        offset += sizeof(key_len);
        if(key_len > file_len - offset)
            goto cleanup;
        
        key = mem_alloc(key_len + 1);
        if(key == NULL) goto cleanup;
        memcpy(key, mapping + offset ,key_len);
        key[key_len] = '\0';
        offset += key_len;
        
        if(file_len - offset < sizeof(uint32_t))
            goto cleanup;
        
        memcpy(&value_len, mapping + offset, sizeof(value_len));
        offset += sizeof(value_len);
        
        if(value_len > file_len - offset)
            goto cleanup;
        
        value = mem_alloc(value_len + 1);
        if(value == NULL) {
            mem_free(key);
            goto cleanup;
        }
        memcpy(value, mapping + offset, value_len);
        value[value_len] = '\0';
        offset += value_len;
        
        size_t record_payload_len = offset - record_start;
        
        if (file_len - offset < sizeof(uint32_t))
            goto cleanup;
        if (strcmp(g_config.CHECK_MODE, "single")==0){
            memcpy(&saved_crc, mapping + offset, sizeof(saved_crc));
            offset += sizeof(saved_crc);
            
            calc_crc = crc32(0, mapping + record_start, record_payload_len);
            if (calc_crc != saved_crc){
                mem_free(key);
                mem_free(value);
                goto cleanup;
            }
        }
        if (strcmp(g_config.CHECK_MODE, "all")==0){
            calc_crc = (uint32_t)crc32((uLong)calc_crc, mapping + record_start, record_payload_len);
        }
        if (kvs_st_set(inst, key, value) != 0){
            mem_free(key);
            mem_free(value);
            goto cleanup;
        }
        mem_free(key);
        mem_free(value);
    }
    
    if (strcmp(g_config.CHECK_MODE, "all")==0){
        //全量校验模式下: 1.读取文件最后四字节
        off_t ret = lseek(fd, -4, SEEK_END);
        if(ret == (off_t)-1){
            perror("lseek");
            close(fd);
            return -1;
        }
        uint32_t saved_crc;
        ssize_t n = read(fd, &saved_crc, sizeof(uint32_t));
        if(n!=4) {
            perror("read");
            close(fd);
            return -1;
        }
        if(saved_crc!=calc_crc){
            perror("crc error");
            close(fd);
            return -1;
        }
    }
    result = 0;
cleanup:
    if(mapping != MAP_FAILED)
        munmap(mapping, file_len);
    if(fd>=0)
        close(fd);
    return result;
}

static int kvs_st_rdb_save(kvs_skiptable_t *inst, const char* file_path){

    if(inst==NULL||file_path==NULL) return -1;
    int result = -1;
    //-----------------------打开文件----------------------------
    int fd = open(file_path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if(fd < 0){
        printf("list no exist\n");
        return -1;
    }
    //--------创建oi_uring的ring----------------
    struct io_uring ring;
    int ret = io_uring_queue_init(KVS_PERSIST_QUEUE_DEPTH, &ring, 0);
    if(ret != 0) {
        close(fd);
        return -1;
    }
    unsigned int pending = 0;
    off_t offset = 0;
    //遍历链表
    for(kvs_st_node_t *node = inst->sentinel_node->next[0];
    node!=NULL;node=node->next[0]){
        //1.对于每个kv数据,首先建立req结构体
        rdb_write_req_t *req = build_record(node->key, node->value, offset);
        if(req == NULL){
            goto save_cleanup;
        }
        //2.将堆中的结构体保存的二进制数据准备到写请求,并将结构体指针存入sqe的user_data
        if(submit_write(fd, &ring, req)!=0){
            mem_free(req->buf);
            mem_free(req);
            goto save_cleanup;
        }
        offset += (off_t)req->len;
        pending++;
        //3.判断是否满足队列深度,如果满足,一次性提交队列深度数量的请求
        if(pending == KVS_PERSIST_QUEUE_DEPTH){
            if(io_uring_submit(&ring)<0){
                goto save_cleanup;
            }
            while(pending>0){//循环取完成项
                struct io_uring_cqe *cqe;
                if(io_uring_wait_cqe(&ring,&cqe)<0){//取一个完成项
                    goto save_cleanup;
                }
                int write_result = handle_write_cqe(fd, &ring, cqe);//判断是否真正完成,如果未完成,继续提交
                if(write_result == 0){
                    pending--;
                }else if(write_result < 0){
                    goto save_cleanup;
                }
            }
        }
    }
    if(pending > 0){
        if(io_uring_submit(&ring)<0){
            goto save_cleanup;
        }
        while(pending>0){
            struct io_uring_cqe *cqe;
            if(io_uring_wait_cqe(&ring,&cqe)<0){
                goto save_cleanup;
            }
            int write_result = handle_write_cqe(fd, &ring, cqe);
            if(write_result == 0){
                pending--;
            }else if(write_result < 0){
                goto save_cleanup;
            }
        }        
    }
    if (strcmp(g_config.CHECK_MODE, "all")==0){
        off_t file_len = lseek(fd, 0, SEEK_END);
        if (file_len == (off_t)-1) {
            perror("lseek");
            goto save_cleanup;
        }       
        uint8_t *buf = NULL;
        if (file_len > 0) {
            buf = malloc((size_t)file_len);
            if (buf == NULL) {
                perror("malloc");
                goto save_cleanup;
            }
        }
        uLong crc = crc32(0L, Z_NULL, 0);
        ssize_t n = file_len == 0 ? 0 : pread(fd, buf, (size_t)file_len, 0);
        if (n != file_len) {
            free(buf);
            goto save_cleanup;
        }
        crc = crc32(crc, buf, (uInt)file_len);
        uint32_t _crc = (uint32_t)crc;
        free(buf);
        if (pwrite(fd, &_crc, sizeof(_crc), file_len) != sizeof(_crc))
            goto save_cleanup;
    }
    if (fsync(fd) == 0)
        result = 0;

save_cleanup:
    io_uring_queue_exit(&ring);
    close(fd);
    return result;
}

//================================增量持久化================================
static int kvs_st_aof_load(kvs_skiptable_t *inst, const char *file_path)
{
    char *log_path;
    int ret;

    if(inst == NULL || file_path == NULL)
        return -1;

    log_path = file2log(file_path);
    if(log_path == NULL){
        mem_free(log_path);
        return -1;
    }

    ret = replay_resp_log(inst, log_path);

    mem_free(log_path);
    return ret;
}

static int kvs_st_aof_save(kvs_skiptable_t *inst, const char* file_path){

    return 0;

}

int kvs_st_save(kvs_skiptable_t *inst, const char *path){
    if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0){
        //printf("rdb_save\n");
        return kvs_st_rdb_save(inst, path);
    }

    if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0){
        //printf("aof_save\n");
        return kvs_st_aof_save(inst, path);
    }

    return -1;
}

int kvs_st_load(kvs_skiptable_t *inst, const char *path){

    if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0){
        //printf("rdb_load\n");
        return kvs_st_rdb_load(inst, path);
    }

    if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0){
        //printf("aof_load\n");
        return kvs_st_aof_load(inst, path);
    }

    return -1;
}
