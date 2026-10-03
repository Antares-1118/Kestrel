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

kvs_array_t global_array = {0};

int kvs_array_create(kvs_array_t *inst, const char *file_path){

    if(inst==NULL) return -1;
    if(inst->table){
        printf("Error: Table has been alloced\n");
        return -1;
    }

    inst->table = mem_alloc(KVS_ARRAY_SIZE * sizeof(struct kvs_array_item_s));
    if(inst->table == NULL) return -1;

    inst->total = 0;

    if(access(file_path, F_OK) == 0){
        int ret = kvs_array_load(inst, file_path);
        if(ret != 0){
            printf("Load failed\n");
            return -1;
        }
        return 0;
    }

    FILE *fp = fopen(file_path, "w");
    if(fp==NULL) return -1;
    fclose(fp);

    char* log_path = file2log(file_path);
    FILE *log = fopen(log_path, "w");
    fclose(log);

    return 0;
}

void kvs_array_destroy(kvs_array_t *inst){
    if(!inst) return;
    if(inst->table){
        mem_free(inst->table);
    }
}

char* kvs_array_get(kvs_array_t *inst, char *key){
    
    if(inst==NULL||key==NULL) return NULL;

    int i=0;
    for(i=0;i<inst->total;i++){

        if(inst->table[i].key == NULL){
            continue;
        }
        if(strcmp(inst->table[i].key, key) == 0){
            return inst->table[i].value;
        }

    }

    return NULL;
}

int kvs_array_set(kvs_array_t *inst, char *key, char *value){
/*
return < 0, error;
return = 0, success;
return > 0, already exist;
*/
    if(inst==NULL||key==NULL||value==NULL) return -1;
    if(inst->total == KVS_ARRAY_SIZE) return -1;

    char *str = kvs_array_get(inst, key);
    if(str != NULL) return 1;

    char *kcopy = mem_alloc(strlen(key) + 1);
    if(kcopy == NULL) return -2;
    memset(kcopy, 0, strlen(key)+1);
    strncpy(kcopy, key, strlen(key));

    char *kvalue = mem_alloc(strlen(value) + 1);
    memset(kvalue, 0, strlen(value)+1);
    if(kvalue == NULL) return -2;
    strncpy(kvalue, value, strlen(value));

    int i=0;
    for(i=0;i<inst->total;i++){
        if(inst->table[i].key == NULL){

            inst->table[i].key = kcopy;
            inst->table[i].value = kvalue;
            inst->total++;

            return 0;
        }
    }

    if(i==inst->total && i<KVS_ARRAY_SIZE){
        
        inst->table[i].key = kcopy;
        inst->table[i].value = kvalue;
        inst->total++;

    }

    return 0;

}

int kvs_array_del(kvs_array_t *inst, char *key){
/*
return < 0, error;
return = 0, success;
return > 0, no exit;
*/    
    if(inst==NULL||key==NULL) return -1;

    int i=0;
    for(i=0;i<inst->total;i++){

        if(inst->table[i].key == NULL){
            continue; 
        }
        if(strcmp(inst->table[i].key, key) == 0){

            mem_free(inst->table[i].key);
            inst->table[i].key = NULL;

            mem_free(inst->table[i].value);
            inst->table[i].value = NULL;

            if(inst->total - 1 == i){
                inst->total --;
            }

            return 0;
        }
    }
 
    return i;

}

int kvs_array_mod(kvs_array_t *inst, char *key, char *value){
/*
return < 0, error;
return = 0, success;
return > 0, no exit;
*/
    if(inst==NULL||key==NULL||value==NULL) return -1;
    if(inst->total == 0) return 1;

    int i=0;
    for(i=0;i<inst->total;i++){

        if(inst->table[i].key == NULL){
            continue; 
        }
        if(strcmp(inst->table[i].key, key) == 0){

            mem_free(inst->table[i].value);

            char *kvalue = mem_alloc(strlen(value) + 1);
            memset(kvalue, 0, strlen(value)+1);
            if(kvalue == NULL) return -2;
            strncpy(kvalue, value, strlen(value));

            inst->table[i].value = kvalue;

            return 0;
        }       

    }

    return i;

}

int kvs_array_exist(kvs_array_t *inst, char *key){
/*
return = 0, success;
return = 1, no exist;
*/
    char *str = kvs_array_get(inst, key);
    if(!str) return 1;    
    return 0;
}


static int load_snapshot(kvs_array_t *inst, const char *file_path)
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

        if(kvs_array_set(inst, key, value) != 0){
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

static int replay_request(kvs_array_t *inst, resp_request_t *request)
{
    if(request->argc == 3 && strcmp(request->argv[0], "SET") == 0){
        int ret = kvs_array_set(inst, request->argv[1], request->argv[2]);
        return ret == 1 ? 0 : ret;
    }

    if(request->argc == 2 && strcmp(request->argv[0], "DEL") == 0){
        int ret = kvs_array_del(inst, request->argv[1]);
        return ret == 1 ? 0 : ret;
    }

    if(request->argc == 3 && strcmp(request->argv[0], "MOD") == 0){
        int ret = kvs_array_mod(inst, request->argv[1], request->argv[2]);
        return ret == 1 ? 0 : ret;
    }

    return -1;
}

static int replay_resp_log(kvs_array_t *inst, const char *log_path)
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
static int kvs_array_rdb_load(kvs_array_t *inst, const char* file_path){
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

    size_t file_len = (size_t)st.st_size;

    if(file_len == 0){
        result = 0;
        goto cleanup;
    }
    size_t data_len = file_len;
    if (strcmp(g_config.CHECK_MODE, "all") == 0) {
        if (file_len < sizeof(uint32_t))
            goto cleanup;
        data_len -= sizeof(uint32_t);
    }
    //建立文件与进程虚拟内存的映射，访问内存等价读文件, 返回虚拟指针地址  参数: 内核选虚拟地址, 映射长度为文件大小, 只读, 写时复制私有映射, 文件fd, 文件偏移0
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

        if(data_len - offset < sizeof(uint32_t))
            goto cleanup;
        memcpy(&key_len, mapping + offset, sizeof(key_len));
        offset += sizeof(key_len);

        if(key_len > data_len - offset)
            goto cleanup;
        
        key = mem_alloc(key_len + 1);
        if(key == NULL) goto cleanup;
        memcpy(key, mapping + offset ,key_len);
        key[key_len] = '\0';
        offset += key_len;

        if(data_len - offset < sizeof(uint32_t))
            goto cleanup;
        
        memcpy(&value_len, mapping + offset, sizeof(value_len));
        offset += sizeof(value_len);

        if(value_len > data_len - offset)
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
        if (strcmp(g_config.CHECK_MODE, "single") == 0) {
            if (data_len - offset < sizeof(saved_crc))
                goto cleanup;
            memcpy(&saved_crc, mapping + offset, sizeof(saved_crc));
            offset += sizeof(saved_crc);
            calc_crc = (uint32_t)crc32(0, mapping + record_start,
                                       record_payload_len);
            if (calc_crc != saved_crc) {
                mem_free(key);
                mem_free(value);
                goto cleanup;
            }
        } else {
            calc_crc = (uint32_t)crc32(calc_crc,
                                       mapping + record_start,
                                       record_payload_len);
        }

        if (kvs_array_set(inst, key, value) != 0){
            mem_free(key);
            mem_free(value);
            goto cleanup;
        }
        mem_free(key);
        mem_free(value);
    }

    if (strcmp(g_config.CHECK_MODE, "all") == 0) {
        uint32_t saved_crc;
        memcpy(&saved_crc, (const char *)mapping + data_len, sizeof(saved_crc));
        if (saved_crc != calc_crc)
            goto cleanup;
    }
    result = 0;
cleanup:
    if(mapping != MAP_FAILED)
        munmap(mapping, file_len);
    if(fd>=0)
        close(fd);
    return result;
}

static int kvs_array_rdb_save(kvs_array_t *inst, const char* file_path){

    if(inst==NULL||file_path==NULL) return -1;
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
    //遍历数组
    for(int i=0; i<inst->total; i++){
        //1.对于每个kv数据,首先建立req结构体
        rdb_write_req_t *req = build_record(inst->table[i].key, inst->table[i].value, offset);
        if(req == NULL){
            close(fd);
            return -1;
        }
        //2.将堆中的结构体保存的二进制数据提交到写请求,并将结构体指针存入sqe的user_data
        if(submit_write(fd, &ring, req)!=0){
            close(fd);
            mem_free(req->buf);
            free(req);
            return -1;
        }
        offset += (off_t)req->len;
        pending++;
        //3.判断是否满足队列深度,如果满足,一次性提交队列深度数量的请求
        if(pending == KVS_PERSIST_QUEUE_DEPTH){
            if(io_uring_submit(&ring)<0){
                return -1;
            }
            while(pending>0){//循环取完成项
                struct io_uring_cqe *cqe;
                if(io_uring_wait_cqe(&ring,&cqe)<0){//取一个完成项
                    return -1;
                }
                int result = handle_write_cqe(fd, &ring, cqe);//判断是否真正完成,如果未完成,继续提交
                if(result == 0){
                    pending--;
                }else if(result < 0){
                    io_uring_cqe_seen(&ring, cqe);
                    return -1;
                }
                io_uring_cqe_seen(&ring, cqe);
            }
        }
    }
    if(pending > 0){
        if(io_uring_submit(&ring)<0){
            return -1;
        }
        while(pending>0){
            struct io_uring_cqe *cqe;
            if(io_uring_wait_cqe(&ring,&cqe)<0){
                return -1;
            }
            int result = handle_write_cqe(fd, &ring, cqe);
            if(result == 0){
                pending--;
            }else if(result < 0){
                io_uring_cqe_seen(&ring, cqe);
                return -1;
            }
            io_uring_cqe_seen(&ring, cqe);
        }        
    }
    if (strcmp(g_config.CHECK_MODE, "all") == 0) {
        off_t file_len = lseek(fd, 0, SEEK_END);
        if (file_len == (off_t)-1)
            goto save_cleanup;
        uint8_t *buf = malloc((size_t)file_len);
        if (buf == NULL)
            goto save_cleanup;
        ssize_t n = pread(fd, buf, (size_t)file_len, 0);
        if (n != file_len) {
            free(buf);
            goto save_cleanup;
        }
        uint32_t crc = (uint32_t)crc32(0L, buf, (uInt)file_len);
        free(buf);
        if (pwrite(fd, &crc, sizeof(crc), file_len) != sizeof(crc))
            goto save_cleanup;
    }
    fsync(fd);
    close(fd);
    io_uring_queue_exit(&ring);

    return 0;

save_cleanup:
    close(fd);
    io_uring_queue_exit(&ring);
    return -1;
}

//================================增量持久化================================
static int kvs_array_aof_load(kvs_array_t *inst, const char *file_path)
{
    char *log_path;
    int ret;

    if(inst == NULL || file_path == NULL){
        return -1;
    }

    log_path = file2log(file_path);
    if(log_path == NULL){
        mem_free(log_path);
        return -1;
    }

    ret = replay_resp_log(inst, log_path);

    mem_free(log_path);
    return ret;
}

static int kvs_array_aof_save(kvs_array_t *inst, const char* file_path){

    return 0;

}

int kvs_array_save(kvs_array_t *inst, const char *path){
    if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0){
        //printf("rdb_save\n");
        return kvs_array_rdb_save(inst, path);
    }

    if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0){
        //printf("aof_save\n");
        return kvs_array_aof_save(inst, path);
    }

    return -1;
}

int kvs_array_load(kvs_array_t *inst, const char *path){

    if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0){
        printf("rdb_load\n");
        return kvs_array_rdb_load(inst, path);
    }

    if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0){
        printf("aof_load\n");
        return kvs_array_aof_load(inst, path);
    }

    return -1;
}
