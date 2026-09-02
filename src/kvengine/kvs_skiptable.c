#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdint.h>
#include <time.h>
#include <sys/stat.h>
#include "../kvstore.h"
#include "../kvs_wal.h"
#include "../RESP2/kvs_resp.h"
#include "kvs_engine.h"
#include <zlib.h>

#if ENABLE_SKIPTABLE
#if 0
#define MAX_LEVEL 20

typedef struct st_node_s{
    char *key;
    char *value;
    struct st_node_s *next[MAX_LEVEL];
}kvs_st_node_t;

typedef struct skiptable_s{
    kvs_st_node_t *sentinel_node;
    int current_max_level;
}kvs_skiptable_t;
#endif

kvs_skiptable_t global_skiptable;

kvs_st_node_t *sentinel_init(void)
{
    kvs_st_node_t *node = calloc(1, sizeof(kvs_st_node_t));
    if (node == NULL) {
        return NULL;
    }

    node->key = NULL;
    node->value = NULL;

    return node;
}

kvs_st_node_t* node_init(char*key, char*value){
    if(key==NULL||value==NULL) return NULL;

    kvs_st_node_t *node = malloc(sizeof(kvs_st_node_t));
    if(node==NULL) return NULL;
    memset(node, 0, sizeof(kvs_st_node_t));

    char *copyk = malloc(strlen(key)+1);
    if(copyk==NULL) {
        free(node);
        return NULL;
    }
    strcpy(copyk, key);

    char *copyv = malloc(strlen(value)+1);
    if(copyv==NULL){
        free(copyk);
        free(node);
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

int kvs_st_create(kvs_skiptable_t *inst, char* file_path){
    if(inst == NULL) return -1;

    if(access(file_path, F_OK) == 0){
        int ret = kvs_st_load(inst, file_path);
        return 0;
    }

    int ret = kvs_st_init(inst);
    if(ret!=0) return -1;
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
        free(node->key);
        free(node->value);
        free(node);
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

    kvs_st_node_t *node = inst->sentinel_node;
    while (node != NULL) {
        kvs_st_node_t *next = node->next[0];
        free(node->key);
        free(node->value);
        free(node);
        node = next;
    }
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
    free(target->key);
    free(target->value);
    free(target);
    return 0;
}

int kvs_st_mod(kvs_skiptable_t *inst, char *key, char *value){
    
    if(inst==NULL||key==NULL||value==NULL) return -1;

    kvs_st_node_t *node = st_search(inst, key);
    if(node==NULL) return 1;

    char *new_value = malloc(strlen(value) + 1);
    if (new_value == NULL) return -1;
    strcpy(new_value, value);
    free(node->value);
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
    FILE *fp;
    char *buf;
    long file_len;
    size_t offset = 0;

    if(log_path == NULL || access(log_path, F_OK) != 0)
        return 0;

    fp = fopen(log_path, "rb");
    if(fp == NULL) return -1;

    if(fseek(fp, 0, SEEK_END) != 0){
        fclose(fp);
        return -1;
    }
    file_len = ftell(fp);
    if(file_len < 0){
        fclose(fp);
        return -1;
    }
    rewind(fp);

    if(file_len == 0){
        fclose(fp);
        return 0;
    }

    buf = malloc((size_t)file_len);
    if(buf == NULL){
        fclose(fp);
        return -1;
    }

    if(fread(buf, 1, (size_t)file_len, fp) != (size_t)file_len){
        free(buf);
        fclose(fp);
        return -1;
    }
    fclose(fp);

    while(offset < (size_t)file_len){
        resp_request_t request = {0};
        size_t consumed = 0;
        int ret = resp_decode_request(buf + offset,
                                      (size_t)file_len - offset,
                                      &request, &consumed);

        if(ret != RESP_COMPLETE || consumed == 0){
            resp_request_free(&request);
            free(buf);
            return -1;
        }

        ret = replay_request(inst, &request);
        offset += consumed;
        resp_request_free(&request);

        if(ret != 0){
            free(buf);
            return -1;
        }
    }

    free(buf);
    return 0;
}

static int load_snapshot_and_logs(kvs_skiptable_t *inst, char *file_path)
{
    char *log_path;
    char *tmplog_path;
    int ret;

    if(inst == NULL || file_path == NULL) return -1;
    if(kvs_st_init(inst) != 0) return -1;

    ret = load_snapshot(inst, file_path);
    if(ret != 0) return -1;

    log_path = file2log(file_path);
    tmplog_path = file2tmplog(file_path);
    if(log_path == NULL || tmplog_path == NULL){
        if(log_path != NULL) mem_free(log_path);
        if(tmplog_path != NULL) mem_free(tmplog_path);
        return -1;
    }

    ret = replay_resp_log(inst, log_path);
    if(ret == 0)
        ret = replay_resp_log(inst, tmplog_path);

    mem_free(log_path);
    mem_free(tmplog_path);
    return ret;
}

//全量持久化
#if FULL_SYNC
int kvs_st_load(kvs_skiptable_t *inst, const char* file_path){
    if(inst==NULL||file_path==NULL) return -1;
    
    FILE *fp = fopen(file_path, "rb");
    for(;;){
        uint32_t key_len, value_len;
        size_t ret = fread(&key_len, sizeof(uint32_t), 1, fp);
        if(ret == 0){
            break;
        }
        
        char *key = malloc(key_len + 1);
        if(key == NULL){
            fclose(fp);
            return -1;
        }
        ret = fread(key, 1, key_len, fp);
        if(ret != key_len){
            free(key);
            fclose(fp);
            return -1;
        }
        key[key_len] = '\0';

        ret = fread(&value_len, sizeof(uint32_t), 1, fp);
        if(ret == 0){
            free(key);
            fclose(fp);
            return -1;           
        }
        char *value = malloc(value_len + 1);
        if(value == NULL){
            free(key);
            fclose(fp);
            return -1;
        }
        ret = fread(value, 1, value_len, fp);
        if(ret != value_len){
            free(key);
            free(value);
            fclose(fp);
            return -1;        
        }
        value[value_len] = '\0';
        //=======================crc校验逻辑开始=======================
        uLong saved_crc;
        ret = fread(&saved_crc, sizeof(uLong), 1, fp);
        if(ret != 1){ // 读不到crc，文件截断损坏
                    free(key);
                    free(value);
                    fclose(fp);
                    return -1;
        }  
        uLong calc_crc = crc32(0, Z_NULL, 0);
        calc_crc = crc32(calc_crc, (Bytef *)&key_len, sizeof(uint32_t));
        calc_crc = crc32(calc_crc, (const Bytef *)key, key_len);
        calc_crc = crc32(calc_crc, (Bytef *)&value_len, sizeof(uint32_t));
        calc_crc = crc32(calc_crc, (const Bytef *)value, value_len);   
        if(calc_crc != saved_crc){
                    printf("crc check failed! record corrupted\n");
                    free(key);
                    free(value);
                    fclose(fp);
                    return -1;
        }   
        //=======================crc校验逻辑结束=======================
        ret = kvs_st_set(inst, key, value);
        free(key);
        free(value);
        if(ret != 0){
            fclose(fp);
            return -1;
        }
    }
    fclose(fp);
    return 0;
}

int kvs_st_save(kvs_skiptable_t *inst, char* file_path){

    if(inst==NULL||file_path==NULL) return -1;

    FILE *fp = fopen(file_path, "wb");
    if(fp==NULL){
        printf("fopen failed");
        return -1;
    }

    kvs_st_node_t *p = inst->sentinel_node;

    if(p==NULL){
        fclose(fp);
        printf("list no exist\n");
        return -1;
    }
    while(p->next[0]!=NULL){
        uint32_t key_len = strlen(p->next[0]->key);
        uint32_t value_len = strlen(p->next[0]->value);
        uLong rec_crc = crc32(0, Z_NULL, 0);

        int ret = fwrite(&key_len, sizeof(uint32_t), 1, fp);
        rec_crc = crc32(rec_crc, (Bytef *)&key_len, sizeof(uint32_t));
        if(ret != 1){
            fclose(fp);
            return -1;
        }
        ret = fwrite(p->next[0]->key, 1, key_len, fp);
        rec_crc = crc32(rec_crc, (const Bytef *)p->next[0]->key, key_len);
        if(ret != key_len){
            fclose(fp);
            return -1;
        }
        ret = fwrite(&value_len, sizeof(uint32_t), 1, fp);
        rec_crc = crc32(rec_crc, (Bytef *)&value_len, sizeof(uint32_t));
        if(ret != 1){
            fclose(fp);
            return -1;
        }
        ret = fwrite(p->next[0]->value, 1, value_len, fp);
        rec_crc = crc32(rec_crc, (const Bytef *)p->next[0]->value, value_len);
        if(ret != value_len){
            fclose(fp);
            return -1;
        }
        ret = fwrite(&rec_crc, sizeof(uLong), 1, fp);
        if(ret != 1){
                    fclose(fp);
                    return -1;
        }
        p=p->next[0];
    }
    int ret = fflush(fp);
    if(ret!=0){
        fclose(fp);
        printf("fflush failed\n");
        return -1;
    }
    fclose(fp);
    return 0;
}

#endif

#if DELTA_SYNC
int kvs_st_load(kvs_skiptable_t *inst, char *file_path)
{
    return load_snapshot_and_logs(inst, file_path);
}

int kvs_st_save(kvs_skiptable_t *inst, char* file_path){

    if(inst==NULL||file_path==NULL) return -1;

    char *log_path = file2log(file_path);

    if(log_path == NULL||access(log_path, F_OK) != 0) {
        return -1;
    }

    FILE *log = fopen(log_path, "r+");
    long lines = 0;
    int ch;
    while ((ch = fgetc(log)) != EOF)
    {
        if (ch == '\n')
            lines++;
    }
    fclose(log);
    if(lines <= 0){
        return 0;
    }else{
        FILE *fp = fopen(file_path, "w+");
        if(fp==NULL){
            printf("fopen failed");
            return -1;
        }

        kvs_st_node_t *p = inst->sentinel_node;
        if(p==NULL){
            fclose(fp);
            printf("list no exist\n");
            return -1;
        }
        while(p->next[0]!=NULL){
            fprintf(fp, "%s,%s\r\n", p->next[0]->key, p->next[0]->value);
            p=p->next[0];
        }
        int ret = fflush(fp);
        if(ret!=0){
            fclose(fp);
            printf("fflush failed\n");
            return -1;
        }
        log = fopen(log_path, "w");
        if (log == NULL)
        {
            perror("fopen failed");
            return -1;
        }
        fclose(log);
        fclose(fp);
        return 0;
    }

}
#endif







#if 0
int main(int argc, char*argv[]){

    srand((unsigned int)time(NULL));

    int ret = st_create(&global_skiptable);

    if(ret!=0){
        printf("st_create");
        return -1;
    }
    char *key="hjz";
    char *value="187";
    kvs_st_node_t *node= st_get(&global_skiptable,key);
    if(node==NULL){
        printf("1.st_get->PASS\n");
    }

    ret = st_set(&global_skiptable,key,value);
    if(ret==0){
    printf("2.st_set->PASS\n");
    }   
    node= st_get(&global_skiptable,key);
    if(strcmp(node->key, key) == 0){
        printf("3.value:%s, st_get->PASS\n",node->value);
    }


    return 0;



}
#endif

#endif
