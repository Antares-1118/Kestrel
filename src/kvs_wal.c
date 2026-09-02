#include <stdio.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include "kvstore.h"
#include "kvs_wal.h"

char *file2tmplog(const char *path){
    //拷贝副本接收kv文件路径
    size_t path_len = strlen(path);
    char *copy = mem_alloc(path_len + 1);
    if (!copy) return NULL;
    strcpy(copy, path);
    //获取kv文件名
    char *prefix = strrchr(copy, '.');
    if (prefix != NULL) {
        *prefix = '\0'; 
    }
    //
    size_t res_len = strlen(copy);
    char *result = mem_alloc(res_len + 9);
    sprintf(result, "%s_tmp.log", copy);
    mem_free(copy);
    return result;
}

char *file2log(const char *path){
    //拷贝副本接收kv文件路径
    size_t path_len = strlen(path);
    char *copy = mem_alloc(path_len + 1);
    if (!copy) return NULL;
    strcpy(copy, path);
    //获取kv文件名
    char *prefix = strrchr(copy, '.');
    if (prefix != NULL) {
        *prefix = '\0'; 
    }
    //
    size_t res_len = strlen(copy);
    char *result = mem_alloc(res_len + 5);
    sprintf(result, "%s.log", copy);
    mem_free(copy);
    return result;
}

char *get_filename(const char *path){
    char *p = strrchr(path, '/');
    if (p == NULL)
        return (char *)path;
    char *token = strtok(p, ".");
    return token;
}

int wal_dir_has_file(char *wal_name){
    char buf[256] = {0};
    sprintf(buf, "wal/%s", wal_name);  
    if (access(buf, F_OK) == 0)
        return 1;
    return 0;
}

char* init_wal(char* file_path){

    char *log_path = file2log(file_path);
    if(log_path==NULL) return NULL;
    
    FILE *log = fopen(log_path, "w");
    if(log==NULL) return NULL;

    fclose(log);

    return log_path;
}

char *get_wal(char *log_name){
    if(log_name==NULL) return NULL;

    int ret = wal_dir_has_file(log_name);
    if(ret == 1){//查找成功
        char *log_path = mem_alloc(256);
        sprintf(log_path, "wal/%s.log", log_name);
        return log_path;
    }else{
        char *log_path = init_wal(log_name);
        return log_path;
    }
}

int wal_write(const char *log_path, const char *buf, size_t len){
      if (log_path == NULL || buf == NULL)
          return -1;

      FILE *fp = fopen(log_path, "ab");
      if (fp == NULL)
          return -1;

      size_t written = fwrite(buf, 1, len, fp);

      if (fclose(fp) != 0)
          return -1;

      return written == len ? 0 : -1;
}

int wal_close(FILE *fp){
    fclose(fp);
}

int wal_copy(char *log_path, char *tmplog_path){
    if(log_path==NULL||tmplog_path==NULL) return -1;
    FILE *log = fopen(log_path, "a");
    if(log == NULL) return -1;
    FILE *tmplog = fopen(tmplog_path, "r");
    if(tmplog == NULL) return -1;

    char buf[128];
    while( fgets(buf, 128, tmplog)!=NULL){
        fputs(buf, log);
    }
    fclose(log);
    fclose(tmplog);
    
    return 0;
}