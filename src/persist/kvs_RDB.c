#include <string.h>
#include <stdio.h>
#include "config.h"
#include "./kvstore.h"
#include "kvs_pers.h"
#include "./kvs_wal.h"

int load_file(char *kvs_path){
    if(file_path == NULL) return -1;
    int ret;
    if(strcmp(g_config.ENGINE, "skiptable")==0){
        ret = kvs_st_create(&global_skiptable, kvs_path);
    }
    if(ret == 0){
        if(file_path != NULL){
            mem_free(file_path);
        }
        file_path = mem_alloc(strlen(kvs_path)+1);
        strcpy(file_path, kvs_path);
        printf("%s\n", file_path);
        if(file_path==NULL){
            printf("File_path error!\n");
            return -1;
        }
        mem_free(tmplog_path);
        mem_free(log_path);
        tmplog_path = file2tmplog(file_path);
        log_path = file2log(file_path);
        FILE *fp = fopen(tmplog_path, "w");
        if(fp){
            fclose(fp);
        }
    }
    return 0;
}