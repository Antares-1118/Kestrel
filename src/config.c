#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <ctype.h>
#include <errno.h>
#include "config.h"

AppConfig g_config;

char* rtrim(char *s)
{
    if (s == NULL) return NULL;
    size_t len = strlen(s);
    while (len > 0 && isspace((unsigned char)s[len-1]))
    {
        len--;
    }
    s[len] = '\0';
    return s;
}

char* ltrim(char *s)
{
    if (s == NULL) return NULL;
    char *p = s;
    // 跳过开头所有空白
    while (*p != '\0' && isspace((unsigned char)*p))
    {
        p++;
    }
    // 原地移动字符串，把p复制到s起始位置
    memmove(s, p, strlen(p)+1);
    return s;
}

char* trim(char *s)
{
    rtrim(s);
    ltrim(s);
    return s;
}

int config_load(const char *cfg_name, AppConfig *config)//加载配置文件
{
    FILE *fp = fopen(cfg_name, "r");
    if(fp == NULL){
        perror("open config");
        return -1;
    }

    char line[512];
    while(fgets(line, sizeof(line), fp)){
        line[strcspn(line, "\r\n")] = '\0';

        if(line[0] == ' ' || line[0] == '#' || line[0] == ';' || line[0] == '['){
            continue;
        }

        char *equal = strchr(line, '=');
        if(equal == NULL) continue;
     
        *equal = '\0';

        char *key = line;
        char *value = equal + 1;

        key = trim(key);
        value = trim(value);

        if (!strcmp(key, "vector_metric")) {
            if (strcmp(value, "l2") && strcmp(value, "ip") && strcmp(value, "cosine")) {
                fprintf(stderr, "invalid vector_metric: %s\n", value);
                fclose(fp);
                return -1;
            }
            snprintf(config->vector_metric, sizeof(config->vector_metric), "%s", value);
        }
        struct { const char *name; int *target; long min, max; } vector_options[] = {
            {"vector_enabled", &config->vector_enabled, 0, 1},
            {"vector_dim", &config->vector_dim, 1, 1021},
            {"vector_capacity", &config->vector_capacity, 1, 10000000},
            {"vector_m", &config->vector_m, 2, 128},
            {"vector_ef_construction", &config->vector_ef_construction, 1, 2147483647},
            {"vector_ef_search", &config->vector_ef_search, 1, 2147483647},
        };
        for (size_t i = 0; i < sizeof(vector_options) / sizeof(vector_options[0]); ++i) {
            if (strcmp(key, vector_options[i].name)) continue;
            char *end;
            errno = 0;
            long n = strtol(value, &end, 10);
            if (errno || end == value || *end || n < vector_options[i].min || n > vector_options[i].max) {
                fprintf(stderr, "invalid %s: %s\n", key, value);
                fclose(fp);
                return -1;
            }
            *vector_options[i].target = (int)n;
        }

        if(strcmp(key, "port") == 0){
            config->port = (int)strtol(value, NULL, 10);
        }
        if (!strcmp(key, "slave_host"))
            snprintf(config->slave_host, sizeof(config->slave_host), "%s", value);
        if(strcmp(key, "save_debug") == 0){
            if (strcmp(value, "0") && strcmp(value, "1")) {
                fprintf(stderr, "save_debug must be 0 or 1\n");
                fclose(fp);
                return -1;
            }
            config->save_debug = value[0] == '1';
        }
        if(strcmp(key, "log_level") == 0){
            snprintf(config->log_level, sizeof(config->log_level), "%s", value);
        }
        if(strcmp(key, "file_path") == 0){
            snprintf(config->file_path, sizeof(config->file_path), "%s", value);
        }
        if(strcmp(key, "PERSISTENCE_MODE") == 0){
            snprintf(config->PERSISTENCE_MODE, sizeof(config->PERSISTENCE_MODE), "%s", value);
        }
        if(strcmp(key, "ENGINE") == 0){
            snprintf(config->ENGINE, sizeof(config->ENGINE), "%s", value);
        }
        if(strcmp(key, "CHECK_MODE") == 0){
            snprintf(config->CHECK_MODE, sizeof(config->CHECK_MODE), "%s", value);
        }
        if(strcmp(key, "role") == 0)
            snprintf(config->role, sizeof(config->role), "%s", value);
        if(strcmp(key, "master_host") == 0)
            snprintf(config->master_host, sizeof(config->master_host), "%s", value);
        if(strcmp(key, "sync_transport") == 0)
            snprintf(config->sync_transport, sizeof(config->sync_transport), "%s", value);
        if(strcmp(key, "replication_mode") == 0)
            snprintf(config->replication_mode, sizeof(config->replication_mode), "%s", value);
    }

    fclose(fp);

    return 0;

}

void config_init(AppConfig *config){

    strcpy(config->slave_host, "127.0.0.1");
    config->save_debug = 0;
    config->vector_enabled = 1;
    config->vector_dim = 128;
    config->vector_capacity = 100000;
    config->vector_m = 16;
    config->vector_ef_construction = 200;
    config->vector_ef_search = 200;
    strcpy(config->vector_metric, "cosine");

    config->port = 2000;
    strcpy(config->log_level, "WARN");
    strcpy(config->file_path, "kvs_file");
    strcpy(config->PERSISTENCE_MODE, "RDB");
    strcpy(config->ENGINE, "skiptable");
    strcpy(config->CHECK_MODE, "single");
    strcpy(config->role, "master");
    strcpy(config->master_host, "127.0.0.1");
    strcpy(config->sync_transport, "sendfile");
    strcpy(config->replication_mode, "network");
}
