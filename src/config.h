#ifndef CONFIG_H
#define CONFIG_H

typedef struct{

    int port;
    char log_level[16];
    char file_path[256];
    char PERSISTENCE_MODE[8];
    char ENGINE[16];
    char CHECK_MODE[8];
    char role[16];
    char master_host[64];
    char sync_transport[16];
    char replication_mode[16];
    int replication_port;
    char slave_host[64];
    int save_debug;
    
}AppConfig;

extern AppConfig g_config;

int config_load(const char *filename, AppConfig *config);
void config_init(AppConfig *config);

#endif
