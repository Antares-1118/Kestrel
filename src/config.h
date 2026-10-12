#ifndef CONFIG_H
#define CONFIG_H

typedef struct{

    char server_ip[64];
    int port;
    int m2s_port;
    int full_sync_port;
    char log_level[16];
    char file_path[256];
    char ROLE[16];
    char PERSISTENCE_MODE[8];
    char ENGINE[16];
    char CHECK_MODE[8];
    char REPLICATION_MODE[16];
    char FULL_SYNC_MODE[16];
    
}AppConfig;

extern AppConfig g_config;

int config_load(const char *filename, AppConfig *config);
void config_init(AppConfig *config);

#endif
