#include "kvs_persist.h"
#include "kvs_aof.h"
#include "kvs_rdb.h"
#include "kvstore.h"
#include "config.h"
#include "RESP2/kvs_resp.h"
#include <string.h>

/* 保留现有全局路径接口，路径的分配和释放统一由本模块负责。 */
char *file_path = NULL;
char *log_path = NULL;

int kvs_persist_init(const char *path, void *instance,
                     kvs_persist_restore_fn restore)
{
    if (!path || !instance || !restore || file_path || log_path)
        return -1;
    file_path = mem_alloc(strlen(path) + 1);
    if (!file_path) return -1;
    strcpy(file_path, path);
    log_path = kvs_aof_path(path);
    if (!log_path) goto fail;

    /* 恢复期间不启动日志线程，避免把重放操作再次写入日志。 */
    if (restore(instance, file_path) != 0) {
        fprintf(stderr, "Persistence restore failed\n");
        goto fail;
    }
    if (strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0 &&
        rdb_snapshot_fd_init(file_path) != 0)
        goto fail;
    if (strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0 &&
        kvs_aof_init(log_path) != 0)
        goto fail;
    return 0;
fail:
    kvs_persist_close();
    return -1;
}

void kvs_persist_close(void)
{
    kvs_aof_close();
    rdb_snapshot_fd_destroy();
    mem_free(file_path);
    mem_free(log_path);
    file_path = NULL;
    log_path = NULL;
}

int kvs_persist_record(resp_request_t *request)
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
        ret = kvs_aof_append(request->raw, request->raw_len);
        for (int i = 0; i < request->argc; i++)
            request->argv[i][request->argv_len[i]] = '\0';
        return ret;
    }

    /* 非网络来源没有原始字节流，保留编码路径作为兼容兜底。 */
    ret = resp_encode_stream(request, &encoded, &encoded_len);
    if (ret == 0)
        ret = kvs_aof_append(encoded, encoded_len);
    if (encoded != NULL)
        mem_free(encoded);
    return ret;
}

