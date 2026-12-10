#include "kvs_persist.h"
#include "kvs_aof.h"
#include "kvs_rdb.h"
#include "kvstore.h"
#include "config.h"
#include "RESP2/kvs_resp.h"
#include <string.h>
#include <strings.h>
#include <errno.h>
#include <limits.h>
#include <sys/stat.h>
#include <sys/mman.h>
#include "kvengine/kvs_hnsw.h"

static kvs_aof_writer_t *vector_writer;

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
    kvs_aof_writer_destroy(vector_writer);
    vector_writer = NULL;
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


/* 向量日志独立于主引擎日志，格式同为 RESP + CRC32。 */
int kvs_vector_persist_init(const char *path)
{
    char vector_log[sizeof(g_config.file_path) + 32];
    int n = snprintf(vector_log, sizeof(vector_log), "%s.vector.log", path);
    if (n < 0 || (size_t)n >= sizeof(vector_log)) return -1;
    if (strcmp(g_config.PERSISTENCE_MODE, "AOF") || !g_config.vector_enabled) return 0; //检查是否为AOF模式且启用了向量引擎
    FILE *fp = fopen(vector_log, "rb");                                                 //打开已有日志
    if (fp) {
        int fd = fileno(fp);
        struct stat st;
        if (fstat(fd, &st) != 0 || st.st_size < 0) { fclose(fp); return -1; }
        size_t len = (size_t)st.st_size, offset = 0;
        void *mapping = len ? mmap(NULL, len, PROT_READ, MAP_PRIVATE, fd, 0) : NULL;    //mmap 映射文件
        if (len && mapping == MAP_FAILED) { fclose(fp); return -1; }
        int failed = 0;
        while (offset < len) {                                                          //逐条解析并重放 RESP
            resp_request_t req = {0};
            size_t consumed = 0;
            char *reply = NULL;
            size_t reply_len = 0;
            const char *data = (const char *)mapping + offset;
            int ret = resp_decode_request(data, len - offset, &req, &consumed);          //解析RESP
            uint32_t saved_crc;
            if (ret != RESP_COMPLETE || !consumed || consumed > UINT_MAX ||
                len - offset - consumed < sizeof(saved_crc)) {
                resp_request_free(&req); failed = 1; break;
            }
            memcpy(&saved_crc, data + consumed, sizeof(saved_crc));
            //校验命令后的 CRC32 ,并检查是否为允许持久化的向量命令, 随后调用 kvs_vector_command() 重放
            if (saved_crc != (uint32_t)crc32(0, (const Bytef *)data, (uInt)consumed) ||
                !kvs_vector_persist_command(req.argv[0])) {
                resp_request_free(&req); failed = 1; break;
            }
            ret = kvs_vector_command(req.argc, req.argv, req.argv_len, 0, NULL, &reply, &reply_len);
            failed = ret != 1 || reply_len != 5 || memcmp(reply, "+OK\r\n", 5);
            kvs_hnsw_free(reply);
            resp_request_free(&req);
            if (failed) break;
            offset += consumed + sizeof(saved_crc);
        }
        if (len) munmap(mapping, len);
        fclose(fp);
        if (failed) return -1;
    } else if (errno != ENOENT) return -1;
    vector_writer = kvs_aof_writer_open(vector_log);
    return vector_writer ? 0 : -1;
}

int kvs_vector_persist_command(const char *cmd)
{
    return !strcasecmp(cmd, "VADD") || !strcasecmp(cmd, "VDEL") ||
           !strcasecmp(cmd, "VCREATE") || !strcasecmp(cmd, "VEF");
}

int kvs_vector_persist_record(resp_request_t *request)
{
    if (strcmp(g_config.PERSISTENCE_MODE, "AOF")) return 0;
    if (!vector_writer) return -1;
    char *encoded = NULL;
    size_t len = 0;
    int ret = resp_encode_stream(request, &encoded, &len);                  //写成功后重新编码命令
    if (!ret) ret = kvs_aof_writer_append(vector_writer, encoded, len);     //调用刷盘线程
    mem_free(encoded);
    return ret;
}
