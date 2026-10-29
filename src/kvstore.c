#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "kvstore.h"
#include "replication/kvs_replication.h"
#include "RESP2/kvs_resp.h"
#include "kvs_wal.h"
#include <sys/socket.h>
#include <sys/types.h>
#include "config.h"
#include "./persist/kvs_pers.h"
#include "kvs_sync.h"

extern int config_load(const char *filename, AppConfig *config);
extern void config_init(AppConfig *config);

char *file_path = NULL;
char *log_path = NULL;


extern kvs_array_t global_array;

extern kvs_rbtree_t global_rbtree;

extern kvs_hash_t global_hash;

extern kvs_skiptable_t global_skiptable;

extern int mem_track();

int kvs_identify_command(const char *name, size_t length)
{
    if (name == NULL)
        return KVS_CMD_COUNT;

    switch (length) {
    case 3:
        switch (name[0]) {
        case 'S':
            if (memcmp(name, "SET", 3) == 0) return KVS_CMD_SET;
            break;
        case 'G':
            if (memcmp(name, "GET", 3) == 0) return KVS_CMD_GET;
            break;
        case 'D':
            if (memcmp(name, "DEL", 3) == 0) return KVS_CMD_DEL;
            break;
        case 'M':
            if (memcmp(name, "MOD", 3) == 0) return KVS_CMD_MOD;
            break;
        default:
            break;
        }
        break;
    case 4:
        if (name[0] == 'S' && memcmp(name, "SAVE", 4) == 0)
            return KVS_CMD_SAVE;
        if (name[0] == 'E' && memcmp(name, "ECHO", 4) == 0)
            return KVS_CMD_ECHO;
        break;
    case 5:
        if (name[0] == 'E' && memcmp(name, "EXIST", 5) == 0)
            return KVS_CMD_EXIST;
        break;
    default:
        break;
    }

    return KVS_CMD_COUNT;
}

typedef struct {
    int (*create)(void *instance, const char *path);
    void (*destroy)(void *instance);
    int (*set)(void *instance, char *key, char *value);
    char *(*get)(void *instance, char *key);
    int (*del)(void *instance, char *key);
    int (*mod)(void *instance, char *key, char *value);
    int (*exist)(void *instance, char *key);
    int (*save)(void *instance, const char *path);
} kvs_engine_ops_t;

typedef struct {
    const char *name;
    void *instance;
    size_t instance_size;
    const kvs_engine_ops_t *ops;
} kvs_engine_t;

#define DEFINE_ENGINE_ADAPTERS(tag, type, create_fn, destroy_fn, set_fn,      \
                               get_fn, del_fn, mod_fn, exist_fn, save_fn)     \
    static int tag##_create(void *p, const char *path)                        \
    { return create_fn((type *)p, path); }                                    \
    static void tag##_destroy(void *p)                                        \
    { (void)destroy_fn((type *)p); }                                          \
    static int tag##_set(void *p, char *key, char *value)                     \
    { return set_fn((type *)p, key, value); }                                 \
    static char *tag##_get(void *p, char *key)                                \
    { return get_fn((type *)p, key); }                                        \
    static int tag##_del(void *p, char *key)                                  \
    { return del_fn((type *)p, key); }                                        \
    static int tag##_mod(void *p, char *key, char *value)                     \
    { return mod_fn((type *)p, key, value); }                                 \
    static int tag##_exist(void *p, char *key)                                \
    { return exist_fn((type *)p, key); }                                      \
    static int tag##_save(void *p, const char *path)                          \
    { return save_fn((type *)p, path); }                                      \
    static const kvs_engine_ops_t tag##_ops = {                               \
        .create = tag##_create, .destroy = tag##_destroy,                     \
        .set = tag##_set, .get = tag##_get, .del = tag##_del,                 \
        .mod = tag##_mod, .exist = tag##_exist, .save = tag##_save,           \
    }

DEFINE_ENGINE_ADAPTERS(array, kvs_array_t, kvs_array_create,
                       kvs_array_destroy, kvs_array_set, kvs_array_get,
                       kvs_array_del, kvs_array_mod, kvs_array_exist,
                       kvs_array_save);
DEFINE_ENGINE_ADAPTERS(rbtree, kvs_rbtree_t, kvs_rbtree_create,
                       kvs_rbtree_destroy, kvs_rbtree_set, kvs_rbtree_get,
                       kvs_rbtree_del, kvs_rbtree_mod, kvs_rbtree_exist,
                       kvs_rbtree_save);
DEFINE_ENGINE_ADAPTERS(hash, kvs_hash_t, kvs_hash_create,
                       kvs_hash_destroy, kvs_hash_set, kvs_hash_get,
                       kvs_hash_delete, kvs_hash_mod, kvs_hash_exist,
                       kvs_hash_save);
DEFINE_ENGINE_ADAPTERS(skiptable, kvs_skiptable_t, kvs_st_create,
                       kvs_st_destory, kvs_st_set, kvs_st_get,
                       kvs_st_delete, kvs_st_mod, kvs_st_exist,
                       kvs_st_save);

static const kvs_engine_t engines[] = {
    {"ARRAY", &global_array, sizeof(global_array), &array_ops},
    {"RBTREE", &global_rbtree, sizeof(global_rbtree), &rbtree_ops},
    {"HASH", &global_hash, sizeof(global_hash), &hash_ops},
    {"SKIPTABLE", &global_skiptable, sizeof(global_skiptable), &skiptable_ops},
};

static kvs_engine_t active_engine;

static pid_t bgsave_pid = -1;
static char bgsave_status_path[PATH_MAX];
static char bgsave_status_temp_path[PATH_MAX];

static uint64_t timespec_to_ns(const struct timespec *value)
{
    return (uint64_t)value->tv_sec * UINT64_C(1000000000) +
           (uint64_t)value->tv_nsec;
}

static int write_bgsave_status(const char *status)
{
    size_t length = strlen(status);
    size_t written = 0;
    int fd;

    fd = open(bgsave_status_temp_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return -1;
    while (written < length) {
        ssize_t result = write(fd, status + written, length - written);
        if (result < 0 && errno == EINTR)
            continue;
        if (result <= 0) {
            close(fd);
            unlink(bgsave_status_temp_path);
            return -1;
        }
        written += (size_t)result;
    }
    if (close(fd) != 0 ||
        rename(bgsave_status_temp_path, bgsave_status_path) != 0) {
        unlink(bgsave_status_temp_path);
        return -1;
    }
    return 0;
}

static void reap_bgsave(void)
{
    int status;
    pid_t pid;

    if (bgsave_pid <= 0)//无已有的子进程
        return;

    pid = waitpid(bgsave_pid, &status, WNOHANG);//回收,非阻塞式
    if (pid != bgsave_pid)
        return;

    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {//子进程非正常退出或退出码非0,bgsave失败
        (void)write_bgsave_status("FAILED\n");
        fprintf(stderr, "Background save failed\n");
    }
    bgsave_pid = -1;
}

static int start_bgsave(void)
{
    pid_t pid;
    int length;

    reap_bgsave();//回收已有结束的子进程
    if (bgsave_pid > 0)//已有子进程正在SAVE
        return 1;
    if (active_engine.ops == NULL || file_path == NULL)
        return -1;
    if (strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0 &&
        rdb_snapshot_fd_init(file_path) != 0)
        return -1;

    length = snprintf(bgsave_status_path, sizeof(bgsave_status_path),//准备状态文件
                      "%s.bgsave.status", file_path);
    if (length < 0 || (size_t)length >= sizeof(bgsave_status_path))
        return -1;
    length = snprintf(bgsave_status_temp_path,
                      sizeof(bgsave_status_temp_path), "%s.tmp",
                      bgsave_status_path);//准备状态更新文件
    if (length < 0 || (size_t)length >= sizeof(bgsave_status_temp_path))
        return -1;
    if (write_bgsave_status("RUNNING\n") != 0)
        return -1;

    pid = fork();
    if (pid < 0) {
        (void)write_bgsave_status("FAILED\n");
        return -1;
    }
    if (pid == 0) {
        struct timespec start_time;
        struct timespec finish_time;
        const rdb_save_metrics_t *metrics;
        char status[512];
        int result;

        rdb_save_metrics_reset();
        if (clock_gettime(CLOCK_MONOTONIC, &start_time) != 0)
            result = -1;
        else
            result = active_engine.ops->save(active_engine.instance,
                                             file_path);
        if (result == 0) {
            int length;

            if (clock_gettime(CLOCK_MONOTONIC, &finish_time) != 0)
                result = -1;
            metrics = rdb_save_metrics_get();
            length = snprintf(status, sizeof(status),
                              "SAVED %" PRIu64 " %" PRIu64
                              " %" PRIu64 " %" PRIu64 " %" PRIu64
                              " %" PRIu64 " %" PRIu64 " %" PRIu64
                              " %" PRIu64 " %" PRIu64 " %" PRIu64
                              " %" PRIu64 " %" PRIu64 " %" PRIu64
                              " %" PRIu64 "\n",
                              timespec_to_ns(&start_time),
                              timespec_to_ns(&finish_time),
                              metrics->open_ns,
                              metrics->writer_init_ns,
                              metrics->writer_setup_ns,
                              metrics->buffer_alloc_ns,
                              metrics->ring_init_ns,
                              metrics->crc_init_ns,
                              metrics->serialize_ns,
                              metrics->io_wait_ns,
                              metrics->buffer_wait_ns,
                              metrics->fdatasync_ns,
                              metrics->rename_ns,
                              metrics->writer_destroy_ns,
                              metrics->close_ns);
            if (result == 0 &&
                (length < 0 || (size_t)length >= sizeof(status) ||
                 write_bgsave_status(status) != 0))
                result = -1;
        }
        if (result != 0)
            (void)write_bgsave_status("FAILED\n");
        _exit(result == 0 ? 0 : 1);
    }

    bgsave_pid = pid;
    return 0;
}

static int select_engine(const char *name)
{
    for (size_t i = 0; i < sizeof(engines) / sizeof(engines[0]); i++) {
        if (strcmp(name, engines[i].name) == 0) {
            active_engine = engines[i];
            return 0;
        }
    }
    return -1;
}

int init_kvengine(void){
	if (select_engine(g_config.ENGINE) != 0) {
		printf("Error engine type\n");
		return -1;
	}

    //===================日志初始化==========================
    if(file_path != NULL){
        mem_free(file_path);
    }
    file_path = mem_alloc(strlen(g_config.file_path)+1);
    if(file_path==NULL){
        printf("File_path error!\n");
        return -1;
    }
    strcpy(file_path, g_config.file_path);
    mem_free(log_path);
    log_path = file2log(file_path);
    if (log_path == NULL) {
        printf("WAL path init failed\n");
        return -1;
    }
    //===================日志初始化结束==========================

    memset(active_engine.instance, 0, active_engine.instance_size);
    if (active_engine.ops->create(active_engine.instance, file_path) != 0) {
        printf("File load failed: load_file\n");
        return -1;
    }

    if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0 &&
       rdb_snapshot_fd_init(file_path) != 0){
        printf("RDB file open failed\n");
        return -1;
    }

    if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0 &&
       wal_init(log_path) != 0){
        printf("WAL file open failed\n");
        return -1;
    }

    return 0;
}

void dest_kvengine(void){

    wal_destroy();
    rdb_snapshot_fd_destroy();
    if (active_engine.ops != NULL)
        active_engine.ops->destroy(active_engine.instance);
    if (file_path != NULL)
        mem_free(file_path);
    if (log_path != NULL)
        mem_free(log_path);
    file_path = NULL;
    log_path = NULL;
    memset(&active_engine, 0, sizeof(active_engine));
}


static int set_response(response_buffer_t *response, const char *format, ...)
{
    va_list args;
    va_list copy;
    int length;

    if (response == NULL || format == NULL)
        return -1;

    va_start(args, format);
    va_copy(copy, args);
    length = vsnprintf(response->data, response->capacity, format, copy);
    va_end(copy);
    if (length < 0) {
        va_end(args);
        return -1;
    }

    if ((size_t)length >= response->capacity) {
        char *buffer = mem_alloc((size_t)length + 1);
        if (buffer == NULL) {
            va_end(args);
            return -1;
        }
        vsnprintf(buffer, (size_t)length + 1, format, args);
        if (response->data != NULL)
            mem_free(response->data);
        response->data = buffer;
        response->capacity = (size_t)length + 1;
    }
    va_end(args);
    return length;
}

static int set_response_literal(response_buffer_t *response,
                                const char *text, size_t length)
{
    if (response == NULL || text == NULL || length > (size_t)INT_MAX)
        return -1;
    if (response->capacity <= length) {
        char *buffer = mem_alloc(length + 1);

        if (buffer == NULL)
            return -1;
        if (response->data != NULL)
            mem_free(response->data);
        response->data = buffer;
        response->capacity = length + 1;
    }
    memcpy(response->data, text, length);
    response->data[length] = '\0';
    return (int)length;
}

#define SET_LITERAL_RESPONSE(response, literal) \
    set_response_literal((response), (literal), sizeof(literal) - 1)

static int persist_request(resp_request_t *request)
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
        ret = wal_write(log_path, request->raw, request->raw_len);
        for (int i = 0; i < request->argc; i++)
            request->argv[i][request->argv_len[i]] = '\0';
        return ret;
    }

    /* 非网络来源没有原始字节流，保留编码路径作为兼容兜底。 */
    ret = resp_encode_stream(request, &encoded, &encoded_len);
    if (ret == 0)
        ret = wal_write(log_path, encoded, encoded_len);
    if (encoded != NULL)
        mem_free(encoded);
    return ret;
}

int kvs_filter_protocol(char **tokens, int count, response_buffer_t *response, resp_request_t *request){
    char *key;
    char *value;
    char *result;
    int cmd;
    int ret;

    if (tokens == NULL || count <= 0 || tokens[0] == NULL ||
        response == NULL || request == NULL || active_engine.ops == NULL)
        return -1;

    reap_bgsave();

    cmd = request->command_id;
    if (cmd < 0 || cmd >= KVS_CMD_COUNT) {
        cmd = kvs_identify_command(request->argv[0], request->argv_len[0]);
        request->command_id = cmd;
    }

    key = request->argc > 1 ? request->argv[1] : NULL;
    value = request->argc > 2 ? request->argv[2] : NULL;

    if (cmd == KVS_CMD_ECHO) {
        if (request->argc != 2 || key == NULL)
            return set_response(response,
                "-ERR wrong number of arguments for 'echo' command\r\n");
        return set_response(response, "$%zu\r\n%s\r\n",
                            request->argv_len[1], key);
    }

    switch (cmd) {
    case KVS_CMD_SET:
        if (request->argc != 3 || key == NULL || value == NULL)
            return set_response(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->set(active_engine.instance, key, value);
        if (ret < 0)
            return SET_LITERAL_RESPONSE(
                response, "-ERR Set failed\r\n");
        if (ret != 0)
            return SET_LITERAL_RESPONSE(response, "+EXIST\r\n");
        if (persist_request(request) != 0)
            return SET_LITERAL_RESPONSE(
                response, "-ERR WAL write failed\r\n");
        return SET_LITERAL_RESPONSE(response, "+OK\r\n");

    case KVS_CMD_GET:
        if (request->argc != 2 || key == NULL)
            return set_response(response, "-ERR Wrong CMD!\r\n");
        result = active_engine.ops->get(active_engine.instance, key);
        if (result == NULL)
            return set_response(response, "+NO EXIST\r\n");
        return set_response(response, "$%zu\r\n%s\r\n",
                            strlen(result), result);

    case KVS_CMD_DEL:
        if (request->argc != 2 || key == NULL)
            return set_response(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->del(active_engine.instance, key);
        if (ret < 0)
            return set_response(response, "-ERR Delete failed\r\n");
        if (ret != 0)
            return set_response(response, "+NO EXIST\r\n");
        if (persist_request(request) != 0)
            return set_response(response, "-ERR WAL write failed\r\n");
        return set_response(response, "+OK\r\n");

    case KVS_CMD_MOD:
        if (request->argc != 3 || key == NULL || value == NULL)
            return set_response(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->mod(active_engine.instance, key, value);
        if (ret < 0)
            return set_response(response, "-ERR Mod failed\r\n");
        if (ret != 0)
            return set_response(response, "+NO EXIST\r\n");
        if (persist_request(request) != 0)
            return set_response(response, "-ERR WAL write failed\r\n");
        return set_response(response, "+OK\r\n");

    case KVS_CMD_EXIST:
        if (request->argc != 2 || key == NULL)
            return set_response(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->exist(active_engine.instance, key);
        if (ret == 0)
            return set_response(response, "+EXIST\r\n");
        if (ret == 1)
            return set_response(response, "+NO EXIST\r\n");
        return set_response(response, "-ERR Exist failed\r\n");

    case KVS_CMD_SAVE:
        if (request->argc != 1)
            return set_response(response, "-ERR Wrong CMD!\r\n");
        ret = start_bgsave();
        if (ret == 0)
            return set_response(response, "+Background saving started\r\n");
        if (ret == 1)
            return set_response(response,
                                "-ERR Background save already in progress\r\n");
        return set_response(response, "-ERR Background save failed to start\r\n");

    default:
        return set_response(response, "-ERR Wrong CMD!\r\n");
    }
}

int execute_request(resp_request_t *request, response_buffer_t *response){
	if(request == NULL || response == NULL || request->argc <= 0 ||
	   request->argv == NULL)
		return -1;
	//NETWORK 模式直接识别请求；EBPF 模式在成功响应后捕获原始 RESP。
	repl_capture_request(request);
	int ret = kvs_filter_protocol(request->argv, request->argc,
	                              response, request);
	return ret;
}

int kvs_psync(int fd, char* path, char* response, size_t response_size){
    if(fd<0 || path==NULL || response==NULL) return -1;

    char *sync_buf = NULL;
    size_t sync_capacity = 0;
    size_t offset = 0;
    FILE *fp = fopen(path, "r");
    if (fp == NULL)
        return -1;

    char *line = NULL;
    size_t line_capacity = 0;
    ssize_t line_len;
    while ((line_len = getline(&line, &line_capacity, fp)) != -1) {
        size_t len = (size_t)line_len;
        if (len + offset> ((size_t)-1)) {
            free(line);
            mem_free(sync_buf);
            fclose(fp);
            return -1;
        }

        size_t required = offset + len;
        if (required > sync_capacity) {
            size_t new_capacity = sync_capacity == 0 ? 1024 : sync_capacity;
            while (new_capacity < required) {
                if (new_capacity > (size_t)-1 / 2) {
                    new_capacity = required;
                    break;
                }
                new_capacity *= 2;
            }

            char *new_buf = mem_realloc(sync_buf, new_capacity);
            if (new_buf == NULL) {
                free(line);
                mem_free(sync_buf);
                fclose(fp);
                return -1;
            }
            sync_buf = new_buf;
            sync_capacity = new_capacity;
        }

        memcpy(sync_buf + offset, line, len);
        offset += len;
    }

    free(line);
    if (ferror(fp) || offset > INT_MAX) {
        mem_free(sync_buf);
        fclose(fp);
        return -1;
    }
    fclose(fp);

    size_t sent = 0;
    while (sent < offset) {
        ssize_t ret = send(fd, sync_buf + sent, offset - sent, 0);
        if (ret < 0 && errno == EINTR)
            continue;
        if (ret <= 0) {
            mem_free(sync_buf);
            return -1;
        }
        sent += (size_t)ret;
    }

    mem_free(sync_buf);
    (void)response_size;
    return (int)sent;
}

//port, kvs_protocol
int main(){

    mem_init();

    config_init(&g_config);

    int ret = config_load("./config/config.ini", &g_config);

    if(init_kvengine() != 0){
        mem_destroy();
        return 1;
    }

    ntyco_start(g_config.port, execute_request);

    dest_kvengine();

    mem_destroy();

}
