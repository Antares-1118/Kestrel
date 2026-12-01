#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <sys/wait.h>
#include <unistd.h>
#include "kvstore.h"
#include "RESP2/kvs_resp.h"
#include "kvs_wal.h"
#include "config.h"
#include "./persist/kvs_pers.h"
#include "replication/fullsync.h"
#include "replication/incremental.h"
#include <signal.h>
#include "nty_coroutine.h"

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
    char normalized[5];

    if (name == NULL || length < 3 || length > sizeof(normalized))
        return KVS_CMD_COUNT;

    /* 只归一化命令名，保留原始报文以及键和值的大小写。 */
    for (size_t i = 0; i < length; ++i) {
        unsigned char c = (unsigned char)name[i];
        normalized[i] = (char)(c >= 'a' && c <= 'z' ? c - ('a' - 'A') : c);
    }
    name = normalized;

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

pid_t kvs_sync_snapshot(const char *path)
{
    pid_t child = fork();
    if (child == 0) {
        /* 关闭常规持久化文件的缓存描述符，防止临时快照覆盖正式文件。 */
        rdb_snapshot_fd_destroy();
        strcpy(g_config.PERSISTENCE_MODE, "RDB");
        int rc = active_engine.ops->save(active_engine.instance, path);
        _exit(rc == 0 ? 0 : 1);
    }
    return child;
}

int kvs_sync_install(const char *path)  //加载收到的快照(create)，并替换从节点当前的内存数据
{
    void *replacement = mem_calloc(1, active_engine.instance_size);
    if (!replacement) return -1;
    int rc = active_engine.ops->create(replacement, path);
    if (rc == 0) {
        active_engine.ops->destroy(active_engine.instance);
        memcpy(active_engine.instance, replacement, active_engine.instance_size);
    } else {
        active_engine.ops->destroy(replacement);
    }
    mem_free(replacement);
    return rc;
}

static pid_t bgsave_pid = -1;
static char bgsave_status_path[PATH_MAX];

static int write_bgsave_status(const char *status)
{
    char temp[PATH_MAX];
    int n = snprintf(temp, sizeof(temp), "%s.tmp", bgsave_status_path);
    if (n < 0 || (size_t)n >= sizeof(temp)) return -1;
    FILE *file = fopen(temp, "w");
    if (!file) return -1;
    int failed = fputs(status, file) == EOF;
    if (fclose(file) != 0) failed = 1;
    if (failed || rename(temp, bgsave_status_path) != 0) {
        unlink(temp);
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

static void bgsave_reaper(void *arg)
{
    (void)arg;
    for (;;) {
        reap_bgsave();
        /* 定时让出执行权，空闲时也回收，且不阻塞客户端协程。 */
        kvs_sync_pause(100);
    }
}

int kvs_bgsave_reaper_start(void)
{
    nty_coroutine *co = NULL;
    return nty_coroutine_create(&co, bgsave_reaper, NULL);
}

/* 所有阶段均为互斥的墙钟时间；嵌套的细分指标不重复计入。 */
static void write_save_debug_report(uint64_t begin, uint64_t prepared,
                                   uint64_t fork_begin, uint64_t child_begin,
                                   uint64_t saved, uint64_t finished, int result)
{
    const rdb_save_metrics_t *m = rdb_save_metrics_get();
    struct { const char *name; uint64_t ns; } stages[] = {
        {"prepare", prepared - begin},
        {"status_running", fork_begin - prepared},
        {"fork_and_child_schedule", child_begin - fork_begin},
        {"snapshot_create", m->open_ns},
        {"writer_init", m->writer_init_ns},
        {"scan_serialize_crc_submit", m->serialize_ns},
        {"io_wait", m->io_wait_ns},
        {"fsync", m->fdatasync_ns},
        {"snapshot_rename", m->rename_ns},
        {"writer_destroy", m->writer_destroy_ns},
        {"snapshot_close", m->close_ns},
        {"status_finished", finished - saved},
        {"other", 0}
    };
    uint64_t total = finished - begin, measured = 0;
    size_t count = sizeof(stages) / sizeof(stages[0]);
    for (size_t i = 0; i + 1 < count; ++i) measured += stages[i].ns;
    /* 失败路径上的未闭合计时可能重叠，不输出误导性的百分比。 */
    if (!total || measured > total) {
        fprintf(stderr, "SAVE debug: invalid timing boundaries; report skipped\n");
        return;
    }
    stages[count - 1].ns = total - measured;
    char path[PATH_MAX], temp[PATH_MAX];
    int n = snprintf(path, sizeof(path), "%s.save-%ld-%" PRIu64 ".csv",
                     file_path, (long)getpid(), begin);
    if (n < 0 || (size_t)n >= sizeof(path)) return;
    n = snprintf(temp, sizeof(temp), "%s.tmp", path);
    if (n < 0 || (size_t)n >= sizeof(temp)) return;
    FILE *fp = fopen(temp, "w");
    if (!fp) { perror("SAVE debug report"); return; }
    int failed = fprintf(fp, "stage,nanoseconds,percent,result\n") < 0;
    for (size_t i = 0; i < count; ++i)
        if (fprintf(fp, "%s,%" PRIu64 ",%.9f,%s\n", stages[i].name,
                    stages[i].ns, 100.0 * stages[i].ns / total,
                    result == 0 ? "SAVED" : "FAILED") < 0) failed = 1;
    if (fclose(fp) != 0) failed = 1;
    if (failed || rename(temp, path) != 0) {
        unlink(temp);
        fprintf(stderr, "SAVE debug: report write failed\n");
        return;
    }
    fprintf(stderr, "SAVE debug: %.3f ms, report=%s\n", total / 1e6, path);
}

static int start_bgsave(void)
{
    pid_t pid;
    int debug = g_config.save_debug && !strcmp(g_config.PERSISTENCE_MODE, "RDB");
    uint64_t begin = debug ? rdb_metrics_now_ns() : 0;
    uint64_t prepared = 0, fork_begin = 0;

    reap_bgsave();//回收已有结束的子进程
    if (bgsave_pid > 0)//已有子进程正在SAVE
        return 1;
    if (active_engine.ops == NULL || file_path == NULL)
        return -1;
    if (strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0 &&
        rdb_snapshot_fd_init(file_path) != 0)
        return -1;

    int length = snprintf(bgsave_status_path, sizeof(bgsave_status_path),
                          "%s.bgsave.status", file_path);
    if (length < 0 || (size_t)length >= sizeof(bgsave_status_path))
        return -1;
    if (debug) prepared = rdb_metrics_now_ns();
    if (write_bgsave_status("RUNNING\n") != 0)
        return -1;

    if (debug) fork_begin = rdb_metrics_now_ns();
    pid = fork();
    if (pid < 0) {
        (void)write_bgsave_status("FAILED\n");
        return -1;
    }
    if (pid == 0) {
        uint64_t child_begin = debug ? rdb_metrics_now_ns() : 0;
        if (debug) rdb_save_metrics_reset();
        int result = active_engine.ops->save(active_engine.instance, file_path);
        uint64_t saved = debug ? rdb_metrics_now_ns() : 0;
        if (write_bgsave_status(result == 0 ? "SAVED\n" : "FAILED\n") != 0)
            result = -1;
        if (debug) {
            uint64_t finished = rdb_metrics_now_ns();
            write_save_debug_report(begin, prepared, fork_begin, child_begin,
                                    saved, finished, result);
        }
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


static int set_response(response_buffer_t *response,
                        const char *value, size_t value_len)
{
    char reversed[sizeof(size_t) * 3];
    size_t number = value_len;
    size_t digits = 0;
    size_t total;
    size_t offset = 0;

    if (response == NULL || value == NULL)
        return -1;
    do {
        reversed[digits++] = (char)('0' + number % 10);
        number /= 10;
    } while (number != 0);
    if (value_len > SIZE_MAX - digits - 5)
        return -1;
    total = value_len + digits + 5;
    if (total > (size_t)INT_MAX)
        return -1;

    if (response->capacity <= total) {
        size_t new_capacity = response->capacity > 0 ? response->capacity : 64;
        while (new_capacity <= total) {
            if (new_capacity > SIZE_MAX / 2) { new_capacity = total + 1; break; }
            new_capacity *= 2;
        }
        char *buffer = mem_alloc(new_capacity);
        if (buffer == NULL)
            return -1;
        if (response->data != NULL)
            mem_free(response->data);
        response->data = buffer;
        response->capacity = new_capacity;
    }

    response->data[offset++] = '$';
    while (digits != 0)
        response->data[offset++] = reversed[--digits];
    response->data[offset++] = '\r';
    response->data[offset++] = '\n';
    memcpy(response->data + offset, value, value_len);
    offset += value_len;
    response->data[offset++] = '\r';
    response->data[offset++] = '\n';
    response->data[offset] = '\0';
    return (int)offset;
}

static int set_response_literal(response_buffer_t *response,
                                const char *text, size_t length)
{
    if (response == NULL || text == NULL || length > (size_t)INT_MAX)
        return -1;
    if (response->capacity <= length) {
        size_t new_capacity = response->capacity > 0 ? response->capacity : 64;
        while (new_capacity <= length) {
            if (new_capacity > SIZE_MAX / 2) { new_capacity = length + 1; break; }
            new_capacity *= 2;
        }
        char *buffer = mem_alloc(new_capacity);

        if (buffer == NULL)
            return -1;
        if (response->data != NULL)
            mem_free(response->data);
        response->data = buffer;
        response->capacity = new_capacity;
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
            return SET_LITERAL_RESPONSE(
                response, "-ERR wrong number of arguments for 'echo' command\r\n");
        return set_response(response, key, request->argv_len[1]);
    }

    switch (cmd) {
    case KVS_CMD_SET:
        if (request->argc != 3 || key == NULL || value == NULL)
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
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
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
        result = active_engine.ops->get(active_engine.instance, key);
        /* 不存在的键返回 RESP2 空值，让 Redis 客户端识别为缓存未命中。 */
        if (result == NULL)
            return SET_LITERAL_RESPONSE(response, "$-1\r\n");
        return set_response(response, result, strlen(result));

    case KVS_CMD_DEL:
        if (request->argc != 2 || key == NULL)
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->del(active_engine.instance, key);
        if (ret < 0)
            return SET_LITERAL_RESPONSE(response, "-ERR Delete failed\r\n");
        if (ret != 0)
            return SET_LITERAL_RESPONSE(response, "+NO EXIST\r\n");
        if (persist_request(request) != 0)
            return SET_LITERAL_RESPONSE(response, "-ERR WAL write failed\r\n");
        return SET_LITERAL_RESPONSE(response, "+OK\r\n");

    case KVS_CMD_MOD:
        if (request->argc != 3 || key == NULL || value == NULL)
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->mod(active_engine.instance, key, value);
        if (ret < 0)
            return SET_LITERAL_RESPONSE(response, "-ERR Mod failed\r\n");
        if (ret != 0)
            return SET_LITERAL_RESPONSE(response, "+NO EXIST\r\n");
        if (persist_request(request) != 0)
            return SET_LITERAL_RESPONSE(response, "-ERR WAL write failed\r\n");
        return SET_LITERAL_RESPONSE(response, "+OK\r\n");

    case KVS_CMD_EXIST:
        if (request->argc != 2 || key == NULL)
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->exist(active_engine.instance, key);
        if (ret == 0)
            return SET_LITERAL_RESPONSE(response, "+EXIST\r\n");
        if (ret == 1)
            return SET_LITERAL_RESPONSE(response, "+NO EXIST\r\n");
        return SET_LITERAL_RESPONSE(response, "-ERR Exist failed\r\n");

    case KVS_CMD_SAVE:
        if (request->argc != 1)
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
        ret = start_bgsave();
        if (ret == 0)
            return SET_LITERAL_RESPONSE(response, "+Background saving started\r\n");
        if (ret == 1)
            return SET_LITERAL_RESPONSE(
                response, "-ERR Background save already in progress\r\n");
        return SET_LITERAL_RESPONSE(
            response, "-ERR Background save failed to start\r\n");

    default:
        return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
    }
}

int execute_request(resp_request_t *request, response_buffer_t *response){
	if(request == NULL || response == NULL || request->argc <= 0 ||
	   request->argv == NULL)
		return -1;
	int cmd = kvs_identify_command(request->argv[0], request->argv_len[0]);
	int writing = cmd == KVS_CMD_SET || cmd == KVS_CMD_MOD || cmd == KVS_CMD_DEL;
	if (request->from_master && !writing && cmd != KVS_CMD_ECHO)
		return SET_LITERAL_RESPONSE(response, "-ERR invalid replication command\r\n");
	if (writing && !request->from_master && !strcmp(g_config.role, "slave"))
		return SET_LITERAL_RESPONSE(response, "-READONLY replica rejects client writes\r\n");
	int ret = kvs_filter_protocol(request->argv, request->argc, response, request);
	/* 仅在写入和既有持久化处理成功后捕获，不转发失败命令或从节点回放。 */
	if (writing && ret == 5 && response->data && !memcmp(response->data, "+OK\r\n", 5) &&
	    !strcmp(g_config.role, "master") &&
	    (!strcmp(g_config.replication_mode, "ebpf") || kvs_repl_active())) {
		if (request->raw && request->raw_len) {
			/* 临时恢复原地解析修改的分隔符，发布函数在返回前完成复制或探针捕获。 */
			if (request->argv_inplace)
				for (int i = 0; i < request->argc; ++i)
					request->argv[i][request->argv_len[i]] = '\r';
			kvs_repl_publish(request->raw, request->raw_len);
			if (request->argv_inplace)
				for (int i = 0; i < request->argc; ++i)
					request->argv[i][request->argv_len[i]] = '\0';
		} else {
			/* 仅无原始报文的非网络调用保留编码兜底。 */
			char *data = NULL;
			size_t len = 0;
			if (resp_encode_stream(request, &data, &len) == 0)
				kvs_repl_publish(data, len);
			else kvs_repl_invalidate();
			if (data) mem_free(data);
		}
	}
	return ret;
}

//加载配置、初始化引擎并启动网络服务
int main(int argc, char **argv){

    mem_init();
    signal(SIGPIPE, SIG_IGN);

    config_init(&g_config);

    if (argc > 2 || config_load(argc == 2 ? argv[1] : "./config/config.ini", &g_config) != 0 ||
        kvs_sync_config_check() != 0) {
        mem_destroy();
        return 1;
    }

    if (init_kvengine() != 0) {
        dest_kvengine();
        mem_destroy();
        return 1;
    }

    if (kvs_sync_slave() != 0) {
        dest_kvengine();
        mem_destroy();
        return 1;
    }

    ntyco_start(g_config.port, execute_request);

    kvs_repl_cleanup();

    dest_kvengine();

    mem_destroy();

}
