#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <limits.h>
#include <unistd.h>
#include "kvstore.h"
#include "RESP2/kvs_resp.h"
#include "persist/kvs_persist.h"
#include "config.h"
#include "./persist/kvs_rdb.h"
#include "persist/kvs_bgsave.h"
#include "replication/fullsync.h"
#include "replication/incremental.h"
#include <signal.h>
#include "kvengine/kvs_hnsw.h"

extern int config_load(const char *filename, AppConfig *config);
extern void config_init(AppConfig *config);




extern kvs_array_t global_array;

extern kvs_rbtree_t global_rbtree;

extern kvs_hash_t global_hash;

extern kvs_skiptable_t global_skiptable;

extern int mem_track();

int kvs_identify_command(const char *name, size_t length) //把客户端传来的命令名称转换成内部命令编号，供后续代码判断执行哪种操作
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
    int (*set_len)(void *, const char *, size_t, const char *, size_t);
    char *(*get_len)(void *, const char *, size_t, size_t *);
    int (*create)(void *instance, const char *path);
    void (*destroy)(void *instance);
    int (*set)(void *instance, char *key, char *value);
    char *(*get)(void *instance, char *key);
    int (*del)(void *instance, char *key);
    int (*mod)(void *instance, char *key, char *value);
    int (*exist)(void *instance, char *key);
    int (*save)(void *instance, const char *path);
} kvs_engine_ops_t;//存储引擎操作接口结构体

typedef struct {
    const char *name;
    void *instance;
    size_t instance_size;
    const kvs_engine_ops_t *ops;
} kvs_engine_t;//存储引擎实例结构体

static int hash_set_len(void *p, const char *key, size_t key_len,
                        const char *value, size_t value_len)
{ return kvs_hash_set_len(p, key, key_len, value, value_len); }
static char *hash_get_len(void *p, const char *key, size_t key_len,
                          size_t *value_len)
{ return kvs_hash_get_len(p, key, key_len, value_len); }

#define DEFINE_ENGINE_ADAPTERS(tag, type, create_fn, destroy_fn, set_fn,      \
                               get_fn, del_fn, mod_fn, exist_fn, save_fn, set_len_fn, get_len_fn)     \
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
        .set_len = set_len_fn, .get_len = get_len_fn,                         \
        .create = tag##_create, .destroy = tag##_destroy,                     \
        .set = tag##_set, .get = tag##_get, .del = tag##_del,                 \
        .mod = tag##_mod, .exist = tag##_exist, .save = tag##_save,           \
    }//包装函数, 通过传入tag将存储引擎操作接口结构体中的接口转换成具体类型结构

DEFINE_ENGINE_ADAPTERS(array, kvs_array_t, kvs_array_create,
                       kvs_array_destroy, kvs_array_set, kvs_array_get,
                       kvs_array_del, kvs_array_mod, kvs_array_exist,
                       kvs_array_save, NULL, NULL);//使用前面定义的宏,为数组生成操作表
DEFINE_ENGINE_ADAPTERS(rbtree, kvs_rbtree_t, kvs_rbtree_create,
                       kvs_rbtree_destroy, kvs_rbtree_set, kvs_rbtree_get,
                       kvs_rbtree_del, kvs_rbtree_mod, kvs_rbtree_exist,
                       kvs_rbtree_save, NULL, NULL);
DEFINE_ENGINE_ADAPTERS(hash, kvs_hash_t, kvs_hash_create,
                       kvs_hash_destroy, kvs_hash_set, kvs_hash_get,
                       kvs_hash_delete, kvs_hash_mod, kvs_hash_exist,
                       kvs_hash_save, hash_set_len, hash_get_len);
DEFINE_ENGINE_ADAPTERS(skiptable, kvs_skiptable_t, kvs_st_create,
                       kvs_st_destory, kvs_st_set, kvs_st_get,
                       kvs_st_delete, kvs_st_mod, kvs_st_exist,
                       kvs_st_save, NULL, NULL);

static const kvs_engine_t engines[] = {
    {"ARRAY", &global_array, sizeof(global_array), &array_ops},
    {"RBTREE", &global_rbtree, sizeof(global_rbtree), &rbtree_ops},
    {"HASH", &global_hash, sizeof(global_hash), &hash_ops},
    {"SKIPTABLE", &global_skiptable, sizeof(global_skiptable), &skiptable_ops},
};

static kvs_engine_t active_engine;

/* 两种引擎在同一次 fork 的内存视图中保存，全部成功才报告完成。 */
static int save_all_engines(void *instance, const char *path)
{
    char vector_path[sizeof(g_config.file_path) + 16];
    int n = snprintf(vector_path, sizeof(vector_path), "%s.vector", path);
    if (n < 0 || (size_t)n >= sizeof(vector_path)) return -1;
    if (active_engine.ops->save(instance, path) != 0) return -1;
    return kvs_vector_save(vector_path);
}

pid_t kvs_sync_snapshot(const char *path)
{
    pid_t child = fork();
    if (child == 0) {
        //关闭子进程继承的常规持久化文件描述符；同步快照使用独立文件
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

    memset(active_engine.instance, 0, active_engine.instance_size);
    if (kvs_persist_init(g_config.file_path, active_engine.instance,
                         active_engine.ops->create) != 0) return -1;
    if (g_config.vector_enabled &&
        kvs_vector_init(g_config.vector_metric, g_config.vector_dim,
                        g_config.vector_capacity, g_config.vector_m,
                        g_config.vector_ef_construction, g_config.vector_ef_search) != 0) {
        fprintf(stderr, "vector initialization failed: %s\n", kvs_hnsw_error());
        return -1;
    }
    if (kvs_vector_persist_init(g_config.file_path) != 0) {
        fprintf(stderr, "vector AOF restore/init failed\n");
        kvs_persist_close();
        kvs_vector_shutdown();
        return -1;
    }
    return 0;
}

void dest_kvengine(void){

    kvs_vector_shutdown();
    kvs_persist_close();
    if (active_engine.ops != NULL)
        active_engine.ops->destroy(active_engine.instance);
    memset(&active_engine, 0, sizeof(active_engine));
}


static int response_reserve(response_buffer_t *response, size_t extra)
{
    if (response->len == SIZE_MAX || extra > SIZE_MAX - response->len - 1)
        return -1;
    size_t required = response->len + extra + 1;
    if (required <= response->capacity)
        return 0;
    size_t capacity = response->capacity ? response->capacity : 8192;
    while (capacity < required) {
        if (capacity > SIZE_MAX / 2) { capacity = required; break; }
        capacity *= 2;
    }
    char *data = mem_realloc(response->data, capacity);
    if (data == NULL)
        return -1;
    response->data = data;
    response->capacity = capacity;
    return 0;
}

static int set_response(response_buffer_t *response,
                        const char *value, size_t value_len)
{
    char reversed[sizeof(size_t) * 3];
    size_t number = value_len;
    size_t digits = 0;
    if (response == NULL || value == NULL)
        return -1;
    do {
        reversed[digits++] = (char)('0' + number % 10);
        number /= 10;
    } while (number != 0);
    if (value_len > (size_t)INT_MAX - digits - 5)
        return -1;
    size_t total = value_len + digits + 5;
    if (response_reserve(response, total) != 0)
        return -1;
    char *out = response->data + response->len;
    *out++ = '$';
    while (digits != 0)
        *out++ = reversed[--digits];
    *out++ = '\r';
    *out++ = '\n';
    memcpy(out, value, value_len);
    out += value_len;
    *out++ = '\r';
    *out++ = '\n';
    *out = '\0';
    response->len += total;
    return (int)total;
}

static int set_response_literal(response_buffer_t *response,
                                const char *text, size_t length)
{
    if (response == NULL || text == NULL || length > (size_t)INT_MAX ||
        response_reserve(response, length) != 0)
        return -1;
    memcpy(response->data + response->len, text, length);
    response->len += length;
    response->data[response->len] = '\0';
    return (int)length;
}

#define SET_LITERAL_RESPONSE(response, literal) \
    set_response_literal((response), (literal), sizeof(literal) - 1)

int kvs_filter_protocol(char **tokens, int count, response_buffer_t *response, resp_request_t *request){
    char *key;
    char *value;
    char *result;
    int cmd;
    int ret;

    if (tokens == NULL || count <= 0 || tokens[0] == NULL ||
        response == NULL || request == NULL || active_engine.ops == NULL)
        return -1;

    /* 信号处理函数回收子进程；请求入口仅消费退出结果。 */
    kvs_bgsave_reap();
    cmd = request->command_id;
    if (cmd < 0 || cmd >= KVS_CMD_COUNT) {
        cmd = kvs_identify_command(request->argv[0], request->argv_len[0]);
        request->command_id = cmd;
    }

    char vector_path[sizeof(g_config.file_path) + 16];
    snprintf(vector_path, sizeof(vector_path), "%s.vector", g_config.file_path);
    char *vector_reply = NULL;
    size_t vector_len = 0;
    if (!strcmp(g_config.PERSISTENCE_MODE, "AOF") &&
        !strcasecmp(request->argv[0], "VLOAD"))
        return SET_LITERAL_RESPONSE(response, "-ERR VLOAD unavailable in AOF mode\r\n");
    int handled = kvs_vector_command(request->argc, request->argv,
        request->argv_len, !strcmp(g_config.role, "slave"), vector_path,
        &vector_reply, &vector_len);
    if (handled < 0) return -1;
    if (handled) {
        if (vector_len == 5 && !memcmp(vector_reply, "+OK\r\n", 5) &&
            kvs_vector_persist_command(request->argv[0]) &&
            kvs_vector_persist_record(request) != 0) {
            kvs_hnsw_free(vector_reply);
            return SET_LITERAL_RESPONSE(response, "-ERR vector WAL write failed\r\n");
        }
        int result = set_response_literal(response, vector_reply, vector_len);
        kvs_hnsw_free(vector_reply);
        return result;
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
        ret = active_engine.ops->set_len
            ? active_engine.ops->set_len(active_engine.instance, key,
                request->argv_len[1], value, request->argv_len[2])
            : active_engine.ops->set(active_engine.instance, key, value);
        if (ret < 0)
            return SET_LITERAL_RESPONSE(
                response, "-ERR Set failed\r\n");
        if (ret != 0)
            return SET_LITERAL_RESPONSE(response, "+EXIST\r\n");
        if (kvs_persist_record(request) != 0)
            return SET_LITERAL_RESPONSE(
                response, "-ERR WAL write failed\r\n");
        return SET_LITERAL_RESPONSE(response, "+OK\r\n");

    case KVS_CMD_GET: {
        size_t value_len = 0;
        if (request->argc != 2 || key == NULL)
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
        if (active_engine.ops->get_len)
            result = active_engine.ops->get_len(active_engine.instance, key,
                request->argv_len[1], &value_len);
        else {
            result = active_engine.ops->get(active_engine.instance, key);
            if (result) value_len = strlen(result);
        }
        /* 不存在的键返回 RESP2 空值，让 Redis 客户端识别为缓存未命中。 */
        if (result == NULL)
            return SET_LITERAL_RESPONSE(response, "$-1\r\n");
        return set_response(response, result, value_len);
    }

    case KVS_CMD_DEL:
        if (request->argc != 2 || key == NULL)
            return SET_LITERAL_RESPONSE(response, "-ERR Wrong CMD!\r\n");
        ret = active_engine.ops->del(active_engine.instance, key);
        if (ret < 0)
            return SET_LITERAL_RESPONSE(response, "-ERR Delete failed\r\n");
        if (ret != 0)
            return SET_LITERAL_RESPONSE(response, "+NO EXIST\r\n");
        if (kvs_persist_record(request) != 0)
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
        if (kvs_persist_record(request) != 0)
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
        ret = kvs_bgsave_start(active_engine.instance,
                               save_all_engines, file_path);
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
	int cmd = request->command_id;
    if (cmd < 0 || cmd >= KVS_CMD_COUNT) {
        cmd = kvs_identify_command(request->argv[0], request->argv_len[0]);
        request->command_id = cmd;
    }
	int writing = cmd == KVS_CMD_SET || cmd == KVS_CMD_MOD || cmd == KVS_CMD_DEL;
	if (request->from_master && !writing && cmd != KVS_CMD_ECHO)
		return SET_LITERAL_RESPONSE(response, "-ERR invalid replication command\r\n");
	if (writing && !request->from_master && !strcmp(g_config.role, "slave"))
		return SET_LITERAL_RESPONSE(response, "-READONLY replica rejects client writes\r\n");
	size_t response_start = response->len;
	int ret = kvs_filter_protocol(request->argv, request->argc, response, request);
	/* 仅在写入和既有持久化处理成功后捕获，不转发失败命令或从节点回放。 */
	if (writing && ret == 5 && response->data && !memcmp(response->data + response_start, "+OK\r\n", 5) &&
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

    if (kvs_bgsave_events_init() != 0) {
        perror("BGSAVE SIGCHLD initialization");
        return 1;
    }
    mem_init();
    signal(SIGPIPE, SIG_IGN);

    config_init(&g_config);

    if (argc > 2 || config_load(argc == 2 ? argv[1] : "./config/config.ini", &g_config) != 0 ||
        kvs_sync_config_check() != 0) {
        mem_destroy();
        kvs_bgsave_events_close();
        return 1;
    }

    if (init_kvengine() != 0) {
        dest_kvengine();
        mem_destroy();
        kvs_bgsave_events_close();
        return 1;
    }

    if (kvs_sync_slave() != 0) {
        dest_kvengine();
        mem_destroy();
        kvs_bgsave_events_close();
        return 1;
    }

    if (kvs_bgsave_events_enable() != 0) {
        perror("BGSAVE SIGCHLD enable");
        dest_kvengine();
        mem_destroy();
        kvs_bgsave_events_close();
        return 1;
    }
    int server_result = ntyco_start(g_config.port, execute_request);

    kvs_repl_cleanup();

    dest_kvengine();

    mem_destroy();
    kvs_bgsave_events_close();
    return server_result == 0 ? 0 : 1;

}
