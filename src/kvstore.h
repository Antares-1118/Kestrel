#ifndef __KV_STORE_H__
#define __KV_STORE_H__

#include <stddef.h>
#include <stdint.h>


#define KVS_MAX_TROKENS         1024
#define KVS_MAX_CMDS			1024

#define ENABLE_MEM_TRACK		1
#ifndef ROLE_MASTER
#define ROLE_MASTER             1
#endif

#define MEM_BACKEND_CUSTOM  1
#define MEM_BACKEND_SYSTEM  2
#define MEM_BACKEND_JEMALLOC 3

#ifndef MEM_BACKEND
#define MEM_BACKEND MEM_BACKEND_CUSTOM
#endif

enum kvs_command_id {
    KVS_CMD_SET = 0,
    KVS_CMD_GET,
    KVS_CMD_DEL,
    KVS_CMD_MOD,
    KVS_CMD_EXIST,
    KVS_CMD_SAVE,
    KVS_CMD_ECHO,
    KVS_CMD_COUNT,
};

typedef struct resp_request resp_request_t;

typedef struct response_buffer {
    char *data;
    size_t capacity;
} response_buffer_t;

extern char *file_path;
extern char *log_path;
extern int slave_fd;

typedef int (*msg_handler)(char *rmsg, int length, char *kvs_response);
typedef int (*msg_alloc_handler)(resp_request_t *request,
                                 response_buffer_t *response);

extern int reactor_start(unsigned short port, msg_handler handler);
extern int ntyco_start(int port_1, int port_2, msg_alloc_handler handler);
/* NETWORK 模式在 execute_request() 入口识别写请求并加入复制队列。 */
extern void repl_capture_request(resp_request_t *request);
int kvs_identify_command(const char *name, size_t length);
extern int proactor_start(int port, msg_handler handler);



//================ARRAY===================

#define KVS_ARRAY_SIZE      100000

typedef struct kvs_array_item_s{
    char *key;
    char *value;
}kvs_array_item_t;

typedef struct kvs_array_s{
    kvs_array_item_t *table;
    int idx;
    int total;
}kvs_array_t;

extern kvs_array_t global_array;

int kvs_array_create(kvs_array_t *inst, const char *file_path);
void kvs_array_destroy(kvs_array_t *inst);
char* kvs_array_get(kvs_array_t *inst, char *key);
int kvs_array_set(kvs_array_t *inst, char *key, char *value);
int kvs_array_del(kvs_array_t *inst, char *key);
int kvs_array_mod(kvs_array_t *inst, char *key, char *value);
int kvs_array_exist(kvs_array_t *inst, char *key);
int kvs_array_save(kvs_array_t *inst, const char *path);
int kvs_array_load(kvs_array_t *inst, const char *path);


//================RBTREE===================
#define RED				1
#define BLACK 			2
#define ENABLE_KEY_CHAR 1

#if ENABLE_KEY_CHAR
typedef char* KEY_TYPE;
#else
typedef int KEY_TYPE;
#endif

typedef struct _rbtree_node {
	unsigned char color;
	struct _rbtree_node *right;
	struct _rbtree_node *left;
	struct _rbtree_node *parent;
	KEY_TYPE key;
	void *value;
} rbtree_node;

typedef struct _rbtree {
	rbtree_node *root;
	rbtree_node *nil;
} rbtree;

typedef struct _rbtree kvs_rbtree_t;

extern kvs_rbtree_t global_rbtree;

int kvs_rbtree_create(kvs_rbtree_t *inst, const char *file_path);
rbtree_node *rbtree_mini(rbtree *T, rbtree_node *x);
rbtree_node *rbtree_successor(rbtree *T, rbtree_node *x);
void kvs_rbtree_destroy(kvs_rbtree_t *inst);
char* kvs_rbtree_get(kvs_rbtree_t *inst, char *key);
int kvs_rbtree_set(kvs_rbtree_t *inst, char *key, char *value);
int kvs_rbtree_del(kvs_rbtree_t *inst, char *key);
int kvs_rbtree_mod(kvs_rbtree_t *inst, char *key, char *value);
int kvs_rbtree_exist(kvs_rbtree_t *inst, char *key);
int kvs_rbtree_save(kvs_rbtree_t *inst, const char *path);
int kvs_rbtree_load(kvs_rbtree_t *inst, const char *path);


//================HASH===================

#define MAX_KEY_LEN	            128
#define MAX_VALUE_LEN	        512
#define MAX_TABLE_SIZE	        1024

#define ENABLE_KEY_POINTER      1
typedef struct hashnode_s {
#if ENABLE_KEY_POINTER
    char *key;
    char *value;
#else
	char key[MAX_KEY_LEN];
	char value[MAX_VALUE_LEN];
#endif	
	struct hashnode_s *next;
	uint64_t hash;
	uint32_t key_len;
	uint32_t value_len;
	
} hashnode_t;


typedef struct hashtable_s {

	hashnode_t **nodes; //* change **, 

	int max_slots;
	int count;


} hashtable_t;
typedef struct hashtable_s kvs_hash_t;

extern kvs_hash_t global_hash;

int kvs_hash_create(kvs_hash_t *hash, const char *file_path);
void kvs_hash_destroy(kvs_hash_t *hash);
int kvs_hash_set(kvs_hash_t *hash, char *key, char *value);
char * kvs_hash_get(kvs_hash_t *hash, char *key);
int kvs_hash_delete(kvs_hash_t *hash, char *key);
int kvs_hash_exist(kvs_hash_t *hash, char *key);
int kvs_hash_mod(kvs_hash_t *hash, char *key, char *value);
int kvs_hash_save(kvs_hash_t *hash, const char *path);
int kvs_hash_load(kvs_hash_t *hash, const char *path);


void *mem_alloc(size_t size);
void *mem_calloc(size_t count, size_t size);
void *mem_realloc(void *ptr, size_t size);
int mem_free(void *ptr);
int mem_init();
int mem_destroy();

//================SKIPTABLE===================

#define MAX_LEVEL 	8
#ifndef FULL_SYNC
#define FULL_SYNC 	1
#endif
#ifndef DELTA_SYNC
#define DELTA_SYNC  0
#endif
typedef struct st_node_s{
    char *key;
    char *value;
    struct st_node_s *next[MAX_LEVEL];
}kvs_st_node_t;

typedef struct skiptable_s{
    kvs_st_node_t *sentinel_node;
    int current_max_level;
}kvs_skiptable_t;

extern kvs_skiptable_t global_skiptable;

int kvs_split_token(char *msg, char *tokens[]);
//int kvs_protocol(char *msg, int length, char **response);
int kvs_filter_protocol(char **tokens, int count,
                        response_buffer_t *response,
                        resp_request_t *request);
int kvs_protocol_alloc(char *msg, int length, char **response);
char *get_filename(const char *path);
int kvs_st_init(kvs_skiptable_t *inst);

int kvs_st_create(kvs_skiptable_t *inst, const char* file_path);
int kvs_st_load(kvs_skiptable_t *inst, const char *file_path);
int kvs_st_save(kvs_skiptable_t *inst, const char *file_path);

int kvs_st_destory(kvs_skiptable_t *inst);
char* kvs_st_get(kvs_skiptable_t *inst, char *key);
int kvs_st_set(kvs_skiptable_t *inst, char *key, char *value);
int kvs_st_delete(kvs_skiptable_t *inst, char *key);
int kvs_st_mod(kvs_skiptable_t *inst, char *key, char *value);
int kvs_st_exist(kvs_skiptable_t *inst, char *key);
int kvs_psync(int fd, char* path, char* response, size_t response_size);
int execute_request(resp_request_t *request, response_buffer_t *response);

#endif
