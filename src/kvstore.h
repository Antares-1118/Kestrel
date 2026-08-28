#ifndef __KV_STORE_H__
#define __KV_STORE_H__

#include <stddef.h>

typedef struct resp_request resp_request_t;

#define NETWORK_REACTOR         0
#define NETWORK_PROACTOR        1
#define NETWORK_NTYCO           2
#define KVS_MAX_TROKENS         1024
#define KVS_MAX_CMDS			1024
#define NETWORK_SELECT          NETWORK_NTYCO

#define ENABLE_ARRAY            0
#define ENABLE_RBTREE           0
#define ENABLE_HASH				0
#define ENABLE_SKIPTABLE 		1

#define ENABLE_MEM_TRACK		1
#ifndef ROLE_MASTER
#define ROLE_MASTER             1
#endif

typedef enum {
    STATE_IDLE,
    STATE_WORK,
} State;



extern char *file_path;
extern char *tmplog_path;
extern char *log_path;
extern State cur_state;
extern int slave_fd;

typedef int (*msg_handler)(char *rmsg, int length, char *kvs_response);
typedef int (*msg_alloc_handler)(resp_request_t *request, char **response);

extern int reactor_start(unsigned short port, msg_handler handler);
extern int ntyco_start(int port_1, int port_2, msg_alloc_handler handler);
extern int proactor_start(int port, msg_handler handler);


#if ENABLE_ARRAY

#define KVS_ARRAY_SIZE      1024

typedef struct kvs_array_item_s{
    char *key;
    char *value;
}kvs_array_item_t;

typedef struct kvs_array_s{
    kvs_array_item_t *table;
    int idx;
    int total;
}kvs_array_t;

int kvs_array_create(kvs_array_t *inst);
void kvs_array_destroy(kvs_array_t *inst);
char* kvs_array_get(kvs_array_t *inst, char *key);
int kvs_array_set(kvs_array_t *inst, char *key, char *value);
int kvs_array_del(kvs_array_t *inst, char *key);
int kvs_array_mod(kvs_array_t *inst, char *key, char *value);
int kvs_array_exist(kvs_array_t *inst, char *key);

#endif

#if ENABLE_RBTREE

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

int kvs_rbtree_create(kvs_rbtree_t *inst);
void kvs_rbtree_destroy(kvs_rbtree_t *inst);
char* kvs_rbtree_get(kvs_rbtree_t *inst, char *key);
int kvs_rbtree_set(kvs_rbtree_t *inst, char *key, char *value);
int kvs_rbtree_del(kvs_rbtree_t *inst, char *key);
int kvs_rbtree_mod(kvs_rbtree_t *inst, char *key, char *value);
int kvs_rbtree_exist(kvs_rbtree_t *inst, char *key);

#endif

#if ENABLE_HASH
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
	
} hashnode_t;


typedef struct hashtable_s {

	hashnode_t **nodes; //* change **, 

	int max_slots;
	int count;


} hashtable_t;
typedef struct hashtable_s kvs_hash_t;

int kvs_hash_create(kvs_hash_t *hash);
void kvs_hash_destroy(kvs_hash_t *hash);
int kvs_hash_set(kvs_hash_t *hash, char *key, char *value);
char * kvs_hash_get(kvs_hash_t *hash, char *key);
int kvs_hash_delete(kvs_hash_t *hash, char *key);
int kvs_hash_exist(kvs_hash_t *hash, char *key);
int kvs_hash_mod(kvs_hash_t *hash, char *key, char *value);
#endif

void *mem_alloc(size_t size);
int mem_free(void *ptr);
int mem_init();
int mem_destroy();


#if ENABLE_SKIPTABLE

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

int kvs_split_token(char *msg, char *tokens[]);
//int kvs_protocol(char *msg, int length, char **response);
int kvs_filter_protocol(char **tokens, int count, char *response, resp_request_t* request);
size_t kvs_response_capacity(char **tokens, int count, int msg_length);
int kvs_protocol_alloc(char *msg, int length, char **response);
char *get_filename(const char *path);
int kvs_st_init(kvs_skiptable_t *inst);

int kvs_st_create(kvs_skiptable_t *inst, char* file_path);
int kvs_st_load(kvs_skiptable_t *inst, char *file_path);
int kvs_st_save(kvs_skiptable_t *inst, char *file_path);

int kvs_st_destory(kvs_skiptable_t *inst);
char* kvs_st_get(kvs_skiptable_t *inst, char *key);
int kvs_st_set(kvs_skiptable_t *inst, char *key, char *value);
int kvs_st_delete(kvs_skiptable_t *inst, char *key);
int kvs_st_mod(kvs_skiptable_t *inst, char *key, char *value);
int kvs_st_exist(kvs_skiptable_t *inst, char *key);
int kvs_psync(int fd, char* path, char* response, size_t response_size);
int execute_request(resp_request_t *request, char **response);

#endif



#endif
