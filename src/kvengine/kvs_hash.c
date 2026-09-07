


#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <pthread.h>
#include <stdint.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <liburing.h>
#include <zlib.h>
#include "../kvstore.h"
#include "../kvs_wal.h"
#include "../persist/kvs_pers.h"
#include "../RESP2/kvs_resp.h"
#include "../config.h"

#if 0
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


} kvs_hashtable_t;


#endif
kvs_hash_t global_hash;
//Connection 
// 'C' + 'o' + 'n'
static int _hash(char *key, int size) {

	if (!key) return -1;

	int sum = 0;
	int i = 0;

	while (key[i] != 0) {
		sum += key[i];
		i ++;
	}

	return sum % size;

}

hashnode_t *_create_node(char *key, char *value) {

	hashnode_t *node = (hashnode_t*)malloc(sizeof(hashnode_t));
	if (!node) return NULL;
#if ENABLE_KEY_POINTER
    char *kcopy = malloc(strlen(key) + 1);
    if(kcopy == NULL) return NULL;
    memset(kcopy, 0, strlen(key)+1);
    strncpy(kcopy, key, strlen(key));

    node->key = kcopy;

    char *kvalue = malloc(strlen(value) + 1);

    memset(kvalue, 0, strlen(value)+1);
    if(kvalue == NULL) {
        free(kvalue);
        return NULL;
    }
    strncpy(kvalue, value, strlen(value));

     node->value = kvalue;
#else
	strncpy(node->key, key, MAX_KEY_LEN);
	strncpy(node->value, value, MAX_VALUE_LEN);
#endif
	node->next = NULL;

	return node;
}


//
int kvs_hash_create(kvs_hash_t *hash, const char *file_path) {

	if (!hash || !file_path) return -1;

	hash->nodes = (hashnode_t**)calloc(MAX_TABLE_SIZE, sizeof(hashnode_t*));
	if (!hash->nodes) return -1;

	hash->max_slots = MAX_TABLE_SIZE;
	hash->count = 0; 

	if(access(file_path, F_OK) == 0)
		return kvs_hash_load(hash, file_path);

	FILE *fp = fopen(file_path, "wb");
	if(fp == NULL) return -1;
	fclose(fp);

	return 0;
}

// 
void kvs_hash_destroy(kvs_hash_t *hash) {

	if (!hash) return;

	int i = 0;
	for (i = 0;i < hash->max_slots;i ++) {
		hashnode_t *node = hash->nodes[i];

		while (node != NULL) { // error

			hashnode_t *tmp = node;
			node = node->next;
			hash->nodes[i] = node;
			
				free(tmp->key);
				free(tmp->value);
				free(tmp);
			
		}
	}

	free(hash->nodes);
	
}



// mp
int kvs_hash_set(kvs_hash_t *hash, char *key, char *value) {

	if (!hash || !key || !value) return -1;

	int idx = _hash(key, MAX_TABLE_SIZE);


	hashnode_t *node = hash->nodes[idx];
#if 1
	while (node != NULL) {
		if (strcmp(node->key, key) == 0) { // exist
			return 1;
		}
		node = node->next;
	}
#endif

	hashnode_t *new_node = _create_node(key, value);
	if(new_node == NULL) return -1;
	new_node->next = hash->nodes[idx];
	hash->nodes[idx] = new_node;
	
	hash->count ++;

	return 0;
}


char * kvs_hash_get(kvs_hash_t *hash, char *key) {

	if (!hash || !key) return NULL;

	int idx = _hash(key, MAX_TABLE_SIZE);

	hashnode_t *node = hash->nodes[idx];

	while (node != NULL) {

		if (strcmp(node->key, key) == 0) {
			return node->value;
		}

		node = node->next;
	}

	return NULL;

}


int kvs_hash_count(kvs_hash_t *hash) {
	return hash->count;
}

int kvs_hash_delete(kvs_hash_t *hash, char *key) {
	if (!hash || !key) return -2;

	int idx = _hash(key, MAX_TABLE_SIZE);

	hashnode_t *head = hash->nodes[idx];
	if (head == NULL) return -1; // noexist
	// head node
	if (strcmp(head->key, key) == 0) {
		hashnode_t *tmp = head->next;
		hash->nodes[idx] = tmp;
		
			free(head->key);
			free(head->value);
			free(head);
		hash->count --;
		
		return 0;
	}

	hashnode_t *cur = head;
	while (cur->next != NULL) {
		if (strcmp(cur->next->key, key) == 0) break; // search node
		
		cur = cur->next;
	}

	if (cur->next == NULL) {
		
		return -1;
	}

	hashnode_t *tmp = cur->next;
	cur->next = tmp->next;
    free(tmp->key);
    free(tmp->value);
	free(tmp);
	hash->count --;
	
	return 0;
}


int kvs_hash_exist(kvs_hash_t *hash, char *key) {

    if(hash==NULL||key==NULL) return 1;
	char *value = kvs_hash_get(hash, key);

	if (value==NULL) return 1;
	return 0;

}

int kvs_hash_mod(kvs_hash_t *hash, char *key, char *value){

    if(hash==NULL||key==NULL||value==NULL) return -1;


	if (!hash || !key) return -1;

	int idx = _hash(key, MAX_TABLE_SIZE);

	hashnode_t *node = hash->nodes[idx];

	while (node != NULL) {

		if (strcmp(node->key, key) == 0) {
			break;
		}

		node = node->next;
	}
    if(node == NULL) return 1;

    free(node->value);
    char *kvalue = malloc(strlen(value) + 1);
    memset(kvalue, 0, strlen(value)+1);
    if(kvalue == NULL) return -2;
    strncpy(kvalue, value, strlen(value));
    node->value = kvalue;

	return 0;


}

static int hash_replay_request(kvs_hash_t *hash, resp_request_t *request)
{
	int ret;
	if(request->argc == 3 && strcmp(request->argv[0], "HSET") == 0){
		ret = kvs_hash_set(hash, request->argv[1], request->argv[2]);
		return ret == 1 ? 0 : ret;
	}
	if(request->argc == 2 && strcmp(request->argv[0], "HDEL") == 0){
		ret = kvs_hash_delete(hash, request->argv[1]);
		return ret < 0 ? 0 : ret;
	}
	if(request->argc == 3 && strcmp(request->argv[0], "HMOD") == 0){
		ret = kvs_hash_mod(hash, request->argv[1], request->argv[2]);
		return ret == 1 ? 0 : ret;
	}
	return -1;
}

static int hash_replay_log(kvs_hash_t *hash, const char *path)
{
	int fd = -1, result = -1;
	void *mapping = MAP_FAILED;
	struct stat st;
	size_t offset = 0;
	if(path == NULL || access(path, F_OK) != 0) return 0;
	fd = open(path, O_RDONLY);
	if(fd < 0 || fstat(fd, &st) < 0) goto cleanup;
	if(st.st_size == 0){ result = 0; goto cleanup; }
	if(st.st_size < 0) goto cleanup;
	mapping = mmap(NULL, (size_t)st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
	if(mapping == MAP_FAILED) goto cleanup;
	while(offset < (size_t)st.st_size){
		resp_request_t request = {0};
		size_t consumed = 0;
		int ret = resp_decode_request((const char *)mapping + offset,
			(size_t)st.st_size - offset, &request, &consumed);
		if(ret != RESP_COMPLETE || consumed == 0){ resp_request_free(&request); goto cleanup; }
		ret = hash_replay_request(hash, &request);
		resp_request_free(&request);
		if(ret != 0) goto cleanup;
		offset += consumed;
	}
	result = 0;
cleanup:
	if(mapping != MAP_FAILED) munmap(mapping, (size_t)st.st_size);
	if(fd >= 0) close(fd);
	return result;
}

static int hash_rdb_load(kvs_hash_t *hash, const char *path)
{
	int fd = -1, result = -1;
	void *mapping = MAP_FAILED;
	struct stat st;
	size_t file_len = 0, offset = 0;
	const unsigned char *data;
	fd = open(path, O_RDONLY | O_CREAT, 0644);
	if(fd < 0 || fstat(fd, &st) < 0) goto cleanup;
	file_len = (size_t)st.st_size;
	if(file_len == 0){ result = 0; goto cleanup; }
	mapping = mmap(NULL, file_len, PROT_READ, MAP_PRIVATE, fd, 0);
	if(mapping == MAP_FAILED) goto cleanup;
	data = mapping;
	while(offset < file_len){
		size_t start = offset, payload_len;
		uint32_t key_len, value_len, saved_crc, calc_crc;
		char *key = NULL, *value = NULL;
		if(file_len - offset < sizeof(key_len)) goto record_fail;
		memcpy(&key_len, data + offset, sizeof(key_len)); offset += sizeof(key_len);
		if(key_len > file_len - offset) goto record_fail;
		key = malloc((size_t)key_len + 1);
		if(key == NULL) goto record_fail;
		memcpy(key, data + offset, key_len); key[key_len] = '\0'; offset += key_len;
		if(file_len - offset < sizeof(value_len)) goto record_fail;
		memcpy(&value_len, data + offset, sizeof(value_len)); offset += sizeof(value_len);
		if(value_len > file_len - offset) goto record_fail;
		value = malloc((size_t)value_len + 1);
		if(value == NULL) goto record_fail;
		memcpy(value, data + offset, value_len); value[value_len] = '\0'; offset += value_len;
		payload_len = offset - start;
		if(file_len - offset < sizeof(saved_crc)) goto record_fail;
		memcpy(&saved_crc, data + offset, sizeof(saved_crc)); offset += sizeof(saved_crc);
		calc_crc = (uint32_t)crc32(0, data + start, payload_len);
		if(calc_crc != saved_crc || kvs_hash_set(hash, key, value) != 0) goto record_fail;
		free(key); free(value);
		continue;
record_fail:
		free(key); free(value);
		goto cleanup;
	}
	result = 0;
cleanup:
	if(mapping != MAP_FAILED) munmap(mapping, file_len);
	if(fd >= 0) close(fd);
	return result;
}

static int hash_rdb_save(kvs_hash_t *hash, const char *path)
{
	int fd, ret = -1;
	struct io_uring ring;
	unsigned int pending = 0;
	off_t offset = 0;
	fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
	if(fd < 0) return -1;
	if(io_uring_queue_init(64, &ring, 0) != 0){ close(fd); return -1; }
	for(int i = 0; i < hash->max_slots; i++){
		for(hashnode_t *node = hash->nodes[i]; node != NULL; node = node->next){
			rdb_write_req_t *req = build_record(node->key, node->value, offset);
			if(req == NULL || submit_write(fd, &ring, req) != 0){
				if(req != NULL){ free(req->buf); free(req); }
				goto cleanup;
			}
			offset += (off_t)req->len;
			pending++;
			if(pending == 64){
				if(io_uring_submit(&ring) < 0) goto cleanup;
				while(pending > 0){
					struct io_uring_cqe *cqe;
					if(io_uring_wait_cqe(&ring, &cqe) < 0) goto cleanup;
					int done = handle_write_cqe(fd, &ring, cqe);
					if(done < 0) goto cleanup;
					if(done == 0) pending--;
				}
			}
		}
	}
	if(pending > 0){
		if(io_uring_submit(&ring) < 0) goto cleanup;
		while(pending > 0){
			struct io_uring_cqe *cqe;
			if(io_uring_wait_cqe(&ring, &cqe) < 0) goto cleanup;
			int done = handle_write_cqe(fd, &ring, cqe);
			if(done < 0) goto cleanup;
			if(done == 0) pending--;
		}
	}
	if(fsync(fd) == 0) ret = 0;
cleanup:
	io_uring_queue_exit(&ring);
	close(fd);
	return ret;
}

int kvs_hash_load(kvs_hash_t *hash, const char *path)
{
	char *log_path, *tmplog_path;
	int ret;
	if(hash == NULL || path == NULL) return -1;
	if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0) return hash_rdb_load(hash, path);
	if(strcmp(g_config.PERSISTENCE_MODE, "AOF") != 0) return -1;
	log_path = file2log(path);
	tmplog_path = file2tmplog(path);
	if(log_path == NULL || tmplog_path == NULL){ mem_free(log_path); mem_free(tmplog_path); return -1; }
	ret = hash_replay_log(hash, log_path);
	if(ret == 0) ret = hash_replay_log(hash, tmplog_path);
	mem_free(log_path); mem_free(tmplog_path);
	return ret;
}

int kvs_hash_save(kvs_hash_t *hash, const char *path)
{
	if(hash == NULL || path == NULL) return -1;
	if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0) return hash_rdb_save(hash, path);
	if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0) return 0;
	return -1;
}

#if 0
int main(){

    kvs_hash_create(&hash);
    kvs_hash_set(&hash, "Student1", "hanjinzhi");
    kvs_hash_set(&hash, "Student2", "hjz");
    kvs_hash_set(&hash, "Student3", "h");

    char *value1 = kvs_hash_get(&hash, "Student1");
    printf("Student1: %s\n", value1);

    int res = kvs_hash_mod(&hash, "Student1", "123");
    printf("Student1: %s\n", value1);


    value1 = kvs_hash_get(&hash, "Student1");
    printf("Student1: %s\n", value1);

    char *value3 = kvs_hash_get(&hash, "Student3");
    printf("Student3: %s\n", value3);

    int ret = kvs_hash_delete(&hash, "Student1");
    printf("delete Studen1 ret: %d\n", ret);

    ret = kvs_hash_exist(&hash, "Student1");
    printf("Exist Studen1 ret: %d\n", ret);

    kvs_hash_destroy(&hash);
    return 0;
}

#endif
