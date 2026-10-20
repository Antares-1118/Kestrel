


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
static uint64_t hash_key(const char *key, size_t key_len)
{
	uint64_t hash = UINT64_C(14695981039346656037);
	for (size_t i = 0; i < key_len; i++) {
		hash ^= (unsigned char)key[i];
		hash *= UINT64_C(1099511628211);
	}
	return hash;
}

static int hash_index(uint64_t hash, int size)
{
	if (((unsigned int)size & ((unsigned int)size - 1U)) == 0)
		return (int)(hash & ((uint64_t)(unsigned int)size - 1U));
	return (int)(hash % (uint64_t)(unsigned int)size);
}

static int hash_node_matches(const hashnode_t *node, const char *key,
			     uint32_t key_len, uint64_t hash)
{
	return node->hash == hash && node->key_len == key_len &&
	       memcmp(node->key, key, key_len) == 0;
}

static int kvs_hash_resize(kvs_hash_t *hash, int new_slots)
{
	if (hash == NULL || hash->nodes == NULL ||
	    new_slots < MAX_TABLE_SIZE)
		return -1;

	hashnode_t **new_nodes = mem_calloc((size_t)new_slots, sizeof(*new_nodes));
	if (new_nodes == NULL)
		return -1;

	/* 重新探测槽位，不复制 key 和 value。 */
	for (int i = 0; i < hash->max_slots; i++) {
		hashnode_t *node = hash->nodes[i];
		if (node == NULL || node == KVS_HASH_TOMBSTONE)
			continue;
		int idx = hash_index(node->hash, new_slots);
		while (new_nodes[idx] != NULL)
			idx = (idx + 1) & (new_slots - 1);
		new_nodes[idx] = node;
	}

	mem_free(hash->nodes);
	hash->nodes = new_nodes;
	hash->max_slots = new_slots;
	hash->used = hash->count;
	return 0;
}

static int hash_find_slot(const kvs_hash_t *hash, const char *key,
			  uint32_t key_len, uint64_t key_hash, int *found)
{
	int idx = hash_index(key_hash, hash->max_slots);
	int first_tombstone = -1;

	for (int probes = 0; probes < hash->max_slots; probes++) {
		hashnode_t *node = hash->nodes[idx];
		if (node == NULL) {
			*found = 0;
			return first_tombstone >= 0 ? first_tombstone : idx;
		}
		if (node == KVS_HASH_TOMBSTONE) {
			if (first_tombstone < 0)
				first_tombstone = idx;
		} else if (hash_node_matches(node, key, key_len, key_hash)) {
			*found = 1;
			return idx;
		}
		idx = (idx + 1) & (hash->max_slots - 1);
	}

	*found = 0;
	return first_tombstone;
}

static void kvs_hash_maybe_shrink(kvs_hash_t *hash)
{
	int target_slots;

	if (hash == NULL || hash->max_slots <= MAX_TABLE_SIZE)
		return;

	target_slots = hash->max_slots;
	/* 负载低于 12.5% 时缩容，和 75% 的扩容阈值保持滞回。 */
	while (target_slots > MAX_TABLE_SIZE &&
	       (size_t)hash->count * 8U < (size_t)target_slots)
		target_slots /= 2;

	if (target_slots != hash->max_slots)
		(void)kvs_hash_resize(hash, target_slots);
	else if (hash->used > hash->count * 2 &&
		 hash->used > hash->max_slots / 4)
		(void)kvs_hash_resize(hash, hash->max_slots);
}

static hashnode_t *_create_node(const char *key, uint32_t key_len,
			       const char *value, uint32_t value_len,
			       uint64_t hash) {
	size_t key_size = (size_t)key_len + 1;
	size_t value_size = (size_t)value_len + 1;
	if (key_size > SIZE_MAX - sizeof(hashnode_t) ||
	    value_size > SIZE_MAX - sizeof(hashnode_t) - key_size)
		return NULL;

	/* 节点、key、value 使用同一连续内存块。 */
	hashnode_t *node = mem_alloc(sizeof(*node) + key_size + value_size);
	if (node == NULL)
		return NULL;
	node->key = (char *)(node + 1);
	node->value = node->key + key_size;
	memcpy(node->key, key, key_len);
	node->key[key_len] = '\0';
	memcpy(node->value, value, value_len);
	node->value[value_len] = '\0';
	node->hash = hash;
	node->key_len = key_len;
	node->value_len = value_len;

	return node;
}


//
int kvs_hash_create(kvs_hash_t *hash, const char *file_path) {

	if (!hash || !file_path) return -1;

	hash->nodes = (hashnode_t**)mem_calloc(MAX_TABLE_SIZE, sizeof(hashnode_t*));
	if (!hash->nodes) return -1;

	hash->max_slots = MAX_TABLE_SIZE;
	hash->count = 0;
	hash->used = 0;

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
		if (node != NULL && node != KVS_HASH_TOMBSTONE)
			mem_free(node);
	}

	mem_free(hash->nodes);
	
}



// mp
int kvs_hash_set(kvs_hash_t *hash, char *key, char *value) {

	if (!hash || !key || !value) return -1;

	size_t key_size = strlen(key);
	if (key_size > UINT32_MAX) return -1;
	uint32_t key_len = (uint32_t)key_size;
	uint64_t key_hash = hash_key(key, key_len);
	int found;
	int idx = hash_find_slot(hash, key, key_len, key_hash, &found);
	if (found)
		return 1;

	/* 开放寻址在槽位占用率达到约 70% 前扩容。 */
	if ((size_t)(hash->used + 1) * 10U >
	    (size_t)hash->max_slots * 7U) {
		if (hash->max_slots > INT32_MAX / 2 ||
		    kvs_hash_resize(hash, hash->max_slots * 2) != 0)
			return -1;
		idx = hash_find_slot(hash, key, key_len, key_hash, &found);
	}
	if (idx < 0)
		return -1;

	size_t value_size = strlen(value);
	if (value_size > UINT32_MAX) return -1;
	hashnode_t *new_node = _create_node(key, key_len, value,
	                                        (uint32_t)value_size, key_hash);
	if(new_node == NULL) return -1;
	if (hash->nodes[idx] == NULL)
		hash->used++;
	hash->nodes[idx] = new_node;
	
	hash->count ++;

	return 0;
}


char * kvs_hash_get(kvs_hash_t *hash, char *key) {

	if (!hash || !key) return NULL;

	size_t key_size = strlen(key);
	if (key_size > UINT32_MAX) return NULL;
	uint32_t key_len = (uint32_t)key_size;
	uint64_t key_hash = hash_key(key, key_len);
	int found;
	int idx = hash_find_slot(hash, key, key_len, key_hash, &found);
	return found && idx >= 0 ? hash->nodes[idx]->value : NULL;

}


int kvs_hash_count(kvs_hash_t *hash) {
	return hash->count;
}

int kvs_hash_delete(kvs_hash_t *hash, char *key) {
	if (!hash || !key) return -2;

	size_t key_size = strlen(key);
	if (key_size > UINT32_MAX) return -2;
	uint32_t key_len = (uint32_t)key_size;
	uint64_t key_hash = hash_key(key, key_len);
	int found;
	int idx = hash_find_slot(hash, key, key_len, key_hash, &found);
	if (!found || idx < 0)
		return -1;

	hashnode_t *node = hash->nodes[idx];
	hash->nodes[idx] = KVS_HASH_TOMBSTONE;
	mem_free(node);
	hash->count--;
	kvs_hash_maybe_shrink(hash);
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

	size_t key_size = strlen(key);
	if (key_size > UINT32_MAX) return -1;
	uint32_t key_len = (uint32_t)key_size;
	uint64_t key_hash = hash_key(key, key_len);
	int found;
	int idx = hash_find_slot(hash, key, key_len, key_hash, &found);
	if (!found || idx < 0) return 1;

	hashnode_t *old_node = hash->nodes[idx];
	size_t value_size = strlen(value);
	if (value_size > UINT32_MAX) return -1;
	hashnode_t *new_node = _create_node(old_node->key, old_node->key_len,
	                                        value, (uint32_t)value_size,
	                                        old_node->hash);
	if(new_node == NULL) return -2;
	hash->nodes[idx] = new_node;
	mem_free(old_node);

	return 0;


}

static int hash_replay_request(kvs_hash_t *hash, resp_request_t *request)
{
	int ret;
	if(request->argc == 3 && strcmp(request->argv[0], "SET") == 0){
		ret = kvs_hash_set(hash, request->argv[1], request->argv[2]);
		return ret == 1 ? 0 : ret;
	}
	if(request->argc == 2 && strcmp(request->argv[0], "DEL") == 0){
		ret = kvs_hash_delete(hash, request->argv[1]);
		return ret < 0 ? 0 : ret;
	}
	if(request->argc == 3 && strcmp(request->argv[0], "MOD") == 0){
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
		if((size_t)st.st_size - offset - consumed < sizeof(uint32_t)){
			resp_request_free(&request);
			goto cleanup;
		}
		uint32_t saved_crc;
		memcpy(&saved_crc, (const char *)mapping + offset + consumed, sizeof(saved_crc));
		uint32_t calc_crc = (uint32_t)crc32(0,
			(const Bytef *)mapping + offset, (uInt)consumed);
		if(saved_crc != calc_crc){ resp_request_free(&request); goto cleanup; }
		ret = hash_replay_request(hash, &request);
		resp_request_free(&request);
		if(ret != 0) goto cleanup;
		offset += consumed + sizeof(saved_crc);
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
	size_t data_len = file_len;
	if (strcmp(g_config.CHECK_MODE, "all") == 0) {
		if (file_len < sizeof(uint32_t)) goto cleanup;
		data_len -= sizeof(uint32_t);
	}
	if(file_len == 0){ result = 0; goto cleanup; }
	mapping = mmap(NULL, file_len, PROT_READ, MAP_PRIVATE, fd, 0);
	if(mapping == MAP_FAILED) goto cleanup;
	data = mapping;
	uint32_t total_crc = (uint32_t)crc32(0, Z_NULL, 0);
	uint32_t final_saved_crc = 0;
	while(offset < data_len){
		size_t start = offset, payload_len;
		uint32_t key_len, value_len, saved_crc, calc_crc;
		char *key = NULL, *value = NULL;
		if(file_len - offset < sizeof(key_len)) goto record_fail;
		memcpy(&key_len, data + offset, sizeof(key_len)); offset += sizeof(key_len);
		if(key_len > data_len - offset) goto record_fail;
		key = mem_alloc((size_t)key_len + 1);
		if(key == NULL) goto record_fail;
		memcpy(key, data + offset, key_len); key[key_len] = '\0'; offset += key_len;
		if(file_len - offset < sizeof(value_len)) goto record_fail;
		memcpy(&value_len, data + offset, sizeof(value_len)); offset += sizeof(value_len);
		if(value_len > data_len - offset) goto record_fail;
		value = mem_alloc((size_t)value_len + 1);
		if(value == NULL) goto record_fail;
		memcpy(value, data + offset, value_len); value[value_len] = '\0'; offset += value_len;
		payload_len = offset - start;
		if (strcmp(g_config.CHECK_MODE, "single") == 0) {
			if(data_len - offset < sizeof(saved_crc)) goto record_fail;
			memcpy(&saved_crc, data + offset, sizeof(saved_crc)); offset += sizeof(saved_crc);
			calc_crc = (uint32_t)crc32(0, data + start, payload_len);
			if(calc_crc != saved_crc) goto record_fail;
		} else {
			total_crc = (uint32_t)crc32(total_crc, data + start, payload_len);
		}
		if(kvs_hash_set(hash, key, value) != 0) goto record_fail;
		mem_free(key); mem_free(value);
		continue;
record_fail:
		mem_free(key); mem_free(value);
		goto cleanup;
	}
	if (strcmp(g_config.CHECK_MODE, "all") == 0) {
		memcpy(&final_saved_crc, data + data_len, sizeof(final_saved_crc));
		if (final_saved_crc != total_crc) goto cleanup;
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
	fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
	if(fd < 0) return -1;
	if(io_uring_queue_init(KVS_PERSIST_QUEUE_DEPTH, &ring, 0) != 0){ close(fd); return -1; }
	for(int i = 0; i < hash->max_slots; i++){
			hashnode_t *node = hash->nodes[i];
			if (node != NULL && node != KVS_HASH_TOMBSTONE) {
				rdb_write_req_t *req = build_record(node->key, node->value, offset);
			if(req == NULL || submit_write(fd, &ring, req) != 0){
				if(req != NULL){ mem_free(req->buf); mem_free(req); }
				goto cleanup;
			}
			offset += (off_t)req->len;
			pending++;
			if(pending == KVS_PERSIST_QUEUE_DEPTH){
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
	if (strcmp(g_config.CHECK_MODE, "all") == 0) {
		off_t file_len = lseek(fd, 0, SEEK_END);
		uint8_t *buf = NULL;
		if (file_len < 0) goto cleanup;
		if (file_len > 0) {
			buf = malloc((size_t)file_len);
			if (buf == NULL) goto cleanup;
		}
		ssize_t n = file_len == 0 ? 0 : pread(fd, buf, (size_t)file_len, 0);
		if (n != file_len) { free(buf); goto cleanup; }
		uint32_t crc = (uint32_t)crc32(0L, buf, (uInt)file_len);
		free(buf);
		if (pwrite(fd, &crc, sizeof(crc), file_len) != sizeof(crc)) goto cleanup;
	}
	if(fsync(fd) == 0) ret = 0;
cleanup:
	io_uring_queue_exit(&ring);
	close(fd);
	return ret;
}

int kvs_hash_load(kvs_hash_t *hash, const char *path)
{
	char *log_path;
	int ret;
	if(hash == NULL || path == NULL) return -1;
	if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0) return hash_rdb_load(hash, path);
	if(strcmp(g_config.PERSISTENCE_MODE, "AOF") != 0) return -1;
	log_path = file2log(path);
	if(log_path == NULL){ mem_free(log_path); return -1; }
	ret = hash_replay_log(hash, log_path);
	mem_free(log_path);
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
