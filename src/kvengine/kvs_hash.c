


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
#include "../persist/kvs_aof.h"
#include "../persist/kvs_rdb.h"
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

static uint64_t hash_key(const char *key, size_t key_len)//FNV-1a 算法: 将键的字节内容转换成一个 64 位无符号哈希值
{
	uint64_t hash = UINT64_C(14695981039346656037);
	for (size_t i = 0; i < key_len; i++) {
		hash ^= (unsigned char)key[i];
		hash *= UINT64_C(1099511628211);
	}
	return hash;
}

static int hash_index(uint64_t hash, int size)//把 64 位 hash 值映射到 [0, size-1]，得到哈希表下标
{
	if (((unsigned int)size & ((unsigned int)size - 1U)) == 0)
		return (int)(hash & ((uint64_t)(unsigned int)size - 1U));
	return (int)(hash % (uint64_t)(unsigned int)size);
}

static int hash_node_matches(const hashnode_t *node, const char *key,
			     uint32_t key_len, uint64_t hash)//判断哈希节点是不是目标 key, 规避哈希碰撞
{
	return node->hash == hash && node->key_len == key_len &&
	       memcmp(node->key, key, key_len) == 0;
}

static int kvs_hash_resize(kvs_hash_t *hash, int new_slots)	//扩容（重哈希）函数，线性探测哈希表
{
	if (hash == NULL || hash->nodes == NULL ||
	    new_slots < MAX_TABLE_SIZE)
		return -1;

	hashnode_t **new_nodes = mem_calloc((size_t)new_slots, sizeof(*new_nodes));
	if (new_nodes == NULL)
		return -1;

	for (int i = 0; i < hash->max_slots; i++) { //遍历旧表所有槽：跳过空、墓碑标记，拿到有效节点
		hashnode_t *node = hash->nodes[i];
		if (node == NULL || node == KVS_HASH_TOMBSTONE)
			continue;
		int idx = hash_index(node->hash, new_slots);//用 hash_index 算出该节点在新表的下标，线性探测找空位放节点, new_slots是 2 的幂
		while (new_nodes[idx] != NULL)
			idx = (idx + 1) & (new_slots - 1);
		new_nodes[idx] = node;
	}

	mem_free(hash->nodes);//释放旧节点数组，替换成新数组，更新 max_slots、used
	hash->nodes = new_nodes;//只移动 hashnode_t  指针，key/value 不拷贝
	hash->max_slots = new_slots;
	hash->used = hash->count;
	return 0;
}

static int hash_find_slot(const kvs_hash_t *hash, const char *key,
			  uint32_t key_len, uint64_t key_hash, int *found)//线性探测查找槽位
{
	int idx = hash_index(key_hash, hash->max_slots);//先用 hash_index 算出起始下标
	int first_tombstone = -1;

	for (int probes = 0; probes < hash->max_slots; probes++) {//循环探测
		hashnode_t *node = hash->nodes[idx];
		if (node == NULL) {//NULL：空槽，没找到；优先返回之前记下的第一个墓碑位置（给插入复用），没有墓碑就返回这个空槽
			*found = 0;
			return first_tombstone >= 0 ? first_tombstone : idx;
		}
		if (node == KVS_HASH_TOMBSTONE) {//KVS_HASH_TOMBSTONE：删除标记，记录第一个墓碑下标，继续往后搜（不能停，后面可能有目标）
			if (first_tombstone < 0)
				first_tombstone = idx;
		} else if (hash_node_matches(node, key, key_len, key_hash)) {//节点匹配：found=1，返回当前下标
			*found = 1;
			return idx;
		}
		idx = (idx + 1) & (hash->max_slots - 1);
	}

	*found = 0;
	return first_tombstone;
}

static void kvs_hash_maybe_shrink(kvs_hash_t *hash)//低负载缩容
{
	int target_slots;

	if (hash == NULL || hash->max_slots <= MAX_TABLE_SIZE)//空指针 / 已经是最小容量 MAX_TABLE_SIZE，直接返回
		return;

	target_slots = hash->max_slots;
	while (target_slots > MAX_TABLE_SIZE &&
	       (size_t)hash->count * 8U < (size_t)target_slots)//低负载尝试减半缩容：负载<12.5%（count * 8 < target_slots）就持续`target_slots /= 2，不能小于下限
		target_slots /= 2;

	if (target_slots != hash->max_slots)//如果算出的目标槽数不等于当前，调用 kvs_hash_resize 重哈希缩容
		(void)kvs_hash_resize(hash, target_slots);
	else if (hash->used > hash->count * 2 &&
		 hash->used > hash->max_slots / 4)//否则检查墓碑太多used（占用槽，含墓碑）远大于有效 count，且占用槽超过表 1/4，原地重排当前大小的表，清理墓碑碎片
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



// 插入
int kvs_hash_set(kvs_hash_t *hash, char *key, char *value) {
    if (!key || !value) return -1;
    return kvs_hash_set_len(hash, key, strlen(key), value, strlen(value));
}

int kvs_hash_set_len(kvs_hash_t *hash, const char *key, size_t key_size,
                     const char *value, size_t value_size) {

	if (!hash || !key || !value) return -1;

	if (key_size > UINT32_MAX || value_size > UINT32_MAX) return -1;
	uint32_t key_len = (uint32_t)key_size;
	uint64_t key_hash = hash_key(key, key_len);
	int found;
	int idx = hash_find_slot(hash, key, key_len, key_hash, &found);//算出 key_len + FNV‑1a key_hash，调用 hash_find_slot
	if (found)
		return 1;//如果 found=1：key 已存在，直接返回 1

	if ((size_t)(hash->used + 1) * 10U >
	    (size_t)hash->max_slots * 7U) //(used+1)*10 > max_slots*7，即占用率 ≥70%时，扩容为原来两倍；扩容后重新找 idx
		{
		if (hash->max_slots > INT32_MAX / 2 ||
		    kvs_hash_resize(hash, hash->max_slots * 2) != 0)
			return -1;
		idx = hash_find_slot(hash, key, key_len, key_hash, &found);
	}
	if (idx < 0)
		return -1;


	hashnode_t *new_node = _create_node(key, key_len, value,
	                                        (uint32_t)value_size, key_hash);//分配节点并插入
	if(new_node == NULL) return -1;
	if (hash->nodes[idx] == NULL)
		hash->used++;
	hash->nodes[idx] = new_node;
	
	hash->count ++;

	return 0;
}


char *kvs_hash_get(kvs_hash_t *hash, char *key) {
    size_t value_len;
    return key ? kvs_hash_get_len(hash, key, strlen(key), &value_len) : NULL;
}

char *kvs_hash_get_len(kvs_hash_t *hash, const char *key, size_t key_size,
                       size_t *value_len) {
    if (value_len) *value_len = 0;
    if (!hash || !key || !value_len || key_size > UINT32_MAX) return NULL;
    uint32_t key_len = (uint32_t)key_size;
    uint64_t key_hash = hash_key(key, key_len);
    int found;
    int idx = hash_find_slot(hash, key, key_len, key_hash, &found);
    if (!found || idx < 0) return NULL;
    *value_len = hash->nodes[idx]->value_len;
    return hash->nodes[idx]->value;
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

static int hash_replay_request(kvs_hash_t *hash, resp_request_t *request) //日志重放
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
	mapping = mmap(NULL, (size_t)st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);//mmap 把整个日志映射到内存，方便读
	if(mapping == MAP_FAILED) goto cleanup;
	while(offset < (size_t)st.st_size){//循环逐条解析日志, 计算对比crc, 执行hash_replay_request重放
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
	if (strcmp(g_config.CHECK_MODE, "all") == 0) {//区分校验模式: all模式不做单条校验，全部记录累加计算一个总 CRC；文件末尾存总 CRC，最后统一校验。此时 data_len 减掉末尾 4 字节总 CRC。
		if (file_len < sizeof(uint32_t)) goto cleanup;
		data_len -= sizeof(uint32_t);
	}
	if(file_len == 0){ result = 0; goto cleanup; }
	mapping = mmap(NULL, file_len, PROT_READ, MAP_PRIVATE, fd, 0);////mmap 把整个快照映射到内存，方便读
	if(mapping == MAP_FAILED) goto cleanup;
	data = mapping;
	uint32_t total_crc = (uint32_t)crc32(0, Z_NULL, 0);
	uint32_t final_saved_crc = 0;
	while(offset < data_len){//循环逐条解析记录, 单条格式：key_len(4B) + key + value_len(4B) + value
		size_t start = offset, payload_len;
		uint32_t key_len, value_len, saved_crc, calc_crc;
		char *key = NULL, *value = NULL;

		if(file_len - offset < sizeof(key_len)) goto record_fail;
		memcpy(&key_len, data + offset, sizeof(key_len)); offset += sizeof(key_len);
		if(key_len > data_len - offset) goto record_fail;
		key = mem_alloc((size_t)key_len + 1);
		if(key == NULL) goto record_fail;
		memcpy(key, data + offset, key_len); key[key_len] = '\0'; offset += key_len;//读出 key 长度、拷贝 key，补 \0

		if(file_len - offset < sizeof(value_len)) goto record_fail;
		memcpy(&value_len, data + offset, sizeof(value_len)); offset += sizeof(value_len);
		if(value_len > data_len - offset) goto record_fail;
		value = mem_alloc((size_t)value_len + 1);
		if(value == NULL) goto record_fail;
		memcpy(value, data + offset, value_len); value[value_len] = '\0'; offset += value_len;//读出 value 长度、拷贝 value，补 \0

		payload_len = offset - start;
		if (strcmp(g_config.CHECK_MODE, "single") == 0) {//按模式做 CRC 校验
			if(data_len - offset < sizeof(saved_crc)) goto record_fail;
			memcpy(&saved_crc, data + offset, sizeof(saved_crc)); offset += sizeof(saved_crc);
			calc_crc = (uint32_t)crc32(0, data + start, payload_len);
			if(calc_crc != saved_crc) goto record_fail;
		} else {
			total_crc = (uint32_t)crc32(total_crc, data + start, payload_len);
		}

		if(kvs_hash_set(hash, key, value) != 0) goto record_fail;//调用 kvs_hash_set 插入哈希表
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
	rdb_batch_writer_t writer;
	int writer_initialized = 0;
	int serializing = 0;
	uint64_t phase_start;

	phase_start = rdb_metrics_now_ns();
	fd = rdb_snapshot_fd_prepare(path);//调用 rdb_snapshot_fd_prepare 拿到快照文件 fd
	rdb_save_metrics_add_open(rdb_metrics_now_ns() - phase_start);
	if(fd < 0) return -1;
	phase_start = rdb_metrics_now_ns();
	if(rdb_batch_writer_init(&writer, fd) != 0) goto cleanup;//初始化批量写入器 rdb_batch_writer_init
	rdb_save_metrics_add_writer_init(rdb_metrics_now_ns() - phase_start);
	writer_initialized = 1;
	rdb_save_metrics_serialize_begin();
	serializing = 1;
	for(int i = 0; i < hash->max_slots; i++){//遍历哈希表所有槽
		hashnode_t *node = hash->nodes[i];
		if (node != NULL && node != KVS_HASH_TOMBSTONE &&
		    rdb_batch_writer_append(&writer, node->key, node->key_len,
		                            node->value, node->value_len) != 0)//跳过 NULL 和墓碑，有效节点调用 rdb_batch_writer_append 写入 key、value
			goto cleanup;
	}
	rdb_save_metrics_serialize_end();
	serializing = 0;
	if(rdb_batch_writer_finish(&writer) == 0 && rdb_snapshot_fd_commit(fd, path) == 0) ret = 0;
cleanup:
	if(serializing) rdb_save_metrics_serialize_end();
	if(writer_initialized) {//统一清理：销毁 writer、释放 fd
		phase_start = rdb_metrics_now_ns();
		rdb_batch_writer_destroy(&writer);
		rdb_save_metrics_add_writer_destroy(rdb_metrics_now_ns() - phase_start);
	}
	phase_start = rdb_metrics_now_ns();
	rdb_snapshot_fd_release(fd);
	rdb_save_metrics_add_close(rdb_metrics_now_ns() - phase_start);
	return ret;
}

int kvs_hash_load(kvs_hash_t *hash, const char *path)//持久化加载入口
{
	char *log_path;
	int ret;
	if(hash == NULL || path == NULL) return -1;
	if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0) return hash_rdb_load(hash, path);
	if(strcmp(g_config.PERSISTENCE_MODE, "AOF") != 0) return -1;
	log_path = kvs_aof_path(path);
	if(log_path == NULL){ mem_free(log_path); return -1; }
	ret = hash_replay_log(hash, log_path);
	mem_free(log_path);
	return ret;
}

int kvs_hash_save(kvs_hash_t *hash, const char *path)//持久化保存入口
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
    /* 已禁用日志：
printf("Student1: %s\n", value1)
*/ (void)0;

    int res = kvs_hash_mod(&hash, "Student1", "123");
    /* 已禁用日志：
printf("Student1: %s\n", value1)
*/ (void)0;


    value1 = kvs_hash_get(&hash, "Student1");
    /* 已禁用日志：
printf("Student1: %s\n", value1)
*/ (void)0;

    char *value3 = kvs_hash_get(&hash, "Student3");
    /* 已禁用日志：
printf("Student3: %s\n", value3)
*/ (void)0;

    int ret = kvs_hash_delete(&hash, "Student1");
    /* 已禁用日志：
printf("delete Studen1 ret: %d\n", ret)
*/ (void)0;

    ret = kvs_hash_exist(&hash, "Student1");
    /* 已禁用日志：
printf("Exist Studen1 ret: %d\n", ret)
*/ (void)0;

    kvs_hash_destroy(&hash);
    return 0;
}

#endif
