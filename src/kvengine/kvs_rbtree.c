


#include <stdio.h>
#include <stdlib.h>
#include <string.h>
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



rbtree_node *rbtree_mini(rbtree *T, rbtree_node *x) {
	while (x->left != T->nil) {
		x = x->left;
	}
	return x;
}

rbtree_node *rbtree_maxi(rbtree *T, rbtree_node *x) {
	while (x->right != T->nil) {
		x = x->right;
	}
	return x;
}

rbtree_node *rbtree_successor(rbtree *T, rbtree_node *x) {
	rbtree_node *y = x->parent;

	if (x->right != T->nil) {
		return rbtree_mini(T, x->right);
	}

	while ((y != T->nil) && (x == y->right)) {
		x = y;
		y = y->parent;
	}
	return y;
}


void rbtree_left_rotate(rbtree *T, rbtree_node *x) {

	rbtree_node *y = x->right;  // x  --> y  ,  y --> x,   right --> left,  left --> right

	x->right = y->left; //1 1
	if (y->left != T->nil) { //1 2
		y->left->parent = x;
	}

	y->parent = x->parent; //1 3
	if (x->parent == T->nil) { //1 4
		T->root = y;
	} else if (x == x->parent->left) {
		x->parent->left = y;
	} else {
		x->parent->right = y;
	}

	y->left = x; //1 5
	x->parent = y; //1 6
}


void rbtree_right_rotate(rbtree *T, rbtree_node *y) {

	rbtree_node *x = y->left;

	y->left = x->right;
	if (x->right != T->nil) {
		x->right->parent = y;
	}

	x->parent = y->parent;
	if (y->parent == T->nil) {
		T->root = x;
	} else if (y == y->parent->right) {
		y->parent->right = x;
	} else {
		y->parent->left = x;
	}

	x->right = y;
	y->parent = x;
}

void rbtree_insert_fixup(rbtree *T, rbtree_node *z) {

	while (z->parent->color == RED) { //z ---> RED
		if (z->parent == z->parent->parent->left) {
			rbtree_node *y = z->parent->parent->right;
			if (y->color == RED) {
				z->parent->color = BLACK;
				y->color = BLACK;
				z->parent->parent->color = RED;

				z = z->parent->parent; //z --> RED
			} else {

				if (z == z->parent->right) {
					z = z->parent;
					rbtree_left_rotate(T, z);
				}

				z->parent->color = BLACK;
				z->parent->parent->color = RED;
				rbtree_right_rotate(T, z->parent->parent);
			}
		}else {
			rbtree_node *y = z->parent->parent->left;
			if (y->color == RED) {
				z->parent->color = BLACK;
				y->color = BLACK;
				z->parent->parent->color = RED;

				z = z->parent->parent; //z --> RED
			} else {
				if (z == z->parent->left) {
					z = z->parent;
					rbtree_right_rotate(T, z);
				}

				z->parent->color = BLACK;
				z->parent->parent->color = RED;
				rbtree_left_rotate(T, z->parent->parent);
			}
		}
		
	}

	T->root->color = BLACK;
}


int rbtree_insert(rbtree *T, rbtree_node *z) {

	rbtree_node *y = T->nil;
	rbtree_node *x = T->root;
#if ENABLE_KEY_CHAR
	int cmp = 0;
#endif

	while (x != T->nil) {
		y = x;

#if ENABLE_KEY_CHAR
		cmp = strcmp(z->key, x->key);
		if(cmp < 0){
			x = x->left;
		}else if(cmp > 0){
			x = x->right;
		}else{
			return 1;
		}
#else
		if (z->key < x->key) {
			x = x->left;
		} else if (z->key > x->key) {
			x = x->right;
		} else { //Exist
			return 1;
		}
#endif		
	}

	z->parent = y;
	if (y == T->nil) {
		T->root = z;
#if	ENABLE_KEY_CHAR
	}else if(cmp < 0){
#else
	}else if (z->key < y->key) {
#endif
		y->left = z;		
	} else {
		y->right = z;
	}

	z->left = T->nil;
	z->right = T->nil;
	z->color = RED;

	rbtree_insert_fixup(T, z);
	return 0;
}

void rbtree_delete_fixup(rbtree *T, rbtree_node *x) {

	while ((x != T->root) && (x->color == BLACK)) {
		if (x == x->parent->left) {

			rbtree_node *w= x->parent->right;
			if (w->color == RED) {
				w->color = BLACK;
				x->parent->color = RED;

				rbtree_left_rotate(T, x->parent);
				w = x->parent->right;
			}

			if ((w->left->color == BLACK) && (w->right->color == BLACK)) {
				w->color = RED;
				x = x->parent;
			} else {

				if (w->right->color == BLACK) {
					w->left->color = BLACK;
					w->color = RED;
					rbtree_right_rotate(T, w);
					w = x->parent->right;
				}

				w->color = x->parent->color;
				x->parent->color = BLACK;
				w->right->color = BLACK;
				rbtree_left_rotate(T, x->parent);

				x = T->root;
			}

		} else {

			rbtree_node *w = x->parent->left;
			if (w->color == RED) {
				w->color = BLACK;
				x->parent->color = RED;
				rbtree_right_rotate(T, x->parent);
				w = x->parent->left;
			}

			if ((w->left->color == BLACK) && (w->right->color == BLACK)) {
				w->color = RED;
				x = x->parent;
			} else {

				if (w->left->color == BLACK) {
					w->right->color = BLACK;
					w->color = RED;
					rbtree_left_rotate(T, w);
					w = x->parent->left;
				}

				w->color = x->parent->color;
				x->parent->color = BLACK;
				w->left->color = BLACK;
				rbtree_right_rotate(T, x->parent);

				x = T->root;
			}

		}
	}

	x->color = BLACK;
}

static void rbtree_transplant(rbtree *T, rbtree_node *u, rbtree_node *v)
{
	if (u->parent == T->nil)
		T->root = v;
	else if (u == u->parent->left)
		u->parent->left = v;
	else
		u->parent->right = v;
	v->parent = u->parent;
}

rbtree_node *rbtree_delete(rbtree *T, rbtree_node *z) {
	rbtree_node *y = z;
	rbtree_node *x;
	unsigned char original_color = y->color;

	if (z->left == T->nil) {
		x = z->right;
		rbtree_transplant(T, z, z->right);
	} else if (z->right == T->nil) {
		x = z->left;
		rbtree_transplant(T, z, z->left);
	} else {
		y = rbtree_mini(T, z->right);
		original_color = y->color;
		x = y->right;
		if (y->parent == z) {
			x->parent = y;
		} else {
			rbtree_transplant(T, y, y->right);
			y->right = z->right;
			y->right->parent = y;
		}
		rbtree_transplant(T, z, y);
		y->left = z->left;
		y->left->parent = y;
		y->color = z->color;
	}

	if (original_color == BLACK) {
		rbtree_delete_fixup(T, x);
	}

	return z;
}

rbtree_node *rbtree_search(rbtree *T, KEY_TYPE key) {

	rbtree_node *node = T->root;
	while (node != T->nil) {
#if ENABLE_KEY_CHAR
		if(strcmp(key, node->key)<0){
			node = node->left;
		}else if(strcmp(key, node->key)>0){
			node = node->right;
		}else{
			return node;
		}
#else
		if (key < node->key) {		
			node = node->left;
		} else if (key > node->key) {
			node = node->right;
		} else {
			return node;
		}	
#endif		
	}
	return T->nil;
}


void rbtree_traversal(rbtree *T, rbtree_node *node) {
	if (node != T->nil) {
		rbtree_traversal(T, node->left);
#if ENABLE_KEY_CHAR
		printf("key:%s, value:%s\n", node->key,  (char *)node->value);

#else
		printf("key:%d, color:%d\n", node->key, node->color);
#endif		
		rbtree_traversal(T, node->right);
	}
}

#if 0
int main() {

#if ENABLE_KEY_CHAR	
	
	char* keyArray[10] = {"ab", "bc", "cd", "de", "ef", "fg", "gh", "hi", "ij", "jk" };
	char* valueArray[10] = {"1a", "2b", "3c", "4d", "5e", "6f", "7g", "8h", "9i", "10j"};

	rbtree *T = (rbtree *)mem_alloc(sizeof(rbtree));
	if (T == NULL) {
		printf("mem_alloc failed\n");
		return -1;
	}
	
	T->nil = (rbtree_node*)mem_alloc(sizeof(rbtree_node));
	T->nil->color = BLACK;
	T->root = T->nil;

	rbtree_node *node = T->nil;
	int i = 0;
	for (i = 0;i < 10;i ++) {
		node = (rbtree_node*)mem_alloc(sizeof(rbtree_node));
		node->key = mem_alloc(strlen(keyArray[i])+1);
		memset(node->key, 0, strlen(keyArray[i])+1);
		strcpy(node->key, keyArray[i]);

		node->value = mem_alloc(strlen(valueArray[i])+1);
		memset(node->value, 0, strlen(valueArray[i])+1);
		strcpy(node->value, valueArray[i]);

		rbtree_insert(T, node);
		
	}

	rbtree_traversal(T, T->root);
	printf("----------------------------------------\n");

	for (i = 0;i < 10;i ++) {

		rbtree_node *node = rbtree_search(T, keyArray[i]);
		rbtree_node *cur = rbtree_delete(T, node);
		mem_free(cur);

		rbtree_traversal(T, T->root);
		printf("----------------------------------------\n");
	}

#else

	int keyrbtree[20] = {24,25,13,35,23, 26,67,47,38,98, 20,19,17,49,12, 21,9,18,14,15};

	rbtree *T = (rbtree *)mem_alloc(sizeof(rbtree));
	if (T == NULL) {
		printf("mem_alloc failed\n");
		return -1;
	}
	
	T->nil = (rbtree_node*)mem_alloc(sizeof(rbtree_node));
	T->nil->color = BLACK;
	T->root = T->nil;

	rbtree_node *node = T->nil;
	int i = 0;
	for (i = 0;i < 20;i ++) {
		node = (rbtree_node*)mem_alloc(sizeof(rbtree_node));
		node->key = keyrbtree[i];
		node->value = NULL;

		rbtree_insert(T, node);
		
	}

	rbtree_traversal(T, T->root);
	printf("----------------------------------------\n");

	for (i = 0;i < 20;i ++) {

		rbtree_node *node = rbtree_search(T, keyrbtree[i]);
		rbtree_node *cur = rbtree_delete(T, node);
		mem_free(cur);

		rbtree_traversal(T, T->root);
		printf("----------------------------------------\n");
	}
	
#endif
	
}
#endif

typedef struct _rbtree kvs_rbtree_t;
kvs_rbtree_t global_rbtree;

static rbtree_node *kvs_rbtree_node_create(const char *key, const char *value)
{
	size_t key_len = strlen(key) + 1;
	size_t value_len = strlen(value) + 1;
	if (key_len > SIZE_MAX - sizeof(rbtree_node) ||
	    value_len > SIZE_MAX - sizeof(rbtree_node) - key_len)
		return NULL;

	rbtree_node *node = mem_alloc(sizeof(*node) + key_len + value_len);
	if (node == NULL)
		return NULL;

	memset(node, 0, sizeof(*node));
	node->key = (char *)(node + 1);
	node->value = node->key + key_len;
	memcpy(node->key, key, key_len);
	memcpy(node->value, value, value_len);
	return node;
}

static void kvs_rbtree_node_replace(kvs_rbtree_t *inst,
				    rbtree_node *node,
				    rbtree_node *replacement)
{
	replacement->color = node->color;
	replacement->parent = node->parent;
	replacement->left = node->left;
	replacement->right = node->right;

	if (node->parent == inst->nil)
		inst->root = replacement;
	else if (node == node->parent->left)
		node->parent->left = replacement;
	else
		node->parent->right = replacement;
	if (node->left != inst->nil)
		node->left->parent = replacement;
	if (node->right != inst->nil)
		node->right->parent = replacement;
}

int kvs_rbtree_create(kvs_rbtree_t *inst, const char *file_path){

	if(inst == NULL || file_path == NULL) return -1;

	inst->nil = (rbtree_node*)mem_calloc(1, sizeof(rbtree_node));
	if(inst->nil == NULL) return -1;
	inst->nil->color = BLACK;
	inst->nil->left = inst->nil;
	inst->nil->right = inst->nil;
	inst->nil->parent = inst->nil;
	inst->root = inst->nil;

	if(access(file_path, F_OK) == 0)
		return kvs_rbtree_load(inst, file_path);

	FILE *fp = fopen(file_path, "wb");
	if(fp == NULL) return -1;
	fclose(fp);

	return 0;
}


void kvs_rbtree_destroy(kvs_rbtree_t *inst){

		if(inst == NULL) return;

		rbtree_node *node = NULL;

		while((node = inst->root)!=inst->nil){
			rbtree_node *mini = rbtree_mini(inst, node);
			rbtree_node *cur = rbtree_delete(inst, mini);
			mem_free(cur);
		}

		mem_free(inst->nil);
}


char* kvs_rbtree_get(kvs_rbtree_t *inst, char *key){

	if(inst==NULL||key==NULL) return NULL;
	rbtree_node *node= rbtree_search(inst, key);
	if(node == NULL) return NULL;
	if(node == inst->nil) return NULL;

	return node->value;

}

int kvs_rbtree_set(kvs_rbtree_t *inst, char *key, char *value){

	if(inst==NULL||key==NULL||value==NULL) {
			return -1;
		}
	rbtree_node *node = kvs_rbtree_node_create(key, value);
	if(node == NULL) return -2;

	/* 插入遍历同时完成查重，避免 SET 先查找再插入的两次树遍历。 */
	if(rbtree_insert(inst, node) != 0){
		mem_free(node);
		return 1;
	}

	return 0;

}

int kvs_rbtree_del(kvs_rbtree_t *inst, char *key){

	if(inst==NULL||key==NULL) return -1;

	rbtree_node *node = rbtree_search(inst, key);
	if(node == inst->nil) return 1;

	rbtree_node *cur = rbtree_delete(inst, node);
	mem_free(cur);

	return 0;
}

int kvs_rbtree_mod(kvs_rbtree_t *inst, char *key, char *value){
	if(inst==NULL||key==NULL||value==NULL) return -1;
	rbtree_node *node = rbtree_search(inst, key);
	if(node == NULL) return 1;
	if(node == inst->nil) return 1;

	rbtree_node *replacement = kvs_rbtree_node_create(key, value);
	if (replacement == NULL) return -2;
	kvs_rbtree_node_replace(inst, node, replacement);
	mem_free(node);

	return 0;
}

int kvs_rbtree_exist(kvs_rbtree_t *inst, char *key){

	if(inst==NULL||key==NULL) return -1;
	rbtree_node *node = rbtree_search(inst, key);
	char *str = kvs_rbtree_get(inst, key);
	if(str == NULL) return 1;
	if(node == inst->nil) return 1;
	
	return 0;

}

static int rbtree_replay_request(kvs_rbtree_t *inst, resp_request_t *request)
{
	int ret;
	if(request->argc == 3 && strcmp(request->argv[0], "SET") == 0){
		ret = kvs_rbtree_set(inst, request->argv[1], request->argv[2]);
		return ret == 1 ? 0 : ret;
	}
	if(request->argc == 2 && strcmp(request->argv[0], "DEL") == 0){
		ret = kvs_rbtree_del(inst, request->argv[1]);
		return ret == 1 ? 0 : ret;
	}
	if(request->argc == 3 && strcmp(request->argv[0], "MOD") == 0){
		ret = kvs_rbtree_mod(inst, request->argv[1], request->argv[2]);
		return ret == 1 ? 0 : ret;
	}
	return -1;
}

static int rbtree_replay_log(kvs_rbtree_t *inst, const char *path)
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
		if(ret != RESP_COMPLETE || consumed == 0){
			resp_request_free(&request);
			goto cleanup;
		}
		if((size_t)st.st_size - offset - consumed < sizeof(uint32_t)){
			resp_request_free(&request);
			goto cleanup;
		}
		uint32_t saved_crc;
		memcpy(&saved_crc, (const char *)mapping + offset + consumed, sizeof(saved_crc));
		uint32_t calc_crc = (uint32_t)crc32(0,
			(const Bytef *)mapping + offset, (uInt)consumed);
		if(saved_crc != calc_crc){
			resp_request_free(&request);
			goto cleanup;
		}
		ret = rbtree_replay_request(inst, &request);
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

static int rbtree_rdb_load(kvs_rbtree_t *inst, const char *path)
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

		if(file_len - offset < sizeof(key_len)) 
			goto record_fail;

		memcpy(&key_len, data + offset, sizeof(key_len)); 
		offset += sizeof(key_len);
		if(key_len > data_len - offset)
			goto record_fail;

		key = mem_alloc((size_t)key_len + 1);
		if(key == NULL) goto record_fail;

		memcpy(key, data + offset, key_len); key[key_len] = '\0'; 
		offset += key_len;
		if(file_len - offset < sizeof(value_len)) 
			goto record_fail;
	
		memcpy(&value_len, data + offset, sizeof(value_len)); offset += sizeof(value_len);
		if(value_len > data_len - offset)
			goto record_fail;

		value = mem_alloc((size_t)value_len + 1);
		if(value == NULL) goto record_fail;
		memcpy(value, data + offset, value_len); value[value_len] = '\0'; 
			offset += value_len;
		payload_len = offset - start;

		if (strcmp(g_config.CHECK_MODE, "single") == 0) {
			if(data_len - offset < sizeof(saved_crc)) goto record_fail;
			memcpy(&saved_crc, data + offset, sizeof(saved_crc));
			offset += sizeof(saved_crc);
			calc_crc = (uint32_t)crc32(0, data + start, payload_len);
			if(calc_crc != saved_crc) goto record_fail;
		} else {
			total_crc = (uint32_t)crc32(total_crc, data + start, payload_len);
		}
		if(kvs_rbtree_set(inst, key, value) != 0) goto record_fail;

		mem_free(key); 
		mem_free(value);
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

static int rbtree_rdb_save(kvs_rbtree_t *inst, const char *path)
{
	int fd, ret = -1;
	struct io_uring ring;
	unsigned int pending = 0;
	off_t offset = 0;

	fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
	if(fd < 0) return -1;
	if(io_uring_queue_init(KVS_PERSIST_QUEUE_DEPTH, &ring, 0) != 0){ close(fd); return -1; }

	for(rbtree_node *node = inst->root == inst->nil ? inst->nil : rbtree_mini(inst, inst->root);
		node != inst->nil; node = rbtree_successor(inst, node)){
		rdb_write_req_t *req = build_record(node->key, (const char *)node->value, offset);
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

int kvs_rbtree_load(kvs_rbtree_t *inst, const char *path)
{
	char *log_path;
	int ret;
	if(inst == NULL || path == NULL) return -1;
	if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0) return rbtree_rdb_load(inst, path);
	if(strcmp(g_config.PERSISTENCE_MODE, "AOF") != 0) return -1;
	log_path = file2log(path);
	if(log_path == NULL){
		 mem_free(log_path); return -1; 
	}
	ret = rbtree_replay_log(inst, log_path);
	mem_free(log_path);
	return ret;
}

int kvs_rbtree_save(kvs_rbtree_t *inst, const char *path)
{
	if(inst == NULL || path == NULL) return -1;
	if(strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0) return rbtree_rdb_save(inst, path);
	if(strcmp(g_config.PERSISTENCE_MODE, "AOF") == 0) return 0;
	return -1;
}
