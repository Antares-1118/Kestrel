#include "kvs_sync.h"
#include "kvstore.h"

static int snapshot_append(char **buffer, off_t *offset,
                           size_t *capacity,
                           const char *key, const char *value)
{
    rdb_write_req_t *req = build_record_sv(key, value, *offset);
    if (req == NULL)
        return -1;
    if (*offset < 0 || (size_t)*offset > SIZE_MAX - req->len) {
        mem_free(req->buf);
        mem_free(req);
        return -1;
    }

    size_t new_length = (size_t)*offset + req->len;
    if (new_length > *capacity) {
        size_t new_capacity = *capacity == 0 ? 4096 : *capacity;
        while (new_capacity < new_length) {
            if (new_capacity > SIZE_MAX / 2) {
                new_capacity = new_length;
                break;
            }
            new_capacity *= 2;
        }
        char *new_buffer = mem_realloc(*buffer, new_capacity);
        if (new_buffer == NULL) {
            mem_free(req->buf);
            mem_free(req);
            return -1;
        }
        *buffer = new_buffer;
        *capacity = new_capacity;
    }

    if (*buffer == NULL) {
        mem_free(req->buf);
        mem_free(req);
        return -1;
    }

    memcpy(*buffer + (size_t)*offset, req->buf, req->len);
    *offset += (off_t)req->len;
    mem_free(req->buf);
    mem_free(req);
    return 0;
}

int kvs_rdma_rdb_create(void *inst, char **out_buf, size_t *out_len)
{
    char *rdb_buf = NULL;
    off_t offset = 0;
    size_t capacity = 0;

    if (inst == NULL || out_buf == NULL || out_len == NULL)
        return -1;

    /* 网络快照固定使用逐条 CRC，不能受本地 CHECK_MODE=all 影响。 */
    if (strcmp(g_config.ENGINE, "ARRAY") == 0) {
        kvs_array_t *array = inst;
        for (int i = 0; i < array->total; ++i) {
            if (snapshot_append(&rdb_buf, &offset, &capacity, array->table[i].key,
                                array->table[i].value) != 0)
                goto fail;
        }
    } else if (strcmp(g_config.ENGINE, "RBTREE") == 0) {
        kvs_rbtree_t *tree = inst;
        rbtree_node *node = tree->root == tree->nil
            ? tree->nil : rbtree_mini(tree, tree->root);
        for (; node != tree->nil; node = rbtree_successor(tree, node)) {
            if (snapshot_append(&rdb_buf, &offset, &capacity, node->key,
                                (const char *)node->value) != 0)
                goto fail;
        }
    } else if (strcmp(g_config.ENGINE, "HASH") == 0) {
        kvs_hash_t *hash = inst;
        for (int i = 0; i < hash->max_slots; ++i) {
            hashnode_t *node = hash->nodes[i];
            if (node == NULL || node == KVS_HASH_TOMBSTONE)
                continue;
            if (snapshot_append(&rdb_buf, &offset, &capacity, node->key,
                                node->value) != 0)
                goto fail;
        }
    } else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) {
        kvs_skiptable_t *table = inst;
        for (kvs_st_node_t *node = table->sentinel_node->next[0];
             node != NULL; node = node->next[0]) {
            if (snapshot_append(&rdb_buf, &offset, &capacity, node->key,
                                node->value) != 0)
                goto fail;
        }
    } else {
        goto fail;
    }

    *out_buf = rdb_buf;
    *out_len = (size_t)offset;
    return 0;

fail:
    mem_free(rdb_buf);
    return -1;
}

int kvs_rdma_rdb_load(void *inst, const char *rdb_buf, size_t buf_len){
	if (inst == NULL || rdb_buf == NULL)
		return -1;

    if(strcmp(g_config.ENGINE, "ARRAY")==0){
        size_t offset = 0;
        char *tmp_buf = mem_alloc(buf_len);
        if (buf_len != 0 && tmp_buf == NULL) return -1;
        if (buf_len != 0) memcpy(tmp_buf, rdb_buf, buf_len);
        while(offset < buf_len){
            size_t record_start = offset;
            uint32_t key_len, value_len, saved_crc;
            char *key = NULL;
            char *value = NULL;       

            if(buf_len - offset < sizeof(uint32_t))
                return -1;
            memcpy(&key_len, tmp_buf + offset, sizeof(key_len));
            offset += sizeof(key_len);

            if(key_len > buf_len - offset)
                return -1;
            
            key = mem_alloc(key_len + 1);
            if(key == NULL) return -1;
            memcpy(key, tmp_buf + offset ,key_len);
            key[key_len] = '\0';
            offset += key_len;

            if(buf_len - offset < sizeof(uint32_t))
                return -1;
            
            memcpy(&value_len, tmp_buf + offset, sizeof(value_len));
            offset += sizeof(value_len);

            if(value_len > buf_len - offset)
                return -1;
            
            value = mem_alloc(value_len + 1);
            if(value == NULL) {
                mem_free(key);
                return -1;
            }
            memcpy(value, tmp_buf + offset, value_len);
            value[value_len] = '\0';
            offset += value_len;

            size_t record_payload_len = offset - record_start;
            if (buf_len - offset < sizeof(uint32_t))
                return -1;

            memcpy(&saved_crc, tmp_buf + offset, sizeof(saved_crc));
            offset += sizeof(saved_crc);

            uint32_t calc_crc = crc32(0, (const Bytef *)tmp_buf + record_start, record_payload_len);
            if (calc_crc != saved_crc){
                mem_free(key);
                mem_free(value);
                return -1;
            }

            /* 从节点启动时可能已经从本地 RDB 加载过同名 key。
             * SET 返回 1 表示 key 已存在，不是快照损坏；此时使用
             * MOD 覆盖旧值，使从节点最终内容与主节点快照一致。 */
            int set_ret = kvs_array_set(inst, key, value);
            if (set_ret == 1)
                set_ret = kvs_array_mod(inst, key, value);
            if (set_ret != 0){
                mem_free(key);
                mem_free(value);
                return -1;
            }
            mem_free(key);
            mem_free(value);
        }
        mem_free(tmp_buf);
        return 0;
    }

    if(strcmp(g_config.ENGINE, "HASH")==0){
        size_t offset = 0;
        const char *tmp_buf = rdb_buf;
        size_t record_count = 0;
        while(offset < buf_len){
            size_t start = offset, payload_len;
            uint32_t key_len, value_len, saved_crc, calc_crc;
            char *key = NULL, *value = NULL;
            if(buf_len - offset < sizeof(key_len)) {
                fprintf(stderr, "HASH snapshot truncated at record=%zu offset=%zu\n", record_count, offset);
                return -1;
            }
            memcpy(&key_len, tmp_buf + offset, sizeof(key_len)); offset += sizeof(key_len);
            if(key_len > buf_len - offset) {
                fprintf(stderr, "HASH snapshot invalid key length at record=%zu\n", record_count);
                return -1;
            }
            key = mem_alloc((size_t)key_len + 1);
            if(key == NULL) {
                fprintf(stderr, "HASH snapshot key allocation failed at record=%zu\n", record_count);
                return -1;
            }
            memcpy(key, tmp_buf + offset, key_len); key[key_len] = '\0'; offset += key_len;
            if(buf_len - offset < sizeof(value_len)) {
                fprintf(stderr, "HASH snapshot missing value length at record=%zu\n", record_count);
                mem_free(key);
                return -1;
            }
            memcpy(&value_len, tmp_buf + offset, sizeof(value_len)); offset += sizeof(value_len);
            if(value_len > buf_len - offset) {
                fprintf(stderr, "HASH snapshot invalid value length at record=%zu\n", record_count);
                mem_free(key);
                return -1;
            }
            value = mem_alloc((size_t)value_len + 1);
            if(value == NULL) {
                fprintf(stderr, "HASH snapshot value allocation failed at record=%zu\n", record_count);
                mem_free(key);
                return -1;
            }
            memcpy(value, tmp_buf + offset, value_len); value[value_len] = '\0'; offset += value_len;
            payload_len = offset - start;
            if(buf_len - offset < sizeof(saved_crc)) {
                fprintf(stderr, "HASH snapshot missing CRC at record=%zu\n", record_count);
                mem_free(key); mem_free(value);
                return -1;
            }
            memcpy(&saved_crc, tmp_buf + offset, sizeof(saved_crc)); offset += sizeof(saved_crc);
            calc_crc = (uint32_t)crc32(0, (const Bytef *)tmp_buf + start, (uInt)payload_len);
            if(calc_crc != saved_crc) {
                fprintf(stderr, "HASH snapshot CRC mismatch at record=%zu offset=%zu\n", record_count, start);
                mem_free(key); mem_free(value);
                return -1;
            }
            int set_ret = kvs_hash_set(inst, key, value);
            if (set_ret == 1)
                set_ret = kvs_hash_mod(inst, key, value);
            if (set_ret != 0) {
                fprintf(stderr, "HASH snapshot insert failed at record=%zu ret=%d\n", record_count, set_ret);
                mem_free(key); mem_free(value);
                return -1;
            }
            mem_free(key); mem_free(value);
            record_count++;
            continue;
        }
        return 0;
    }

    if(strcmp(g_config.ENGINE, "RBTREE")==0){
        size_t offset = 0;
        char *tmp_buf = mem_alloc(buf_len);
        if (buf_len != 0 && tmp_buf == NULL) return -1;
        if (buf_len != 0) memcpy(tmp_buf, rdb_buf, buf_len);
        while(offset < buf_len){
            size_t start = offset, payload_len;
            uint32_t key_len, value_len, saved_crc, calc_crc;
            char *key = NULL, *value = NULL;
            if(buf_len - offset < sizeof(key_len)) return -1;
            memcpy(&key_len, tmp_buf + offset, sizeof(key_len)); offset += sizeof(key_len);
            if(key_len > buf_len - offset) return -1;
            key = mem_alloc((size_t)key_len + 1);
            if(key == NULL) return -1;
            memcpy(key, tmp_buf + offset, key_len); key[key_len] = '\0'; offset += key_len;
            if(buf_len - offset < sizeof(value_len)) return -1;
            memcpy(&value_len, tmp_buf + offset, sizeof(value_len)); offset += sizeof(value_len);
            if(value_len > buf_len - offset) return -1;
            value = mem_alloc((size_t)value_len + 1);
            if(value == NULL) return -1;
            memcpy(value, tmp_buf + offset, value_len); value[value_len] = '\0'; offset += value_len;
            payload_len = offset - start;
            if(buf_len - offset < sizeof(saved_crc)) return -1;
            memcpy(&saved_crc, tmp_buf + offset, sizeof(saved_crc)); offset += sizeof(saved_crc);
            calc_crc = (uint32_t)crc32(0, (const Bytef *)tmp_buf + start, payload_len);
            if(calc_crc != saved_crc) return -1;
            int set_ret = kvs_rbtree_set(inst, key, value);
            if (set_ret == 1)
                set_ret = kvs_rbtree_mod(inst, key, value);
            if (set_ret != 0) return -1;
            mem_free(key); mem_free(value);
            continue;        
        }
        mem_free(tmp_buf);
        return 0;
    }

    if(strcmp(g_config.ENGINE, "SKIPTABLE")==0){
        size_t offset = 0;
        char *tmp_buf = mem_alloc(buf_len);
        if (buf_len != 0 && tmp_buf == NULL) return -1;
        if (buf_len != 0) memcpy(tmp_buf, rdb_buf, buf_len);
        while(offset < buf_len){
            size_t record_start = offset;
            uint32_t key_len, value_len, saved_crc;
            char *key = NULL;
            char *value = NULL;       

            if(buf_len - offset < sizeof(uint32_t))
                return -1;
            memcpy(&key_len, tmp_buf + offset, sizeof(key_len));
            offset += sizeof(key_len);

            if(key_len > buf_len - offset)
                return -1;
            
            key = mem_alloc(key_len + 1);
            if(key == NULL) return -1;
            memcpy(key, tmp_buf + offset ,key_len);
            key[key_len] = '\0';
            offset += key_len;

            if(buf_len - offset < sizeof(uint32_t))
                return -1;
            
            memcpy(&value_len, tmp_buf + offset, sizeof(value_len));
            offset += sizeof(value_len);

            if(value_len > buf_len - offset)
                return -1;
            
            value = mem_alloc(value_len + 1);
            if(value == NULL) {
                mem_free(key);
                return -1;
            }
            memcpy(value, tmp_buf + offset, value_len);
            value[value_len] = '\0';
            offset += value_len;

            size_t record_payload_len = offset - record_start;
            if (buf_len - offset < sizeof(uint32_t))
                return -1;

            memcpy(&saved_crc, tmp_buf + offset, sizeof(saved_crc));
            offset += sizeof(saved_crc);

            uint32_t calc_crc = crc32(0, (const Bytef *)tmp_buf + record_start, record_payload_len);
            if (calc_crc != saved_crc){
                mem_free(key);
                mem_free(value);
                return -1;
            }

            /* 跳表 SET 返回 1 只表示该 key 已存在。首次同步应以
             * 主节点快照为准，所以改为更新现有节点，而不是报错。 */
            int set_ret = kvs_st_set(inst, key, value);
            if (set_ret == 1)
                set_ret = kvs_st_mod(inst, key, value);
            if (set_ret != 0){
                mem_free(key);
                mem_free(value);
                return -1;
            }
            mem_free(key);
            mem_free(value);
        }
        mem_free(tmp_buf);
        return 0;
    }

}
