#include "kvs_sync.h"
#include "kvstore.h"

typedef int (*snapshot_append_fn)(void *context, const char *key,
                                  const char *value);

typedef struct {
    char *buffer;
    size_t offset;
    size_t capacity;
} memory_snapshot_t;

typedef struct {
    size_t length;
} memory_snapshot_size_t;

static int snapshot_walk(void *inst, snapshot_append_fn append, void *context)
{
    if (inst == NULL || append == NULL)
        return -1;

    if (strcmp(g_config.ENGINE, "ARRAY") == 0) {
        kvs_array_t *array = inst;
        for (int i = 0; i < array->total; ++i) {
            if (append(context, array->table[i].key,
                       array->table[i].value) != 0)
                return -1;
        }
    } else if (strcmp(g_config.ENGINE, "RBTREE") == 0) {
        kvs_rbtree_t *tree = inst;
        rbtree_node *node = tree->root == tree->nil
            ? tree->nil : rbtree_mini(tree, tree->root);
        for (; node != tree->nil; node = rbtree_successor(tree, node)) {
            if (append(context, node->key, (const char *)node->value) != 0)
                return -1;
        }
    } else if (strcmp(g_config.ENGINE, "HASH") == 0) {
        kvs_hash_t *hash = inst;
        for (int i = 0; i < hash->max_slots; ++i) {
            hashnode_t *node = hash->nodes[i];
            if (node == NULL || node == KVS_HASH_TOMBSTONE)
                continue;
            if (append(context, node->key, node->value) != 0)
                return -1;
        }
    } else if (strcmp(g_config.ENGINE, "SKIPTABLE") == 0) {
        kvs_skiptable_t *table = inst;
        for (kvs_st_node_t *node = table->sentinel_node->next[0];
             node != NULL; node = node->next[0]) {
            if (append(context, node->key, node->value) != 0)
                return -1;
        }
    } else {
        return -1;
    }
    return 0;
}

static int snapshot_record_size(const char *key, const char *value,
                                size_t *record_len, uint32_t *key_len_out,
                                uint32_t *value_len_out)
{
    size_t key_len;
    size_t value_len;
    size_t fixed_len = sizeof(uint32_t) * 3U;

    if (key == NULL || value == NULL || record_len == NULL)
        return -1;
    key_len = strlen(key);
    value_len = strlen(value);
    if (key_len > UINT32_MAX || value_len > UINT32_MAX ||
        key_len > SIZE_MAX - fixed_len ||
        value_len > SIZE_MAX - fixed_len - key_len)
        return -1;
    *record_len = fixed_len + key_len + value_len;
    if (key_len_out != NULL)
        *key_len_out = (uint32_t)key_len;
    if (value_len_out != NULL)
        *value_len_out = (uint32_t)value_len;
    return 0;
}

static int snapshot_memory_measure(void *context, const char *key,
                                   const char *value)
{
    memory_snapshot_size_t *snapshot_size = context;
    size_t record_len;

    if (snapshot_record_size(key, value, &record_len, NULL, NULL) != 0 ||
        snapshot_size->length > SIZE_MAX - record_len)
        return -1;
    snapshot_size->length += record_len;
    return 0;
}

static uint32_t snapshot_record_crc(const char *data, size_t length)
{
    uLong crc = crc32(0, Z_NULL, 0);

    while (length != 0) {
        uInt chunk = length > UINT_MAX ? UINT_MAX : (uInt)length;

        crc = crc32(crc, (const Bytef *)data, chunk);
        data += chunk;
        length -= chunk;
    }
    return (uint32_t)crc;
}

static int snapshot_memory_append(void *context, const char *key,
                                  const char *value)
{
    memory_snapshot_t *snapshot = context;
    size_t record_len;
    size_t payload_len;
    uint32_t key_len;
    uint32_t value_len;
    uint32_t crc;
    char *record;
    char *cursor;

    if (snapshot_record_size(key, value, &record_len,
                             &key_len, &value_len) != 0 ||
        snapshot->offset > snapshot->capacity ||
        record_len > snapshot->capacity - snapshot->offset)
        return -1;

    record = snapshot->buffer + snapshot->offset;
    cursor = record;

    memcpy(cursor, &key_len, sizeof(key_len));
    cursor += sizeof(key_len);
    memcpy(cursor, key, key_len);
    cursor += key_len;
    memcpy(cursor, &value_len, sizeof(value_len));
    cursor += sizeof(value_len);
    memcpy(cursor, value, value_len);
    cursor += value_len;

    payload_len = (size_t)(cursor - record);
    crc = snapshot_record_crc(record, payload_len);
    memcpy(cursor, &crc, sizeof(crc));
    snapshot->offset += record_len;
    return 0;
}

int kvs_rdma_rdb_create(void *inst, char **out_buf, size_t *out_len)
{
    memory_snapshot_t snapshot = {0};
    memory_snapshot_size_t snapshot_size = {0};

    if (inst == NULL || out_buf == NULL || out_len == NULL)
        return -1;
    *out_buf = NULL;
    *out_len = 0;

    /* 网络快照固定使用逐条 CRC，不能受本地 CHECK_MODE=all 影响。 */
    if (snapshot_walk(inst, snapshot_memory_measure, &snapshot_size) != 0)
        return -1;
    if (snapshot_size.length != 0) {
        snapshot.buffer = mem_alloc(snapshot_size.length);
        if (snapshot.buffer == NULL)
            return -1;
        snapshot.capacity = snapshot_size.length;
    }
    if (snapshot_walk(inst, snapshot_memory_append, &snapshot) != 0)
        goto fail;

    *out_buf = snapshot.buffer;
    *out_len = snapshot.offset;
    return 0;

fail:
    mem_free(snapshot.buffer);
    return -1;
}

static int snapshot_file_append(void *context, const char *key,
                                const char *value)
{
    rdb_batch_writer_t *writer = context;

    return rdb_batch_writer_append(writer, key, strlen(key),
                                   value, strlen(value));
}

int kvs_sendfile_rdb_create(void *inst, int fd, size_t *out_len)
{
    rdb_batch_writer_t writer;
    int result = -1;

    if (inst == NULL || fd < 0 || out_len == NULL)
        return -1;
    if (ftruncate(fd, 0) != 0 ||
        rdb_batch_writer_init_single(&writer, fd) != 0)
        return -1;
    if (snapshot_walk(inst, snapshot_file_append, &writer) != 0 ||
        rdb_batch_writer_finish(&writer) != 0)
        goto cleanup;
    if (writer.next_file_offset < 0 ||
        (uintmax_t)writer.next_file_offset > SIZE_MAX) {
        errno = EOVERFLOW;
        goto cleanup;
    }
    *out_len = (size_t)writer.next_file_offset;
    result = 0;

cleanup:
    rdb_batch_writer_destroy(&writer);
    return result;
}

int kvs_rdma_rdb_load(void *inst, const char *rdb_buf, size_t buf_len){
	if (inst == NULL || rdb_buf == NULL)
		return -1;

    if(strcmp(g_config.ENGINE, "ARRAY")==0){
        size_t offset = 0;
        const char *tmp_buf = rdb_buf;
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
        const char *tmp_buf = rdb_buf;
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
        return 0;
    }

    if(strcmp(g_config.ENGINE, "SKIPTABLE")==0){
        size_t offset = 0;
        const char *tmp_buf = rdb_buf;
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
        return 0;
    }

}
