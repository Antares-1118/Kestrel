#include "kvs_sync.h"
#include "kvstore.h"

int kvs_rdma_rdb_create(void *inst, char **out_buf, size_t *out_len){

    if(inst==NULL) return -1;

    if(strcmp(g_config.ENGINE, "ARRAY")==0){
        kvs_array_t *arr_inst = (kvs_array_t *)inst;
        off_t offset = 0;
        char *rdb_buf = malloc((size_t)offset); 
        for(int i=0; i<arr_inst->total; i++){
            /* 网络快照固定使用逐条 CRC，不能受本地 CHECK_MODE=all 影响。 */
            rdb_write_req_t *req = build_record_sv(arr_inst->table[i].key, arr_inst->table[i].value, offset);
            if(req == NULL){
                return -1;
            }
            size_t buf_len = (size_t)offset + (size_t)((off_t)req->len);
            void *tmp = realloc(rdb_buf, buf_len);
            if (tmp == NULL){
                return -1;
            }else{
                rdb_buf = tmp;
            }

            memcpy(rdb_buf + (size_t)offset, req->buf, (size_t)((off_t)req->len));
            offset += (off_t)req->len;
        }
        *out_buf = rdb_buf;
        *out_len = offset;
        return 0;
    }

    if(strcmp(g_config.ENGINE, "RBTREE")==0){
        kvs_rbtree_t *rbt_inst = (kvs_rbtree_t *)inst;
        off_t offset = 0;
        char *rdb_buf = malloc((size_t)offset); 
        for(rbtree_node *node = rbt_inst->root == rbt_inst->nil ? rbt_inst->nil : rbtree_mini(rbt_inst, rbt_inst->root);
            node != rbt_inst->nil; node = rbtree_successor(rbt_inst, node)){
                rdb_write_req_t *req = build_record_sv(node->key, (const char *)node->value, offset);
                if(req == NULL){
                return -1;
                }
                size_t buf_len = (size_t)offset + (size_t)((off_t)req->len);
                void *tmp = realloc(rdb_buf, buf_len);
                if (tmp == NULL){
                    return -1;
                }else{
                    rdb_buf = tmp;
                }
                memcpy(rdb_buf + (size_t)offset, req->buf, (size_t)((off_t)req->len));
                offset += (off_t)req->len;            
        }
        *out_buf = rdb_buf;
        *out_len = offset;
        return 0;        
    }

    if(strcmp(g_config.ENGINE, "HASH")==0){
        kvs_hash_t *hash_inst = (kvs_hash_t *)inst;
        off_t offset = 0;
        char *rdb_buf = malloc((size_t)offset); 
        for(int i = 0; i < hash_inst->max_slots; i++){
            for(hashnode_t *node = hash_inst->nodes[i]; node != NULL; node = node->next){
                rdb_write_req_t *req = build_record_sv(node->key, node->value, offset);
                if(req == NULL){
                    return -1;
                }
                size_t buf_len = (size_t)offset + (size_t)((off_t)req->len);
                void *tmp = realloc(rdb_buf, buf_len);
                if (tmp == NULL){
                    return -1;
                }else{
                    rdb_buf = tmp;
                }
                memcpy(rdb_buf + (size_t)offset, req->buf, (size_t)((off_t)req->len));
                offset += (off_t)req->len;
            }
        }
        *out_buf = rdb_buf;
        *out_len = offset;
        return 0;
    }
            

    if(strcmp(g_config.ENGINE, "SKIPTABLE")==0){
        kvs_skiptable_t* st_inst = (kvs_skiptable_t *)inst;
        off_t offset = 0;
        char *rdb_buf = malloc((size_t)offset); 
        for(kvs_st_node_t *node = st_inst->sentinel_node->next[0];
            node!=NULL;node=node->next[0]){
                rdb_write_req_t *req = build_record_sv(node->key, node->value, offset);
                if(req == NULL){
                    return -1;
                }
                size_t buf_len = (size_t)offset + (size_t)((off_t)req->len);
                void *tmp = realloc(rdb_buf, buf_len);
                if (tmp == NULL){
                    return -1;
                }else{
                    rdb_buf = tmp;
                }
                memcpy(rdb_buf + (size_t)offset, req->buf, (size_t)((off_t)req->len));
                offset += (off_t)req->len;
        }
        *out_buf = rdb_buf;
        *out_len = offset;
        return 0;        
    }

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
            int set_ret = kvs_hash_set(inst, key, value);
            if (set_ret == 1)
                set_ret = kvs_hash_mod(inst, key, value);
            if (set_ret != 0) return -1;
            mem_free(key); mem_free(value);
            continue;
        }
        mem_free(tmp_buf);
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
