#ifndef KVS_HNSW_H
#define KVS_HNSW_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct kvs_vector_engine *HnswIndex;
/* 返回状态码的接口成功时返回 0，失败时返回 -1；创建接口失败时返回空指针。 */
HnswIndex kvs_hnsw_create(const char *space, int dim, size_t capacity, int M, int ef);  //根据距离类型, 向量维度, 索引容量, 邻居连接数量, 候选集合大小 ,创建引擎
int kvs_hnsw_put(HnswIndex h, const float *vec, size_t dim, uint64_t id,                //向引擎中插入vec向量,id和维度和value和value_len由用户传入
                 const char *value, size_t value_len);
int kvs_hnsw_get(HnswIndex h, uint64_t id, char **value, size_t *len);                  //从目标引擎h中,查找id对应的value,并返回id对应的value地址和value长度
/* 读取接口返回独立分配的副本，调用者必须使用 kvs_hnsw_free 释放。 */
void kvs_hnsw_free(void *p);
int kvs_hnsw_delete(HnswIndex h, uint64_t id);                                          //根据 id 在引擎 h 中将对应 HNSW 节点标记为已删除，并移除记录表中的向量和字符串
int kvs_hnsw_set_ef(HnswIndex h, int ef);                                               //调整索引 h 搜索时的候选集合大小：ef 越大通常召回率越高，但查询越慢
int kvs_hnsw_knn_search(HnswIndex h, const float *q, size_t dim, size_t k,
                       uint64_t *ids, float *distances, size_t *count);
int kvs_hnsw_save(HnswIndex h, const char *path);                                       //保存索引h到指定路径
/* 加载成功时通过 out 返回新索引；失败时保持 *out 不变。 */
int kvs_hnsw_load(const char *path, HnswIndex *out);                                    //根据快照路径,加载到索引到新引擎地址
void kvs_hnsw_destroy(HnswIndex h);
size_t kvs_hnsw_dimension(HnswIndex h);
const char *kvs_hnsw_error(void);
/* RESP 命令适配接口：返回 0 表示非向量命令，1 表示已处理，-1 表示内部处理失败。
   响应内存由调用者释放。向量写入仅在本地生效，不参与主从复制。 */
int kvs_vector_command(int argc, char **argv, const size_t *lengths,
                       int readonly, const char *snapshot, char **reply, size_t *len);
/* 服务启动时创建索引；重复初始化返回失败。 */
int kvs_vector_init(const char *metric, int dim, size_t capacity, int M,
                    int ef_construction, int ef_search);
/* 保存当前全局向量引擎；未启用时不生成文件。 */
int kvs_vector_save(const char *snapshot);
void kvs_vector_shutdown(void);
size_t kvs_hnsw_count(HnswIndex h);
#ifdef __cplusplus
}
#endif
#endif
