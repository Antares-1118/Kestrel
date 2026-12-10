#include "kvs_hnsw.h"
#include <cerrno>
#include <climits>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>
static HnswIndex engine;
static size_t dimension;
static std::mutex gate;
/* 条件检查辅助函数：条件成立就继续执行，不成立就抛出异常 */
static void check(bool ok, const char *msg) {
  if (!ok)
    throw std::runtime_error(msg);
}
/* 把字符串转换为无符号 64 位整数，并检查格式和溢出, 用于解析 ID、容量、维度和 k 等参数 */
static uint64_t number(const std::string &s) {
  check(!s.empty(), "invalid integer");
  uint64_t n = 0;
  for (char c : s) {
    check(c >= '0' && c <= '9', "invalid integer");
    check(n <= (UINT64_MAX - (c - '0')) / 10, "integer overflow");
    n = n * 10 + c - '0';
  }
  return n;
}
/* 生成 Redis 协议的 Bulk String */
static std::string bulk(const std::string &s) {
  return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}
/* 加锁，销毁全局 HNSW 索引，置空句柄、清零维度，用于服务关闭 / 清理向量引擎资源。*/
void kvs_vector_shutdown(void) {
  std::lock_guard<std::mutex> lock(gate);
  kvs_hnsw_destroy(engine);
  engine = nullptr;
  dimension = 0;
}
/* SAVE 的后台子进程与 VSAVE 共用此快照实现。 */
int kvs_vector_save(const char *snapshot) {
  std::lock_guard<std::mutex> lock(gate);
  return engine ? kvs_hnsw_save(engine, snapshot) : 0;
}
/* 启动初始化与命令处理共用同一把锁，成功后才发布索引。 */
int kvs_vector_init(const char *metric, int dim, size_t capacity, int M,
                    int ef_construction, int ef_search) {
  try {
    std::lock_guard<std::mutex> lock(gate);
    if (engine || dim < 1 || dim > 1021) return -1;
    HnswIndex created = kvs_hnsw_create(metric, dim, capacity, M, ef_construction);
    if (!created) return -1;
    if (kvs_hnsw_set_ef(created, ef_search) != 0) {
      kvs_hnsw_destroy(created);
      return -1;
    }
    engine = created;
    dimension = dim;
    return 0;
  } catch (...) { return -1; }
}
/* 向量命令执行入口函数, 用于命令分发 */
int kvs_vector_command(int argc, char **argv, const size_t *lengths,
                       int readonly, const char *snapshot, char **reply,
                       size_t *len) {
  if (argc < 1 || !argv || !lengths || !reply || !len)
    return 0;
  try {
    std::string cmd(argv[0], lengths[0]);
    for (char &c : cmd)
      if (c >= 'a' && c <= 'z')
        c -= 32;
    if (cmd != "VCREATE" && cmd != "VADD" && cmd != "VGET" && cmd != "VDEL" &&
        cmd != "VSEARCH" && cmd != "VEF" && cmd != "VSAVE" && cmd != "VLOAD")//非向量命令返回0
      return 0;
    std::lock_guard<std::mutex> lock(gate);//上锁避免互斥访问
    std::string result;
    try {
      bool write = cmd != "VGET" && cmd != "VSEARCH" && cmd != "VSAVE";
      check(!readonly || !write, "vector writes unavailable on replicas");
      std::vector<std::string> a;
      for (int i = 0; i < argc; i++)
        a.emplace_back(argv[i], lengths[i]);//按每个参数的实际长度，将 argv 中的参数依次复制为字符串并添加到数组 a 中，能保留参数内部的 \0。为了将 C 风格参数转换为方便 C++ 操作的字符串，同时按实际长度保留完整数据，避免遇到 \0 时被截断
      if (cmd == "VCREATE") {
        check(argc == 4, "usage: VCREATE metric dimension capacity");
        check(!engine, "index already exists");
        auto d = number(a[2]), cap = number(a[3]);
        check(d > 0 && d <= 1021, "dimension must be 1..1021");
        engine = kvs_hnsw_create(a[1].c_str(), d, cap, 16, 200);//创建引擎
        check(engine, kvs_hnsw_error());
        dimension = d;
        result = "+OK\r\n";
      } else if (cmd == "VLOAD") {
        check(argc == 1, "usage: VLOAD");
        check(!engine || kvs_hnsw_count(engine) == 0, "VLOAD requires an empty vector engine");
        HnswIndex loaded = nullptr;
        check(kvs_hnsw_load(snapshot, &loaded) == 0, kvs_hnsw_error());//加载索引
        kvs_hnsw_destroy(engine);
        engine = loaded;
        // 通过公开接口读取恢复后的索引维度。
        dimension = kvs_hnsw_dimension(engine);
        result = "+OK\r\n";
      } else {
        check(engine, "create or load a vector index first");
        if (cmd == "VSAVE") {
          check(argc == 1, "usage: VSAVE");
          check(kvs_hnsw_save(engine, snapshot) == 0, kvs_hnsw_error());//保存
          result = "+OK\r\n";
        } else if (cmd == "VEF") {
          check(argc == 2, "usage: VEF ef");
          auto ef = number(a[1]);
          check(ef > 0 && ef <= INT_MAX, "invalid ef");
          check(kvs_hnsw_set_ef(engine, ef) == 0, kvs_hnsw_error());    //调整索引 h 搜索时的候选集合大小
          result = "+OK\r\n";
        } else if (cmd == "VGET") {
          check(argc == 2, "usage: VGET id");
          char *v = nullptr;
          size_t n = 0;
          if (kvs_hnsw_get(engine, number(a[1]), &v, &n) != 0)          //从engine中查找id对应的value
            result = "$-1\r\n";
          else {
            try {
              result = bulk(std::string(v, n));                         //查找成功时,构造result
            } catch (...) {
              kvs_hnsw_free(v);                                         //相应构造异常时释放value
              throw;
            }
            kvs_hnsw_free(v);
          }
        } else if (cmd == "VDEL") {
          check(argc == 2, "usage: VDEL id");
          check(kvs_hnsw_delete(engine, number(a[1])) == 0, kvs_hnsw_error());//标记id对应引擎节点为删除
          result = "+OK\r\n";
        } else {
          /*确定向量分量从哪个参数开始：
          VADD 前面有命令、ID、字符串值，所以偏移为 3；
          VSEARCH 前面有命令、K，所以偏移为 2，再检查剩余参数数量是否恰好等于向量维度*/
          size_t offset = cmd == "VADD" ? 3 : 2;
          check(a.size() == dimension + offset,
                "wrong vector dimension or argument count");            
          std::vector<float> v;
          v.reserve(dimension);/*预分配维度大小的向量v*/
          /*将参数中的字符串转化为float, 保存到v中*/
          for (size_t i = offset; i < a.size(); i++) {
            char *end;
            errno = 0;
            float x = strtof(a[i].c_str(), &end);
            check(!errno && end == a[i].data() + a[i].size() &&
                      end != a[i].data() && std::isfinite(x),
                  "invalid vector component");
            v.push_back(x);
          }
          if (cmd == "VADD") {
            check(kvs_hnsw_put(engine, v.data(), dimension, number(a[1]),
                               a[2].data(), a[2].size()) == 0,
                  kvs_hnsw_error());//向 engine 插入一条记录：v.data() 是向量数据，dimension 是维度，number(a[1]) 是记录 ID，a[2].data() 和 a[2].size() 分别是关联字符串的内容地址与字节长度
            result = "+OK\r\n";
          } else {//判断为向量搜索指令
            auto k = number(a[1]);
            check(k > 0 && k <= 10000, "k must be 1..10000");
            std::vector<uint64_t> ids(k);
            std::vector<float> distances(k);
            size_t count = 0;
            /*以 v.data() 中的 dimension 维向量为查询，在 engine 中搜索最多 k 条近邻，
            将记录 ID 写入 ids、对应距离写入 distances，
            并通过 count 返回实际结果数量，结果按距离从小到大排列。*/
            check(kvs_hnsw_knn_search(engine, v.data(), dimension, k,
                                      ids.data(), distances.data(),
                                      &count) == 0,
                  kvs_hnsw_error());
            result = "*" + std::to_string(count) + "\r\n";//构造 RESP 数组的头部，表示接下来返回 count 条搜索结果；例如 count = 3 时生成 "*3\r\n"
            for (size_t i = 0; i < count; i++) {
              char *value = nullptr;
              size_t n = 0;
              check(kvs_hnsw_get(engine, ids[i], &value, &n) == 0,
                    kvs_hnsw_error());//逐条遍历搜索结果，根据 ids[i] 读取对应字符串
              try {
                char d[64];
                snprintf(d, sizeof(d), "%.9g", distances[i]);
                /*把当前搜索结果编码成包含 ID、距离、字符串值 三个元素的 RESP 数组，
                并追加到 result；"*3\r\n" 表示三个元素，bulk() 将各元素编码为 RESP 字符串。*/
                result += "*3\r\n" + bulk(std::to_string(ids[i])) + bulk(d) +
                          bulk(std::string(value, n));
              } catch (...) {
                kvs_hnsw_free(value);
                throw;
              }
              kvs_hnsw_free(value);
            }
          }
        }
      }
    } catch (const std::exception &e) {//捕获标准异常
      std::string message = e.what();
      for (char &c : message)
        if (c == '\r' || c == '\n')
          c = ' ';
      result = "-ERR " + message + "\r\n";
    }
    *reply = static_cast<char *>(malloc(result.size()));
    if (!*reply)
      return -1;
    memcpy(*reply, result.data(), result.size());
    *len = result.size();
    return 1;
  } catch (...) {
    return -1;
  }
}
