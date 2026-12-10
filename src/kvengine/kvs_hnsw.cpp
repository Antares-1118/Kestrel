#include "kvs_hnsw.h"
#include "hnswlib/hnswlib/hnswlib.h"
#include <cmath>
#include <cstdio>
#include "../persist/kvs_rdb.h"
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <memory>
#include <mutex>
#include <unistd.h>
#include <unordered_map>

// 自动扩容与创建索引共用容量上限，防止倍增溢出或无限增长。
static constexpr size_t MAX_VECTOR_CAPACITY = 10000000;

struct Record {
  std::vector<float> vector;
  std::string value;
};
struct kvs_vector_engine {
  std::unique_ptr<hnswlib::SpaceInterface<float>> space;  //hnswlib 距离空间的基类, 用独占智能指针包装, 持有 hnswlib 的距离空间对象，自动释放
  std::unique_ptr<hnswlib::HierarchicalNSW<float>> index; //hnswlib 的 HNSW 索引主类
  std::unordered_map<uint64_t, Record> records;           //哈希表<id, <vec, value>>, 保存每条记录的向量和字符串
  std::mutex mutex;                                       //互斥锁
  size_t dim, capacity;                                   //记录维度和容量
  int M, ef;                                              //M 控制 HNSW 图中节点的连接数量, ef 在当前封装中用于初始化建图候选集合大小和查询候选集合大小
  std::string metric;                                     //保存向量距离算法的名称
};
static thread_local char last_error[256];
/*将错误信息 s 保存到当前线程的 last_error 缓冲区，然后返回 -1 表示失败*/
static int fail(const char *s) {
  snprintf(last_error, sizeof(last_error), "%s", s);
  return -1;
}
/*定义统一捕获异常的宏*/
#define CATCH_ERROR                                                            \
  catch (const std::exception &e) {                                            \
    return fail(e.what());                                                     \
  }                                                                            \
  catch (...) {                                                                \
    return fail("unknown vector error");                                       \
  }
const char *kvs_hnsw_error(void) { return last_error; }
void kvs_hnsw_free(void *p) { free(p); }
size_t kvs_hnsw_count(HnswIndex h) { return h ? h->records.size() : 0; }
size_t kvs_hnsw_dimension(HnswIndex h) { return h ? h->dim : 0; }
void kvs_hnsw_destroy(HnswIndex h) { delete h; }
/*自定义断言函数：ok为假时，抛出 std::runtime_error，附带消息 s；ok 为真就什么都不做。*/
static void require(bool ok, const char *s) {
  if (!ok)
    throw std::runtime_error(s);
}

static std::vector<float> prepare(HnswIndex h, const float *v, size_t dim) {//预处理输入向量
  require(v && dim == h->dim, "invalid vector dimension");
  std::vector<float> out(v, v + dim);//copy一个v的副本out
  double norm = 0;
  /*判断每个浮点数合法;
  用 double 累加平方和：norm = x₁² + x₂² + … + xₙ²，供后续计算向量长度和归一化使用*/
  for (float x : out) {
    require(std::isfinite(x), "vector must be finite");
    norm += double(x) * x;
  }
  if (h->metric == "cosine") {
    require(norm > 0, "cosine rejects zero vector");
    norm = sqrt(norm);
    for (float &x : out)//归一化
      x = float(x / norm);
  }
  return out;
}
/* 引擎创建函数,初始化空间对象和索引对象,设置索引对象搜索阶段的ef,返回一个HnswIndex类型的引擎实例 */
HnswIndex kvs_hnsw_create(const char *metric, int dim, size_t cap, int M,
                          int ef) {
  try {
    require(metric && dim > 0 && dim <= 65536 && cap > 0 && cap <= MAX_VECTOR_CAPACITY &&
                M >= 2 && M <= 128 && ef > 0,
            "invalid index parameters");
    auto h = std::make_unique<kvs_vector_engine>();
    h->dim = dim;
    h->capacity = cap;
    h->M = M;
    h->ef = ef;
    h->metric = metric;
    if (h->metric == "l2")
      h->space.reset(new hnswlib::L2Space(dim));                                    //新建一个 dim 维的 L2 距离空间对象，交给智能指针 h->space 管理
    else if (h->metric == "ip" || h->metric == "cosine")
      h->space.reset(new hnswlib::InnerProductSpace(dim));                          //新建内积空间对象, 并交给智能指针 h->space 管理
    else
      throw std::runtime_error("metric must be l2, ip or cosine");
    h->index.reset(new hnswlib::HierarchicalNSW<float>(h->space.get(), cap, M,
                                                       ef, 100, true));             //新建 HNSW 索引对象，交给 h->index（unique_ptr）接管
    h->index->setEf(ef);                                                            //调用 HNSW 索引对象的setEf，设置搜索阶段的 ef，控制 KNN 检索的召回质量和速度
    return h.release();
  } catch (const std::exception &e) {
    fail(e.what());
  } catch (...) {
    fail("index creation failed");
  }
  return nullptr;
}
int kvs_hnsw_put(HnswIndex h, const float *v, size_t dim, uint64_t id,
                 const char *value, size_t len) {
  try {
    require(h && (value || !len) && id <= SIZE_MAX, "invalid argument");
    std::lock_guard<std::mutex> lock(h->mutex);
    require(!h->records.count(id), "duplicate ID");                       //检查哈希表 records 中是否已存在该 id：不存在则继续插入，存在则抛出 "duplicate ID" 异常，防止重复 ID。
    Record r{prepare(h, v, dim), std::string(value ? value : "", len)};   //预处理输入向量, 构造Record
    // 有删除位置时优先复用；有效记录占满容量才在锁内扩容。
    if (h->records.size() >= h->capacity) {
      require(h->capacity < MAX_VECTOR_CAPACITY, "index maximum capacity reached");
      const size_t next = h->capacity > MAX_VECTOR_CAPACITY / 2
                              ? MAX_VECTOR_CAPACITY : h->capacity * 2;
      h->index->resizeIndex(next);
      // 底层扩容成功后再更新元数据，快照会保存新的容量。
      h->capacity = next;
    }
    /*将 id 和记录 r 插入哈希表 records，std::move(r) 允许转移记录中的向量和字符串资源以避免复制，
    .first 取出返回结果中的迭代器，保存到 it，用于访问这条记录*/
    auto it = h->records.emplace(id, std::move(r)).first;
    try {
      /*调用 HNSW 索引的addPoint, 把迭代器中的向量加入 HNSW 图结构*/
      h->index->addPoint(it->second.vector.data(), id, true);
    } catch (...) {                                                       //异常时回滚：删掉刚才在 `records` 里插入的这条记录
      h->records.erase(it);
      throw;
    }
    return 0;
  }
  CATCH_ERROR
}
/*在哈希表中查找id对应的记录,返回其迭代器,为其指向的value分配空间并拷贝*/
int kvs_hnsw_get(HnswIndex h, uint64_t id, char **value, size_t *len) {
  try {
    require(h && value && len, "invalid argument");
    std::lock_guard<std::mutex> lock(h->mutex);
    auto it = h->records.find(id);                          
    require(it != h->records.end(), "ID not found");
    auto &s = it->second.value;
    char *p = static_cast<char *>(malloc(s.size() + 1));
    require(p, "out of memory");
    memcpy(p, s.data(), s.size());
    p[s.size()] = 0;
    *value = p;
    *len = s.size();
    return 0;
  }
  CATCH_ERROR
}
/*在哈希表中查找id对应的记录,将其在hnsw图中标记为删除,并从哈希表中移除记录*/
int kvs_hnsw_delete(HnswIndex h, uint64_t id) {
  try {
    require(h, "index not created");
    std::lock_guard<std::mutex> lock(h->mutex);
    require(h->records.count(id), "ID not found");
    h->index->markDelete(id);
    h->records.erase(id);
    return 0;
  }
  CATCH_ERROR
}
/*为搜索和插入设置候选集合大小*/
int kvs_hnsw_set_ef(HnswIndex h, int ef) {
  try {
    require(h && ef > 0, "invalid ef");
    std::lock_guard<std::mutex> lock(h->mutex);
    h->index->setEf(ef);
    h->ef = ef;
    return 0;
  }
  CATCH_ERROR
}
/*执行k近邻搜索,搜索结果更新到ids[]数组,dist[]数组和count[]数组*/
int kvs_hnsw_knn_search(HnswIndex h, const float *q, size_t dim, size_t k,
                        uint64_t *ids, float *dist, size_t *count) {
  try {
    require(h && ids && dist && count && k > 0, "invalid search argument");
    *count = 0;
    std::lock_guard<std::mutex> lock(h->mutex);
    auto v = prepare(h, q, dim);
    if (h->records.empty())
      return 0;
    auto result = h->index->searchKnn(v.data(), std::min(k, h->records.size()));
    *count = result.size();
    size_t i = *count;
    while (!result.empty()) {
      --i;
      ids[i] = result.top().second;
      dist[i] = result.top().first;
      result.pop();
    }
    return 0;
  }
  CATCH_ERROR
}
// 带版本号的本地快照：数值使用本机字节序保存，加载时重建图索引。
// 与主引擎复用 io_uring 双缓冲写入，析构时先结束 I/O 再释放文件。
class VectorSnapshotWriter {
  int fd_;
  rdb_batch_writer_t writer_{};
public:
  explicit VectorSnapshotWriter(int fd) : fd_(fd) {                         //构造函数：创建 VectorSnapshotWriter 对象时调用, 同时将入参赋值给成员变量fd
    if (rdb_batch_writer_init_raw(&writer_, fd_) != 0) {                    //用已经打开的 fd_ 初始化批量写入器 writer_
      close(fd_);
      throw std::runtime_error("cannot initialize vector io_uring writer");
    }
  }
  ~VectorSnapshotWriter() {                                                 //析构函数,出作用域自动清理,避免资源泄露
    rdb_batch_writer_destroy(&writer_);
    close(fd_);
  }
  void write(const char *data, size_t len) {                                //把 data 指向、长度 len 的二进制数据交给批量写入器
    require(rdb_batch_writer_write(&writer_, data, len) == 0,
            "vector snapshot write failed");
  }
  void finish() {
    require(rdb_batch_writer_finish(&writer_) == 0, "vector snapshot I/O failed"); //收尾写入并等待所有异步写入完成
    require(fsync(fd_) == 0, "vector snapshot fsync failed");
  }
};
template <class T> static void write_num(VectorSnapshotWriter &s, T n) {
  s.write(reinterpret_cast<const char *>(&n), sizeof(n));
}
// 映射生命周期与读取器绑定，异常退出时也会自动解除映射。
class SnapshotReader {
  void *mapping_ = MAP_FAILED;
  size_t size_ = 0;
  size_t offset_ = 0;

public:
  explicit SnapshotReader(const char *path) {
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    require(fd >= 0, "cannot open snapshot");
    struct stat st {};
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0 ||
        static_cast<uintmax_t>(st.st_size) > SIZE_MAX) {
      close(fd);
      throw std::runtime_error("invalid snapshot file size");
    }
    size_ = static_cast<size_t>(st.st_size);
    mapping_ = mmap(nullptr, size_, PROT_READ, MAP_PRIVATE, fd, 0);
    close(fd); // 映射建立后不再需要文件描述符。
    require(mapping_ != MAP_FAILED, "cannot map snapshot");
  }
  ~SnapshotReader() {
    if (mapping_ != MAP_FAILED)
      munmap(mapping_, size_);
  }
  SnapshotReader(const SnapshotReader &) = delete;
  SnapshotReader &operator=(const SnapshotReader &) = delete;

  size_t remaining() const { return size_ - offset_; }
  const char *take(size_t length) {
    require(length <= remaining(), "truncated snapshot");
    const char *data = static_cast<const char *>(mapping_) + offset_;
    offset_ += length;
    return data;
  }
  template <class T> T number() {
    T value;
    // 快照字段可能未对齐，使用复制避免未对齐的类型指针访问。
    memcpy(&value, take(sizeof(value)), sizeof(value));
    return value;
  }
};
int kvs_hnsw_save(HnswIndex h, const char *path) {
  std::string tmp;
  try {
    require(h && path, "invalid snapshot argument");
    std::lock_guard<std::mutex> lock(h->mutex);
    tmp = std::string(path) + ".tmp.XXXXXX";
    std::vector<char> name(tmp.begin(), tmp.end());     //定义把 tmp 容器里全部元素拷贝到name
    name.push_back(0);                                  //文件名后+值为0的字节
    int fd = mkstemp(name.data());                      //将文件名模板末尾的 XXXXXX 替换为唯一字符并创建临时文件，把实际文件名写回 name，返回文件描述符 fd；失败时返回 -1。
    require(fd >= 0, "cannot create snapshot");
    // fd 的所有权移交给写入器；先记录路径，异常时也可删除临时文件。
    tmp = name.data();
    VectorSnapshotWriter s(fd);
    s.write("KVSVEC01", 8);                             //写入版本号和快照属性
    write_num<uint32_t>(s, h->dim);
    write_num<uint64_t>(s, h->capacity);
    write_num<uint32_t>(s, h->M);
    write_num<uint32_t>(s, h->ef);
    write_num<uint32_t>(s, h->metric == "l2" ? 0 : h->metric == "ip" ? 1 : 2);
    write_num<uint64_t>(s, h->records.size());
    for (auto &entry : h->records) {                    //逐条写入记录，写入每条记录的 ID、字符串长度、向量和字符串
      write_num<uint64_t>(s, entry.first);
      write_num<uint64_t>(s, entry.second.value.size());
      s.write(reinterpret_cast<const char *>(entry.second.vector.data()),
              h->dim * sizeof(float));
      s.write(entry.second.value.data(), entry.second.value.size());
    }
    s.finish(); // 等待所有异步写入完成并 fsync，再发布快照。
    require(rename(tmp.c_str(), path) == 0, "snapshot rename failed");//通过 rename() 将临时文件替换为目标文件
    return 0;
  } catch (const std::exception &e) {
    if (!tmp.empty())
      remove(tmp.c_str());
    return fail(e.what());
  } catch (...) {
    if (!tmp.empty())
      remove(tmp.c_str());
    return fail("snapshot failed");
  }
}
int kvs_hnsw_load(const char *path, HnswIndex *out) {
  try {
    require(path && out, "invalid snapshot argument");
    SnapshotReader s(path);                                                     //使用mmap加载磁盘文件到内存
    require(memcmp(s.take(8), "KVSVEC01", 8) == 0, "invalid snapshot");         //填充快照属性
    auto dim = s.number<uint32_t>();
    auto cap = s.number<uint64_t>();
    auto M = s.number<uint32_t>();
    auto ef = s.number<uint32_t>();
    auto metric = s.number<uint32_t>();
    auto n = s.number<uint64_t>();
    require(metric <= 2 && n <= cap && dim <= 65536 && M <= 128 &&
                ef <= INT32_MAX,
            "invalid snapshot metadata");
    std::unique_ptr<kvs_vector_engine> h(kvs_hnsw_create(metric == 0 ? "l2": metric == 1? "ip": "cosine", dim, cap, M, ef));//创建引擎
    require(bool(h), "cannot create snapshot index");
    for (uint64_t i = 0; i < n; i++) {//逐条加载Record
      auto id = s.number<uint64_t>();
      auto len = s.number<uint64_t>();
      require(len <= 1024 * 1024, "snapshot value too large");
      std::vector<float> v(dim);
      memcpy(v.data(), s.take(dim * sizeof(float)), dim * sizeof(float));
      const char *value = s.take(static_cast<size_t>(len));
      require(kvs_hnsw_put(h.get(), v.data(), dim, id, value, len) == 0,
              "invalid snapshot record");
    }
    require(s.remaining() == 0, "trailing snapshot data");
    *out = h.release();
    return 0;
  }
  CATCH_ERROR
}
