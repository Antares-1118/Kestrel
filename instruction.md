1.跳表的实现skiptable.c
    对内接口
        kvs_st_node_t *sentinel_init(void)                              //初始化哨兵节点
        kvs_st_node_t* node_init(char*key, char*value)                  //初始化节点
        int node_insert(kvs_skiptable_t *inst, char *key, char *value)  //插入节点
        int kvs_st_init(kvs_skiptable_t *inst)                          //初始化跳表
        int node_level_init(int max_table_deep)                         //生成节点层级
        kvs_st_node_t* st_search(kvs_skiptable_t *inst, char *key)      //搜索节点
    对外接口:
        int kvs_st_create(kvs_skiptable_t *inst, char* file_path)       //创建跳表
        int kvs_st_destory(kvs_skiptable_t *inst)                       //销毁跳表
        int kvs_st_set(kvs_skiptable_t *inst, char *key, char *value)   //插入kv
        int kvs_st_delete(kvs_skiptable_t *inst, char *key)             //删除key及对应的v
        int kvs_st_mod(kvs_skiptable_t *inst, char *key, char *value)   //修改key对应的v
        char* kvs_st_get(kvs_skiptable_t *inst, char *key)              //搜索key
        int kvs_st_exist(kvs_skiptable_t *inst, char *key)              //判断是否存在key

2.持久化skiptable.c
    FULL_SYNC 
    int kvs_st_load(kvs_skiptable_t *inst, char* file_path)             //读取kv数据库
    int kvs_st_save(kvs_skiptable_t *inst, char* file_path)             //保存

    DELTA_SYNC
    static int replay_log_line(kvs_skiptable_t *inst, char *line)       //重放日志消息
    int kvs_st_load(kvs_skiptable_t *inst, char *file_path)             //读取落盘文件,并重放日志
    int kvs_st_save(kvs_skiptable_t *inst, char* file_path)             //手动生成快照+增量日志

3.内存池mempool.c
    结构体
    typedef struct list_node_s                                          //一级空闲链表节点,用于描述空闲空间

    typedef struct free_list_s                                          //空闲链表,用于索引一次性malloc的内存空间的空闲链表节点

    typedef struct mem_page_s                                           //二级空闲链表,用来描述页内空闲链表

    typedef struct large_alloc_s                                        //大块分配记录

    typedef struct mem_pool_s                                           //索引二级链表和大块链表

    对内函数
        int free_list_init(free_list_t *list)                           //初始化一级空闲链表
        static int page_init(mem_pool_t *pool, mem_page_t *m, int block_size) //按照块大小初始化空闲页为二级空闲链表
        static mem_page_t *page_create(free_list_t *list, mem_pool_t *pool, int block_size) //获取空闲页并初始化二级空闲链表
        static int free_list_put(free_list_t *list, void *ptr, size_t size) //回收以及空线链表空间并合并
        int free_list_destroy(free_list_t *list) //一级空闲链表销毁
        static void *large_alloc(free_list_t *list, mem_pool_t *pool, size_t size) //大块分配(大于二级链表大小时)
        static int mem_pool_init(mem_pool_t *pool) //初始化内存池
        static int mem_pool_destroy(mem_pool_t *pool) //销毁内存池
        static void *mem_alloc_ctx(free_list_t *list, mem_pool_t *pool, size_t size) //遍历二级空闲链表并分配
        static int mem_free_ctx(free_list_t *list, mem_pool_t *pool, void *ptr) //
    对外函数
        int mem_init(void)                  //初始化内存池
        void *mem_alloc(size_t size)        //包装void *mem_alloc_ctx,对外接口,用于申请内存,只需要传入size
        int mem_free(void *ptr)             //释放内存
        int mem_destroy(void)               //销毁内存池

4.支持多指令批量发送ntyco.c
    int kvs_split_cmd(char *msg, char *cmds[]) //命令之间用\r\n分隔开, 根据\r\n分割多行命令

5.主从同步
    使用宏定义ROLE_MASTER=1判定主节点,主节点启用时,创建一个server用于与客户端通信,同时额外创建m_server一个主机服务,用于接收来自从节点的connect,;作为从节点编译时,ROLE_MASTER=0,创建一个server用于与客户端通信,同时创建一个s_server从节点服务,用于接收来自主节点的同步消息.
    同步时机:   1.从节点连接主节点时, 主节点使用kvs_psync向从节点发送同步消息, 同步日志和临时日志
            2.从节点连接后,主节点收到来自客户端的消息时,向从节点转发

6.长度不做限制
    