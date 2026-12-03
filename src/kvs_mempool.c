#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <sys/mman.h>
#include <pthread.h>
#include "kvstore.h"

#if MEM_BACKEND == MEM_BACKEND_SYSTEM
#include <malloc.h>
#endif

#if MEM_BACKEND == MEM_BACKEND_JEMALLOC
#include <jemalloc/jemalloc.h>
#endif

#define MEM_POOL_SIZE   4096*1024*10*5
#define PAGE_SIZE       4096
#define MEM_POOL_PAGE_COUNT (MEM_POOL_SIZE / PAGE_SIZE)

typedef struct list_node_s{//空闲链表节点,用于描述空闲空间

    char *start;
    char *end;
    struct list_node_s *next;
    struct list_node_s *pre;

}list_node_t;

typedef struct free_list_s{//空闲链表,用于索引一次性malloc的内存空间的空闲节点

    list_node_t *free_node;
    void *mem_base;

}free_list_t;

typedef struct mem_page_s{//分级页,用来描述小数据的页内空闲链表

    struct mem_page_s *next;
    int freecount;
    char *free_ptr;
    char *mem;
    int block_size;

}mem_page_t;

typedef struct large_alloc_s {//大块分配记录
    char *ptr;
    size_t alloc_size;
    struct large_alloc_s *next;
    struct large_alloc_s *prev;
}large_alloc_t;

typedef struct mem_pool_s{//索引分级页链表和大块链表

    mem_page_t *page[9];
    mem_page_t *empty_page[9]; /* 每个级别保留一个空页，避免短命对象反复触发 madvise。 */
    mem_page_t *page_index[MEM_POOL_PAGE_COUNT];
    char *mem_base;
    large_alloc_t *large_list;

}mem_pool_t;


static free_list_t g_free_list;
static mem_pool_t g_mem_pool;
static int g_mem_initialized = 0;
#if MEM_BACKEND == MEM_BACKEND_CUSTOM
static pthread_mutex_t g_mem_lock = PTHREAD_MUTEX_INITIALIZER;
#endif

static void *free_list_get(free_list_t *list, size_t size);
static int free_list_put(free_list_t *list, void *ptr, size_t size);

static void release_physical_pages(void *ptr, size_t size)
{
    /* 保留内存池的虚拟地址，后续复用时由 Linux 缺页分配新的零页。 */
    (void)madvise(ptr, size, MADV_DONTNEED);
}

int free_list_init(free_list_t *list){

    if(list == NULL) return -1;

    void *mem_base = aligned_alloc(PAGE_SIZE, MEM_POOL_SIZE);
    if(mem_base==NULL) return -2;

    list_node_t *free_node = malloc(sizeof(*free_node));
    if(free_node==NULL) {
        free(mem_base);
        return -2;
    }

    free_node->start = mem_base;
    free_node->end = (char *)mem_base + MEM_POOL_SIZE;
    free_node->next = NULL;
    free_node->pre = NULL;
    list->mem_base = mem_base;

    list->free_node = free_node;

    return 0;

}

static int page_init(mem_pool_t *pool, mem_page_t *m, int block_size) {

	if (!pool || !m || !m->mem) return -1;

    memset(m->mem, 0, PAGE_SIZE); 

	m->freecount = PAGE_SIZE / block_size;
    m->next = NULL;

	m->free_ptr = m->mem;
    m->block_size = block_size;

	char *ptr = m->mem;
	for (int i = 0;i < m->freecount;i ++) {
	    char *next = i + 1 < m->freecount ? ptr + block_size : NULL;
		*(char **)ptr = next;
		ptr = ptr + block_size;
	} 

    mem_pool_t *p = pool;
    int k = __builtin_ctz((unsigned int)block_size)-4;
    if (p->mem_base == NULL)
        return -1;
    size_t page_index = (size_t)(m->mem - p->mem_base) / PAGE_SIZE;
    if (page_index >= MEM_POOL_PAGE_COUNT || p->page_index[page_index] != NULL)
        return -1;

    if(p->page[k]==NULL){
        p->page[k] = m;
        m->next = NULL;
    }else{
        m->next = p->page[k];
        p->page[k] = m;
    }
    p->page_index[page_index] = m;

	return 0;
}

static mem_page_t *page_create(free_list_t *list, mem_pool_t *pool,
                               int block_size) {
    mem_page_t *page = malloc(sizeof(*page));
    if (page == NULL) return NULL;

    page->mem = free_list_get(list, PAGE_SIZE);
    if (page->mem == NULL) {
        free(page);
        return NULL;
    }

    if (page_init(pool, page, block_size) != 0) {
        free_list_put(list, page->mem, PAGE_SIZE);
        free(page);
        return NULL;
    }

    return page;
}


static void* free_list_get(free_list_t *list, size_t size){
/*
计算对齐后需要分配的空间(PAGE_SIZE的整数倍)->遍历节点寻找适合分配空间的节点并分配出去->更新空闲链表
*/
    if(list==NULL || size==0) return NULL;
    if(size > SIZE_MAX - (PAGE_SIZE - 1)) return NULL;
    size_t malloc_size = ((size + PAGE_SIZE - 1) / PAGE_SIZE) * PAGE_SIZE;

    list_node_t *p = list->free_node;
    if(p==NULL) return NULL;

    for(p = list->free_node; p!=NULL; p=p->next){
        size_t available = (size_t)(p->end - p->start);//获得当前空闲链表节点的空闲大小
        if(available >= malloc_size){//当前节点可用空间大于申请的大小,分配并调整当前节点可用空间
            void *ptr = p->start;
            p->start = (char *)ptr + malloc_size;
            if(p->start == p->end){//如果当前空闲节点空间全分出去了,删除该节点
                //摘除p节点
                if(p->pre) p->pre->next = p->next;
                if(p->next) p->next->pre = p->pre;
                //若p是头结点，更新链表头
                if(list->free_node == p)
                    list->free_node = p->next;
                free(p);
            }
            return ptr;
        }
    } 
    return NULL;
}

static int free_list_put(free_list_t *list, void *ptr, size_t size){
    if(list==NULL || list->mem_base==NULL || ptr==NULL || size==0) return -1;
    if(size > SIZE_MAX - (PAGE_SIZE - 1)) return -1;

    size_t free_size = ((size + PAGE_SIZE - 1) / PAGE_SIZE) * PAGE_SIZE;
    char *start = ptr;
    char *pool_start = list->mem_base;
    char *pool_end = pool_start + MEM_POOL_SIZE;
    if(start < pool_start || start >= pool_end ||
       free_size > (size_t)(pool_end - start)) return -1;

    list_node_t *next = list->free_node;
    list_node_t *pre = NULL;
    while(next!=NULL && next->start < start){//前方有空闲块时的插入
        pre = next;
        next = next->next;
    }

    char *end = start + free_size;
    if((pre!=NULL && start < pre->end) ||//start入侵前方结束点,end入侵后方起始点,错误
       (next!=NULL && end > next->start)) return -2;

    if(pre!=NULL && pre->end==start){//start与前方空闲链表end接壤,合并
        pre->end = end;
        if(next!=NULL && pre->end==next->start){
            pre->end = next->end;
            pre->next = next->next;
            if(next->next!=NULL) next->next->pre = pre;
            free(next);
        }
        return 0;
    }

    if(next!=NULL && end==next->start){//end与后方空闲块接壤,合并
        next->start = start;
        return 0;
    }

    list_node_t *node = malloc(sizeof(*node));//重新分配一个新节点插入空闲链表
    if(node==NULL) return -3;
    node->start = start;
    node->end = end;
    node->pre = pre;
    node->next = next;
    if(pre!=NULL) pre->next = node;
    else list->free_node = node;
    if(next!=NULL) next->pre = node;

    return 0;
}

int free_list_destroy(free_list_t *list){
    if (list == NULL)
        return -1;

    list_node_t *node = list->free_node;
    while (node != NULL) {
        list_node_t *next = node->next;
        free(node);
        node = next;
    }

    free(list->mem_base);
    list->free_node = NULL;
    list->mem_base = NULL;
    return 0;
}

static int mem_pool_init(mem_pool_t *pool){
    if(pool==NULL) return -1;
    memset(pool, 0, sizeof(*pool));
    return 0;
}


static int mem_pool_destroy(mem_pool_t *pool)
{
    if (pool == NULL)
        return -1;

    for (size_t i = 0; i < sizeof(pool->page) / sizeof(pool->page[0]); ++i) {
        mem_page_t *page = pool->page[i];

        while (page != NULL) {
            mem_page_t *next = page->next;
            free(page);
            page = next;
        }

        pool->page[i] = NULL;
    }

    large_alloc_t *item = pool->large_list;
    while (item != NULL) {
        large_alloc_t *next = item->next;
        free(item);
        item = next;
    }

    pool->large_list = NULL;
    return 0;
}

static void *large_alloc(free_list_t *list, mem_pool_t *pool, size_t size){
    if(size > SIZE_MAX - (PAGE_SIZE - 1)) return NULL;
    size_t alloc_size = ((size + PAGE_SIZE - 1) / PAGE_SIZE) * PAGE_SIZE;
    char *ptr = free_list_get(list, alloc_size);
    if(ptr==NULL) return NULL;

    large_alloc_t *item = malloc(sizeof(*item));
    if(item==NULL){
        free_list_put(list, ptr, alloc_size);
        return NULL;
    }

    item->ptr = ptr;
    item->alloc_size = alloc_size;
    item->prev = NULL;
    item->next = pool->large_list;
    if(pool->large_list!=NULL) pool->large_list->prev = item;
    pool->large_list = item;

    return ptr;
}

static void *mem_alloc_ctx(free_list_t *list, mem_pool_t *pool, size_t size){

    if(list==NULL || pool==NULL || size==0) return NULL;

    size_t i=16;
    if(size<=4096){

        for(i=16;i<=4096;i = i<<1){

            if(size<=i){//分级分配
                uint32_t n = i;
                int k = __builtin_ctz(n)-4;
                mem_page_t *p = pool->page[k];
                if(p==NULL){//如果当前级别没有页,新建页初始化页,再分配
                    p = page_create(list, pool, (int)i);
                    if(p==NULL) return NULL;
                    void *ptr = p->free_ptr;
                    p->free_ptr = *(char **)ptr;
                    p->freecount --;
                    if (pool->empty_page[k] == p) pool->empty_page[k] = NULL;
                    return ptr;
                }else{
                    for(p=pool->page[k];p!=NULL;p=p->next){
                        if(p->freecount!=0 && p->free_ptr!=NULL){//如果当前级别有页切有空闲,分配
                            void *ptr = p->free_ptr;
                            p->free_ptr = *(char **)ptr;
                            p->freecount --;
                            if (pool->empty_page[k] == p) pool->empty_page[k] = NULL;
                            return ptr;
                        }else if(p->freecount==0 && p->free_ptr==NULL && p->next==NULL){//如果当前级别有页且无空闲,新建页初始化页,再分配
                            p = page_create(list, pool, (int)i);
                            if(p==NULL) return NULL;
                            void *ptr = p->free_ptr;
                            p->free_ptr = *(char **)ptr;
                            p->freecount --;
                            if (pool->empty_page[k] == p) pool->empty_page[k] = NULL;
                            return ptr;
                        }else{}
                    }
                }
            }
        }

    }else{
        //大空间分配
        return large_alloc(list, pool, size);
    }
    return NULL;
}

#if MEM_BACKEND == MEM_BACKEND_CUSTOM
static size_t mem_capacity_ctx(mem_pool_t *pool, void *ptr)
{
    char *block = ptr;

    if (pool == NULL || ptr == NULL || pool->mem_base == NULL ||
        block < pool->mem_base || block >= pool->mem_base + MEM_POOL_SIZE)
        return 0;

    size_t page_index = (size_t)(block - pool->mem_base) / PAGE_SIZE;
    mem_page_t *page = pool->page_index[page_index];
    if (page != NULL && block < page->mem + PAGE_SIZE) {
        size_t offset = (size_t)(block - page->mem);
        if (offset % (size_t)page->block_size == 0)
            return (size_t)page->block_size;
        return 0;
    }

    large_alloc_t *item = pool->large_list;
    while (item != NULL && item->ptr != ptr)
        item = item->next;
    return item == NULL ? 0 : item->alloc_size;
}

static size_t allocation_class_size(size_t size)
{
    if (size == 0)
        return 0;
    if (size <= PAGE_SIZE) {
        size_t class_size = 16;
        while (class_size < size)
            class_size <<= 1;
        return class_size;
    }
    if (size > SIZE_MAX - (PAGE_SIZE - 1))
        return 0;
    return ((size + PAGE_SIZE - 1) / PAGE_SIZE) * PAGE_SIZE;
}
#endif

static int mem_free_ctx(free_list_t *list, mem_pool_t *pool, void *ptr)
{
    if (list == NULL || pool == NULL || ptr == NULL)
        return -1;

    char *block = ptr;
    if (pool->mem_base != NULL &&
        block >= pool->mem_base &&
        block < pool->mem_base + MEM_POOL_SIZE) {
        size_t page_index = (size_t)(block - pool->mem_base) / PAGE_SIZE;
        mem_page_t *page = pool->page_index[page_index];

        if (page != NULL && block < page->mem + PAGE_SIZE) {
            size_t offset = (size_t)(block - page->mem);
            if (offset % (size_t)page->block_size != 0)
                return -2;

            *(char **)block = page->free_ptr;
            page->free_ptr = block;
            page->freecount++;

            if (page->freecount == PAGE_SIZE / page->block_size) {
                int k = __builtin_ctz((unsigned int)page->block_size) - 4;
                if (pool->empty_page[k] == NULL) {
                    pool->empty_page[k] = page;
                    return 0;
                }
                int ret = free_list_put(list, page->mem, PAGE_SIZE);
                if (ret != 0)
                    return ret;

                char *page_mem = page->mem;
                pool->page_index[page_index] = NULL;
                mem_page_t **link = &pool->page[__builtin_ctz(
                    (unsigned int)page->block_size) - 4];
                while (*link != page)
                    link = &(*link)->next;
                *link = page->next;
                free(page);
                release_physical_pages(page_mem, PAGE_SIZE);
            }

            return 0;
        }
    }

    large_alloc_t *item = pool->large_list;
    while(item!=NULL && item->ptr!=ptr) item = item->next;
    if(item!=NULL){
        int ret = free_list_put(list, item->ptr, item->alloc_size);
        if(ret!=0) return ret;

        char *alloc_ptr = item->ptr;
        size_t alloc_size = item->alloc_size;
        if(item->prev!=NULL) item->prev->next = item->next;
        else pool->large_list = item->next;
        if(item->next!=NULL) item->next->prev = item->prev;
        free(item);
        release_physical_pages(alloc_ptr, alloc_size);
        return 0;
    }

    return -3;
}

int mempool_init(void){
    int ret;

    if (g_mem_initialized) return 0;

    memset(&g_free_list, 0, sizeof(g_free_list));
    memset(&g_mem_pool, 0, sizeof(g_mem_pool));

    ret = free_list_init(&g_free_list);
    if (ret != 0) return ret;

    ret = mem_pool_init(&g_mem_pool);
    if (ret != 0) {
        free_list_destroy(&g_free_list);
        return ret;
    }
    g_mem_pool.mem_base = g_free_list.mem_base;

    g_mem_initialized = 1;
    return 0;
}



int mempool_destroy(void)
{
    int ret;

    if (!g_mem_initialized)
        return 0;

    ret = mem_pool_destroy(&g_mem_pool);
    if (ret != 0)
        return ret;

    ret = free_list_destroy(&g_free_list);
    if (ret != 0)
        return ret;

    memset(&g_free_list, 0, sizeof(g_free_list));
    memset(&g_mem_pool, 0, sizeof(g_mem_pool));
    g_mem_initialized = 0;

    
    return 0;
}

#if MEM_BACKEND == MEM_BACKEND_CUSTOM

void *mem_alloc(size_t size){
    void *ptr;

    pthread_mutex_lock(&g_mem_lock);
    ptr = g_mem_initialized
        ? mem_alloc_ctx(&g_free_list, &g_mem_pool, size) : NULL;
    pthread_mutex_unlock(&g_mem_lock);
    return ptr;
}

void *mem_calloc(size_t count, size_t size){
    if (count != 0 && size > SIZE_MAX / count)
        return NULL;

    size_t total = count * size;
    void *ptr = mem_alloc(total);
    if (ptr != NULL)
        memset(ptr, 0, total);
    return ptr;
}

void *mem_realloc(void *ptr, size_t size){
    if (ptr == NULL)
        return mem_alloc(size);
    if (size == 0) {
        mem_free(ptr);
        return NULL;
    }
    pthread_mutex_lock(&g_mem_lock);
    if (!g_mem_initialized) {
        pthread_mutex_unlock(&g_mem_lock);
        return NULL;
    }
    size_t old_capacity = mem_capacity_ctx(&g_mem_pool, ptr);
    size_t new_capacity = allocation_class_size(size);
    if (old_capacity == 0 || new_capacity == 0) {
        pthread_mutex_unlock(&g_mem_lock);
        return NULL;
    }
    if (old_capacity == new_capacity) {
        pthread_mutex_unlock(&g_mem_lock);
        return ptr;
    }

    void *new_ptr = mem_alloc_ctx(&g_free_list, &g_mem_pool, size);
    if (new_ptr == NULL) {
        pthread_mutex_unlock(&g_mem_lock);
        return NULL;
    }
    memcpy(new_ptr, ptr, old_capacity < size ? old_capacity : size);
    if (mem_free_ctx(&g_free_list, &g_mem_pool, ptr) != 0) {
        mem_free_ctx(&g_free_list, &g_mem_pool, new_ptr);
        pthread_mutex_unlock(&g_mem_lock);
        return NULL;
    }
    pthread_mutex_unlock(&g_mem_lock);
    return new_ptr;
}

int mem_free(void *ptr){
    int ret;

    pthread_mutex_lock(&g_mem_lock);
    ret = g_mem_initialized
        ? mem_free_ctx(&g_free_list, &g_mem_pool, ptr) : -1;
    pthread_mutex_unlock(&g_mem_lock);
    return ret;
}

int mem_init(void){
    int ret;

    pthread_mutex_lock(&g_mem_lock);
    ret = mempool_init();
    pthread_mutex_unlock(&g_mem_lock);
    return ret;
}

int mem_destroy(void){
    int ret;

    pthread_mutex_lock(&g_mem_lock);
    ret = mempool_destroy();
    pthread_mutex_unlock(&g_mem_lock);
    return ret;
}

#elif MEM_BACKEND == MEM_BACKEND_SYSTEM

void *mem_alloc(size_t size){
    return malloc(size);
}

void *mem_calloc(size_t count, size_t size){
    return calloc(count, size);
}

void *mem_realloc(void *ptr, size_t size){
    return realloc(ptr, size);
}

int mem_free(void *ptr){
    if (ptr == NULL)
        return 0;
    free(ptr);
    (void)malloc_trim(0);
    return 0;
}

int mem_init(void){
    return 0;
}

int mem_destroy(void){
    (void)malloc_trim(0);
    return 0;
}

#elif MEM_BACKEND == MEM_BACKEND_JEMALLOC

void *mem_alloc(size_t size){
    return malloc(size);
}

void *mem_calloc(size_t count, size_t size){
    return calloc(count, size);
}

void *mem_realloc(void *ptr, size_t size){
    return realloc(ptr, size);
}

int mem_free(void *ptr){
    free(ptr);
    return 0;
}

int mem_init(void){
    return 0;
}

int mem_destroy(void){
    return 0;
}
#endif
