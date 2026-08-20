#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void *mem_alloc(size_t size);
int mem_free(void *ptr);
int mem_init(void);
int mem_destroy(void);

typedef struct allocation {
    void *ptr;
    size_t size;
    unsigned char pattern;
} allocation_t;

static void check_alloc(size_t size, unsigned char pattern)
{
    unsigned char *ptr = mem_alloc(size);

    assert(ptr != NULL);
    ptr[0] = pattern;
    if (size > 1)
        ptr[size - 1] = (unsigned char)(pattern ^ 0xffu);
    assert(ptr[0] == pattern);
    if (size > 1)
        assert(ptr[size - 1] == (unsigned char)(pattern ^ 0xffu));
    assert(mem_free(ptr) == 0);
}

static uint32_t next_random(uint32_t *state)
{
    *state = *state * 1664525u + 1013904223u;
    return *state;
}

static void test_size_classes(void)
{
    static const size_t sizes[] = {
        1, 2, 15, 16, 17,
        31, 32, 33,
        63, 64, 65,
        127, 128, 129,
        255, 256, 257,
        511, 512, 513,
        1023, 1024, 1025,
        2047, 2048, 2049,
        4095, 4096, 4097,
        8191, 8192, 8193,
        16384, 65536, 1024 * 1024
    };

    for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); ++i)
        check_alloc(sizes[i], (unsigned char)(i + 1));
}

static void test_multiple_live_allocations(void)
{
    enum { COUNT = 256 };
    allocation_t allocations[COUNT];

    memset(allocations, 0, sizeof(allocations));

    for (size_t i = 0; i < COUNT; ++i) {
        allocations[i].size = 1 + (i * 7919u) % 50000u;
        allocations[i].pattern = (unsigned char)(0x20u + i);
        allocations[i].ptr = mem_alloc(allocations[i].size);
        assert(allocations[i].ptr != NULL);

        memset(allocations[i].ptr, allocations[i].pattern,
               allocations[i].size);
    }

    for (size_t i = 0; i < COUNT; ++i) {
        unsigned char *ptr = allocations[i].ptr;

        assert(ptr[0] == allocations[i].pattern);
        assert(ptr[allocations[i].size - 1] == allocations[i].pattern);
    }

    /* Free in a non-sequential order to exercise list insertion/coalescing. */
    for (size_t i = COUNT; i-- > 0;)
        assert(mem_free(allocations[i].ptr) == 0);
}

static void test_random_workload(void)
{
    enum { SLOTS = 128, OPERATIONS = 3000 };
    allocation_t slots[SLOTS];
    uint32_t random_state = 0x12345678u;

    memset(slots, 0, sizeof(slots));

    for (size_t op = 0; op < OPERATIONS; ++op) {
        size_t index = next_random(&random_state) % SLOTS;

        if (slots[index].ptr != NULL) {
            unsigned char *ptr = slots[index].ptr;
            assert(ptr[0] == slots[index].pattern);
            assert(ptr[slots[index].size - 1] == slots[index].pattern);
            assert(mem_free(slots[index].ptr) == 0);
            slots[index].ptr = NULL;
        }

        /* Include both page-sized classes and large allocations. */
        slots[index].size = 1 + next_random(&random_state) % 200000u;
        slots[index].pattern = (unsigned char)next_random(&random_state);
        slots[index].ptr = mem_alloc(slots[index].size);
        assert(slots[index].ptr != NULL);

        memset(slots[index].ptr, slots[index].pattern,
               slots[index].size);
    }

    for (size_t i = 0; i < SLOTS; ++i) {
        if (slots[i].ptr == NULL)
            continue;

        unsigned char *ptr = slots[i].ptr;
        assert(ptr[0] == slots[i].pattern);
        assert(ptr[slots[i].size - 1] == slots[i].pattern);
        assert(mem_free(slots[i].ptr) == 0);
    }
}

int main(void)
{
    assert(mem_alloc(16) == NULL); /* Initialization is required. */

    assert(mem_init() == 0);
    assert(mem_init() == 0);       /* Initialization is idempotent. */

    test_size_classes();
    test_multiple_live_allocations();
    test_random_workload();

    void *p = mem_alloc(16);
    assert(p != NULL);
    assert(mem_free(p) == 0);
    printf("second mem_free returned %d\n", mem_free(p));

    void *a = mem_alloc(16);
    void *b = mem_alloc(16);
    printf("after double free: a=%p b=%p\n", a, b);

    assert(mem_destroy() == 0);
    assert(mem_destroy() == 0);   /* Shutdown is idempotent. */
    assert(mem_alloc(16) == NULL);

    puts("mempool tests: PASS");
    return 0;
}
