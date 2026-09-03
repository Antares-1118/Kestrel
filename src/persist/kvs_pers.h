#ifndef KVS_PERS_H
#define KVS_PERS_H

#include <stdint.h>
#include <stdio.h>

typedef struct{
    uint32_t key_len;
    uint32_t value_len;
    uint32_t crc32;
}KvRecord;


int load_file(char *kvs_path);

#endif