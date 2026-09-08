#include <stdio.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#ifndef __WAL_H__
#define __WAL_H__

#define WAL_ROOT "wal"

char *file2log(const char *path);

int wal_dir_has_file(char *wal_name);

char* init_wal(char* wal_name);

char *get_wal(char *log_name);

int wal_write(const char *log_path, const char *buf, size_t len);

int wal_io_init(const char *log_path);

void wal_io_destroy(void);

#endif
