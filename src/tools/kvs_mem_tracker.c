#include <stdio.h>
#include <unistd.h>
#include <string.h>

typedef struct {
    unsigned long vm_size_kb;
    unsigned long vm_rss_kb;
} mem_usage_t;

int mem_usage_read(mem_usage_t *usage)
{
    FILE *fp;
    char line[256];

    if (usage == NULL)
        return -1;

    usage->vm_size_kb = 0;
    usage->vm_rss_kb = 0;
    fp = fopen("/proc/self/status", "r");
    if (fp == NULL)
        return -1;

    while (fgets(line, sizeof(line), fp) != NULL) {
        if (sscanf(line, "VmSize: %lu", &usage->vm_size_kb) == 1)
            continue;
        if (sscanf(line, "VmRSS: %lu", &usage->vm_rss_kb) == 1)
            continue;
    }

    fclose(fp);
    return 0;
}

int mem_track(void){
    FILE *fp;

    fp = fopen("/proc/self/status", "r");

    char line[256];

    while(fgets(line, sizeof(line), fp))
    {
        if(strncmp(line,"VmSize",6)==0 ||
           strncmp(line,"VmRSS",5)==0)
        {
            printf("%s", line);
        }
    }
    fclose(fp);
    return 0;
}
