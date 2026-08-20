#include <stdio.h>
#include <unistd.h>
#include <string.h>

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