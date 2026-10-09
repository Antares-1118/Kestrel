#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdbool.h>
#include <signal.h>

static volatile sig_atomic_t sample_end = 0;

static void request_end_sample(int signal_number)
{
    (void)signal_number;
    sample_end = 1;
}

typedef struct {
    unsigned long start_vmsize;
    unsigned long start_vmrss;

    unsigned long peak_vmsize;
    unsigned long peak_vmrss;

    unsigned long end_vmsize;
    unsigned long end_vmrss;
} MemStat;

// 读取 /proc/pid/status 获取 VmSize VmRSS，单位KB
bool get_proc_mem(int pid, unsigned long *vmsize, unsigned long *vmrss)
{
    char path[128];
    FILE *fp;
    char line[256];

    snprintf(path, sizeof(path), "/proc/%d/status", pid);
    fp = fopen(path, "r");
    if (!fp) return false;
    
    *vmsize = 0;
    *vmrss = 0;
    while (fgets(line, sizeof(line), fp)) {
        if (strstr(line, "VmSize:")) {
            sscanf(line, "VmSize: %lu kB", vmsize);
        } else if (strstr(line, "VmRSS:")) {
            sscanf(line, "VmRSS: %lu kB", vmrss);
        }
    }
    fclose(fp);
    return true;
}

// 监控主函数
bool monitor_pid(int pid, MemStat *stat, int interval_ms,
                 bool has_baseline, unsigned long baseline_vmsize,
                 unsigned long baseline_vmrss)
{
    unsigned long vs = 0, rs = 0;
    bool first = !has_baseline;

    if (has_baseline) {
        stat->start_vmsize = baseline_vmsize;
        stat->start_vmrss = baseline_vmrss;
        stat->peak_vmsize = baseline_vmsize;
        stat->peak_vmrss = baseline_vmrss;
    } else {
        stat->peak_vmsize = 0;
        stat->peak_vmrss = 0;
    }

    while (!sample_end) {
        if (!get_proc_mem(pid, &vs, &rs))
            return false;
        if (first) {
            stat->start_vmsize = vs;
            stat->start_vmrss = rs;
            first = false;
        }
        if (vs > stat->peak_vmsize) stat->peak_vmsize = vs;
        if (rs > stat->peak_vmrss) stat->peak_vmrss = rs;

        usleep(interval_ms * 1000);
    }

    if (!get_proc_mem(pid, &stat->end_vmsize, &stat->end_vmrss))
        return false;
    return !first;
}

int main(int argc, char** argv)
{
    bool has_baseline = false;
    unsigned long baseline_vmsize = 0;
    unsigned long baseline_vmrss = 0;

    if (argc != 2 && argc != 4) {
        printf("usage: %s pid [baseline_vmsize_kb baseline_vmrss_kb]\n", argv[0]);
        return 1;
    }
    int pid = atoi(argv[1]);
    if (argc == 4) {
        char *end = NULL;

        baseline_vmsize = strtoul(argv[2], &end, 10);
        if (*argv[2] == '\0' || *end != '\0') {
            fprintf(stderr, "invalid baseline VmSize: %s\n", argv[2]);
            return 1;
        }
        baseline_vmrss = strtoul(argv[3], &end, 10);
        if (*argv[3] == '\0' || *end != '\0') {
            fprintf(stderr, "invalid baseline VmRSS: %s\n", argv[3]);
            return 1;
        }
        has_baseline = true;
    }
    MemStat ms = {0};
    struct sigaction action = {0};
    action.sa_handler = request_end_sample;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGUSR1, &action, NULL) != 0) {
        perror("sigaction");
        return 1;
    }

    if (!monitor_pid(pid, &ms, 100, has_baseline,
                     baseline_vmsize, baseline_vmrss)) {
        fprintf(stderr, "target exited before end sampling\n");
        return 1;
    }

    printf("==== Memory Stat (KB) ====\n");
    printf("Start VmSize: %lu\n", ms.start_vmsize);
    printf("Start VmRSS:  %lu\n", ms.start_vmrss);
    printf("Peak VmSize:  %lu\n", ms.peak_vmsize);
    printf("Peak VmRSS:   %lu\n", ms.peak_vmrss);
    printf("End VmSize:   %lu\n", ms.end_vmsize);
    printf("End VmRSS:    %lu\n", ms.end_vmrss);
    return 0;
}
