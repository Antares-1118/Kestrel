#define _POSIX_C_SOURCE 200809L

#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <limits.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define DEFAULT_IP    "192.168.175.130"
#define DEFAULT_PORT  "2000"
#define DEFAULT_START "1"
#define DEFAULT_COUNT "100000"
#define SAMPLE_NS     1000000L
#define START_SETTLE_SECONDS 2

typedef struct memory_usage_s {
    unsigned long vm_rss_kb;
    unsigned long vm_size_kb;
} memory_usage_t;

static int parse_pid(const char *text, pid_t *pid)
{
    char *end = NULL;
    long value;

    if (text == NULL || text[0] == '\0' || text[0] == '-')
        return -1;

    errno = 0;
    value = strtol(text, &end, 10);
    if (errno != 0 || *end != '\0' || value <= 0 || value > INT_MAX)
        return -1;

    *pid = (pid_t)value;
    return 0;
}

static int read_process_name(pid_t pid, char *name, size_t capacity)
{
    char path[64];
    FILE *file;

    snprintf(path, sizeof(path), "/proc/%ld/comm", (long)pid);
    file = fopen(path, "r");
    if (file == NULL)
        return -1;
    if (fgets(name, (int)capacity, file) == NULL) {
        fclose(file);
        return -1;
    }
    fclose(file);
    name[strcspn(name, "\r\n")] = '\0';
    return 0;
}

static int find_kvstore_pid(pid_t *result)
{
    DIR *proc = opendir("/proc");
    struct dirent *entry;
    pid_t found = 0;
    int matches = 0;

    if (proc == NULL) {
        perror("opendir /proc");
        return -1;
    }

    while ((entry = readdir(proc)) != NULL) {
        char name[64];
        pid_t pid;
        size_t i;

        for (i = 0; entry->d_name[i] != '\0'; i++) {
            if (!isdigit((unsigned char)entry->d_name[i]))
                break;
        }
        if (i == 0 || entry->d_name[i] != '\0' ||
            parse_pid(entry->d_name, &pid) != 0 ||
            read_process_name(pid, name, sizeof(name)) != 0 ||
            strcmp(name, "kvstore") != 0)
            continue;

        found = pid;
        matches++;
    }
    closedir(proc);

    if (matches == 0) {
        fprintf(stderr, "no running kvstore process found\n");
        return -1;
    }
    if (matches > 1) {
        fprintf(stderr,
                "found %d kvstore processes; specify the target PID\n",
                matches);
        return -1;
    }

    *result = found;
    return 0;
}

static int read_memory_usage(pid_t pid, memory_usage_t *usage)
{
    char path[64];
    char line[256];
    FILE *file;
    int got_rss = 0;
    int got_size = 0;

    snprintf(path, sizeof(path), "/proc/%ld/status", (long)pid);
    file = fopen(path, "r");
    if (file == NULL)
        return -1;

    while (fgets(line, sizeof(line), file) != NULL) {
        if (sscanf(line, "VmRSS: %lu kB", &usage->vm_rss_kb) == 1)
            got_rss = 1;
        else if (sscanf(line, "VmSize: %lu kB", &usage->vm_size_kb) == 1)
            got_size = 1;
    }
    fclose(file);
    return got_rss && got_size ? 0 : -1;
}

static void update_peak(memory_usage_t *peak, const memory_usage_t *sample)
{
    if (sample->vm_rss_kb > peak->vm_rss_kb)
        peak->vm_rss_kb = sample->vm_rss_kb;
    if (sample->vm_size_kb > peak->vm_size_kb)
        peak->vm_size_kb = sample->vm_size_kb;
}

static void print_usage(const char *label, const memory_usage_t *usage)
{
    printf("%-5s VmRSS: %lu kB (%.2f MiB), VmSize: %lu kB (%.2f MiB)\n",
           label, usage->vm_rss_kb, usage->vm_rss_kb / 1024.0,
           usage->vm_size_kb, usage->vm_size_kb / 1024.0);
}

static void wait_for_startup_settle(void)
{
    struct timespec remaining = {.tv_sec = START_SETTLE_SECONDS};

    while (nanosleep(&remaining, &remaining) != 0 && errno == EINTR)
        ;
}

static int get_insert_data_path(char *path, size_t capacity)
{
    ssize_t length = readlink("/proc/self/exe", path, capacity - 1);
    char *slash;

    if (length < 0 || (size_t)length >= capacity - 1)
        return -1;
    path[length] = '\0';
    slash = strrchr(path, '/');
    if (slash == NULL)
        return -1;
    if ((size_t)(slash - path) + sizeof("/insert_data") > capacity)
        return -1;
    strcpy(slash + 1, "insert_data");
    return 0;
}

static int run_insert_data(const char *program, char *const child_argv[],
                           pid_t kvstore_pid, memory_usage_t *peak)
{
    struct timespec interval = {.tv_nsec = SAMPLE_NS};
    pid_t child;
    int status;

    fflush(NULL);
    child = fork();
    if (child < 0) {
        perror("fork");
        return -1;
    }
    if (child == 0) {
        if (freopen("/dev/null", "w", stdout) == NULL) {
            perror("redirect insert_data stdout");
            _exit(127);
        }
        execv(program, child_argv);
        perror("execv insert_data");
        _exit(127);
    }

    for (;;) {
        pid_t waited;

        if (peak != NULL) {
            memory_usage_t sample = {0};

            if (read_memory_usage(kvstore_pid, &sample) != 0) {
                fprintf(stderr, "failed to read /proc/%ld/status: %s\n",
                        (long)kvstore_pid, strerror(errno));
                kill(child, SIGTERM);
                waitpid(child, NULL, 0);
                return -1;
            }
            update_peak(peak, &sample);
        }

        waited = waitpid(child, &status, WNOHANG);
        if (waited == child)
            break;
        if (waited < 0) {
            if (errno == EINTR)
                continue;
            perror("waitpid");
            return -1;
        }
        nanosleep(&interval, NULL);
    }

    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        if (WIFEXITED(status))
            fprintf(stderr, "insert_data exited with status %d\n",
                    WEXITSTATUS(status));
        else if (WIFSIGNALED(status))
            fprintf(stderr, "insert_data was killed by signal %d\n",
                    WTERMSIG(status));
        return -1;
    }
    return 0;
}

static void show_help(const char *program)
{
    fprintf(stderr,
            "usage: %s [kvstore-pid [ip port start count]]\n"
            "defaults: auto-detected PID, %s %s %s %s\n",
            program, DEFAULT_IP, DEFAULT_PORT, DEFAULT_START, DEFAULT_COUNT);
}

int main(int argc, char *argv[])
{
    const char *ip = DEFAULT_IP;
    const char *port = DEFAULT_PORT;
    const char *start = DEFAULT_START;
    const char *count = DEFAULT_COUNT;
    char insert_data_path[PATH_MAX];
    memory_usage_t start_usage = {0};
    memory_usage_t peak_usage = {0};
    memory_usage_t end_usage = {0};
    pid_t kvstore_pid;
    int insert_ok;
    int delete_ok;
    char *insert_argv[6];
    char *delete_argv[7];

    if (argc != 1 && argc != 2 && argc != 6) {
        show_help(argv[0]);
        return EXIT_FAILURE;
    }
    if (argc >= 2) {
        if (parse_pid(argv[1], &kvstore_pid) != 0) {
            fprintf(stderr, "invalid kvstore PID: %s\n", argv[1]);
            return EXIT_FAILURE;
        }
    } else if (find_kvstore_pid(&kvstore_pid) != 0) {
        return EXIT_FAILURE;
    }
    if (argc == 6) {
        ip = argv[2];
        port = argv[3];
        start = argv[4];
        count = argv[5];
    }

    if (get_insert_data_path(insert_data_path,
                             sizeof(insert_data_path)) != 0) {
        fprintf(stderr, "failed to locate insert_data beside mem_test\n");
        return EXIT_FAILURE;
    }
    if (access(insert_data_path, X_OK) != 0) {
        fprintf(stderr, "%s is not executable: %s\n",
                insert_data_path, strerror(errno));
        return EXIT_FAILURE;
    }

    wait_for_startup_settle();
    if (read_memory_usage(kvstore_pid, &start_usage) != 0) {
        fprintf(stderr, "cannot read memory usage for PID %ld: %s\n",
                (long)kvstore_pid, strerror(errno));
        return EXIT_FAILURE;
    }

    printf("Monitoring kvstore PID %ld\n", (long)kvstore_pid);
    print_usage("Start", &start_usage);
    peak_usage = start_usage;

    insert_argv[0] = insert_data_path;
    insert_argv[1] = (char *)ip;
    insert_argv[2] = (char *)port;
    insert_argv[3] = (char *)start;
    insert_argv[4] = (char *)count;
    insert_argv[5] = NULL;
    insert_ok = run_insert_data(insert_data_path, insert_argv,
                                kvstore_pid, &peak_usage);
    if (insert_ok == 0)
        printf("Insert completed\n");
    print_usage("Peak", &peak_usage);

    delete_argv[0] = insert_data_path;
    delete_argv[1] = (char *)ip;
    delete_argv[2] = (char *)port;
    delete_argv[3] = (char *)start;
    delete_argv[4] = (char *)count;
    delete_argv[5] = "--delete-only";
    delete_argv[6] = NULL;
    delete_ok = run_insert_data(insert_data_path, delete_argv,
                                kvstore_pid, NULL);
    if (delete_ok == 0)
        printf("Delete completed\n");

    if (read_memory_usage(kvstore_pid, &end_usage) != 0) {
        fprintf(stderr, "cannot read final memory usage for PID %ld: %s\n",
                (long)kvstore_pid, strerror(errno));
        return EXIT_FAILURE;
    }
    print_usage("End", &end_usage);

    remove("../kvs_file");

    return insert_ok == 0 && delete_ok == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
