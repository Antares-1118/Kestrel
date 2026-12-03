#include "kvs_bgsave.h"
#include "kvs_rdb.h"
#include "../config.h"

#include <errno.h>
#include <signal.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static volatile sig_atomic_t bgsave_pid = -1;
static volatile sig_atomic_t child_finished;
static volatile sig_atomic_t child_status;
static char bgsave_status_path[PATH_MAX];

static int write_bgsave_status(const char *status)
{
    char temp[PATH_MAX];
    int n = snprintf(temp, sizeof(temp), "%s.tmp", bgsave_status_path);
    if (n < 0 || (size_t)n >= sizeof(temp)) return -1;
    FILE *file = fopen(temp, "w");
    if (!file) return -1;
    int failed = fputs(status, file) == EOF;
    if (fclose(file) != 0) failed = 1;
    if (failed || rename(temp, bgsave_status_path) != 0) {
        unlink(temp);
        return -1;
    }
    return 0;
}

static sigset_t previous_signal_mask;
static struct sigaction previous_sigchld_action;
static int signal_initialized;

static void bgsave_sigchld(int signo)
{
    (void)signo;
    int saved_errno = errno;
    pid_t child = (pid_t)bgsave_pid;
    if (child > 0) {
        int status;
        pid_t result;
        do {
            result = waitpid(child, &status, WNOHANG);
        } while (result < 0 && errno == EINTR);
        if (result == child) {
            child_status = status;
            child_finished = 1;
        }
    }
    errno = saved_errno;
}

void kvs_bgsave_reap(void)
{
    /* 信号处理函数已回收子进程；这里仅消费结果并执行普通 IO。 */
    if (!child_finished) return;
    int status = child_status;
    child_finished = 0;
    bgsave_pid = -1;
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        (void)write_bgsave_status("FAILED\n");
        fprintf(stderr, "Background save failed\n");
    }
}

int kvs_bgsave_events_init(void)
{
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGCHLD);
    if (sigprocmask(SIG_BLOCK, &mask, &previous_signal_mask) != 0)
        return -1;
    struct sigaction action = {0};
    action.sa_handler = bgsave_sigchld;
    action.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGCHLD, &action, &previous_sigchld_action) != 0) {
        sigprocmask(SIG_SETMASK, &previous_signal_mask, NULL);
        return -1;
    }
    signal_initialized = 1;
    return 0;
}

int kvs_bgsave_events_enable(void)
{
    /* 仅主线程解除屏蔽；此前创建的工作线程继续屏蔽 SIGCHLD。 */
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGCHLD);
    return sigprocmask(SIG_UNBLOCK, &mask, NULL);
}

void kvs_bgsave_events_close(void)
{
    if (!signal_initialized) return;
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGCHLD);
    sigprocmask(SIG_BLOCK, &mask, NULL);
    kvs_bgsave_reap();
    sigaction(SIGCHLD, &previous_sigchld_action, NULL);
    sigprocmask(SIG_SETMASK, &previous_signal_mask, NULL);
    signal_initialized = 0;
}

/* 所有阶段均为互斥的墙钟时间；嵌套的细分指标不重复计入。 */
static void write_save_debug_report(const char *path_prefix,
                                   uint64_t begin, uint64_t prepared,
                                   uint64_t fork_begin, uint64_t child_begin,
                                   uint64_t saved, uint64_t finished, int result)
{
    const rdb_save_metrics_t *m = rdb_save_metrics_get();
    struct { const char *name; uint64_t ns; } stages[] = {
        {"prepare", prepared - begin},
        {"status_running", fork_begin - prepared},
        {"fork_and_child_schedule", child_begin - fork_begin},
        {"snapshot_create", m->open_ns},
        {"writer_init", m->writer_init_ns},
        {"scan_serialize_crc_submit", m->serialize_ns},
        {"io_wait", m->io_wait_ns},
        {"fsync", m->fdatasync_ns},
        {"snapshot_rename", m->rename_ns},
        {"writer_destroy", m->writer_destroy_ns},
        {"snapshot_close", m->close_ns},
        {"status_finished", finished - saved},
        {"other", 0}
    };
    uint64_t total = finished - begin, measured = 0;
    size_t count = sizeof(stages) / sizeof(stages[0]);
    for (size_t i = 0; i + 1 < count; ++i) measured += stages[i].ns;
    /* 失败路径上的未闭合计时可能重叠，不输出误导性的百分比。 */
    if (!total || measured > total) {
        fprintf(stderr, "SAVE debug: invalid timing boundaries; report skipped\n");
        return;
    }
    stages[count - 1].ns = total - measured;
    char path[PATH_MAX], temp[PATH_MAX];
    int n = snprintf(path, sizeof(path), "%s.save-%ld-%" PRIu64 ".csv",
                     path_prefix, (long)getpid(), begin);
    if (n < 0 || (size_t)n >= sizeof(path)) return;
    n = snprintf(temp, sizeof(temp), "%s.tmp", path);
    if (n < 0 || (size_t)n >= sizeof(temp)) return;
    FILE *fp = fopen(temp, "w");
    if (!fp) { perror("SAVE debug report"); return; }
    int failed = fprintf(fp, "stage,nanoseconds,percent,result\n") < 0;
    for (size_t i = 0; i < count; ++i)
        if (fprintf(fp, "%s,%" PRIu64 ",%.9f,%s\n", stages[i].name,
                    stages[i].ns, 100.0 * stages[i].ns / total,
                    result == 0 ? "SAVED" : "FAILED") < 0) failed = 1;
    if (fclose(fp) != 0) failed = 1;
    if (failed || rename(temp, path) != 0) {
        unlink(temp);
        fprintf(stderr, "SAVE debug: report write failed\n");
        return;
    }
    fprintf(stderr, "SAVE debug: %.3f ms, report=%s\n", total / 1e6, path);
}

int kvs_bgsave_start(void *instance, kvs_bgsave_save_fn save, const char *path)
{
    pid_t pid;
    int debug = g_config.save_debug && !strcmp(g_config.PERSISTENCE_MODE, "RDB");
    uint64_t begin = debug ? rdb_metrics_now_ns() : 0;
    uint64_t prepared = 0, fork_begin = 0;

    kvs_bgsave_reap();//回收已有结束的子进程
    if (bgsave_pid > 0)//已有子进程正在SAVE
        return 1;
    if (save == NULL || path == NULL)
        return -1;
    if (strcmp(g_config.PERSISTENCE_MODE, "RDB") == 0 &&
        rdb_snapshot_fd_init(path) != 0)
        return -1;

    int length = snprintf(bgsave_status_path, sizeof(bgsave_status_path),
                          "%s.bgsave.status", path);
    if (length < 0 || (size_t)length >= sizeof(bgsave_status_path))
        return -1;
    if (debug) prepared = rdb_metrics_now_ns();
    if (write_bgsave_status("RUNNING\n") != 0)
        return -1;

    if (debug) fork_begin = rdb_metrics_now_ns();
    sigset_t mask, old_mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGCHLD);
    if (sigprocmask(SIG_BLOCK, &mask, &old_mask) != 0) {
        (void)write_bgsave_status("FAILED\n");
        return -1;
    }
    pid = fork();
    if (pid < 0) {
        sigprocmask(SIG_SETMASK, &old_mask, NULL);
        (void)write_bgsave_status("FAILED\n");
        return -1;
    }
    if (pid == 0) {
        sigprocmask(SIG_SETMASK, &old_mask, NULL);
        uint64_t child_begin = debug ? rdb_metrics_now_ns() : 0;
        if (debug) rdb_save_metrics_reset();
        int result = save(instance, path);
        uint64_t saved = debug ? rdb_metrics_now_ns() : 0;
        if (write_bgsave_status(result == 0 ? "SAVED\n" : "FAILED\n") != 0)
            result = -1;
        if (debug) {
            uint64_t finished = rdb_metrics_now_ns();
            write_save_debug_report(path, begin, prepared, fork_begin, child_begin,
                                    saved, finished, result);
        }
        _exit(result == 0 ? 0 : 1);
    }

    bgsave_pid = pid;
    sigprocmask(SIG_SETMASK, &old_mask, NULL);
    return 0;
}
