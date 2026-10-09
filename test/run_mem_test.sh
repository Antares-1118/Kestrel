#!/bin/bash

set -u

script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(cd -- "$script_dir/.." && pwd)
log_dir="$script_dir/log"
backends=(custom system jemalloc)
cycles=${MEM_TEST_CYCLES:-10}

say() {
    printf '\r%s\r\n' "$*"
}

read_proc_mem() {
    awk '
        /^VmSize:/ { vmsize = $2 }
        /^VmRSS:/  { vmrss = $2 }
        END {
            if (vmsize == "" || vmrss == "")
                exit 1
            print vmsize, vmrss
        }
    ' "/proc/$1/status"
}

cd "$project_dir" || exit 1
mkdir -p "$log_dir"
stty opost onlcr < /dev/tty 2>/dev/null || true

sudo -v || exit 1
gcc ./src/tools/kvs_mem_tracker.c -o ./tracker || exit 1
make -s -C test insert_100k || exit 1

ip=$(sed -n 's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
port=$(sed -n 's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' ./config/config.ini)

for ((i = 0; i < ${#backends[@]}; i++)); do
    backend=${backends[$i]}
    result_log="$log_dir/test_${i}_mem.log"
    server_log="$log_dir/kvstore_${i}.log"

    say "==== 第$((i + 1))轮：$backend ===="

    sudo pkill -x kvstore 2>/dev/null || true
    for ((retry = 0; retry < 50; retry++)); do
        ! pgrep -x kvstore >/dev/null && break
        sleep 0.1
    done
    if pgrep -x kvstore >/dev/null; then
        say "[TEST] 旧 kvstore 进程未退出"
        exit 1
    fi

    rm -f ./kvs_file ./kvs_file.log
    make -s clean || exit 1
    make -s MEMORY="$backend" || exit 1

    {
        echo "==== Backend: $backend ===="
        echo "==== Insert/QPS ===="
    } > "$result_log"

    say "[TEST] 正在后台启动主节点"
    sudo -n stdbuf -oL -eL ./kvstore > "$server_log" 2>&1 &
    server_job_pid=$!

    pid=""
    for ((retry = 0; retry < 50; retry++)); do
        pid=$(pgrep -n -x kvstore 2>/dev/null || true)
        [[ -n "$pid" ]] && break
        sleep 0.1
    done
    if [[ -z "$pid" ]]; then
        say "[TEST] 主节点启动失败，请检查 $server_log"
        wait "$server_job_pid" 2>/dev/null || true
        exit 1
    fi

    ready=0
    for ((retry = 0; retry < 100; retry++)); do
        if ss -ltnH | awk -v suffix=":$port" \
            '$4 ~ suffix "$" { found = 1 } END { exit !found }'; then
            ready=1
            break
        fi
        if ! sudo kill -0 "$pid" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    if [[ $ready -ne 1 ]]; then
        say "[TEST] 主节点未监听端口 $port，请检查 $server_log"
        sudo kill "$pid" 2>/dev/null || true
        wait "$server_job_pid" 2>/dev/null || true
        exit 1
    fi

    say "[TEST] 主节点已启动: pid = $pid，等待 1 秒后开始测试"
    sleep 1
    workload_status=0
    tracker_status=0

    for ((cycle = 1; cycle <= cycles; cycle++)); do
        echo "==== Cycle $cycle: Insert ====" >> "$result_log"
        if ! read -r baseline_vmsize baseline_vmrss \
            < <(read_proc_mem "$pid"); then
            say "[TEST] 无法读取主节点插入前的内存基线"
            tracker_status=1
            break
        fi
        ./tracker "$pid" "$baseline_vmsize" "$baseline_vmrss" \
            >> "$result_log" 2>&1 &
        tracker_pid=$!
        say "[TEST] 第${cycle}轮插入基线: VmSize=${baseline_vmsize} KB, VmRSS=${baseline_vmrss} KB"

        ./test/insert_100k "$ip" "$port" 000001 100000 \
            >> "$result_log" 2>&1
        workload_status=$?

        # 保持满载状态，单独固化本轮插入阶段的峰值。
        sleep 1
        kill -USR1 "$tracker_pid" 2>/dev/null || true
        wait "$tracker_pid"
        tracker_status=$?

        if [[ $workload_status -ne 0 || $tracker_status -ne 0 ]]; then
            break
        fi

        echo "==== Cycle $cycle: Delete ====" >> "$result_log"
        if ! read -r baseline_vmsize baseline_vmrss \
            < <(read_proc_mem "$pid"); then
            say "[TEST] 无法读取主节点删除前的内存基线"
            tracker_status=1
            break
        fi
        ./tracker "$pid" "$baseline_vmsize" "$baseline_vmrss" \
            >> "$result_log" 2>&1 &
        tracker_pid=$!
        say "[TEST] 第${cycle}轮删除基线: VmSize=${baseline_vmsize} KB, VmRSS=${baseline_vmrss} KB"

        ./test/insert_100k "$ip" "$port" 000001 100000 --delete-only \
            >> "$result_log" 2>&1
        workload_status=$?

        # 等待临时缓冲释放，单独采集本轮删除干净后的 RSS。
        sleep 1
        kill -USR1 "$tracker_pid" 2>/dev/null || true
        wait "$tracker_pid"
        tracker_status=$?

        if [[ $workload_status -ne 0 || $tracker_status -ne 0 ]]; then
            break
        fi
    done

    sudo kill "$pid" 2>/dev/null || true
    wait "$server_job_pid" 2>/dev/null || true

    rm -f ./kvs_file ./kvs_file.log

    if [[ $workload_status -ne 0 ]]; then
        say "[TEST] 插入/删除失败，请检查 $result_log 和 $server_log"
        exit "$workload_status"
    fi
    if [[ $tracker_status -ne 0 ]]; then
        say "[TEST] 内存追踪失败，请检查 $result_log"
        exit "$tracker_status"
    fi

    say "[TEST] 测试完成: $result_log"
done

sed -i 's/^[[:space:]]*MEMORY[[:space:]].*$/MEMORY ?= custom/' ./Makefile
say "[TEST] 三种内存池测试全部完成"
