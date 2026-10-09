#!/bin/bash

set -uo pipefail

script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(cd -- "$script_dir/.." && pwd)
config_file="$project_dir/config/config.ini"
result_file="$script_dir/batch_100k_result.log"
server_log_dir="$script_dir/log/batch_100k"
batch_sizes=(1 10 20 40 80 160)
runs_per_batch=10

config_ip=$(sed -n \
    's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' \
    "$config_file" | head -n 1)
config_port=$(sed -n \
    's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' \
    "$config_file" | head -n 1)
config_data_file=$(sed -n \
    's/^[[:space:]]*file_path[[:space:]]*=[[:space:]]*//p' \
    "$config_file" | head -n 1)

ip=${1:-$config_ip}
port=${2:-$config_port}
start=${3:-000001}
count=${4:-100000}

server_pid=""
server_job_pid=""
median_qps_values=()
schedule=()

if [[ ! $start =~ ^[0-9]+$ || ! $count =~ ^[0-9]+$ ]]; then
    echo "start and count must be unsigned decimal integers" >&2
    exit 1
fi
if ((10#$start != 1 || 10#$count != 100000)); then
    echo "run_batch_100k_test.sh requires start=000001 and count=100000" >&2
    echo "usage: $0 [ip] [port] [000001] [100000]" >&2
    exit 1
fi
if [[ -z $config_data_file ]]; then
    echo "file_path is missing from $config_file" >&2
    exit 1
fi

if [[ $config_data_file = /* ]]; then
    data_file=$config_data_file
    data_log_file="${config_data_file%.*}.log"
else
    data_file="$project_dir/$config_data_file"
    data_log_file="$project_dir/${config_data_file%.*}.log"
fi
if [[ $data_file == / || $data_file == "$project_dir" ]]; then
    echo "refusing unsafe data path: $data_file" >&2
    exit 1
fi

run_privileged()
{
    if ((EUID == 0)); then
        "$@"
    else
        sudo -n "$@"
    fi
}

stop_server()
{
    if [[ -n $server_pid ]] && run_privileged kill -0 "$server_pid" 2>/dev/null; then
        run_privileged kill "$server_pid" 2>/dev/null || true
        for ((retry = 0; retry < 50; retry++)); do
            if ! run_privileged kill -0 "$server_pid" 2>/dev/null; then
                break
            fi
            sleep 0.1
        done
        if run_privileged kill -0 "$server_pid" 2>/dev/null; then
            run_privileged kill -KILL "$server_pid" 2>/dev/null || true
        fi
    fi

    if [[ -n $server_job_pid ]]; then
        wait "$server_job_pid" 2>/dev/null || true
    fi
    server_pid=""
    server_job_pid=""
}

remove_test_data()
{
    run_privileged rm -f -- "$data_file" "$data_log_file"
}

start_server()
{
    local server_log=$1
    local ready=0

    if ((EUID == 0)); then
        (cd "$project_dir" && stdbuf -oL -eL ./kvstore) \
            > "$server_log" 2>&1 &
    else
        (cd "$project_dir" && sudo -n stdbuf -oL -eL ./kvstore) \
            > "$server_log" 2>&1 &
    fi
    server_job_pid=$!

    server_pid=""
    for ((retry = 0; retry < 50; retry++)); do
        server_pid=$(pgrep -n -x kvstore 2>/dev/null || true)
        [[ -n $server_pid ]] && break
        sleep 0.1
    done
    if [[ -z $server_pid ]]; then
        echo "[FAIL] kvstore failed to start; see $server_log" >&2
        return 1
    fi

    for ((retry = 0; retry < 100; retry++)); do
        if ss -ltnH | awk -v suffix=":$port" \
            '$4 ~ suffix "$" { found = 1 } END { exit !found }'; then
            ready=1
            break
        fi
        if ! run_privileged kill -0 "$server_pid" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    if [[ $ready -ne 1 ]]; then
        echo "[FAIL] kvstore is not listening on port $port; see $server_log" >&2
        return 1
    fi
    return 0
}

cleanup()
{
    stop_server
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT TERM

if ((EUID != 0)); then
    sudo -v || exit 1
fi

mkdir -p "$server_log_dir"
make -s -C "$script_dir" insert_100k_batch || exit 1
if [[ ! -x $project_dir/kvstore ]]; then
    echo "missing $project_dir/kvstore; build the server first" >&2
    exit 1
fi

existing_pids=$(pgrep -x kvstore 2>/dev/null || true)
if [[ -n $existing_pids ]]; then
    echo "[TEST] stopping existing kvstore process"
    run_privileged pkill -x kvstore || exit 1
    for ((retry = 0; retry < 50; retry++)); do
        ! pgrep -x kvstore >/dev/null && break
        sleep 0.1
    done
    if pgrep -x kvstore >/dev/null; then
        echo "[FAIL] existing kvstore process did not stop" >&2
        exit 1
    fi
fi

: > "$result_file"
printf 'batch_size,run,qps,sequence\n' >> "$result_file"

for batch_size in "${batch_sizes[@]}"; do
    for ((run = 1; run <= runs_per_batch; run++)); do
        schedule+=("$batch_size:$run")
    done
done

if ! command -v shuf >/dev/null 2>&1; then
    echo "missing required command: shuf" >&2
    exit 1
fi
mapfile -t schedule < <(printf '%s\n' "${schedule[@]}" | shuf)

echo "[TEST] randomized ${#schedule[@]} runs; each run uses a fresh server and data set"
for ((sequence = 1; sequence <= ${#schedule[@]}; sequence++)); do
    IFS=: read -r batch_size run <<< "${schedule[sequence - 1]}"
    server_log="$server_log_dir/batch_${batch_size}_run_${run}.log"

    stop_server
    remove_test_data || exit 1
    if ! start_server "$server_log"; then
        exit 1
    fi

    echo "[TEST] sequence=$sequence/${#schedule[@]} batch-size=$batch_size run=$run/$runs_per_batch"
    run_output=$(stdbuf -oL "$script_dir/insert_100k_batch" \
        "$ip" "$port" "$start" "$count" "$batch_size" 2>&1)
    run_status=$?
    printf '%s\n' "$run_output"
    if [[ $run_status -ne 0 ]]; then
        echo "[FAIL] batch-size=$batch_size run=$run failed" >&2
        exit "$run_status"
    fi

    qps=$(printf '%s\n' "$run_output" | \
        sed -n 's/.*qps=\([0-9][0-9]*\).*/\1/p' | tail -n 1)
    if [[ ! $qps =~ ^[0-9]+$ ]]; then
        echo "[FAIL] unable to parse qps for batch-size=$batch_size run=$run" >&2
        exit 1
    fi

    printf '%s,%s,%s,%s\n' "$batch_size" "$run" "$qps" "$sequence" \
        >> "$result_file"

    stop_server
    remove_test_data || exit 1
done

for batch_size in "${batch_sizes[@]}"; do
    median_qps=$(awk -F, -v batch="$batch_size" \
        '$1 == batch { print $3 }' "$result_file" | sort -n | \
        awk '{ values[NR] = $1 }
             END {
                 if (NR == 0) exit 1
                 if (NR % 2) printf "%.2f", values[(NR + 1) / 2]
                 else printf "%.2f", (values[NR / 2] + values[NR / 2 + 1]) / 2
             }')
    if [[ -z $median_qps ]]; then
        echo "[FAIL] unable to calculate median for batch-size=$batch_size" >&2
        exit 1
    fi
    median_qps_values+=("$median_qps")
    echo "[RESULT] batch-size=$batch_size median_qps=$median_qps" \
        | tee -a "$result_file"
done

{
    echo
    echo "| batch size | runs | median QPS |"
    echo "|---:|---:|---:|"
    for ((i = 0; i < ${#batch_sizes[@]}; i++)); do
        printf '| %s | %s | %s |\n' \
            "${batch_sizes[$i]}" "$runs_per_batch" "${median_qps_values[$i]}"
    done
} | tee -a "$result_file"

echo "[PASS] all batch tests finished: $result_file"
