#!/bin/bash

set -uo pipefail
rm -f ../kvs_file ../kvs_file.log
script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(cd -- "$script_dir/.." && pwd)
config_file="$project_dir/config/config.ini"
result_file="$script_dir/batch_100k_result.log"

config_ip=$(sed -n \
    's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' \
    "$config_file" | head -n 1)
config_port=$(sed -n \
    's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' \
    "$config_file" | head -n 1)

ip=${1:-$config_ip}
port=${2:-$config_port}
start=${3:-000001}
count=${4:-100000}

echo "[TEST] 请启动主节点"
while ! pid=$(pgrep kvstore); do
    sleep 1
done
echo "[TEST] 主节点已启动: pid = $pid"

# 现有 get_100k 固定检查 000001..100000，防止脚本给出错误的一致性结论。
if [[ ! $start =~ ^[0-9]+$ || ! $count =~ ^[0-9]+$ ]]; then
    echo "start and count must be unsigned decimal integers" >&2
    exit 1
fi
if ((10#$start != 1 || 10#$count != 100000)); then
    echo "run_batch_100k_test.sh requires start=000001 and count=100000" >&2
    echo "usage: $0 [ip] [port] [000001] [100000]" >&2
    exit 1
fi

make -s -C "$script_dir" insert_100k_batch get_100k || exit 1
: > "$result_file"

echo "[TEST] 拼接发送 100000 条数据" | tee -a "$result_file"
stdbuf -oL "$script_dir/insert_100k_batch" \
    "$ip" "$port" "$start" "$count" \
    2>&1 | tee -a "$result_file"
insert_status=${PIPESTATUS[0]}
if [[ $insert_status -ne 0 ]]; then
    echo "[FAIL] 拼接发送失败" | tee -a "$result_file"
    exit "$insert_status"
fi

echo "[TEST] 使用 get_100k 校验数据一致性" | tee -a "$result_file"
stdbuf -oL "$script_dir/get_100k" "$ip" "$port" \
    2>&1 | tee -a "$result_file"
get_status=${PIPESTATUS[0]}
if [[ $get_status -ne 0 ]]; then
    echo "[FAIL] get_100k 数据一致性校验失败" | tee -a "$result_file"
    exit "$get_status"
fi

echo "[PASS] 拼接发送及数据一致性校验通过，结果: $result_file" \
    | tee -a "$result_file"
rm -f ../kvs_file ../kvs_file.log