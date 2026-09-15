#!/bin/bash

set -uo pipefail
rm -f ../kvs_file ../kvs_file.log

script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(cd -- "$script_dir/.." && pwd)
config_file="$project_dir/config/config.ini"

config_ip=$(sed -n \
    's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' \
    "$config_file" | head -n 1)
config_port=$(sed -n \
    's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' \
    "$config_file" | head -n 1)

ip=${1:-$config_ip}
port=${2:-$config_port}
payload_bytes=${3:-262144}
fragment_bytes=${4:-4096}

echo "[TEST] 请启动主节点"
while ! pid=$(pgrep kvstore); do
    sleep 1
done
echo "[TEST] 主节点已启动: pid = $pid"

make -s -C "$script_dir" long_command_test || exit 1

echo "[TEST] 超长指令分/粘包: payload=$payload_bytes fragment=$fragment_bytes"
"$script_dir/long_command_test" \
    "$ip" "$port" "$payload_bytes" "$fragment_bytes"
rm -f ../kvs_file ../kvs_file.log