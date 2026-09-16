#!/bin/bash

cd ../ || exit 1

ip=$(sed -n 's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
port=$(sed -n 's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
sed -i '/^[[:space:]]*PERSISTENCE_MODE[[:space:]]*=/s/=.*/= AOF/' ./config/config.ini

wait_for_master() {
    local pid

    while ! pid=$(pgrep -n -x kvstore); do
        sleep 1
    done
    echo "[TEST] 检测到主节点进程: pid = $pid，等待端口就绪"

    while ! nc -z -w 1 "$ip" "$port" >/dev/null 2>&1; do
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "[TEST] 主节点在端口就绪前退出: pid = $pid"
            return 1
        fi
        sleep 1
    done

    echo "[TEST] 主节点已就绪: pid = $pid"
}

rm -f ./kvs_file ./kvs_file.log

echo "[TEST] 请启动主节点"
wait_for_master || exit 1

echo "[TEST] 正在插入10w条连续数据"
stdbuf -oL ./test/insert_100k "$ip" "$port" 000001 100000
if [[ $? -eq 0 ]]; then 
    echo "[TEST] 插入成功"
else
    echo "[TEST] 插入失败"
    exit 1
fi

pkill -x kvstore
while pgrep -x kvstore >/dev/null; do
    sleep 1
done
echo "[TEST] 请启动主节点"
wait_for_master || exit 1

echo "[TEST] 正在获取10w条连续数据"
stdbuf -oL ./test/get_100k "$ip" "$port" 
if [[ $? -eq 0 ]]; then 
    pkill -x kvstore
    rm -f ./kvs_file ./kvs_file.log
    echo "[TEST] 测试通过, 测试数据已清理"
    sed -i '/^[[:space:]]*PERSISTENCE_MODE[[:space:]]*=/s/=.*/= RDB/' ./config/config.ini
else
    echo "[TEST] 测试失败"
    exit 1
fi


