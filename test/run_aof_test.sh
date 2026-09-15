#!/bin/bash

cd ../ || exit 1

rm ./kvs_file
rm ./kvs_file.log

echo "[TEST] 请启动主节点"
while ! pid=$(pgrep kvstore); do
    sleep 1
done
echo "[TEST] 主节点已启动: pid = $pid"

ip=$(sed -n 's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
port=$(sed -n 's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
sed -i '/^[[:space:]]*PERSISTENCE_MODE[[:space:]]*=/s/=.*/ = AOF/ ' ./config/config.ini

echo "[TEST] 正在插入10w条连续数据"
stdbuf -oL ./test/insert_100k "$ip" "$port" 000001 100000
if [[ $? -eq 0 ]]; then 
    echo "[TEST] 插入成功"
else
    echo "[TEST] 插入失败"
    exit 1
fi

pkill kvstore
echo "[TEST] 请启动主节点"
while ! pid=$(pgrep kvstore); do
    sleep 1
done
echo "[TEST] 主节点已启动: pid = $pid"

echo "[TEST] 正在获取10w条连续数据"
stdbuf -oL ./test/get_100k "$ip" "$port" 
if [[ $? -eq 0 ]]; then 
    pkill kvstore
    rm ./kvs_file
    rm ./kvs_file.log
    echo "[TEST] 测试通过, 测试数据已清理"
    sed -i '/^[[:space:]]*PERSISTENCE_MODE[[:space:]]*=/s/=.*/ = RDB/ ' ./config/config.ini
else
    echo "[TEST] 测试失败"
    exit 1
fi



