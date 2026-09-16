#!/bin/bash

cd ../ || exit 1

rm -f ./kvs_file ./kvs_file.log

echo "[TEST] 请启动主节点"
while ! pid=$(pgrep kvstore); do
    sleep 1
done
echo "[TEST] 主节点已启动: pid = $pid"
ip=$(sed -n 's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
port=$(sed -n 's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
stdbuf -oL ./test/insert_100k "$ip" "$port" 000001 050000
insert_status=$?
echo "[TEST] 第一次主节点插入5w条连续数据(key:000001~050000 value:user000001~user050000)"
if [[ $insert_status -eq 0 ]]; then
    echo "[TEST] 插入成功"
else
    echo "[TEST] 插入失败"
    exit 1
fi

read -p "[TEST] 请启动从节点并回车"
echo "[TEST] 第二次向主节点插入5w条连续数据(key:050001~100000 value:user050001~user100000)"
stdbuf -oL ./test/insert_100k "$ip" "$port" 050001 050000
if [[ $? -eq 0 ]]; then 
    echo "[TEST] 插入成功"
else
    echo "[TEST] 插入失败"
    exit 1
fi

echo "[TEST] 连接从节点并获取数据"
stdbuf -oL ./test/get_100k 192.168.175.133 "$port" 
if [[ $? -eq 0 ]]; then 
    pkill -f pid=$(pgrep kvstore)
    rm -f ./kvs_file ./kvs_file.log
    echo "[TEST] 测试成功, 测试数据已清除"
else
    echo "[TEST] 测试失败"
    exit 1
fi
