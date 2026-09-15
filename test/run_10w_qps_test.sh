#!/bin/bash

cd ../ || exit 1

ip=$(sed -n 's/^[[:space:]]*server_ip[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
port=$(sed -n 's/^[[:space:]]*master_port[[:space:]]*=[[:space:]]*//p' ./config/config.ini)
engines=(ARRAY RBTREE HASH SKIPTABLE)
result_file=./test/10w_qps_result.log

rm -f "$result_file"

for engine in "${engines[@]}"; do
    rm -f ./kvs_file ./kvs_file.log
    sed -i "/^[[:space:]]*ENGINE[[:space:]]*=/s/=.*/ = $engine/" ./config/config.ini

    echo "========== $engine ==========" | tee -a "$result_file"
    echo "[TEST] 请启动主节点"
    while ! pid=$(pgrep kvstore); do
        sleep 1
    done
    echo "[TEST] 主节点已启动: pid = $pid"

    echo "[TEST] 正在插入10w条连续数据"
    stdbuf -oL ./test/insert_100k "$ip" "$port" 000001 100000 2>&1 | tee -a "$result_file"
    if [[ ${PIPESTATUS[0]} -eq 0 ]]; then
        echo "[TEST] 插入成功"
    else
        echo "[TEST] 插入失败"
        exit 1
    fi

    echo "[TEST] 正在获取10w条连续数据"
    stdbuf -oL ./test/get_100k "$ip" "$port" 2>&1 | tee -a "$result_file"
    if [[ ${PIPESTATUS[0]} -eq 0 ]]; then
        pkill kvstore
        while pgrep kvstore >/dev/null; do
            sleep 1
        done
        rm -f ./kvs_file ./kvs_file.log
        echo "[TEST] $engine 测试通过, 测试数据已清理"
    else
        echo "[TEST] $engine 测试失败"
        exit 1
    fi
done
sed -i "/^[[:space:]]*ENGINE[[:space:]]*=/s/=.*/= SKIPTABLE/" ./config/config.ini

echo "[TEST] 四种引擎测试完成, QPS结果保存在 $result_file"
