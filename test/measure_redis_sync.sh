#!/usr/bin/env bash
set -u

if [ "$#" -lt 2 ] || [ "$#" -gt 4 ]; then
    echo "Usage: $0 <master-ip> <master-port> [replica-port] [interface]" >&2
    exit 2
fi

MASTER_IP=$1
MASTER_PORT=$2
REPLICA_PORT=${3:-6379}
CAPTURE_IFACE=${4:-}
POLL_INTERVAL=${POLL_INTERVAL:-0.1}
TIMEOUT_SECONDS=${TIMEOUT_SECONDS:-3600}
CONNECT_TIMEOUT_SECONDS=${CONNECT_TIMEOUT_SECONDS:-15}
RUN_ID=$(date +%Y%m%d_%H%M%S)
LOG="redis_sync_${RUN_ID}.log"
PCAP="/tmp/redis_sync_${RUN_ID}.pcap"
CAPTURE_PID=

if ! command -v redis-cli >/dev/null 2>&1; then
    echo "redis-cli not found" >&2
    exit 1
fi
for tool in ip tcpdump; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "$tool not found" >&2
        exit 1
    fi
done
if ! redis-cli -p "$REPLICA_PORT" PING >/dev/null; then
    echo "Cannot connect to local Redis at 127.0.0.1:$REPLICA_PORT" >&2
    echo "Start redis-server first, then run this script again." >&2
    exit 1
fi

master_ping=$(redis-cli -h "$MASTER_IP" -p "$MASTER_PORT" --raw PING 2>&1)
if [ "$master_ping" != "PONG" ]; then
    echo "Cannot use Redis master at $MASTER_IP:$MASTER_PORT: $master_ping" >&2
    echo "Check master bind/protected-mode, firewall, port, and authentication." >&2
    exit 1
fi

if [ -z "$CAPTURE_IFACE" ]; then
    CAPTURE_IFACE=$(ip route get "$MASTER_IP" 2>/dev/null |
        awk '{ for (i=1; i<=NF; i++) if ($i == "dev") { print $(i+1); exit } }')
fi
if [ -z "$CAPTURE_IFACE" ]; then
    echo "Cannot determine capture interface; pass it as the fourth argument." >&2
    exit 1
fi

stop_capture() {
    if [ -n "$CAPTURE_PID" ] && sudo kill -0 "$CAPTURE_PID" 2>/dev/null; then
        sudo kill -INT "$CAPTURE_PID" 2>/dev/null || true
        wait "$CAPTURE_PID" 2>/dev/null || true
    fi
    CAPTURE_PID=
}
trap stop_capture EXIT
trap 'stop_capture; exit 130' INT TERM

get_field() {
    redis-cli -p "$REPLICA_PORT" --raw INFO replication 2>/dev/null |
        awk -F: -v wanted="$1" '$1 == wanted { gsub(/\r/, "", $2); print $2; exit }'
}

printf 'sync_start=%s\n' "$(date -Ins)" | tee "$LOG"
redis-cli -p "$REPLICA_PORT" REPLICAOF NO ONE | tee -a "$LOG" || exit 1
sleep 1

echo "capture_interface=$CAPTURE_IFACE pcap=$PCAP" | tee -a "$LOG"
sudo -v || exit 1
sudo tcpdump -U -i "$CAPTURE_IFACE" -s 0 -w "$PCAP" \
    "src host $MASTER_IP and src port $MASTER_PORT" >/dev/null 2>&1 &
CAPTURE_PID=$!
sleep 0.2
if ! sudo kill -0 "$CAPTURE_PID" 2>/dev/null; then
    echo "Failed to start tcpdump on $CAPTURE_IFACE" >&2
    exit 1
fi
redis-cli -p "$REPLICA_PORT" REPLICAOF "$MASTER_IP" "$MASTER_PORT" | tee -a "$LOG" || exit 1

start_ns=$(date +%s%N)
# REPLICAOF NO ONE followed by REPLICAOF forces a fresh sync attempt. For a
# very small RDB it may finish before the first INFO poll, so do not require
# observing master_sync_in_progress=1.
seen_sync=1
total=0
max_read=0
deadline=$(( $(date +%s) + TIMEOUT_SECONDS ))
connect_deadline=$(( $(date +%s) + CONNECT_TIMEOUT_SECONDS ))

while :; do
    progress=$(get_field master_sync_in_progress)
    link=$(get_field master_link_status)
    total_now=$(get_field master_sync_total_bytes)
    read_bytes=$(get_field master_sync_read_bytes)
    if [[ "$total_now" =~ ^[0-9]+$ ]] && [ "$total_now" -gt 0 ]; then
        total=$total_now
    fi
    if [[ "$read_bytes" =~ ^[0-9]+$ ]] && [ "$read_bytes" -gt "$max_read" ]; then
        max_read=$read_bytes
    fi
    printf '%s progress=%s link=%s read=%s total=%s\n' \
        "$(date -Ins)" "${progress:-unknown}" "${link:-unknown}" \
        "${read_bytes:-0}" "${total:-0}" | tee -a "$LOG"

    [ "$progress" = "1" ] && seen_sync=1
    if [ "$seen_sync" = "1" ] && [ "$progress" = "0" ] && [ "$link" = "up" ]; then
        break
    fi
    if [ "$link" != "up" ] && [ "$(date +%s)" -ge "$connect_deadline" ]; then
        echo "Replica did not connect to $MASTER_IP:$MASTER_PORT within ${CONNECT_TIMEOUT_SECONDS}s." | tee -a "$LOG" >&2
        echo "Inspect the replica Redis log and run: redis-cli -p $REPLICA_PORT INFO replication" | tee -a "$LOG" >&2
        exit 1
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
        echo "Timed out after ${TIMEOUT_SECONDS}s; see $LOG" >&2
        exit 1
    fi
    sleep "$POLL_INTERVAL"
done

end_ns=$(date +%s%N)
stop_capture
elapsed_ms=$(( (end_ns - start_ns) / 1000000 ))
if [ "$total" -le 0 ]; then
    total=$max_read
fi
end_to_end_speed=$(awk -v bytes="$total" -v ms="$elapsed_ms" \
    'BEGIN { if (ms > 0) printf "%.2f", bytes / 1048576 / (ms / 1000); else print "0" }')
printf 'sync_end=%s\n' "$(date -Ins)" | tee -a "$LOG"
printf 'end_to_end_ms=%s rdb_bytes=%s end_to_end_speed=%s MiB/s\n' \
    "$elapsed_ms" "$total" "$end_to_end_speed" | tee -a "$LOG"

capture_packets=$(sudo tcpdump -tt -nn -q -r "$PCAP" 2>/dev/null | wc -l)
transfer_result=$(sudo tcpdump -tt -nn -q -r "$PCAP" 2>/dev/null |
    awk -v gap=0.5 '
        function save_cluster() {
            if (cluster_bytes > best_bytes) {
                best_bytes=cluster_bytes; best_first=cluster_first; best_last=last
            }
        }
        {
            len=0
            if ($(NF-1) == "length" || $(NF-1) == "tcp") len=$NF
        }
        len ~ /^[0-9]+$/ && len > 0 {
            ts=$1
            if (cluster_first == "" || ts-last > gap) {
                if (cluster_first != "") save_cluster()
                cluster_first=ts; cluster_bytes=0
            }
            cluster_bytes+=len; last=ts
        }
        END {
            if (cluster_first != "") save_cluster()
            seconds=best_last-best_first
            if (best_bytes > 0 && seconds > 0)
                printf "transfer_bytes=%d transfer_ms=%.3f transfer_speed=%.2f MiB/s", \
                    best_bytes, seconds*1000, best_bytes/1048576/seconds
        }')

printf 'capture_packets=%s\n' "$capture_packets" | tee -a "$LOG"
if [ -n "$transfer_result" ]; then
    printf '%s\n' "$transfer_result" | tee -a "$LOG"
else
    echo "transfer_speed=unavailable (capture had fewer than two payload timestamps)" | tee -a "$LOG"
fi
printf 'log=%s\n' "$LOG"
printf 'pcap=%s\n' "$PCAP"
