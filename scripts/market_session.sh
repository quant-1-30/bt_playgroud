#!/bin/bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CONTAINER_NAME="${XTP_CONTAINER:-xtp-verify}"
IMAGE="${XTP_IMAGE:-ubuntu:22.04}"
STOP_HM="${XTP_STOP:-15:30}"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

container_running() { container list 2>/dev/null | grep -qw "$CONTAINER_NAME"; }
container_exists()  { container list -a 2>/dev/null | grep -qw "$CONTAINER_NAME"; }
server_running()    { container exec "$CONTAINER_NAME" bash -c 'pgrep -f "[r]un_server.py" >/dev/null' 2>/dev/null; }

start_service() {
    # 1. 容器: 不存在则创建, 已停则启动
    if container_running; then
        log "容器 $CONTAINER_NAME 已在运行"
    elif container_exists; then
        log "启动容器 $CONTAINER_NAME"
        container start "$CONTAINER_NAME" >/dev/null
        sleep 3
    else
        log "创建容器 $CONTAINER_NAME (首次需先 setup_env + poetry install)"
        container run -d --platform linux/amd64 --name "$CONTAINER_NAME" \
            --mount type=bind,source="$PROJECT_DIR",target=/workspace \
            -p 5570:5570 -p 5571:5571 -w /workspace \
            "$IMAGE" sleep infinity >/dev/null
        sleep 3
    fi

    # 2. 服务: 已跑则跳过, 否则启动 run_server.py (交易账号开通前先跳过 trader)
    if server_running; then
        log "XTP 服务已在运行"
    else
        log "启动 XTP 服务 (行情; 交易账号开通后移除 XTP_TRADER_USER= 以启用 trader)"
        container exec "$CONTAINER_NAME" bash -c \
            'cd /workspace && XTP_TRADER_USER= nohup python3.10 scripts/run_server.py > /workspace/run_server.log 2>&1 &'
        sleep 5
        log "服务日志: $(tail -1 "$PROJECT_DIR/run_server.log" 2>/dev/null || echo '(无)')"
    fi
}

stop_service() {
    log "停止 XTP 服务"
    if container_running; then
        container exec "$CONTAINER_NAME" bash -c 'pkill -9 -f "[r]un_server.py"' 2>/dev/null || true
        container stop "$CONTAINER_NAME" >/dev/null 2>&1 || true
    fi
    log "已停止"
}

start_service

# sleep 到 15:30 (当天)
now=$(date +%s)
target=$(date -j -f "%H:%M:%S" "${STOP_HM}:00" +%s 2>/dev/null || echo $((now + 6 * 3600)))
if [ "$target" -le "$now" ]; then
    log "已过 $STOP_HM, 直接停止"
    stop_service
    exit 0
fi
log "运行中, $STOP_HM 自动停止 (还需 $((target - now)) 秒)"
sleep $((target - now))
stop_service
