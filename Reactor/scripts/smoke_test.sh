#!/usr/bin/env bash
# =============================================================================
#  smoke_test.sh — Linux 一键构建 + 功能/压力测试
#
#  用法：
#    bash scripts/smoke_test.sh
#    PORT=19527 SUB=4 bash scripts/smoke_test.sh
# =============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PORT="${PORT:-19627}"
SUB="${SUB:-4}"
WORKERS="${WORKERS:-0}"
LOG_DIR="$ROOT_DIR/build/logs"
mkdir -p "$LOG_DIR"

echo "==> 1/3 编译（g++ -std=c++17 -O2 -pthread）"
SRC_FILES=$(find src -name '*.cpp' | sort)
g++ -std=c++17 -O2 -g -Wall -Wextra -Iinclude \
    $SRC_FILES examples/echo_server.cpp -o build/echo_server -pthread
g++ -std=c++17 -O2 -g -Wall -Wextra -Iinclude \
    $SRC_FILES examples/echo_client.cpp -o build/echo_client -pthread

echo "==> 2/3 启动服务器（端口 $PORT, 从 Reactor $SUB, 业务线程 $WORKERS）"
./build/echo_server --port "$PORT" --sub "$SUB" --workers "$WORKERS" \
    --run-seconds 60 > "$LOG_DIR/server.log" 2>&1 &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null || true' EXIT

# 等待端口就绪
for _ in $(seq 1 50); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then
        exec 3<&- 3>&-
        break
    fi
    sleep 0.1
done

echo "==> 3/3 运行测试"
echo "--- 单连接回显 ---"
./build/echo_client --port "$PORT" --conns 1 --messages 20

echo "--- 32 连接 x 200 消息（pipeline=8）---"
./build/echo_client --port "$PORT" --conns 32 --messages 200 --pipeline 8

echo "--- 200 连接并发 ---"
./build/echo_client --port "$PORT" --conns 200 --messages 50 --pipeline 4 --timeout 30000

echo "--- 大报文 200KB（触发输出缓冲与 EPOLLOUT 续发）---"
./build/echo_client --port "$PORT" --conns 4 --messages 10 --payload 200000 --timeout 20000

if command -v python3 >/dev/null 2>&1; then
    echo "--- 异常场景（短连接 / RST / 半包）---"
    python3 tools/stress_test.py --port "$PORT" --mode all --conns 50 --messages 100
fi

echo "==> 等待服务器优雅退出"
wait "$SERVER_PID" || true
trap - EXIT

echo
echo "===== 服务器日志（末尾 20 行）====="
tail -n 20 "$LOG_DIR/server.log"

if grep -q "事件分离器 : epoll" "$LOG_DIR/server.log"; then
    echo "确认：Linux 下使用 epoll 后端 ✔"
else
    echo "警告：未检测到 epoll 后端"
fi

echo "全部测试完成 ✔"
