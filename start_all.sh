#!/bin/bash
# ==========================================================
# 三个脚本的一键启动器（自动识别 venv 或 系统 python）
#   - 如果当前目录有 .venv -> 用 .venv/bin/python（方案A）
#   - 否则 -> 用系统 python3（方案B，--break-system-packages 装的）
# ==========================================================
set -u
cd "$(dirname "$0")"

# -------- 选择 python --------
if [ -x "./.venv/bin/python" ]; then
  PY="./.venv/bin/python"
  echo "[start] 检测到 venv，使用 $PY"
else
  PY="$(which python3 || which python)"
  echo "[start] 未检测到 venv，使用系统 $PY"
fi

# -------- 启动前检查：三个 python 库有没有装 --------
"$PY" -c "import paho.mqtt.client, influxdb_client, pymysql" 2>/dev/null
if [ $? -ne 0 ]; then
  echo "❌ 缺少依赖库，请先安装："
  if [ -x "./.venv/bin/python" ]; then
    echo "    source .venv/bin/activate && pip install paho-mqtt influxdb-client PyMySQL"
  else
    echo "    pip3 install --break-system-packages paho-mqtt influxdb-client PyMySQL"
    echo "    或者用 venv：python3 -m venv .venv && source .venv/bin/activate && pip install paho-mqtt influxdb-client PyMySQL"
  fi
  exit 1
fi

# -------- 防止重复启动 --------
if [ -f sim_pub.pid ] && kill -0 "$(cat sim_pub.pid)" 2>/dev/null; then
  echo "❌ sim_pub.pid ($(cat sim_pub.pid)) 还活着，先 ./stop_all.sh 再启动"
  exit 1
fi
if [ -f consumer.pid ] && kill -0 "$(cat consumer.pid)" 2>/dev/null; then
  echo "❌ consumer.pid ($(cat consumer.pid)) 还活着，先 ./stop_all.sh 再启动"
  exit 1
fi
rm -f sim_pub.pid consumer.pid

# -------- 启动 simulator + publisher 管道 --------
nohup bash -c "PYTHONUNBUFFERED=1 $PY -u simulator.py --quiet --log simulator.log | PYTHONUNBUFFERED=1 $PY -u mqtt_publisher.py > publisher.log 2>&1" \
  > /dev/null 2>&1 < /dev/null &
echo $! > sim_pub.pid

# -------- 启动 consumer --------
nohup env PYTHONUNBUFFERED=1 "$PY" -u mqtt_consumer.py > consumer.log 2>&1 < /dev/null &
echo $! > consumer.pid

# -------- 等几秒看有没有崩 --------
sleep 6

SIM_PUB_PID=$(cat sim_pub.pid)
CON_PID=$(cat consumer.pid)
echo "======================================================"
if kill -0 "$SIM_PUB_PID" 2>/dev/null; then echo "✅ simulator+publisher PID=$SIM_PUB_PID"
else echo "❌ simulator+publisher 启动失败，日志尾部："; tail -5 publisher.log; fi
if kill -0 "$CON_PID" 2>/dev/null;   then echo "✅ consumer          PID=$CON_PID"
else echo "❌ consumer 启动失败，日志尾部：";       tail -5 consumer.log;  fi
echo "======================================================"
echo "实时看日志：tail -f simulator.log / publisher.log / consumer.log"