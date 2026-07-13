#!/bin/bash
cd "$(dirname "$0")"
for f in sim_pub.pid consumer.pid; do
  [ -f "$f" ] && { kill "$(cat "$f")" 2>/dev/null && echo "停止 $f (PID=$(cat $f))"; rm -f "$f"; }
done
pkill -f "simulator.py|mqtt_publisher.py|mqtt_consumer.py" 2>/dev/null
echo "完成"