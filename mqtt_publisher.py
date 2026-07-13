# -*- coding: utf-8 -*-
"""
=============================================================================
脚本名称 ： mqtt_publisher.py
脚本作用 ： 只做一件事 —— 从标准输入（stdin）一行行读 JSON 数据，
            原样发布到 MQTT Broker（你 docker-compose 里拉起来的 EMQX）。

数 据 流 ： simulator.py ─(管道 stdout→stdin)─→ 本脚本 ─(MQTT协议)─→ EMQX

依赖库   ： paho-mqtt（已提前装好：pip install paho-mqtt）
            其它全部是 Python 标准库。

主题格式 ： sis/raw/{设备编号}/{测点ID}
            例：sis/raw/BLR-01-AA001/BLR-01-AA001.VIB
=============================================================================

【命令行参数】
  --mqtt-host  <地址>     MQTT Broker IP 或域名，默认 localhost。
  --mqtt-port  <端口>     MQTT Broker 端口，默认 1883。
  --mqtt-topic <前缀>     MQTT 主题前缀，默认 sis/raw。
  --qos        <0|1|2>    发布 QoS 级别，默认 1（至少送达一次）。

【最常用的运行例子】
  # 例子1：最标准用法，管道接 simulator
      python simulator.py | python mqtt_publisher.py

  # 例子2：EMQX 跑在另一台机器（比如 192.168.1.100）上
      python simulator.py | python mqtt_publisher.py --mqtt-host 192.168.1.100

  # 例子3：想换个主题前缀（后面 mqtt_consumer 要对应相同前缀）
      python simulator.py | python mqtt_publisher.py --mqtt-topic plant/line1

【常见问题排查】
  1. 提示 [publisher] 连接失败：先确认 EMQX 容器跑起来了（docker ps 看 STATUS），
     然后浏览器访问 http://localhost:18083 （admin / Iot@2026）能打开 Dashboard
     才说明 Broker 正常。
  2. 不报错但后面收不到数据：请确认 --mqtt-topic 前缀和 consumer 订阅的前缀一致。
  3. 想看到发了几条：每累计 500 条会在后台打印一次 [publisher] 已发布 xxx 条。

【要改主题结构时去哪里改】
  搜 topic = f"{args.mqtt_topic}/...   这一行，就是拼主题的地方。
=============================================================================
"""

import sys
import json
import argparse

import paho.mqtt.client as mqtt


def main():
    parser = argparse.ArgumentParser(description="MQTT 采集脚本：从 stdin 读数据并发布到 Broker")
    parser.add_argument("--mqtt-host", default="localhost",
                        help="MQTT Broker 地址（默认 localhost）")
    parser.add_argument("--mqtt-port", type=int, default=1883,
                        help="MQTT Broker 端口（默认 1883）")
    parser.add_argument("--mqtt-topic", default="sis/raw",
                        help="MQTT 主题前缀（默认 sis/raw）")
    parser.add_argument("--qos", type=int, default=1, choices=[0, 1, 2],
                        help="MQTT 发布 QoS（默认 1）")
    args = parser.parse_args()

    client = mqtt.Client(client_id="powerplant-publisher", protocol=mqtt.MQTTv311)
    try:
        client.connect(args.mqtt_host, args.mqtt_port, keepalive=60)
        client.loop_start()
        sys.stderr.write(f"[publisher] 已连接 MQTT {args.mqtt_host}:{args.mqtt_port}\n")
        sys.stderr.flush()
    except Exception as e:
        sys.stderr.write(f"[publisher] 连接失败：{e}\n")
        sys.exit(1)

    count = 0
    try:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            topic = f"{args.mqtt_topic}/{r['device_code']}/{r['point_id']}"
            client.publish(topic, line, qos=args.qos)
            count += 1
            if count % 500 == 0:
                sys.stderr.write(f"[publisher] 已发布 {count} 条\n")
                sys.stderr.flush()
    except KeyboardInterrupt:
        pass

    client.loop_stop()
    client.disconnect()
    sys.stderr.write(f"\n[publisher] 已停止，共发布 {count} 条\n")


if __name__ == "__main__":
    main()
