# -*- coding: utf-8 -*-
"""
=============================================================================
脚本名称 ： mqtt_consumer.py
脚本作用 ： 订阅 MQTT 主题，把收到的数据分两路写入：
            ① 时序数值（温度/振动/电流等）  →  InfluxDB 2.x（适合时序查询 + Grafana）
            ② 设备 / 测点静态元数据         →  MySQL 8（适合做设备台账查询）

数 据 流 ： EMQX ─(MQTT 订阅 sis/raw/#)─→ 本脚本 ─→ InfluxDB + MySQL

依赖库   ： paho-mqtt        (pip install paho-mqtt)
            influxdb-client  (pip install influxdb-client)
            PyMySQL          (pip install PyMySQL)
            （这三个之前已经一起装好了）

自动建表 ： 启动时会自动在 MySQL 里建 devices、points 两张表，不用手工执行 SQL。
幂等写入 ： 相同 device_code / point_id 只会写一次，反复启动不重复。
自动重连 ： 启动时如果任一组件没起来（docker 容器还没 ready），每隔 5 秒重试，
            不会直接崩溃退出。
=============================================================================

【命令行参数】
  --mqtt-host    <地址>        MQTT Broker 地址，默认 localhost
  --mqtt-port    <端口>        MQTT Broker 端口，默认 1883
  --mqtt-topic   <前缀>        订阅主题前缀，默认 sis/raw（实际订阅 前缀/#）

  --influx-host  <地址>        InfluxDB 地址，默认 localhost
  --influx-port  <端口>        InfluxDB 端口，默认 8086
  --influx-token <字符串>      InfluxDB 管理员 Token，默认 my-token
  --influx-org   <组织名>      InfluxDB Org，默认 iot-org
  --influx-bucket<bucket名>    InfluxDB Bucket，默认 iot-bucket

  --mysql-host   <地址>        MySQL 地址，默认 localhost
  --mysql-port   <端口>        MySQL 端口，默认 3306
  --mysql-user   <账号>        MySQL 用户名，默认 root
  --mysql-pwd    <密码>        MySQL 密码，默认 Iot@2026
  --mysql-db     <库名>        MySQL 数据库名，默认 iot_db

【最常用的运行例子】
  # 例子1：一切按 docker-compose 默认值，直接跑
      python mqtt_consumer.py

  # 例子2：所有服务跑在另一台服务器
      python mqtt_consumer.py --mqtt-host 10.0.0.5 --influx-host 10.0.0.5 --mysql-host 10.0.0.5

【常见问题排查】
  1. 一直提示「初始化失败，5秒后重试」：说明三个容器里至少有一个还没启动成功，
     先 docker ps 看 STATUS 是否 healthy，再用对应 Dashboard 验证能登录：
       · EMQX     → http://localhost:18083   (admin / Iot@2026)
       · InfluxDB → http://localhost:8086    (admin / Iot@2026, token=my-token)
       · MySQL    → 用客户端连 localhost:3306，看 iot_db 库存在吗。
  2. 能启动但 InfluxDB 里查不到数据：检查 bucket、org、token 三个参数是否一致，
     然后把 Grafana 数据源配置的 org/bucket 也对一下。
  3. 进度：每累计 500 条会在后台打印一次「InfluxDB: xxx 条, MySQL 元数据: xxx 条」。

【要改存储格式时去哪里改】
  加 MySQL 字段          → 搜  CREATE_DEVICES_TABLE  或  CREATE_POINTS_TABLE
  改 InfluxDB 表名       → 搜  Point("measurements")
  改 InfluxDB tag/field  → 搜  .tag("point_id", ...)  或  .field("value", ...)
=============================================================================
"""

import sys
import json
import time
import math
import argparse
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import influxdb_client
from influxdb_client import Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
import pymysql


# ----------------------------------------------------------------------
# ① 静态阈值（按 suffix 硬编码正常范围，优先级最高）
# ----------------------------------------------------------------------
THRESHOLDS = {
    # 振动 —— 单位 mm/s
    "VIB":            (0.0,  7.0),
    "VIB_X":          (0.0,  7.0),
    "VIB_Y":          (0.0,  7.0),
    # 温度 —— 单位 ℃
    "TEMP":           (0.0, 80.0),
    "BRG_TEMP":       (0.0, 75.0),
    "WIND_TEMP":      (0.0, 90.0),
    "FLUE_TEMP":      (0.0, 250.0),
    "FEED_TEMP":      (0.0, 600.0),
    "EXH_TEMP":       (0.0, 600.0),
    "OIL_TEMP":       (0.0, 65.0),
    "WIND_IN_TEMP":   (0.0, 50.0),
    "WIND_OUT_TEMP":  (0.0, 80.0),
    "CW_TEMP":        (0.0, 45.0),
    # 电流 —— 单位 A
    "CUR":            (0.0, 250.0),
    "CUR_A":          (0.0, 250.0),
    "CUR_B":          (0.0, 250.0),
    "CUR_C":          (0.0, 250.0),
    "FIELD_CUR":      (0.0, 800.0),
    # 电压 —— 单位 kV
    "VOL":            (0.0, 25.0),
    "HV_VOL":         (0.0, 25.0),
    "ST_VOL":         (0.0, 1.0),
    # 功率/负荷 —— 单位 MW
    "MW_LOAD":        (0.0, 660.0),
    "MW":             (0.0, 660.0),
    # 流量 —— 单位 t/h
    "FLOW":           (0.0, 800.0),
    "FEED_FLOW":      (0.0, 1200.0),
    "COAL_FLOW":      (0.0, 80.0),
    "AIR_FLOW":       (0.0, 2000.0),
    "CIRC_WATER":     (0.0, 80000.0),
    # 压力 —— 单位 MPa
    "PRES":           (0.0, 25.0),
    "DRUM_PRES":      (0.0, 25.0),
    "OIL_PRES":       (0.1,  0.5),
    "DIFF_PRES":      (0.0,  5.0),
    # 液位/物位 —— 单位 %
    "LEVEL":          (10.0, 95.0),
    "DRUM_LEVEL":     (10.0, 95.0),
    "OIL_LEVEL":      (20.0, 85.0),
    "BUNKER_LEVEL":   (5.0, 95.0),
    # 其他
    "SPEED":          (0.0, 3200.0),      # 转速 rpm
    "VACUUM":         (90.0, 100.0),     # 真空 kPa
    "HUMIDITY":       (0.0, 100.0),      # 湿度 %
    "PH":             (6.0, 9.5),        # pH 值
    "CONDUCT":        (0.0, 2.0),        # 电导率 μS/cm
    "POS":            (0.0, 100.0),      # 阀门开度 %
}

# ----------------------------------------------------------------------
# ② 动态 Baseline（均值 ± 百分比，所有 point 都会学，20 条 warmup）
# ----------------------------------------------------------------------
BASELINE_WARMUP   = 20    # 每个 point_id 前 N 条数据学习 baseline
BASELINE_TOLERANCE = 0.35  # 超出 mean ± 35% 算异常

# ----------------------------------------------------------------------
# ③ 3-Sigma（统计过程控制，所有 point 都会学，30 条 warmup）
# ----------------------------------------------------------------------
SIGMA_WARMUP       = 30    # 每个 point_id 前 N 条数据学 mean/std
SIGMA_K            = 3.0   # 几倍 σ 判异常（3σ ≈ 99.73% 区间外）
SIGMA_SEVERE_K     = 5.0   # ≥5σ → CRITICAL，否则 WARNING
SIGMA_MIN_STD_RATIO = 0.01 # std 地板值：≥ abs(mean)*1%，防止恒定值 std≈0 误报

# ----------------------------------------------------------------------
# 通用防抖：同一个 (detector, point_id, direction) 在 N 秒内只写一次告警
# ----------------------------------------------------------------------
ALERT_SUPPRESS_SEC = 60

# ----------------------------------------------------------------------
# MySQL 表结构（启动时自动创建）
# ----------------------------------------------------------------------

CREATE_DEVICES_TABLE = """
CREATE TABLE IF NOT EXISTS devices (
    device_code  VARCHAR(64)  NOT NULL PRIMARY KEY COMMENT '设备编号',
    device_name  VARCHAR(128) NOT NULL COMMENT '设备名称',
    system_code  VARCHAR(16)  NOT NULL COMMENT '所属系统（BLR/TRB/ELE/FGD 等）',
    created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
        ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='设备元数据表';
"""

CREATE_POINTS_TABLE = """
CREATE TABLE IF NOT EXISTS points (
    point_id     VARCHAR(128) NOT NULL PRIMARY KEY COMMENT '测点唯一ID',
    device_code  VARCHAR(64)  NOT NULL COMMENT '所属设备编号',
    suffix       VARCHAR(32)  NOT NULL COMMENT '测点后缀（VIB/BRG_TEMP 等）',
    unit         VARCHAR(16)  NOT NULL COMMENT '单位',
    created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    KEY idx_device_code (device_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='测点元数据表';
"""


class Consumer:
    def __init__(self, args):
        self.args = args
        self.seen_devices = set()
        self.seen_points = set()
        self.count_influx = 0
        self.count_mysql = 0

        # 三种告警方法各自独立计数
        self.count_static   = 0
        self.count_baseline = 0
        self.count_3sigma   = 0

        # 通用防抖字典：key = (detector, point_id, direction) → 上次写的时间戳
        self.last_alert_ts = {}

        # ② BASELINE（所有 point 都学 20 条）
        self.baseline_buffer = {}   # point_id -> [v1, v2, ...]
        self.baseline_range  = {}   # point_id -> (low, high)  学习完后存这里，None表示放弃

        # ③ 3-SIGMA（所有 point 都学 30 条）
        self.sigma_buffer = {}      # point_id -> [v1, v2, ...]
        self.sigma_params = {}      # point_id -> (mean, std_used, low, high)

        # ---- 连接 MySQL ----
        self.mysql_conn = pymysql.connect(
            host=args.mysql_host,
            port=args.mysql_port,
            user=args.mysql_user,
            password=args.mysql_pwd,
            database=args.mysql_db,
            charset="utf8mb4",
            autocommit=True,
        )
        with self.mysql_conn.cursor() as cur:
            cur.execute(CREATE_DEVICES_TABLE)
            cur.execute(CREATE_POINTS_TABLE)
        sys.stderr.write(f"[consumer] MySQL 已连接 {args.mysql_host}:{args.mysql_port}/{args.mysql_db}\n")

        # ---- 连接 InfluxDB ----
        self.influx_client = influxdb_client.InfluxDBClient(
            url=f"http://{args.influx_host}:{args.influx_port}",
            token=args.influx_token,
            org=args.influx_org,
        )
        health = self.influx_client.health()
        if health.status != "pass":
            raise RuntimeError(f"InfluxDB health 检查失败: {health.status}")
        self.write_api = self.influx_client.write_api(write_options=SYNCHRONOUS)
        sys.stderr.write(f"[consumer] InfluxDB 已连接 http://{args.influx_host}:{args.influx_port} "
                         f"org={args.influx_org} bucket={args.influx_bucket}\n")

        # ---- 连接 MQTT ----
        self.mqtt_client = mqtt.Client(client_id="powerplant-consumer", protocol=mqtt.MQTTv311)
        self.mqtt_client.on_connect = self._on_connect
        self.mqtt_client.on_message = self._on_message
        self.mqtt_client.connect(args.mqtt_host, args.mqtt_port, keepalive=60)

    # ---- MQTT 回调 ----
    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            topic = f"{self.args.mqtt_topic}/#"
            client.subscribe(topic, qos=1)
            sys.stderr.write(f"[consumer] 已订阅 {topic}\n")
            sys.stderr.flush()
        else:
            sys.stderr.write(f"[consumer] MQTT 连接失败 rc={rc}\n")

    def _on_message(self, client, userdata, msg):
        try:
            r = json.loads(msg.payload.decode("utf-8"))
        except Exception:
            return
        self._write_mysql(r)
        self._write_influx(r)

    # ---- MySQL 写入（设备 + 测点元数据） ----
    def _write_mysql(self, r):
        device_code = r["device_code"]
        point_id = r["point_id"]

        if device_code not in self.seen_devices:
            system_code = device_code.split("-")[0]
            with self.mysql_conn.cursor() as cur:
                cur.execute(
                    "INSERT IGNORE INTO devices (device_code, device_name, system_code) "
                    "VALUES (%s, %s, %s)",
                    (device_code, r["device_name"], system_code),
                )
            self.seen_devices.add(device_code)
            self.count_mysql += 1

        if point_id not in self.seen_points:
            with self.mysql_conn.cursor() as cur:
                cur.execute(
                    "INSERT IGNORE INTO points (point_id, device_code, suffix, unit) "
                    "VALUES (%s, %s, %s, %s)",
                    (point_id, device_code, r["suffix"], r["unit"]),
                )
            self.seen_points.add(point_id)
            self.count_mysql += 1

    # ---- 告警辅助：防抖判断 ----
    def _suppressed(self, detector, point_id, direction):
        """同一个 (detector, point_id, direction) 60 秒内只允许一次告警。"""
        now_ts = time.time()
        key = (detector, point_id, direction)
        last = self.last_alert_ts.get(key, 0)
        if now_ts - last < ALERT_SUPPRESS_SEC:
            return True
        self.last_alert_ts[key] = now_ts
        return False

    # ---- 告警辅助：真正写一条 alerts measurement（带 detector tag）----
    def _write_alert(self, r, ts, detector, direction, severity,
                     low, high, extra_fields=None):
        point_id = r["point_id"]
        value = float(r["value"])
        suffix = r["suffix"]

        p = Point("alerts")
        # —— tag（可过滤索引）——
        p.tag("point_id", point_id)
        p.tag("device_code", r["device_code"])
        p.tag("device_name", r["device_name"])
        p.tag("suffix", suffix)
        p.tag("unit", r["unit"])
        p.tag("direction", direction)        # HIGH / LOW
        p.tag("severity", severity)          # WARNING / CRITICAL
        p.tag("detector", detector)          # STATIC / BASELINE / 3SIGMA ← 新增，Flux 按这个 filter
        # —— field（数值）——
        p.field("value", value)
        p.field("low_limit",  float(low))
        p.field("high_limit", float(high))
        # 不同 detector 可以带额外的统计字段
        if extra_fields:
            for k, v in extra_fields.items():
                p.field(k, float(v) if isinstance(v, (int, float)) else v)
        p.time(ts, WritePrecision.NS)

        self.write_api.write(bucket=self.args.influx_bucket,
                             org=self.args.influx_org, record=p)

    # ================================================================
    # ① 静态阈值（STATIC）：suffix 在 THRESHOLDS 里就按硬编码区间判断
    # ================================================================
    def _check_static(self, r, ts):
        suffix = r["suffix"]
        if suffix not in THRESHOLDS:
            return False
        point_id = r["point_id"]
        try:
            value = float(r["value"])
        except Exception:
            return False

        low, high = THRESHOLDS[suffix]

        # 方向判断
        direction = None
        if   value > high: direction = "HIGH"
        elif value < low:  direction = "LOW"
        if direction is None:
            return False

        # 防抖
        if self._suppressed("STATIC", point_id, direction):
            return False

        # 偏离百分比（high/low 为 0 时分别兜底，避免除零）
        deviation = 0.0
        if direction == "HIGH":
            deviation = (value - high) / high * 100.0 if high != 0 else (value - high) * 100.0
        else:  # LOW
            if low != 0:
                deviation = (value - low) / low * 100.0
            else:
                ref = abs(high) if high != 0 else 1.0
                deviation = (value - low) / ref * 100.0

        severity = "WARNING" if abs(deviation) < 30.0 else "CRITICAL"

        self._write_alert(r, ts,
                          detector="STATIC",
                          direction=direction,
                          severity=severity,
                          low=low, high=high,
                          extra_fields={"deviation_pct": round(deviation, 2)})
        self.count_static += 1
        return True

    # ================================================================
    # ② 动态 Baseline（BASELINE）：每个 point 学 20 条，mean ± 35%
    #   注意：每个 point 都会学，和 suffix 在不在 THRESHOLDS 无关（三种并行）
    # ================================================================
    def _check_baseline(self, r, ts):
        point_id = r["point_id"]
        try:
            value = float(r["value"])
        except Exception:
            return False

        if point_id not in self.baseline_range:
            buf = self.baseline_buffer.setdefault(point_id, [])
            buf.append(value)
            if len(buf) >= BASELINE_WARMUP:
                mean_v = sum(buf) / len(buf)
                if mean_v == 0:
                    self.baseline_range[point_id] = None  # 全 0 不判断
                else:
                    margin = abs(mean_v) * BASELINE_TOLERANCE
                    self.baseline_range[point_id] = (mean_v - margin, mean_v + margin)
                self.baseline_buffer.pop(point_id, None)
            return False
        if self.baseline_range[point_id] is None:
            return False

        low, high = self.baseline_range[point_id]
        direction = None
        if   value > high: direction = "HIGH"
        elif value < low:  direction = "LOW"
        if direction is None:
            return False

        if self._suppressed("BASELINE", point_id, direction):
            return False

        deviation = 0.0
        if direction == "HIGH":
            deviation = (value - high) / high * 100.0 if high != 0 else (value - high) * 100.0
        else:
            if low != 0:
                deviation = (value - low) / low * 100.0
            else:
                ref = abs(high) if high != 0 else 1.0
                deviation = (value - low) / ref * 100.0

        severity = "WARNING" if abs(deviation) < 30.0 else "CRITICAL"
        mean_v = (low + high) / 2.0 if (low + high) != 0 else 0.0

        self._write_alert(r, ts,
                          detector="BASELINE",
                          direction=direction,
                          severity=severity,
                          low=low, high=high,
                          extra_fields={
                              "deviation_pct": round(deviation, 2),
                              "mean_value":    round(mean_v, 4),
                          })
        self.count_baseline += 1
        return True

    # ================================================================
    # ③ 3-Sigma（3SIGMA）：每个 point 学 30 条，mean ± 3*std
    # ================================================================
    def _check_3sigma(self, r, ts):
        point_id = r["point_id"]
        try:
            value = float(r["value"])
        except Exception:
            return False

        # 30 条 warmup 阶段：缓冲 + 学统计量
        if point_id not in self.sigma_params:
            buf = self.sigma_buffer.setdefault(point_id, [])
            buf.append(value)
            if len(buf) >= SIGMA_WARMUP:
                n = len(buf)
                mean_v = sum(buf) / n
                var_v  = sum((x - mean_v) ** 2 for x in buf) / max(n - 1, 1)
                std_v  = math.sqrt(var_v)
                # std 地板值，防止恒定值 std≈0 误报
                std_floor = max(abs(mean_v) * SIGMA_MIN_STD_RATIO, 1e-9)
                std_used = max(std_v, std_floor)
                lo = mean_v - SIGMA_K * std_used
                hi = mean_v + SIGMA_K * std_used
                self.sigma_params[point_id] = (mean_v, std_used, lo, hi)
                self.sigma_buffer.pop(point_id, None)
            return False

        mean_v, std_used, lo, hi = self.sigma_params[point_id]

        # 按 sigma_score 判断（分数本身就是「偏离几个σ」）
        sigma_score = (value - mean_v) / std_used
        direction = None
        if   sigma_score >  SIGMA_K: direction = "HIGH"
        elif sigma_score < -SIGMA_K: direction = "LOW"
        if direction is None:
            return False

        if self._suppressed("3SIGMA", point_id, direction):
            return False

        severity = "CRITICAL" if abs(sigma_score) >= SIGMA_SEVERE_K else "WARNING"

        self._write_alert(r, ts,
                          detector="3SIGMA",
                          direction=direction,
                          severity=severity,
                          low=lo, high=hi,
                          extra_fields={
                              "mean_value":  round(mean_v, 4),
                              "std_value":   round(std_used, 6),
                              "sigma_score": round(sigma_score, 3),
                          })
        self.count_3sigma += 1
        return True

    # ================================================================
    # 统一入口：三种检测并行跑，互不影响
    # ================================================================
    def _check_all_alerts(self, r, ts):
        self._check_static(r, ts)
        self._check_baseline(r, ts)
        self._check_3sigma(r, ts)

    # ---- InfluxDB 写入（时序数值） ----
    def _write_influx(self, r):
        # ====== 正确修改：强制使用服务器本地当前时间作为入库时间 ======
        ts = datetime.now(timezone.utc)

        # ====== 三种告警方法并行判断，触发就写 alerts（带 detector tag）======
        self._check_all_alerts(r, ts)

        # ====== 正常的时序数据还是写 measurements ======
        p = (
            Point("measurements")
            .tag("point_id", r["point_id"])
            .tag("device_code", r["device_code"])
            .tag("device_name", r["device_name"])
            .tag("suffix", r["suffix"])
            .tag("unit", r["unit"])
            .tag("quality", r["quality"])
            .tag("stage", r["stage"])
            .field("value", float(r["value"]))
            .time(ts, WritePrecision.NS)
        )
        self.write_api.write(bucket=self.args.influx_bucket,
                             org=self.args.influx_org, record=p)
        self.count_influx += 1

        if self.count_influx % 500 == 0:
            total_a = self.count_static + self.count_baseline + self.count_3sigma
            sys.stderr.write(
                f"[consumer] InfluxDB: {self.count_influx} 条, "
                f"告警共 {total_a} 条 ("
                f"STATIC={self.count_static} "
                f"BASELINE={self.count_baseline} "
                f"3SIGMA={self.count_3sigma}), "
                f"MySQL 元数据: {self.count_mysql} 条\n"
            )
            sys.stderr.flush()

    # ---- 主循环 ----
    def run(self):
        try:
            self.mqtt_client.loop_forever()
        except KeyboardInterrupt:
            pass
        finally:
            self.mqtt_client.disconnect()
            self.mysql_conn.close()
            self.write_api.close()
            self.influx_client.close()
            total_a = self.count_static + self.count_baseline + self.count_3sigma
            sys.stderr.write(
                f"\n[consumer] 已停止。InfluxDB={self.count_influx} 条，"
                f"告警共 {total_a} 条 ("
                f"STATIC={self.count_static} "
                f"BASELINE={self.count_baseline} "
                f"3SIGMA={self.count_3sigma})，"
                f"MySQL 元数据={self.count_mysql} 条\n"
            )


def main():
    parser = argparse.ArgumentParser(description="MQTT 数据分发脚本：MQTT → InfluxDB + MySQL")
    parser.add_argument("--mqtt-host", default="localhost")
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument("--mqtt-topic", default="sis/raw")

    parser.add_argument("--influx-host", default="localhost")
    parser.add_argument("--influx-port", type=int, default=8086)
    parser.add_argument("--influx-token", default="my-token")
    parser.add_argument("--influx-org", default="iot-org")
    parser.add_argument("--influx-bucket", default="iot-bucket")

    parser.add_argument("--mysql-host", default="localhost")
    parser.add_argument("--mysql-port", type=int, default=3306)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-pwd", default="Iot@2026")
    parser.add_argument("--mysql-db", default="iot_db")

    args = parser.parse_args()

    # 连接失败会抛出异常，让用户直接看到
    while True:
        try:
            consumer = Consumer(args)
            consumer.run()
            break
        except Exception as e:
            sys.stderr.write(f"[consumer] 初始化失败：{e}，5 秒后重试...\n")
            sys.stderr.flush()
            time.sleep(5)


if __name__ == "__main__":
    main()
