# -*- coding: utf-8 -*-
"""
=============================================================================
脚本名称 ： simulator.py
脚本作用 ： 只做一件事 —— 生成电厂 42 台设备的模拟测点数据，
            通过标准输出（stdout）一行一条 JSON 吐给后续程序，
            同时每轮打印一条心跳（后台屏幕 + 日志文件）方便确认还在运行。

数 据 流 ： simulator.py ─(stdout, 管道)─→ mqtt_publisher.py ─(MQTT)─→ 数据库
            心跳走 stderr（屏幕可见，不会被管道偷走）

依赖库   ： Python 标准库（不用 pip install 额外东西）
=============================================================================

【命令行参数】
  --system   <系统代号>    只跑指定系统，可选：BLR(锅炉) / TRB(汽轮机) /
                           ELE(电气) / FGD(脱硫)。留空=全部 42 台设备。
  --interval <秒数>        每轮数据的间隔秒数，默认 5.0 秒。
  --log      <文件路径>    心跳日志文件，默认 simulator.log。
  --quiet                  后台屏幕不打印心跳，只写日志文件。

【最常用的运行例子】
  # 例子1：单独跑，看数据生成到屏幕 + 心跳到屏幕 + 写日志
      python simulator.py

  # 例子2：只跑锅炉系统，每 1 秒一轮（调试用）
      python simulator.py --system BLR --interval 1

  # 例子3：管道模式 —— 数据给 mqtt_publisher，心跳自己人眼可见
      python simulator.py | python mqtt_publisher.py

  # 例子4：不看屏幕心跳，只留日志（无人值守）
      python simulator.py --quiet | python mqtt_publisher.py

【要改数据时去哪里改（打开脚本 Ctrl+F 搜关键字即可）】
  加新设备           → 搜  DEVICES = [          直接追加 (编号, 名称)
  加新测点/改量程    → 搜  TEMPLATES = {         对应分类里加一行
  调退化发生概率     → 搜  adv_prob = {          改 0.0008 / 0.0015 / 0.003
  调异常尖峰频率     → 搜  random.random() < 0.0015    改这个 0.0015
  调数据波动幅度     → 搜  * 0.3                 改 0.3 (默认量程30%波动)
=============================================================================
"""

import sys
import json
import math
import random
import time
import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone


DEVICES = [
    # 锅炉 (BLR)
    ("BLR-01-AA001", "1号磨煤机"),
    ("BLR-01-AA002", "2号磨煤机"),
    ("BLR-01-AA003", "3号磨煤机"),
    ("BLR-01-BB001", "一次风机A"),
    ("BLR-01-BB002", "一次风机B"),
    ("BLR-01-CC001", "送风机A"),
    ("BLR-01-CC002", "送风机B"),
    ("BLR-01-DD001", "引风机A"),
    ("BLR-01-DD002", "引风机B"),
    ("BLR-01-EE001", "给水泵A"),
    ("BLR-01-EE002", "给水泵B"),
    ("BLR-01-FF001", "空气预热器A"),
    ("BLR-01-FF002", "空气预热器B"),
    ("BLR-01-GG001", "省煤器"),
    ("BLR-01-HH001", "过热器"),
    ("BLR-01-II001", "再热器"),
    # 汽轮机 (TRB)
    ("TRB-01-AA001", "汽轮机本体"),
    ("TRB-01-BB001", "凝汽器"),
    ("TRB-01-CC001", "凝结水泵A"),
    ("TRB-01-CC002", "凝结水泵B"),
    ("TRB-01-DD001", "1号高压加热器"),
    ("TRB-01-DD002", "2号高压加热器"),
    ("TRB-01-EE001", "1号低压加热器"),
    ("TRB-01-EE002", "2号低压加热器"),
    ("TRB-01-FF001", "除氧器"),
    ("TRB-01-GG001", "循环水泵A"),
    ("TRB-01-GG002", "循环水泵B"),
    # 电气 (ELE)
    ("ELE-01-AA001", "发电机本体"),
    ("ELE-01-BB001", "主变压器"),
    ("ELE-01-BB002", "厂用变压器"),
    ("ELE-01-CC001", "6kV开关柜A段"),
    ("ELE-01-CC002", "6kV开关柜B段"),
    ("ELE-01-DD001", "400V配电柜A段"),
    ("ELE-01-DD002", "400V配电柜B段"),
    ("ELE-01-EE001", "UPS电源装置"),
    ("ELE-01-FF001", "蓄电池组"),
    # 脱硫 (FGD)
    ("FGD-01-AA001", "吸收塔"),
    ("FGD-01-BB001", "浆液循环泵A"),
    ("FGD-01-BB002", "浆液循环泵B"),
    ("FGD-01-BB003", "浆液循环泵C"),
    ("FGD-01-CC001", "氧化风机A"),
    ("FGD-01-CC002", "氧化风机B"),
]

TEMPLATES = {
    "rotating": [
        ("VIB", "mm/s", 1.5, 4.0, 0.15),
        ("BRG_TEMP", "C", 40.0, 70.0, 0.8),
        ("CUR", "A", 60.0, 180.0, 3.0),
    ],
    "transformer": [
        ("WDG_TEMP", "C", 50.0, 85.0, 1.0),
        ("OIL_TEMP", "C", 45.0, 75.0, 0.8),
        ("OIL_LVL", "%", 75.0, 95.0, 0.5),
    ],
    "valve_switch": [
        ("POS", "%", 0.0, 100.0, 0.3),
        ("CUR", "A", 2.0, 15.0, 0.3),
    ],
    "heat_exchanger": [
        ("IN_TEMP", "C", 150.0, 550.0, 2.0),
        ("OUT_TEMP", "C", 100.0, 500.0, 2.0),
        ("PRESS", "MPa", 1.0, 25.0, 0.2),
    ],
    "switchgear": [
        ("VOLT", "V", 380.0, 6300.0, 5.0),
        ("CUR", "A", 20.0, 300.0, 4.0),
    ],
    "generator": [
        ("STATOR_TEMP", "C", 60.0, 95.0, 0.8),
        ("ROTOR_CUR", "A", 800.0, 1600.0, 10.0),
        ("ACTIVE_PWR", "MW", 200.0, 660.0, 5.0),
    ],
    "default": [
        ("TEMP", "C", 30.0, 80.0, 1.0),
        ("VIB", "mm/s", 1.0, 3.5, 0.15),
    ],
}

KEYWORD_RULES = [
    (["磨煤机", "风机", "水泵", "循环泵", "给水泵", "浆液循环泵"], "rotating"),
    (["变压器"], "transformer"),
    (["阀", "断路器", "隔离开关"], "valve_switch"),
    (["加热器", "冷却塔", "凝汽器", "省煤器", "过热器",
      "再热器", "空气预热器", "除氧器", "吸收塔"], "heat_exchanger"),
    (["开关柜", "保护装置", "母线", "UPS", "蓄电池", "配电柜"], "switchgear"),
    (["发电机本体"], "generator"),
]

DEGRADE_STAGES = ["normal", "early_degrade", "severe_degrade", "fault"]


def classify(name):
    for keywords, category in KEYWORD_RULES:
        if any(k in name for k in keywords):
            return category
    return "default"


@dataclass
class PointState:
    device_code: str
    device_name: str
    suffix: str
    unit: str
    lo: float
    hi: float
    noise_std: float

    phase: float = field(default_factory=lambda: random.uniform(0, 2 * math.pi))
    period_ticks: int = field(default_factory=lambda: random.randint(60, 300))
    stage: str = "normal"
    ticks_in_stage: int = 0

    @property
    def point_id(self):
        return f"{self.device_code}.{self.suffix}"

    def _base_value(self, tick):
        mid = (self.lo + self.hi) / 2
        amp = (self.hi - self.lo) / 2 * 0.3
        return mid + amp * math.sin(2 * math.pi * tick / self.period_ticks + self.phase)

    def _maybe_advance_stage(self):
        self.ticks_in_stage += 1
        if self.stage == "fault":
            return
        adv_prob = {"normal": 0.0008, "early_degrade": 0.0015,
                    "severe_degrade": 0.003}[self.stage]
        if random.random() < adv_prob:
            idx = DEGRADE_STAGES.index(self.stage)
            self.stage = DEGRADE_STAGES[idx + 1]
            self.ticks_in_stage = 0

    def tick(self, t):
        self._maybe_advance_stage()

        value = self._base_value(t)
        value += random.gauss(0, self.noise_std)

        drift = {"normal": 0.0, "early_degrade": 0.15,
                 "severe_degrade": 0.45, "fault": 0.9}
        span = self.hi - self.lo
        value += span * drift[self.stage]

        is_spike = random.random() < 0.0015
        if is_spike:
            value += span * random.choice([-1, 1]) * random.uniform(0.5, 1.2)

        quality = "GOOD"
        if self.stage in ("severe_degrade", "fault"):
            quality = "DEGRADED"
        if is_spike:
            quality = "ANOMALY"

        return {
            "point_id": self.point_id,
            "device_code": self.device_code,
            "device_name": self.device_name,
            "suffix": self.suffix,
            "value": round(value, 3),
            "unit": self.unit,
            "quality": quality,
            "stage": self.stage,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }


def main():
    parser = argparse.ArgumentParser(description="电厂设备数据模拟器（仅输出到stdout）")
    parser.add_argument("--system", default=None)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--log", default="simulator.log",
                        help="心跳日志文件路径（默认 simulator.log）")
    parser.add_argument("--quiet", action="store_true",
                        help="不打印心跳到后台屏幕，只写日志文件")
    args = parser.parse_args()

    points = []
    for code, name in DEVICES:
        if args.system and code.split("-")[0] != args.system:
            continue
        category = classify(name)
        for suffix, unit, lo, hi, noise_std in TEMPLATES[category]:
            points.append(PointState(
                device_code=code, device_name=name, suffix=suffix,
                unit=unit, lo=lo, hi=hi, noise_std=noise_std,
            ))

    sys.stderr.write(f"[simulator] 共加载 {len(points)} 个测点，每 {args.interval} 秒一轮\n")
    sys.stderr.write(f"[simulator] 心跳日志文件: {args.log}  "
                     f"（每轮写入一条，后台可见 + 文件可追踪）\n")
    sys.stderr.flush()

    tick = 0
    total_points = len(points)
    log_file = open(args.log, "a", encoding="utf-8")
    try:
        while True:
            readings = [p.tick(tick) for p in points]
            for r in readings:
                sys.stdout.write(json.dumps(r, ensure_ascii=False) + "\n")
            sys.stdout.flush()

            # 心跳日志：写日志文件 + 默认写后台屏幕
            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            abnormal = sum(1 for r in readings if r["quality"] != "GOOD")
            heartbeat = (f"[{now_str}] 第{tick+1:4d}轮  输出{total_points}条"
                         f"  异常{abnormal:2d}条\n")
            log_file.write(heartbeat)
            log_file.flush()
            if not args.quiet:
                sys.stderr.write(heartbeat)
                sys.stderr.flush()

            tick += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        sys.stderr.write("\n[simulator] 已停止\n")
    finally:
        log_file.close()


if __name__ == "__main__":
    main()
