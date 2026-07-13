# 数据采集闭环项目复盘

## 一、背景

### 1.1 项目定位
制造业/电力行业信息化系统架构由**数据采集处理层**、`MIS` 应用、`SIS` 应用、`AI` 决策、数据可视化 5 个方面组成。
本项目聚焦实现**数据采集层的闭环**（KKS 编码 → OPC 模拟 → MQTT 分发 → 双写数据库 → 三种异常检测 → 可视化），用于补充个人对整体架构的理解。

技术路径：采用 Python 脚本生成设备 `SIS` 测点数据来模拟 `OPC Server`，经 `MQTT` 订阅分发后，**时序数据写入 `InfluxDB`**、**设备/测点静态元数据写入 `MySQL`**。时序数据使用 **静态阈值（STATIC）、动态基线（BASELINE）、3σ（3SIGMA）三种方法并行** 做异常检测，检测出的告警以独立 tag 写回 InfluxDB 的 `alerts` measurement，最终通过 `Grafana` 仪表盘统一展示。

> ⚠️ 密码提示：`docker-compose.yml` 与 consumer 默认参数里的 `Iot@2026 / my-token` 均为**个人学习专用的弱默认值**，端口映射仅绑定本机 `localhost`。生产/公网部署必须替换为真实凭证并加 `.env` 隔离。

---

### 1.2 端到端数据流

```
KKS 编码 → 硬编码设备 / 测点树
  │
  ▼
① simulator.py（OPC Server 替身）
  │  每 5s 生成一轮 N 个测点 JSON（point_id / device_code / device_name /
  │    suffix / unit / quality / stage / value + value_type 枚举）
  │  后台可选项：--quiet 不打印 stdout + --log 写心跳日志到文件
  │
  ▼  stdout 管道
② mqtt_publisher.py（MQTT 发布方）
  │  订阅 stdin 每行 → 发布到 EMQX Broker 的 sis/raw 主题
  ▼
③ EMQX 5.10（Docker 容器 1）
  │  Broker 作为解耦中间层：发布/订阅一对多 + 消息缓冲防丢
  ▼  MQTT 订阅 sis/raw/#
④ mqtt_consumer.py（数据分发 + 异常检测，双写）
  ├───────────────────────────────┬───────────────────────────────┐
  │                               │                               │
  ▼                               ▼                               ▼
⑤ InfluxDB 2.x（容器 2）      ⑤ InfluxDB 2.x（容器 2）       ⑥ MySQL 8.0（容器 3）
   measurement=measurements       measurement=alerts              表 devices / points
   ·tags: point_id / device_code  ·tags: point_id / device_code   ·devices: device_code(pk)
         / device_name / suffix        / device_name / suffix           device_name / stage
         / unit / quality / stage      / unit / direction          ·points:  point_id(pk)
   ·field: value(float, local             (HIGH/LOW) / severity          device_code(fk)
    time → tz-aware UTC)                   (WARNING/CRITICAL)             suffix / unit / desc
                                           / detector                       / value_type
                                            (STATIC/BASELINE/3SIGMA)
                                     ·fields: value / low_limit
                                             / high_limit / deviation_pct
                                             / mean_value / std_value
                                             / sigma_score

  └───────────────────────────────┴───────────────────────────────┘
                                            ▼
                                     ⑦ Grafana 13.1.0（容器 4）
                                        数据源 1: InfluxDB 2.x / Flux
                                          → 3 Row / 19 Panel 仪表盘
                                        数据源 2: MySQL 8.0
                                          → 设备/测点台账（预留）
```

**三种异常检测并行（彼此独立，各自写一条带 detector tag 的 alerts）：**
| 方法 | warmup | 触发条件 | severity 判定 | Grafana filter |
|---|---|---|---|---|
| ① STATIC | 无 | suffix 在 `THRESHOLDS` 硬编码区间外 | 超出即 WARNING / 超出 2 倍 CRITICAL | `r.detector == "STATIC"` |
| ② BASELINE | 每 point 前 20 条 | value 超 `mean ± 35%`（全 0 的 point 跳过） | <30% 偏差 WARNING / ≥30% CRITICAL | `r.detector == "BASELINE"` |
| ③ 3SIGMA | 每 point 前 30 条 | value 超 `mean ± 3σ`（std<1% mean 的恒定值跳过，防误报） | `\|sigma_score\| ≥3 且 <5 → WARNING` / `≥5 → CRITICAL` | `r.detector == "3SIGMA"` |

> **时区口径（已锁死，后续不得修改，否则历史数据 +8h/-8h 断层）：**
> consumer 侧一律 `ts = datetime.now(timezone.utc)`（tz-aware UTC）写入；Grafana 侧 `timezone = browser`（按用户浏览器时区还原为北京时间）。

---

### 1.3 项目文件一览（核心 11 个文件 + img/ 截图目录）

```
industry/
├── 📄 数据采集项目复盘.md          ← 本文件：项目定位/技术选型/部署/常见问题
│
├── 🐳 容器编排（1 个文件）
│   └── docker-compose.yml          ← 4 服务：EMQX / InfluxDB 2.x / MySQL 8 / Grafana
│                                     ·网络: iot-network bridge
│                                     ·端口: 1883 18083 / 8086 / 3306 / 3000
│                                     ·named volume 持久化数据
│
├── 🐍 三脚本闭环（3 个 Python 文件，核心数据流）
│   ├── simulator.py                ← ① OPC Server 替身：5s 生成测点 JSON 到 stdout
│   │                                  参数: --quiet / --log <file> / --interval <秒>
│   ├── mqtt_publisher.py           ← ② MQTT 发布：读 stdin → 发布到 EMQX(sis/raw)
│   │                                  参数: --mqtt-host/port/topic/qos
│   └── mqtt_consumer.py            ← ③ 数据分发 + 告警检测（唯一 consumer，合并原告警版）
│                                      参数: MQTT + InfluxDB(host/port/token/org/bucket)
│                                            + MySQL(host/port/user/pwd/db)
│                                      功能: 双写 InfluxDB(measurements+alerts) + MySQL 元数据
│                                            STATIC/BASELINE/3SIGMA 三检测并行 + 60s 防抖
│
├── 🔧 运维脚本（2 个 shell 文件）
│   ├── start_all.sh                ← 一键启动：检测 venv/依赖 → 后台起 simulator
│   │                                  + publisher 管道 + consumer，各写 .log + .pid，
│   │                                  6s 后回查存活状态
│   └── stop_all.sh                 ← 一键停止：按 .pid kill + pkill 兜底脚本名
│
├── 📊 Grafana 仪表盘（1 个 JSON）
│   └── grafana_dashboard.json      ← 直接导入 Grafana: schemaVersion 39 / 19 Panel
│                                      变量: bucket(device/suffix/detector/severity
│                                            全部 custom 型，默认 ALL 防 No data)
│                                      Row1: 设备概况（测点/设备数/数据量/速率/趋势）
│                                      Row2: 实时曲线（通用过滤 + VIB/TEMP/CUR/MW 分类）
│                                      Row3: 告警（3  detector 独立 + CRITICAL 竖线
│                                            + State timeline + 宽表详情）
│
├── 📋 工程化辅助（2 个文件，Git 提交必备）
│   ├── .gitignore                  ← 忽略：__pycache__/*.pyc/.venv/*.log/*.pid
│   │                                     /.vscode/*.swp/.DS_Store
│   └── requirements.txt            ← 3 依赖：paho-mqtt / influxdb-client / PyMySQL
│
└── 🖼️ 运行截图（1 个目录，5 张中文命名 PNG）
    └── img/
        ├── 容器拉起.png            ← 复盘 L93 引用
        ├── 脚本执行.png            ← 复盘 L96 引用
        ├── 仪表盘1.png             ← 复盘 L99 引用
        ├── 仪表盘2.png             ← 复盘 L100 引用
        └── 仪表盘3.png             ← 复盘 L101 引用
```

## 二、技术栈

* `python 3.12`

* `EMQX 5.10`

* `grafana 13.1.0`

* `MySQL 8.0`

* `docker 29.6.1`

* 环境：`Win11`上基于`ubuntu`的`WSL2`

  

## 三、技术选型决策

**1. 为什么用`InfluxDB`不用`MySQL`存时序数据**
 时序数据高频写入、按时间范围查询，`InfluxDB`专门为此优化：写入速度比`MySQL`快10倍以上，时间压缩算法让存储空间缩减到`MySQL`的1/10，且原生支持`Retention Policy`和`Downsampling`，`MySQL`需要自己写定时任务实现。

**2. 为什么要经过MQTT而不是直接写库**
 直接写库会把数据生产者和存储层耦合在一起，换数据库就要改模拟器代码。`MQTT Broker`作为中间层，生产者只管发，消费者只管收，互相不依赖。同时`Broker`提供消息缓冲，存储层短暂宕机不会丢数据。

**3. 为什么三种异常检测方法并行**
 静态阈值响应快但需要人工配置，适合已知的明确边界；动态基线自适应设备正常运行范围，不需要预先配置阈值；3σ对突发异常最敏感。三种方法覆盖不同场景，互为补充，告警结果用d`etector`字段区分，`Grafana`可分别查看。

## 四、过程实现

1. 设备数据构建与`KKS`编码。

2. `docker compose`文件构建拉起四个容器

3. 数据模拟器`simulator`生成测点数据

4. `MQTT`转发数据至`broker`，`InfluxDB`和`MySQL`订阅`broker`数据。

5. 静态阈值、动态阈值、`3σ`三种异常检测方法实现。

6. `Grafana`配置`MySQL`和`InfluxDB`数据源，构建数据仪表盘。

7. 运维脚本`start_all.sh` `stop_all.sh`实现。

8. `InfluxDB` 降采样 ：原始 `bucket` 30 天 TTL + 每天/每小时做 `aggregateWindow` ，把 `mean/max/min/count` 等统计结果写入冷 `bucket` 保留 1 年。

   

## 五、部署运行

1. 进入项目目录，一键拉起容器

   ```
   docker compose up -d
   ```

2. 运行`start_all.sh`执行数据生成、数据订阅、数据发布

   ```
   ./start_all.sh
   ```

3. 查看日志

   ```
   tail -f simulator.log / publisher.log / consumer.log
   ```

4. `Grafana`配置时序库和关系库的数据源，导入`json`模型加载仪表盘。

   

## 六、常见问题

1. 仪表盘无数据注意时区对齐
2. `BASELINE`和`3SIGMA`检测需要`warmup`（20条和30条），刚启动时不会产生这两种告警
3. `Grafana`变量默认值必须设为`ALL`，否则`device_code`空字符串会过滤掉所有数据
4. 密码都是学习专用默认值，生产环境必须替换为真实密码

   

## 七、运行结果
【容器拉起】
![容器拉起](img/容器拉起.png)

【脚本执行】
![脚本执行](img/脚本执行.png)

【仪表盘】
![仪表盘](img/仪表盘1.png)
![仪表盘](img/仪表盘2.png)
![仪表盘](img/仪表盘3.png)
