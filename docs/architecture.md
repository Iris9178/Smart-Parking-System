# 系统架构

## 设备与职责

| 角色 | CONFIG `role` | 硬件 | 职责 |
| --- | --- | --- | --- |
| 管理端 | `controller` | 行空板 M10 + 音箱 | SIoT V2（MQTT 1883）；出入库数据库与会员表；语音播报；在线监测；实时总览、记录页、手动放行 |
| 入口端 | `sensor` | M10 + USB 摄像头 + RFID + 超声波 + 舵机 | 来车检测、识别、放行、道闸、车位引导 |
| 出口端 | `exit` | 同入口 | 出场识别、放行、道闸、车位统计 |
| 检测端 | — | ESP32-S + 10 路数字传感器 | 车位采集与快照上报 |

三块行空板运行同一份源码 `shared/entry_workflow.py`，由 `role` 区分；构建工具把共享模块内联成单文件 Mind+ 工程。

## 网络

所有设备连接同一手机热点。入口/出口/检测端连接管理端 MQTT（入口/出口 `mqtt_host` 为管理端 Wi-Fi IP，管理端为 `127.0.0.1`）。百度 OCR（入口/出口）与 TTS（管理端）需要互联网。

## MQTT 主题与消息

| 主题 | 方向 | 消息 `type` |
| --- | --- | --- |
| `siot/parking_sensor_state` | 入口/出口 → 管理端 | `presence`（上线/离线，retained + 遗嘱）、`node_state`（流程快照：vehicle、registered、allowed、done、visit、phase、plate、leaving）、`plate`（车牌，含 member）、`workflow`（stage=card/servo/parked/exited，uid）、`photo_chunk`、`manual_result` |
| `siot/parking_sensor_ack` | 管理端 → 入口/出口 | `presence_query`（每 30 秒，带 request_id）、`member_list`、`manual_open`（target + visit + id）、`plate_ack`、`workflow_ack`、`photo_ack` |
| `siot/parking_spaces` | 检测端 → 全部 | `parking_state`（session、递增 seq、slots：true 占用 / false 空闲 / null 未知）、`parking_presence`、`parking_probe` |
| `siot/parking_command` | 行空板 → 检测端 | `parking_query`、`parking_state_ack`、`parking_probe_ack` |

入站消息上限 4 KB；照片 JPEG ≤48 KB，按 1000 字符分片，SHA-256 校验，收图回执，最多重发 60 秒。retained 消息只用于上线/离线历史，不作为实时在线证明。

## 自动发现管理端

- 管理端每 2 秒向 Wi-Fi 网卡的广播地址和 `255.255.255.255` 的 UDP `18830` 端口发送信标：`{"type":"parking_controller","version":1,"mqtt_port":1883}`（不向 USB 网卡广播）。
- 入口端、出口端（`discovery_loop`）与检测端（`pollDiscovery`）持续监听；**仅在 MQTT 未连接满 5 秒**（检测端为未连接时）且信标来源 IP 与当前地址不同时，改连该 IP，已连接时忽略信标。
- 配置：行空板 CONFIG `auto_discovery`（默认 true）、`discovery_port`（默认 18830）；检测端 `MQTT_HOST` 可留空，等待信标。
- 前提：热点名称与密码不变（设备能自动连上 Wi-Fi），且热点未开启客户端隔离。

## AI 车位推荐与手机查询

- `parking_ai.recommend()`：每个区域的代价 = 0.40×距离/最远距离 + 0.40×(1−可用空位/容量) + 0.20×min(1, 已引导车辆/4)，代价最低的区域胜出，再选区内最近且未预约的空位。未知车位不计为空位；没有可用空位的区域直接排除。
- 推荐逻辑只依据检测端实时车位和预约状态，不做趋势预测，便于口述和现场解释；推荐结果附带 `available`（该区域可用空位数）和一句话 `reason`（如“离入口近”“A区较紧张，已为您分流”）。
- 预约：入口在 card 阶段（刷卡、会员、手动）调用 `guide_for()` 锁定本车车位，`ParkingState.reserve()` 预约 60 秒；车位变为占用或超时后释放。workflow 消息带 `guide` 字段，管理端同步预约，并在 parked 时写入 `records.guide`。
- 手机网页：管理端线程运行 `ThreadingHTTPServer`，端口 `web_port=8899`。浅色 Material 单页，入口先显示车位总览和 AI 推荐，右侧/下方为“查我的车”；`/api/query`、`/api/lot` 均只读。数据库在网页线程里另开连接（`lookup_plate`），不与主循环共用连接。计费使用 `parking_fee()`，`fee_time_scale=60` 表示现实 1 秒按 1 分钟计。
- 3D 沙盘：`parking_sandbox.py` 提供整合后的 Three.js r160 沙盘样式、结构与脚本；three.js 经 zlib 压缩后存放在该模块中，启动时解压，由 `/three.min.js` 路由提供给页面。页面每 1 秒请求 `/api/lot`，把 10 个车位（A1–A5、B1–B5）的状态、推荐车位、入口/出口闸机动作和车辆列表同步到沙盘；沙盘默认视角按卡片比例自动切换，只读，不允许点击模型控制闸机。
- 闸机同步：`/api/lot` 返回 `gates`（入口、出口各一个布尔值），由管理端 `Dashboard.gate == '已放行'` 映射；入口/出口收到 `servo`（抬杆完成）后为真，收到 `parked`/`exited`（落杆完成）后为假。车位状态仍以检测端快照为准。
- 沙盘车辆同步：`parking_vehicles.VehicleTracker` 在管理端维护车辆状态机。入口/出口 OCR 调用百度车牌接口后，对同一张照片的中心区域估算车身色，随车牌事件返回 `srgb`（`#RRGGBB`）；管理端收到 `node_state` 的有车事件时先生在入口生成灰车，收到 `plate` 后上色并显示车牌气泡。检测端快照中某车位由非占用变占用时，排队中的灰车驶入该车位；车位变空闲或出口识别到同一车牌时，车辆驶向出口；收到 `exited` 后缓慢淡出。状态保存在管理端内存，页面刷新后由 `/api/lot` 重新驱动。

## 车辆流程状态机

入口/出口本地（`Visit`）：

```text
idle ──2s近距离──▶ preview ──拍照──▶ ocr ──识别成功──▶ card ──刷卡/会员/手动──▶ open
  ▲                    ▲               │失败                                  │
  │                    └───────────────┘                                      │离开(有效远距离)
  └──────────── 连续3秒无车：落杆，上报 parked/exited ◀── leaving（正在入库/出库）◀┘
```

- 有效距离 2 ≤ d < 10 cm 为“近”；无回波/异常读数不作为离车证据。
- 手动放行仅当 `manual_open.visit == 当前 visit` 且车辆在近距离、阶段为 preview/ocr/card 时执行。
- 会员：识别结果在会员名单中时，card 阶段直接放行（卡号记“会员”）。

管理端（`Dashboard`，入口、出口各一个）：阶段 plate=1 → card=2 → servo=3 → parked/exited=4，只前进不回退；`node_state` 用于显示识别前的检测/识别进度和离车状态；入库/出库成功 2 秒后复位。

## 数据库（管理端）

`/root/smart-parking/data/parking.db`

```sql
CREATE TABLE records(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  entry_visit TEXT UNIQUE, exit_visit TEXT UNIQUE,
  plate TEXT NOT NULL,
  entry_time REAL, entry_card TEXT, entry_photo TEXT, entry_manual INTEGER DEFAULT 0,
  exit_time REAL, exit_card TEXT, exit_photo TEXT, exit_manual INTEGER DEFAULT 0,
  status TEXT NOT NULL);           -- 在场 / 已出场 / 无入场记录
CREATE TABLE members(plate TEXT PRIMARY KEY, note TEXT, created REAL);
```

- 入库：`parked` 事件新建“在场”记录，保存识别照片。
- 出库：`exited` 事件先按车牌、再按卡号匹配最近“在场”记录（“会员”“手动”不参与卡号匹配），否则新建“无入场记录”。
- 保留最新 30 条，删除记录时同步删除照片文件。

## 播报

管理端在首次收到车辆的车牌事件（按会员/普通区分）和刷卡/手动放行事件时排队播报，见 README“语音播报”。TTS 参数：`speech_volume`（默认 15）、`speech_speed`（默认 6）；启动时尝试 `amixer` 把系统音量设为 `mixer_percent`（默认 90%）。

## 启动与退出

| 阶段 | 行为 |
| --- | --- |
| 单实例 | `/tmp/smart-parking-<role>.lock`；重复运行时提示并退出 |
| 开机等待 | 开机 3 分钟内启动：等系统运行满 10 秒、显示服务（≤30 秒）；管理端再等本机 SIoT 可连接（≤60 秒） |
| 界面 | GUI 创建失败重试 6 次；管理端启动 5 秒后整屏重绘 |
| 运行 | 每 60 秒写 ALIVE 日志 |
| 异常 | 未捕获异常 5 秒后 `execv` 自动重启 |
| 退出 | SIGTERM/SIGHUP（长按 Home、Mind+ 停止）或 Ctrl+C：释放硬件与连接、清除锁文件与照片缓存，不重启 |

## 设计约束

- 管理端不初始化 PinPong 与摄像头；A/B 按键使用 unihiker GUI 按键事件。
- 业务数据库与 SIoT 内部数据库分离。
- 舵机状态是指令执行结果，不是位置反馈。
- 摄像头常开并后台读取，避免反复开关导致 UVC 故障。
