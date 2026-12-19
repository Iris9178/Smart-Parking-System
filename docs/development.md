# 开发与版本约定

## 文件命名

- 仓库目录：英文小写，单词使用连字符，例如 `smart-parking-system`。
- Python 文件、模块和内部目录：英文小写，单词使用下划线，例如 `entry_gate`。
- 按职责命名；不用 `final`、`new`、`v2` 等文件名保存历史版本。
- 数据库、照片、日志及真实配置作为运行数据，不提交到代码仓库。

## Git 工作方式

1. 为一个明确问题或功能建立任务，写清预期结果。
2. 使用短期分支，如 `feat/vehicle-detection` 或 `fix/state-recovery`。
3. 完成一项相关改动，运行适当检查，再提交，并说明修改原因。
4. 接入 GitHub 后，通过 Pull Request 检查并合并到 `main`。
5. 完成硬件联调后标记发布版本，记录各设备与数据库版本。

项目总目录 Projects 不初始化 Git；每个独立项目拥有自己的仓库。

## 部署方向

电脑上使用 VS Code 编辑和测试，通过文件传输部署到指定行空板，通过普通 SSH 查看日志和管理程序。暂不依赖在板上安装 VS Code Server。

部署使用构建工具生成的 Mind+ 工程（`.mpcode`）与固定文件名程序（`smart_parking_*.py`），详见 [deployment.md](deployment.md)。部署保留设备上的数据库、照片与日志；板上临时修改必须回收到项目仓库。

## 源码与构建

| 位置 | 内容 |
| --- | --- |
| `shared/` | 行空板 Python 源码（三端共用，`role` 区分） |
| `firmware/parking_sensor/` | 检测端 ESP32 源码：Arduino C++（`network_probe.ino`、`parking_slots.h`）与 MicroPython 版本 |
| `tests/` | Python 单元测试；`tests/esp32_probe_host/` 为 ESP32 协议的主机端 C++ 模拟测试 |
| `release/` | 最终版单文件程序（公开版，凭据已清空） |

```sh
python3 tools/build_sensor_probe.py --integrated --out dist/智能停车系统   # 入口端/出口端/管理端
python3 tools/build_sensor_probe.py --integrated --out dist/智能停车系统 --set gate_open_angle=160
python3 tools/build_esp32_probe.py --occupancy                              # 检测端（Arduino）
python3 -m unittest discover -s tests -p 'test_*.py'
```

构建时 CONFIG 依次沿用：输出目录同名导出 → 输出目录 `smart_parking_*.py` → `dist/mindplus` 旧导出；`--set` 优先级最高；凭据来自 `configs/local/`。

## 配置和密钥

配置模板放在 `configs/`；真实设备配置建议存放在忽略的 `configs/local/`，环境变量文件使用忽略的 `.env`。

不提交真实 API 密钥、Wi-Fi 密码、MQTT 密码、真实车牌照片或生产数据库。首次上传 GitHub 前检查待提交内容。

## 验证

业务规则与消息处理可以使用模拟设备测试。摄像头、触摸屏、传感器、道闸及联网恢复需要实机验证。自动化测试不能替代硬件验收。

## 共享Wi-Fi偏好
用户要求所有设备使用同一Wi-Fi，后续ESP程序构建必须自动补齐。真实参数保存在被忽略的configs/local/network.json；Arduino和MicroPython构建工具优先使用该共享配置，密码不写入维护源码或日志。M10由系统网络设置保存Wi-Fi，Python程序不重复配置系统联网。热点变更只修改共享文件后重新构建。
