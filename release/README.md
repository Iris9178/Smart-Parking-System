# 最终版单文件程序（公开版）

| 文件 | 设备 | 语言 |
| --- | --- | --- |
| 入口端.py | 行空板 M10（入口） | Python |
| 出口端.py | 行空板 M10（出口） | Python |
| 管理端.py | 行空板 M10（管理端，运行 SIoT） | Python |
| 检测端.ino | ESP32-S（10 路车位） | Arduino C++ |

这些文件由构建工具从 `shared/` 与 `firmware/` 源码生成，内联了全部依赖模块，可直接在 Mind+ 中打开上传。**公开版已清空 Wi-Fi、MQTT 密码与百度密钥**：使用前在文件顶部 CONFIG（Arduino 为 CONFIG_BEGIN 段）中填写，或按根目录 README 配置 `configs/local/` 后用构建工具重新生成。入口/出口的 `mqtt_host` 需改为管理端当前 Wi-Fi IP。

修改功能请改 `shared/`、`firmware/` 中的源码，不要直接修改本目录文件。
