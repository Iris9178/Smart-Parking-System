# ESP32-S 最小联网测试：Mind+上传模式

本次按用户提供的 `车位检测端口.mpcode` 模板生成，保留通用ESP32主板扩展 `dev-DFRobot-Esp32@0.0.2` 和 `upload` 模式。程序是Arduino C，不要求先烧MicroPython。此版只验证Wi-Fi→MQTT→控制端回执，不读取车位传感器。

## 文件与配置

- ESP32：`dist/mindplus/ESP32_联网通信测试.mpcode`。
- 配套控制板：最新 `控制端_车牌传感器综合测试.mpcode`。
- 若需核对手动代码，同目录提供同名 `.ino`，与项目code字段完全一致。

Mind+打开mpcode，切换 **上传模式 / Arduino C / 手动编辑**。不要选择“自动生成”后上传空的图形框架。配置位于代码顶部CONFIG_BEGIN/CONFIG_END之间：

- WIFI_SSID、WIFI_PASSWORD：当前2.4GHz手机热点。
- MQTT_HOST：控制板当前Wi-Fi IP，不加http和端口。
- MQTT_PORT：1883。
- MQTT_USER、MQTT_PASSWORD：与正常工作的入口端一致。

已从私密本地配置注入MQTT参数，但Wi-Fi名称/密码仍需填写。连接ESP32串口，选择实际通用ESP32板型后上传；打开串口监视器115200。

## 控制板

控制板启用SIoT V2，在网页创建两个主题：`parking_spaces`、`parking_command`，完整主题自动加siot/前缀。运行本次配套控制端；若上一版控制端不认识parking_probe，ESP仍可连接broker，但不会显示本轮测试确认。

- ESP每3秒通过siot/parking_spaces发送parking_probe（source=parking_sensor），不发送虚构车位数据。
- 控制端收到有效消息后，显示“车位端通信正常 · 联网测试中”，向siot/parking_command发送parking_probe_ack。
- ESP已订阅命令主题，核对回执ID后显示Controller confirmed。

## 验收

串口依次出现：

```text
WiFi connected, IP=...
MQTT connected and subscribed
Test message sent: ...
Controller confirmed, id=...
```

“MQTT connected”只证明接入broker，“Controller confirmed”才证明控制端程序收到消息并返回确认。关闭控制端程序后，ESP可继续连接broker和发送，但不应继续收到新的确认。

断开热点后恢复应自动重连。连接失败串口区分TCP失败、CONNACK拒绝码与订阅失败。代码只用ESP32核心WiFi，不需要额外MQTT/JSON扩展库；内置最小MQTT3.1.1测试实现覆盖CONNECT、SUBSCRIBE、QoS0发布、接收确认与PING，不作为通用完整MQTT库。

## 维护与验证范围

维护源码 `firmware/parking_sensor/network_probe.ino`，构建 `python3 tools/build_esp32_probe.py`。模板存放configs/esp32-upload-*，本地密码读取configs/local/parking_sensor.json。所有含密钥的导出被Git忽略。

已做mpcode结构/板型/代码一致性检查、C++主机语法与模拟报文握手测试；未在Mind+实际打开或执行ESP32目标编译，需用户上板验证。若项目打开后手动编辑区为空，可将同名ino完整复制到手动编辑区；不能上传自动生成的空程序。

## 串口无输出
先确认上传成功并处于Arduino C的手动编辑页；自动生成页仍是模板空循环，上传后不会运行联网测试代码。串口监视器需要单独打开，选择ESP32对应串口、115200波特率；上传完成后按一次EN/RST（不是BOOT）。新版每2秒输出APP alive，即使Wi-Fi配置为空也会反复提示，不依赖刚开机时的单次日志。若mpcode手动编辑页没有完整代码，将同名ino全部复制进去后上传。完全无APP alive时先排查程序是否真正写入、串口选择和监视器状态，不据此判断Wi-Fi/MQTT有问题。
