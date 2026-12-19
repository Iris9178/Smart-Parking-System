# ESP32-S车位感知：Mind+测试说明

## 硬件与范围

本版按照片中的LY-AS-ESP32 V1.0扩展板与经典ESP32-S/ESP-32S、10路数字输出车位传感器准备。ESP32-S2/S3/C3不能直接套用原引脚表。先保留现有ESP32，无需更换；具体开发板引脚应按板上GPIO标签确认。

| 车位 | GPIO |
| --- | --- |
| A1 | 13 |
| A2 | 14 |
| A3 | 26 |
| A4 | 17 |
| A5 | 5 |
| B1 | 18 |
| B2 | 25 |
| B3 | 16 |
| B4 | 27 |
| B5 | 23 |

默认低电平表示占用，使用数字输入，不用ADC。本轮不连接旧LCD；旧程序将GPIO21/22同时用于I2C显示和车位输入，存在冲突。传感器需共地，输出电平需符合ESP32输入要求。拔掉数字传感器可能因上拉表现为空闲，本版无法仅凭单根数字信号检测这种断线。

## Mind+工程

使用Mind+的 **MicroPython代码模式**，选择实际ESP32设备并通过USB串口连接。不是M10的Python模式，也不是Arduino C上传模式。官方文档：https://mindplus.dfrobot.com/mp2/3Coding/35MicropythonCodeMode/

该模式项目是文件夹，不生成M10图形化模式的mpcode：
`dist/mindplus/ESP32_车位感知测试/`。也可解压 `ESP32_车位感知测试_MindPlus.zip` 后打开其中项目文件夹。文件区说明：https://mindplus.dfrobot.com/mp2/3Coding/35MicropythonCodeMode/353FileArea/

1. 在Mind+中打开上述项目文件夹，编辑main.py顶部CONFIG。
2. 填写wifi_ssid、wifi_password，核对mqtt_host为控制板当前Wi-Fi IP；mqtt_port=1883，MQTT账号与正常运行的行空板配置一致。
3. 单文件已嵌入MQTT和去抖依赖，只需将main.py上传到板上main.py，并运行/重启验证。电脑本地文件保存不等于已写入开发板。
4. 若无法运行machine/network模块，确认运行目标是ESP32且板上有适配的MicroPython固件。若Mind+主板列表无通用ESP32，请先核对Mind+版本和板型，不要选择M10替代。

代码来源与维护：firmware/parking_sensor/main.py、debounce.py及umqtt依赖；工具生成可部署单文件，不维护多个历史副本。持久配置保存在被Git忽略的configs/local/parking_sensor.json；板上临时改动需回收到此配置，重新构建才会保留。

## M10接入

1. 控制板开启SIoT V2，先在网页新建 `parking_spaces` 和 `parking_command`，完整主题为 `siot/parking_spaces`、`siot/parking_command`。
2. 更新控制端和入口端Mind+综合测试程序，现有出入/识别流程不改变。出口无需接入本轮车位订阅。
3. 默认页面在原照片区显示A/B两排车位图：空（绿色）、占（红色）、?（未知）。车辆预览或识别照片显示时隐藏车位图，剩余数量/推荐车位行仍保留。
4. 车位引导推荐第一个实际检测为空的车位；没有空位且还有未知数据时显示未知，全部确认占用才显示已满。当前不根据满位自动阻拦入口，也不改变RFID放行规则。

## 可靠性与协议

ESP每50ms采样，连续300ms稳定后更新；采样长时间中断会重新确认。开机即发完整快照，变化后发快照，每5秒补发完整状态；重新联网立即同步，不依赖传感器再次变化。

快照type=parking_state、source=parking_sensor、version=1，包含启动session、递增seq和slots字典（true占用、false空闲、null未知）。M10校验车位集合、值类型、旧序号和旧启动会话，15秒无新快照或收到离线通知即将车位置未知，不将离线数据当作空位。消息不用真实时间戳决定新旧，避免ESP时钟未同步。

入口和控制端订阅siot/parking_spaces，连接后通过siot/parking_command发送parking_query请求。状态发布QoS0，每5秒全量心跳恢复丢包；MQTT20秒keepalive及离线遗嘱辅助失联检测，M10本地15秒超时先行生效。ESP网络读取最长等待3秒；Wi-Fi失败15秒重试、MQTT失败3秒重试。

## 验收顺序

1. 先接A1一路，触发与释放传感器，核对串口true/false方向与实际一致；其余输入按实际接线确认后再验证全10路。
2. 全空上电，不触碰传感器，M10应主动收到首次数据；传感器未接入时仍需通过现场逐路确认，不能仅凭上拉读数判定硬件正常。
3. 逐个占用和释放，确认稳定后车位图、数量与推荐空位一致。
4. 全满时显示已满；断开ESP供电15秒内应变成未知而非10个空位。
5. ESP重启/热点恢复后自动同步；入口/出口原有流程继续正常。

尚未实机验证本轮ESP与车位界面。此前入口/出口/控制端用户验证版本保存在本机Git标签v0.1.0-gate-demo，未自动推送GitHub。

## 当前推荐部署：沿用已验证的Mind+ Arduino上传模式

ESP32最小联网测试已由用户确认收到WiFi connected、MQTT connected、Controller confirmed。现在车位采集也基于这份通信代码，使用上传模式/Arduino C/手动编辑，文件为 `dist/mindplus/ESP32_车位感知测试.mpcode`。无需切换MicroPython。前面的MicroPython工程保留作为实现参考，不是本轮部署文件。

1. 将刚才成功的联网测试程序CONFIG六项（Wi-Fi名称、密码、MQTT主机、端口、用户名、密码）复制到车位版，选择手动编辑上传。
2. 默认引脚表仍为A1-A5=13/14/26/17/5，B1-B5=18/25/16/27/23，低电平占用。
3. 先验证A1一路触发/释放，串口应显示 `Parking A1 occupied/free`；确认方向后接入其余传感器。未连接输入被上拉读为空闲，不表示物理传感器已经验证。
4. 串口显示 `Parking snapshot sent: ...`，其中true占用、false空闲、null待确认。首次上电、重连和状态变化立即上报，最长每5秒再发完整状态。
5. 控制端继续使用刚才联网测试的配套版，它已支持parking_state全量车位协议；入口如需引导使用包含车位显示的配套版。
6. 断开ESP，15秒内M10应显示车位数据离线/未知；恢复后无需手动触碰传感器即可同步。

源码：network_probe.ino内通过PARKING_OCCUPANCY启用parking_slots.h，构建工具内联为单文件Arduino程序，联网版与车位版不复制维护通信实现。MQTT遗嘱为QoS0 retained offline，快照为QoS0非retained；5秒全量心跳补偿丢包。代码已有本地主机C++协议/采样模拟测试，未代表ESP32目标编译或真实传感器验收。

## LY-AS-ESP32 V1.0扩展板修订
仅替换四路：A5 GPIO33→13、B1 GPIO32→16、B4 GPIO21→17、B5 GPIO22→23，其余六路不变。不推测A10/A11/A12等模拟别名与GPIO对应关系，使用板上已标出的数字口。V=3.3V，G=GND，信号接对应口S，按板上G/V/S丝印核对线序。此配置针对前述经典ESP32-S；带PSRAM的其他模组（如WROVER）不能直接套用GPIO16/17。

## 引脚修订（最终接线，以本节为准）
按实际接线改为：A1=13、A2=14、A3=26、A4=17、A5=5，B1=18、B2=25、B3=16、B4=27、B5=23，低电平占用。
- 不占用串口 GPIO1/GPIO3，串口监视器（115200）可正常显示开机、联网、车位变化和每2秒心跳日志。
- 不使用 GPIO12（启动配置脚，传感器空闲输出高电平会导致上电无法启动）。GPIO5（A5）也是启动配置脚，默认高电平可正常启动；上电异常时先断开该路信号排查。
- 带 PSRAM 的 WROVER 模组不能使用 GPIO16/17。
- 10 个传感器可共用 3.3V/GND 供电；若出现 Brownout 重启，改用独立 3.3V 稳压模块并共地。传感器不得接 5V。
