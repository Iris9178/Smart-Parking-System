# 两板传感器测试

使用 SIoT V2。此测试独立于车牌/语音测试；先停止两板原测试程序，再运行新文件，避免多个进程访问同一屏幕和 PinPong。

- 传感器端：RFID V/G/SCL/SDA 对应 +/−/C/D；HC-SR04 Trig=P21、Echo=P22；舵机信号=P23。
- 控制端：只显示数据并回复回执，不驱动外设、不播报。
- 控制端先运行；传感器端 mqtt_host 预填最近提供的 10.199.39.109，IP变化需修改。
- 控制端 MQTT 地址 127.0.0.1，服务运行在该控制板上。
- 主题 siot/parking_sensor_state、siot/parking_sensor_ack。实时同步每秒一次，非数据库历史记录；需要时网页手动创建同名主题。
- 最近卡号保留在屏幕；“等待刷卡”表示本轮没检测到卡，不表示卡一直在场。读取四字节 UID，按旧代码 little-endian 转十进制字符串。长 UID 卡明确报不支持，不误报截断卡号。
- MQTT 订阅成功后显示连接；五秒未收到回执/状态时显示等待/离线。此测试同步当前状态，不保证断网期间每次刷卡事件可追溯。

## 舵机
型号尚未确认，默认 CONFIG['servo_mode']='disabled'，不创建舵机输出。
确认普通角度舵机后改为 'positional'：A=60°，B=120°，每次按下触发一次。
确认连续旋转舵机后改为 'continuous'：按住A/B分别输出60/120控制值，松开/同按输出90中位停止指令。中位值须按实际舵机校准，90不保证所有型号完全停止。
状态为目标角度或控制指令，没有位置反馈，不表示实际到位。
传感器端同时按住 A+B 一秒退出，控制端 B 退出。

## 电气确认
测试前确认 HC-SR04 是适用于行空板3.3V信号的版本/转接板。普通5V模块的Echo需要电平转换，不能仅凭同名型号认定可直连。
舵机如使用独立电源，信号地必须与行空板共地；按舵机额定电压供电，不要强行堵转。

## 验证范围
已完成 Python 语法、UID转换/BCC校验、无卡/超时逻辑和打包检查；尚未实物测试或在 Mind+ 中打开验证。
RFID 协议依据旧项目 exit.py 的 bluebit.Scan_Rfid 调用及官方底层寄存器接口核对，地址47。

参考：
- https://github.com/labplus-cn/mpython/blob/master/port/builtins/modrfid.c
- https://mpython.readthedocs.io/en/v2.2.1/_modules/bluebit.html
- PinPong 0.6.1 UNIHIKER sr04_urm10.py、servo.py 示例。

## 连接握手
入口订阅成功后立即通过 parking_sensor_state 发送 hello；控制端通过 parking_sensor_ack 回复 hello_ack。入口核对会话和本次连接随机令牌，才显示“两板连接已确认”。每3秒重复检测，8秒无回复则回到等待确认；重连更换令牌，旧回复无效。两端需要同时更新。握手确认和传感器状态回执分别显示，网页能打开不等于控制程序在线。
