# 两块行空板：车牌识别、信息同步、语音播报联调

## 当前验证边界

程序已生成，不包含道闸控制。尚未在真实行空板、摄像头或音箱上运行。
原版共用百度凭据的鉴权和语音合成已通过；空白图 OCR 返回目标识别失败，真实车牌效果仍待实测。

## 文件与分工

- `dist/mindplus/入口_车牌识别同步测试.mpcode`：入口行空板，接 USB 摄像头。
- `dist/mindplus/控制端_接收语音播报测试.mpcode`：控制行空板，接音箱，运行 SIoT。
- 同目录 `.py` 与包内代码一致，可供检查。
- 两端使用同一维护源码 `shared/two_board_probe.py`，由配置区分角色。

本地导出文件嵌入测试凭据，只用于自己的开发板。`dist/` 和 `configs/local/` 已被 Git 忽略，不上传或公开分享。

## 准备

1. 两块行空板连接同一 2.4 GHz Wi-Fi/手机热点，并具备调用百度的互联网连接。
2. 在控制板启用 SIoT，记录其 **Wi-Fi IP**。入口配置不能填控制板的 `127.0.0.1` 或 USB 专用 IP。
3. 在 SIoT 中确认两个完整主题可发布/订阅：`siot/parking_probe_plate`、`siot/parking_probe_ack`。
   SIoT V2 如要求预建主题，在 siot 用户下建立 `parking_probe_plate` 和 `parking_probe_ack`；实际完整主题必须与程序一致。
4. 两端 `CONFIG` 中的 `mqtt_user`、`mqtt_password` 必须与该控制板的 SIoT 配置一致。导出默认使用 SIoT 出厂默认账号密码；若设备有修改，需同步更新。
5. 依赖：两端需要 `unihiker`、`pinpong`、`paho-mqtt`；入口另需 OpenCV (`cv2`) 与 Pillow；控制端需要 `aplay`（alsa-utils）。先检查板上已有库，避免盲目升级系统依赖。

## Mind+ 运行顺序

1. 打开控制端 `.mpcode`，连接控制行空板，运行。屏幕应显示 MQTT 已连接。
2. 打开入口 `.mpcode`，在顶部 `CONFIG` 中填写 `mqtt_host` 为控制板的 Wi-Fi IP，然后连接入口行空板运行。
3. 入口应显示摄像头预览及 MQTT 已连接。摄像头默认索引 0、采集 640×480；驱动实际支持的参数需实测。
4. 将清晰的模型车牌置于摄像头前，按入口板 A 键一次。
5. 入口显示识别车牌；控制端显示同一车牌并播报；入口最终显示同步及播报完成。
6. B 键用于退出。播放完成仅表示播放器正常结束，仍需现场确认音箱实际发声。

程序按需将完整采集帧编码为 JPEG 上传百度，屏幕预览缩小不影响识别图片。每次按键请求可能产生一次识别及一次合成调用，请使用自己的测试车牌。

## 声音排查

默认通过 `aplay -D default` 播放，避免不必要地初始化录音设备。
如果无声，在控制板运行 `aplay -l` 确认音箱，再把 `audio_device` 改为实际设备，例如 `plughw:1,0`（此编号只是示例）。
程序不自动调整系统音量；检查音箱供电、系统音量及声卡是否被其他程序占用。

## 重新生成

维护源码后，在项目根目录执行：

```sh
python3 tools/build_mindplus.py
python3 -m unittest discover -s tests -p 'test_*.py'
```

`configs/local/baidu.json` 为 OCR/语音两组凭据；`configs/local/two-board.json` 保存各端 MQTT、摄像头与音频设置。
重新生成会覆盖本地导出文件，直接在 Mind+ 中临时修改的 IP 等设置应同步回本地配置。

打包结构参考提供的 Mind+ 2.0.7 示例：ZIP 内包含 `project.json`、`config.json` 和舞台资源，Python 源码位于 `project.json.code`。已做 ZIP 和源码一致性检查，仍需用本机 Mind+ 验证打开与上传。

## 消息与限制

结果消息带唯一 ID，控制端回复 received/played/failed。入口每 5 秒重发同一请求，等待 75 秒后允许人工重试。
控制端缓存最近 128 个请求，拒收 retained 消息，同一运行期间不会因重复消息再次播放。缓存不持久化，控制端重启后重发可能再次播放；这是联调程序，不是最终支付或道闸业务。
同一时刻处理一个请求；控制端忙时会返回失败。热点断开后 MQTT 自动重连，摄像头打开或取帧失败时约 3 秒后重试。

## 验收记录（待实机完成）

- [ ] 两块屏幕显示同一识别结果。
- [ ] 控制端音箱实际播报且入口收到完成状态。
- [ ] 未拍到车牌时能显示失败并再次按 A 重试。
- [ ] 摄像头拔插后可恢复采集。
- [ ] 热点恢复后可恢复 MQTT 通信。
- [ ] 重复传输同一请求不会重复播报（同一控制端运行期间）。

## MQTT 日志定位

- `CONNECT rc=0`：连接 broker 成功。
- `SUBACK qos=(1,)` 或 `(0,)`：订阅被接受。
- `PUBLISH rc=0`：消息交给客户端发送，不表示控制端已收到。
- `PUBACK`：broker 确认收到消息，不表示控制端已处理。
- 控制端 `RECEIVE siot/parking_probe_plate`：消息已到控制端回调。
- 入口端 `RECEIVE siot/parking_probe_ack`：处理状态已回到入口。

若有 PUBACK 而控制端没有 RECEIVE，核对两端是否连接同一 broker、是否订阅同一完整主题，以及 SIoT 主题权限。若有 RECEIVE 但没有声音，检查屏幕的合成/播放错误。终端日志不打印密码、令牌或完整车牌。
