# MicroPython MQTT依赖

来源：https://github.com/micropython/micropython-lib/blob/master/micropython/umqtt.simple/umqtt/simple.py

上游下载文件SHA256：`5458b97fc074db01263e82ae898727aee2a15079ea5cff9d2f6d6abbea8ea217`。随包保留上游许可证。

本地修改：添加用途注释；wait_msg将setblocking(True)改为settimeout(3)，限制后续socket读取等待时间。主程序使用connect(timeout=3)。未将本库用于本机CPython网络通信。
