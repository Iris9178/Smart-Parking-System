# 程序：ESP32车位感知端（MicroPython）
# 功能：10路数字传感器去抖、首次/变化/5秒快照上报、断线重连、离线遗嘱、响应状态查询。
# 接线：原ESP32 A1-A5=13/14/26/17/5；B1-B5=18/25/16/27/23；默认低电平占用。
# 配置：上传本目录全部文件，将config.json填写为当前热点与控制板IP；无需百度API。
# 运行：板上安装适配本机型号的MicroPython固件，main.py上电自动运行。
# 注意：LY-AS-ESP32扩展板G=GND、V=3.3V、S=信号；传感器输出必须兼容ESP32 GPIO电平。
# 日志：仅显示联网/状态/错误类型，不打印WiFi密码与MQTT密码。
import time
import network
import machine
import os
import json
import binascii
from umqtt.simple import MQTTClient, MQTTException
from debounce import SlotDebouncer

STATE_TOPIC=b'siot/parking_spaces'
COMMAND_TOPIC=b'siot/parking_command'


def main():
    with open('config.json') as stream:config=json.load(stream)
    for key in ('wifi_ssid','mqtt_host'):
        if not config.get(key):raise ValueError('Fill config.json: '+key)
    pin_config=config['slots']
    if not pin_config or len(set(pin_config.values()))!=len(pin_config):
        raise ValueError('Slot pins must be unique')
    if any(type(pin) is not int or pin<0 for pin in pin_config.values()):
        raise ValueError('Invalid pin number')
    if config.get('occupied_level',0) not in (0,1):raise ValueError('occupied_level must be 0 or 1')
    pins={name:machine.Pin(pin,machine.Pin.IN,machine.Pin.PULL_UP) for name,pin in pin_config.items()}
    debounce=SlotDebouncer(tuple(pins),config.get('stable_ms',300))
    session=binascii.hexlify(os.urandom(8)).decode()
    sequence=0;dirty=True;requested=[False]
    client=None;reconnect_at=0;wifi_attempt_at=0;last_send=-5000;last_publish_attempt=-1000
    clock=0;last_tick=time.ticks_ms()
    last_sample=-100
    wlan=network.WLAN(network.STA_IF);wlan.active(True)
    def incoming(topic,payload):
        if len(payload)>1024:return
        try:
            msg=json.loads(payload)
            if isinstance(msg,dict) and msg.get('type')=='parking_query':requested[0]=True
        except (ValueError,TypeError):pass
    def disconnect_socket(current):
        try:current.sock.close()
        except Exception:pass
    try:
        while True:
            tick=time.ticks_ms();clock+=time.ticks_diff(tick,last_tick);last_tick=tick
            if clock-last_sample>=50:
                raw={}
                for name,pin in pins.items():
                    try:raw[name]=pin.value()==config.get('occupied_level',0)
                    except Exception:raw[name]=None
                dirty=debounce.update(raw,clock) or dirty
                last_sample=clock
            if not wlan.isconnected():
                if client:
                    disconnect_socket(client);client=None
                if clock>=wifi_attempt_at:
                    try:
                        wlan.disconnect();wlan.connect(config['wifi_ssid'],config.get('wifi_password',''))
                        print('WiFi connecting')
                    except OSError as exc:print('WiFi error',type(exc).__name__)
                    wifi_attempt_at=clock+15000
            elif client is None and clock>=reconnect_at:
                attempt=None
                try:
                    # Unique chip ID avoids disconnecting the entrance/exit clients.
                    client_id=b'parking-sensor-'+binascii.hexlify(machine.unique_id())
                    attempt=MQTTClient(client_id,config['mqtt_host'],config.get('mqtt_port',1883),
                                       user=config.get('mqtt_user','siot').encode(),
                                       password=config.get('mqtt_password','').encode(),keepalive=20)
                    attempt.set_callback(incoming)
                    attempt.set_last_will(STATE_TOPIC,json.dumps({'type':'parking_presence','source':'parking_sensor',
                        'session':session,'status':'offline'}).encode(),retain=True,qos=0)
                    attempt.connect(timeout=3)
                    attempt.sock.settimeout(3)
                    attempt.subscribe(COMMAND_TOPIC,qos=0)
                    client=attempt;dirty=True;last_send=clock-5000
                    print('WiFi IP',wlan.ifconfig()[0],'; MQTT connected')
                except (OSError,ValueError,AssertionError,MQTTException) as exc:
                    if attempt:disconnect_socket(attempt)
                    print('MQTT reconnect',type(exc).__name__);reconnect_at=clock+3000
            if client:
                try:
                    client.check_msg()
                    due=dirty or requested[0] or clock-last_send>=5000
                    if due and clock-last_publish_attempt>=200:
                        last_publish_attempt=clock
                        sequence+=1
                        msg={'version':1,'type':'parking_state','source':'parking_sensor',
                             'session':session,'seq':sequence,'slots':dict(debounce.values)}
                        # Snapshot heartbeat provides recovery from dropped packets; QoS0 avoids indefinite PUBACK waits.
                        client.publish(STATE_TOPIC,json.dumps(msg).encode(),retain=False,qos=0)
                        dirty=False;requested[0]=False;last_send=clock
                        print('Parking snapshot',sequence,debounce.values)
                except (OSError,ValueError,AssertionError,MQTTException) as exc:
                    disconnect_socket(client);client=None;reconnect_at=clock+3000;dirty=True
                    print('MQTT disconnected',type(exc).__name__)
            time.sleep_ms(20)
    finally:
        if client:
            try:
                client.publish(STATE_TOPIC,json.dumps({'type':'parking_presence','source':'parking_sensor',
                    'session':session,'status':'offline'}).encode(),retain=True)
                client.disconnect()
            except Exception:disconnect_socket(client)


if __name__=='__main__':
    main()
