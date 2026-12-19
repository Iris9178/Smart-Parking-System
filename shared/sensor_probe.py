# 功能：RFID、超声波和舵机独立测试及MQTT同步。
# 接线：RFID I2C；超声波Trig=P21、Echo=P22；舵机=P23。
"""M10 sensor probe; RC522 read-only, legacy four-byte UID compatibility.
Protocol reference: labplus-cn/mpython port/builtins/modrfid.c (address 47)
and MFRC522 register protocol. No card memory writes or authentication.
"""
import json
import math
import queue
import subprocess
import threading
import time
import uuid

CONFIG = {"role": "sensor", "mqtt_host": "10.199.39.109", "mqtt_port": 1883,
          "mqtt_user": "siot", "mqtt_password": "", "rfid_address": 47,
          "servo_mode": "disabled", "servo_left": 60, "servo_right": 120,
          "servo_neutral": 90, "enable_plate": False, "camera_index": 0,
          "api_key": "", "secret_key": "", "audio_device": "default"}
STATE_TOPIC = "siot/parking_sensor_state"
ACK_TOPIC = "siot/parking_sensor_ack"


def valid_hello(message, kind):
    return (message.get("version") == 1 and message.get("type") == kind
            and all(isinstance(message.get(k), str) and len(message[k]) == 32
                    and all(c in "0123456789abcdef" for c in message[k])
                    for k in ("session", "token")))


def uid_number(data):
    if len(data) != 5 or data[0] ^ data[1] ^ data[2] ^ data[3] != data[4]:
        raise ValueError("UID校验失败")
    if data[0] == 0x88:
        raise ValueError("暂不支持长UID卡，请用原项目卡片")
    return str(int.from_bytes(bytes(data[:4]), "little"))


class RC522:
    def __init__(self, bus, address):
        self.bus, self.address = bus, address
        version = self.read(0x37)
        if version in (0, 255):
            raise IOError("RC522未响应，请检查I2C接线")
        self.write(0x01, 0x0f)
        time.sleep(0.05)
        for reg, value in [(0x2a, 0x8d), (0x2b, 0x3e), (0x2d, 30),
                           (0x2c, 0), (0x15, 0x40), (0x11, 0x3d)]:
            self.write(reg, value)
        self.write(0x14, self.read(0x14) | 3)

    def read(self, reg):
        return self.bus.readfrom_mem_restart_transmission(self.address, reg, 1)[0]

    def write(self, reg, value):
        self.bus.writeto(self.address, [reg, value])

    def exchange(self, data, bits=0):
        self.write(0x01, 0)
        self.write(0x04, 0x7f)
        self.write(0x0a, 0x80)
        self.write(0x0d, bits)
        for value in data:
            self.write(0x09, value)
        self.write(0x01, 0x0c)
        self.write(0x0d, bits | 0x80)
        deadline = time.monotonic() + 0.12
        try:
            while time.monotonic() < deadline:
                irq = self.read(0x04)
                if irq & 0x30:
                    if self.read(0x06) & 0x1b:
                        return None
                    count = self.read(0x0a)
                    if not 0 < count <= 16:
                        return None
                    return [self.read(0x09) for _ in range(count)]
                if irq & 1:
                    return None
                time.sleep(0.002)
            return None
        finally:
            self.write(0x0d, bits)
            self.write(0x01, 0)

    def scan(self):
        answer = self.exchange([0x26], 7)
        if answer is None or len(answer) != 2:
            return None
        serial = self.exchange([0x93, 0x20])
        return uid_number(serial) if serial else None


def network_addresses():
    """Read interface addresses, rather than mistaking USB/loopback for Wi-Fi."""
    try:
        result = subprocess.run(["ip", "-j", "-4", "addr", "show"],
                                capture_output=True, text=True, timeout=2, check=True)
        interfaces = json.loads(result.stdout)
        wifi, other = [], []
        for interface in interfaces:
            name = interface.get("ifname", "")
            for address in interface.get("addr_info", []):
                if address.get("scope") == "global":
                    value = address.get("local", "")
                    (wifi if name.startswith(("wl", "wlan")) else other).append(value)
        return ",".join(wifi) or "未获得地址", ",".join(other) or "--"
    except (OSError, ValueError, subprocess.SubprocessError):
        return "读取失败（查看网络设置）", "--"


def main():
    from unihiker import GUI
    from pinpong.board import Board, Pin, Servo, SR04_URM10, I2C
    from pinpong.extension.unihiker import button_a, button_b
    import paho.mqtt.client as mqtt

    Board().begin()
    sensor = CONFIG["role"] == "sensor"
    gui = GUI()
    gui.draw_text(x=6, y=5, text="入口综合测试" if sensor else "控制端综合测试", font_size=16)
    labels = [gui.draw_text(x=6, y=30+i*18, text="", font_size=9) for i in range(13 if CONFIG.get("enable_plate") else 11)]
    gui.draw_text(x=6, y=302, text="A/B:舵机  同按1秒退出" if sensor else "B:退出", font_size=9)
    ready, stop = threading.Event(), threading.Event()
    inbox = queue.Queue(maxsize=64)
    session = uuid.uuid4().hex
    state = {"uid": None, "distance_cm": None, "servo": "未启用",
             "rfid_status": "初始化", "sonar_status": "初始化"}
    lock = threading.Lock()
    net = {"status": "正在连接", "wifi": "读取中", "other": "--",
           "received": 0, "broker_ack": 0, "publish": "尚未发送", "token": ""}
    net_lock = threading.Lock()

    def network_update(**values):
        with net_lock:
            net.update(values)

    def address_worker():
        while not stop.is_set():
            wifi, other = network_addresses()
            network_update(wifi=wifi, other=other)
            stop.wait(5)

    threading.Thread(target=address_worker, daemon=True).start()

    def update(**values):
        with lock:
            state.update(values)

    client_args = {"client_id": "sensors-" + CONFIG["role"] + "-" + session[:8]}
    if hasattr(mqtt, "CallbackAPIVersion"):
        client_args["callback_api_version"] = mqtt.CallbackAPIVersion.VERSION1
    client = mqtt.Client(**client_args)
    client.username_pw_set(CONFIG["mqtt_user"], CONFIG["mqtt_password"])
    client.max_queued_messages_set(8)
    client.reconnect_delay_set(1, 10)

    def on_connect(c, u, flags, rc):
        print("MQTT CONNECT", rc, flush=True)
        ready.clear()
        if rc == 0:
            network_update(status="已连接，等待订阅")
            result, mid = c.subscribe(ACK_TOPIC if sensor else STATE_TOPIC, qos=1)
            if result != 0:
                network_update(status="订阅请求失败 rc=%s" % result)
        else:
            reasons = {1: "协议不支持", 2: "客户端ID拒绝", 3: "服务不可用",
                       4: "用户名或密码错误", 5: "未授权"}
            network_update(status="连接拒绝:%s" % reasons.get(rc, str(rc)))

    def on_subscribe(c, u, mid, qos):
        if qos and all(v != 128 for v in qos):
            ready.set()
            network_update(status="已连接且订阅成功", token=uuid.uuid4().hex)
        else:
            ready.clear()
            network_update(status="订阅被拒绝，检查主题权限")

    def on_connect_fail(c, u):
        network_update(status="无法连接:检查IP/1883/V2")
        print("MQTT CONNECT FAILED", CONFIG["mqtt_host"], CONFIG["mqtt_port"], flush=True)

    def on_publish(c, u, mid):
        with net_lock:
            net["broker_ack"] += 1

    def on_disconnect(c, u, rc):
        ready.clear()
        print("MQTT DISCONNECT", rc, flush=True)
        network_update(status="已断开 rc=%s，重连中" % rc, token="")

    def on_message(c, u, message):
        if message.retain or len(message.payload) > 4096:
            return
        try:
            with net_lock:
                net["received"] += 1
            value = json.loads(message.payload.decode())
            if isinstance(value, dict):
                inbox.put_nowait(value)
        except (ValueError, queue.Full):
            pass

    client.on_connect_fail, client.on_publish = on_connect_fail, on_publish
    client.on_connect, client.on_subscribe = on_connect, on_subscribe
    client.on_disconnect, client.on_message = on_disconnect, on_message
    client.connect_async(CONFIG["mqtt_host"], CONFIG["mqtt_port"], keepalive=30)
    client.loop_start()

    plate_runtime = None
    if CONFIG.get("enable_plate"):
        from plate_runtime import PlateRuntime
        plate_runtime = PlateRuntime(CONFIG, sensor, stop)
        if sensor:
            gui.add_button(x=6, y=268, w=225, h=30, text="拍照识别车牌",
                           onclick=plate_runtime.click.set)

    def publish_plate(value):
        topic = STATE_TOPIC if sensor else ACK_TOPIC
        result = client.publish(topic, json.dumps(value, ensure_ascii=False), qos=1, retain=False)
        print("PLATE", value.get("type"), "publish_rc", result.rc, flush=True)
        return result

    def hardware():
        reader = sonar = servo = None
        try:
            reader = RC522(I2C(), CONFIG["rfid_address"])
            update(rfid_status="等待刷卡")
        except Exception as exc:
            update(rfid_status="初始化失败:" + str(exc)[:40])
        try:
            sonar = SR04_URM10(Pin(Pin.P21), Pin(Pin.P22))
        except Exception as exc:
            update(sonar_status="初始化失败:" + str(exc)[:40])
        mode = CONFIG["servo_mode"]
        # Unknown model must not be driven automatically.
        if mode in ("positional", "continuous"):
            try:
                servo = Servo(Pin(Pin.P23))
                update(servo="等待A/B")
            except Exception as exc:
                update(servo="初始化失败:" + str(exc)[:40])
        previous = (False, False)
        last_poll = 0
        both_since = None
        try:
            while not stop.is_set():
                now = time.monotonic()
                a, b = bool(button_a.is_pressed()), bool(button_b.is_pressed())
                if a and b:
                    both_since = both_since or now
                    if now - both_since >= 1:
                        stop.set()
                else:
                    both_since = None
                if servo:
                    try:
                        if mode == "positional":
                            if a != b and ((a and not previous[0]) or (b and not previous[1])):
                                angle = CONFIG["servo_left"] if a else CONFIG["servo_right"]
                                servo.angle(angle)
                                update(servo="目标角度 %s°" % angle)
                        elif (a, b) != previous:
                            value = (CONFIG["servo_left"] if a else CONFIG["servo_right"]) if a != b else CONFIG["servo_neutral"]
                            servo.angle(value)
                            update(servo="A方向" if a and not b else "B方向" if b and not a else "停止指令")
                    except Exception as exc:
                        update(servo="控制失败:" + str(exc)[:40])
                previous = a, b
                if now - last_poll >= 0.3:
                    last_poll = now
                    if reader:
                        try:
                            uid = reader.scan()
                            update(rfid_status="检测到卡" if uid else "等待刷卡")
                            if uid:
                                update(uid=uid)
                        except Exception as exc:
                            update(rfid_status="读取失败:" + str(exc)[:40])
                    if sonar:
                        try:
                            distance = float(sonar.distance_cm())
                            valid = math.isfinite(distance) and 2 <= distance <= 400
                            update(distance_cm=round(distance, 1) if valid else None,
                                   sonar_status="正常" if valid else "无有效回波")
                        except Exception as exc:
                            update(distance_cm=None, sonar_status="读取失败:" + str(exc)[:40])
                stop.wait(0.03)
        finally:
            if servo:
                try:
                    if mode == "continuous":
                        servo.angle(CONFIG["servo_neutral"])
                    servo.detach()
                except Exception:
                    pass

    worker = threading.Thread(target=hardware, daemon=True) if sensor else None
    if worker:
        worker.start()
    sequence = 0
    last_send = last_receive = 0
    last_ack = 0
    active_token = ""
    last_hello_send = last_hello_reply = 0
    controller_seen_token = ""
    try:
        while not stop.is_set():
            now = time.monotonic()
            if not sensor and button_b.is_pressed():
                break
            with net_lock:
                connection_token = net["token"]
            if connection_token != active_token:
                active_token = connection_token
                last_hello_send = last_hello_reply = last_receive = 0
                controller_seen_token = ""
            if sensor and ready.is_set() and active_token and (not last_hello_send or now-last_hello_send >= 3):
                # Retry until the controller starts; periodic requests also detect its restart.
                hello = {"version": 1, "type": "hello", "session": session,
                         "token": active_token, "source": "sensor"}
                result = client.publish(STATE_TOPIC, json.dumps(hello), qos=1, retain=False)
                print("HELLO publish_rc", result.rc, flush=True)
                last_hello_send = now
            while not inbox.empty():
                msg = inbox.get_nowait()
                if plate_runtime and plate_runtime.receive(msg, publish_plate):
                    continue
                if sensor:
                    if (ready.is_set() and active_token and valid_hello(msg, "hello_ack")
                            and msg["session"] == session and msg["token"] == active_token
                            and msg.get("source") == "controller"):
                        last_hello_reply = now
                        print("CONTROLLER CONNECTION CONFIRMED", flush=True)
                        continue
                    if msg.get("session") == session and type(msg.get("seq")) is int and last_ack < msg["seq"] <= sequence:
                        last_ack = msg["seq"]
                        last_receive = now
                elif ready.is_set() and valid_hello(msg, "hello") and msg.get("source") == "sensor":
                    reply = {"version": 1, "type": "hello_ack", "source": "controller",
                             "session": msg["session"], "token": msg["token"]}
                    result = client.publish(ACK_TOPIC, json.dumps(reply), qos=1, retain=False)
                    if result.rc == 0:
                        controller_seen_token = msg["token"]
                        last_hello_reply = now
                    print("ENTRY HELLO received; reply_rc", result.rc, flush=True)
                elif msg.get("version") == 1 and isinstance(msg.get("session"), str) and type(msg.get("seq")) is int and isinstance(msg.get("state"), dict):
                    incoming = msg["state"]
                    if all(k in incoming for k in state):
                        with lock:
                            state.update({k: incoming[k] for k in state})
                        last_receive = now
                        reply = client.publish(ACK_TOPIC, json.dumps({"session": msg["session"], "seq": msg["seq"]}), qos=1, retain=False)
                        network_update(publish="回执提交 rc=%s" % reply.rc)
            if sensor and ready.is_set() and now - last_send >= 1:
                sequence += 1
                with lock:
                    payload = dict(state)
                result = client.publish(STATE_TOPIC, json.dumps({"version": 1, "session": session, "seq": sequence, "state": payload}, ensure_ascii=False), qos=1, retain=False)
                print("STATE", sequence, "publish_rc", result.rc, flush=True)
                network_update(publish="发送#%s rc=%s" % (sequence, result.rc))
                last_send = now
            if plate_runtime:
                plate_runtime.tick(ready.is_set(), publish_plate)
            with lock:
                view = dict(state)
            with net_lock:
                network = dict(net)
            hello_fresh = ready.is_set() and last_hello_reply and now-last_hello_reply < 8
            handshake_text = ("两板连接已确认" if sensor else "入口在线，已提交回复") if hello_fresh else ("等待控制端确认" if sensor else "等待入口连接请求")
            texts = ["WiFi IP: " + network["wifi"],
                     "其他IP: " + network["other"],
                     "服务器: %s:%s" % (CONFIG["mqtt_host"], CONFIG["mqtt_port"]),
                     "MQTT: " + network["status"],
                     ("同步正常 " if last_receive and now-last_receive < 5 else "等待回执/数据 ") + network["publish"],
                     handshake_text,
                     "最近卡号: " + str(view["uid"] or "--"),
                     "RFID: " + str(view["rfid_status"]),
                     "距离: " + (str(view["distance_cm"])+" cm" if view["distance_cm"] is not None else "--"),
                     "测距: " + str(view["sonar_status"]), "舵机: " + str(view["servo"])]
            if plate_runtime:
                texts.extend(["车牌: " + plate_runtime.plate, plate_runtime.status])
            for label, text in zip(labels, texts):
                label.config(text=text[:40])
            time.sleep(0.1)
    finally:
        stop.set()
        if worker:
            worker.join(timeout=2)
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
