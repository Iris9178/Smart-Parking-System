# 功能：车牌OCR（带车身SRGB估算）、语音与两板测试公共服务；speak支持入口欢迎/出口送别提示。
"""M10 two-board integration probe. No gate actuation. Run via generated Mind+ package."""
import base64
import collections
import colorsys
import io
import json
import queue
import re
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

# Packaging replaces only this configuration; tracked source contains no credentials.
CONFIG = {"role": "entry", "mqtt_host": "", "mqtt_port": 1883,
          "mqtt_user": "siot", "mqtt_password": "", "api_key": "", "secret_key": "",
          "camera_index": 0, "camera_width": 640, "camera_height": 480,
          "audio_device": "default"}
PLATE_TOPIC = "siot/parking_probe_plate"
ACK_TOPIC = "siot/parking_probe_ack"


def parse_plate(result):
    if not isinstance(result, dict):
        raise ValueError("识别响应格式错误")
    if "error_code" in result:
        raise ValueError("识别接口错误 %s" % result["error_code"])
    words = result.get("words_result")
    number = words.get("number") if isinstance(words, dict) else None
    if not isinstance(number, str) or not number.strip():
        raise ValueError("未识别到车牌，请调整后重试")
    number = number.strip().upper()
    if not re.fullmatch(r"[\u3400-\u9fffA-Z0-9]{5,12}", number):
        raise ValueError("车牌格式异常，请重试")
    return number


def vehicle_srgb(jpeg):
    """Estimate the vehicle body colour from the same frame sent to OCR.

    The Baidu licence-plate endpoint only returns the plate number/plate colour, so the
    car colour is sampled locally. Saturated pixels in the centre crop vote for a hue;
    neutral cars use the centre median. A neutral grey is returned if decoding fails,
    which keeps the caller's plate result usable even for an unusual/corrupt frame.
    """
    try:
        from PIL import Image
        with Image.open(io.BytesIO(jpeg)) as source:
            image = source.convert('RGB')
        width, height = image.size
        if width < 8 or height < 8:
            return '#9CA3AF'
        crop = image.crop((int(width * .22), int(height * .28),
                           max(int(width * .22) + 1, int(width * .78)),
                           max(int(height * .28) + 1, int(height * .92))))
        crop.thumbnail((48, 36), Image.BILINEAR)
        pixels = list(crop.get_flattened_data() if hasattr(crop, 'get_flattened_data') else crop.getdata())
        bins = [0.0] * 18
        samples = []
        for r, g, b in pixels:
            hue, sat, value = colorsys.rgb_to_hsv(r / 255.0, g / 255.0, b / 255.0)
            if sat >= .18 and .12 <= value <= .98:
                bucket = int(hue * 18) % 18
                bins[bucket] += sat
                samples.append((bucket, r, g, b))
        if samples:
            smooth = [bins[i] + .5 * (bins[(i - 1) % 18] + bins[(i + 1) % 18])
                      for i in range(18)]
            best = max(range(18), key=lambda i: smooth[i])
            keep = [sample for sample in samples if sample[0] in
                    (best, (best - 1) % 18, (best + 1) % 18)]
            if keep:
                channels = [sorted(sample[channel] for sample in keep)[len(keep) // 2]
                            for channel in (1, 2, 3)]
                return '#%02X%02X%02X' % tuple(channels)
        # Neutral cars (white / silver / grey / black) have little saturation.
        inside = crop.crop((crop.width // 4, crop.height // 4,
                            max(crop.width // 4 + 1, crop.width * 3 // 4),
                            max(crop.height // 4 + 1, crop.height * 3 // 4)))
        inside_pixels = inside.get_flattened_data() if hasattr(inside, 'get_flattened_data') else inside.getdata()
        channels = [sorted(pixel[channel] for pixel in inside_pixels)[
            (inside.width * inside.height) // 2] for channel in range(3)]
        return '#%02X%02X%02X' % tuple(channels)
    except Exception:
        return '#9CA3AF'


def valid_event(data):
    return (isinstance(data, dict) and data.get("version") == 1
            and data.get("source") == "entry"
            and isinstance(data.get("id"), str)
            and re.fullmatch(r"[0-9a-f]{32}", data["id"]) is not None
            and isinstance(data.get("plate"), str)
            and re.fullmatch(r"[\u3400-\u9fffA-Z0-9]{5,12}", data["plate"]) is not None)


class RecentEvents:
    """Bounded, process-local duplicate cache. Playback is never repeated for a cached ID."""
    def __init__(self, limit=128):
        self.limit = limit
        self.items = collections.OrderedDict()

    def put(self, event_id, status, detail=""):
        self.items[event_id] = {"id": event_id, "status": status, "detail": detail}
        self.items.move_to_end(event_id)
        while len(self.items) > self.limit:
            self.items.popitem(last=False)
        return self.items[event_id]


class Baidu:
    def __init__(self, config, stop=None):
        self.config, self.token, self.expires = config, None, 0
        self.stop = stop if stop is not None else threading.Event()

    @staticmethod
    def post(url, fields):
        request = urllib.request.Request(url, urllib.parse.urlencode(fields).encode(),
                                         {"Content-Type": "application/x-www-form-urlencoded"})
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            # Never propagate URLs containing tokens into logs/UI.
            raise ValueError("百度 HTTP 错误 %s" % exc.code) from None
        except (OSError, urllib.error.URLError):
            raise ValueError("百度网络连接失败或超时") from None

    def access_token(self):
        if self.token and time.monotonic() < self.expires:
            return self.token
        if not self.config["api_key"] or not self.config["secret_key"]:
            raise ValueError("请填写百度凭据")
        result = json.loads(self.post("https://aip.baidubce.com/oauth/2.0/token", {
            "grant_type": "client_credentials", "client_id": self.config["api_key"],
            "client_secret": self.config["secret_key"]}))
        if not result.get("access_token"):
            raise ValueError("百度鉴权失败，请核对配对密钥")
        self.token = result["access_token"]
        self.expires = time.monotonic() + max(0, int(result.get("expires_in", 60)) - 60)
        return self.token

    def _recognize(self, jpeg):
        url = "https://aip.baidubce.com/rest/2.0/ocr/v1/license_plate?access_token="
        result = json.loads(self.post(url + urllib.parse.quote(self.access_token(), safe=""),
                                    {"image": base64.b64encode(jpeg).decode()}))
        return parse_plate(result)

    def recognize(self, jpeg):
        return self._recognize(jpeg)

    def recognize_details(self, jpeg):
        """Return {'plate': plate, 'srgb': '#RRGGBB'} for the shared OCR call."""
        return {"plate": self._recognize(jpeg), "srgb": vehicle_srgb(jpeg)}

    def speak(self, plate, greeting="欢迎光临"):
        self.say(greeting + "，车牌，" + "，".join(plate), volume=7)

    def say(self, text, volume=15, speed=5):
        """Synthesize and play one announcement; volume is Baidu TTS vol (0-15)."""
        raw = self.post("https://tsn.baidu.com/text2audio", {
            "tok": self.access_token(), "tex": text,
            "cuid": "smart-parking-controller", "ctp": 1, "lan": "zh", "aue": 6,
            "per": 0, "spd": max(0, min(15, int(speed))), "vol": max(0, min(15, int(volume)))})
        if not (raw.startswith(b"RIFF") and raw[8:12] == b"WAVE"):
            try:
                code = json.loads(raw).get("err_no", "unknown")
            except (ValueError, UnicodeError):
                code = "invalid_audio"
            raise ValueError("语音合成错误 %s" % code)
        # aplay avoids Audio() opening capture hardware unnecessarily.
        with tempfile.TemporaryDirectory(prefix="parking-audio-") as directory:
            wav = Path(directory) / "plate.wav"
            wav.write_bytes(raw)
            device = self.config.get("audio_device", "default")
            try:
                if self.stop.is_set():
                    return
                process = subprocess.Popen(["aplay", "-q", "-D", device, str(wav)],
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                try:
                    deadline = time.monotonic() + 30
                    while process.poll() is None:
                        if self.stop.wait(.1):
                            return
                        if time.monotonic() >= deadline:
                            raise ValueError("音频播放超时")
                    result = process
                finally:
                    if process.poll() is None:
                        process.terminate()
                        try:
                            process.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait()
            except FileNotFoundError:
                raise ValueError("缺少 aplay，请安装 alsa-utils") from None
            except subprocess.TimeoutExpired:
                raise ValueError("音频播放超时") from None
            if result.returncode:
                raise ValueError("播放失败，请检查音箱及 audio_device")


def local_ip():
    try:
        values = subprocess.check_output(["hostname", "-I"], timeout=2).decode().split()
        return " ".join(values) or "未取得IP"
    except Exception:
        return socket.gethostname()


def main():
    from unihiker import GUI
    import paho.mqtt.client as mqtt
    from pinpong.board import Board
    from pinpong.extension.unihiker import button_a, button_b

    config = dict(CONFIG)
    role = config["role"]
    if role not in ("entry", "controller"):
        raise ValueError("role must be entry or controller")
    Board().begin()
    gui = GUI()
    gui.clear()
    gui.draw_text(text="入口识别测试" if role == "entry" else "控制端播报测试",
                  x=8, y=4, font_size=15, color="#155E75")
    net = gui.draw_text(text="MQTT 未连接", x=8, y=32, font_size=10)
    status = gui.draw_text(text="正在初始化", x=8, y=54, font_size=11)
    status.config(w=224)
    plate_label = gui.draw_text(text="等待车牌", x=8, y=100, font_size=20)
    detail = gui.draw_text(text="", x=8, y=132, font_size=10)
    detail.config(w=224)
    gui.draw_text(text="A:拍照  B:退出" if role == "entry" else "B:退出",
                  x=8, y=292, font_size=11)
    ip_label = gui.draw_text(text="IP: " + local_ip(), x=8, y=274, font_size=8)
    ip_label.config(w=224)
    events = queue.Queue(maxsize=128)
    jobs = queue.Queue(maxsize=1)
    stop = threading.Event()
    connected = threading.Event()
    service = Baidu(config, stop)
    recent = RecentEvents()

    def emit(item):
        try:
            events.put_nowait(item)
        except queue.Full:
            pass

    def worker():
        while not stop.is_set():
            try:
                kind, value = jobs.get(timeout=.2)
            except queue.Empty:
                continue
            try:
                result = service.recognize(value) if kind == "ocr" else service.speak(value["plate"])
                emit(("recognized", result) if kind == "ocr" else ("spoken", value["id"]))
            except Exception as exc:
                message = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
                emit(("failed", (kind, value["id"] if kind == "speech" else None, message)))
            finally:
                jobs.task_done()

    threading.Thread(target=worker, daemon=True).start()
    kwargs = {"client_id": "parking-probe-" + role + "-" + uuid.uuid4().hex[:8]}
    if hasattr(mqtt, "CallbackAPIVersion"):
        kwargs["callback_api_version"] = mqtt.CallbackAPIVersion.VERSION1
    client = mqtt.Client(**kwargs)
    client.username_pw_set(config["mqtt_user"], config["mqtt_password"])
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.max_queued_messages_set(16)

    def trace(event, *values):
        print("[MQTT][%s]" % role, event, *values, flush=True)

    def publish(topic, payload):
        info = client.publish(topic, json.dumps(payload), qos=1, retain=False)
        trace("PUBLISH", "topic=" + topic, "id=" + str(payload.get("id", "")),
              "mid=" + str(info.mid), "rc=" + str(info.rc))
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            emit(("network", "发送未成功，代码 %s" % info.rc))
        return info

    def on_publish(c, userdata, mid):
        trace("PUBACK", "mid=" + str(mid), "broker acknowledged; not a controller receipt")

    def on_connect_fail(c, userdata):
        trace("CONNECT_FAIL", config["mqtt_host"], config["mqtt_port"])
        emit(("network", "无法连接服务，请检查 IP/端口"))

    def on_connect(c, userdata, flags, rc):
        trace("CONNECT", config["mqtt_host"], config["mqtt_port"], "rc=" + str(rc))
        connected.clear()
        if rc == 0:
            # Mark ready only after SUBACK so initial results are not lost.
            topic = ACK_TOPIC if role == "entry" else PLATE_TOPIC
            result, mid = c.subscribe(topic, qos=1)
            trace("SUBSCRIBE", topic, "mid=" + str(mid), "rc=" + str(result))
        else:
            emit(("network", "连接失败，代码 %s" % rc))

    def on_subscribe(c, userdata, mid, granted_qos):
        trace("SUBACK", "mid=" + str(mid), "qos=" + str(granted_qos))
        if any(q == 128 for q in granted_qos):
            emit(("network", "订阅被拒绝，请检查主题权限"))
        else:
            connected.set()
            emit(("network", "MQTT 已连接"))

    def on_disconnect(c, userdata, rc):
        trace("DISCONNECT", "rc=" + str(rc))
        connected.clear()
        emit(("network", "MQTT 断开，自动重连中"))

    def on_message(c, userdata, message):
        trace("RECEIVE", message.topic, "bytes=" + str(len(message.payload)), "retained=" + str(message.retain))
        if message.retain or len(message.payload) > 4096:
            return
        try:
            payload = json.loads(message.payload)
            if isinstance(payload, dict):
                emit(("message", payload))
        except (ValueError, UnicodeError):
            trace("INVALID_JSON", message.topic)

    client.on_publish = on_publish
    client.on_connect_fail = on_connect_fail
    client.on_connect, client.on_subscribe = on_connect, on_subscribe
    client.on_disconnect, client.on_message = on_disconnect, on_message
    trace("START", "host=" + config["mqtt_host"], "port=" + str(config["mqtt_port"]))
    if config["mqtt_host"]:
        client.connect_async(config["mqtt_host"], config["mqtt_port"], 30)
        client.loop_start()
    else:
        net.config(text="请先填写控制端 mqtt_host")
    cap = None
    frame = None
    preview = None
    preview_image = None
    next_camera = next_preview = 0
    pending = None
    busy = False
    last_a = False
    status.config(text="按 A 拍照" if role == "entry" else "等待入口发送结果")
    try:
        if role == "entry":
            import cv2
            from PIL import Image
        while not stop.is_set():
            now = time.monotonic()
            if button_b.is_pressed():
                break
            if role == "entry":
                if cap is None and now >= next_camera:
                    cap = cv2.VideoCapture(config["camera_index"])
                    cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*"MJPG"))
                    cap.set(cv2.CAP_PROP_FRAME_WIDTH, config["camera_width"])
                    cap.set(cv2.CAP_PROP_FRAME_HEIGHT, config["camera_height"])
                    cap.set(cv2.CAP_PROP_FPS, 15)
                    cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
                    if not cap.isOpened():
                        cap.release()
                        cap = None
                        next_camera = now + 3
                        detail.config(text="摄像头未打开，3秒后重试")
                if cap is not None:
                    ok, frame = cap.read()
                    if not ok:
                        frame = None
                        cap.release()
                        cap = None
                        next_camera = now + 3
                        detail.config(text="读取失败，正在重试摄像头")
                    elif now >= next_preview:
                        # Preview only: full-resolution frame remains available for OCR.
                        h, w = frame.shape[:2]
                        preview_image = Image.fromarray(cv2.cvtColor(
                            cv2.resize(frame, (min(224, int(w * 96 / h)), 96)), cv2.COLOR_BGR2RGB))
                        if preview is None:
                            preview = gui.draw_image(image=preview_image, x=8, y=174)
                        else:
                            preview.config(image=preview_image)
                        next_preview = now + .2
                pressed = bool(button_a.is_pressed())
                if pressed and not last_a and not busy and pending is None:
                    if not connected.is_set():
                        status.config(text="请先连接控制端 MQTT")
                    elif frame is None:
                        status.config(text="没有可用画面")
                    else:
                        ok, encoded = cv2.imencode('.jpg', frame)
                        if ok:
                            busy = True
                            jobs.put_nowait(("ocr", encoded.tobytes()))
                            status.config(text="正在识别，请稍候")
                            detail.config(text="")
                last_a = pressed
            for _ in range(32):
                try:
                    kind, value = events.get_nowait()
                except queue.Empty:
                    break
                if kind == "network":
                    net.config(text=value)
                elif kind == "recognized":
                    busy = False
                    plate_label.config(text=value)
                    event = {"version": 1, "source": "entry", "id": uuid.uuid4().hex, "plate": value}
                    pending = {"event": event, "started": now, "last_sent": 0}
                    status.config(text="识别成功，等待控制端确认")
                elif kind == "message" and role == "entry":
                    if pending and value.get("id") == pending["event"]["id"]:
                        state = value.get("status")
                        if state == "received":
                            status.config(text="控制端已收到，正在播报")
                        elif state in ("played", "failed"):
                            status.config(text="同步及播报完成" if state == "played" else "控制端处理失败")
                            detail.config(text=str(value.get("detail", ""))[:80])
                            pending = None
                elif kind == "message" and role == "controller" and not valid_event(value):
                    trace("REJECTED_PAYLOAD", "schema does not match this test program")
                    detail.config(text="收到消息但格式不符，请使用配套入口程序")
                elif kind == "message" and role == "controller" and valid_event(value):
                    event_id = value["id"]
                    if event_id in recent.items:
                        ack = recent.items[event_id]
                    elif busy:
                        ack = recent.put(event_id, "failed", "控制端忙，请稍后重试")
                    else:
                        busy = True
                        plate_label.config(text=value["plate"])
                        status.config(text="收到车牌，正在合成及播放")
                        detail.config(text="")
                        ack = recent.put(event_id, "received")
                        jobs.put_nowait(("speech", value))
                    publish(ACK_TOPIC, ack)
                elif kind == "spoken":
                    busy = False
                    ack = recent.put(value, "played")
                    publish(ACK_TOPIC, ack)
                    status.config(text="播放命令完成，请确认已听到")
                elif kind == "failed":
                    busy = False
                    operation, event_id, reason = value
                    status.config(text="识别失败" if operation == "ocr" else "播报失败")
                    detail.config(text=reason[:80])
                    if event_id:
                        ack = recent.put(event_id, "failed", reason[:80])
                        publish(ACK_TOPIC, ack)
            if pending:
                if now - pending["started"] > 75:
                    pending = None
                    status.config(text="等待确认超时，可按 A 重试")
                elif connected.is_set() and now - pending["last_sent"] >= 5:
                    publish(PLATE_TOPIC, pending["event"])
                    pending["last_sent"] = now
            time.sleep(.03)
    finally:
        stop.set()
        if cap is not None:
            cap.release()
        client.disconnect()
        client.loop_stop()
        status.config(text="程序已停止")


if __name__ == "__main__":
    main()
