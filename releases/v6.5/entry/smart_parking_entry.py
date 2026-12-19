# -*- coding: utf-8 -*-
# V6.5 现场增强：管理员可清除在场车辆、强制抬/落杆；OCR 区分接口异常与车牌不正确。
# 程序：入口端
# 主要功能：车辆检测、预览识别、刷卡抬杆和离车落杆；入口/出口按本文件role独立运行，空闲显示车位图，入口有引导；支持管理端手动放行。
# 运行环境：行空板M10、Mind+ Python、SIoT V2、MQTT1883。
# 配置：搜索 CONFIG =；综合版出入口默认自动发现，管理端用127.0.0.1。
# 接线：入口/出口RFID I2C、Trig P21、Echo P22、舵机P23、USB相机；控制端接音箱。
# 连接通知与小分片照片使用parking_sensor_state；异常离线检测有延迟。
# 控制端无需入口传感器；入口不等待控制端，管理端手动放行仅对仍在识别区的同一辆车有效；落杆后上报入库事件。
# 百度识别/语音需要互联网。停止使用Mind+或Home。导出含密钥，禁止公开上传。

import base64

import collections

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

OCR_PLATE_ERROR = "车牌不正确，请检查"
OCR_API_ERROR = "识别接口异常，请检查"
OCR_RETRY_ERROR = "识别失败，请重试"
RECOGNITION_ERROR_PREFIXES = (OCR_PLATE_ERROR, OCR_API_ERROR, "识别失败")
PLATE_PROVINCES = "京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼"
PLATE_PATTERN = re.compile(r"^[" + PLATE_PROVINCES + r"][A-Z][A-HJ-NP-Z0-9]{5,6}$")


class PlateValueError(ValueError):
    """百度接口已响应，但返回的车牌号不符合车牌格式。"""


class OcrInterfaceError(ValueError):
    """请求、鉴权或解析百度 OCR 接口响应失败。"""


def ocr_problem_message(exc):
    if isinstance(exc, PlateValueError):
        return OCR_PLATE_ERROR
    if isinstance(exc, OcrInterfaceError):
        return OCR_API_ERROR
    return OCR_RETRY_ERROR


def parse_plate(result):
    if not isinstance(result, dict):
        raise OcrInterfaceError("车牌识别响应格式错误")
    if "error_code" in result:
        raise OcrInterfaceError("车牌识别接口错误 %s" % result["error_code"])
    words = result.get("words_result")
    number = words.get("number") if isinstance(words, dict) else None
    if not isinstance(number, str) or not number.strip():
        raise PlateValueError(OCR_PLATE_ERROR)
    number = re.sub(r"[\s·.\-_]+", "", number.strip().upper())
    if not PLATE_PATTERN.fullmatch(number):
        raise PlateValueError(OCR_PLATE_ERROR)
    return number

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
            raise OcrInterfaceError("百度 HTTP 错误 %s" % exc.code) from None
        except (OSError, urllib.error.URLError):
            raise OcrInterfaceError("百度网络连接失败或超时") from None

    def access_token(self):
        if self.token and time.monotonic() < self.expires:
            return self.token
        if not self.config["api_key"] or not self.config["secret_key"]:
            raise OcrInterfaceError("请填写百度凭据")
        try:
            result = json.loads(self.post("https://aip.baidubce.com/oauth/2.0/token", {
                "grant_type": "client_credentials", "client_id": self.config["api_key"],
                "client_secret": self.config["secret_key"]}))
        except OcrInterfaceError:
            raise
        except (ValueError, UnicodeError):
            raise OcrInterfaceError("百度鉴权返回异常") from None
        if not isinstance(result, dict) or not result.get("access_token"):
            raise OcrInterfaceError("百度鉴权失败，请核对配对密钥")
        self.token = result["access_token"]
        self.expires = time.monotonic() + max(0, int(result.get("expires_in", 60)) - 60)
        return self.token

    def recognize(self, jpeg):
        url = "https://aip.baidubce.com/rest/2.0/ocr/v1/license_plate?access_token="
        try:
            result = json.loads(self.post(url + urllib.parse.quote(self.access_token(), safe=""),
                                        {"image": base64.b64encode(jpeg).decode()}))
        except OcrInterfaceError:
            raise
        except (ValueError, UnicodeError):
            raise OcrInterfaceError("百度车牌接口返回异常") from None
        return parse_plate(result)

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

"""M10 gate memory: keep one confirmed address for the configured hotspot."""
import ipaddress
import json
import os
from pathlib import Path

PRIVATE_LANS = tuple(ipaddress.IPv4Network(cidr) for cidr in
                     ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16'))


def lan_address(host):
    if not isinstance(host, str):
        return False
    try:
        address = ipaddress.IPv4Address(host)
    except ValueError:
        return False
    return any(address in net for net in PRIVATE_LANS)


class BrokerMemory:
    def __init__(self, config, root='/root/smart-parking'):
        self.path = Path(root) / ('mqtt-%s.json' % config['role'])
        self.ssid = config.get('wifi_ssid', '')
        self.port = config['mqtt_port']

    def load(self):
        try:
            data = json.loads(self.path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return ''
        if (isinstance(data, dict) and data.get('ssid') == self.ssid
                and data.get('port') == self.port and lan_address(data.get('ip'))):
            return data['ip']
        return ''

    def confirm(self, host, port, qos):
        # The main subscription must be granted. A TCP connection or a beacon alone is insufficient.
        if not qos or qos[0] not in (0, 1, 2) or port != self.port or not lan_address(host):
            return False
        if self.load() == host:
            return True
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix('.tmp')
        with tmp.open('w', encoding='utf-8') as stream:
            json.dump(dict(ip=host, port=port, ssid=self.ssid), stream)
            stream.flush()
            os.fsync(stream.fileno())
        tmp.replace(self.path)
        return True

"""Background Wi-Fi connection and status for the two M10 gates."""
import os
import subprocess
import time
from pathlib import Path


def wifi_command(*args, timeout=4):
    try:
        result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                env=dict(os.environ, LC_ALL='C'), timeout=timeout)
        if result.returncode == 0:
            return result.stdout.decode('utf-8', 'replace').strip()
    except (OSError, subprocess.TimeoutExpired):
        pass
    return None


def gate_link(interface):
    # Read the association, not the saved profile name or the USB interface.
    ssid = wifi_command('iwgetid', interface, '-r')
    if not ssid:
        rows = wifi_command('nmcli', '-t', '-e', 'no', '-f', 'ACTIVE,SSID',
                            'dev', 'wifi', 'list', 'ifname', interface, '--rescan', 'no')
        ssid = next((s[4:] for s in (rows or '').splitlines() if s.startswith('yes:')), '')
    if not ssid:
        link = wifi_command('iw', 'dev', interface, 'link') or ''
        ssid = next((s.strip()[5:].strip() for s in link.splitlines()
                     if s.strip().startswith('SSID:')), '')
    if not ssid:
        return '', ''
    output = wifi_command('ip', '-o', '-4', 'addr', 'show', 'dev', interface, 'scope', 'global')
    for line in (output or '').splitlines():
        fields = line.split()
        if len(fields) > 3 and fields[2] == 'inet':
            return ssid, fields[3].split('/')[0]
    return ssid, ''


def monitor_gate_wifi(config, network, stop, log):
    target = config.get('wifi_ssid')
    password = config.get('wifi_password')
    next_try = 0
    previous = None
    while not stop.is_set():
        interface = next((p.name for p in Path('/sys/class/net').glob('wl*')), 'wlan0')
        ssid, ip = gate_link(interface)
        network['gate_link'] = (ssid, ip)
        if previous != (ssid, ip):
            log('WIFI interface=%s target_connected=%s ip=%s' % (interface, ssid == target, ip or '--'))
            previous = (ssid, ip)
        now = time.monotonic()
        if ssid == target and ip:
            next_try = 0
        elif target and password and now >= next_try:
            if ssid == target and not next_try:
                next_try = now + 12  # allow DHCP to complete
            else:
                wifi_command('nmcli', 'radio', 'wifi', 'on')
                result = wifi_command('nmcli', '-w', '15', 'dev', 'wifi', 'connect', target,
                                      'password', password, 'ifname', interface, timeout=20)
                if result is None:
                    log('WIFI connection failed; check NetworkManager and hotspot')
                next_try = time.monotonic() + 15
        stop.wait(2)


def gate_network_text(link, connected):
    """Return the wireless IP label and the independent MQTT indicator color."""
    ip = link[1]
    return 'IP：' + (ip or '未连接'), '#16A34A' if ip and connected else '#DC2626'

"""手机演示。管理端 HTTP 线程等待响应，出入口主循环授权，硬件线程独占外设。"""
import hashlib
import hmac
import json
import queue
import threading
import time
import uuid

DEMO_ACTIONS = ('start', 'end', 'status', 'frame', 'read', 'poll_card', 'open', 'close', 'angle', 'watch', 'ocr')


class DemoWire:
    def __init__(self, key, send):
        self.key = key.encode()
        self.send = send

    def sign(self, value):
        data = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
        return hmac.new(self.key, data, hashlib.sha256).hexdigest()

    def emit(self, **value):
        value['type'] = 'phone_demo'
        return self.send(dict(value, mac=self.sign(value)))

    def verify(self, value):
        mac = value.get('mac')
        return bool(self.key and isinstance(mac, str) and mac.isascii() and
                    hmac.compare_digest(mac, self.sign({k:v for k,v in value.items() if k!='mac'})))


class DemoBridge(DemoWire):
    def __init__(self, key, send):
        super().__init__(key, send)
        self.heartbeat = {}
        self.offers = {}
        self.lock = threading.Lock()
        self.current = None

    def receive(self, value):
        current = self.current
        if current and (value.get('target'), value.get('id')) == current[:2] and self.verify(value):
            try:
                current[2].put_nowait(value)
            except queue.Full:
                pass

    def observe(self, target, version, request_id=None, offer=None):
        now = time.monotonic()
        self.heartbeat[target] = (now, version)
        if (isinstance(offer,dict) and offer.get('target')==target and request_id
                and offer.get('poll')==request_id and self.verify(offer)):
            self.offers[target] = (now,offer['ticket'])


    def timeout_reason(self, target):
        name = '入口端' if target=='entry' else '出口端'
        stamp, version = self.heartbeat.get(target, (None,None))
        if stamp is None or time.monotonic()-stamp>5:
            return name+'未收到近期心跳，请检查该板的 MQTT 连接'
        if version=='5.1':
            return name+'仍运行 V5.1，V6.5 演示握手失败，请更新该板和自启动文件'
        if version!='6.5':
            return name+'在线，但未报告 V6.5 演示支持，请检查该板运行的程序和自启动文件'
        return name+'在线，握手失败，请核对三端是否来自同一套安装包'

    def request(self, target, action, angle=None):
        if action=='angle' and (type(angle) is not int or not 60<=angle<=160):
            return 400, {'error':'角度范围为 60–160°'}
        if target not in ('entry','exit') or action not in DEMO_ACTIONS:
            return 400, {'error':'无效操作'}
        if not self.lock.acquire(False):
            return 409, {'error':'上一个操作尚未完成'}
        try:
            # Retry only the challenge. Never repeat a movement on a missing receipt.
            offer = self.offers.pop(target,None)
            for attempt in range(2):
                ident = uuid.uuid4().hex
                replies = queue.Queue(80)
                self.current = (target, ident, replies)
                if offer and time.monotonic()-offer[0]<2.5:
                    ticket = offer[1]
                    break
                if not self.emit(target=target, id=ident, action='hello'):
                    return 503, {'error':'管理端 MQTT 未连接或发送队列已满'}
                try:
                    ticket = replies.get(timeout=2.5).get('ticket')
                    break
                except queue.Empty:
                    if attempt:
                        return 504, {'error':self.timeout_reason(target)}
            params = dict(angle=angle) if action=='angle' else {}
            if not ticket or not self.emit(target=target, id=ident, action=action, ticket=ticket, **params):
                return 503, {'error':'未能发送指令'}
            deadline = time.monotonic()+(48 if action=='ocr' else 8)
            pieces = {}
            while True:
                reply = replies.get(timeout=max(0,deadline-time.monotonic()))
                if 'result' in reply:
                    return 200, reply['result']
                if 'part' in reply:
                    pieces[reply['index']] = reply['part']
                    if len(pieces)==reply['total']:
                        return 200, {'image':''.join(pieces[i] for i in range(len(pieces)))}
        except queue.Empty:
            return 504, {'error':'握手成功，操作回执超时，请查看设备实际状态，未重发操作'}
        finally:
            self.current = None
            self.lock.release()


class DemoGate(DemoWire):
    def __init__(self, key, send, device):
        super().__init__(key,send)
        self.device = device
        self.offers = {}
        self.ticket = None
        self.until = 0
        self.jobs = queue.Queue(1)
        self.pending = None
        self.capture = None

    def active(self):
        return time.monotonic() < self.until

    def monitoring(self):
        return self.capture is not None and self.capture[2]=='watch'

    def answer(self, ident, **result):
        self.emit(target=self.device,id=ident,result=result)

    def offer(self, request_id):
        # Bind one short-lived challenge to each routine management poll.
        now = time.monotonic()
        nonce = uuid.uuid4().hex
        self.offers = {k:t for k,t in list(self.offers.items())[-2:] if t>now}
        self.offers[nonce] = now+5
        data = dict(target=self.device,poll=request_id,ticket=nonce)
        return dict(data,mac=self.sign(data))

    def handle(self, msg, idle, distance):
        if msg.get('target')!=self.device or not self.verify(msg):
            return
        ident,action = msg['id'],msg['action']
        now = time.monotonic()
        if action=='hello':
            if self.ticket and self.ticket[0]==ident and now<self.ticket[2]:
                return self.emit(target=self.device,id=ident,ticket=self.ticket[1])
            nonce = uuid.uuid4().hex
            self.ticket = (ident,nonce,now+3)
            self.emit(target=self.device,id=ident,ticket=nonce)
            return
        token = msg.get('ticket')
        if self.ticket and self.ticket[:2]==(ident,token) and now<self.ticket[2]:
            self.ticket = None
        elif not isinstance(token,str) or self.offers.pop(token,0)<=now:
            return
        if self.pending or self.capture:
            return self.answer(ident,error='设备忙，请稍后操作')
        if action=='end':
            self.until = 0
            return self.answer(ident,message='已恢复停车流程')
        if action=='watch':
            self.capture = (ident,now+3,action)
            return
        if action=='angle' and (type(msg.get('angle')) is not int or not 60<=msg['angle']<=160):
            return self.answer(ident,error='角度超出已配置行程')
        if action=='start':
            if not idle:
                return self.answer(ident,error='请先完成当前车辆流程，清空识别区')
        elif not self.active() or action not in DEMO_ACTIONS:
            return self.answer(ident,error='请先进入演示模式')
        self.until = now+30
        if action in ('frame','ocr'):
            self.capture = (ident,now+3,action)
        elif action in ('read','poll_card','open','close','angle'):
            self.pending = ident
            self.jobs.put_nowait((ident, action, now+3, msg.get('angle')))
        else:
            self.answer(ident,message='演示中，30 秒无操作自动退出',distance=distance)

    def tick(self, cam, encode, connected, recognize=None):
        if not connected:
            self.ticket = None
            self.offers.clear()
            self.until = 0
        if not connected or (not self.active() and not self.monitoring()):
            self.capture = None
            return
        if not self.capture:
            return
        ident,deadline,action = self.capture
        frame, error = cam.snapshot()
        now = time.monotonic()
        if now>=deadline:
            self.capture = None
            return self.answer(ident,error='摄像头无新画面，请检查 USB 相机')
        if frame and (action=='watch' or frame[0]=='demo') and now-frame[1]<.6:
            self.capture = None
            def transfer():
                try:
                    if action=='ocr':
                        self.answer(ident,plate=recognize(frame[2]),message='识别完成，未触发放行')
                        return
                    image = encode(frame[2])
                    if not image:
                        return self.answer(ident,error='画面编码失败')
                    parts = [image[i:i+1000] for i in range(0,len(image),1000)]
                    for i,part in enumerate(parts):
                        if action!='watch' and not self.active():
                            break
                        if not self.emit(target=self.device,id=ident,index=i,total=len(parts),part=part):
                            self.answer(ident,error='传输繁忙，请稍后重试')
                            break
                        if i+1<len(parts):time.sleep(.055)
                except Exception as exc:
                    self.answer(ident,error=(ocr_problem_message(exc) if action=='ocr' else '画面传输失败 ('+type(exc).__name__+')'))
                finally:
                    self.pending = None
            self.pending = ident
            threading.Thread(target=transfer,daemon=True).start()

    def hardware(self, distance, make_servo, scan, stop, config):
        try:
            ident,action,deadline,angle = self.jobs.get_nowait()
        except queue.Empty:
            return
        try:
            if not self.active() or time.monotonic()>=deadline or stop.is_set():
                return self.answer(ident,error='操作已过期')
            if action=='poll_card':
                uid = scan()
                return self.answer(ident,uid=str(uid) if uid else '',distance=distance)
            if action=='read':
                end = time.monotonic()+5
                while self.active() and not stop.is_set() and time.monotonic()<end:
                    uid = scan()
                    if uid:
                        return self.answer(ident,message='读卡成功',uid=str(uid))
                    stop.wait(.15)
                return self.answer(ident,error='未读到卡，请贴近后重试')
            if distance is None or distance<10:
                return self.answer(ident,error='测距无效或小于 10 cm，未驱动舵机')
            if action!='angle':
                angle = config['gate_open_angle' if action=='open' else 'gate_closed_angle']
            low,high = sorted((config['gate_open_angle'],config['gate_closed_angle']))
            if type(angle) is not int or not low<=angle<=high:
                return self.answer(ident,error='角度超出闸杆行程')
            servo = make_servo()
            try:
                servo.angle(angle)
                stop.wait(1.5)
            finally:
                servo.detach()
            self.answer(ident,message='P23 已发 %s° 指令，请观察实际位置' % angle)
        except Exception as exc:
            self.answer(ident,error='硬件异常 '+type(exc).__name__)
        finally:
            self.pending = None

# 功能：管理实时迎宾/识别/登记/入库流程，入库3秒复位；重组照片并监测入口出口状态。
# 环境：Python3标准库；供行空板综合流程及离线测试复用。
import base64
import hashlib
import time
import collections

class Dashboard:
    ranks={'plate':1,'card':2,'servo':3,'parked':4,'exited':4}
    def __init__(self,direction='entry',reset_delay=3):
        self.direction=direction;self.reset_delay=reset_delay;self.leaving=False;self.member=False
        self.visit=None;self.rank=0;self.plate='--';self.card='待刷卡';self.gate='待放行'
        self.status='欢迎光临';self.reset_at=None;self.completed=collections.deque(maxlen=128)
    def apply(self,event,now):
        if event.get('source',self.direction)!=self.direction:return False
        stage='plate' if event.get('type')=='plate' else event.get('stage')
        visit=event.get('id') if stage=='plate' else event.get('visit')
        if not isinstance(visit,str) or stage not in self.ranks or visit in self.completed:
            return False
        if visit != self.visit:
            if self.visit:self.completed.append(self.visit)
            self.visit=visit;self.rank=0;self.card='待刷卡';self.gate='待放行';self.reset_at=None;self.leaving=False;self.member=False
        rank=self.ranks[stage]
        if rank<=self.rank:return False
        self.rank=rank;self.plate=event.get('plate',self.plate)
        if event.get('member') or event.get('uid')=='会员':self.member=True
        if stage=='plate':self.status='识别成功'
        if stage=='card':self.card='已通过';self.status='已登记'
        if stage=='servo':self.card='已通过';self.gate='已放行';self.status='已登记'
        if stage in ('parked','exited'):
            self.card='已通过';self.gate='已出库' if stage=='exited' else '已入库';self.status=self.gate;self.reset_at=now+self.reset_delay;self.leaving=False
        return True
    def observe(self,event):
        """Show pre-recognition progress without allowing snapshots to undo completed steps."""
        if event.get('source')!=self.direction:return False
        phase=event.get('phase');visit=event.get('visit')
        if self.visit is not None and self.rank>=2 and self.reset_at is None:
            # Released vehicle: show "entering/leaving" from departure until the gate-down event.
            leaving=bool(event.get('leaving')) if visit==self.visit else (phase=='idle' and visit is None)
            if leaving!=self.leaving:
                self.leaving=leaving;return True
        if phase=='idle' and visit is None:
            if self.visit is not None and self.rank<2:
                self.completed.append(self.visit)
                self.visit=None;self.rank=0;self.plate='--';self.status='欢迎光临'
                self.card='待刷卡';self.gate='待放行'
                return True
            return False
        if phase not in ('preview','ocr','card','open') or not isinstance(visit,str) or visit in self.completed:
            return False
        changed=visit!=self.visit
        if changed:
            if self.visit:self.completed.append(self.visit)
            self.visit=visit;self.rank=0;self.plate='--';self.reset_at=None;self.leaving=False;self.member=False
            self.card='待刷卡';self.gate='待放行'
        if self.rank==0:
            self.status={'preview':'检测到车辆','ocr':'识别中','card':'识别成功','open':'已登记'}[phase]
            if phase=='preview' and event.get('recognition_error'):self.status=event.get('recognition_detail') or '识别失败，请重拍'
            if phase in ('card','open') and isinstance(event.get('plate'),str):self.plate=event['plate']
        return changed

    def lane(self):
        """Controller lane text: default/detected/recognising/plate waiting/success."""
        word='入库' if self.direction=='entry' else '出库'
        if self.visit is None:return ('欢迎光临' if self.direction=='entry' else '一路顺风'),'idle'
        if self.status=='检测到车辆':return '检测到车辆','detect'
        if self.status=='识别中':return '车牌识别中','busy'
        if self.status.startswith('车牌不正确'):return '车牌不正确，请检查','error'
        if self.status.startswith('识别接口异常'):return '识别接口异常，请检查','error'
        if self.status.startswith('识别失败'):return '识别失败 请重拍','error'
        if self.status in ('已入库','已出库'):return word+'成功','done'
        if self.leaving:return '正在'+word,'busy'
        if self.member:return '欢迎会员用户','done'
        return '等待'+word,'wait'

    def tick(self,now):
        if self.reset_at is not None and now>=self.reset_at:
            if self.visit:self.completed.append(self.visit)
            self.visit=None;self.rank=0;self.plate='--';self.card='待刷卡';self.gate='待放行'
            self.status='欢迎光临';self.reset_at=None;self.leaving=False;self.member=False
            return True
        return False


def make_photo_parts(visit,encoded):
    if not isinstance(encoded,str) or len(encoded)>64000:return []
    checksum=hashlib.sha256(encoded.encode('ascii')).hexdigest()
    pieces=[encoded[i:i+1000] for i in range(0,len(encoded),1000)]
    return [{'type':'photo_chunk','visit':visit,'index':i,'total':len(pieces),
             'sha256':checksum,'data':part} for i,part in enumerate(pieces)]

class PhotoAssembler:
    def __init__(self):self.transfer=None;self.parts={};self.updated=0
    def accept(self,msg,expected,now):
        if msg.get('visit')!=expected or expected is None:return None
        i,total=msg.get('index'),msg.get('total');data=msg.get('data');digest=msg.get('sha256')
        if (type(i) is not int or type(total) is not int or not 1<=total<=64 or not 0<=i<total
            or not isinstance(data,str) or not 1<=len(data)<=1000
            or not isinstance(digest,str) or len(digest)!=64):return None
        try:data.encode('ascii')
        except UnicodeError:return None
        transfer=(expected,total,digest)
        if transfer!=self.transfer or now-self.updated>20:
            self.transfer=transfer;self.parts={}
        self.updated=now;self.parts[i]=data
        if len(self.parts)!=total:return None
        encoded=''.join(self.parts[n] for n in range(total))
        if hashlib.sha256(encoded.encode('ascii')).hexdigest()!=digest:
            self.parts={};return None
        return encoded


class NodeMonitor:
    """Query every two seconds. Only fresh state reports extend the five-second lease."""
    def __init__(self):
        self.nodes={name:{'online':False,'vehicle':None,'registered':None,'allowed':None,
                          'done':False,'last_seen':None,'session':None} for name in ('entry','exit')}
        self.next_poll=0;self.nonce=None
    def poll(self,now):
        import uuid
        if now<self.next_poll:return None
        self.next_poll=now+2;self.nonce=uuid.uuid4().hex
        return {'type':'presence_query','target':'all','request_id':self.nonce}
    def expire(self,now):
        for node in self.nodes.values():
            if node['last_seen'] is not None and now-node['last_seen']>5:
                node['online']=False
    def accept(self,msg,retained=False,now=None):
        source=msg.get('source')
        if retained or source not in self.nodes:return False
        node=self.nodes[source]
        if msg.get('type')=='presence' and msg.get('status')=='offline':
            if node['session'] and msg.get('session')!=node['session']:return False
            node['online']=False;return True
        if msg.get('type')!='node_state':return False
        if msg.get('request_id') is not None and msg['request_id']!=self.nonce:return False
        for key in ('vehicle','registered','allowed','done'):
            if type(msg.get(key)) is not bool and msg.get(key) is not None:return False
        node.update(online=True,session=msg.get('session'),
                    last_seen=time.monotonic() if now is None else now)
        for key in ('vehicle','registered','allowed','done'):node[key]=msg.get(key)
        return True
    def row(self,name):
        node=self.nodes[name]
        if not node['online']:return '状态未知（离线）'
        def word(key,yes,no):
            return '未知' if node[key] is None else yes if node[key] else no
        return ' / '.join((word('vehicle','有车辆','无车辆'),word('registered','已登记','未登记'),
                           word('allowed','允许通行','禁止通行')))

# 功能：车位智能推荐（多因素评分+占用趋势预测+预约负载均衡）与停车计费，供入口引导、管理端手机查询共用。
# 运行环境：Python3.7+标准库，无第三方依赖；由构建工具嵌入Mind+程序，可在电脑离线测试。
# 推荐：每个区域按 距离、占用率、趋势(未来几分钟预计驶入)、已引导未到达车辆 四项加权打分，代价最低的区域胜出；
#   区内选最靠近入口、未被预约的空位。被推荐的车位预约60秒，避免连续几辆车被引到同一个车位/区域。
# 趋势：对每个区域“占用数变化率”做指数平滑(EWMA)，预测未来horizon分钟还剩几个空位。
# 计费：15分钟内免费，之后每小时5元（不足1小时按1小时），24小时封顶40元；会员免费；演示时 1秒=1分钟(time_scale=60)。
import math
import random

WEIGHTS = {'distance': 0.35, 'occupancy': 0.30, 'trend': 0.20, 'queue': 0.15}
ZONE_DISTANCE = {'A': 20, 'B': 45}   # 入口闸机到各区域的步行/行车距离（米），两区演示沙盘的设定值
SLOT_STEP = 3                       # 同一区域内相邻车位间距（米）
RESERVE_SECONDS = 60                # 推荐后预约时长
HORIZON_MINUTES = 5                 # 趋势预测时间窗
QUEUE_LIMIT = 4                     # 同一区域同时有4辆被引导车辆在路上视为完全拥堵
FEE_RULE = {'free_minutes': 15, 'hourly': 5, 'daily_cap': 40, 'time_scale': 60}


def zone_of(slot):
    """A3 -> A；Z07-12 -> Z07。"""
    if '-' in slot:
        return slot.split('-')[0]
    return slot.rstrip('0123456789') or slot


class OccupancyTrend:
    """各区域占用变化率（辆/分钟）的指数平滑：rate = a*本次 + (1-a)*历史。"""

    def __init__(self, alpha=0.3, min_interval=1.0):
        self.alpha, self.min_interval = alpha, min_interval
        self.last, self.rate = {}, {}

    def update(self, occupied, now):
        for zone, count in occupied.items():
            if zone not in self.last:
                self.last[zone] = (now, count)
                self.rate.setdefault(zone, 0.0)
                continue
            t0, c0 = self.last[zone]
            dt = now - t0
            if dt < self.min_interval:
                continue
            instant = (count - c0) / dt * 60.0
            self.rate[zone] = self.alpha * instant + (1 - self.alpha) * self.rate.get(zone, 0.0)
            self.last[zone] = (now, count)

    def get(self, zone):
        return self.rate.get(zone, 0.0)


def score_zone(zone, max_distance, horizon=HORIZON_MINUTES, weights=WEIGHTS):
    """返回(代价, 各项分数)；无可用空位返回None。所有分项归一到0~1，越小越好。"""
    capacity = max(1, zone['capacity'])
    free = len(zone['free_slots'])
    reserved = min(zone.get('reserved', 0), free)
    available = free - reserved
    if available <= 0:
        return None
    expected = max(0.0, zone.get('rate', 0.0)) * horizon            # 预计horizon分钟内自然驶入的车辆数
    parts = {
        'distance': zone['distance'] / float(max_distance or 1),
        'occupancy': 1.0 - available / float(capacity),
        'trend': min(1.0, expected / available),
        'queue': min(1.0, reserved / float(QUEUE_LIMIT)),   # 已引导未到达车辆：按绝对数量计拥堵
    }
    cost = sum(weights[k] * parts[k] for k in weights)
    return cost, parts


REASON = {'distance': '离入口近', 'occupancy': '空位充足', 'trend': '短时间内不易停满', 'queue': '引导车辆少，不拥堵'}


def recommend(zones, horizon=HORIZON_MINUTES, weights=WEIGHTS):
    """zones: [{'name','distance','capacity','free_slots'[按远近排序],'reserved','rate'}]。
    返回 {'zone','slot','cost','ranking':[...],'reason'}；全满返回 zone=None。"""
    if not zones:
        return {'zone': None, 'slot': None, 'ranking': [], 'reason': '暂无车位数据'}
    max_distance = max(z['distance'] for z in zones) or 1
    ranking = []
    for zone in zones:
        scored = score_zone(zone, max_distance, horizon, weights)
        if scored is None:
            continue
        cost, parts = scored
        free = len(zone['free_slots'])
        predicted = max(0.0, free - zone.get('reserved', 0) - max(0.0, zone.get('rate', 0.0)) * horizon)
        ranking.append({'zone': zone['name'], 'cost': round(cost, 3), 'parts': {k: round(v, 3) for k, v in parts.items()},
                        'free': free, 'capacity': zone['capacity'], 'distance': zone['distance'],
                        'reserved': zone.get('reserved', 0), 'predicted_free': round(predicted, 1)})
    ranking.sort(key=lambda r: (r['cost'], r['distance'], r['zone']))
    if not ranking:
        return {'zone': None, 'slot': None, 'ranking': [], 'reason': '车位已满'}
    best = ranking[0]
    zone = next(z for z in zones if z['name'] == best['zone'])
    taken = set(zone.get('reserved_slots', ()))
    slot = next((s for s in zone['free_slots'] if s not in taken), zone['free_slots'][0])
    reason = '综合最优'
    if len(ranking) > 1:
        other = ranking[1]['parts']
        gains = sorted(((weights[k] * (other[k] - best['parts'][k]), k) for k in weights), reverse=True)
        good = [REASON[k] for gain, k in gains if gain > 0.005][:2]
        if good:
            reason = '、'.join(good)
    return {'zone': best['zone'], 'slot': slot, 'cost': best['cost'], 'ranking': ranking, 'reason': reason}


def build_zones(slots, values, reserved=None, trend=None, distance=None, now=0):
    """把车位快照(True占用/False空闲/None未知)整理成区域列表；未知车位不计为空位。"""
    distance = distance or ZONE_DISTANCE
    reserved = {s: t for s, t in (reserved or {}).items() if t > now}
    zones, order = {}, []
    for index, slot in enumerate(slots):
        name = zone_of(slot)
        if name not in zones:
            order.append(name)
            zones[name] = {'name': name, 'distance': distance.get(name, 20 + 25 * len(order)), 'capacity': 0,
                           'free_slots': [], 'occupied': 0, 'unknown': 0, 'reserved': 0, 'reserved_slots': [],
                           'rate': trend.get(name) if trend else 0.0}
        zone = zones[name]
        zone['capacity'] += 1
        value = values.get(slot)
        if value is False:
            zone['free_slots'].append(slot)
            if slot in reserved:
                zone['reserved'] += 1
                zone['reserved_slots'].append(slot)
        elif value is True:
            zone['occupied'] += 1
        else:
            zone['unknown'] += 1
    return [zones[n] for n in order]


def slot_distance(slot, distance=None):
    distance = distance or ZONE_DISTANCE
    digits = ''.join(ch for ch in slot if ch.isdigit())
    return distance.get(zone_of(slot), 30) + SLOT_STEP * (int(digits) - 1 if digits else 0)


# ---------------- 计费 ----------------

def parking_fee(seconds, member=False, rule=None):
    """返回(费用元, 计费分钟)。time_scale=60 时 1 秒现实时间按 1 分钟计（现场演示）。"""
    rule = dict(FEE_RULE, **(rule or {}))
    minutes = max(0.0, seconds) * rule['time_scale'] / 60.0
    if member or minutes <= rule['free_minutes']:
        return 0, minutes
    hours = int(math.ceil(minutes / 60.0))
    days, rest = divmod(hours, 24)
    fee = days * rule['daily_cap'] + min(rule['daily_cap'], rest * rule['hourly'])
    return fee, minutes


def duration_text(minutes):
    minutes = int(minutes)
    if minutes < 60:
        return '%d分钟' % minutes
    hours, rest = divmod(minutes, 60)
    if hours < 24:
        return '%d小时%02d分' % (hours, rest)
    days, hours = divmod(hours, 24)
    return '%d天%d小时%02d分' % (days, hours, rest)


# ---------------- 20区域模拟（设计理念演示）----------------

def simulate_city(zone_count=20, arrivals=12, seed=1, horizon=HORIZON_MINUTES):
    """生成一个有zone_count个区域的大型停车场，连续来arrivals辆车，
    对比“智能推荐”与“只找最近空位”两种策略。返回可直接给网页显示的数据。"""
    rng = random.Random(seed)
    zones = []
    for i in range(zone_count):
        capacity = rng.choice((20, 30, 40, 50, 60))
        occupied = int(capacity * rng.uniform(0.35, 1.0))
        name = 'Z%02d' % (i + 1)
        zones.append({'name': name, 'distance': 30 + i * 18 + rng.randint(0, 12), 'capacity': capacity,
                      'free_slots': ['%s-%02d' % (name, k + 1) for k in range(capacity - occupied)],
                      'reserved': 0, 'reserved_slots': [], 'rate': round(rng.uniform(-0.5, 2.5), 2)})
    start = [dict(z, free_slots=list(z['free_slots'])) for z in zones]

    def run(smart):
        state = [dict(z, free_slots=list(z['free_slots']), reserved=0, reserved_slots=[]) for z in start]
        picks, walk = [], 0
        for car in range(arrivals):
            if smart:
                result = recommend(state, horizon)
                target = result['zone']
                reason = result['reason']
            else:
                open_zones = [z for z in state if len(z['free_slots']) - z['reserved'] > 0]
                target = min(open_zones, key=lambda z: z['distance'])['name'] if open_zones else None
                reason = '最近'
            if target is None:
                break
            zone = next(z for z in state if z['name'] == target)
            slot = next(s for s in zone['free_slots'] if s not in zone['reserved_slots'])
            zone['reserved'] += 1
            zone['reserved_slots'].append(slot)
            walk += zone['distance']
            picks.append({'car': car + 1, 'zone': target, 'slot': slot, 'reason': reason})
        # 风险：预计horizon分钟内会被停满的区域数（被引导车辆+自然驶入 >= 空位）
        full_soon = sum(1 for z in state if len(z['free_slots']) - z['reserved'] - max(0, z['rate']) * horizon <= 0)
        crowd = max((z['reserved'] for z in state), default=0)
        return {'picks': picks, 'avg_distance': round(walk / float(len(picks) or 1), 1),
                'full_soon': full_soon, 'max_same_zone': crowd}

    first = recommend([dict(z) for z in start], horizon)
    return {'zones': [{'name': z['name'], 'distance': z['distance'], 'capacity': z['capacity'],
                       'free': len(z['free_slots']), 'rate': z['rate']} for z in start],
            'first': first, 'smart': run(True), 'nearest': run(False),
            'weights': WEIGHTS, 'horizon': horizon, 'seed': seed}

# 功能：验证ESP车位快照，计算空闲/占用/未知及引导；失联数据不能作为可用车位。
# 运行环境：行空板Python3.7+，无第三方依赖；由构建工具嵌入Mind+程序。
# 引导：入口/出口屏幕沿用“按编号第一个空位”；AI推荐只给管理端手机查询用(recommend)，推荐车位预约60秒，车停入或超时后释放。
# 协议：parking_state / parking_presence；ESP启动会话+递增序号，完整快照与15秒失效。

SLOT_IDS = ('A1','A2','A3','A4','A5','B1','B2','B3','B4','B5')
PARKING_TOPIC = 'siot/parking_spaces'
PARKING_COMMAND_TOPIC = 'siot/parking_command'


class ParkingState:
    def __init__(self, slots=SLOT_IDS, timeout=15, distance=None):
        self.slots=tuple(slots)
        self.distance=distance
        self.trend=OccupancyTrend()
        self.reserved={}
        self.timeout=timeout
        self.session=None;self.sequence=-1;self.last_seen=None
        self.values={slot:None for slot in self.slots}
        self.retired=[]
        self.online=False
        self.probe_seen=None;self.probe_id=None

    def accept(self,msg,now,retained=False):
        if not isinstance(msg,dict) or msg.get('source')!='parking_sensor' or retained:
            return False
        session=msg.get('session')
        if not isinstance(session,str) or not 8<=len(session)<=64:
            return False
        if msg.get('type')=='parking_probe':
            probe_id=msg.get('id')
            if not isinstance(probe_id,str) or not 8<=len(probe_id)<=80:return False
            self.probe_seen=now;self.probe_id=probe_id
            return True  # connectivity only; never mark any parking space as free/occupied
        if msg.get('type')=='parking_presence':
            if msg.get('status')=='offline' and session==self.session:
                self.online=False
                return True
            return False  # a fresh GPIO snapshot is required before displaying availability
        if msg.get('type')!='parking_state' or msg.get('version')!=1:
            return False
        seq,values=msg.get('seq'),msg.get('slots')
        if type(seq) is not int or seq<0 or not isinstance(values,dict) or set(values)!=set(self.slots):
            return False
        if any(type(v) is not bool and v is not None for v in values.values()):
            return False
        if session in self.retired or session==self.session and seq<=self.sequence:
            return False
        if session!=self.session:
            if self.session:self.retired=(self.retired+[self.session])[-16:]
            self.session=session
        self.sequence=seq;self.values=dict(values);self.last_seen=now;self.online=True
        occupied={}
        for slot,value in self.values.items():
            occupied[zone_of(slot)]=occupied.get(zone_of(slot),0)+(1 if value else 0)
            if value:self.reserved.pop(slot,None)  # the guided car has arrived
        self.trend.update(occupied,now)
        return True

    def acknowledgement(self,msg):
        """Return a receipt only for the probe/snapshot actually accepted by this model."""
        if self.probe_id is not None and msg.get('type')=='parking_probe' and msg.get('id')==self.probe_id:
            return {'type':'parking_probe_ack','id':self.probe_id,'receiver':'controller'}
        if (self.session is not None and msg.get('type')=='parking_state' and msg.get('session')==self.session
                and msg.get('seq')==self.sequence):
            return {'type':'parking_state_ack','session':self.session,'seq':self.sequence,
                    'id':self.session+'-'+str(self.sequence),'receiver':'controller'}
        return None

    def current(self,now):
        fresh=self.online and self.last_seen is not None and 0<=now-self.last_seen<self.timeout
        values=dict(self.values) if fresh else {s:None for s in self.slots}
        free=[s for s in self.slots if values[s] is False]
        occupied=[s for s in self.slots if values[s] is True]
        unknown=[s for s in self.slots if values[s] is None]
        # Gate screens: actual measured free slot in fixed order (AI advice is shown on the phone page only).
        guide=free[0] if free else '未知' if unknown else '已满'
        return {'online':fresh,'slots':values,'free':len(free),'occupied':len(occupied),
                'unknown':len(unknown),'total':len(self.slots),'guide':guide}

    def recommend(self,now,values=None):
        if values is None:
            fresh=self.online and self.last_seen is not None and 0<=now-self.last_seen<self.timeout
            values=dict(self.values) if fresh else {s:None for s in self.slots}
        zones=build_zones(self.slots,values,self.reserved,self.trend,self.distance,now)
        return recommend(zones)

    def reserve(self,slot,now,seconds=RESERVE_SECONDS):
        if slot in self.slots:self.reserved[slot]=now+seconds

    def link_online(self,now):
        # A probe proves the network link only; it never makes any slot count as free.
        recent_probe=self.probe_seen is not None and 0<=now-self.probe_seen<10
        return self.current(now)['online'] or recent_probe

    def counts_text(self,now):
        state=self.current(now)
        if not state['online']:
            return '车位数据未连接' if self.last_seen is None else '车位检测离线，状态未知'
        text='空闲 %s/%s   占用 %s' % (state['free'],state['total'],state['occupied'])
        return text+('   未知 %s' % state['unknown'] if state['unknown'] else '')

    def guide_text(self,now):
        state=self.current(now)
        if not state['online']:return '车位引导暂不可用'
        if state['guide']=='已满':return '车位已满，请稍候'
        if state['guide']=='未知':return '暂无可确认的空位'
        return '请前往 %s 车位' % state['guide']

    def summary(self,now):
        state=self.current(now)
        if not state['online'] and self.probe_seen is not None and 0<=now-self.probe_seen<10:
            return '车位端通信正常 · 联网测试中'
        if not state['online']:return '车位数据待连接' if self.last_seen is None else '车位检测离线 · 状态未知'
        if state['unknown']:return '空闲%s 占用%s 未知%s · %s' % (state['free'],state['occupied'],state['unknown'],state['guide'])
        return '空闲 %s/%s · %s' % (state['free'],state['total'],'车位已满' if state['guide']=='已满' else '前往 '+state['guide'])

"""Pre-bound cards and a local demonstration ledger. Currency amounts are integer cents."""
import re


def card_uid(value):
    if not isinstance(value,str) or not re.fullmatch('[0-9]{1,10}',value.strip()):
        return ''
    number=int(value)
    return str(number) if number<=4294967295 else ''


def card_snapshot(db):
    return dict(db.execute('SELECT uid,plate FROM card_pairs ORDER BY uid'))


def check_swipe(state, uid, plate):
    uid=card_uid(uid)
    if not uid or not plate or plate in ('未识别','--'):
        return '请重新识别车牌和刷卡'
    if state is None:
        return '等待管理端同步卡表'
    if uid not in state:
        return '卡未绑定，请先登记'
    if state[uid]!=plate:
        return '卡与车牌不符，请换卡'
    return ''


def balance(db,uid):
    return db.execute('SELECT COALESCE(SUM(cents),0) FROM wallet WHERE uid=?',(uid,)).fetchone()[0]


def top_up(db,uid,amount,token,stamp):
    if not uid or not isinstance(token,str) or not re.fullmatch('[a-zA-Z0-9-]{12,70}',token):
        raise ValueError('充值请求无效')
    if not isinstance(amount,str) or not re.fullmatch('[0-9]{1,5}(?:[.][0-9]{1,2})?',amount):
        raise ValueError('充值金额最多两位小数')
    whole,_,fraction=amount.partition('.')
    cents=int(whole)*100+int(fraction.ljust(2,'0'))
    if not 1<=cents<=1000000:
        raise ValueError('每次可充值 0.01 到 10000 元')
    key='in-'+token
    previous=db.execute('SELECT uid,cents FROM wallet WHERE token=?',(key,)).fetchone()
    if previous:
        if tuple(previous)!=(uid,cents):
            raise ValueError('重复请求的卡号或金额不一致')
        return False
    db.execute('INSERT INTO wallet VALUES(?,?,?,?)',(key,uid,cents,stamp))
    return True

# 功能：控制端出入库记录数据库（SQLite），保存入库/出库时间、车牌、卡号、照片与手动标记，最多保留30条。
# 运行环境：行空板M10 Python3.7+标准库sqlite3；由构建工具嵌入控制端Mind+程序，可在电脑离线测试。
# 存储：数据库默认/root/smart-parking/data/parking.db，照片/root/smart-parking/records/*.jpg；删除记录时同步删除照片。
# 会员：members表单独保存会员车牌（默认京A88888、京A66666），会员车免刷卡，卡号记“会员”。
# 引导：入场记录保存入口给出的AI推荐车位(guide列，旧库自动补列)；手机查询按车牌读取最近记录并计算时长/费用。
# 规则：同一车辆事件编号只记一次；详情页可手动删除单条记录（含照片）；普通刷卡出场按车牌和卡号同时匹配。
import os
import sqlite3
import time

RECORD_LIMIT = 30
UNKNOWN_PLATE = '未识别'
MANUAL_CARD = '手动'
MEMBER_CARD = '会员'
DEFAULT_MEMBERS = ('京A88888', '京A66666')


def normalize_plate(value):
    """Compare plates without separators/spaces/case: 京A·88888 == 京a88888."""
    if not isinstance(value, str):
        return ''
    return ''.join(ch for ch in value.strip().upper() if ch not in ' ·.-_')


class RecordStore:
    def __init__(self, db_path, photo_dir, keep=RECORD_LIMIT):
        self.photo_dir, self.keep, self.db_path = photo_dir, keep, db_path
        os.makedirs(os.path.dirname(db_path) or '.', exist_ok=True)
        os.makedirs(photo_dir, exist_ok=True)
        self.db = sqlite3.connect(db_path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('''CREATE TABLE IF NOT EXISTS records(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entry_visit TEXT UNIQUE, exit_visit TEXT UNIQUE,
            plate TEXT NOT NULL,
            entry_time REAL, entry_card TEXT, entry_photo TEXT, entry_manual INTEGER DEFAULT 0,
            exit_time REAL, exit_card TEXT, exit_photo TEXT, exit_manual INTEGER DEFAULT 0,
            status TEXT NOT NULL)''')
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(records)')}
        if 'guide' not in columns:
            self.db.execute("ALTER TABLE records ADD COLUMN guide TEXT DEFAULT ''")
        self.db.execute('''CREATE TABLE IF NOT EXISTS members(
            plate TEXT PRIMARY KEY, note TEXT, created REAL)''')
        self.db.execute('CREATE TABLE IF NOT EXISTS app_settings (name TEXT PRIMARY KEY, value TEXT)')
        if 'charged' not in columns:
            self.db.execute("ALTER TABLE records ADD COLUMN charged INTEGER")
        self.db.execute('CREATE TABLE IF NOT EXISTS wallet(token TEXT PRIMARY KEY,uid TEXT,cents INTEGER,stamp REAL)')
        self.db.execute('CREATE INDEX IF NOT EXISTS wallet_uid ON wallet(uid)')
        self.db.execute('CREATE TABLE IF NOT EXISTS quotes(visit TEXT PRIMARY KEY,record INTEGER,uid TEXT,plate TEXT,cents INTEGER,stamp REAL)')
        self.db.execute('CREATE TABLE IF NOT EXISTS card_pairs (uid TEXT PRIMARY KEY, plate TEXT UNIQUE NOT NULL)')
        self.db.execute('CREATE TABLE IF NOT EXISTS deleted_visits (side TEXT, visit TEXT, PRIMARY KEY(side,visit))')
        self.db.execute('CREATE TABLE IF NOT EXISTS gate_events (side TEXT, visit TEXT, stamp REAL, fee INTEGER, PRIMARY KEY(side,visit))')
        self.db.execute('CREATE INDEX IF NOT EXISTS events_by_time ON gate_events(stamp)')
        self.fee_rule = {}
        first = self.db.execute("INSERT OR IGNORE INTO app_settings VALUES('seeded','1')").rowcount
        for plate in DEFAULT_MEMBERS if first else ():
            self.db.execute('INSERT OR IGNORE INTO members(plate,note,created) VALUES(?,?,?)', (plate, '默认会员', time.time()))
        self.db.commit()

    def initialize_stats(self, rule):
        self.fee_rule = rule
        for row in self.db.execute('SELECT * FROM records').fetchall():
            self._count(row)
        self.db.commit()

    def _count(self, row):
        # Independent of the 30-photo rolling window. Preserve fees at exit time.
        for side in ('entry','exit'):
            stamp,visit = row[side+'_time'],row[side+'_visit']
            if not visit or stamp is None:
                continue
            fee = 0
            if side=='exit' and row['entry_time'] is not None:
                member = MEMBER_CARD in (row['entry_card'],row['exit_card'])
                fee = row['charged']//100 if row['charged'] is not None else parking_fee(stamp-row['entry_time'],member,self.fee_rule)[0]
            self.db.execute('INSERT OR IGNORE INTO gate_events VALUES(?,?,?,?)',(side,visit,stamp,fee))

    def members(self):
        return [row[0] for row in self.db.execute('SELECT plate FROM members ORDER BY plate')]

    def is_member(self, plate):
        return normalize_plate(plate) in {normalize_plate(p) for p in self.members()}

    def add_member(self, plate, note=''):
        plate = normalize_plate(plate)
        if not plate:
            return False
        self.db.execute('INSERT OR IGNORE INTO members(plate,note,created) VALUES(?,?,?)', (plate, note, time.time()))
        self.db.commit()
        return True

    def _photo(self, name, jpeg):
        if not jpeg:
            return None
        path = os.path.join(self.photo_dir, name)
        with open(path + '.tmp', 'wb') as stream:
            stream.write(jpeg)
        os.replace(path + '.tmp', path)  # never leave a half-written photo
        return name

    def _exists(self, column, visit):
        if self.db.execute('SELECT 1 FROM deleted_visits WHERE side=? AND visit=?',(column.split('_')[0],visit)).fetchone():
            return True
        return self.db.execute('SELECT 1 FROM gate_events WHERE side=? AND visit=?',(column.split('_')[0],visit)).fetchone() is not None or self.db.execute('SELECT 1 FROM records WHERE %s=?' % column, (visit,)).fetchone() is not None

    def record_entry(self, visit, plate, card, jpeg=None, manual=False, now=None, guide=''):
        if not visit or self._exists('entry_visit', visit):
            return False
        photo = self._photo('entry_%s.jpg' % visit, jpeg)
        self.db.execute('INSERT INTO records(entry_visit,plate,entry_time,entry_card,entry_photo,entry_manual,status,guide) '
                        'VALUES(?,?,?,?,?,?,?,?)', (visit, normalize_plate(plate) or UNKNOWN_PLATE, time.time() if now is None else now,
                                                    card or '', photo, int(bool(manual)), '在场', guide or ''))
        self._count(self.db.execute('SELECT * FROM records WHERE entry_visit=?',(visit,)).fetchone())
        self.db.commit()
        self.trim()
        return True

    def authorize(self,side,visit,plate,uid,now=None):
        now=time.time() if now is None else now
        plate=normalize_plate(plate)
        uid=card_uid(uid)
        if not isinstance(visit,str) or not visit or side not in ('entry','exit'):
            return '无效车辆请求',0
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            reason=check_swipe(card_snapshot(self.db),uid,plate)
            if reason:return reason,0
            row=self.db.execute("SELECT * FROM records WHERE plate=? AND status='在场' ORDER BY id DESC LIMIT 1",(plate,)).fetchone()
            if side=='entry':
                return ('车辆已在场' if row else ''),0
            if not row or row['entry_card']!=uid:
                return '未找到匹配的入场记录',0
            if self._exists('exit_visit',visit):
                return '该车已出场',0
            self.db.execute('DELETE FROM quotes WHERE record NOT IN (SELECT id FROM records WHERE status=?)',('在场',))
            quote=self.db.execute('SELECT * FROM quotes WHERE visit=?',(visit,)).fetchone()
            if quote and (quote['uid']!=uid or quote['record']!=row['id']):
                return '车辆或卡号已变化',0
            cents=quote['cents'] if quote else parking_fee(now-row['entry_time'],False,self.fee_rule)[0]*100
            short=cents-balance(self.db,uid)
            if short>0:
                return '余额不足，差%.2f元' % (short/100),cents
            self.db.execute('INSERT OR REPLACE INTO quotes VALUES(?,?,?,?,?,?)',
                            (visit,row['id'],uid,plate,cents,now))
            return '',cents

    def settle(self,visit,plate,card,jpeg=None,now=None):
        """Commit the exit, ledger debit and statistics together, once per exit visit."""
        now=time.time() if now is None else now
        plate=normalize_plate(plate)
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            if self._exists('exit_visit',visit):return False
            quote=self.db.execute('SELECT * FROM quotes WHERE visit=? AND plate=? AND uid=?',(visit,plate,card)).fetchone()
            if not quote:
                raise ValueError('没有匹配的出口核验')
            cents=quote['cents']
            if balance(self.db,card)<cents:
                raise ValueError('余额不足')
            changed=self.db.execute("UPDATE records SET exit_visit=?,exit_time=?,exit_card=?,charged=?,status='已出场' "
                                    "WHERE id=? AND status='在场' AND entry_card=? AND plate=?",
                                    (visit,now,card,cents,quote['record'],card,plate)).rowcount
            if changed!=1:raise ValueError('入场记录已变更')
            self.db.execute('INSERT INTO wallet VALUES(?,?,?,?)',('out-'+visit,card,-cents,now))
            if jpeg:
                photo=self._photo('exit_%s.jpg'%visit,jpeg)
                self.db.execute('UPDATE records SET exit_photo=? WHERE id=?',(photo,quote['record']))
            self._count(self.db.execute('SELECT * FROM records WHERE id=?',(quote['record'],)).fetchone())
            self.db.execute('DELETE FROM quotes WHERE record=?',(quote['record'],))
        self.trim()
        return True

    def record_exit(self, visit, plate, card, jpeg=None, manual=False, now=None):
        if not visit or self._exists('exit_visit', visit):
            return False
        now = time.time() if now is None else now
        plate = normalize_plate(plate) or UNKNOWN_PLATE
        match = None
        if plate != UNKNOWN_PLATE:
            query = "SELECT id FROM records WHERE status='在场' AND plate=?"
            args = [plate]
            if card and card not in (MANUAL_CARD,MEMBER_CARD) and not manual:
                query += ' AND entry_card=?'
                args.append(card)
            match=self.db.execute(query+' ORDER BY entry_time DESC LIMIT 1',args).fetchone()
        photo = self._photo('exit_%s.jpg' % visit, jpeg)
        if match is not None:
            self.db.execute("UPDATE records SET exit_visit=?,exit_time=?,exit_card=?,exit_photo=?,exit_manual=?,status='已出场',"
                            "plate=CASE WHEN plate=? THEN ? ELSE plate END WHERE id=?",
                            (visit, now, card or '', photo, int(bool(manual)), UNKNOWN_PLATE, plate, match['id']))
        else:
            self.db.execute('INSERT INTO records(exit_visit,plate,exit_time,exit_card,exit_photo,exit_manual,status) '
                            'VALUES(?,?,?,?,?,?,?)', (visit, plate, now, card or '', photo, int(bool(manual)), '无入场记录'))
        self._count(self.db.execute('SELECT * FROM records WHERE exit_visit=?',(visit,)).fetchone())
        self.db.commit()
        self.trim()
        return True

    def trim(self):
        old = self.db.execute("""SELECT id,entry_photo,exit_photo FROM records WHERE status<>'在场'
            ORDER BY id DESC LIMIT -1 OFFSET MAX(0,?-(SELECT COUNT(*) FROM records WHERE status='在场'))""",
            (self.keep,)).fetchall()
        for row in old:
            self.db.execute('DELETE FROM records WHERE id=?', (row['id'],))
        self.db.commit()
        for row in old:
            for name in (row['entry_photo'], row['exit_photo']):
                if name:
                    try:
                        os.remove(os.path.join(self.photo_dir, name))
                    except OSError:
                        pass

    def delete(self, record_id, db=None, expected=None):
        """Use the caller's connection in HTTP workers. Check the confirmed snapshot under lock."""
        db = self.db if db is None else db
        with db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT * FROM records WHERE id=?',(record_id,)).fetchone()
            if row is None:
                return False
            if expected is not None and (row['plate'],row['status'])!=expected:
                raise ValueError('记录已变化，请刷新后重新确认')
            if db.execute('SELECT 1 FROM quotes WHERE record=? AND stamp>?',(record_id,time.time()-120)).fetchone():
                if expected is None:return False
                raise ValueError('车辆正在出场，请完成后再删除')
            db.execute('DELETE FROM quotes WHERE record=?',(record_id,))
            for side in ('entry','exit'):
                visit=row[side+'_visit']
                if visit:
                    db.execute('INSERT OR IGNORE INTO deleted_visits VALUES(?,?)',(side,visit))
                    db.execute('DELETE FROM gate_events WHERE side=? AND visit=?',(side,visit))
            db.execute('DELETE FROM records WHERE id=?',(record_id,))
        for name in (row['entry_photo'],row['exit_photo']):
            if name and name==os.path.basename(name) and name.endswith('.jpg'):
                try:
                    os.remove(os.path.join(self.photo_dir,name))
                except FileNotFoundError:
                    pass
                except OSError:
                    print('RECORD photo cleanup failed',flush=True)
        return True

    def count(self):
        return self.db.execute('SELECT COUNT(*) FROM records').fetchone()[0]

    def page(self, index, size=5):
        rows = self.db.execute('SELECT * FROM records ORDER BY id DESC LIMIT ? OFFSET ?', (size, index * size)).fetchall()
        return [dict(row) for row in rows]

    def get(self, record_id):
        row = self.db.execute('SELECT * FROM records WHERE id=?', (record_id,)).fetchone()
        return dict(row) if row else None

    def photo_path(self, name):
        return os.path.join(self.photo_dir, name) if name else None


def lookup_plate(db_path, plate):
    """手机查询用：在网页线程里单独打开连接，返回(该车牌最近一条记录[优先在场], 是否会员)。"""
    key = normalize_plate(plate)
    if not key:
        return None, False
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    try:
        rows = [dict(r) for r in db.execute('SELECT * FROM records ORDER BY id DESC')]
        member = key in {normalize_plate(r[0]) for r in db.execute('SELECT plate FROM members')}
    finally:
        db.close()
    rows = [r for r in rows if normalize_plate(r['plate']) == key]
    inside = [r for r in rows if r['status'] == '在场']
    return (inside or rows or [None])[0], member


def plate_report(plate, row, member, now, rule=None):
    """把记录换算成手机页面显示内容：时长、费用、引导车位。"""
    rule = dict(FEE_RULE, **(rule or {}))
    scale = '演示计时：现实1秒按%s秒计' % rule['time_scale'] if rule['time_scale'] != 1 else '按实际时间计费'
    text = '%d分钟内免费，之后每小时%d元，24小时封顶%d元，会员免费（%s）' % (
        rule['free_minutes'], rule['hourly'], rule['daily_cap'], scale)
    report = {'plate': normalize_plate(plate), 'found': False, 'member': bool(member), 'rule': text}
    if not row or not row.get('entry_time'):
        return report
    end = row['exit_time'] if row['status'] == '已出场' and row.get('exit_time') else now
    fee, minutes = parking_fee(end - row['entry_time'], member, rule)
    if row.get('charged') is not None:fee=row['charged']//100
    guide = row.get('guide') or ''
    report.update(found=True, plate=row['plate'], status=row['status'], fee=fee, duration=duration_text(minutes),
                  minutes=int(minutes), entry_time=clock(row['entry_time']), exit_time=clock(row.get('exit_time')),
                  guide=guide)
    if row['status'] == '在场':
        report['tip'] = ('会员车辆免费停车。' if member else '出场时请在出口刷卡，费用以出口为准。') +                         ('入场时AI为您推荐了 %s 车位，寻车请前往该区域。' % guide if guide else '')
    else:
        report['tip'] = '本次停车已结束，欢迎再次光临。'
    return report


def open_store(base='/root/smart-parking', fallback='/tmp/smart-parking'):
    """Use persistent storage; fall back to /tmp only so the terminal still runs (records then lost on reboot)."""
    for root in (base, fallback):
        try:
            return RecordStore(os.path.join(root, 'data', 'parking.db'), os.path.join(root, 'records')), root
        except (OSError, sqlite3.Error):
            continue
    return None, None


def clock(value):
    return time.strftime('%m-%d %H:%M', time.localtime(value)) if value else '--'

"""V6 管理端手机接口。HTTP 工作线程只使用独立的 SQLite 连接。"""
import queue
import re
import sqlite3
import threading
import time
import uuid
from contextlib import closing
from pathlib import Path


class MobileCenter:
    def __init__(self, store, rule, jobs, volume=15):
        self.store = store
        self.rule = rule
        self.jobs = jobs
        self.changed = threading.Event()
        self.deleted = threading.Event()
        self.links = {}
        self.recent = {}
        self.audio_lock = threading.Lock()
        self.audio = {'state':'idle','message':'等待播报','volume':volume}
        if store:
            store.initialize_stats(rule)
            row=store.db.execute("SELECT value FROM app_settings WHERE name='speech_volume'").fetchone()
            if row:
                self.audio['volume']=int(row[0])

    def connection(self):
        if not self.store:
            raise ValueError('记录库不可用')
        db = sqlite3.connect(self.store.db_path, timeout=2)
        db.row_factory = sqlite3.Row
        return closing(db)

    def snapshot(self):
        return dict(self.links,recent=dict(self.recent),audio=dict(self.audio),storage=bool(self.store))

    def records(self, text=''):
        key = normalize_plate(text)
        now = time.time()
        with self.connection() as db:
            rows = db.execute('SELECT * FROM records ORDER BY COALESCE(exit_time,entry_time) DESC,id DESC LIMIT 30').fetchall()
        result=[]
        for raw in rows:
            r=dict(raw)
            if key not in normalize_plate(r['plate']):
                continue
            member=MEMBER_CARD in (r['entry_card'],r['exit_card'])
            item=plate_report(r['plate'],r,member,now,self.rule)
            item.update(id=r['id'],plate=r['plate'],status=r['status'],
                        entry=time.strftime('%m-%d %H:%M:%S',time.localtime(r['entry_time'])) if r['entry_time'] else '',
                        exit=time.strftime('%m-%d %H:%M:%S',time.localtime(r['exit_time'])) if r['exit_time'] else '',
                        charged=r['charged'],entry_card=r['entry_card'] or '',exit_card=r['exit_card'] or '',
                        photos=[side for side in ('entry','exit') if r[side+'_photo']])
            result.append(item)
        return result

    def delete_record(self,data):
        number=data.get('id')
        if data.get('confirm') is not True or type(number) is not int or not 0<number<2**63:
            raise ValueError('请确认要删除的记录')
        with self.connection() as db:
            if not self.store.delete(number,db,(data.get('plate'),data.get('status'))):
                raise ValueError('该记录已不存在，请刷新')
        self.deleted.set()
        self.changed.set()
        return {'deleted':number}

    def photo(self, number, side):
        if side not in ('entry','exit') or not re.fullmatch(r'[0-9]{1,12}',number):
            return None
        with self.connection() as db:
            row=db.execute('SELECT entry_photo,exit_photo FROM records WHERE id=?',(int(number),)).fetchone()
        name=row[side+'_photo'] if row else None
        if not name or not re.fullmatch(side+r'_[a-zA-Z0-9_-]+\.jpg',name):
            return None
        path=Path(self.store.photo_dir)/name
        try:
            if path.is_symlink() or path.stat().st_size>500000:
                return None
            return path.read_bytes()
        except OSError:
            return None

    def stats(self, now=None):
        now=time.time() if now is None else now
        midnight=time.mktime(time.localtime(now)[:3]+(0,0,0,0,0,-1))
        bins=[{'hour':h,'entry':0,'exit':0,'fee':0} for h in range(24)]
        with self.connection() as db:
            rows=db.execute('SELECT side,stamp,fee FROM gate_events WHERE stamp>=? AND stamp<=?',(midnight,now))
            for side,stamp,fee in rows:
                item=bins[time.localtime(stamp).tm_hour]
                item[side]+=1
                item['fee']+=fee
        return dict(date=time.strftime('%Y-%m-%d',time.localtime(now)),hours=bins,
                    **{k:sum(b[k] for b in bins) for k in ('entry','exit','fee')})

    def members(self, action=None, value=None):
        with self.connection() as db, db:
            if action is not None:
                plate=normalize_plate(value)
                if action not in ('add','delete') or not re.fullmatch(r'[\u4e00-\u9fff][A-Z][A-Z0-9]{4,5}[A-Z0-9港澳警学挂领使]',plate):
                    raise ValueError('请输入完整的 7 或 8 位车牌')
                db.execute('BEGIN IMMEDIATE')
                if action=='add':
                    if db.execute('SELECT COUNT(*) FROM members').fetchone()[0]>=100:
                        raise ValueError('演示名单最多 100 辆')
                    db.execute('INSERT OR IGNORE INTO members VALUES(?,?,?)',(plate,'手机添加',time.time()))
                else:
                    db.execute('DELETE FROM members WHERE plate=?',(plate,))
            plates=[r[0] for r in db.execute('SELECT plate FROM members ORDER BY plate')]
        if action is not None:
            self.changed.set()
        return {'plates':plates}

    def cards(self, data=None):
        with self.connection() as db, db:
            if data is not None:
                db.execute('BEGIN IMMEDIATE')
                current=card_snapshot(db)
                action=data.get('action')
                uid=card_uid(data.get('uid'))
                plate=normalize_plate(data.get('plate'))
                if action=='recharge':
                    top_up(db,uid,data.get('amount'),data.get('token'),time.time())
                elif action in ('bind','unbind') and uid and re.fullmatch(r'[一-鿿][A-Z][A-Z0-9]{4,5}[A-Z0-9港澳警学挂领使]',plate):
                    if action=='bind':
                        if uid in current or plate in current.values():
                            raise ValueError('卡或车牌已有绑定，请先解绑')
                        if len(current)>=100:
                            raise ValueError('已达 100 张卡上限')
                        db.execute('INSERT INTO card_pairs VALUES(?,?)',(uid,plate))
                    elif db.execute("SELECT 1 FROM records WHERE entry_card=? AND status='在场'",(uid,)).fetchone():
                        raise ValueError('车辆仍在场，出场后再解绑')
                    elif not db.execute('DELETE FROM card_pairs WHERE uid=? AND plate=?',(uid,plate)).rowcount:
                        raise ValueError('绑定已变化，请刷新')
                else:
                    raise ValueError('请填写有效的十进制卡号和完整车牌')
            fixed=card_snapshot(db)
            money=dict(db.execute('SELECT uid,SUM(cents) FROM wallet GROUP BY uid'))
            history=[dict(uid=r[0],cents=r[1],time=time.strftime('%m-%d %H:%M:%S',time.localtime(r[2])),
                          kind='充值' if r[3].startswith('in-') else '停车扣费')
                     for r in db.execute('SELECT uid,cents,stamp,token FROM wallet ORDER BY rowid DESC LIMIT 30')]
        if data is not None:self.changed.set()
        return {'fixed':fixed,'money':money,'history':history}

    def speech(self, data):
        volume=data.get('volume')
        if type(volume) is not int or not 0<=volume<=15:
            raise ValueError('音量范围为 0–15')
        text=data.get('text','')
        if not isinstance(text,str) or len(text)>80 or (data.get('play') and not text.strip()):
            raise ValueError('请输入 1 到 80 个字')
        with self.audio_lock:
            if data.get('play') and self.audio['state']=='queued':
                raise ValueError('请等待上一条播报完成')
            if self.store:
                with self.connection() as db, db:
                    db.execute("INSERT OR REPLACE INTO app_settings VALUES('speech_volume',?)",(str(volume),))
            self.audio=dict(self.audio,volume=volume)
            if data.get('play'):
                ident=uuid.uuid4().hex
                try:
                    self.jobs.put_nowait(('speech',ident,text.strip()))
                except queue.Full:
                    raise ValueError('播报队列已满')
                self.audio=dict(volume=volume,id=ident,state='queued',message='等待管理端播报')
            return dict(self.audio)

    def completed(self, ident, ok):
        with self.audio_lock:
            if self.audio.get('id')==ident:
                self.audio=dict(self.audio,state='done' if ok else 'failed',
                                message='已完成播报' if ok else '播报失败，请检查联网、音箱和百度服务')

# 功能：管理端内置手机查询网页（端口8899）：输入车牌查停车时长/费用/车位引导；实时车位图与AI推荐；20区域推荐模拟。
# 运行环境：行空板M10 Python3.7+标准库http.server，无第三方依赖；手机与管理端连同一热点，浏览器访问 http://管理端IP:8899。
# 接口：/ 网页；/api/query?plate=京A88888；/api/lot 实时车位+推荐；/api/sim?seed=1 二十区域模拟。查询只读。设备演示仅限可信局域网模型。
import json
import threading
from urllib.parse import urlparse, parse_qs

try:
    from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
except ImportError:  # Python<3.7
    from http.server import HTTPServer as ThreadingHTTPServer, BaseHTTPRequestHandler

from pathlib import Path
PAGE = '<!doctype html><html lang="zh-CN"><head>\n<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">\n<link rel="icon" href="data:,"><title>智能停车 · 手机管理中心 V6.5</title>\n<style>\n:root{--ink:#142b37;--muted:#586f79;--brand:#007666;--light:#e5f6f1;--line:#dee9e9;--red:#bd403e;--blue:#3367a7;--amber:#aa6014;--nav:66px}\n*{box-sizing:border-box}body{margin:0;background:#f2f6f6;color:var(--ink);font:15px/1.55 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}\nheader,nav{background:#fff;position:sticky;top:0;z-index:4;border-bottom:1px solid var(--line)}\n.wrap,main,nav>div{max-width:650px;margin:auto}\n.wrap{padding:12px 16px}.brand,.row,.between,.lights,.pair,.metric{display:flex;align-items:center;gap:9px}.between,.lights{justify-content:space-between}\n.brand{font-weight:730;font-size:17px;line-height:1.3}.brand small{display:block;font-size:11px;font-weight:500;color:var(--muted);letter-spacing:.7px}\n.logo{background:var(--brand);color:white;display:grid;place-items:center;width:36px;height:36px;border-radius:11px;font:bold 26px Arial;box-shadow:inset 0 0 0 3px #10a58f}\nmain{padding:14px 14px calc(90px + env(safe-area-inset-bottom))}section{display:none}section.on{display:block}\nh1,h2,h3,p{margin:0}h1{font-size:24px;letter-spacing:.25px;margin:3px 0 14px}h2{font-size:17px}h3{font-size:15px}\nsmall,.sub{font-size:12px;color:var(--muted)}.sub{margin-top:6px}.num{font:bold 24px/1.35 -apple-system,sans-serif}.error{color:var(--red)!important}\n.card{background:white;border-radius:17px;padding:15px;margin-bottom:13px;border:1px solid #e1eaea;box-shadow:0 2px 4px #26484e04;overflow-wrap:anywhere}\n.hero{color:white;background:radial-gradient(circle at 96% 8%,#157c71,transparent 55%),linear-gradient(130deg,#103543,#055850);border:0;padding:18px 20px}\n.hero small{color:#c2e0dc}.hero strong{font-size:45px;line-height:1.2}.hero .row{align-items:baseline}\n#ring{width:92px;height:92px;border-radius:50%;background:conic-gradient(#7aebc7 var(--pct,0%),#ffffff24 0);display:grid;place-items:center}\n#ring div{display:grid;place-content:center;text-align:center;width:79px;height:79px;border-radius:50%;background:#126156}#ring b{font-size:21px}\n.lights{padding-top:12px;border-top:1px solid #ffffff36;margin-top:13px;font-size:12px;gap:3px;flex-wrap:wrap}\n.dot:before{content:"";display:inline-block;width:7px;height:7px;background:#99a8af;border-radius:50%;margin-right:5px;vertical-align:2px}\n.dot.good:before{background:#42db9f}.dot.bad:before{background:#ff7978}\n.pill,.tag{font-size:12px;padding:4px 9px;background:var(--light);color:var(--brand);border-radius:8px;display:inline-block;font-weight:600}\n.bad.pill{color:var(--red);background:#ffedec}\nbutton,input,select,textarea{font:inherit;border-radius:10px;-webkit-tap-highlight-color:transparent}\nbutton{border:none;background:var(--brand);color:white;min-height:42px;padding:9px 13px;font-weight:600;cursor:pointer;line-height:1.35}\nbutton:active{filter:brightness(.92)}button:disabled{opacity:.48;cursor:default}\nbutton.soft{color:var(--brand);background:var(--light)}button.link{background:none;color:var(--brand);padding:4px;min-height:32px;font-size:13px}\nbutton.danger{background:#fff0ed;color:var(--red)}input,select,textarea{font-size:16px;min-width:0;width:100%;padding:10px;border:1px solid #ccdada;color:inherit;background:#fafcfc;accent-color:var(--brand)}\ninput[type=range]{padding:0;margin:12px 0;height:25px}textarea{resize:vertical;margin:9px 0 0}\n.row input,.row select{flex:1}.pair>*{flex:1;min-width:0}.mt{margin-top:11px}.pair{align-items:stretch}\n.views{display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-top:8px}.cam{border-radius:11px;aspect-ratio:4/3;position:relative;overflow:hidden;background:#183641;display:grid;place-items:center;color:#bccecf;font-size:12px}\n.cam img{position:absolute;width:100%;height:100%;object-fit:contain}.cam span{position:absolute;top:7px;left:7px;z-index:1;background:#102831c9;color:white;padding:1px 7px;border-radius:6px}\n.cam time{position:absolute;bottom:3px;right:6px;color:white;font-size:11px;text-shadow:0 1px 3px black}\n.plate{font-weight:700;letter-spacing:.3px;font-size:15px}.clip{overflow:hidden;white-space:nowrap;text-overflow:ellipsis}\n.grid{display:grid;grid-template-columns:repeat(5,1fr);gap:6px}.space{text-align:center;padding:9px 0;background:#edf1f3;color:#5e7383;font-weight:700;border-radius:8px;font-size:14px}\n.space.f{background:#dbf6eb;color:#07634c}.space.o{background:#ffebe8;color:#ae3737}.space.pick{outline:2px solid #eda646;outline-offset:-2px}\n.space small{display:block;color:inherit;font-weight:400;font-size:11px}.road{line-height:20px;color:#92a6af;font-size:10px;text-align:center;letter-spacing:4px}\n.item{display:flex;justify-content:space-between;align-items:center;gap:8px;padding:11px 0;border-bottom:1px solid #edf1f1}.item:last-child{border:0;padding-bottom:0}\n.kv{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin:10px 0}.kv>div,.pad{padding:11px;background:#f4f8f8;border-radius:10px}\n.kv b{display:block;font-size:18px}.pad{margin-top:10px}.status{font-size:14px;color:var(--brand);margin-top:8px;white-space:pre-line}\nnav{position:fixed;top:auto;bottom:0;width:100%;border-top:1px solid var(--line);padding-bottom:env(safe-area-inset-bottom)}\nnav>div{display:flex}nav button{flex:1;color:#687d85;background:none;border-radius:0;font-size:12px;padding:9px 0;min-height:var(--nav);font-weight:500}\nnav svg{width:23px;height:23px;display:block;margin:0 auto 4px;stroke:currentColor;fill:none;stroke-linecap:round;stroke-linejoin:round;stroke-width:1.9}\nnav button.on{color:var(--brand);background:linear-gradient(#e4f6f1,transparent);box-shadow:0 3px var(--brand) inset;font-weight:700}\n.bar{height:7px;border-radius:9px;background:#e3eeee;overflow:hidden;margin-top:5px}.bar i{height:100%;display:block;background:#12a993;transition:width .25s}\ntable{width:100%;border-collapse:collapse;font-size:12px;text-align:center}th,td{padding:8px 2px;border-bottom:1px solid #eaf0f0}th{color:var(--muted);font-weight:500}\n.chart{display:flex;gap:5px;margin:12px 0 4px}.group{flex:1;text-align:center;font-size:11px;color:var(--muted)}.bars{display:flex;height:95px;align-items:end;gap:2px;justify-content:center;border-bottom:1px solid var(--line)}\n.bars i{width:28%;border-radius:3px 3px 0 0}.legend{display:flex;justify-content:space-between;font-size:12px;margin-top:10px}.legend b{display:block;font-size:21px}\nsummary{cursor:pointer}details{padding:10px 0;border-bottom:1px solid var(--line)}details:last-child{border:0}\n#modal{position:fixed;inset:0;z-index:10;background:#0c222bee;display:grid;place-items:center;padding:14px;color:white}#modal img{width:min(95vw,600px);max-height:76vh;object-fit:contain}\n#modal button{position:absolute;right:16px;top:18px}#modal div{text-align:center}\n[hidden]{display:none!important}.empty{text-align:center;font-size:13px;color:var(--muted);padding:16px 0 5px}\n#toast{position:fixed;bottom:calc(78px + env(safe-area-inset-bottom));left:50%;transform:translateX(-50%);width:max-content;max-width:90%;background:#183641;color:#fff;border-radius:12px;padding:10px 14px;z-index:6;font-size:14px;pointer-events:none}\n#offline{padding:6px;text-align:center;font-size:12px;color:var(--red);background:#fff0ed}\n@media(max-width:360px){main{padding-left:9px;padding-right:9px}.card{padding:12px}button{font-size:14px;padding:8px}.lights{font-size:11px}#ring{width:81px;height:81px}#ring div{width:69px;height:69px}.space{font-size:13px}}\n</style></head><body>\n<header><div class="wrap between"><div class="brand"><span class="logo">P</span><div>智能停车<small>手机管理中心 · V6.5</small></div></div><span id="mqtt" class="pill dot">MQTT 检查中</span></div><div id="offline" hidden>管理端连接中断，等待重新连接</div></header>\n<main>\n<section id="home" class="on">\n<div class="hero card"><div class="between"><div>剩余车位<div class="row"><strong id="free">—</strong><span id="total">/ —</span></div><small id="occupied">正在获取车位信息</small></div>\n<div id="ring"><div><b id="rate">—</b><small>占用率</small></div></div></div><div class="lights" id="lights">正在检查设备</div></div>\n<div class="card"><div class="between"><h2>出入口监控</h2><button class="link" id="monitor">暂停画面</button></div>\n<div class="views" id="views"></div><p class="sub">双路轮询 · 点击画面放大，监控不影响正常通行</p></div>\n<div class="card"><div class="between"><h2>实时车位</h2><small id="updated"></small></div><div id="spaces" class="mt"></div>\n<div class="between mt"><small>绿 空闲\u3000红 占用\u3000灰 未知</small><button data-go="ai" class="link" id="suggest">AI 推荐 →</button></div></div>\n<div class="card"><div class="between"><h2>最近进出</h2><button class="link" data-go="manage">全部记录 →</button></div><div id="recent"></div></div>\n</section>\n<section id="query" aria-label="手机查询停车记录"><h1>查我的车</h1><div class="card">\n<form id="search" class="row"><input id="plate" maxlength="12" placeholder="输入完整车牌，如京A88888" aria-label="车牌" required><button>查询</button></form><div class="sub" id="rule"></div></div><div id="result"></div></section>\n<section id="ai"><h1>AI 车位推荐</h1><div class="card" id="advice"></div>\n<div class="card"><div class="between"><h2>20 区域模拟</h2><button id="re" class="soft">换一组</button></div><p class="sub">模拟连续 12 辆车入场，与只选最近区域的策略比较。模拟不改变真实车位。</p></div><div id="sim"></div></section>\n<section id="devices"><h1>设备演示</h1>\n<div class="card"><div class="between"><h2>出入口设备</h2><span class="pill" id="mode">未进入</span></div>\n<div class="row mt"><select id="device" aria-label="选择设备"><option value="entry">入口端</option><option value="exit">出口端</option></select>\n<button id="start" data-act="start">进入演示</button><button hidden id="end" data-act="end" class="danger">结束演示</button></div>\n<div id="notice" class="status" role="status">清空识别区后进入演示</div><p class="sub">演示期间该端暂停停车。30 秒无操作自动恢复，连续采集最多 30 秒。退出前请确认已落杆。</p></div>\n<div class="card"><div class="between"><h2>摄像头</h2><button id="previewBtn" class="link stream" data-stream="frame">打开预览</button></div>\n<div class="cam mt" id="previewBox" hidden><img id="preview" alt="最近一次拍摄"><time id="photoTime"></time></div>\n<div class="pair mt"><button data-act="frame" class="soft">拍一张</button><button data-act="ocr">识别车牌</button></div>\n<div id="ocr" class="status"></div><p class="sub">识别将现场画面发送至百度 OCR，不登记、不放行。</p></div>\n<div class="card"><div class="between"><h2>舵机 · P23</h2><b id="degrees">60°</b></div>\n<input aria-label="舵机角度" type="range" min="60" max="160" value="60" id="angle">\n<div class="pair"><button class="soft" data-act="close">落杆 60°</button><button data-act="angle">发送角度</button><button class="soft" data-act="open">抬杆 160°</button></div>\n<div class="status" id="motor"></div><p class="sub">只用于模型，须测距有效且 ≥ 10 cm。指令回执不代表实际到位。</p></div>\n<div class="card"><div class="between"><h2>RFID 读卡</h2><button class="link" id="clearCards">清空历史</button></div>\n<div class="pair mt"><button class="soft" data-act="read">读取一次</button><button data-stream="poll_card" class="stream">连续读卡</button></div>\n<div id="cards" class="empty">尚未读卡</div><div class="sub">只读卡号，不触发放行。最近 20 次保存在当前页面。</div></div>\n<div class="card"><div class="between"><h2>超声波测距</h2><b class="num" id="cm">—</b></div><div class="bar"><i id="progress" style="width:0"></i></div>\n<div class="between mt"><small>0–100 cm · 近距离显示红色</small><button class="soft stream" data-stream="status">实时测距</button></div></div>\n<div class="card"><h2>管理端语音</h2><textarea id="sentence" maxlength="80" rows="2" placeholder="输入播报内容">欢迎光临智能停车场</textarea>\n<div class="between"><span>合成音量</span><b id="volText">—</b></div><input type="range" min="0" max="15" id="volume" aria-label="音量">\n<div class="pair"><button id="saveVol" class="soft">保存音量</button><button id="speak">立即播报</button></div><div class="status" id="audio"></div><p class="sub">由管理端音箱播放。文字发送至百度语音服务，需要联网。</p></div>\n<div class="card"><h2>ESP32 · 十路车位检测</h2><div class="sub" id="sensorTime"></div><div id="sensors" class="mt"></div><div class="sub">按 A1–B5 查看每路传感器的上报值。未知不计为空闲。</div></div>\n</section>\n<section id="manage"><h1>停车管理</h1><div class="card"><div class="between"><h2>今日概览</h2><small id="date"></small></div><div id="stats"></div></div>\n<div class="card"><div class="between"><h2>停车卡</h2><button id="refreshWallet" class="soft">刷新余额</button></div>\n<p class="sub">普通车须预先绑定，一卡一车。出场自动扣费，余额不足请充值后移开卡再刷。仅限模型演示。</p>\n<div class="row"><input id="uid" aria-label="十进制卡号" maxlength="10" inputmode="numeric" placeholder="十进制卡号"><button class="soft" id="useUid">最近读卡</button></div>\n<div class="status" id="cardInfo"></div>\n<div class="row"><input id="pairPlate" aria-label="绑定车牌" maxlength="12" placeholder="完整车牌"><button id="bindCard">绑定车牌</button></div>\n<div class="row mt"><input id="amount" aria-label="充值金额" inputmode="decimal" placeholder="充值金额（元）"><button id="recharge">确认充值</button></div>\n<div class="status" id="walletNote" role="status"></div><div id="pairs"></div>\n<details><summary>最近 30 笔收支</summary><div id="ledger"></div></details></div>\n<div class="card"><div class="between"><h2>会员车牌</h2><small id="count"></small></div>\n<form class="row mt" id="memberForm"><input id="memberPlate" aria-label="添加会员车牌" maxlength="12" placeholder="京A88888" required><button>添加</button></form>\n<p class="sub">会员免费并免刷卡，变更会同步至在线的出入口。</p><div class="status" id="memberNote"></div><div id="members"></div></div>\n<div class="card"><h2>进出记录</h2><form class="row mt" id="filter"><input type="search" id="key" maxlength="12" placeholder="车牌或部分号码" aria-label="筛选进出记录"><button>筛选</button></form>\n<p class="sub">保留最近 30 条记录，点开可查看刷卡、费用及抓拍，或删除单条记录。</p><div id="history"></div></div>\n</section>\n</main><div id="toast" hidden role="status"></div>\n<nav aria-label="主导航"><div>\n<button class="on" data-go="home"><svg viewBox="0 0 24 24"><path d="M3 10 12 3l9 7v10H3zM9 20v-7h6v7"/></svg>首页</button>\n<button data-go="query"><svg viewBox="0 0 24 24"><circle cx="10" cy="10" r="7"/><path d="m15 15 6 6"/></svg>查询</button>\n<button data-go="ai"><svg viewBox="0 0 24 24"><path d="M12 2q0 9 9 10-9 1-9 10-1-9-9-10 9-1 1-10M20 2v5m-2-2h4"/></svg>AI</button>\n<button data-go="devices"><svg viewBox="0 0 24 24"><rect x="3" y="3" width="7" height="7" rx="2"/><rect x="14" y="3" width="7" height="7" rx="2"/><rect x="3" y="14" width="7" height="7" rx="2"/><path d="M14 17h7m-3.5-3.5v7"/></svg>设备</button>\n<button data-go="manage"><svg viewBox="0 0 24 24"><path d="M4 20V9m8 11V4m8 16v-7"/></svg>管理</button></div></nav>\n<div id="modal" hidden role="dialog" aria-label="查看照片"><button id="dismiss">关闭</button><div><img id="zoom" alt="放大查看"><p id="caption"></p></div></div>\n<script>\n\'use strict\';\nconst $=s=>document.querySelector(s),all=s=>[...document.querySelectorAll(s)],el=id=>document.getElementById(id);\nconst text=(id,v)=>el(id).textContent=v,html=(id,v)=>el(id).innerHTML=v;\nconst esc=v=>String(v??\'\').replace(/[&<>"\']/g,c=>({\'&\':\'&amp;\',\'<\':\'&lt;\',\'>\':\'&gt;\',\'"\':\'&quot;\',"\'":\'&#39;\'}[c]));\nconst notice=(id,v,bad=false)=>{text(id,v);el(id).classList.toggle(\'error\',bad)};\nconst now=()=>new Date().toTimeString().slice(0,8);\nconst empty=v=>`<div class="empty">${esc(v)}</div>`;\nconst names={entry:\'入口\',exit:\'出口\',parking:\'检测\'};\nlet tab=\'home\',state=null,monitor=true,stream=\'\',busy=false,until=0,searchTimer,volumeInit=false,streamUntil=0,watching=false;\nconst wait=ms=>new Promise(done=>setTimeout(done,ms));\nasync function api(url,body,timeout=5000){\n const c=new AbortController(),timer=setTimeout(()=>c.abort(),timeout);\n try{\n  const r=await fetch(url,{cache:\'no-store\',signal:c.signal,...(body?{method:\'POST\',headers:{\'Content-Type\':\'application/json\'},body:JSON.stringify(body)}:{})});\n  const d=await r.json();\n  if(!r.ok||d.error)throw Error(d.error||\'请求失败\');return d;\n }catch(e){if(e.name==\'AbortError\')throw Error(\'响应超时，请核对现场状态\');throw e}\n finally{clearTimeout(timer)}\n}\nfunction get(url){return api(url)}\nfunction zoom(url,label){\n el(\'zoom\').src=url;text(\'caption\',label);el(\'modal\').hidden=false;\n}\nel(\'modal\').onclick=()=>{el(\'modal\').hidden=true;el(\'zoom\').removeAttribute(\'src\')};\ndocument.onkeydown=e=>{if(e.key===\'Escape\')el(\'dismiss\').click()};\nhtml(\'views\',[\'entry\',\'exit\'].map(k=>`<div><div class="cam" id="cam-${k}"><span>${names[k]}</span><small style="color:#bed2d5" id="hint-${k}">等待画面</small><img id="img-${k}" alt="${names[k]}画面" hidden><time id="time-${k}"></time></div><div class="clip mt plate" id="last-${k}">暂无识别</div><small id="at-${k}"></small></div>`).join(\'\'));\nfor(const k of [\'entry\',\'exit\'])el(\'cam-\'+k).onclick=()=>{if(!el(\'img-\'+k).hidden)zoom(el(\'img-\'+k).src,names[k]+\' · \'+el(\'time-\'+k).textContent)};\nfunction hideCam(k,reason){el(\'img-\'+k).hidden=true;text(\'hint-\'+k,reason);text(\'time-\'+k,\'\')}\nel(\'monitor\').onclick=()=>{monitor=!monitor;text(\'monitor\',monitor?\'暂停画面\':\'恢复画面\');if(!monitor)for(const k of [\'entry\',\'exit\'])hideCam(k,\'暂停画面\')};\nasync function watch(){\n let index=0;\n while(true){\n  if(tab===\'home\'&&monitor&&!document.hidden&&!busy&&state?.mqtt&&el(\'modal\').hidden){\n   const k=[\'entry\',\'exit\'][index++%2];\n   if(state.nodes?.[k]){\n    watching=true;\n    try{\n     const d=await api(\'/api/demo\',{target:k,action:\'watch\'},15000);\n     if(d.image&&monitor&&tab===\'home\'&&state?.mqtt&&state.nodes[k]){\n      const img=el(\'img-\'+k);img.src=\'data:image/jpeg;base64,\'+d.image;img.hidden=false;text(\'hint-\'+k,\'\');text(\'time-\'+k,now())\n     }\n    }catch(e){hideCam(k,e.message.includes(\'摄像头\')?\'相机无画面\':\'暂未收到画面\')}\n    finally{watching=false}\n   }\n  }\n  await wait(600)\n }\n}\nfunction slots(lot,detail=false){\n return lot.slots.map((s,i)=>(i===5?\'</div><div class="road">→\u3000→\u3000→</div><div class="grid">\':i===0?\'<div class="grid">\':\'\')+\n `<div class="space ${s.v===false?\'f\':s.v===true?\'o\':\'\'} ${!detail&&lot.recommend.slot===s.id?\'pick\':\'\'}">${esc(s.id)}<small>${s.v==null?\'未知\':s.v?\'占用\':\'空闲\'}</small></div>`).join(\'\')+\'</div>\'\n}\nfunction render(d){\n const lot=d.lot,link=d.nodes||{},online=d.mqtt===true;\n text(\'mqtt\',\'MQTT \'+(online?\'已连接\':\'未连接\'));el(\'mqtt\').className=\'pill dot \'+(online?\'good\':\'bad\');\n html(\'lights\',Object.keys(names).map(k=>`<span class="dot ${online&&link[k]?\'good\':\'bad\'}">${names[k]}端 ${online&&link[k]?\'在线\':\'离线\'}</span>`).join(\'\'));\n const valid=lot.online&&lot.occupied+lot.free===lot.total&&lot.total>0;\n const rate=valid?Math.round(100*lot.occupied/lot.total):null;\n text(\'rate\',valid?rate+\'%\':\'—\');el(\'ring\').style.setProperty(\'--pct\',(rate||0)+\'%\');\n text(\'free\',lot.online?lot.free:\'—\');text(\'total\',\'/ \'+lot.total+\' 个车位\');\n text(\'occupied\',lot.online?\'已占用 \'+lot.occupied+\' 个\'+(valid?\'\':\' · 部分未知\'):\'检测数据不可用\');\n text(\'updated\',d.time||\'\');html(\'spaces\',slots(lot));html(\'sensors\',slots(lot,true));\n text(\'sensorTime\',lot.online?\'快照更新于 \'+lot.age+\' 秒前\':\'未收到有效快照\');\n text(\'suggest\',\'AI 推荐 \'+(lot.recommend.slot||\'\')+\' →\');\n for(const k of [\'entry\',\'exit\']){\n  const latest=d.recent?.[k];text(\'last-\'+k,latest?.plate||\'暂无识别\');text(\'at-\'+k,latest?\'最近识别 \'+latest.time:\'\');\n  if(!online||!link[k])hideCam(k,\'设备离线\')\n }\n html(\'recent\',!d.storage?empty(\'存储不可用\'):d.rows?.length?d.rows.map(r=>`<div class="item"><div><b>${esc(r.plate)}</b> <span class="tag">${r.exit?\'出场\':\'入场\'}</span></div><small>${esc(r.exit||r.entry)}</small></div>`).join(\'\'):empty(\'暂无进出记录\'));\n text(\'rule\',lot.rule);\n const r=lot.recommend;\n html(\'advice\',`<div class="between"><h2>${r.slot?\'优先前往 \'+esc(r.slot):esc(r.reason)}</h2><span class="pill">现场数据</span></div>${r.slot?\'<div class="sub">\'+esc(r.reason)+\'</div>\':\'\'}<div class="mt">${slots(lot)}</div>`+\n (r.slot?`<table class="mt"><tr><th>区域</th><th>空位</th><th>距离</th><th>5 分钟后</th><th>代价</th></tr>${r.ranking.map(z=>`<tr><td>${esc(z.zone)}</td><td>${z.free}/${z.capacity}</td><td>${z.distance} m</td><td>${z.predicted_free}</td><td>${z.cost}</td></tr>`).join(\'\')}</table><p class="sub">距离 35% · 占用率 30% · 停满趋势 20% · 已引导车辆 15%。代价越小越优先，入口屏仍按编号提示空位。</p>`:\'\'));\n if(!volumeInit){el(\'volume\').value=d.audio.volume;el(\'volume\').oninput();volumeInit=true}\n if(d.audio.id&&d.audio.id===speechId)notice(\'audio\',d.audio.message,d.audio.state===\'failed\')\n}\nasync function refresh(){\n if(!document.hidden){\n  try{const d=await get(\'/api/home\');state=d;render(d);el(\'offline\').hidden=true}\n  catch(e){\n   state=null;el(\'offline\').hidden=false;el(\'mqtt\').className=\'pill dot bad\';text(\'mqtt\',\'连接中断\');\n   for(const k of [\'entry\',\'exit\'])hideCam(k,\'连接中断\');\n   text(\'lights\',\'设备状态未知\');text(\'free\',\'—\');text(\'rate\',\'—\');text(\'occupied\',\'数据已过期\');text(\'updated\',\'\');\n   el(\'ring\').style.setProperty(\'--pct\',\'0%\');for(const id of [\'spaces\',\'sensors\',\'sensorTime\',\'advice\',\'suggest\'])text(id,\'数据不可用\')\n  }\n }\n setTimeout(refresh,2000)\n}\nfunction cells(pairs){return \'<div class="kv">\'+pairs.map(([k,v])=>`<div><small>${k}</small><b>${esc(v)}</b></div>`).join(\'\')+\'</div>\'}\nasync function query(){\n clearTimeout(searchTimer);const p=el(\'plate\').value.trim();\n if(!p)return;\n try{\n  const r=await get(\'/api/query?plate=\'+encodeURIComponent(p));\n  if(el(\'plate\').value.trim()!==p||tab!==\'query\')return;\n  html(\'result\',`<div class="card"><div class="between"><h2>${esc(r.plate)} ${r.member?\'· 会员\':\'\'}</h2><span class="pill">${esc(r.status||\'无记录\')}</span></div>`+\n   (r.found?cells([[\'停车时长\',r.duration],[\'应收金额\',\'¥ \'+r.fee],[\'入场时间\',r.entry_time],[r.status===\'在场\'?\'推荐车位\':\'出场时间\',r.status===\'在场\'?(r.guide||\'未记录\'):r.exit_time]])+esc(r.tip):\'<p class="sub">未查到有效的入场记录</p>\')+\n   (r.recommend?.slot?`<div class="pad">前往 ${esc(r.recommend.slot)} · ${esc(r.recommend.reason)}</div>`:\'\')+\'</div>\');\n  if(r.status===\'在场\')searchTimer=setTimeout(query,3000)\n }catch(e){text(\'result\',\'查询失败，请检查管理端\')}\n}\nel(\'search\').onsubmit=e=>{e.preventDefault();query()};\n\nlet seed=1;function sim(){get(\'/api/sim?seed=\'+seed).then(d=>{const max=Math.max(...d.zones.map(z=>z.distance));\nconst z=d.zones.map(x=>`<tr><td>${x.name}</td><td>${x.distance}m</td><td>${x.free}/${x.capacity}<div class="bar"><i style="width:${100-100*x.free/x.capacity}%"></i></div></td><td>${x.rate>0?\'+\':\'\'}${x.rate}</td></tr>`).join(\'\');\nconst S=d.smart,N=d.nearest,pk=a=>a.picks.map(p=>`<span class="tag" style="margin:2px">${p.car}→${p.zone}</span>`).join(\'\');\n$(\'#sim\').innerHTML=`<div class="card"><b>结果对比</b><table><tr><th></th><th>AI推荐</th><th>只找最近</th></tr>\n<tr><td>平均距离</td><td>${S.avg_distance}m</td><td>${N.avg_distance}m</td></tr><tr><td>同一区域最多涌入</td><td>${S.max_same_zone}辆</td><td>${N.max_same_zone}辆</td></tr>\n<tr><td>${d.horizon}分钟内将停满的区域</td><td>${S.full_soon}个</td><td>${N.full_soon}个</td></tr></table>\n<p class="sub">模拟综合考虑距离、拥挤程度和已分配车辆，实际结果随场景变化。</p><div class="sub">AI分配</div>${pk(S)}<div class="sub" style="margin-top:6px">只找最近</div>${pk(N)}</div>\n<div class="card"><b>第1辆车的推荐过程：${d.first.zone} 区</b><div class="sub">${d.first.reason}</div><table><tr><th>区域</th><th>距离</th><th>占用</th><th>趋势</th><th>排队</th><th>代价</th></tr>\n${d.first.ranking.slice(0,5).map(r=>`<tr><td>${r.zone}</td><td>${r.parts.distance}</td><td>${r.parts.occupancy}</td><td>${r.parts.trend}</td><td>${r.parts.queue}</td><td><b>${r.cost}</b></td></tr>`).join(\'\')}</table></div>\n<div class="card"><b>20个区域现状</b><table><tr><th>区域</th><th>距离</th><th>空位/容量</th><th>趋势(辆/分)</th></tr>${z}</table></div>`}).catch(()=>text(\'sim\',\'模拟服务暂不可用\'))}\n$(\'#re\').onclick=()=>{seed++;sim()};\nlet toastTimer;\nfunction toast(value){\n clearTimeout(toastTimer);text(\'toast\',value);el(\'toast\').hidden=false;\n toastTimer=setTimeout(()=>el(\'toast\').hidden=true,3500)\n}\nlet speechId=\'\',cardLog=[],lastCard=\'\',filter=\'\',streamId=0;\nfunction drawStats(s){\n text(\'date\',s.date);\n const bins=Array.from({length:8},(_,i)=>s.hours.slice(3*i,3*i+3).reduce((a,h)=>[a[0]+h.entry,a[1]+h.exit,a[2]+h.fee],[0,0,0]));\n const colors=[\'#008475\',\'#3973b6\',\'#cf882b\'],tops=[0,1,2].map(k=>Math.max(1,...bins.map(b=>b[k])));\n tops[0]=tops[1]=Math.max(tops[0],tops[1]);\n html(\'stats\',`<div class="legend">${[\'入场 / 辆\',\'出场 / 辆\',\'应收 / 元\'].map((l,k)=>`<div style="color:${colors[k]}">${l}<b>${[s.entry,s.exit,s.fee][k]}</b></div>`).join(\'\')}</div><div class="chart">${bins.map((bin,i)=>`<div class="group"><div class="bars">${bin.map((v,k)=>`<i style="background:${colors[k]};height:${100*v/tops[k]}%"></i>`).join(\'\')}</div>${String(i*3).padStart(2,\'0\')}</div>`).join(\'\')}</div><p class="sub">每 3 小时一组，车次和金额分别缩放。应收按已出场记录计算，不代表实际收款。</p><details><summary>分时明细</summary><table><tr><th>时段</th><th>入场</th><th>出场</th><th>应收</th></tr>${bins.map((b,i)=>`<tr><td>${i*3}–${i*3+3} 时</td><td>${b[0]}</td><td>${b[1]}</td><td>¥${b[2]}</td></tr>`).join(\'\')}</table></details>`)\n}\nfunction members(d){\n text(\'count\',d.plates.length+\' 辆\');\n html(\'members\',d.plates.map(p=>`<div class="item"><b>${esc(p)}</b><button class="danger remove" data-plate="${esc(p)}">删除</button></div>`).join(\'\')||empty(\'暂无会员\'));\n all(\'.remove\').forEach(b=>b.onclick=()=>{if(confirm(\'确认删除会员 \'+b.dataset.plate+\'？\'))changeMember(\'delete\',b.dataset.plate)})\n}\nasync function changeMember(action,plate){\n try{\n  const d=await api(\'/api/members\',{action,plate});members(d);el(\'memberPlate\').value=\'\';notice(\'memberNote\',\'名单已保存，在线出入口将自动同步\')\n }catch(e){notice(\'memberNote\',e.message,true)}\n}\nel(\'memberForm\').onsubmit=e=>{e.preventDefault();changeMember(\'add\',el(\'memberPlate\').value)};\nasync function records(){\n const q=filter;\n try{\n  const d=await get(\'/api/records?plate=\'+encodeURIComponent(q));\n  if(filter!==q)return;\n  html(\'history\',d.rows.map(r=>`<details><summary><b>${esc(r.plate)}</b> <span class="tag">${esc(r.status)}</span> <small>${esc(r.exit||r.entry)}</small></summary>\n  <div class="sub">入场 ${esc(r.entry||\'—\')}<br>出场 ${esc(r.exit||\'—\')}</div>${r.found?cells([[\'时长\',r.duration],[\'应收\',\'¥ \'+r.fee]]):\'<small>缺少入场信息，无法计费</small>\'}\n  <div class="sub">入场卡号 ${esc(r.entry_card||\'—\')}<br>出场卡号 ${esc(r.exit_card||\'—\')}${r.charged!=null?\'<br>已扣 ¥ \'+yuan(r.charged):\'\'}</div>\n  <div class="pair mt">${r.photos.map(side=>`<button class="soft photo" data-id="${r.id}" data-side="${side}">${names[side]}抓拍</button>`).join(\'\')||\'<small>无抓拍照片</small>\'}<button class="danger deleteRecord" data-id="${r.id}">删除记录</button></div></details>`).join(\'\')||empty(\'暂无匹配记录\'));\n  all(\'.deleteRecord\').forEach(b=>b.onclick=async()=>{\n   const row=d.rows.find(x=>x.id===Number(b.dataset.id));\n   if(!row||!confirm(\'删除 \'+row.plate+\'（\'+row.status+\'，\'+(row.exit||row.entry)+\'）的进出记录及抓拍？统计同步扣除，不退款、不解绑。在场记录删除后无法正常刷卡出场。不可撤销。\'))return;\n   b.disabled=true;\n   try{\n    await api(\'/api/records/delete\',{id:row.id,plate:row.plate,status:row.status,confirm:true});\n    text(\'result\',\'\');toast(\'记录已删除\');management()\n   }catch(e){toast(e.message);b.disabled=false;records()}\n  });\n  all(\'.photo\').forEach(b=>b.onclick=()=>zoom(\'/api/photo?id=\'+b.dataset.id+\'&side=\'+b.dataset.side,names[b.dataset.side]+\'抓拍\'))\n }catch(e){text(\'history\',e.message)}\n}\nel(\'zoom\').onerror=()=>text(\'caption\',\'照片已不存在或暂时无法读取\');\nel(\'filter\').onsubmit=e=>{e.preventDefault();filter=el(\'key\').value.trim();records()};\nsetInterval(()=>{\n if(tab!==\'manage\'||document.hidden||el(\'stats\').querySelector(\'details[open]\'))return;\n get(\'/api/stats\').then(drawStats).catch(e=>text(\'stats\',e.message))\n},10000);\nlet wallet=null,writing=false,walletSeq=0,transfer=null;\nconst yuan=n=>(n/100).toFixed(2);\nfunction showWallet(){\n const uid=el(\'uid\').value.trim().replace(/^0+(?=\\d)/,\'\');\n text(\'cardInfo\',wallet&&uid?((wallet.fixed[uid]||\'未绑定\')+\' · 余额 ¥ \'+yuan(wallet.money[uid]||0)):\'\');\n return uid\n}\nel(\'uid\').oninput=showWallet;\nel(\'useUid\').onclick=()=>{\n if(!cardLog.length)return toast(\'请先在设备演示中读卡\');\n el(\'uid\').value=cardLog[0].uid;showWallet()\n};\nasync function wallets(body){\n if(writing)return;\n const seq=++walletSeq;\n writing=!!body;\n try{\n  const d=await api(\'/api/cards\',body);\n  if(seq!==walletSeq)return;\n  wallet=d;showWallet();\n  if(body){\n   if(body.action===\'recharge\'){transfer=null;el(\'amount\').value=\'\'}\n   text(\'walletNote\',({bind:\'已绑定\',unbind:\'已解绑，余额保留\',recharge:\'充值成功，余额 ¥ \'+yuan(d.money[body.uid]||0)})[body.action]+\' · \'+body.uid)\n  }\n  html(\'pairs\',[...new Set([...Object.keys(d.fixed),...Object.keys(d.money)])].map(uid=>`<div class="item"><b>${esc(d.fixed[uid]||\'未绑定\')} · ¥ ${yuan(d.money[uid]||0)}</b><div class="row mt"><button class="soft" data-pick="${uid}">${uid}</button>${d.fixed[uid]?`<button class="danger" data-free="${uid}">解绑</button>`:\'\'}</div></div>`).join(\'\')||empty(\'暂无停车卡\'));\n  all(\'[data-pick]\').forEach(b=>b.onclick=()=>{el(\'uid\').value=b.dataset.pick;showWallet();el(\'amount\').focus()});\n  all(\'[data-free]\').forEach(b=>b.onclick=()=>{\n   const uid=b.dataset.free,plate=d.fixed[uid];\n   if(confirm(\'解绑 \'+uid+\' 与 \'+plate+\'？卡余额保留。\'))wallets({action:\'unbind\',uid,plate})\n  });\n  html(\'ledger\',d.history.map(r=>`<div class="item"><b>${r.kind} ${r.cents>0?\'+\':\'\'}${yuan(r.cents)} 元</b><small>${r.uid} · ${r.time}</small></div>`).join(\'\')||empty(\'暂无收支\'))\n }catch(e){if(seq===walletSeq)text(\'walletNote\',e.message)}\n finally{if(seq===walletSeq)writing=false}\n}\nel(\'refreshWallet\').onclick=()=>wallets();\nel(\'bindCard\').onclick=()=>wallets({action:\'bind\',uid:showWallet(),plate:el(\'pairPlate\').value});\nel(\'recharge\').onclick=()=>{\n const uid=showWallet(),amount=el(\'amount\').value.trim();\n if(writing)return;\n if(!/^\\d{1,10}$/.test(uid)||Number(uid)>4294967295||!/^\\d{1,5}(\\.\\d{1,2})?$/.test(amount)||+amount<=0||+amount>10000)return text(\'walletNote\',\'请核对卡号和金额（0.01 至 10000 元）\');\n if(!confirm(\'向卡号 \'+uid+\'（\'+(wallet?.fixed[uid]||\'未绑定\')+\'）充值 \'+Number(amount).toFixed(2)+\' 元演示余额？\'))return;\n if(!transfer||transfer.uid!==uid||transfer.amount!==amount)transfer={action:\'recharge\',uid,amount,token:Array.from(crypto.getRandomValues(new Uint32Array(4))).join(\'-\')};\n wallets(transfer)\n};\nfunction management(){\n wallets();\n get(\'/api/stats\').then(drawStats).catch(e=>text(\'stats\',e.message));\n get(\'/api/members\').then(members).catch(e=>text(\'members\',e.message));records()\n}\nel(\'volume\').oninput=()=>text(\'volText\',el(\'volume\').value+\' / 15\');\nel(\'angle\').oninput=()=>text(\'degrees\',el(\'angle\').value+\'°\');\nasync function say(play){\n try{\n  speechId=\'\';\n  const d=await api(\'/api/speech\',{volume:Number(el(\'volume\').value),text:play?el(\'sentence\').value.trim():\'\',play});\n  speechId=play?d.id:\'\';notice(\'audio\',play?d.message:\'已保存播报音量\')\n }catch(e){notice(\'audio\',e.message,true)}\n}\nel(\'speak\').onclick=()=>say(true);el(\'saveVol\').onclick=()=>say(false);\nfunction drawCards(){\n el(\'cards\').className=cardLog.length?\'\':\'empty\';\n html(\'cards\',cardLog.map(c=>`<div class="item"><b>${esc(c.uid)}</b><small>${names[c.target]} · ${c.time}</small></div>`).join(\'\')||\'尚未读卡\')\n}\nel(\'clearCards\').onclick=()=>{cardLog=[];lastCard=\'\';drawCards()};\nfunction distance(d){\n text(\'cm\',d==null?\'无回波\':d.toFixed(1)+\' cm\');\n el(\'progress\').style.width=(d==null?0:Math.min(100,d))+\'%\';\n el(\'progress\').style.background=d<10?\'#cf4843\':\'#0b9e86\'\n}\nconst streamLabels={status:\'实时测距\',poll_card:\'连续读卡\',frame:\'打开预览\'};\nfunction controls(){\n el(\'device\').disabled=!!until||busy;el(\'start\').hidden=!!until;el(\'end\').hidden=!until;\n text(\'mode\',until?\'演示中 · \'+Math.max(0,Math.ceil((until-Date.now())/1000))+\' 秒\':\'未进入\');\n all(\'[data-act]\').forEach(b=>b.disabled=busy||(!until&&b.dataset.act!==\'start\'));\n all(\'.stream\').forEach(b=>{\n  const kind=b.dataset.stream;b.disabled=!until||(busy&&stream!==kind);b.textContent=stream===kind?\'停止采集\':streamLabels[kind]\n })\n}\nfunction stopStream(){stream=\'\';streamId++;controls()}\nfunction clearGate(){\n until=0;stopStream();lastCard=\'\';el(\'previewBox\').hidden=true;el(\'preview\').removeAttribute(\'src\');\n text(\'ocr\',\'\');text(\'motor\',\'\');distance(null);text(\'cm\',\'—\')\n}\nel(\'device\').onchange=()=>{clearGate();notice(\'notice\',\'清空识别区后进入演示\')};\nel(\'preview\').onclick=()=>zoom(el(\'preview\').src,el(\'photoTime\').textContent);\nasync function operate(action,auto=false){\n if(busy)return false;\n if(!auto)stopStream();\n const target=el(\'device\').value,side=names[target]+\'端\',angle=Number(el(\'angle\').value);\n const motor=[\'open\',\'close\',\'angle\'].includes(action);\n if(motor&&!confirm(side+\'将转至 \'+({open:160,close:60,angle})[action]+\'°，确认行程无遮挡？\'))return false;\n busy=true;controls();\n if(action===\'ocr\')notice(\'ocr\',\'正在识别新画面…\');\n if(action===\'read\')toast(\'请在 5 秒内贴卡\');\n if(!auto)notice(\'notice\',action===\'read\'?\'请在 5 秒内贴卡\':action===\'ocr\'?\'正在识别新画面…\':\'等待\'+side+\'回执…\');\n try{\n  while(watching)await wait(70);\n  if(auto&&(document.hidden||!stream||tab!==\'devices\'))return false;\n  const sent=Date.now();\n  const d=await api(\'/api/demo\',{target,action,angle},action===\'ocr\'?56000:16000);\n  if(action===\'end\')clearGate();else until=sent+30000;\n  if(d.image){\n   el(\'preview\').src=\'data:image/jpeg;base64,\'+d.image;el(\'previewBox\').hidden=false;\n   text(\'photoTime\',side+\' · \'+now())\n  }\n  if(d.plate)notice(\'ocr\',\'本次识别 · \'+d.plate);\n  if(\'uid\' in d){\n   if(d.uid&&(!auto||d.uid!==lastCard)){\n    cardLog.unshift({uid:d.uid,time:now(),target});cardLog.length=Math.min(cardLog.length,20);drawCards()\n   }\n   lastCard=d.uid\n  }\n  if(\'distance\' in d)distance(d.distance);\n  if(motor)notice(\'motor\',d.message);\n  notice(\'notice\',auto?\'正在采集 · \'+streamLabels[action]:d.message||\'拍摄完成\');\n  return true\n }catch(e){\n  toast(e.message);\n  if(action===\'ocr\')notice(\'ocr\',e.message,true);\n  if(motor)notice(\'motor\',e.message,true);\n  if(e.message.includes(\'先进入\'))clearGate();\n  notice(\'notice\',e.message,true);return false\n }finally{busy=false;controls()}\n}\nasync function repeat(action){\n if(stream===action){stopStream();notice(\'notice\',\'已停止采集\');return}\n stopStream();const id=streamId;stream=action;streamUntil=Date.now()+30000;lastCard=\'\';controls();\n while(id===streamId&&Date.now()<streamUntil&&tab===\'devices\'&&!document.hidden&&until){\n  if(!await operate(action,true)){if(id===streamId)stopStream();return}\n  await wait(action===\'frame\'?650:420)\n }\n if(id===streamId){stopStream();notice(\'notice\',\'已停止采集\')}\n}\nall(\'[data-act]\').forEach(b=>b.onclick=()=>operate(b.dataset.act));\nall(\'[data-stream]\').forEach(b=>b.onclick=()=>repeat(b.dataset.stream));\ndocument.addEventListener(\'visibilitychange\',()=>{if(document.hidden)stopStream()});\nsetInterval(()=>{\n if(until&&Date.now()>=until&&!busy){clearGate();notice(\'notice\',\'演示已超时，请重新进入\')}\n controls()\n},500);\nall(\'[data-go]\').forEach(b=>b.onclick=()=>{\n const next=b.dataset.go;\n if(tab===\'devices\'&&next!==\'devices\'&&(until||busy)){stopStream();notice(\'notice\',\'请先确认闸杆位置，再点结束演示\');window.scrollTo(0,0);return}\n clearTimeout(searchTimer);tab=next;\n all(\'section\').forEach(x=>x.classList.toggle(\'on\',x.id===tab));\n all(\'nav button\').forEach(x=>x.classList.toggle(\'on\',x.dataset.go===tab));\n window.scrollTo(0,0);\n if(tab===\'manage\')management();\n if(tab===\'query\'&&el(\'plate\').value)query();\n if(tab===\'ai\'&&!el(\'sim\').innerHTML)sim()\n});\ncontrols();refresh();watch();\n</script></body></html>\n'


def make_handler(query, lot, sim, demo=None, center=None):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # keep the board's console quiet

        def _send(self, code, body, kind):
            data = body if isinstance(body,bytes) else body.encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Frame-Options', 'DENY')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('Referrer-Policy', 'no-referrer')
            self.send_header('Content-Security-Policy', "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            kind = 'application/json; charset=utf-8'
            if self.path not in ('/api/demo','/api/members','/api/speech','/api/records/delete','/api/cards') or demo is None:
                return self._send(404,'{}',kind)
            origin = self.headers.get('Origin')
            if origin and origin!='http://'+self.headers.get('Host',''):
                return self._send(403,'{}',kind)
            try:
                length = int(self.headers.get('Content-Length','0'))
                if self.headers.get_content_type()!='application/json' or not 0<length<=1024:
                    return self._send(400,'{}',kind)
                self.connection.settimeout(5)
                data = json.loads(self.rfile.read(length).decode())
                if not isinstance(data,dict):
                    return self._send(400,'{}',kind)
                if self.path=='/api/demo':
                    code,result = demo.request(data.get('target'),data.get('action'),data.get('angle'))
                elif center is None:
                    return self._send(503,'{}',kind)
                elif self.path=='/api/cards':
                    code,result=200,center.cards(data)
                elif self.path=='/api/records/delete':
                    code,result=200,center.delete_record(data)
                elif self.path=='/api/members':
                    code,result=200,center.members(data.get('action'),data.get('plate'))
                else:
                    code,result=200,center.speech(data)
            except ValueError as exc:
                return self._send(400,json.dumps({'error':str(exc)[:96]}),kind)
            except Exception:
                return self._send(503,json.dumps({'error':'服务繁忙，请稍后再试'}),kind)
            self._send(code,json.dumps(result,ensure_ascii=False),kind)

        def do_GET(self):
            url = urlparse(self.path)
            args = parse_qs(url.query)
            try:
                if url.path in ('/', '/index.html'):
                    return self._send(200, PAGE, 'text/html; charset=utf-8')
                if url.path=='/api/home' and center:
                    result=dict(center.snapshot(),lot=lot())
                    if center.store:
                        result['rows']=center.records()[:4]
                elif url.path=='/api/cards' and center:
                    result=center.cards()
                elif url.path=='/api/records' and center:
                    result={'rows':center.records((args.get('plate') or [''])[0][:16])}
                elif url.path=='/api/stats' and center:
                    result=center.stats()
                elif url.path=='/api/members' and center:
                    result=center.members()
                elif url.path=='/api/photo' and center:
                    image=center.photo((args.get('id') or [''])[0],(args.get('side') or [''])[0])
                    return self._send(200,image,'image/jpeg') if image else self._send(404,'{}','application/json')
                elif url.path == '/api/query':
                    result = query((args.get('plate') or [''])[0][:12])
                elif url.path == '/api/lot':
                    result = lot()
                elif url.path == '/api/sim':
                    seed = (args.get('seed') or ['1'])[0]
                    result = sim(int(seed) if seed.isdigit() else 1)
                else:
                    return self._send(404, '{"error":"not found"}', 'application/json')
                self._send(200, json.dumps(result, ensure_ascii=False), 'application/json; charset=utf-8')
            except Exception as exc:  # a bad request must never stop the management end
                self._send(500, json.dumps({'error':'数据暂不可用，请检查管理端存储'}), 'application/json')
    return Handler


def start_web(port, query, lot, sim, log=print, demo=None, center=None):
    """后台线程启动网页服务；端口被占用时依次试后面4个端口，都不行只记录日志，不影响管理端主程序。"""
    server = None
    for candidate in range(port, port + 5):  # SIoT already uses 8080; skip any other taken port
        try:
            server = ThreadingHTTPServer(('0.0.0.0', candidate), make_handler(query, lot, sim, demo, center))
            break
        except OSError as exc:
            log('WEB port %s busy: %s' % (candidate, type(exc).__name__))
    if server is None:
        return None
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log('WEB phone query at port %s' % server.server_address[1])
    return server

# 功能：管理端界面：实时页（三终端在线、入口/出口两栏流程与抓拍、车位分布）、出入库记录列表页、记录详情页。
# 运行环境：行空板M10 unihiker GUI + Pillow；由构建工具嵌入控制端程序。界面回调只入队，由主循环处理。
# 按键：A/B优先使用GUI按键事件（不初始化PinPong）；列表每行“详情”、详情页“删除记录/确认删除/取消”为触摸按钮。切换页面时整屏重建控件。
import queue

CUI_TITLE = '智能停车系统·管理端'
CUI_PHOTO = (112, 74)
CUI_MAP = (240, 76)
CUI_MAP_Y = 226
CUI_LANE_X = {'entry': 0, 'exit': 120}
CUI_SLOT = {None: '#94A3B8', True: '#DC2626', False: '#16A34A'}
CUI_TONE = {'idle': '#155E75', 'detect': '#B45309', 'busy': '#1D4ED8', 'error': '#B91C1C',
            'wait': '#C2410C', 'done': '#15803D'}
CUI_STATUS = {'在场': '#C2410C', '已出场': '#15803D', '无入场记录': '#B91C1C'}
CUI_ROWS = 5


def cui_slot_box(index):
    x, y = 4 + (index % 5) * 47, 2 + (index // 5) * 38
    return x, y, x + 43, y + 34


def card_text(value):
    return value if value else '--'


def record_tag(row):
    tag = row['status']
    if '会员' in (row['entry_card'], row['exit_card']):
        tag += '·会员'
    elif row['entry_manual'] or row['exit_manual']:
        tag += '·手动'
    return tag


class ControllerScreen:
    def __init__(self, gui, Image, slots):
        self.gui, self.Image, self.slots = gui, Image, tuple(slots)[:10]
        self.blank = Image.new('RGB', CUI_PHOTO, '#CBD5E1')
        self.events = queue.Queue(32)
        self.page, self.w, self.keys = None, {}, 'none'
        self.bind_keys()

    # ---------- input ----------
    def push(self, *event):
        try:
            self.events.put_nowait(event)
        except queue.Full:
            pass

    def bind_keys(self):
        gui = self.gui
        try:
            if hasattr(gui, 'on_a_click') and hasattr(gui, 'on_b_click'):
                gui.on_a_click(lambda *a: self.push('a'));gui.on_b_click(lambda *a: self.push('b'))
                self.keys = 'gui'
            elif hasattr(gui, 'on_key_click'):
                gui.on_key_click('a', lambda *a: self.push('a'));gui.on_key_click('b', lambda *a: self.push('b'))
                self.keys = 'key'
        except Exception:
            self.keys = 'none'

    # ---------- helpers ----------
    def _clear(self, title):
        self.gui.clear()
        self.w = {}
        self.gui.draw_image(x=0, y=0, image=self.Image.new('RGB', (240, 30), '#0F3D4C'))
        self.gui.draw_text(x=120, y=15, text=title, origin='center', font_size=12, color='#FFFFFF')

    def _fit(self, path, size):
        image = self.Image.new('RGB', size, '#CBD5E1')
        if not path:
            return image, False
        try:
            with self.Image.open(path) as source:
                photo = source.convert('RGB')
            photo.thumbnail(size)
            image.paste(photo, ((size[0] - photo.width) // 2, (size[1] - photo.height) // 2))
            return image, True
        except (OSError, ValueError):
            return image, False

    def map_image(self, values):
        from PIL import ImageDraw
        image = self.Image.new('RGB', CUI_MAP, '#FFFFFF')
        draw = ImageDraw.Draw(image)
        for i, slot in enumerate(self.slots):
            box = cui_slot_box(i)
            if hasattr(draw, 'rounded_rectangle'):
                draw.rounded_rectangle(box, 6, fill=CUI_SLOT[values.get(slot)])
            else:
                draw.rectangle(box, fill=CUI_SLOT[values.get(slot)])
        return image

    # ---------- live page ----------
    def show_live(self):
        self._clear(CUI_TITLE)
        self.page = 'live'
        g, w = self.gui, self.w
        w['nodes'] = {}
        for i, (key, name) in enumerate((('entry', '入口端'), ('exit', '出口端'), ('parking', '检测端'))):
            g.draw_text(x=40 + i * 80, y=39, text=name, origin='center', font_size=8, color='#475569')
            w['nodes'][key] = g.draw_text(x=40 + i * 80, y=55, text='● 离线', origin='center', font_size=9, color='#DC2626')
        w['status'], w['plate'], w['photo'], w['empty'] = {}, {}, {}, {}
        for key, title, strip in (('entry', '入口', '#0E7490'), ('exit', '出口', '#4338CA')):
            x = CUI_LANE_X[key]
            g.draw_image(x=x + 2, y=66, image=self.Image.new('RGB', (116, 140), '#F1F5F9'))
            g.draw_image(x=x + 2, y=66, image=self.Image.new('RGB', (116, 18), strip))
            g.draw_text(x=x + 60, y=75, text=title, origin='center', font_size=9, color='#FFFFFF')
            w['status'][key] = g.draw_text(x=x + 60, y=95, text='', origin='center', font_size=11, color='#155E75')
            w['plate'][key] = g.draw_text(x=x + 60, y=114, text='--', origin='center', font_size=11, color='#0F172A')
            w['photo'][key] = g.draw_image(x=x + 4, y=128, image=self.blank)
            w['empty'][key] = g.draw_text(x=x + 60, y=165, text='暂无抓拍', origin='center', font_size=8, color='#64748B')
        w['count'] = g.draw_text(x=6, y=210, text='车位分布', font_size=8, color='#334155')
        w['map'] = g.draw_image(x=0, y=CUI_MAP_Y, image=self.Image.new('RGB', CUI_MAP, '#FFFFFF'))
        for i, slot in enumerate(self.slots):
            x0, y0, x1, y1 = cui_slot_box(i)
            g.draw_text(x=(x0 + x1) // 2, y=CUI_MAP_Y + (y0 + y1) // 2, text=slot, origin='center', font_size=10, color='#FFFFFF')
        w['footer'] = g.draw_text(x=120, y=309, text='', origin='center', font_size=7, color='#64748B')
        self.shown = {'entry': None, 'exit': None}
        self.map_key = None
        self.cache = {}

    def _set(self, name, widget, **values):
        # Avoid redundant Tk updates every loop; only push real changes.
        if self.cache.get(name) != values:
            self.cache[name] = values
            widget.config(**values)

    def update_live(self, links, lanes, values, count_text, footer, footer_color='#64748B'):
        if self.page != 'live':
            return
        w = self.w
        for key, online in links.items():
            self._set('n' + key, w['nodes'][key], text='● 在线' if online else '● 离线',
                      color='#16A34A' if online else '#DC2626')
        for key, (text, tone, plate, image) in lanes.items():
            self._set('s' + key, w['status'][key], text=text, color=CUI_TONE[tone])
            self._set('p' + key, w['plate'][key], text=plate)
            if image is not self.shown[key]:
                self.shown[key] = image
                w['photo'][key].config(image=image)
                w['empty'][key].config(text='暂无抓拍' if image is self.blank else '')
        key = tuple(values.get(s) for s in self.slots)
        if key != self.map_key:
            self.map_key = key
            w['map'].config(image=self.map_image(values))
        self._set('count', w['count'], text=('车位分布  ' + count_text)[:32])
        self._set('footer', w['footer'], text=footer, color=footer_color)

    # ---------- records ----------
    def show_list(self, rows, index, pages, total):
        self._clear('智能停车系统·后台端')
        self.page = 'list'
        g = self.gui
        g.draw_text(x=120, y=42, text='共%d条  第%d/%d页' % (total, index + 1, max(1, pages)), origin='center',
                    font_size=8, color='#475569')
        if not rows:
            g.draw_text(x=120, y=160, text='暂无出入库记录', origin='center', font_size=11, color='#94A3B8')
        for i, row in enumerate(rows[:CUI_ROWS]):
            y = 54 + i * 48
            g.draw_image(x=4, y=y, image=self.Image.new('RGB', (232, 44), '#F1F5F9'))
            g.draw_text(x=10, y=y + 3, text=row['plate'], font_size=11, color='#0F172A')
            tag = record_tag(row)
            g.draw_text(x=104, y=y + 6, text=tag, font_size=7, color=CUI_STATUS.get(row['status'], '#475569'))
            g.draw_text(x=10, y=y + 25, text='入 ' + clock(row['entry_time']), font_size=7, color='#475569')
            g.draw_text(x=100, y=y + 25, text='出 ' + clock(row['exit_time']), font_size=7, color='#475569')
            record_id = row['id']
            g.add_button(x=192, y=y + 7, w=40, h=30, text='详情', onclick=lambda rid=record_id: self.push('detail', rid))
        g.draw_text(x=120, y=309, text='A 返回实时页    B 下一页', origin='center', font_size=8, color='#64748B')

    def show_detail(self, row, entry_path, exit_path, confirm=False):
        self._clear('智能停车系统·后台端')
        self.page = 'detail'
        g = self.gui
        g.draw_text(x=120, y=50, text=row['plate'], origin='center', font_size=16, color='#0F172A')
        tag = record_tag(row)
        g.draw_text(x=120, y=75, text=tag, origin='center', font_size=9, color=CUI_STATUS.get(row['status'], '#475569'))
        # Fixed columns so 入库/出库 and 卡号 line up regardless of text length (e.g. "--").
        for y, label, value, card in ((90, '入库', row['entry_time'], row['entry_card']),
                                      (108, '出库', row['exit_time'], row['exit_card'])):
            g.draw_text(x=8, y=y, text=label, font_size=8, color='#64748B')
            g.draw_text(x=40, y=y, text=clock(value), font_size=8, color='#334155')
            g.draw_text(x=128, y=y, text='卡号', font_size=8, color='#64748B')
            g.draw_text(x=160, y=y, text=card_text(card)[:10], font_size=8, color='#334155')
        for key, path, x in (('入库照片', entry_path, 4), ('出库照片', exit_path, 124)):
            g.draw_text(x=x + 56, y=136, text=key, origin='center', font_size=8, color='#475569')
            image, ok = self._fit(path, (112, 84))
            g.draw_image(x=x, y=146, image=image)
            if not ok:
                g.draw_text(x=x + 56, y=188, text='无照片', origin='center', font_size=8, color='#64748B')
        record_id = row['id']
        if confirm:
            # Two-step deletion: a single stray tap can never remove a record.
            g.draw_text(x=120, y=246, text='确认删除这条记录及照片？', origin='center', font_size=9, color='#B91C1C')
            g.add_button(x=16, y=262, w=96, h=32, text='确认删除', onclick=lambda: self.push('delete_yes', record_id))
            g.add_button(x=128, y=262, w=96, h=32, text='取消', onclick=lambda: self.push('delete_no', record_id))
        else:
            g.add_button(x=80, y=250, w=80, h=32, text='删除记录', onclick=lambda: self.push('delete', record_id))
        g.draw_text(x=120, y=309, text='A / B 返回记录列表', origin='center', font_size=8, color='#64748B')

# -*- coding: utf-8 -*-
# 主要功能：入口/出口独立完成车辆确认、拍照识别、刷卡放行和离车落杆；控制端分别管理出入流程。
# 运行设备：三块行空板M10及一块ESP32车位端；控制端运行SIoT V2，入口显示剩余车位与引导。
# 车位：接收全量快照与最小联网测试消息；控制端回复测试回执，未知车位不计作空闲。
# 入口接线：RFID I2C；Trig=P21、Echo=P22、舵机=P23。参数在CONFIG中修改。
# 网络：MQTT1883；控制端用127.0.0.1，出入口自动发现管理端；百度服务需互联网。
# 操作：默认手动预览，A切换自动模式，B拍照；连续2秒有车、连续3秒无车。
# 会员：京A88888、京A66666等会员车识别后免刷卡自动抬杆；后台端members表为准并同步到入口/出口，入口/出口CONFIG保留默认名单。
# 播报（后台端音箱，最大音量）：普通车“欢迎光临 车牌 请刷卡”→刷卡“刷卡成功 请小心驾驶”；会员“欢迎光临 尊贵的会员用户 车牌 请小心驾驶”；
#   手动放行“已手动放行 请小心驾驶”；出口把“请小心驾驶”换为交通安全提示语。
# 管理端：实时页（三终端在线、入口/出口两栏流程+抓拍、车位分布）；出入库记录存SQLite最多30条，详情页可删除；A/B键：对应端有车=手动入场/出场，无车=实时页/记录页。
# 入口/出口端：大字提示与车牌；空闲显示车位图，车靠近后显示摄像头；底部测距/刷卡/闸杆三栏。管理端手动放行须本车仍在识别区。
# AI引导：只在管理端计算(parking_ai)。入口刷卡/会员/手动放行事件到达时，管理端为该车选定推荐车位并预约60秒，入库时存入数据库，手机可查；入口/出口屏幕不变。
# 手机查询：管理端内置网页 http://管理端IP:8899 ，输入车牌查停车时长、费用(1秒按1分钟演示)、推荐车位，另有20区域推荐模拟。
# 自动发现：管理端在UDP 18830发送广播、组播和Wi-Fi网段内的单播信标；出入口优先连接上次成功地址，离线时收到校验通过的新地址立即改连，换手机热点无需改IP。
# 启动：开机早期先等待系统稳定与显示就绪、单实例锁、异常5秒后自动重启；每60秒写心跳日志。
# 退出：长按Home(>5秒)、Mind+停止或Ctrl+C时释放摄像头/舵机/RFID/MQTT/数据库，清除锁文件与照片缓存，不自动重启；出入库记录与日志保留。
# 每2秒查询两端状态，超过5秒无实时上报判离线；状态变化立即上报，不伪造离线端传感器值。
# 协议：同主题上线/遗嘱、小分片照片、刷卡/抬杆/落杆完成事件；落杆上报为空闲收尾例外。
# 展示：抬杆完成=已放行，落杆完成=已入库，3秒恢复默认页；状态按车辆ID和阶段防回退。
# 控制端不初始化PinPong/摄像头；启动阶段和异常写入/root/smart-parking/logs/controller-startup.log。
# 导出含本地凭据，不得公开上传。停止程序使用Mind+或Home菜单。
"""Vehicle-gated demonstration workflow with controller presence diagnostics."""
import json
import ipaddress
import hmac
import os
import logging
import logging.handlers
import sys
import base64
import io
import math
import queue
import subprocess
import threading
import time
import uuid
from pathlib import Path








CONFIG = {'role': 'sensor',
 'mqtt_host': '',
 'mqtt_port': 1883,
 'mqtt_user': 'siot',
 'mqtt_password': '',
 'api_key': '',
 'secret_key': '',
 'audio_device': 'default',
 'rfid_address': 47,
 'camera_index': 0,
 'camera_width': 320,
 'camera_height': 240,
 'camera_fps': 30,
 'preview_fps': 15,
 'photo_dir': '/root/smart-parking/photos',
 'gate_open_angle': 160,
 'gate_closed_angle': 60,
 'close_delay': 3.0,
 'arrival_delay': 2.0,
 'parking_slots': ['A1', 'A2', 'A3', 'A4', 'A5', 'B1', 'B2', 'B3', 'B4', 'B5'],
 'member_plates': ['京A88888', '京A66666'],
 'speech_volume': 15,
 'speech_speed': 6,
 'mixer_percent': 90,
 'auto_discovery': True,
 'discovery_port': 18830,
 'web_port': 8899,
 'fee_time_scale': 60,
 'zone_distance': {'A': 20, 'B': 45},
 'servo_mode': 'disabled',
 'servo_left': 60,
 'servo_right': 120,
 'servo_neutral': 90,
 'enable_plate': True,
 'wifi_ssid': '',
 'wifi_password': '',
 'discovery_key': '',
 'demo_key': ''}
STATE_TOPIC = "siot/parking_sensor_state"
ACK_TOPIC = "siot/parking_sensor_ack"
PRESENCE_TOPIC = "siot/parking_entry_presence"


class PresenceView:
    """Retained reports are history; only live reports confirm the current connection."""
    def __init__(self):
        self.label = '等待入口连接'
        self.last = None
        self.session = None

    def accept(self, msg, retained=False):
        if (msg.get('type') != 'presence' or msg.get('source') != 'entry'
                or msg.get('status') not in ('online','offline')
                or not isinstance(msg.get('session'),str)):
            return False
        if msg['status']=='offline' and self.session and self.session!=msg['session']:
            return False
        self.session=msg['session']
        self.label = ('上次报告在线，待确认' if retained else '入口MQTT在线') if msg['status']=='online' else '入口MQTT离线'
        if not retained:
            self.last=time.strftime('%H:%M:%S')
        return True


def photo_payload(frame, monitor=False):
    """Encode the exact OCR frame as a small display image, not a video stream."""
    import cv2
    h,w=frame.shape[:2]
    scale=min(1,192/w,144/h) if monitor else min(1,320/w,240/h)
    small=cv2.resize(frame,(max(1,int(w*scale)),max(1,int(h*scale))))
    for quality in ((48,32,20) if monitor else (70,50,30)):
        ok,jpeg=cv2.imencode('.jpg',small,[cv2.IMWRITE_JPEG_QUALITY,quality])
        if ok and len(jpeg)<=(12000 if monitor else 48000):
            return base64.b64encode(jpeg.tobytes()).decode('ascii')
    return None


def decode_photo(value):
    """Bound both wire size and pixel dimensions before decompressing."""
    from PIL import Image
    if not isinstance(value,str) or len(value)>64000:
        raise ValueError('照片数据无效或过大')
    raw=base64.b64decode(value,validate=True)
    with Image.open(io.BytesIO(raw)) as source:
        if source.format!='JPEG' or not (0<source.width<=320 and 0<source.height<=240):
            raise ValueError('照片尺寸或格式不支持')
        return source.convert('RGB')


SLOT_COLORS={None:'#94A3B8',True:'#DC2626',False:'#16A34A'}


GATE_PANEL=(240,140)
GATE_PANEL_Y=120
TONE_COLORS={'idle':'#155E75','detect':'#B45309','busy':'#1D4ED8','error':'#B91C1C','wait':'#C2410C','done':'#15803D'}


def gate_headline(device,phase,visit_id,confirming,auto,status,done,leaving=False,member=False):
    """Driver-facing headline for entry/exit; technical status stays in the small detail row."""
    word='入场' if device=='entry' else '出场'
    if done:return ('入库成功' if device=='entry' else '出库成功'),'done'
    if leaving:return ('正在入库' if device=='entry' else '正在出库'),'busy'
    if visit_id is None:
        if confirming:return '检测到车辆','detect'
        return ('欢迎光临' if device=='entry' else '一路顺风'),'idle'
    if phase=='preview':
        if status.startswith('车牌不正确'):return '车牌不正确，请检查','error'
        if status.startswith('识别接口异常'):return '识别接口异常，请检查','error'
        if status.startswith('识别失败'):return '识别失败 请重拍','error'
        if status.startswith('摄像头失败'):return '摄像头异常','error'
        return ('自动识别中' if auto else '请按B拍照'),'busy'
    if phase=='ocr':return '车牌识别中','busy'
    if member and phase in ('card','open'):return '欢迎会员用户','done'
    if phase=='card':return '请刷卡'+word,'wait'
    if phase=='open':return '请通行','done'
    return ('欢迎光临' if device=='entry' else '一路顺风'),'idle'


EXIT_SAFETY='北京市第三交通委提醒您：道路千万条，安全第一条，行车不规范，亲人两行泪'


def spoken_plate(plate):
    """京A88888 -> 京A，8 8 8 8 8: one short pause after the prefix; spaces keep digits
    read one by one (not as 八万八千…) without the long comma pauses."""
    text=normalize_plate(plate)
    return text[:2]+'，'+' '.join(text[2:]) if len(text)>2 else text


def announcement(kind,source,plate=None):
    """Announcement text for plate/member/card/manual events at entry or exit."""
    tail='请小心驾驶' if source=='entry' else EXIT_SAFETY
    greeting='欢迎光临' if source=='entry' else '祝您一路顺风'  # exit greeting
    if kind=='member':return '%s，尊贵的会员用户，%s，%s' % (greeting,spoken_plate(plate),tail)
    if kind=='plate':return '%s，%s，请刷卡' % (greeting,spoken_plate(plate))
    if kind=='card':return '刷卡成功，'+tail
    if kind=='manual':return '已手动放行，'+tail
    return None


def set_mixer(percent):
    """Best-effort louder system output; mixer control names differ between images."""
    if not percent:return 'skip'
    for control in ('Master','PCM','Speaker','Headphone','Lineout'):
        try:
            if subprocess.run(['amixer','-q','sset',control,'%d%%' % percent],timeout=3,
                              stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0:
                return control
        except (OSError,subprocess.SubprocessError):
            return 'unavailable'
    return 'none'


def safe_put(target,item):
    """Never let a full queue crash the main loop (which would trigger a restart)."""
    try:
        target.put_nowait(item);return True
    except queue.Full:
        return False


DISCOVERY_PORT=18830
DISCOVERY_GROUP='239.255.18.83'  # Local multicast group, never an MQTT broker address.


def wifi_interface(output=None):
    """Read the Wi-Fi prefix via Linux ioctl; retain iproute2 as a fallback."""
    if output is None:
        try:
            import fcntl, socket, struct
            with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
                for _,name in socket.if_nameindex():
                    if not name.startswith('wl'):
                        continue
                    request=struct.pack('256s',name.encode()[:15])
                    try:
                        host=socket.inet_ntoa(fcntl.ioctl(sock,0x8915,request)[20:24])
                        mask=socket.inet_ntoa(fcntl.ioctl(sock,0x891b,request)[20:24])
                        if lan_address(host):
                            return ipaddress.IPv4Interface(host+'/'+mask)
                    except (OSError,ValueError):
                        continue
        except (OSError,ImportError,AttributeError):
            pass
        try:
            output=subprocess.run(['ip','-o','-4','addr','show','scope','global'],
                                  capture_output=True,text=True,timeout=2,check=True).stdout
        except (OSError,subprocess.SubprocessError):
            return None
    for line in output.splitlines():
        fields=line.split()
        if len(fields)<4 or not fields[1].startswith('wl') or fields[2]!='inet':
            continue
        try:
            interface=ipaddress.IPv4Interface(fields[3])
        except ValueError:
            continue
        if lan_address(str(interface.ip)):
            return interface
    return None


def controller_footer(wifi, port, online):
    address=wifi.split(',')[0]
    if not lan_address(address):
        address='--'
    endpoint='IP:%s:%s' % (address,port) if port else 'IP:%s 网页未启动' % address
    return endpoint+' | MQTT:'+('已连接' if online else '未连接')


def unicast_recipients(interface):
    """One-way parking announcements only, bounded to the local private Wi-Fi segment."""
    net=interface.network
    if net.prefixlen < 22:
        net=ipaddress.IPv4Interface('%s/22' % interface.ip).network
    return [str(addr) for addr in net.hosts() if addr!=interface.ip]


def packet_mac(kind, host, port, key):
    data=('%s|%s|%s' % (kind,host,port)).encode()
    return hmac.new(key.encode(),data,'sha256').hexdigest()[:32]


def discovery_packet(kind, host, port, key):
    """Bind the packet type, Wi-Fi source and MQTT port to this installation."""
    value={'type':kind,'version':1,'mqtt_port':port}
    if key:
        value['mac']=packet_mac(kind,host,port,key)
    return json.dumps(value,separators=(',',':')).encode()


def trusted_packet(data, kind, host, port, key):
    if not key or not lan_address(host):
        return False
    try:
        value=json.loads(data.decode('utf-8'))
        if not isinstance(value,dict) or value.get('type')!=kind or value.get('mqtt_port')!=port:
            return False
        mac=value.get('mac')
        expected=packet_mac(kind,host,port,key)
        return isinstance(mac,str) and hmac.compare_digest(mac.encode(),expected.encode())
    except (ValueError,AttributeError):
        return False


def unicast_announcements(stop, connected, network, payload, port, log, gate=False):
    """Advertise on the local WLAN; disconnected gates can also ask for a reply."""
    import socket
    previous=None
    def paused():
        return connected.is_set() if gate else (not connected.is_set() or network.get('all_online'))
    if gate and stop.wait(3):
        return
    while not stop.is_set():
        if paused():
            stop.wait(2)
            continue
        interface=wifi_interface()
        if interface is None:
            if previous!='missing':
                log('DISCOVERY waiting for Wi-Fi IPv4 and netmask')
                previous='missing'
            stop.wait(3)
            continue
        recipients=unicast_recipients(interface)
        if gate:
            recipients.reverse()
        host=str(interface.ip)
        packet=payload(host) if callable(payload) else payload
        if interface!=previous:
            log('DISCOVERY unicast Wi-Fi %s, destinations=%d' % (interface,len(recipients)))
            previous=interface
        started=time.monotonic()
        sent=errors=0
        try:
            with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sender:
                sender.bind((host,0))
                sender.settimeout(0.2)
                for target in recipients:
                    if stop.is_set() or paused():
                        break
                    current=network.get('gate_link',('',''))[1] if gate else network.get('wifi','').split(',')[0]
                    if lan_address(current) and current!=host:
                        break
                    try:
                        sender.sendto(packet,(target,port))
                        sent+=1
                    except OSError:
                        errors+=1
                    if stop.wait(0.05 if gate else 0.025):
                        return
        except OSError as exc:
            log('DISCOVERY Wi-Fi bind failed: %s' % type(exc).__name__)
        log('DISCOVERY unicast sent=%d errors=%d' % (sent,errors))
        stop.wait(max(2,8-(time.monotonic()-started)))


def discovery_responder(stop,connected,network,key,port,mqtt_port,log):
    """Reply only to a matching gate request, at the fixed application UDP port."""
    import socket
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        sock.settimeout(1)
        while not stop.is_set():
            try:
                sock.bind(('',port))
                break
            except OSError as exc:
                log('DISCOVERY listen failed: %s' % exc)
                stop.wait(5)
        while not stop.is_set():
            try:
                data,addr=sock.recvfrom(512)
                if not connected.is_set() or not trusted_packet(data,'parking_gate',addr[0],mqtt_port,key):
                    continue
                host=network.get('wifi','').split(',')[0]
                if not lan_address(host):
                    continue
                sock.sendto(discovery_packet('parking_controller',host,mqtt_port,key),(addr[0],port))
                log('DISCOVERY replied to '+addr[0])
            except socket.timeout:
                continue
            except OSError as exc:
                log('DISCOVERY reply error: %s' % exc)
                stop.wait(1)


def gate_detail(auto, showing):
    """Mode and plate share one row, with the plate taking priority."""
    if showing and showing!='--':
        return '',showing
    return ('自动识别' if auto else '手动拍照'),''


def initial_broker(config, memory=None):
    if config['role'] != 'controller' and config.get('auto_discovery', True):
        return memory.load() if memory else ''
    return config['mqtt_host']


def join_discovery_group(sock, previous, wifi):
    import socket
    if wifi == previous:
        return previous
    group = socket.inet_aton(DISCOVERY_GROUP)
    if previous:
        try:
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_DROP_MEMBERSHIP, group + socket.inet_aton(previous))
        except OSError:
            pass
    try:
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, group + socket.inet_aton(wifi))
        return wifi
    except OSError:
        return None



def controller_beacon(mqtt_port):
    return discovery_packet('parking_controller','',mqtt_port,'')


def parse_beacon(data):
    """Return the advertised MQTT port of a management-end beacon, otherwise None."""
    try:
        value=json.loads(data.decode('utf-8'))
    except (ValueError,UnicodeError,AttributeError):
        return None
    if not isinstance(value,dict) or value.get('type')!='parking_controller':return None
    port=value.get('mqtt_port',1883)
    return port if type(port) is int and 1<=port<=65535 else None


def broadcast_targets(ip_json=None):
    """Broadcast addresses of Wi-Fi interfaces (never the USB link) plus 255.255.255.255."""
    targets=[]
    try:
        if ip_json is None:
            ip_json=subprocess.run(['ip','-j','-4','addr','show'],capture_output=True,text=True,timeout=2,check=True).stdout
        for interface in json.loads(ip_json):
            if not interface.get('ifname','').startswith(('wl','wlan')):continue
            for address in interface.get('addr_info',[]):
                if address.get('broadcast') and address['broadcast'] not in targets:targets.append(address['broadcast'])
    except (OSError,ValueError,subprocess.SubprocessError):
        pass
    return targets+['255.255.255.255']


def should_switch_host(current,candidate,is_connected,lost_since,now,grace=5):
    """Follow a beacon only after being disconnected for a while; never leave a working broker."""
    return bool(candidate) and candidate!=current and not is_connected and lost_since is not None and (not current or now-lost_since>=grace)


def distance_view(cm):
    if cm is None:return '--','#94A3B8'
    return ('%.1fcm' % cm,'#15803D') if cm<10 else ('%.0fcm' % cm,'#334155')


def card_view(text):
    if text.startswith('已刷卡:'):return ('手动放行' if text.endswith(':手动') else '会员免刷' if text.endswith(':会员') else '已刷卡'),'#15803D'
    if text.startswith('已读卡'):return '已读卡','#15803D'
    if text=='卡片未通过':return '未通过','#B91C1C'
    if text=='等待刷卡':return '请刷卡','#C2410C'
    if text.startswith('硬件错误'):return '读卡错误','#B91C1C'
    return '未启用','#94A3B8'


def gate_view(text):
    return {'抬杆指令已执行':('已抬杆','#15803D'),'落杆指令已执行':('已落杆','#334155'),
            '闸杆动作中':('动作中','#C2410C'),'距离变化，动作取消':('已取消','#B91C1C')}.get(text,('待命','#94A3B8'))


def gate_map_image(slots,values,guide):
    """Entry idle panel: large slot tiles, recommended free slot outlined in amber."""
    from PIL import Image, ImageDraw
    image=Image.new('RGB',GATE_PANEL,'#FFFFFF');draw=ImageDraw.Draw(image)
    for i,slot in enumerate(slots[:10]):
        x0,y0=4+(i%5)*47,8+(i//5)*66;x1,y1=x0+43,y0+58
        if slot==guide:draw.rectangle((x0-3,y0-3,x1+3,y1+3),fill='#F59E0B')
        draw.rectangle((x0,y0,x1,y1),fill=SLOT_COLORS[values.get(slot)])
    return image


def trim_photos(directory, keep=10):
    # Only remove files owned by this application; never unrelated JPG files.
    paths = sorted(Path(directory).glob('parking_*.jpg'), key=lambda p: (p.stat().st_mtime_ns, p.name))
    for path in paths[:-keep]:
        path.unlink()


class Visit:
    def __init__(self, delay=3, arrival_delay=2):
        self.id, self.phase, self.near = None, 'idle', False
        self.auto, self.opened, self.far_since = False, False, None
        self.near_since = None
        self.delay, self.arrival_delay = delay, arrival_delay

    def distance(self, cm, now):
        near = cm is not None and 2 <= cm < 10
        far = cm is not None and cm >= 10
        if near:
            self.far_since = None
            if self.near_since is None:
                self.near_since = now
            if self.id is None and now-self.near_since >= self.arrival_delay:
                self.id, self.phase = uuid.uuid4().hex, 'open' if self.opened else 'preview'
            self.near = self.id is not None
        else:
            self.near = False  # immediately inhibit card/motor/capture, preserve debounced visit
            self.near_since = None
            if far:
                if self.far_since is None:
                    self.far_since = now
                if now-self.far_since >= self.delay:
                    self.id, self.phase = None, 'idle'
                    if self.opened:
                        self.opened = False
                        return 'close'
            else:
                self.far_since = None  # unknown echo never means absent
        return None

    def capture(self):
        if self.near and self.phase == 'preview':
            self.phase = 'ocr'
            return self.id

    def recognized(self, visit_id):
        # Result can finish during a brief distance fluctuation; actions still require near.
        if self.id is not None and self.id == visit_id and self.phase == 'ocr':
            self.phase = 'card'
            return True
        return False

    def acknowledged(self, visit_id):
        # MQTT is observation only and cannot change local gate authorization.
        return False

    def card(self):
        if self.near and self.phase == 'card':
            self.phase, self.opened = 'open', True
            return True
        return False


class LatestCamera:
    def __init__(self, config, stop):
        self.config, self.stop = config, stop
        self.lock = threading.Lock()
        self.request = None
        self.latest = None
        self.error = '后台采集中'
        threading.Thread(target=self.run, daemon=True).start()

    def activate(self, visit_id):
        with self.lock:
            if self.request != visit_id:
                self.latest = None
            self.request = visit_id

    def snapshot(self):
        with self.lock:
            return self.latest, self.error

    def run(self):
        import cv2
        cap, retry = None, 0
        failures = frames = 0
        sample_start = time.monotonic()
        try:
            while not self.stop.is_set():
                with self.lock:
                    target = self.request
                # Keep streaming across visits. Idle frames are discarded, not published.
                if cap is None:
                    if time.monotonic() < retry:
                        self.stop.wait(.05)
                        continue
                    cap = cv2.VideoCapture(self.config['camera_index'])
                    cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*'MJPG'))
                    cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
                    cap.set(cv2.CAP_PROP_FRAME_WIDTH, self.config['camera_width'])
                    cap.set(cv2.CAP_PROP_FRAME_HEIGHT, self.config['camera_height'])
                    cap.set(cv2.CAP_PROP_FPS, self.config['camera_fps'] if failures == 0 else 15)
                    print('CAMERA negotiated', cap.get(cv2.CAP_PROP_FRAME_WIDTH), cap.get(cv2.CAP_PROP_FRAME_HEIGHT), cap.get(cv2.CAP_PROP_FPS), flush=True)
                    frames = 0
                    sample_start = time.monotonic()
                    if self.stop.wait(.5):
                        break
                ok, frame = cap.read() if cap.isOpened() else (False, None)
                with self.lock:
                    if self.request == target:
                        self.latest = (target, time.monotonic(), frame) if ok and target is not None else None
                        self.error = ('预览中' if target else '后台采集中') if ok else '摄像头失败，重试中'
                if ok:
                    frames += 1
                    elapsed = time.monotonic()-sample_start
                    if elapsed >= 5:
                        print('CAMERA measured %.1f fps' % (frames/elapsed), flush=True)
                        frames = 0; sample_start = time.monotonic()
                if not ok:
                    failures += 1
                    print('CAMERA no frame; retry at 15 fps. Check other camera programs/USB/power if repeated.', flush=True)
                    cap.release(); cap = None
                    retry = time.monotonic()+2
        finally:
            if cap is not None:
                cap.release()


def boot_stage(stage):
    logging.getLogger('parking.startup').info(stage)


def uptime():
    try:
        with open('/proc/uptime') as stream:return float(stream.read().split()[0])
    except (OSError,ValueError,IndexError):return None


def wait_for_display(logger):
    """Home auto-start can run before the screen server; wait instead of exiting."""
    os.environ.setdefault('DISPLAY',':0')
    up=uptime()
    if up is None or up>180 or os.environ.get('SMART_PARKING_NO_WAIT'):return
    # Early boot: let the Home menu/display services settle before creating the window.
    while (uptime() or 999)<10:
        logger.info('WAIT system settle, uptime=%.0fs',uptime() or 0);time.sleep(3)
    deadline=time.monotonic()+30  # bounded: a different display socket path must not delay every boot
    while not os.path.exists('/tmp/.X11-unix/X0') and time.monotonic()<deadline:
        logger.info('WAIT display server, uptime=%.0fs',uptime() or 0);time.sleep(3)
    # MQTT uses connect_async below. The screen must start even if SIoT is off.


EXIT_REQUESTED=[]


def install_exit_signals():
    """Home long-press / Mind+ stop send a termination signal: exit through cleanup, never auto-restart."""
    import signal
    def handler(signum,frame):
        EXIT_REQUESTED.append(signum);raise SystemExit(0)
    for name in ('SIGTERM','SIGHUP'):
        if hasattr(signal,name):
            try:signal.signal(getattr(signal,name),handler)
            except (ValueError,OSError):pass


def clear_runtime_cache(photo_dir=None):
    """Remove only this program's temporary files; parking records and logs are kept."""
    removed=0
    paths=[Path('/tmp/smart-parking-%s.lock' % CONFIG['role'])]
    if photo_dir:paths+=list(Path(photo_dir).glob('parking_*.jpg'))
    for path in paths:
        try:path.unlink();removed+=1
        except OSError:pass
    return removed


def single_instance():
    """Prevent Home auto-start and Mind+ from running the same role twice."""
    try:
        import fcntl
        handle=open('/tmp/smart-parking-%s.lock' % CONFIG['role'],'w')
        fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        return handle
    except ImportError:
        return True
    except OSError:
        return None


def run_logged():
    # Record startup without writing CONFIG or API credentials to disk.
    logger=logging.getLogger('parking.startup')
    logger.setLevel(logging.INFO)
    for directory in (Path('/root/smart-parking/logs'),Path('/tmp/smart-parking-logs')):
        try:
            directory.mkdir(parents=True,exist_ok=True)
            handler=logging.handlers.RotatingFileHandler(
                str(directory/(CONFIG['role']+'-startup.log')),maxBytes=128000,backupCount=2,encoding='utf-8')
            handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(message)s'))
            logger.addHandler(handler)
            break
        except OSError:
            continue
    logger.info('START role=%s python=%s version=%s uptime=%s clock=%s',CONFIG['role'],sys.executable,
                sys.version.split()[0],uptime(),time.strftime('%Y-%m-%d %H:%M:%S'))
    if CONFIG['role']=='controller':
        try:
            logger.info('BOOT %s file=%s', Path('/proc/sys/kernel/random/boot_id').read_text().strip()[:12],
                        Path(sys.argv[0]).name)
        except OSError:
            pass
    try:
        wait_for_display(logger)
        main()
    except Exception:
        logger.exception('Startup/runtime failure')
        raise
    finally:
        logger.info('STOP')
        for handler in list(logger.handlers):
            handler.close();logger.removeHandler(handler)


def controller_gui_timeout(stage):
    if EXIT_REQUESTED:
        return
    boot_stage('TIMEOUT controller GUI: '+stage)
    if not EXIT_REQUESTED:
        os.execv(sys.executable,[sys.executable]+sys.argv)


def guarded_draw(stage, operation):
    """A blocked GUI call never reaches the ordinary exception retry."""
    boot_stage('BEGIN '+stage)
    timer=threading.Timer(30,controller_gui_timeout,args=(stage,))
    timer.daemon=True
    timer.start()
    try:
        result=operation()
    finally:
        timer.cancel()
    boot_stage('DONE '+stage)
    return result


def start_controller_screen(Image, slots):
    from unihiker import GUI
    gui=GUI()
    boot_stage('INIT GUI ready')
    screen=ControllerScreen(gui,Image,slots)
    boot_stage('INIT controller keys=%s' % screen.keys)
    screen.show_live()
    return screen


def main():
    sensor = CONFIG['role'] != 'controller'
    store = None
    web = None
    device = 'exit' if CONFIG['role']=='exit' else 'entry'
    if sensor:
        boot_stage('IMPORT unihiker GUI')
        from unihiker import GUI
    boot_stage('IMPORT MQTT and PIL')
    import paho.mqtt.client as mqtt
    from PIL import Image
    if sensor:
        boot_stage('IMPORT entry hardware dependencies')
        from pinpong.board import Board, Pin, Servo, SR04_URM10, I2C
        from pinpong.extension.unihiker import button_a, button_b
        import cv2
        boot_stage('INIT entry PinPong board')
        Board().begin()
    boot_stage('INIT application state')
    stop, connected, rfid_enabled = threading.Event(), threading.Event(), threading.Event()
    inbox, jobs, results, gate_jobs = queue.Queue(64), queue.Queue(1 if sensor else 8), queue.Queue(8), queue.Queue(4)
    members={normalize_plate(p) for p in CONFIG.get('member_plates',DEFAULT_MEMBERS)}
    hardware_lock = threading.Lock()
    hardware = {'distance': None, 'sample_time': 0, 'card': None, 'servo': '休眠', 'rfid': '休眠', 'servo_time':0, 'gate_result':None, 'a': False, 'b': False}
    network = {'status': '连接中', 'wifi':'读取中', 'other':'--'}
    def demo_send(value):
        if not connected.is_set():return False
        return client.publish(STATE_TOPIC if sensor else ACK_TOPIC,json.dumps(value),qos=1,retain=False).rc==0
    demo_key=CONFIG.get('demo_key','')
    demo=DemoGate(demo_key,demo_send,device) if sensor else DemoBridge(demo_key,demo_send)
    center=None
    member_file=Path('/root/smart-parking/data')/('v6-'+device+'-members.json')
    card_file=member_file.with_name('v61-'+device+'-cards.json')
    bindings=None
    if sensor:
        try:
            saved_cards=json.loads(card_file.read_text())
            if demo.verify(saved_cards) and saved_cards.get('type')=='card_list':
                bindings=saved_cards['bindings']
        except (OSError,ValueError,TypeError,KeyError,AttributeError):
            pass
        try:
            cached=json.loads(member_file.read_text())
            if demo.verify(cached) and cached.get('type')=='member_list':
                members=set(cached['plates'])
        except (OSError,ValueError,TypeError,KeyError,AttributeError):
            pass
    presence = PresenceView()
    parking=ParkingState(CONFIG.get('parking_slots',SLOT_IDS),distance=CONFIG.get('zone_distance'))
    session = uuid.uuid4().hex
    def update_addresses():
        while not stop.is_set():
            interface=wifi_interface()
            network['wifi']=str(interface.ip) if interface else network_addresses()[0]
            stop.wait(5)
    if sensor:
        network['gate_link']=('', '')
        threading.Thread(target=monitor_gate_wifi,args=(CONFIG,network,stop,boot_stage),daemon=True).start()
    else:
        threading.Thread(target=update_addresses,daemon=True).start()
    service, cache = Baidu(CONFIG, stop), RecentEvents()
    # The demonstration uses its own OCR session and never injects a parking event.
    def recognize_demo(frame):
        ok,jpeg=cv2.imencode('.jpg',frame)
        if not ok:raise ValueError('编码失败')
        return Baidu(CONFIG,stop).recognize(jpeg.tobytes())
    boot_stage('INIT GUI start')
    if sensor:
        for attempt in range(6):
            try:
                gui = GUI();break
            except Exception as exc:
                boot_stage('GUI not ready (%s), retry %d' % (type(exc).__name__,attempt+1))
                if attempt==5:raise
                time.sleep(3)
        boot_stage('INIT GUI ready')
        gui.clear()
        gui.draw_image(x=0,y=0,image=Image.new('RGB',(240,30),'#0F3D4C' if device=='entry' else '#312E81'))
        gui.draw_text(x=120,y=15,text='智能停车系统·'+('入口端' if device=='entry' else '出口端'),origin='center',font_size=12,color='#FFFFFF')
        gui.draw_text(x=189,y=40,text='MQTT：',origin='center',font_size=10,color='#334155')
        mqtt_light=gui.draw_text(x=226,y=40,text='●',origin='center',font_size=12,color='#DC2626')
        # labels: wireless IP, mode, headline, plate, bottom message/hint
        labels = [gui.draw_text(x=79,y=40,text='IP：未连接',origin='center',font_size=10,color='#334155'),
                  gui.draw_text(x=120,y=88,text='',origin='center',font_size=9,color='#475569'),
                  gui.draw_text(x=120,y=62,text='',origin='center',font_size=16,color='#155E75'),
                  gui.draw_text(x=120,y=88,text='',origin='center',font_size=13,color='#0F172A'),
                  gui.draw_text(x=120,y=307,text='',origin='center',font_size=8,color='#64748B')]
        # Three equal info columns under the camera/map panel.
        gui.draw_image(x=0,y=262,image=Image.new('RGB',(240,34),'#F1F5F9'))
        info_values=[]
        for i,name in enumerate(('测距','刷卡','闸杆')):
            gui.draw_text(x=40+i*80,y=270,text=name,origin='center',font_size=7,color='#94A3B8')
            info_values.append(gui.draw_text(x=40+i*80,y=286,text='--',origin='center',font_size=10,color='#334155'))
    else:
        screen=guarded_draw('controller first draw',lambda:start_controller_screen(Image,parking.slots))
        gui=screen.gui
        labels = []
        store,store_root=open_store()
        boot_stage('INIT records at %s members=%s' % (store_root,store.members() if store is not None else '-'))
        threading.Thread(target=lambda:boot_stage('AUDIO mixer=%s' % set_mixer(CONFIG.get('mixer_percent',90))),daemon=True).start()
        list_index=0;notice=('',0,'#64748B');last_visits={'entry':None,'exit':None}
        fee_rule={'time_scale':CONFIG.get('fee_time_scale',60)}
        center=MobileCenter(store,fee_rule,jobs,CONFIG.get('speech_volume',15))
        guides={}  # entry visit id -> AI slot chosen by the management end when the car was released
        def web_advice():
            now_m=time.monotonic();state=parking.current(now_m)
            advice=parking.recommend(now_m) if state['free'] else {'slot':None,'reason':''}
            slot=advice['slot']
            return {'slot':slot,'zone':zone_of(slot) if slot else '','reason':advice['reason'] if slot else ('车位已满' if state['guide']=='已满' else '暂无可确认的空位')}
        def web_query(plate):
            row,member=lookup_plate(store.db_path,plate) if store is not None else (None,False)
            if store is None:member=normalize_plate(plate) in members
            if row and row['status']=='已出场':
                member='会员' in (row['entry_card'],row['exit_card'])
            report=plate_report(plate,row,member,time.time(),fee_rule)
            report['recommend']=web_advice() if not report['found'] or report['status']!='在场' else None
            return report
        def web_lot():
            now_m=time.monotonic();state=parking.current(now_m)
            reason='车位检测端离线' if not state['online'] else ('部分车位未知，暂无可确认的空位' if state['unknown'] else '车位已满')
            advice=parking.recommend(now_m) if state['free'] else {'slot':None,'ranking':[],'reason':reason}
            report=plate_report('',None,False,0,fee_rule)
            return {'age':round(now_m-parking.last_seen,1) if parking.last_seen is not None else None,
                    'online':state['online'],'free':state['free'],'occupied':state['occupied'],'total':state['total'],
                    'slots':[{'id':s,'v':state['slots'][s]} for s in parking.slots],'recommend':advice,'horizon':5,'rule':report['rule']}
        web=start_web(CONFIG.get('web_port',8899),web_query,web_lot,lambda seed:simulate_city(seed=seed),boot_stage,demo=demo,center=center)
        photo_raw={'entry':None,'exit':None}
    blank = Image.new('RGB',(240,140),'#151b24') if sensor else screen.blank
    picture = gui.draw_image(x=0, y=GATE_PANEL_Y, image=blank) if sensor else None
    parking_summary = gui.draw_text(x=120,y=108,text='车位数据待连接',origin='center',font_size=10,color='#64748B') if sensor else None
    parking_cells=[];slot_words=[]
    if sensor:
        # Entry and exit both show the parking map until a vehicle brings up the camera.
        for i,slot in enumerate(parking.slots[:10]):
            cx,cy=4+(i%5)*47+22,GATE_PANEL_Y+8+(i//5)*66+29
            parking_cells.append(gui.draw_text(x=cx,y=cy-8,text='',origin='center',font_size=11,color='#FFFFFF'))
            slot_words.append(gui.draw_text(x=cx,y=cy+14,text='',origin='center',font_size=7,color='#FFFFFF'))
        gate_map_key=None;gate_map=None
        manual_seen=[];manual_visit=None;member_visit=None
    boot_stage('INIT screen widgets ready')
    current_image = blank
    cam = LatestCamera(CONFIG, stop) if sensor else None

    def hardware_update(**values):
        with hardware_lock:
            hardware.update(values)

    def hardware_loop():
        reader = servo = None
        antenna_on = False
        def scan_card():
            nonlocal reader, antenna_on
            if reader is None:
                reader = RC522(I2C(), CONFIG['rfid_address']); antenna_on = True
            elif not antenna_on:
                reader.write(0x14, reader.read(0x14) | 3); antenna_on = True
            return reader.scan()
        try:
            sonar = SR04_URM10(Pin(Pin.P21), Pin(Pin.P22))
        except Exception as exc:
            print('SONAR', type(exc).__name__, flush=True)
            sonar = None
        last_scan, detach_at, moving_command = 0, None, None
        while not stop.is_set():
            now = time.monotonic()
            try:
                d = float(sonar.distance_cm()) if sonar else None
                if d is not None and (not math.isfinite(d) or not 2 <= d <= 400):
                    d = None
            except Exception:
                d = None
            hardware_update(distance=d, sample_time=now, a=bool(button_a.is_pressed()), b=bool(button_b.is_pressed()))
            # Local range check prevents stale main-thread requests from actuating.
            near = d is not None and d < 10
            try:
                if detach_at is None and not gate_jobs.empty():
                    job = gate_jobs.get_nowait()
                    command = job[0] if isinstance(job,tuple) else job
                    forced = command in ('force_open','force_close')
                    base = command[6:] if forced else command
                    if forced or (base == 'open' and near) or (base == 'close' and d is not None and d >= 10):
                        try:
                            if servo is None:
                                servo = Servo(Pin(Pin.P23))
                            servo.angle(CONFIG['gate_open_angle'] if base == 'open' else CONFIG['gate_closed_angle'])
                            moving_command=command
                            hardware_update(servo='闸杆动作中')
                            detach_at = now + .8
                        except Exception as exc:
                            print('GATE servo error', type(exc).__name__, flush=True)
                            hardware_update(servo='硬件错误:'+type(exc).__name__, servo_time=now, gate_result=(command,False,now))
                    else:
                        hardware_update(servo='距离变化，动作取消', servo_time=now, gate_result=(command,False,now))
                if detach_at is not None and now >= detach_at:
                    servo.detach(); servo = None; detach_at = None
                    hardware_update(servo='抬杆指令已执行' if moving_command in ('open','force_open') else '落杆指令已执行',
                                    servo_time=now,gate_result=(moving_command,True,now))
                    if moving_command in ('force_open','force_close'):
                        print('GATE override completed', moving_command, flush=True)
                    moving_command=None
                if detach_at is None and not demo.jobs.empty():
                    demo.hardware(d,lambda:Servo(Pin(Pin.P23)),scan_card,stop,CONFIG)
                enabled = rfid_enabled.is_set() and near
                if enabled:
                    if now-last_scan >= .2:
                        uid = scan_card(); last_scan = now
                        if not uid:hardware_update(rfid='等待刷卡',card=None)
                        if uid:
                            hardware_update(card=(uid, now), rfid='已读卡:'+uid)
                else:
                    if reader and antenna_on:
                        reader.write(0x14, reader.read(0x14) & ~3); antenna_on = False
                    hardware_update(rfid='休眠', card=None)
            except Exception as exc:
                hardware_update(rfid='硬件错误:'+type(exc).__name__)
                print('HARDWARE', type(exc).__name__, flush=True)
            stop.wait(.08)
        if servo:
            servo.detach()
        if reader and antenna_on:
            reader.write(0x14, reader.read(0x14) & ~3)

    def cloud_loop():
        while not stop.is_set():
            try:
                kind, event_id, payload = jobs.get(timeout=.2)
            except queue.Empty:
                continue
            try:
                if kind == 'ocr':
                    ok, encoded = cv2.imencode('.jpg', payload)
                    if not ok:
                        raise ValueError('照片编码失败')
                    directory = Path(CONFIG['photo_dir']); directory.mkdir(parents=True, exist_ok=True)
                    trim_photos(directory, 9)
                    path = directory / ('parking_'+str(time.time_ns())+'_'+event_id+'.jpg')
                    path.write_bytes(encoded.tobytes()); trim_photos(directory)
                    plate = service.recognize(encoded.tobytes())
                    results.put(('ocr', event_id, {'plate':plate,'photo':photo_payload(payload)}))
                else:
                    service.say(payload,volume=center.audio['volume'],speed=CONFIG.get('speech_speed',6))
                    results.put(('speech', event_id, 'played'))
            except Exception as exc:
                if kind=='ocr':
                    detail=ocr_problem_message(exc)
                else:
                    detail=str(exc)[:48] if isinstance(exc, ValueError) else type(exc).__name__
                results.put(('error_'+kind, event_id, detail))

    args = {'client_id': 'parking-workflow-'+uuid.uuid4().hex[:12]}
    if hasattr(mqtt, 'CallbackAPIVersion'):
        args['callback_api_version'] = mqtt.CallbackAPIVersion.VERSION1
    client = mqtt.Client(**args)
    client.username_pw_set(CONFIG['mqtt_user'], CONFIG['mqtt_password'])
    def presence_payload(state):
        return json.dumps({'type':'presence','source':device,'status':state,'session':session})
    if sensor:
        client.will_set(STATE_TOPIC,presence_payload('offline'),qos=1,retain=True)
    client.max_queued_messages_set(8); client.reconnect_delay_set(1, 10)
    memory=BrokerMemory(CONFIG) if sensor and CONFIG.get('auto_discovery',True) else None
    broker={'host':initial_broker(CONFIG,memory),'port':CONFIG['mqtt_port'],'lost_since':time.monotonic()}
    def mqtt_trace(detail):
        if sensor:
            line='[MQTT] '+detail
            boot_stage(line)
            print(line,flush=True)

    def connect(c,u,flags,rc):
        mqtt_trace('登录成功' if rc == 0 else '登录被拒绝 rc=%s' % rc)
        connected.clear()
        network['status'] = '已连接，订阅中' if rc == 0 else '拒绝连接 rc='+str(rc)
        if rc == 0:
            subscriptions=[(ACK_TOPIC if sensor else STATE_TOPIC,1)]
            subscriptions.append((PARKING_TOPIC,0))
            result,mid=c.subscribe(subscriptions)
            if result:
                mqtt_trace('发送订阅失败 rc=%s' % result)
    def subscribed(c,u,mid,qos):
        mqtt_trace('订阅确认 QoS=%s' % (qos,))
        if qos and qos[0]!=128:
            connected.set(); network['status'] = '已连接' if all(q!=128 for q in qos) else '已连接，车位订阅失败'
            broker['lost_since']=None
            if memory:
                try:
                    if memory.confirm(broker['host'],broker['port'],qos):
                        mqtt_trace('已记住管理端 '+broker['host'])
                except OSError as exc:
                    mqtt_trace('保存地址失败 '+type(exc).__name__)
            if connected.is_set():
                c.publish(PARKING_COMMAND_TOPIC,json.dumps({'type':'parking_query'}),qos=0,retain=False)
            if sensor:
                c.publish(STATE_TOPIC,presence_payload('online'),qos=1,retain=True)
            else:
                presence.label='等待入口实时确认'
                # Main loop starts the status query schedule after SUBACK.
        else:
            network['status'] = '订阅失败'
    def disconnected(c,u,rc):
        connected.clear(); network['status'] = '已断开 rc='+str(rc)
        parking.online=False
        if broker['lost_since'] is None:broker['lost_since']=time.monotonic()
    def failed(c,u):
        mqtt_trace('已发现管理端 %s，但连接失败' % broker['host'])
        network['status'] = '连接失败，检查IP/V2'
    def message(c,u,msg):
        if len(msg.payload)>8192:
            return
        try:
            value=json.loads(msg.payload.decode())
            if isinstance(value,dict):
                if msg.retain and value.get('type') not in ('presence','parking_presence'):
                    return
                if value.get('type')=='phone_demo':
                    if not sensor:demo.receive(value)
                    elif msg.topic==ACK_TOPIC and value.get('target')==device:inbox.put_nowait(value)
                    return
                value['_topic']=msg.topic
                value['_retained']=bool(msg.retain)
                inbox.put_nowait(value)
        except (ValueError,queue.Full):
            pass
    client.on_connect, client.on_subscribe, client.on_disconnect = connect, subscribed, disconnected
    client.on_connect_fail, client.on_message = failed, message
    if broker['host']:
        boot_stage('START MQTT async connection')
        if memory:mqtt_trace('优先连接上次成功地址 '+broker['host'])
        client.connect_async(broker['host'], CONFIG['mqtt_port'], keepalive=30)
        client.loop_start()
    else:
        network['status']='等待管理端'
        mqtt_trace('等待管理端 UDP 信标，尚未开始 MQTT 登录')
    discovery_port=CONFIG.get('discovery_port',DISCOVERY_PORT)
    discovery_key=CONFIG.get('discovery_key','')
    def local_beacon(host):
        kind='parking_gate' if sensor else 'parking_controller'
        return discovery_packet(kind,host,CONFIG['mqtt_port'],discovery_key)

    def beacon_loop():
        # Management end: announce this board every 2 seconds on the hotspot network.
        import socket
        sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_BROADCAST,1)
        sock.setsockopt(socket.IPPROTO_IP,socket.IP_MULTICAST_TTL,1)
        last_result=None
        while not stop.is_set():
            targets=broadcast_targets()
            wifi=network['wifi'].split(',')[0]
            payload=local_beacon(wifi)
            try:
                sock.setsockopt(socket.IPPROTO_IP,socket.IP_MULTICAST_IF,socket.inet_aton(wifi))
                targets.append(DISCOVERY_GROUP)
            except OSError:
                pass
            sent=[]
            for target in targets:
                try:sock.sendto(payload,(target,discovery_port));sent.append(target)
                except OSError:pass
            if sent!=last_result:
                boot_stage('DISCOVERY sent to %s' % sent)
                last_result=sent
            stop.wait(2)
        sock.close()

    def discovery_loop():
        # Wait for the first beacon, then follow address changes only after a disconnect.
        import socket
        sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        while not stop.is_set():
            try:
                sock.bind(('',discovery_port))
                break
            except OSError as exc:
                mqtt_trace('无法监听 UDP %s: %s' % (discovery_port,exc))
                stop.wait(3)
        sock.settimeout(1)
        joined=None
        next_check=0
        next_report=time.monotonic()+10
        while not stop.is_set():
            if time.monotonic()>=next_check:
                wifi=network['gate_link'][1] or network_addresses()[0].split(',')[0]
                joined=join_discovery_group(sock,joined,wifi)
                if not connected.is_set() and time.monotonic()>=next_report:
                    mqtt_trace('本机 WiFi IP=%s，等待连接，UDP %s，组播=%s' %
                               (wifi,discovery_port,joined or '未加入'))
                    next_report=time.monotonic()+30
                next_check=time.monotonic()+5
            try:
                data,addr=sock.recvfrom(512)
            except socket.timeout:
                continue
            except OSError:
                stop.wait(1);continue
            port=parse_beacon(data)
            if port!=CONFIG['mqtt_port'] or not lan_address(addr[0]):continue
            if discovery_key and not trusted_packet(data,'parking_controller',addr[0],port,discovery_key):
                continue
            # A signed announcement can replace a stale cache on the first packet.
            if should_switch_host(broker['host'],addr[0],connected.is_set(),broker['lost_since'],
                                  time.monotonic(),grace=0 if discovery_key else 5):
                boot_stage('DISCOVERY management end at %s (was %s)' % (addr[0],broker['host']))
                print('DISCOVERY management end at',addr[0],flush=True)
                previous_host=broker['host']
                network['status']='发现管理端 '+addr[0]
                try:
                    if previous_host:
                        client.disconnect()
                        client.loop_stop()
                    if stop.is_set():break
                    client.connect_async(addr[0],port,keepalive=30)
                    broker.update(host=addr[0],port=port,lost_since=time.monotonic())
                    if client.loop_start() not in (None,0):
                        raise RuntimeError('MQTT loop failed')
                except Exception as exc:
                    broker['host']='';network['status']='等待管理端'
                    mqtt_trace('启动连接失败: %s' % type(exc).__name__)
        sock.close()

    if CONFIG.get('auto_discovery',True):
        threading.Thread(target=discovery_loop if sensor else beacon_loop,daemon=True).start()
        if not sensor or discovery_key:
            threading.Thread(target=unicast_announcements,daemon=True,
                             args=(stop,connected,network,local_beacon,discovery_port,boot_stage,sensor)).start()
        if not sensor and discovery_key:
            threading.Thread(target=discovery_responder,daemon=True,
                             args=(stop,connected,network,discovery_key,discovery_port,CONFIG['mqtt_port'],boot_stage)).start()
    def publish(value):
        if sensor:value=dict(value,source=device)
        if connected.is_set():
            return client.publish(STATE_TOPIC if sensor else ACK_TOPIC, json.dumps(value,ensure_ascii=False),qos=1,retain=False).rc == 0
        return False

    if sensor:
        threading.Thread(target=hardware_loop, daemon=True).start()
    threading.Thread(target=cloud_loop, daemon=True).start()
    visit = Visit(CONFIG['close_delay'], CONFIG['arrival_delay'])
    plate, status, card_status, servo_status = '--', '等待车辆', '休眠', '休眠'
    busy = False
    pending, stages = None, []
    receipt_file=member_file.with_name('v61-'+device+'-receipts.json')
    def save_receipts():
        events=[{k:v for k,v in e.items() if k not in ('last','created')}
                for e in stages if e.get('stage') in ('parked','exited')]
        packet=dict(source=device,type='receipts',events=events)
        try:
            receipt_file.parent.mkdir(parents=True,exist_ok=True)
            temp=receipt_file.with_suffix('.tmp')
            temp.write_text(json.dumps(dict(packet,mac=demo.sign(packet))))
            temp.replace(receipt_file)
        except OSError as exc:
            print('RECEIPT cache failed',type(exc).__name__,flush=True)
    if sensor:
        try:
            packet=json.loads(receipt_file.read_text())
            if demo.verify(packet) and packet.get('type')=='receipts' and packet.get('source')==device:
                stages=[dict(e,last=0,created=time.monotonic()) for e in packet['events']]
        except (OSError,ValueError,TypeError,KeyError,AttributeError):
            pass
    previous = (False,False)
    next_auto = next_preview = 0
    card_started = 0
    checking = approved = held = None
    card_error=''
    shown_frame = None
    last_servo = None
    controller_distance = None
    gate_sent_at = 0
    handled_gate_result = None
    override_seen=collections.deque(maxlen=32)
    boot_stage('READY main loop')
    next_alive=time.monotonic()+60
    redraw_at=time.monotonic()+5 if not sensor else None  # one full repaint guards against a blank first frame
    dashboard,assembler=Dashboard(),PhotoAssembler()
    dashboards={'entry':Dashboard(reset_delay=2),'exit':Dashboard('exit',reset_delay=2)}
    dashboard=dashboards['entry']
    assemblers={'entry':assembler,'exit':PhotoAssembler()}
    controller_images={'entry':blank,'exit':blank}
    display_source='entry'
    nodes=NodeMonitor()
    next_member_sync=0
    last_node_state=None;entry_done=False;entry_done_until=0;previous_connection=False
    closing_visit=None
    photo_parts=[];photo_index=0;photo_due=0;photo_visit=None;photo_started=0
    try:
        while not stop.is_set():
            now = time.monotonic()
            if redraw_at is not None and now>=redraw_at:
                redraw_at=None
                if screen.page=='live':guarded_draw('REDRAW live page',screen.show_live)
            if now>=next_alive:
                # Heartbeat proves the loop is running when diagnosing a white screen.
                next_alive=now+60;boot_stage('ALIVE mqtt=%s page=%s' % (connected.is_set(),'gate' if sensor else screen.page))
            with hardware_lock:
                hw = dict(hardware)
            d = hw['distance'] if now-hw['sample_time']<1 else None
            if sensor:
                result = hw['gate_result']
                if result and result != handled_gate_result:
                    handled_gate_result = result
                    if result[1] and result[0]=='close' and closing_visit:
                        stages.append(dict(closing_visit,type='workflow',id=uuid.uuid4().hex,stage='exited' if device=='exit' else 'parked',servo='已出库' if device=='exit' else '已入库',last=0,created=now))
                        save_receipts()
                        closing_visit=None
                        entry_done=True;entry_done_until=now+2
                    if not result[1] and result[0] in ('open','close'):
                        visit.opened = result[0] == 'close'
                        if visit.near:
                            visit.phase = 'open' if visit.opened else 'card'
                            card_started = now
                old_id = visit.id
                encode=(lambda frame:photo_payload(frame,True)) if demo.monitoring() else photo_payload
                demo.tick(cam,encode,connected.is_set(),recognize_demo)
                action = visit.distance(None if demo.active() else d, now)
                if action:
                    if old_id is not None:
                        closing_visit={'visit':old_id,'plate':plate,'uid':card_status.replace('已刷卡:','')}
                    safe_put(gate_jobs,action)
                if not visit.near or old_id!=visit.id or visit.phase!='card':
                    checking=approved=held=None
                if old_id != visit.id:
                    card_error=''
                    if visit.id is not None:
                        pending=None
                    stages=[e for e in stages if e.get('stage') in ('parked','exited')]
                    if visit.id is not None:
                        photo_parts=[]
                    last_servo = None
                    card_status = '休眠'
                    if visit.id:
                        entry_done=False
                        plate, status = '--', '自动拍照' if visit.auto else '仅预览，B拍照'
                        next_auto = now + .6
                    else:
                        status = '等待车辆'
                cam.activate(visit.id if visit.near else 'demo' if demo.capture else None)
                rfid_enabled.set() if visit.phase == 'card' and visit.near else rfid_enabled.clear()
                a,b = hw['a'],hw['b']
                if a and not previous[0] and not demo.active():
                    # Mode can be switched at any time; it persists across vehicles until changed.
                    visit.auto = not visit.auto
                    next_auto = max(next_auto, now + .6)
                    status = '自动模式' if visit.auto else '手动模式，B拍照'
                manual = visit.near and b and not previous[1]
                previous = a,b
                frame_info, camera_status = cam.snapshot()
                fresh = frame_info is not None and frame_info[0] == visit.id and now-frame_info[1] < .5
                if visit.near and not busy and visit.phase=='preview' and fresh and (manual or visit.auto and now>=next_auto):
                    event_id=visit.capture(); busy=True
                    jobs.put_nowait(('ocr',event_id,frame_info[2].copy()))
                    status='照片已采集，识别中'
                if visit.near and visit.phase=='card' and member_visit==visit.id and visit.card():
                    # Member plate: release without a card, recorded with card 会员.
                    rfid_enabled.clear();gate_sent_at=now;safe_put(gate_jobs,'open')
                    card_status='已刷卡:会员';status='会员车辆，自动放行'
                    stages.append({'type':'workflow','id':uuid.uuid4().hex,'visit':visit.id,'uid':'会员','member':True,
                                   'plate':plate,'stage':'card','servo':'会员放行','distance_cm':d,'last':0,'created':now})
                if visit.near and visit.phase=='card':
                    card_status=hw['rfid']
                    card=hw['card']
                    if not card and now-card_started>.55:held=None
                    if checking and now-check_time>5:
                        checking=None
                        card_error='核验超时，请重新刷卡'
                    if card and card[1]>card_started and not checking and not approved:
                        card_started=card[1]
                        uid=card[0]
                        if held!=uid:
                            held=uid
                            if connected.is_set():
                                checking=dict(type='card_check',source=device,id=uuid.uuid4().hex,
                                              visit=visit.id,uid=uid,plate=plate)
                                check_time=now
                                card_error='正在核验，请稍候'
                                publish(dict(checking,mac=demo.sign(checking)))
                            elif device=='entry':
                                card_error=check_swipe(bindings,uid,normalize_plate(plate))
                                if not card_error:approved=uid
                            else:
                                card_error='管理端离线，请重刷'
                    if approved and visit.card():
                        rfid_enabled.clear(); gate_sent_at=now;safe_put(gate_jobs,'open')
                        card_status='已刷卡:'+approved
                        stages.append({'type':'workflow','id':uuid.uuid4().hex,'visit':visit.id,'uid':approved,
                                       'plate':plate,'stage':'card','servo':'抬杆请求','distance_cm':d,'last':0,'created':now})
                        status='刷卡通过，抬杆'
                        approved=None
                servo_status=hw['servo'] if visit.near or visit.opened else '休眠'
                if visit.near and visit.phase=='open' and hw['servo']!=last_servo:
                    last_servo=hw['servo']
                    if hw['servo']=='抬杆指令已执行' and hw['servo_time']>=gate_sent_at:
                        stages.append({'type':'workflow','id':uuid.uuid4().hex,'visit':visit.id,
                                       'uid':card_status.removeprefix('已刷卡:') if hasattr(str,'removeprefix') else card_status.replace('已刷卡:',''),
                                       'plate':plate,'stage':'servo','servo':hw['servo'],'distance_cm':d,'last':0,'created':now})
                if visit.near and fresh and now>=next_preview and shown_frame!=frame_info[1]:
                    # Reuse one widget and resize before color conversion; no grab() loop.
                    frame=frame_info[2]; h,w=frame.shape[:2]
                    scale=min(240/w,140/h)
                    resized=cv2.resize(frame,(max(1,int(w*scale)),max(1,int(h*scale))))
                    rgb=Image.fromarray(cv2.cvtColor(resized,cv2.COLOR_BGR2RGB))
                    current_image=blank.copy();current_image.paste(rgb,((240-rgb.width)//2,(140-rgb.height)//2))
                    picture.config(image=current_image); shown_frame=frame_info[1]
                    next_preview=now+1/max(1,CONFIG['preview_fps'])
                elif not visit.near and shown_frame is not None:
                    current_image=blank;picture.config(image=current_image);shown_frame=None
                    gate_map_key=None  # redraw the entry parking map after the preview ends
                elif visit.near and not fresh and visit.phase=='preview':
                    status=camera_status
            if sensor:
                if entry_done and now>=entry_done_until:entry_done=False
                node_snapshot={'type':'node_state','source':device,'session':session,'demo_version':'6.5',
                    'vehicle':(visit.id is not None) if d is not None else None,
                    'registered':visit.phase=='open',
                    'allowed':visit.opened and hw['servo']=='抬杆指令已执行',
                    'done':entry_done,'visit':visit.id,'phase':visit.phase,
                    'leaving':bool(visit.opened and visit.id is not None and visit.far_since is not None),
                    'gate':hw['servo'],
                    'plate':plate if visit.phase in ('card','open') else None,
                    'recognition_error':status.startswith(RECOGNITION_ERROR_PREFIXES),
                    'recognition_detail':status if status.startswith(RECOGNITION_ERROR_PREFIXES) else ''}
                if not connected.is_set():last_node_state=None
                if connected.is_set() and node_snapshot!=last_node_state:
                    if publish(node_snapshot):last_node_state=dict(node_snapshot)
            while not inbox.empty():
                msg=inbox.get_nowait()
                if msg.get('_topic')==PARKING_TOPIC:
                    accepted=parking.accept(msg,now,msg.get('_retained',False))
                    if accepted and not sensor:
                        receipt=parking.acknowledgement(msg)
                        if receipt:
                            client.publish(PARKING_COMMAND_TOPIC,json.dumps(receipt),qos=0,retain=False)
                            print('PARKING state/probe applied; controller receipt sent',flush=True)
                    continue
                if sensor and msg.get('type')=='phone_demo':
                    idle=(visit.id is None and not visit.opened and not closing_visit and not busy
                          and not gate_jobs.qsize() and hw['servo']!='闸杆动作中' and (d is None or d>=10))
                    if connected.is_set():demo.handle(msg,idle,d)
                    continue
                message_source=msg.get('source','entry')
                if not sensor and message_source not in dashboards:continue
                if not sensor and message_source in dashboards:
                    dashboard=dashboards[message_source];assembler=assemblers[message_source]
                if msg.get('type') in ('card_check','card_reply'):
                    signed={k:v for k,v in msg.items() if not k.startswith('_')}
                    if not demo.verify(signed):continue
                    if sensor and msg['type']=='card_reply' and checking and msg.get('target')==device:
                        if (visit.near and visit.phase=='card' and visit.id==checking['visit'] and
                            plate==checking['plate'] and now-check_time<=5 and
                            all(msg.get(k)==checking[k] for k in ('id','visit','uid','plate'))):
                            card_error=msg.get('error','核验失败')
                            if card_error=='':approved=checking['uid']
                            checking=None
                    elif not sensor and msg['type']=='card_check':
                        reply={k:msg.get(k) for k in ('id','visit','uid','plate')}
                        try:
                            reason,cents=store.authorize(message_source,reply['visit'],reply['plate'],reply['uid'])
                        except Exception as exc:
                            print('CARD',type(exc).__name__,flush=True)
                            reason,cents='核验失败，请重新刷卡',0
                        reply.update(type='card_reply',target=message_source,error=reason,cents=cents)
                        publish(dict(reply,mac=demo.sign(reply)))
                    continue
                if sensor and msg.get('type')=='presence_query' and msg.get('target','all') in ('all',device):
                    poll_id=msg.get('request_id')
                    reply=dict(node_snapshot,request_id=poll_id)
                    if isinstance(poll_id,str) and len(poll_id)==32:
                        reply['demo_offer']=demo.offer(poll_id)
                    publish(reply)
                    continue
                if not sensor and msg.get('type') in ('presence','node_state'):
                    accepted=nodes.accept(msg,msg.get('_retained',False),now)
                    if accepted and msg.get('type')=='node_state':
                        demo.observe(message_source,msg.get('demo_version'),msg.get('request_id'),msg.get('demo_offer'))
                        old_status=dashboard.status
                        if dashboard.observe(msg):controller_images[message_source]=blank
                        if dashboard.status!=old_status and dashboard.visit is not None:display_source=message_source
                    continue
                if sensor and msg.get('type')=='card_list':
                    signed={k:v for k,v in msg.items() if not k.startswith('_')}
                    if not demo.verify(signed) or not isinstance(msg.get('bindings'),dict):continue
                    if bindings!=msg['bindings']:
                        bindings=msg['bindings']
                        try:
                            card_file.parent.mkdir(parents=True,exist_ok=True)
                            temp=card_file.with_suffix('.tmp')
                            temp.write_text(json.dumps(signed))
                            temp.replace(card_file)
                        except OSError:
                            boot_stage('CARDS cache unavailable')
                    continue
                if sensor and msg.get('type')=='member_list' and isinstance(msg.get('plates'),list):
                    signed={k:v for k,v in msg.items() if not k.startswith('_')}
                    if not demo.verify(signed):continue
                    plates={normalize_plate(p) for p in msg['plates'] if isinstance(p,str) and 5<=len(normalize_plate(p))<=12}
                    if plates!=members:
                        members=plates
                        try:
                            member_file.parent.mkdir(parents=True,exist_ok=True)
                            temp=member_file.with_suffix('.tmp')
                            temp.write_text(json.dumps(signed))
                            temp.replace(member_file)
                        except OSError:
                            boot_stage('MEMBERS cache unavailable')
                    continue
                if sensor and msg.get('type')=='gate_override':
                    signed={k:v for k,v in msg.items() if not k.startswith('_')}
                    ident,action,issued=msg.get('id'),msg.get('action'),msg.get('issued')
                    if (msg.get('_topic')==ACK_TOPIC and msg.get('target')==device
                            and demo.verify(signed) and isinstance(ident,str)
                            and re.fullmatch(r'[0-9a-f]{32}',ident) is not None
                            and action in ('open','close') and type(issued) is int
                            and abs(int(time.time()*1000)-issued)<=30000):
                        if ident not in override_seen:
                            override_seen.append(ident)
                            if safe_put(gate_jobs,('force_'+action,ident)):
                                print('GATE override accepted',action,flush=True)
                            else:
                                print('GATE override queue full',flush=True)
                    continue
                if sensor and msg.get('type')=='manual_open' and msg.get('target')==device and isinstance(msg.get('id'),str):
                    if msg['id'] in manual_seen:continue
                    manual_seen=(manual_seen+[msg['id']])[-32:]
                    ok,reason=False,''
                    if visit.id is None or msg.get('visit')!=visit.id:reason='车辆已变化'
                    elif not visit.near:reason='车辆不在识别区'
                    elif visit.phase not in ('preview','ocr','card'):reason='本车已放行'
                    else:
                        # Remote release only for the same confirmed vehicle; hardware still checks distance.
                        ok=True;visit.phase,visit.opened='open',True;rfid_enabled.clear()
                        gate_sent_at=now;safe_put(gate_jobs,'open');manual_visit=visit.id
                        if plate in ('--','',None):plate=UNKNOWN_PLATE
                        card_status='已刷卡:手动';status='管理端手动放行'
                        stages.append({'type':'workflow','id':uuid.uuid4().hex,'visit':visit.id,'uid':'手动','manual':True,
                                       'plate':plate,'stage':'card','servo':'手动放行','distance_cm':d,'last':0,'created':now})
                        if pending is None and fresh:
                            encoded=photo_payload(frame_info[2])
                            if encoded:
                                photo_visit=visit.id;photo_parts=make_photo_parts(visit.id,encoded);photo_index=0;photo_due=now;photo_started=now
                    publish({'type':'manual_result','id':msg['id'],'ok':ok,'reason':reason})
                    continue
                if not sensor and msg.get('type')=='manual_result':
                    side='入口' if message_source=='entry' else '出口'
                    notice=((side+'手动放行成功') if msg.get('ok') else (side+'未执行：'+str(msg.get('reason',''))[:10]),now+4,
                            '#15803D' if msg.get('ok') else '#B91C1C')
                    continue
                if sensor and msg.get('type')=='photo_ack' and msg.get('visit')==photo_visit:
                    photo_parts=[]
                    continue
                if not sensor and msg.get('type')=='photo_chunk':
                    encoded=assembler.accept(msg,dashboard.visit,now)
                    if encoded is not None:
                        try:
                            photo=decode_photo(encoded);photo.thumbnail(blank.size)
                            current_image=blank.copy();current_image.paste(photo,((blank.width-photo.width)//2,(blank.height-photo.height)//2))
                            controller_images[message_source]=current_image
                            photo_raw[message_source]=(msg['visit'],base64.b64decode(encoded))
                            publish({'type':'photo_ack','visit':msg['visit']})
                        except (ValueError,OSError,TypeError):
                            print('PHOTO decode rejected',flush=True)
                    continue
                if sensor:
                    if pending and msg.get('type')=='plate_ack' and msg.get('id')==pending['id']:
                        if msg.get('status') in ('received','played','failed'):
                            pending=None  # optional synchronization; never gate local processing
                    if msg.get('type')=='workflow_ack':
                        if not demo.verify({k:v for k,v in msg.items() if not k.startswith('_')}):continue
                        completed=any(e['id']==msg.get('id') and e.get('stage') in ('parked','exited') for e in stages)
                        stages=[e for e in stages if e['id']!=msg.get('id')]
                        if completed:save_receipts()
                elif msg.get('type')=='plate' and msg.get('source') in ('entry','exit') and valid_event(dict(msg,source='entry')):
                    if dashboard.apply(msg,now):
                        controller_images[message_source]=blank;display_source=message_source
                        center.recent[message_source]={'plate':msg['plate'],'time':time.strftime('%H:%M:%S')}
                        # First time this vehicle's plate is seen: queue the greeting (in event order).
                        member=bool(msg.get('member')) or (store is not None and store.is_member(msg['plate']))
                        if not safe_put(jobs,('speech',msg['id'],announcement('member' if member else 'plate',message_source,msg['plate']))):
                            print('SPEECH queue full, skipped',flush=True)
                    controller_distance=msg.get('distance_cm')
                    ack=cache.items.get(msg['id']) or cache.put(msg['id'],'received')
                    publish(dict(ack,type='plate_ack'))
                elif msg.get('type')=='workflow' and isinstance(msg.get('id'),str) and isinstance(msg.get('uid'),str):
                    if msg.get('stage') in ('parked','exited'):
                        if store is None:continue
                        if not demo.verify({k:v for k,v in msg.items() if not k.startswith('_')}):continue
                    if dashboard.apply(msg,now):
                        display_source=message_source
                        if msg.get('stage')=='card' and message_source=='entry' and isinstance(msg.get('visit'),str):
                            # Released at the entry: pick this car's AI slot here and hold it 60 s for the phone page.
                            advice=parking.recommend(now) if parking.current(now)['free'] else {'slot':None}
                            if advice['slot']:
                                guides[msg['visit']]=advice['slot'];parking.reserve(advice['slot'],now)
                                while len(guides)>20:guides.pop(next(iter(guides)))
                        if msg.get('stage')=='card' and msg['uid']!='会员':
                            safe_put(jobs,('speech',msg['id'],announcement('manual' if msg['uid']=='手动' else 'card',message_source)))
                    if msg.get('stage') in ('parked','exited') and store is not None:
                        raw=photo_raw.get(message_source);uid=msg.get('uid','')
                        value=msg.get('plate') if isinstance(msg.get('plate'),str) and msg.get('plate') not in ('','--') else UNKNOWN_PLATE
                        try:
                            jpeg=raw[1] if raw and raw[0]==msg.get('visit') else None
                            if msg['stage']=='exited' and uid.isdigit():
                                saved=store.settle(msg.get('visit'),value,uid,jpeg)
                            else:
                                saved=(store.record_entry if msg['stage']=='parked' else store.record_exit)(
                                    msg.get('visit'),value,uid,jpeg,manual=uid=='手动',
                                    **({'guide':guides.pop(msg.get('visit'),'')} if msg['stage']=='parked' else {}))
                            if saved:
                                center.changed.set()
                                print('RECORD saved',msg['stage'],flush=True)
                        except Exception as exc:
                            print('RECORD failed',type(exc).__name__,flush=True)
                            continue
                    controller_distance=msg.get('distance_cm')
                    card_status='已刷卡:'+msg['uid'];servo_status=str(msg.get('servo','--'));status='收到舵机状态' if msg.get('stage')=='servo' else '入口已刷卡'
                    receipt={'type':'workflow_ack','id':msg['id']}
                    publish(dict(receipt,mac=demo.sign(receipt)))
            while not results.empty():
                kind,event_id,value=results.get_nowait()
                if kind in ('ocr','error_ocr'):busy=False
                if kind=='ocr' and visit.recognized(event_id):
                    plate=value['plate'];card_started=now
                    is_member=normalize_plate(plate) in members
                    member_visit=event_id if is_member else None
                    status='会员车辆，免刷卡' if is_member else '识别成功，请刷卡'
                    pending={'type':'plate','version':1,'source':device,'id':event_id,'plate':plate,'member':is_member,
                             'distance_cm':d,'last':0,'created':now}
                    photo_visit=event_id;photo_parts=make_photo_parts(event_id,value['photo']);photo_index=0;photo_due=now;photo_started=now
                elif kind=='error_ocr' and visit.id is not None and visit.id==event_id:
                    visit.phase='preview';status=value;next_auto=now+3
                elif not sensor and kind in ('speech','error_speech'):
                    status='播报完成' if kind=='speech' else '播报失败:'+value
                    center.completed(event_id,kind=='speech')
                    if kind=='error_speech':print('SPEECH failed',value,flush=True)
            if sensor:
                stages=[e for e in stages if e.get('stage') in ('parked','exited') or now-e.get('created',now)<60]
                if pending and now-pending.get('created',now)>=60:pending=None
                for event in ([pending] if pending else [])+stages:
                    if (visit.near or event.get('stage') in ('parked','exited') or event.get('type')=='plate') and now-event['last']>=2:
                        body={k:v for k,v in event.items() if k not in ('last','created')}
                        if body.get('stage') in ('parked','exited'):
                            body['source']=device
                            body['mac']=demo.sign(body)
                        if publish(body):event['last']=now
                if photo_parts and now-photo_started>=60:photo_parts=[]
                if photo_parts and now>=photo_due and connected.is_set():
                    if publish(photo_parts[photo_index]):
                        photo_index+=1;photo_due=now+.08
                        if photo_index>=len(photo_parts):photo_index=0;photo_due=now+3
            else:
                if connected.is_set() and not previous_connection:
                    nodes.next_poll=next_member_sync=0
                previous_connection=connected.is_set()
                if connected.is_set():
                    query=nodes.poll(now)
                    if query:
                        publish(query)
                    if now>=next_member_sync or center.changed.is_set():
                        center.changed.clear()
                        listing={'type':'member_list','plates':store.members() if store is not None else sorted(members)}
                        synced=publish(dict(listing,mac=demo.sign(listing)))
                        if store is not None:
                            cards={'type':'card_list','bindings':card_snapshot(store.db)}
                            synced=publish(dict(cards,mac=demo.sign(cards))) and synced
                        next_member_sync=now+(3 if synced else 1)
                else:
                    for node in nodes.nodes.values():node['online']=False
                nodes.expire(now)
                for name,model in dashboards.items():
                    if model.tick(now):controller_images[name]=blank
                dashboard=dashboards[display_source]
                # Keys: the side with a vehicle = manual release; otherwise A=live page, B=records.
                if center.deleted.is_set():
                    center.deleted.clear()
                    if screen.page in ('list','detail') and store is not None:
                        total=store.count();pages=max(1,(total+4)//5);list_index%=pages
                        screen.show_list(store.page(list_index),list_index,pages,total)
                while True:
                    try:event=screen.events.get_nowait()
                    except queue.Empty:break
                    if event[0] in ('detail','delete','delete_no') and screen.page in ('list','detail') and store is not None:
                        row=store.get(event[1])
                        if row:screen.show_detail(row,store.photo_path(row['entry_photo']),store.photo_path(row['exit_photo']),
                                                  confirm=event[0]=='delete')
                        continue
                    if event[0]=='delete_yes' and screen.page=='detail' and store is not None:
                        deleted=store.delete(event[1]);center.changed.set();boot_stage('RECORD deleted id=%s ok=%s' % (event[1],deleted))
                        total=store.count();pages=max(1,(total+4)//5);list_index%=pages
                        screen.show_list(store.page(list_index),list_index,pages,total)
                        continue
                    if event[0] not in ('a','b'):continue
                    side='entry' if event[0]=='a' else 'exit'
                    if screen.page=='detail':
                        pass  # A/B from detail returns to the list below
                    elif dashboards[side].visit is not None:
                        if screen.page!='live':screen.show_live()
                        if dashboards[side].rank<2 and connected.is_set():
                            publish({'type':'manual_open','target':side,'visit':dashboards[side].visit,'id':uuid.uuid4().hex})
                            notice=('已发送手动'+('入场' if side=='entry' else '出场'),now+4,'#1D4ED8')
                        else:
                            notice=(('入口' if side=='entry' else '出口')+('已放行' if connected.is_set() else 'MQTT未连接'),now+3,'#64748B')
                        continue
                    elif event[0]=='a':
                        if screen.page!='live':screen.show_live()
                        continue
                    else:
                        list_index=0 if screen.page=='live' else list_index+1
                    total=store.count() if store is not None else 0
                    pages=max(1,(total+4)//5);list_index%=pages
                    screen.show_list(store.page(list_index) if store is not None else [],list_index,pages,total)
                for key in ('entry','exit'):
                    visit_now=dashboards[key].visit
                    if visit_now is not None and visit_now!=last_visits[key] and screen.page!='live':screen.show_live()
                    last_visits[key]=visit_now
            if sensor and visit.id is None and visit.near_since is not None:
                status='确认有车 %.1f/%.1fs' % (min(now-visit.near_since,visit.arrival_delay),visit.arrival_delay)
            elif sensor and visit.id is None and visit.near_since is None:
                status='等待车辆'
            elif sensor and visit.far_since is not None:
                status='确认无车 %.1f/%.1fs' % (min(now-visit.far_since,visit.delay),visit.delay)
            if sensor:
                # Released car has left: show 正在入库/出库 through the 3s check and gate-down, never 欢迎光临.
                leaving=(visit.opened and visit.id is not None and visit.far_since is not None) or closing_visit is not None
                headline,tone=gate_headline(device,visit.phase,visit.id,visit.near_since is not None,visit.auto,status,entry_done,leaving,
                                            member_visit is not None and member_visit==visit.id)
                labels[2].config(color=TONE_COLORS[tone])
                showing=plate if visit.phase in ('card','open') or entry_done or leaving else ''
                problem=status.startswith(RECOGNITION_ERROR_PREFIXES+('摄像头失败',)) or card_status.startswith('硬件错误')
                if card_error and visit.phase=='card' and visit.near:
                    bottom,bottom_color=card_error,'#B91C1C'
                    card_status='等待刷卡' if checking else '卡片未通过'
                elif problem:bottom,bottom_color=(status if not card_status.startswith('硬件错误') else card_status)[:20],'#B91C1C'
                elif leaving and closing_visit is None:
                    bottom,bottom_color='车辆已离开，%.0f秒后落杆' % max(0,visit.delay-(now-visit.far_since)+.49),'#1D4ED8'
                elif leaving:bottom,bottom_color='正在落杆','#1D4ED8'
                elif manual_visit is not None and manual_visit==visit.id:bottom,bottom_color='管理端已手动放行','#1D4ED8'
                else:bottom,bottom_color='A 切换自动/手动    B 拍照','#64748B'
                labels[4].config(color=bottom_color)
                for widget,(value,color) in zip(info_values,(distance_view(d),card_view(card_status),gate_view(servo_status))):
                    widget.config(text=value,color=color)
                mode_text,plate_text=gate_detail(visit.auto,showing)
                ip_text,light_color=gate_network_text(network['gate_link'],connected.is_set())
                mqtt_light.config(color=light_color)
                if demo.active():
                    mode_text,headline,plate_text,bottom='暂停自动流程','手机演示','','请在手机结束演示'
                text_values=[ip_text,mode_text,headline,plate_text,bottom]
            else:
                text_values=['MQTT: '+network['status'],
                         '超声波: '+(str(round(d,1))+' cm' if d is not None else '--') if sensor else '超声波: '+str(controller_distance if controller_distance is not None else '--')+' cm (上次)',
                         '刷卡: '+card_status,'舵机: '+servo_status,'车牌: '+plate,
                         ('自动' if visit.auto else '手动')+' | '+status if sensor else status,
                         'A切换模式  B拍照' if sensor else '等待入口事件']  # legacy layout; controller overrides below
            if not sensor:
                text_values=[]
                link={'entry':nodes.nodes['entry']['online'],'exit':nodes.nodes['exit']['online'],
                      'parking':connected.is_set() and parking.link_online(now)}
                network['all_online']=all(link.values())
                center.links={'mqtt':connected.is_set(),'nodes':link,'time':time.strftime('%H:%M:%S'),
                              'versions':{name:info[1] for name,info in list(demo.heartbeat.items())}}
                if not connected.is_set():parking.online=False
                lanes={key:dashboards[key].lane()+(dashboards[key].plate,controller_images[key]) for key in ('entry','exit')}
                if notice[1]>now:footer_text,footer_color=notice[0],notice[2]
                elif store is None:footer_text,footer_color='记录存储不可用，请查看日志','#B91C1C'
                else:
                    footer_text=controller_footer(network['wifi'],web.server_address[1] if web else None,connected.is_set())
                    footer_color='#64748B' if web is not None and connected.is_set() else '#B91C1C'
                screen.update_live(link,lanes,parking.current(now)['slots'],parking.counts_text(now),footer_text,footer_color)
            if parking_summary is not None:
                if not connected.is_set():parking.online=False
                occupancy=parking.current(now)
                if device=='entry':
                    guide_line=('空闲 %s/%s · 请前往 %s' % (occupancy['free'],occupancy['total'],occupancy['guide'])) if occupancy['online'] and occupancy['free'] else parking.guide_text(now)
                else:
                    guide_line=parking.counts_text(now) if occupancy['online'] else '车位数据未连接'
                parking_summary.config(text=guide_line,
                    color='#15803D' if occupancy['online'] and occupancy['free'] else '#B91C1C' if occupancy['online'] and occupancy['guide']=='已满' else '#64748B')
                show_map=shown_frame is None
                key=(tuple(occupancy['slots'][x] for x in parking.slots),occupancy['guide'])
                if show_map and key!=gate_map_key:
                    gate_map_key=key;gate_map=gate_map_image(parking.slots,occupancy['slots'],occupancy['guide'] if device=='entry' else None)
                    current_image=gate_map;picture.config(image=gate_map)
                for cell,word,slot in zip(parking_cells,slot_words,parking.slots):
                    value=occupancy['slots'][slot]
                    cell.config(text=slot if show_map else '')
                    word.config(text=('未知' if value is None else '占用' if value else '空闲') if show_map else '')

            for label,text in zip(labels,text_values):
                label.config(text=text if sensor and label is labels[0] else text[:32])
            time.sleep(.015)
    finally:
        stop.set();rfid_enabled.clear()
        if cam:cam.activate(None)
        if sensor and connected.is_set():
            try:
                client.publish(STATE_TOPIC,presence_payload('offline'),qos=1,retain=True).wait_for_publish(timeout=1)
            except (RuntimeError,ValueError):
                pass
        client.disconnect();client.loop_stop()
        time.sleep(.5)  # let camera/servo/RFID threads release hardware after stop is set
        if store is not None:
            try:store.db.close()
            except Exception:pass
        if EXIT_REQUESTED or sys.exc_info()[0] in (KeyboardInterrupt,SystemExit):
            boot_stage('EXIT cleanup, removed %d cache files' % clear_runtime_cache(CONFIG['photo_dir'] if sensor else None))


if __name__=='__main__':
    install_exit_signals()
    instance=single_instance()
    if instance is None:
        print('已有同角色程序在运行（可能是开机自启动），请先在Home菜单停止后再运行。',flush=True)
        sys.exit(0)
    try:
        run_logged()
    except (KeyboardInterrupt,SystemExit):
        raise
    except Exception:
        import traceback
        traceback.print_exc()
        print('程序异常，5秒后自动重启；详情见 smart-parking/logs 启动日志。',flush=True)
        time.sleep(5)
        os.execv(sys.executable,[sys.executable]+sys.argv)
