# -*- coding: utf-8 -*-
# V6.5 现场增强：管理员可清除在场车辆、强制抬/落杆；OCR 区分接口异常与车牌不正确。
# 程序：管理端
# 主要功能：管理端：三终端在线、入口/出口实时流程与抓拍、车位分布；出入库记录数据库(30条)与记录页；A/B手动入场/出场或翻页；语音播报。
# V6.5：公共页直接展示车位沙盘与AI推荐；运营数据需管理员登录；3D车辆颜色由管理端对同一帧图像本地取像素。
# 管理员可一键清空车辆出入库记录（保留停车卡绑定、余额、流水、会员名单）。
# 运行环境：行空板M10、Mind+ Python、SIoT V2、MQTT1883。
# 配置：搜索 CONFIG =；综合版出入口默认自动发现，管理端用127.0.0.1。
# 接线：入口/出口RFID I2C、Trig P21、Echo P22、舵机P23、USB相机；控制端接音箱。
# 连接通知与小分片照片使用parking_sensor_state；异常离线检测有延迟。
# 控制端无需入口传感器；入口不等待控制端，管理端手动放行仅对仍在识别区的同一辆车有效；落杆后上报入库事件。
# 百度识别/语音需要互联网。停止使用Mind+或Home。导出含密钥，禁止公开上传。

import base64

import colorsys

import io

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
    """Query the entry/exit boards in real time. Only fresh reports extend the five-second lease."""
    def __init__(self):
        self.nodes={name:{'online':False,'vehicle':None,'registered':None,'allowed':None,
                          'done':False,'leaving':None,'phase':None,'distance':None,'gate':None,
                          'last_seen':None,'session':None} for name in ('entry','exit')}
        self.next_poll=0;self.nonce=None
    def poll(self,now):
        import uuid
        if now<self.next_poll:return None
        self.next_poll=now+0.5;self.nonce=uuid.uuid4().hex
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
        distance=msg.get('distance')
        if distance is not None and (type(distance) not in (int,float) or not 0<=distance<=500):return False
        for key in ('gate','phase'):
            if msg.get(key) is not None and not isinstance(msg.get(key),str):return False
        if msg.get('leaving') is not None and type(msg.get('leaving')) is not bool:return False
        node.update(online=True,session=msg.get('session'),
                    last_seen=time.monotonic() if now is None else now)
        for key in ('vehicle','registered','allowed','done'):node[key]=msg.get(key)
        for key in ('distance','gate','phase','leaving'):
            if key in msg:node[key]=msg.get(key)
        return True
    def row(self,name):
        node=self.nodes[name]
        if not node['online']:return '状态未知（离线）'
        def word(key,yes,no):
            return '未知' if node[key] is None else yes if node[key] else no
        return ' / '.join((word('vehicle','有车辆','无车辆'),word('registered','已登记','未登记'),
                           word('allowed','允许通行','禁止通行')))


class RealtimeActivity:
    """Ordered log of real entry/exit and parking-array changes for the live camera."""
    def __init__(self,limit=32):
        self.lock=threading.Lock();self.revision=0;self.events=[]
        self.limit=limit

    def push(self,source,kind,**detail):
        with self.lock:
            self.revision+=1
            self.events.append({'rev':self.revision,'source':source,'kind':kind,'detail':detail})
            if len(self.events)>self.limit:
                del self.events[:-self.limit]
            return self.revision

    def snapshot(self):
        with self.lock:
            return {'revision':self.revision,'events':[dict(item) for item in self.events]}

    def clear(self):
        with self.lock:
            self.events=[]

    def node_changed(self,source,before,after):
        """Publish only transitions reported by a real, online entry/exit board."""
        if not before or not before.get('online') or not after.get('online'):
            return

        def near(node):
            value=node.get('distance')
            return type(value) in (int,float) and 2<=value<10

        if not near(before) and near(after):
            self.push(source,'ultrasonic',distance=round(float(after['distance']),1))
        if after.get('vehicle') is not None and before.get('vehicle')!=after.get('vehicle'):
            self.push(source,'vehicle',vehicle=after.get('vehicle') is True,distance=after.get('distance'))
        if before.get('gate')!=after.get('gate') and after.get('gate') is not None:
            self.push(source,'gate',gate=after.get('gate'),allowed=after.get('allowed') is True)
        elif before.get('allowed') is True and after.get('allowed') is not True:
            # The snapshot can jump from "open" to "closed" when the servo finishes its down stroke.
            self.push(source,'gate',gate=after.get('gate') or '落杆完成',allowed=False)
        if source=='exit' and after.get('leaving') is True and before.get('leaving') is not True:
            self.push('exit','exit',leaving=True)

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

    def reset(self):
        self.last.clear()
        self.rate.clear()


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
CLEAR_CARD = '清场'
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

    def _count(self, row, db=None):
        # Independent of the 30-photo rolling window. Preserve fees at exit time.
        db = self.db if db is None else db
        for side in ('entry','exit'):
            stamp,visit = row[side+'_time'],row[side+'_visit']
            if not visit or stamp is None:
                continue
            fee = 0
            if side=='exit' and row['entry_time'] is not None:
                member = MEMBER_CARD in (row['entry_card'],row['exit_card'])
                fee = row['charged']//100 if row['charged'] is not None else parking_fee(stamp-row['entry_time'],member,self.fee_rule)[0]
            db.execute('INSERT OR IGNORE INTO gate_events VALUES(?,?,?,?)',(side,visit,stamp,fee))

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

    def clear_records(self, db=None):
        """Reset only vehicle records and their photos; keep cards, wallet and members."""
        db = self.db if db is None else db
        with db:
            db.execute('BEGIN IMMEDIATE')
            rows = db.execute('SELECT entry_visit,exit_visit,entry_photo,exit_photo FROM records').fetchall()
            for row in rows:
                for side in ('entry','exit'):
                    visit = row[side+'_visit']
                    if visit:
                        db.execute('INSERT OR IGNORE INTO deleted_visits VALUES(?,?)',(side,visit))
            db.execute('DELETE FROM quotes')
            db.execute('DELETE FROM gate_events')
            cleared = db.execute('DELETE FROM records').rowcount
        photos = 0
        for row in rows:
            for name in (row['entry_photo'],row['exit_photo']):
                if name and name==os.path.basename(name) and name.endswith('.jpg'):
                    try:
                        os.remove(os.path.join(self.photo_dir,name))
                        photos += 1
                    except FileNotFoundError:
                        pass
                    except OSError:
                        print('RECORD photo cleanup failed',flush=True)
        return {'cleared':cleared,'photos':photos}

    def clear_present(self, db=None, now=None):
        """Mark every in-lot record as exited for a deliberate ghost-vehicle reset.

        History, photos, cards, wallets and members stay intact. No money is deducted;
        charged=0 keeps the forced exit out of the receivable-fee total.
        """
        db = self.db if db is None else db
        now = time.time() if now is None else float(now)
        marked = 0
        with db:
            db.execute('BEGIN IMMEDIATE')
            rows = db.execute("SELECT id FROM records WHERE status='在场' ORDER BY id").fetchall()
            for row in rows:
                record_id = row['id']
                db.execute('DELETE FROM quotes WHERE record=?', (record_id,))
                changed = db.execute(
                    "UPDATE records SET exit_visit=?,exit_time=?,exit_card=?,exit_manual=1,charged=0,status='已出场' "
                    "WHERE id=? AND status='在场'",
                    ('clear-' + uuid.uuid4().hex, now, CLEAR_CARD, record_id)).rowcount
                if changed:
                    marked += changed
                    fresh = db.execute('SELECT * FROM records WHERE id=?', (record_id,)).fetchone()
                    self._count(fresh,db)
        return {'marked': marked}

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


def plate_report(plate, row, member, now, rule=None, actual_slot=''):
    """把记录换算成手机页面显示内容：时长、费用、实际所在车位。"""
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
    actual = actual_slot if isinstance(actual_slot,str) and actual_slot else ''
    report.update(found=True, plate=row['plate'], status=row['status'], fee=fee, duration=duration_text(minutes),
                  minutes=int(minutes), entry_time=clock(row['entry_time']), exit_time=clock(row.get('exit_time')),
                  guide=guide, actual_slot=actual)
    if row['status'] == '在场':
        report['tip'] = ('会员车辆免费停车。' if member else '出场时请在出口刷卡，费用以出口为准。') + (
            ('车辆实际停在 %s 车位，请前往该位置。' % actual) if actual
            else '暂未定位到具体车位，请以现场为准。')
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
        self.reset_requested = threading.Event()
        self.clear_lock = threading.Lock()
        self.gate_sender = None
        self.links = {}
        self.recent = {}
        self.audio_lock = threading.Lock()
        self.audio = {'state':'idle','message':'等待播报','volume':volume}
        self.latest_card = None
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
        return dict(self.links,recent=dict(self.recent),audio=dict(self.audio),storage=bool(self.store),
                    latest_card=dict(self.latest_card) if self.latest_card else None)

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

    def clear_records(self,data):
        if data.get('confirm') is not True:
            raise ValueError('请确认清空全部车辆出入库记录')
        if not self.store:
            raise ValueError('记录库不可用')
        with self.clear_lock:
            with self.connection() as db:
                result = self.store.clear_records(db)
        self.deleted.set()
        self.changed.set()
        self.reset_requested.set()
        return result

    def clear_present(self,data):
        if data.get('confirm') is not True:
            raise ValueError('请确认清除全部在场车辆')
        if not self.store:
            raise ValueError('记录库不可用')
        with self.clear_lock:
            with self.connection() as db:
                result = self.store.clear_present(db)
        self.deleted.set()
        self.changed.set()
        self.reset_requested.set()
        return result

    def gate_override(self,data):
        side, action = data.get('side'), data.get('action')
        if side not in ('entry','exit') or action not in ('open','close'):
            raise ValueError('无效的道闸指令')
        if data.get('confirm') is not True:
            raise ValueError('请先确认现场安全')
        sender = self.gate_sender
        if sender is None:
            raise ValueError('道闸控制尚未就绪，请稍后再试')
        ident, issued = uuid.uuid4().hex, int(time.time()*1000)
        if not sender(side,action,ident,issued):
            raise ValueError('管理端 MQTT 未连接，指令未发送')
        return {'sent':True,'id':ident,'side':side,'action':action,
                'message':('入口' if side=='entry' else '出口')+('抬杆' if action=='open' else '落杆')+'指令已发送，请目视确认'}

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
                    if not uid:
                        raise ValueError('卡号不正确：应为 1-10 位十进制数字')
                    top_up(db,uid,data.get('amount'),data.get('token'),time.time())
                elif action in ('bind','unbind'):
                    if not uid:
                        raise ValueError('卡号不正确：应为 1-10 位十进制数字')
                    if not plate:
                        raise ValueError('请填写完整车牌，例如 京A88888')
                    if not re.fullmatch(r'[一-鿿][A-Z][A-Z0-9]{4,5}[A-Z0-9港澳警学挂领使]',plate):
                        raise ValueError('车牌格式不正确：需为 7 或 8 位，例如 京A88888')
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
                    raise ValueError('无效的卡片操作')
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

# 功能：管理端内置手机查询网页（端口8899）：输入车牌查停车时长/费用/车位引导；实时车位 3D 沙盘与AI推荐；20区域推荐模拟。
# 运行环境：行空板M10 Python3.7+标准库http.server，无第三方依赖；手机与管理端连同一热点，浏览器访问 http://管理端IP:8899。
# 接口：/ 网页；/api/query?plate=京A88888；/api/lot 实时车位+3D车辆+推荐；/api/sim?seed=1 二十区域模拟；/three.min.js 3D组件。查询只读。设备演示仅限可信局域网模型。
import json
import threading
from urllib.parse import urlparse, parse_qs

try:
    from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
except ImportError:  # Python<3.7
    from http.server import HTTPServer as ThreadingHTTPServer, BaseHTTPRequestHandler



# ---- 3D 车位沙盘资源（three.js r160，MIT 许可；从 shared/parking_sandbox.py 内联）----
import zlib

THREE_JS_B64 = (
    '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'
    '9frp'
)

SANDBOX_CSS = r'''/* ---------- 3D 停车场沙盘（嵌入“停车场车位”卡片） ---------- */
.stage{position:relative;width:100%;height:clamp(300px,50vw,440px);margin-top:12px;border-radius:18px;overflow:hidden;background:#cfc2af;corner-shape:squircle;isolation:isolate}
.stage canvas{display:block;width:100%;height:100%;touch-action:none;outline:none;cursor:grab}
.stage canvas.grabbing{cursor:grabbing}
.stage .vignette{position:absolute;inset:0;pointer-events:none;z-index:1;background:radial-gradient(ellipse 78% 72% at 50% 46%,transparent 52%,rgba(48,36,20,.20) 100%)}
.stage #spots,.stage #slotTags{position:absolute;inset:0;pointer-events:none;overflow:hidden}
.stage #slotTags{z-index:2}
.stage #vehicleTags{position:absolute;inset:0;z-index:4;pointer-events:none;overflow:hidden}
.stage #spots{z-index:3}
.stage .slot-tag{position:absolute;left:0;top:0;padding:1px 4px;border-radius:6px;font:600 9px/1.55 "Segoe UI",system-ui,sans-serif;letter-spacing:0;white-space:nowrap;border:1px solid rgba(255,255,255,.8);box-shadow:0 1px 4px rgba(20,28,25,.2);opacity:0;transition:opacity .2s;will-change:transform}
.stage #slotTags.on .slot-tag{opacity:1}
.stage .slot-tag.free{background:#86efac;color:#065F46}
.stage .slot-tag.occupied{background:#fca5a5;color:#7F1D1D}
.stage .slot-tag.unknown{background:#e2e8f0;color:#475569}
.stage .slot-tag.rec{box-shadow:0 0 0 2px #F59E0B,0 2px 8px rgba(20,28,25,.2)}
.stage .vehicle-tag{position:absolute;left:0;top:0;padding:2px 6px;border-radius:7px;background:rgba(255,255,255,.96);border:1px solid rgba(27,31,30,.16);color:#1b1f1e;font:600 10px/1.35 "Segoe UI",system-ui,sans-serif;letter-spacing:.1px;white-space:nowrap;box-shadow:0 4px 12px rgba(20,28,25,.24);opacity:0;transition:opacity .25s;will-change:transform}
.stage .vehicle-tag.on{opacity:1}
.stage .vehicle-tag:after{content:"";position:absolute;left:50%;bottom:-4px;width:7px;height:7px;margin-left:-3.5px;background:rgba(255,255,255,.96);border-right:1px solid rgba(27,31,30,.16);border-bottom:1px solid rgba(27,31,30,.16);transform:rotate(45deg)}
.stage .tools{position:absolute;right:10px;top:10px;z-index:8;display:flex;gap:6px}
.stage .tool{display:inline-flex;align-items:center;justify-content:center;gap:6px;height:34px;padding:0 11px;border-radius:17px;border:1px solid rgba(255,255,255,.65);background:rgba(250,247,240,.84);color:#2c3c34;font-size:11.5px;font-weight:600;letter-spacing:.02em;cursor:pointer;box-shadow:0 4px 14px rgba(40,30,15,.14);backdrop-filter:blur(10px);-webkit-backdrop-filter:blur(10px);white-space:nowrap;corner-shape:squircle}
.stage .tool svg{width:15px;height:15px;flex:none;stroke:currentColor;fill:none;stroke-width:1.7;stroke-linecap:round;stroke-linejoin:round}
.stage .tool.on{background:#17695B;color:#fff;border-color:#17695B}
.stage .spot{position:absolute;left:0;top:0;width:27px;height:27px;margin:-13.5px 0 0 -13.5px;padding:0;border-radius:50%;border:1px solid rgba(255,255,255,.7);background:rgba(251,248,241,.93);color:#1d2e26;font:700 11.5px/1 "Segoe UI",system-ui,sans-serif;display:flex;align-items:center;justify-content:center;cursor:pointer;pointer-events:none;box-shadow:0 4px 13px rgba(25,20,10,.26),0 0 0 1px rgba(26,42,35,.10) inset;transition:background .18s,color .18s,transform .18s,opacity .18s;will-change:transform;opacity:0}
.stage #spots.on .spot{opacity:1;pointer-events:auto}
.stage .spot:hover{background:#1f9d68;color:#fff;transform:scale(1.14)}
.stage .spot.active{background:#1f9d68;color:#fff;box-shadow:0 4px 16px rgba(18,110,72,.4),0 0 0 4px rgba(31,157,104,.18)}
.stage .spot .lbl{position:absolute;left:50%;top:-34px;transform:translate(-50%,4px);padding:5px 10px;border-radius:9px;background:rgba(20,33,27,.88);color:#f5f4ee;font:500 11px/1.2 "Segoe UI",system-ui,sans-serif;letter-spacing:.04em;white-space:nowrap;opacity:0;pointer-events:none;transition:opacity .18s,transform .18s;box-shadow:0 6px 16px rgba(10,15,12,.25)}
.stage .spot:hover .lbl,.stage .spot.active .lbl{opacity:1;transform:translate(-50%,0)}
.stage .spot .lbl:after{content:"";position:absolute;left:50%;bottom:-4px;width:8px;height:8px;margin-left:-4px;background:rgba(20,33,27,.88);transform:rotate(45deg);border-radius:1px}
.stage .info{position:absolute;left:10px;bottom:10px;z-index:9;width:min(330px,calc(100% - 20px));padding:12px 14px 10px;border-radius:14px;background:rgba(250,247,240,.92);border:1px solid rgba(255,255,255,.7);box-shadow:0 10px 28px rgba(36,28,16,.18);backdrop-filter:blur(12px);-webkit-backdrop-filter:blur(12px);opacity:0;transform:translateY(8px);pointer-events:none;transition:opacity .22s,transform .22s;corner-shape:squircle}
.stage .info.show{opacity:1;transform:none;pointer-events:auto}
.stage .info-top{display:flex;align-items:center;justify-content:space-between;margin-bottom:4px}
.stage .info-idx{font:700 9.5px/1 "Segoe UI",sans-serif;letter-spacing:.16em;color:#2a8c62}
.stage .info-close{width:24px;height:24px;border-radius:50%;border:0;background:rgba(26,42,35,.06);color:#405046;font-size:15px;line-height:1;cursor:pointer}
.stage .info h3{margin:2px 0 5px;font-size:15px;font-weight:600;letter-spacing:.02em;color:#15261e}
.stage .info p{margin:0;font-size:11.5px;line-height:1.65;color:#4f5f56}
.stage .info-foot{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-top:8px;padding-top:8px;border-top:1px solid rgba(26,42,35,.12)}
.stage .info-foot span{font-size:10.5px;color:#6d7b72}
.stage .info-nav{display:flex;gap:5px;flex:none}
.stage .info-nav button{height:26px;padding:0 9px;border:1px solid rgba(26,42,35,.12);border-radius:13px;background:rgba(255,255,255,.55);color:#2c3d34;font-size:11px;font-weight:600;cursor:pointer}
.stage #loading{position:absolute;inset:0;z-index:30;display:flex;flex-direction:column;align-items:center;justify-content:center;background:radial-gradient(ellipse at 50% 42%,#e3d8c8 0%,#cfc2af 60%,#bfb19d 100%);transition:opacity .5s ease,visibility .5s}
.stage #loading.done{opacity:0;visibility:hidden;pointer-events:none}
.stage .load-mark{position:relative;width:46px;height:46px;border-radius:14px;background:linear-gradient(145deg,#2bb37b,#138458);box-shadow:0 12px 26px rgba(19,110,74,.3);display:flex;align-items:center;justify-content:center;margin-bottom:14px}
.stage .load-mark:before{content:"";width:22px;height:22px;border:3px solid rgba(255,255,255,.3);border-top-color:#fff;border-radius:50%;animation:sb-spin 1s linear infinite}
@keyframes sb-spin{to{transform:rotate(360deg)}}
.stage .load-sub{font-size:11.5px;letter-spacing:.08em;color:#5d6b62}
.stage .load-sub.err{color:#a2372c;text-align:center;line-height:1.6;padding:0 20px}
@media (max-width:720px){
  .stage .tool{width:34px;padding:0}
  .stage .tool span{display:none}
  .stage .spot{width:29px;height:29px;margin:-14.5px 0 0 -14.5px;font-size:12px}
  .stage .info p{font-size:11px;line-height:1.6}
}


/* V6.5 页面适配：覆盖页面全局 button 的最小高度 */
.stage button{min-height:0}


'''

SANDBOX_HTML = r'''<div class="stage" id="stage">
      <canvas id="scene" aria-label="停车场三维沙盘" title="拖拽旋转 · 滚轮/双指缩放"></canvas>
      <div class="vignette"></div>
      <div id="slotTags" aria-hidden="true"></div>
      <div id="vehicleTags" aria-hidden="true"></div>
      <div id="spots" aria-hidden="true"></div>
      <div class="tools">
        <button class="tool" id="btnTop" type="button" title="回到俯视角（放大 10%）" aria-label="回到俯视角"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="8.2"/><circle cx="12" cy="12" r="2.4"/><path d="M12 2.2v2.6M12 19.2v2.6M2.2 12h2.6M19.2 12h2.6"/></svg><span>俯视</span></button>
      </div>
      <div id="info" class="info" role="dialog" aria-live="polite">
        <div class="info-top"><span class="info-idx" id="infoIdx">01 / 09</span><button class="info-close" id="infoClose" type="button" aria-label="关闭">×</button></div>
        <h3 id="infoTitle"></h3><p id="infoDesc"></p>
        <div class="info-foot"><span id="infoTip">点击「细节标注」可切换显示</span><div class="info-nav"><button id="infoPrev" type="button">上一处</button><button id="infoNext" type="button">下一处</button></div></div>
      </div>
      <div id="loading"><div class="load-mark"></div><div class="load-sub" id="loadSub">正在加载 3D 沙盘…</div></div>
    </div>'''

SANDBOX_JS = r'''(function(){
'use strict';
if (!window.THREE) {
  const ls = document.getElementById('loadSub');
  if (ls) { ls.textContent = '3D 组件加载失败，请刷新重试'; ls.classList.add('err'); }
  return;
}
const FONT_SANS = '"Noto Sans CJK SC","Noto Sans SC","PingFang SC","Microsoft YaHei","Hiragino Sans GB",sans-serif';
const FONT_SERIF = '"Noto Serif CJK SC","Noto Serif SC","Songti SC","STSong",serif';

const canvasEl = document.getElementById('scene');
const stageEl = document.getElementById('stage');
let renderer;
try {
  renderer = new THREE.WebGLRenderer({ canvas: canvasEl, antialias: true, alpha: false, powerPreference: 'high-performance' });
} catch (err) {
  const ls = document.getElementById('loadSub');
  if (ls) { ls.textContent = '无法初始化 WebGL，请更换支持 WebGL 的浏览器后重试。'; ls.classList.add('err'); }
  const lm = document.querySelector('.load-mark');
  if (lm) lm.style.display = 'none';
  throw err;
}
renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
renderer.setSize(stageEl.clientWidth || 1, stageEl.clientHeight || 1, false);
renderer.outputColorSpace = THREE.SRGBColorSpace;
renderer.toneMapping = THREE.ACESFilmicToneMapping;
renderer.toneMappingExposure = 1.06;
renderer.shadowMap.enabled = true;
renderer.shadowMap.type = THREE.PCFSoftShadowMap;
const MAX_ANISO = Math.min(12, renderer.capabilities.getMaxAnisotropy());

const scene = new THREE.Scene();
scene.background = new THREE.Color(0xd4c7b5);
scene.fog = new THREE.Fog(0xd4c7b5, 30, 74);

const camera = new THREE.PerspectiveCamera(36, (stageEl.clientWidth || 1) / (stageEl.clientHeight || 1), 0.08, 160);

/* ---------- deterministic rng ---------- */
let _seed = 20250308;
function rnd() { _seed = (_seed * 1664525 + 1013904223) >>> 0; return _seed / 4294967296; }
function rr(a, b) { return a + (b - a) * rnd(); }

/* ---------- geometry constants (board = 10 x 10 units, y up) ---------- */
const B = {
  half: 5, baseH: 0.38,
  ringOX: 3.15, ringOZ: 3.08, ringOR: 1.36,
  ringIX: 2.20, ringIZ: 2.13, ringIR: 0.54,
  roadHalf: 0.52,
  wingX: 2.78, wingEdge: 4.952, wingIn: 3.08,
  parkX: 1.96, parkZ: 2.13,
  gateLeftX: -3.58, gateRightX: 4.86, gateHingeZ: 0.80, gateArmLen: 1.64,
  laneAX: 2.675, laneAZ: 2.605, laneR: 0.90
};
const GRID_X = [-1.96, -1.18, -0.39, 0.39, 1.18, 1.96];
const BAYS = [-1.57, -0.785, 0, 0.785, 1.57];
const PARK_TOP = -5;

/* ---------- canvas helpers ---------- */
function mkCanvas(w, h) { const c = document.createElement('canvas'); c.width = w; c.height = h; return c; }
function cnvTex(c, aniso) {
  const t = new THREE.CanvasTexture(c);
  t.colorSpace = THREE.SRGBColorSpace;
  t.anisotropy = aniso || MAX_ANISO;
  t.wrapS = t.wrapT = THREE.ClampToEdgeWrapping;
  return t;
}
function roundRectPath(g, x, y, w, h, r) {
  r = Math.min(r, Math.abs(w) / 2, Math.abs(h) / 2);
  g.beginPath();
  g.moveTo(x + r, y); g.lineTo(x + w - r, y); g.arcTo(x + w, y, x + w, y + r, r);
  g.lineTo(x + w, y + h - r); g.arcTo(x + w, y + h, x + w - r, y + h, r);
  g.lineTo(x + r, y + h); g.arcTo(x, y + h, x, y + h - r, r);
  g.lineTo(x, y + r); g.arcTo(x, y, x + r, y, r); g.closePath();
}

/* =====================================================================
   TOP SURFACE TEXTURE — green paper + navy ring road + markings
   ===================================================================== */
function buildBoardTexture() {
  const S = 2560;
  const c = mkCanvas(S, S);
  const g = c.getContext('2d');
  g.setTransform(S / 10, 0, 0, S / 10, S / 2, S / 2);     // draw in board units (-5..5)
  g.lineJoin = 'round';

  /* ---- green paper base ---- */
  g.fillStyle = '#17a166'; g.fillRect(-5, -5, 10, 10);
  let gr = g.createLinearGradient(-5, -5, 5, 5);
  gr.addColorStop(0, 'rgba(120,228,165,.13)');
  gr.addColorStop(0.42, 'rgba(30,160,105,.02)');
  gr.addColorStop(1, 'rgba(5,95,65,.16)');
  g.fillStyle = gr; g.fillRect(-5, -5, 10, 10);
  // large soft mottling / print clouds
  for (let i = 0; i < 34; i++) {
    const x = rr(-5, 5), y = rr(-5, 5), r = rr(0.9, 3.2);
    const rg = g.createRadialGradient(x, y, 0, x, y, r);
    const light = i % 3 !== 0;
    rg.addColorStop(0, light ? 'rgba(150,245,190,.09)' : 'rgba(4,88,58,.10)');
    rg.addColorStop(1, light ? 'rgba(150,245,190,0)' : 'rgba(4,88,58,0)');
    g.fillStyle = rg; g.fillRect(x - r, y - r, r * 2, r * 2);
  }
  // paper fibres / print streaks
  for (let i = 0; i < 1500; i++) {
    const x = rr(-5, 5), y = rr(-5, 5), len = rr(0.08, 0.9), a = rnd() < 0.8 ? 0 : Math.PI / 2;
    g.strokeStyle = rnd() < 0.5 ? 'rgba(225,255,235,.035)' : 'rgba(0,70,45,.04)';
    g.lineWidth = rr(0.003, 0.01);
    g.beginPath(); g.moveTo(x, y); g.lineTo(x + Math.cos(a) * len, y + Math.sin(a) * len); g.stroke();
  }
  // darker handling marks near edges
  for (const [x, y, r, al] of [[-4.6, 3.6, 1.6, .07], [4.5, -4.2, 1.9, .06], [4.2, 4.5, 1.2, .05], [-4.4, -4.5, 1.4, .05]]) {
    const rg = g.createRadialGradient(x, y, 0, x, y, r);
    rg.addColorStop(0, `rgba(6,80,55,${al})`); rg.addColorStop(1, 'rgba(6,80,55,0)');
    g.fillStyle = rg; g.fillRect(x - r, y - r, r * 2, r * 2);
  }

  /* ---- path helpers in board units ---- */
  function addRR(x0, z0, x1, z1, r) {
    g.moveTo(x0 + r, z0);
    g.lineTo(x1 - r, z0); g.arcTo(x1, z0, x1, z0 + r, r);
    g.lineTo(x1, z1 - r); g.arcTo(x1, z1, x1 - r, z1, r);
    g.lineTo(x0 + r, z1); g.arcTo(x0, z1, x0, z1 - r, r);
    g.lineTo(x0, z0 + r); g.arcTo(x0, z0, x0 + r, z0, r);
    g.closePath();
  }
  const buildRing = () => { addRR(-B.ringOX, -B.ringOZ, B.ringOX, B.ringOZ, B.ringOR); addRR(-B.ringIX, -B.ringIZ, B.ringIX, B.ringIZ, B.ringIR); };

  /* ---- paint navy surfaces with clipped gradient + subtle wear ---- */
  function paintNavy(buildPath, evenodd) {
    g.save();
    g.beginPath(); buildPath();
    g.clip(evenodd ? 'evenodd' : 'nonzero');
    const ng = g.createLinearGradient(-5, -5, 5, 5);
    ng.addColorStop(0, '#1d344c'); ng.addColorStop(0.45, '#182c43'); ng.addColorStop(1, '#13253a');
    g.fillStyle = ng; g.fillRect(-5, -5, 10, 10);
    // broad soft reflections / ink clouds on the navy print
    for (let i = 0; i < 16; i++) {
      const x = rr(-5, 5), y = rr(-5, 5), r = rr(0.6, 2.0);
      const rg = g.createRadialGradient(x, y, 0, x, y, r);
      const b = rnd() < 0.5 ? 'rgba(96,138,170,.07)' : 'rgba(4,14,26,.10)';
      rg.addColorStop(0, b); rg.addColorStop(1, b.replace(/[\d.]+\)$/, '0)'));
      g.fillStyle = rg; g.fillRect(x - r, y - r, r * 2, r * 2);
    }
    // tiny dust and fibre flecks
    for (let i = 0; i < 260; i++) {
      const x = rr(-5, 5), y = rr(-5, 5);
      g.fillStyle = rnd() < 0.6 ? `rgba(210,225,235,${rr(0.02, 0.06)})` : `rgba(0,0,0,${rr(0.04, 0.1)})`;
      g.beginPath(); g.arc(x, y, rr(0.004, 0.016), 0, 6.283); g.fill();
    }
    // faint horizontal print banding
    for (let y = -5; y < 5; y += 0.23) {
      g.fillStyle = `rgba(255,255,255,${rr(0.008, 0.018)})`;
      g.fillRect(-5, y, 10, 0.012);
    }
    g.restore();
  }

  paintNavy(buildRing, true);
  paintNavy(() => { g.rect(-B.wingX, -5, B.wingX * 2, 5 - B.wingIn); g.rect(-B.wingX, B.wingIn, B.wingX * 2, 5 - B.wingIn); }, false);
  paintNavy(() => { g.rect(-5, -B.roadHalf, 1.90, B.roadHalf * 2); g.rect(3.10, -B.roadHalf, 1.90, B.roadHalf * 2); }, false);
  // (left rect: x -5 .. -3.10 ; right rect: x 3.10 .. 5)
  paintNavy(() => { g.rect(-B.parkX, -B.parkZ, B.parkX * 2, B.parkZ * 2); }, false);

  /* ---- yellow parking markings ---- */
  const YELLOW = '#e8c94c';
  g.strokeStyle = YELLOW; g.lineCap = 'butt'; g.lineJoin = 'miter';
  // wing borders (three sides, open toward the ring)
  g.lineWidth = 0.064; g.lineCap = 'square';
  for (const s of [-1, 1]) {
    g.beginPath();
    g.moveTo(-B.wingX, s * B.wingEdge); g.lineTo(B.wingX, s * B.wingEdge);
    g.moveTo(-B.wingX, s * B.wingEdge); g.lineTo(-B.wingX, s * B.wingIn);
    g.moveTo(B.wingX, s * B.wingEdge); g.lineTo(B.wingX, s * B.wingIn);
    g.stroke();
  }
  g.lineCap = 'butt'; g.lineWidth = 0.062;
  // wing internal dividers, aligned with central parking grid
  for (const x of GRID_X) {
    g.beginPath();
    g.moveTo(x, -B.wingEdge); g.lineTo(x, -B.wingIn + 0.005);
    g.moveTo(x, B.wingIn - 0.005); g.lineTo(x, B.wingEdge);
    g.stroke();
  }
  // central parking: six dividers run through, plus one horizontal centre line
  for (const x of GRID_X) { g.beginPath(); g.moveTo(x, -B.parkZ + 0.015); g.lineTo(x, B.parkZ - 0.015); g.stroke(); }
  g.beginPath(); g.moveTo(GRID_X[0], 0); g.lineTo(GRID_X[GRID_X.length - 1], 0); g.stroke();

  /* ---- white markings ---- */
  const WHITE = '#f3f2e8';
  g.strokeStyle = WHITE;
  // ring outer outline
  g.lineWidth = 0.086; g.beginPath(); addRR(-B.ringOX, -B.ringOZ, B.ringOX, B.ringOZ, B.ringOR); g.stroke();
  // open the outer outline where the two access roads connect
  g.fillStyle = '#172b41';
  g.fillRect(-B.ringOX - 0.075, -B.roadHalf, 0.15, B.roadHalf * 2);
  g.fillRect(B.ringOX - 0.075, -B.roadHalf, 0.15, B.roadHalf * 2);
  // re-paint subtle gradient over the patches so they blend
  for (const sx of [-1, 1]) {
    const pg = g.createLinearGradient(0, -B.roadHalf, 0, B.roadHalf);
    pg.addColorStop(0, 'rgba(29,52,76,.9)'); pg.addColorStop(1, 'rgba(20,39,59,.9)');
    g.fillStyle = pg; g.fillRect(sx * B.ringOX - 0.072, -B.roadHalf + 0.002, 0.144, B.roadHalf * 2 - 0.004);
  }
  // access road edge lines (top / bottom of each road)
  g.lineWidth = 0.066; g.lineCap = 'butt';
  for (const s of [-1, 1]) {
    g.beginPath(); g.moveTo(s * B.wingEdge, -B.roadHalf); g.lineTo(s * B.ringOX, -B.roadHalf); g.stroke();
    g.beginPath(); g.moveTo(s * B.wingEdge, B.roadHalf); g.lineTo(s * B.ringOX, B.roadHalf); g.stroke();
  }
  // ring inner outline
  g.lineWidth = 0.062; g.beginPath(); addRR(-B.ringIX, -B.ringIZ, B.ringIX, B.ringIZ, B.ringIR); g.stroke();
  // ring dashed centre line
  g.lineWidth = 0.074; g.setLineDash([0.25, 0.215]); g.lineDashOffset = 0.02;
  g.beginPath(); addRR(-B.laneAX, -B.laneAZ, B.laneAX, B.laneAZ, B.laneR); g.stroke();
  g.setLineDash([]);
  // access road dashed centre lines
  g.lineWidth = 0.076; g.setLineDash([0.17, 0.13]); g.lineDashOffset = 0.0;
  for (const s of [-1, 1]) {
    g.beginPath(); g.moveTo(s * (B.wingEdge - 0.02), 0); g.lineTo(s * (B.ringOX + 0.10), 0); g.stroke();
  }
  g.setLineDash([]);

  /* ---- light wear, scuffs, tape remnants ---- */
  for (let i = 0; i < 44; i++) {
    const x = rr(-4.9, 4.9), y = rr(-4.9, 4.9), a = rr(0, Math.PI), l = rr(0.1, 0.7);
    g.strokeStyle = `rgba(245,246,238,${rr(0.025, 0.07)})`; g.lineWidth = rr(0.006, 0.02);
    g.beginPath(); g.moveTo(x, y); g.quadraticCurveTo(x + Math.cos(a) * l * 0.5 + rr(-0.08, 0.08), y + Math.sin(a) * l * 0.5 + rr(-0.08, 0.08), x + Math.cos(a) * l, y + Math.sin(a) * l); g.stroke();
  }
  for (let i = 0; i < 26; i++) {
    const x = rr(-4.8, 4.8), y = rr(-4.8, 4.8);
    g.fillStyle = `rgba(15,20,18,${rr(0.04, 0.10)})`; g.beginPath(); g.arc(x, y, rr(0.006, 0.02), 0, 6.283); g.fill();
  }
  // old clear-tape patch near left gate (as in the reference)
  g.save(); g.translate(-3.58, 1.76); g.rotate(0.16);
  g.fillStyle = 'rgba(226,231,219,.32)'; g.fillRect(-0.2, -0.12, 0.4, 0.24);
  g.strokeStyle = 'rgba(255,255,255,.25)'; g.lineWidth = 0.008; g.strokeRect(-0.2, -0.12, 0.4, 0.24);
  g.restore();
  g.save(); g.translate(4.72, -3.2); g.rotate(-0.1);
  g.fillStyle = 'rgba(226,231,219,.22)'; g.fillRect(-0.14, -0.22, 0.28, 0.44); g.restore();
  // pale scuffed corner at front-left
  g.save(); g.translate(-4.72, 4.55); g.rotate(0.5); g.fillStyle = 'rgba(240,235,220,.18)'; g.beginPath(); g.ellipse(0, 0, 0.36, 0.15, 0, 0, 6.283); g.fill(); g.restore();

  return cnvTex(c, MAX_ANISO);
}

/* =====================================================================
   FLOOR / CARDBOARD / ENVIRONMENT
   ===================================================================== */
function buildFloorTexture() {
  const S = 1024, c = mkCanvas(S, S), g = c.getContext('2d');
  const T = 512;
  for (let ty = 0; ty < 2; ty++) for (let tx = 0; tx < 2; tx++) {
    const ox = tx * T, oy = ty * T;
    g.save(); g.beginPath(); g.rect(ox, oy, T, T); g.clip();
    g.fillStyle = ['#cdbfab', '#c9bba6', '#cfc2af', '#c7b8a3'][ty * 2 + tx]; g.fillRect(ox, oy, T, T);
    // marble clouds
    for (let i = 0; i < 46; i++) {
      const x = ox + rr(0, T), y = oy + rr(0, T), r = rr(24, 130);
      const rg = g.createRadialGradient(x, y, 0, x, y, r);
      const light = rnd() < 0.55;
      rg.addColorStop(0, light ? `rgba(244,236,222,${rr(0.10, 0.24)})` : `rgba(140,120,96,${rr(0.05, 0.13)})`);
      rg.addColorStop(1, light ? 'rgba(244,236,222,0)' : 'rgba(140,120,96,0)');
      g.fillStyle = rg; g.fillRect(x - r, y - r, r * 2, r * 2);
    }
    // soft veins
    for (let i = 0; i < 26; i++) {
      let x = ox + rr(0, T), y = oy + rr(0, T);
      g.beginPath(); g.moveTo(x, y);
      for (let k = 0; k < 4; k++) { const nx = x + rr(-90, 90), ny = y + rr(-70, 70); g.quadraticCurveTo(x + rr(-50, 50), y + rr(-50, 50), nx, ny); x = nx; y = ny; }
      g.strokeStyle = rnd() < 0.5 ? `rgba(250,242,228,${rr(0.10, 0.24)})` : `rgba(128,110,88,${rr(0.06, 0.15)})`;
      g.lineWidth = rr(0.8, 2.4); g.stroke();
    }
    // tiny speckles
    for (let i = 0; i < 160; i++) { g.fillStyle = `rgba(100,84,64,${rr(0.03, 0.09)})`; g.beginPath(); g.arc(ox + rr(0, T), oy + rr(0, T), rr(0.5, 1.8), 0, 6.283); g.fill(); }
    g.restore();
  }
  // grout lines
  g.fillStyle = '#a5967f';
  g.fillRect(0, 0, S, 5); g.fillRect(0, 0, 5, S); g.fillRect(0, T - 3, S, 6); g.fillRect(T - 3, 0, 6, S);
  g.fillStyle = 'rgba(232,221,204,.35)'; g.fillRect(0, 5, S, 1.5); g.fillRect(5, 0, 1.5, S);
  g.fillRect(0, T + 3, S, 1.5); g.fillRect(T + 3, 0, 1.5, S);
  const t = cnvTex(c, MAX_ANISO); t.wrapS = t.wrapT = THREE.RepeatWrapping; t.repeat.set(7, 7); return t;
}

function buildCardboardTexture() {
  const c = mkCanvas(512, 128), g = c.getContext('2d');
  g.fillStyle = '#b3875b'; g.fillRect(0, 0, 512, 128);
  // corrugated layers across the cut edge
  for (let y = 0; y < 128; y += 13) {
    g.fillStyle = `rgba(88,60,36,${rr(0.28, 0.5)})`; g.fillRect(0, y, 512, rr(1.5, 3));
    g.fillStyle = `rgba(226,196,156,${rr(0.10, 0.24)})`; g.fillRect(0, y + 4, 512, rr(2, 4.5));
  }
  // wavy flute hints
  g.strokeStyle = 'rgba(80,55,32,.22)'; g.lineWidth = 1.2;
  for (let y = 6; y < 128; y += 13) { g.beginPath(); for (let x = 0; x <= 512; x += 8) { g.lineTo(x, y + Math.sin(x * 0.09 + y) * 1.8); } g.stroke(); }
  // dark blotches
  for (let i = 0; i < 70; i++) { g.fillStyle = `rgba(70,46,24,${rr(0.03, 0.12)})`; g.beginPath(); g.ellipse(rr(0, 512), rr(0, 128), rr(4, 26), rr(1, 5), rr(0, 3), 0, 6.283); g.fill(); }
  g.fillStyle = 'rgba(245,232,208,.10)'; g.fillRect(0, 0, 512, 3); g.fillRect(0, 124, 512, 4);
  const t = cnvTex(c, MAX_ANISO); t.wrapS = t.wrapT = THREE.RepeatWrapping; return t;
}

function buildEnvTexture() {
  const c = mkCanvas(1024, 512), g = c.getContext('2d');
  const gr = g.createLinearGradient(0, 0, 0, 512);
  gr.addColorStop(0, '#fffaf0'); gr.addColorStop(0.34, '#f3e8d6'); gr.addColorStop(0.5, '#d9c8b1');
  gr.addColorStop(0.62, '#b5a38c'); gr.addColorStop(1, '#4f463b');
  g.fillStyle = gr; g.fillRect(0, 0, 1024, 512);
  function softbox(x, y, rx, ry, col, a) {
    const rg = g.createRadialGradient(x, y, 0, x, y, 1);
    g.save(); g.translate(x, y); g.scale(rx, ry);
    const rg2 = g.createRadialGradient(0, 0, 0, 0, 0, 1);
    rg2.addColorStop(0, `rgba(${col},${a})`); rg2.addColorStop(0.55, `rgba(${col},${a * 0.7})`); rg2.addColorStop(1, `rgba(${col},0)`);
    g.fillStyle = rg2; g.beginPath(); g.arc(0, 0, 1, 0, 6.283); g.fill(); g.restore();
  }
  softbox(180, 95, 170, 70, '255,255,248', 0.98);
  softbox(690, 80, 150, 48, '255,241,216', 0.85);
  softbox(920, 170, 70, 110, '208,228,255', 0.42);
  softbox(480, 250, 420, 34, '255,255,250', 0.25);
  softbox(60, 300, 130, 90, '255,236,206', 0.22);
  const t = new THREE.CanvasTexture(c);
  t.mapping = THREE.EquirectangularReflectionMapping; t.colorSpace = THREE.SRGBColorSpace;
  return t;
}

/* =====================================================================
   SMALL PCB / LABEL / SCREEN TEXTURES
   ===================================================================== */
function texSensorPCB() {
  const c = mkCanvas(128, 512), g = c.getContext('2d');
  g.fillStyle = '#1a4a96'; g.fillRect(0, 0, 128, 512);
  let gr = g.createLinearGradient(0, 0, 128, 0); gr.addColorStop(0, 'rgba(80,140,220,.25)'); gr.addColorStop(0.5, 'rgba(0,20,60,.12)'); gr.addColorStop(1, 'rgba(80,140,220,.18)');
  g.fillStyle = gr; g.fillRect(0, 0, 128, 512);
  // traces
  g.strokeStyle = 'rgba(120,180,240,.5)'; g.lineWidth = 3;
  for (const x of [24, 40, 88, 104]) { g.beginPath(); g.moveTo(x, 30); g.lineTo(x, 470); g.stroke(); }
  g.strokeStyle = 'rgba(120,180,240,.42)'; g.lineWidth = 2.5;
  for (const y of [140, 200, 260, 320, 400]) { g.beginPath(); g.moveTo(20, y); g.lineTo(108, y); g.stroke(); }
  // gold pads at LED end (top)
  g.fillStyle = '#d8b55d';
  for (const [x, y] of [[36, 40], [64, 40], [92, 40], [36, 66], [92, 66], [64, 102], [64, 432], [64, 462]]) { g.beginPath(); g.arc(x, y, 8, 0, 6.283); g.fill(); g.fillStyle = '#1a3360'; g.beginPath(); g.arc(x, y, 3.3, 0, 6.283); g.fill(); g.fillStyle = '#d8b55d'; }
  // pot & IC outlines
  g.strokeStyle = 'rgba(240,246,255,.8)'; g.lineWidth = 3; g.strokeRect(38, 244, 52, 52);
  g.strokeRect(34, 158, 60, 66);
  // silkscreen
  g.save(); g.translate(64, 372); g.rotate(-Math.PI / 2); g.fillStyle = '#eef3fa'; g.font = '700 24px ' + FONT_SANS; g.textAlign = 'center'; g.fillText('FC-51  IR SENSOR', 0, 8); g.restore();
  g.fillStyle = 'rgba(238,243,250,.9)'; g.font = '700 15px ' + FONT_SANS; g.textAlign = 'center';
  g.fillText('VCC', 64, 502); g.fillText('GND', 34, 502); g.fillText('OUT', 96, 502);
  // edge darkening / dust
  for (let i = 0; i < 90; i++) { g.fillStyle = rnd() < 0.5 ? 'rgba(10,20,40,.10)' : 'rgba(210,225,245,.08)'; g.beginPath(); g.arc(rr(0, 128), rr(0, 512), rr(0.6, 2), 0, 6.283); g.fill(); }
  return cnvTex(c);
}

function texLCDPcb() {
  const c = mkCanvas(512, 384), g = c.getContext('2d');
  g.fillStyle = '#13171b'; g.fillRect(0, 0, 512, 384);
  g.strokeStyle = 'rgba(65,95,70,.55)'; g.lineWidth = 3;
  for (let x = 30; x < 512; x += 42) { g.beginPath(); g.moveTo(x, 20); g.lineTo(x, 364); g.stroke(); }
  g.strokeStyle = 'rgba(65,95,70,.3)'; g.lineWidth = 2;
  for (let y = 36; y < 384; y += 48) { g.beginPath(); g.moveTo(16, y); g.lineTo(496, y); g.stroke(); }
  // gold mounting holes
  for (const [x, y] of [[22, 22], [490, 22], [22, 362], [490, 362]]) { g.fillStyle = '#d8b55d'; g.beginPath(); g.arc(x, y, 10, 0, 6.283); g.fill(); g.fillStyle = '#0b0d0f'; g.beginPath(); g.arc(x, y, 5, 0, 6.283); g.fill(); }
  // header pads along bottom edge
  for (let i = 0; i < 14; i++) { const x = 58 + i * 30; g.fillStyle = '#d8b55d'; g.beginPath(); g.arc(x, 366, 6, 0, 6.283); g.fill(); }
  g.fillStyle = 'rgba(235,238,230,.82)'; g.font = '700 12px ' + FONT_SANS; g.textAlign = 'center';
  const lbs = ['VCC', 'GND', 'CS', 'RES', 'DC', 'SDI', 'SCK', 'LED', 'SDO', 'T_CLK', 'T_CS', 'T_DIN', 'T_DO', 'T_IRQ'];
  lbs.forEach((s, i) => g.fillText(s, 58 + i * 30, 350));
  g.fillStyle = 'rgba(235,238,230,.75)'; g.font = '700 13px ' + FONT_SANS; g.textAlign = 'left'; g.fillText('2.8" TFT  SPI  240x320', 44, 58);
  return cnvTex(c);
}

function texUltrasonicPCB() {
  const c = mkCanvas(512, 256), g = c.getContext('2d');
  g.fillStyle = '#111518'; g.fillRect(0, 0, 512, 256);
  let gr = g.createLinearGradient(0, 0, 0, 256); gr.addColorStop(0, 'rgba(150,180,200,.10)'); gr.addColorStop(1, 'rgba(0,10,18,.22)'); g.fillStyle = gr; g.fillRect(0, 0, 512, 256);
  g.strokeStyle = 'rgba(190,205,215,.28)'; g.lineWidth = 3;
  for (let y = 40; y < 256; y += 44) { g.beginPath(); g.moveTo(20, y); g.lineTo(492, y); g.stroke(); }
  // transducer footprint circles
  g.strokeStyle = 'rgba(240,246,255,.85)'; g.lineWidth = 4;
  for (const x of [128, 384]) { g.beginPath(); g.arc(x, 128, 100, 0, 6.283); g.stroke(); }
  g.fillStyle = '#d8b55d'; for (let i = 0; i < 4; i++) { g.beginPath(); g.arc(222 + i * 24, 232, 7, 0, 6.283); g.fill(); }
  g.fillStyle = 'rgba(242,246,252,.92)'; g.font = '700 26px ' + FONT_SANS; g.textAlign = 'center';
  g.fillText('HC-SR04', 256, 78); g.font = '700 17px ' + FONT_SANS; g.fillText('Trig  Echo  GND  VCC', 256, 224);
  g.strokeStyle = 'rgba(240,246,255,.75)'; g.lineWidth = 3; g.strokeRect(230, 104, 52, 48);
  return cnvTex(c);
}

function texRFIDLabel() {
  const c = mkCanvas(512, 384), g = c.getContext('2d');
  g.clearRect(0, 0, 512, 384);
  // paper border
  roundRectPath(g, 5, 5, 502, 374, 26); g.fillStyle = '#f2eee1'; g.fill();
  roundRectPath(g, 24, 22, 464, 340, 22); g.fillStyle = '#163f7b'; g.fill();
  let gr = g.createLinearGradient(0, 22, 0, 362); gr.addColorStop(0, 'rgba(70,130,200,.22)'); gr.addColorStop(1, 'rgba(0,10,40,.25)'); g.fillStyle = gr; g.fill();
  roundRectPath(g, 36, 34, 440, 316, 15); g.strokeStyle = 'rgba(244,242,230,.85)'; g.lineWidth = 3; g.stroke();
  // title
  g.fillStyle = '#f8f5ea'; g.textAlign = 'center'; g.textBaseline = 'alphabetic';
  g.font = '700 33px ' + FONT_SANS; g.fillText('RC522 RFID模块', 256, 90);
  g.fillStyle = 'rgba(240,236,220,.45)'; g.fillRect(70, 105, 372, 2);
  // card + antenna icon (left)
  g.strokeStyle = '#f8f5ea'; g.lineWidth = 6;
  roundRectPath(g, 78, 138, 118, 146, 14); g.stroke();
  g.fillStyle = '#f8f5ea'; roundRectPath(g, 104, 190, 34, 28, 5); g.fill();
  g.strokeStyle = 'rgba(248,245,234,.52)'; g.lineWidth = 3;
  for (let r = 24; r <= 48; r += 12) { g.beginPath(); g.moveTo(126, 204); g.arc(110, 204, r + 12, -0.62, 0.62); g.stroke(); }
  // text right
  g.fillStyle = '#f8f5ea'; g.font = '700 52px ' + FONT_SANS; g.textAlign = 'center'; g.fillText('刷卡区', 362, 206);
  g.font = '600 23px ' + FONT_SANS; g.fillStyle = 'rgba(248,245,234,.86)'; g.fillText('13.56 MHz', 362, 248);
  // bottom
  g.font = '600 23px ' + FONT_SANS; g.fillStyle = 'rgba(248,245,234,.92)'; g.fillText('型号：SZ1034 V1.0', 256, 326);
  // printed wear
  for (let i = 0; i < 60; i++) { g.fillStyle = rnd() < 0.5 ? `rgba(245,242,230,${rr(0.03, 0.10)})` : `rgba(10,20,40,${rr(0.03, 0.09)})`; g.beginPath(); g.arc(rr(20, 492), rr(20, 368), rr(0.6, 2.4), 0, 6.283); g.fill(); }
  return cnvTex(c);
}

function texScreen(mode) {           // 'off' | 'in' | 'out'
  const c = mkCanvas(512, 384), g = c.getContext('2d');
  if (mode === 'off') {
    let gr = g.createLinearGradient(0, 0, 512, 384); gr.addColorStop(0, '#080d10'); gr.addColorStop(0.45, '#030506'); gr.addColorStop(1, '#05090b');
    g.fillStyle = gr; g.fillRect(0, 0, 512, 384);
    g.save(); g.translate(256, 192); g.rotate(-0.5);
    for (const [x, w, a] of [[-220, 80, 0.028], [-95, 26, 0.018], [120, 140, 0.024]]) { g.fillStyle = `rgba(170,198,204,${a})`; g.fillRect(x, -320, w, 640); }
    g.restore();
    g.fillStyle = 'rgba(255,255,255,.035)'; g.fillRect(0, 0, 512, 2); g.fillRect(0, 0, 2, 384); g.fillRect(0, 382, 512, 2); g.fillRect(510, 0, 2, 384);
    const t = cnvTex(c); return t;
  }
  // ON state UI
  let gr = g.createLinearGradient(0, 0, 0, 384); gr.addColorStop(0, '#0c2230'); gr.addColorStop(1, '#07141d');
  g.fillStyle = gr; g.fillRect(0, 0, 512, 384);
  g.fillStyle = '#1fa76f'; g.fillRect(0, 0, 512, 62);
  g.fillStyle = '#f2f8f3'; g.textAlign = 'left'; g.font = '700 25px ' + FONT_SANS;
  g.fillText(mode === 'in' ? '智慧停车场 · 入口终端' : '智慧停车场 · 出口终端', 24, 40);
  g.fillStyle = 'rgba(255,255,255,.85)'; g.beginPath(); g.arc(482, 31, 7, 0, 6.283); g.fill();
  g.fillStyle = 'rgba(160,210,200,.72)'; g.font = '600 17px ' + FONT_SANS; g.fillText(mode === 'in' ? 'ENTRY  /  LPR' : 'EXIT  /  LPR', 28, 96);
  g.fillStyle = '#f6f5ef'; g.font = '700 30px ' + FONT_SANS; g.fillText('京A·8K520', 28, 148);
  g.fillStyle = 'rgba(240,245,240,.45)'; g.fillRect(28, 166, 456, 2);
  g.fillStyle = '#16242c'; roundRectPath(g, 28, 190, 456, 66, 16); g.fill();
  g.fillStyle = mode === 'in' ? '#5be3aa' : '#ffd36b'; g.font = '700 25px ' + FONT_SANS;
  g.fillText(mode === 'in' ? '✓ 识别成功 · 道闸已开启' : '✓ 缴费完成 · 一路顺风', 48, 232);
  g.fillStyle = 'rgba(170,214,204,.85)'; g.font = '600 19px ' + FONT_SANS;
  g.fillText(mode === 'in' ? '空余车位' : '停车时长', 28, 306);
  g.fillStyle = '#f4f4ea'; g.font = '700 34px ' + FONT_SANS;
  g.fillText(mode === 'in' ? '12 / 14' : '00:12:36', 130, 310);
  g.fillStyle = 'rgba(120,180,165,.55)'; g.font = '500 16px ' + FONT_SANS;
  g.fillText(mode === 'in' ? '入场时间 14:20:08   ·   通道 A' : '出场时间 14:32:44   ·   通道 B', 28, 354);
  // pixel grid hint
  g.fillStyle = 'rgba(0,0,0,.08)'; for (let y = 0; y < 384; y += 3) g.fillRect(0, y, 512, 1);
  return cnvTex(c);
}

function texTransducerMesh() {
  const c = mkCanvas(128, 128), g = c.getContext('2d');
  g.clearRect(0, 0, 128, 128);
  roundRectPath(g, 0, 0, 128, 128, 64); g.fillStyle = '#3a4046'; g.fill();
  g.save(); roundRectPath(g, 0, 0, 128, 128, 64); g.clip();
  g.strokeStyle = 'rgba(200,208,214,.55)'; g.lineWidth = 1.4;
  for (let i = -128; i < 256; i += 7) { g.beginPath(); g.moveTo(i, 0); g.lineTo(i + 128, 128); g.stroke(); g.beginPath(); g.moveTo(i, 128); g.lineTo(i + 128, 0); g.stroke(); }
  g.restore();
  g.strokeStyle = '#c8ced4'; g.lineWidth = 6; g.beginPath(); g.arc(64, 64, 60, 0, 6.283); g.stroke();
  return cnvTex(c);
}

/* =====================================================================
   WORLD — lighting, environment, floor, cardboard base, printed top
   ===================================================================== */
scene.environment = buildEnvTexture();

const hemi = new THREE.HemisphereLight(0xfff8ec, 0x7f6e5a, 0.42);
scene.add(hemi);

const keyLight = new THREE.DirectionalLight(0xfff1dc, 2.55);
keyLight.position.set(-8.5, 14.5, 8.0);
keyLight.target.position.set(0, 0, 0);
keyLight.castShadow = true;
keyLight.shadow.mapSize.set(2048, 2048);
keyLight.shadow.camera.left = -9.5; keyLight.shadow.camera.right = 9.5;
keyLight.shadow.camera.top = 9.5; keyLight.shadow.camera.bottom = -9.5;
keyLight.shadow.camera.near = 2; keyLight.shadow.camera.far = 40;
keyLight.shadow.bias = -0.00035;
keyLight.shadow.normalBias = 0.026;
keyLight.shadow.radius = 2.6;
scene.add(keyLight, keyLight.target);

const fillLight = new THREE.DirectionalLight(0xcfe2ff, 0.72);
fillLight.position.set(10, 7.5, -7.5);
scene.add(fillLight);

const warmRim = new THREE.DirectionalLight(0xffe4c2, 0.34);
warmRim.position.set(-4, 4.5, -10);
scene.add(warmRim);

/* ---------- floor ---------- */
const floorTex = buildFloorTexture();
const floorMat = new THREE.MeshStandardMaterial({ map: floorTex, color: 0xd6c8b6, roughness: 0.80, metalness: 0.0, envMapIntensity: 0.22 });
const floor = new THREE.Mesh(new THREE.PlaneGeometry(70, 70), floorMat);
floor.rotation.x = -Math.PI / 2;
floor.position.y = -B.baseH;
floor.receiveShadow = true;
scene.add(floor);

/* soft contact occlusion hugging the base */
(function addContactShadow() {
  const c = mkCanvas(512, 512), g = c.getContext('2d');
  const rg = g.createRadialGradient(256, 256, 40, 256, 256, 256);
  rg.addColorStop(0, 'rgba(26,17,8,0.62)'); rg.addColorStop(0.72, 'rgba(26,17,8,0.52)');
  rg.addColorStop(0.86, 'rgba(26,17,8,0.26)'); rg.addColorStop(0.95, 'rgba(26,17,8,0.08)'); rg.addColorStop(1, 'rgba(26,17,8,0)');
  g.fillStyle = rg; g.fillRect(0, 0, 512, 512);
  const t = new THREE.CanvasTexture(c); t.colorSpace = THREE.SRGBColorSpace;
  const m = new THREE.MeshBasicMaterial({ map: t, transparent: true, depthWrite: false, opacity: 0.9 });
  const p = new THREE.Mesh(new THREE.PlaneGeometry(11.8, 11.8), m);
  p.rotation.x = -Math.PI / 2; p.position.y = -B.baseH + 0.004; p.renderOrder = 1;
  scene.add(p);
})();

/* ---------- board base (corrugated cardboard) ---------- */
const cardboardTex = buildCardboardTexture();
const cardboardMat = new THREE.MeshStandardMaterial({ map: cardboardTex, color: 0xffffff, roughness: 0.94, metalness: 0.0, envMapIntensity: 0.18 });
const greenEdgeMat = new THREE.MeshStandardMaterial({ color: 0x1f9d68, roughness: 0.86 });
const darkBottomMat = new THREE.MeshStandardMaterial({ color: 0x6e573e, roughness: 0.95 });
const baseGeo = new THREE.BoxGeometry(B.half * 2, B.baseH, B.half * 2);
const baseMesh = new THREE.Mesh(baseGeo, [cardboardMat, cardboardMat, greenEdgeMat, darkBottomMat, cardboardMat, cardboardMat]);
baseMesh.position.y = -B.baseH / 2;
baseMesh.castShadow = true; baseMesh.receiveShadow = true;
scene.add(baseMesh);

/* printed green top */
const boardTex = buildBoardTexture();
const boardTopMat = new THREE.MeshStandardMaterial({ map: boardTex, color: 0xffffff, roughness: 0.80, metalness: 0.0, envMapIntensity: 0.30 });
const boardTop = new THREE.Mesh(new THREE.PlaneGeometry(B.half * 2, B.half * 2), boardTopMat);
boardTop.rotation.x = -Math.PI / 2;
boardTop.position.y = 0.001;
boardTop.receiveShadow = true;
scene.add(boardTop);
const TOP_Y = 0.001;

/* =====================================================================
   MATERIALS + PROCEDURAL ELECTRONICS
   ===================================================================== */
const TEX = {
  sensor: texSensorPCB(),
  lcdPcb: texLCDPcb(),
  ultra: texUltrasonicPCB(),
  rfid: texRFIDLabel(),
  screenOff: texScreen('off'),
  screenIn: texScreen('in'),
  screenOut: texScreen('out'),
  mesh: texTransducerMesh()
};

function stdMat(o) { return new THREE.MeshStandardMaterial(Object.assign({ roughness: 0.55, metalness: 0.0, envMapIntensity: 0.75 }, o)); }
const M = {
  pcbBlue: stdMat({ color: 0x1b4e9d, roughness: 0.46, metalness: 0.16 }),
  pcbDark: stdMat({ color: 0x14181c, roughness: 0.55, metalness: 0.14 }),
  black: stdMat({ color: 0x0e1012, roughness: 0.62, metalness: 0.05 }),
  blackGloss: stdMat({ color: 0x060809, roughness: 0.28, metalness: 0.2, envMapIntensity: 1.1 }),
  gold: stdMat({ color: 0xd4ac54, roughness: 0.28, metalness: 1.0, envMapIntensity: 1.35 }),
  brass: stdMat({ color: 0xc79d45, roughness: 0.3, metalness: 1.0, envMapIntensity: 1.3 }),
  tin: stdMat({ color: 0xcbd0d4, roughness: 0.24, metalness: 0.96, envMapIntensity: 1.35 }),
  tinDark: stdMat({ color: 0x7e858b, roughness: 0.34, metalness: 0.92, envMapIntensity: 1.1 }),
  white: stdMat({ color: 0xe9e7df, roughness: 0.5 }),
  headerBase: stdMat({ color: 0xc9cc8c, roughness: 0.62 }),
  wood: stdMat({ color: 0xead8b2, roughness: 0.74, metalness: 0.0, envMapIntensity: 0.4 }),
  woodDark: stdMat({ color: 0xbfa97f, roughness: 0.78, envMapIntensity: 0.35 }),
  orange: stdMat({ color: 0xdd5a45, roughness: 0.44, metalness: 0.02, envMapIntensity: 0.8 }),
  putty: stdMat({ color: 0xe7e3d8, roughness: 0.86, metalness: 0.0, envMapIntensity: 0.35 }),
  petgBlue: stdMat({ color: 0x1b7f9f, roughness: 0.48, metalness: 0.02, envMapIntensity: 0.6 }),
  mint: stdMat({ color: 0x9edfbc, roughness: 0.62, metalness: 0.0, envMapIntensity: 0.45 }),
  glue: new THREE.MeshPhysicalMaterial({ color: 0xf2f6f4, roughness: 0.08, metalness: 0.0, transparent: true, opacity: 0.38, clearcoat: 1, clearcoatRoughness: 0.04, envMapIntensity: 1.2, depthWrite: false }),
  servoBlue: new THREE.MeshPhysicalMaterial({ color: 0x0a2659, roughness: 0.40, metalness: 0.04, clearcoat: 0.10, clearcoatRoughness: 0.40, transparent: true, opacity: 0.90, envMapIntensity: 0.45, depthWrite: true }),
  servoBlueD: new THREE.MeshPhysicalMaterial({ color: 0x061d46, roughness: 0.50, metalness: 0.04, clearcoat: 0.05, clearcoatRoughness: 0.45, envMapIntensity: 0.25 }),
  lensBarrel: stdMat({ color: 0x1a1c20, roughness: 0.32, metalness: 0.7, envMapIntensity: 1.1 }),
  lensGlass: new THREE.MeshPhysicalMaterial({ color: 0x0b1730, roughness: 0.04, metalness: 0.55, clearcoat: 1, clearcoatRoughness: 0.02, envMapIntensity: 2.0 }),
  crystal: stdMat({ color: 0xbfc4c8, roughness: 0.2, metalness: 0.95, envMapIntensity: 1.3 })
};

/* ---------- low level helpers ---------- */
function mk(geo, mat, cast, recv) {
  const m = new THREE.Mesh(geo, mat || M.black);
  m.castShadow = cast !== false; m.receiveShadow = recv !== false;
  return m;
}
function addBox(parent, w, h, d, mat, x, y, z, cast) {
  const m = mk(new THREE.BoxGeometry(w, h, d), mat, cast);
  m.position.set(x || 0, y || 0, z || 0); parent.add(m); return m;
}
function addCyl(parent, rt, rb, h, seg, mat, x, y, z, cast) {
  const m = mk(new THREE.CylinderGeometry(rt, rb, h, seg || 16), mat, cast);
  m.position.set(x || 0, y || 0, z || 0); parent.add(m); return m;
}
function addSphere(parent, r, mat, x, y, z, seg) {
  const m = mk(new THREE.SphereGeometry(r, seg || 14, Math.max(8, (seg || 14) - 4)), mat);
  m.position.set(x || 0, y || 0, z || 0); parent.add(m); return m;
}
function puttyBlob(parent, x, y, z, sx, sy, sz) {
  const m = addSphere(parent, 1, M.putty, x, y, z, 14);
  m.scale.set(sx, sy, sz);
  return m;
}
function addGlueStrand(parent, pts, radius) {
  const curve = new THREE.CatmullRomCurve3(pts.map(p => new THREE.Vector3(p[0], p[1], p[2])), false, 'catmullrom', 0.4);
  const geo = new THREE.TubeGeometry(curve, 20, radius || 0.004, 4, false);
  const m = mk(geo, M.glue, false, false);
  parent.add(m); return m;
}
function addBoardHole(parent, x, z, r) {
  const m = mk(new THREE.CircleGeometry(r || 0.04, 24), M.black, false, false);
  m.rotation.x = -Math.PI / 2; m.position.set(x, 0.003, z);
  parent.add(m);
  const rim = mk(new THREE.RingGeometry((r || 0.04) * 0.92, (r || 0.04) * 1.32, 24),
    stdMat({ color: 0xd8d5c7, roughness: 0.85, metalness: 0.0, transparent: true, opacity: 0.55 }), false, false);
  rim.rotation.x = -Math.PI / 2; rim.position.set(x, 0.0025, z);
  parent.add(rim); return m;
}
function pcbTopPlane(parent, w, d, tex, y, rough) {
  const mat = stdMat({ map: tex, color: 0xffffff, roughness: rough || 0.5, metalness: 0.12, envMapIntensity: 0.55 });
  const p = mk(new THREE.PlaneGeometry(w, d), mat, false, true);
  p.rotation.x = -Math.PI / 2; p.position.y = y; parent.add(p); return p;
}

/* ---------- flexible wires / flat FPC ribbons ---------- */
const wireMats = {};
function wireMat(color) {
  if (!wireMats[color]) wireMats[color] = stdMat({ color, roughness: 0.52, metalness: 0.03, envMapIntensity: 0.55 });
  return wireMats[color];
}
function addWire(parent, pts, color, radius) {
  const curve = new THREE.CatmullRomCurve3(pts.map(p => new THREE.Vector3(p[0], p[1], p[2])), false, 'catmullrom', 0.45);
  const geo = new THREE.TubeGeometry(curve, 40, radius || 0.0125, 5, false);
  const m = mk(geo, wireMat(color), true, false); parent.add(m); return m;
}
function addWireBundle(parent, makers, colArr, radius) {
  colArr.forEach((col, i) => makers[i](col));
}
/* =====================================================================
   LCD MODULE  (2.8" SPI TFT + carrier board)
   ===================================================================== */
function makeLCD(screenOnTex) {
  const g = new THREE.Group();
  // carrier PCB
  const pcb = addBox(g, 0.92, 0.024, 0.68, M.pcbDark, 0, 0.012, 0);
  pcbTopPlane(g, 0.92, 0.68, TEX.lcdPcb, 0.0248, 0.52);

  // LCD glass stack (gold rim -> black bezel -> glossy panel)
  const rim = mk(new THREE.PlaneGeometry(0.818, 0.586), stdMat({ color: 0xac8f55, roughness: 0.36, metalness: 0.85, envMapIntensity: 1.1 }), false, false);
  rim.rotation.x = -Math.PI / 2; rim.position.set(0.015, 0.036, -0.005); g.add(rim);
  addBox(g, 0.808, 0.013, 0.576, M.blackGloss, 0.015, 0.032, -0.005);

  const screenMat = new THREE.MeshStandardMaterial({
    map: TEX.screenOff, color: 0xffffff, roughness: 0.44, metalness: 0.10, envMapIntensity: 0.26,
    emissive: 0xffffff, emissiveMap: screenOnTex, emissiveIntensity: 0
  });
  const screen = mk(new THREE.PlaneGeometry(0.786, 0.552), screenMat, false, false);
  screen.rotation.x = -Math.PI / 2; screen.position.set(0.015, 0.0395, -0.005); g.add(screen);

  // pale pin header on the left edge
  addBox(g, 0.038, 0.036, 0.50, M.headerBase, -0.445, 0.042, 0.0);
  for (let i = 0; i < 14; i++) {
    addBox(g, 0.055, 0.011, 0.016, M.gold, -0.474, 0.056, -0.221 + i * 0.034, false);
  }
  // 4-pin control header on near edge
  addBox(g, 0.13, 0.032, 0.034, M.white, 0.30, 0.04, 0.327);
  for (let i = 0; i < 4; i++) addBox(g, 0.016, 0.05, 0.012, M.gold, 0.264 + i * 0.024, 0.062, 0.338, false);

  // mint-green 3D-printed end clamp seen in the reference photos
  const clampShape = roundedRectShape(0.60, 0.09, 0.028);
  const clampGeo = new THREE.ExtrudeGeometry(clampShape, { depth: 0.11, bevelEnabled: true, bevelThickness: 0.008, bevelSize: 0.008, bevelSegments: 2, curveSegments: 8 });
  clampGeo.translate(0, 0, -0.055); clampGeo.rotateY(Math.PI / 2);
  const clamp = mk(clampGeo, M.mint); clamp.position.set(-0.567, 0.055, 0); g.add(clamp);
  addBox(g, 0.012, 0.006, 0.56, M.blackGloss, -0.567, 0.100, 0, false);

  // corner fixing pads
  for (const [x, z] of [[-0.435, -0.318], [0.445, -0.318], [-0.435, 0.318], [0.445, 0.318]]) {
    const ring = mk(new THREE.RingGeometry(0.011, 0.022, 18), M.gold, false, false);
    ring.rotation.x = -Math.PI / 2; ring.position.set(x, 0.0258, z); g.add(ring);
    const hole = mk(new THREE.CircleGeometry(0.011, 14), M.blackGloss, false, false);
    hole.rotation.x = -Math.PI / 2; hole.position.set(x, 0.0256, z); g.add(hole);
  }
  // ribbon connector on the far (north) edge
  addBox(g, 0.21, 0.03, 0.05, M.black, 0.02, 0.035, -0.345);
  return { group: g, screenMat, screen };
}

/* =====================================================================
   CAMERA MODULE (OV-style board camera, lens along local +Z)
   ===================================================================== */
function makeCameraModule() {
  const g = new THREE.Group();
  addBox(g, 0.30, 0.32, 0.016, M.pcbDark, 0, 0, 0);
  // small silkscreen sticker on PCB
  const back = mk(new THREE.PlaneGeometry(0.27, 0.29), stdMat({ color: 0x101418, roughness: 0.55 }), false, false);
  back.position.z = 0.0088; g.add(back);
  // lens mount
  addBox(g, 0.14, 0.14, 0.05, M.black, 0, 0, 0.032);
  const barrel = addCyl(g, 0.060, 0.064, 0.052, 28, M.lensBarrel, 0, 0, 0.08);
  barrel.rotation.x = Math.PI / 2;
  const ring = mk(new THREE.TorusGeometry(0.054, 0.007, 10, 28), M.lensBarrel, true, false);
  ring.position.z = 0.106; g.add(ring);
  const innerRing = mk(new THREE.TorusGeometry(0.038, 0.003, 8, 24), M.tinDark, false, false);
  innerRing.position.z = 0.108; g.add(innerRing);
  const glass = mk(new THREE.CircleGeometry(0.045, 28), M.lensGlass, false, false);
  glass.position.z = 0.1075; g.add(glass);
  // inner dark element
  const pupil = mk(new THREE.CircleGeometry(0.021, 20), stdMat({ color: 0x02040a, roughness: 0.05, metalness: 0.4 }), false, false);
  pupil.position.z = 0.108; g.add(pupil);
  // corner holes + tiny gold test points
  for (const [x, y] of [[-0.125, -0.135], [0.125, -0.135], [-0.125, 0.135], [0.125, 0.135]]) addCyl(g, 0.012, 0.012, 0.006, 12, M.gold, x, y, 0.01, false);
  for (const x of [-0.018, 0.018]) for (const y of [0.128, 0.146]) addBox(g, 0.016, 0.012, 0.008, M.gold, x, y, 0.012, false);
  return g;
}

/* =====================================================================
   RFID-RC522 READER (orange case + printed blue label + pin header)
   ===================================================================== */
function roundedRectShape(w, h, r) {
  const s = new THREE.Shape(); const x = -w / 2, y = -h / 2;
  s.moveTo(x + r, y); s.lineTo(x + w - r, y); s.quadraticCurveTo(x + w, y, x + w, y + r);
  s.lineTo(x + w, y + h - r); s.quadraticCurveTo(x + w, y + h, x + w - r, y + h);
  s.lineTo(x + r, y + h); s.quadraticCurveTo(x, y + h, x, y + h - r);
  s.lineTo(x, y + r); s.quadraticCurveTo(x, y, x + r, y); return s;
}
function makeRFID() {
  const g = new THREE.Group();
  const shape = roundedRectShape(0.56, 0.42, 0.055);
  const geo = new THREE.ExtrudeGeometry(shape, { depth: 0.070, bevelEnabled: true, bevelThickness: 0.013, bevelSize: 0.013, bevelSegments: 3, curveSegments: 10 });
  geo.rotateX(-Math.PI / 2); geo.translate(0, 0.013, 0);
  const body = mk(geo, M.orange); g.add(body);
  // label
  const lm = stdMat({ map: TEX.rfid, transparent: true, roughness: 0.5, metalness: 0.02, envMapIntensity: 0.5 });
  const label = mk(new THREE.PlaneGeometry(0.50, 0.375), lm, false, true);
  label.rotation.x = -Math.PI / 2; label.position.set(0, 0.0975, 0.002); g.add(label);
  // 8-pin header on the far edge
  addBox(g, 0.40, 0.032, 0.034, M.white, 0, 0.058, -0.238);
  for (let i = 0; i < 8; i++) addBox(g, 0.016, 0.011, 0.068, M.gold, -0.154 + i * 0.044, 0.06, -0.278, false);
  // a couple of tiny locking tabs / screws under the case edge
  addBox(g, 0.24, 0.012, 0.03, M.orange, 0, 0.004, 0.216);
  return g;
}

/* =====================================================================
   HC-SR04 ULTRASONIC DISTANCE SENSOR
   ===================================================================== */
function makeUltrasonic() {
  const g = new THREE.Group();
  const Y = 0.22;                    // PCB and transducer centre height
  // vertical black HC-SR04 board, face toward local +Z
  addBox(g, 0.475, 0.225, 0.018, M.pcbDark, 0, Y, 0);
  const faceMat = stdMat({ map: TEX.ultra, color: 0xffffff, roughness: 0.52, metalness: 0.10, envMapIntensity: 0.5 });
  const face = mk(new THREE.PlaneGeometry(0.475, 0.225), faceMat, false, true);
  face.position.set(0, Y, 0.0095); g.add(face);

  // blue PETG mount with two round through-holes
  addBox(g, 0.50, 0.12, 0.13, M.petgBlue, 0, 0.06, -0.09);
  addBox(g, 0.50, 0.034, 0.035, M.petgBlue, 0, 0.106, -0.004);
  for (const sx of [-1, 1]) addBox(g, 0.026, 0.155, 0.060, M.petgBlue, sx * 0.248, 0.155, -0.006);
  for (const sx of [-1, 1]) {
    const hole = mk(new THREE.CircleGeometry(0.033, 24), M.black, false, false);
    hole.position.set(sx * 0.108, 0.056, -0.024); g.add(hole);
  }

  const capMat = stdMat({ map: TEX.mesh, roughness: 0.5, metalness: 0.55, envMapIntensity: 0.9 });
  for (const x of [-0.118, 0.118]) {
    const t = addCyl(g, 0.084, 0.086, 0.15, 30, M.tin, x, Y, 0.086);
    t.rotation.x = Math.PI / 2;
    // shoulder ring and front grille, both facing local +Z
    const shoulder = mk(new THREE.TorusGeometry(0.086, 0.008, 8, 30), M.tin, true, false);
    shoulder.position.set(x, Y, 0.163); g.add(shoulder);
    const cap = mk(new THREE.CircleGeometry(0.075, 30), capMat, false, false);
    cap.position.set(x, Y, 0.165); g.add(cap);
  }

  // 4-pin header and black DuPont plug on the left side, as in the photos
  addBox(g, 0.034, 0.165, 0.05, M.headerBase, -0.243, 0.16, 0.040);
  for (let i = 0; i < 4; i++) addBox(g, 0.072, 0.012, 0.012, M.gold, -0.278, 0.102 + i * 0.038, 0.040, false);
  addBox(g, 0.105, 0.175, 0.062, M.black, -0.352, 0.16, 0.040);
  return g;
}

/* =====================================================================
   FC-51 IR OBSTACLE SENSOR (local: LED end at -Z, header at +Z)
   ===================================================================== */
function makeIRSensor() {
  const g = new THREE.Group();
  const W = 0.105, L = 0.44, H = 0.016;
  addBox(g, W, H, L, M.pcbBlue, 0, H / 2, 0);
  pcbTopPlane(g, W, L, TEX.sensor, H + 0.0008, 0.48);
  // blue potentiometer with brass screw
  addBox(g, 0.074, 0.052, 0.074, stdMat({ color: 0x2357b6, roughness: 0.42, metalness: 0.08 }), -0.006, H + 0.026, 0.062);
  addCyl(g, 0.022, 0.022, 0.012, 16, M.brass, -0.006, H + 0.058, 0.062, false);
  addBox(g, 0.03, 0.004, 0.004, M.blackGloss, -0.006, H + 0.065, 0.062, false);
  // LM393 comparator
  addBox(g, 0.058, 0.024, 0.084, M.black, 0, H + 0.012, 0.004);
  for (const sx of [-1, 1]) for (let i = 0; i < 4; i++) addBox(g, 0.01, 0.014, 0.01, M.tin, sx * 0.034, H + 0.008, -0.026 + i * 0.021, false);
  // passives
  addBox(g, 0.03, 0.018, 0.024, stdMat({ color: 0x2a2c2e, roughness: 0.5 }), -0.03, H + 0.009, -0.07, false);
  addBox(g, 0.022, 0.014, 0.03, stdMat({ color: 0xb6a36a, roughness: 0.5 }), 0.03, H + 0.007, -0.072, false);

  // LEDs: clear indicator + dark IR emitter at the far end
  const clearMat = new THREE.MeshPhysicalMaterial({ color: 0xe9f3f8, roughness: 0.08, metalness: 0.0, transparent: true, opacity: 0.86, clearcoat: 1, clearcoatRoughness: 0.05, emissive: 0xffb066, emissiveIntensity: 0.12, envMapIntensity: 1.7 });
  const irMat = new THREE.MeshPhysicalMaterial({ color: 0x111318, roughness: 0.16, metalness: 0.25, clearcoat: 0.9, clearcoatRoughness: 0.1, emissive: 0x551100, emissiveIntensity: 0.0, envMapIntensity: 1.3 });
  // clear LED
  addCyl(g, 0.023, 0.023, 0.026, 12, clearMat, -0.026, H + 0.028, -0.184);
  const domeC = addSphere(g, 0.025, clearMat, -0.026, H + 0.046, -0.184, 12); domeC.scale.y = 1.08;
  addBox(g, 0.034, 0.012, 0.034, M.black, -0.026, H + 0.006, -0.184, false);
  // IR LED
  addCyl(g, 0.023, 0.023, 0.026, 12, irMat, 0.026, H + 0.028, -0.184);
  const domeI = addSphere(g, 0.025, irMat, 0.026, H + 0.046, -0.184, 12); domeI.scale.y = 1.08;
  addBox(g, 0.034, 0.012, 0.034, M.black, 0.026, H + 0.006, -0.184, false);

  // 3-pin header on the near end
  addBox(g, 0.088, 0.034, 0.03, M.black, 0, H + 0.03, 0.182);
  for (const x of [-0.028, 0, 0.028]) addBox(g, 0.008, 0.052, 0.008, M.gold, x, H + 0.05, 0.174, false);

  // tiny SMD status LED near the comparator
  const smdMat = stdMat({ color: 0x3a0808, roughness: 0.35, emissive: 0xff2a12, emissiveIntensity: 0.0 });
  addBox(g, 0.016, 0.008, 0.016, smdMat, 0.03, H + 0.006, 0.102, false);
  return { group: g, clearMat, irMat, smdMat };
}

function makeSensorPair(cx, index) {
  const grp = new THREE.Group(); grp.position.set(cx, 0, 0);
  const n = makeIRSensor(); n.group.position.set(0, 0, -0.345); grp.add(n.group);
  const s = makeIRSensor(); s.group.position.set(0, 0, 0.345); s.group.rotation.y = Math.PI; grp.add(s.group);

  // black dupont connector housings bridging the centre line
  addBox(grp, 0.108, 0.058, 0.074, M.black, 0, 0.056, -0.094);
  addBox(grp, 0.108, 0.058, 0.074, M.black, 0, 0.056, 0.094);
  // little latches
  addBox(grp, 0.078, 0.018, 0.02, M.blackGloss, 0, 0.078, -0.062, false);
  addBox(grp, 0.078, 0.018, 0.02, M.blackGloss, 0, 0.078, 0.062, false);

  // three bent jumper wires across the centre
  const cols = ['#efede4', '#6b64b4', '#17181a'];
  for (let i = 0; i < 3; i++) {
    const x = -0.026 + i * 0.026;
    addWire(grp, [[x, 0.086, -0.062], [x + (i - 1) * 0.012, 0.118 + i * 0.008, -0.028], [x + (1 - i) * 0.01, 0.12 + i * 0.006, 0.028], [x, 0.086, 0.062]], cols[i], 0.0085);
  }
  // short stubs from modules to connectors (as if the headers are plugged in)
  for (const z of [-0.135, 0.135]) addBox(grp, 0.09, 0.018, 0.02, M.black, 0, 0.074, z, false);
  return { group: grp, index, clearMats: [n.clearMat, s.clearMat], irMats: [n.irMat, s.irMat], smdMats: [n.smdMat, s.smdMat] };
}

/* =====================================================================
   SG90 MICRO SERVO (output shaft near local (0, .23, -.055))
   ===================================================================== */
function makeServo() {
  const g = new THREE.Group();
  // translucent dark-blue case; an opaque motor core shows through the shell
  addBox(g, 0.225, 0.155, 0.305, M.servoBlue, 0, 0.082, 0);
  addBox(g, 0.165, 0.105, 0.225, M.black, 0, 0.078, 0.015);
  // top gearbox cover / flange
  addBox(g, 0.245, 0.03, 0.318, M.servoBlueD, 0, 0.176, 0);
  // short mounting ears tucked under the top flange
  for (const sx of [-1, 1]) {
    addBox(g, 0.078, 0.022, 0.095, M.servoBlue, sx * 0.145, 0.158, -0.06);
  }
  // output boss + ridged brass spline
  addCyl(g, 0.048, 0.048, 0.034, 20, M.servoBlueD, 0, 0.202, -0.055);
  addCyl(g, 0.036, 0.036, 0.022, 20, M.brass, 0, 0.229, -0.055);
  for (let i = 0; i < 8; i++) {
    const a = i * Math.PI / 4;
    addBox(g, 0.012, 0.024, 0.012, M.brass, Math.cos(a) * 0.040, 0.229, -0.055 + Math.sin(a) * 0.040, false);
  }
  // cable grommet on the lower rear
  addBox(g, 0.088, 0.05, 0.04, M.black, 0, 0.078, 0.168, false);
  return g;
}

/* =====================================================================
   BARRIER GATE (servo + pale wooden arm, arm hub straight on the servo spline)
   ===================================================================== */
function makeGate(side) {           // side: -1 = entrance (left), +1 = exit (right)
  const g = new THREE.Group();
  const gx = side < 0 ? B.gateLeftX : B.gateRightX;
  const hingeZ = B.gateHingeZ;

  // servo: its output shaft sits under the arm end, as in the reference photos
  const servo = makeServo();
  servo.position.set(gx, 0, hingeZ + 0.055);
  g.add(servo);

  // arm pivot + wooden arm
  const pivot = new THREE.Group(); pivot.position.set(gx, 0.244, hingeZ); g.add(pivot);
  const armLen = B.gateArmLen;
  addBox(pivot, 0.082, 0.038, armLen, M.wood, 0, 0.0, -armLen / 2 + 0.01);
  // subtle grain strips
  addBox(pivot, 0.008, 0.003, armLen - 0.14, M.woodDark, -0.022, 0.021, -armLen / 2, false);
  addBox(pivot, 0.006, 0.003, armLen - 0.24, M.woodDark, 0.014, 0.021, -armLen / 2 + 0.03, false);
  // brass spline clamp and fixing screw at the arm end
  addCyl(pivot, 0.041, 0.041, 0.052, 20, M.brass, 0, 0, 0, false);
  addBox(pivot, 0.012, 0.006, 0.046, M.blackGloss, 0, 0.029, 0, false);

  // servo lead: three-wire ribbon looping into a small hole in the board
  const holeX = gx - 0.34, holeZ = hingeZ + 0.30;
  addBoardHole(g, holeX, holeZ, 0.045);
  addGlueStrand(g, [[holeX - 0.075, 0.006, holeZ - 0.015], [holeX - 0.02, 0.005, holeZ + 0.005], [holeX + 0.03, 0.005, holeZ - 0.01]], 0.0035);
  for (let k = 0; k < 3; k++) {
    const col = ['#e25a2e', '#c32f25', '#6a3a25'][k];
    const off = (k - 1) * 0.018;
    addWire(g, [
      [gx + off, 0.10, hingeZ + 0.225],
      [gx + off - 0.05, 0.048, hingeZ + 0.30],
      [gx - 0.13 + off, 0.025, hingeZ + 0.36],
      [holeX + off * 0.6, 0.008, holeZ]
    ], col, 0.0105);
  }

  const gate = {
    group: g, side, gx, hingeZ, armPivot: pivot,
    open: 0, targetOpen: 0, openAngle: Math.PI / 2
  };
  g.userData.gate = gate;
  return gate;
}

/* =====================================================================
   CLUSTER: LCD + RFID + ultrasonic + jumper wires
   (local: LCD centre at origin)
   ===================================================================== */
function buildCluster(screenOnTex) {
  const g = new THREE.Group();
  const lcd = makeLCD(screenOnTex);
  g.add(lcd.group);

  // RC522 reader
  const rfid = makeRFID(); rfid.position.set(-0.25, 0, 0.83); rfid.rotation.y = 0.075; g.add(rfid);
  // HC-SR04 standing in its blue bracket, transducers facing local +Z
  const ultra = makeUltrasonic(); ultra.position.set(0.38, 0, 0.83); g.add(ultra);

  // LCD -> RFID jumpers (4)
  const c1 = ['#d23a2c', '#181818', '#ece9df', '#3f78c2'];
  for (let i = 0; i < 4; i++) {
    const sx = -0.31 + i * 0.038;
    const ex = -0.25 + (i - 1.5) * 0.034, ez = 0.83 - 0.262;
    addWire(g, [[sx, 0.045, 0.35], [sx - 0.02, 0.10 + i * 0.008, 0.46], [ex - 0.03, 0.085, 0.53], [ex, 0.066, ez]], c1[i], 0.0125);
  }
  // LCD -> ultrasonic jumpers (4)
  const c2 = ['#d23a2c', '#181818', '#e3bb39', '#ece9df'];
  for (let i = 0; i < 4; i++) {
    const sx = 0.07 + i * 0.04;
    const ex = 0.028 + (i - 1.5) * 0.027;
    addWire(g, [[sx, 0.045, 0.35], [sx + 0.01, 0.105 + i * 0.008, 0.47], [0.06 + (i - 1.5) * 0.022, 0.17 + i * 0.006, 0.63], [ex, 0.102 + i * 0.038, 0.79], [ex, 0.102 + i * 0.038, 0.84]], c2[i], 0.0125);
  }
  // white connectors at the LCD edge
  addBox(g, 0.19, 0.032, 0.045, M.white, -0.25, 0.038, 0.362);
  addBox(g, 0.18, 0.032, 0.045, M.white, 0.13, 0.038, 0.362);
  // RFID side connectors
  addBox(g, 0.17, 0.04, 0.04, M.black, -0.25, 0.062, 0.565);

  return { group: g, lcd, rfid, ultra };
}

/* =====================================================================
   SCENE ASSEMBLY — clusters, gates, central cameras, sensor pairs, cable
   ===================================================================== */
const electronics = new THREE.Group(); electronics.name = 'electronics'; scene.add(electronics);

const clusterL = buildCluster(TEX.screenIn);
clusterL.group.position.set(-4.12, 0.004, -2.38);
electronics.add(clusterL.group);
const clusterR = buildCluster(TEX.screenOut);
clusterR.group.position.set(4.12, 0.004, 2.38);
clusterR.group.rotation.y = Math.PI;
electronics.add(clusterR.group);

const gateL = makeGate(-1); electronics.add(gateL.group);
const gateR = makeGate(1); electronics.add(gateR.group);

/* =====================================================================
   LIVE SLOT OVERLAY — ten bays (A1–A5, B1–B5) + gate sync from /api/lot
   ===================================================================== */
const SLOT_COLORS = { free: 0x4ade80, occupied: 0xf87171, unknown: 0x94a3b8 };
const SLOT_LABEL_Z = { A: 1.68, B: -1.68 };   // A排靠入口(+z)，B排在外侧(-z)
const slotTiles = {}, slotTags = {}, slotLabels = [];
(function buildSlotOverlay(){
  const layer = document.getElementById('slotTags');
  const tileH = B.parkZ - 0.18;
  for (let i = 0; i < BAYS.length; i++) {
    const ids = [['A' + (i + 1), 1, SLOT_LABEL_Z.A], ['B' + (i + 1), -1, SLOT_LABEL_Z.B]];
    for (const [id, sign, labelZ] of ids) {
      const w = (GRID_X[i + 1] - GRID_X[i]) - 0.12;
      const fillMat = new THREE.MeshBasicMaterial({ color: SLOT_COLORS.unknown, transparent: true, opacity: 0.5, depthWrite: false });
      const fill = new THREE.Mesh(new THREE.PlaneGeometry(w, tileH), fillMat);
      fill.rotation.x = -Math.PI / 2; fill.position.set(BAYS[i], 0.004, sign * B.parkZ / 2); fill.renderOrder = 2;
      scene.add(fill);
      const edgeMat = new THREE.MeshBasicMaterial({ color: 0xf59e0b, transparent: true, opacity: 0.95, depthWrite: false });
      const edge = new THREE.Mesh(new THREE.PlaneGeometry(w + 0.12, tileH + 0.12), edgeMat);
      edge.rotation.x = -Math.PI / 2; edge.position.set(BAYS[i], 0.003, sign * B.parkZ / 2); edge.renderOrder = 1; edge.visible = false;
      scene.add(edge);
      const el = document.createElement('div');
      el.className = 'slot-tag unknown'; el.textContent = id;
      layer.appendChild(el);
      slotTiles[id] = { fill, edge };
      slotTags[id] = el;
      slotLabels.push({ el, base: new THREE.Vector3(BAYS[i], 0.16, labelZ), v: new THREE.Vector3() });
    }
  }
})();
function updateSlotTags(){
  const rect = stageEl.getBoundingClientRect();
  const w = rect.width, h = rect.height;
  for (const s of slotLabels) {
    s.v.copy(s.base).project(camera);
    const x = (s.v.x * 0.5 + 0.5) * w, y = (-s.v.y * 0.5 + 0.5) * h;
    s.el.style.transform = 'translate3d(' + x.toFixed(1) + 'px,' + y.toFixed(1) + 'px,0) translate(-50%,-50%)';
    s.el.style.visibility = (s.v.z > -1 && s.v.z < 1 && x > -40 && x < w + 40 && y > -40 && y < h + 40) ? 'visible' : 'hidden';
  }
}
/* ---------- live camera: follows real entry/exit and parking-array telemetry ---------- */
const ACTIVITY_IDLE_MS = 2000;
let lastActivityRevision = null;
let lastRealtimeAt = 0;

function nearReading(value) {
  return typeof value === 'number' && value >= 2 && value < 10;
}
function showFollowView(name) {
  if (!VIEWS[name]) return;
  if (activeView === name && !userAdjusted) return;
  flyToView(name, 0.8);
}
function followRealEvent(event) {
  if (!event) return;
  const detail = event.detail || {};
  if (event.source === 'sensors') { showFollowView('sensors'); return; }
  if (event.kind === 'gate') { showFollowView(event.source === 'exit' ? 'exitGate' : 'gate'); return; }
  if (event.kind === 'exit') { showFollowView('exit'); return; }
  if (event.kind === 'ultrasonic') {
    showFollowView(event.source === 'exit' ? 'exitCluster' : 'cluster');
    return;
  }
  if (event.kind === 'vehicle') {
    if (detail.vehicle) showFollowView(event.source === 'exit' ? 'exitCluster' : 'cluster');
    else if (event.source === 'exit') showFollowView('exit');
  }
}
function followCurrentActivity(activity) {
  for (const side of ['entry', 'exit']) {
    const node = activity[side] || {};
    const gate = String(node.gate || '');
    if (node.online && (gate.indexOf('动作中') >= 0 || node.allowed)) {
      showFollowView(side === 'exit' ? 'exitGate' : 'gate');
      return;
    }
  }
  for (const side of ['entry', 'exit']) {
    const node = activity[side] || {};
    if (node.online && (node.vehicle || nearReading(node.distance))) {
      showFollowView(side === 'exit' ? 'exitCluster' : 'cluster');
      return;
    }
  }
  if (activity.exit && activity.exit.online && activity.exit.leaving) showFollowView('exit');
}
function activityBusy(activity) {
  for (const side of ['entry', 'exit']) {
    const node = activity[side] || {};
    if (!node.online) continue;
    if (node.vehicle || node.allowed || String(node.gate || '').indexOf('动作中') >= 0) return true;
    if (node.phase && node.phase !== 'idle') return true;
  }
  return false;
}
function followActivityIdle(activity, now) {
  if (activityBusy(activity)) return;
  if (now - lastRealtimeAt < ACTIVITY_IDLE_MS) return;
  if (activeView !== 'top') showFollowView('top');
}
function trackActivity(data) {
  const activity = data.activity;
  if (!activity) return;
  const revision = Number(activity.revision) || 0;
  const now = performance.now();
  if (lastActivityRevision === null || revision < lastActivityRevision) {
    lastActivityRevision = revision;
    lastRealtimeAt = now;
    followCurrentActivity(activity);
    return;
  }
  if (revision > lastActivityRevision) {
    const events = (Array.isArray(activity.events) ? activity.events : [])
      .filter(event => Number(event.rev) > lastActivityRevision)
      .sort((a, b) => Number(a.rev) - Number(b.rev));
    lastActivityRevision = revision;
    // No replay queue: every switch is caused by a fresh hardware transition.
    for (const event of events) followRealEvent(event);
    if (events.length) lastRealtimeAt = now;
  }
  followActivityIdle(activity, now);
}
window.ParkingSandbox = {
  updateLot: function (data) {
    if (!data) return;
    if (data.gates) {
      gateEntryOpen = !!data.gates.entry;
      gateL.targetOpen = data.gates.entry ? 1 : 0;
      gateR.targetOpen = data.gates.exit ? 1 : 0;
    }
    const recSlot = data.recommend && data.recommend.slot;
    for (const s of (data.slots || [])) {
      const tile = slotTiles[s.id], el = slotTags[s.id];
      if (!tile || !el) continue;
      const state = s.v === false ? 'free' : s.v === true ? 'occupied' : 'unknown';
      tile.fill.material.color.setHex(SLOT_COLORS[state]);
      tile.edge.visible = s.id === recSlot;
      el.className = 'slot-tag ' + state + (s.id === recSlot ? ' rec' : '');
    }
    document.getElementById('slotTags').classList.add('on');
    if (Array.isArray(data.vehicles)) {
      syncVehicles(data.vehicles);
      ensureEntryMotions();
    }
    trackActivity(data);
  }
};

/* =====================================================================
   LIVE VEHICLES — grey car at the entry, OCR colour/plate bubble,
   move to the detected bay, move to the exit and fade slowly
   ===================================================================== */
const vehicleTagLayer = document.getElementById('vehicleTags');
const vehicleCars = new Map();
const VEHICLE_GRAY = '#9CA3AF';
const VEHICLE_Y = 0.012;
const VEHICLE_SPEED = 1.8;
const VEHICLE_FADE = 1.9;
const VEHICLE_SLOT_Z = 1.06;
const VEHICLE_ENTRY = new THREE.Vector3(-4.55, 0, 0);
const VEHICLE_EXIT = new THREE.Vector3(4.42, 0, 0);
const ROAD_TURN_R = 0.40;
const ROAD_CORNER_X = B.laneAX - B.laneR;
const ROAD_CORNER_Z = B.laneAZ - B.laneR;
const VEHICLE_FORK = new THREE.Vector3(-B.laneAX - ROAD_TURN_R, 0, 0);
let gateEntryOpen = false;
const vehicleAim = new THREE.Vector3();
let vehicleSerial = 0;

function vehicleSlotPoint(slotId) {
  const match = /^([AB])([1-5])$/.exec(slotId || '');
  if (!match) return null;
  const sign = match[1] === 'A' ? 1 : -1;
  return new THREE.Vector3(BAYS[Number(match[2]) - 1], 0, sign * VEHICLE_SLOT_Z);
}
function vehicleHex(value) {
  return (typeof value === 'string' && /^#[0-9a-fA-F]{6}$/.test(value)) ? value : VEHICLE_GRAY;
}
function pushRoadPoint(points, x, z) {
  const point = new THREE.Vector3(x, 0, z);
  if (!points.length || points[points.length - 1].distanceToSquared(point) > 0.0001) points.push(point);
  return point;
}
function pushRoadArc(points, cx, cz, r, a0, a1, steps, includeStart) {
  for (let i = includeStart ? 0 : 1; i <= steps; i++) {
    const a = a0 + (a1 - a0) * i / steps;
    pushRoadPoint(points, cx + Math.cos(a) * r, cz + Math.sin(a) * r);
  }
}
function entryRoadLeg(car, slotId) {
  const target = vehicleSlotPoint(slotId);
  if (!target) return null;
  const s = slotId[0] === 'A' ? 1 : -1;
  const points = [];
  const start = car.group.position;
  pushRoadPoint(points, start.x, start.z);
  if (start.x < VEHICLE_FORK.x - 0.02) {
    if (start.x < B.gateLeftX - 0.05) pushRoadPoint(points, B.gateLeftX, 0);
    pushRoadPoint(points, VEHICLE_FORK.x, 0);
  }
  // entry access road -> left side of ring, heading north (A) or south (B)
  pushRoadArc(points, VEHICLE_FORK.x, s * ROAD_TURN_R, ROAD_TURN_R,
              -s * Math.PI / 2, 0, 5, true);
  pushRoadPoint(points, -B.laneAX, s * ROAD_CORNER_Z);
  if (s > 0) {
    pushRoadArc(points, -ROAD_CORNER_X, ROAD_CORNER_Z, B.laneR,
                Math.PI, Math.PI / 2, 7, true);
  } else {
    pushRoadArc(points, -ROAD_CORNER_X, -ROAD_CORNER_Z, B.laneR,
                Math.PI, Math.PI * 1.5, 7, true);
  }
  // ring -> selected bay, nose-in from the ring side
  const r = Math.min(0.35, Math.max(0.12, target.x + ROAD_CORNER_X));
  const turnX = target.x - r;
  pushRoadPoint(points, turnX, s * B.laneAZ);
  pushRoadArc(points, turnX, s * (B.laneAZ - r), r,
              s * Math.PI / 2, 0, 4, true);
  pushRoadPoint(points, target.x, s * VEHICLE_SLOT_Z);
  return { points: points, reverse: false, finalYaw: s > 0 ? Math.PI : 0 };
}
function exitRoadLegs(car, v) {
  const target = vehicleSlotPoint(v.slot);
  if (!target) return [];
  const s = v.slot[0] === 'A' ? 1 : -1;
  const start = car.group.position.clone();
  const laneZ = s * B.laneAZ;
  const merge = new THREE.Vector3(Math.max(target.x - 0.8, -ROAD_CORNER_X), 0, laneZ);
  // Reverse out of the nose-in bay while turning onto the ring, then drive
  // forward around the ring and out through the exit access road.
  const back = new THREE.CubicBezierCurve3(
    start,
    new THREE.Vector3(target.x, 0, s * (VEHICLE_SLOT_Z + 1.2)),
    new THREE.Vector3(merge.x + 0.3, 0, laneZ),
    merge.clone()
  ).getPoints(26);
  const forward = [];
  pushRoadPoint(forward, merge.x, merge.z);
  if (s > 0) {
    pushRoadPoint(forward, ROAD_CORNER_X, B.laneAZ);
    pushRoadArc(forward, ROAD_CORNER_X, ROAD_CORNER_Z, B.laneR,
                Math.PI / 2, 0, 7, false);
    pushRoadPoint(forward, B.laneAX, ROAD_TURN_R);
    pushRoadArc(forward, B.laneAX + ROAD_TURN_R, ROAD_TURN_R, ROAD_TURN_R,
                Math.PI, Math.PI * 1.5, 5, true);
  } else {
    pushRoadPoint(forward, ROAD_CORNER_X, -B.laneAZ);
    pushRoadArc(forward, ROAD_CORNER_X, -ROAD_CORNER_Z, B.laneR,
                Math.PI * 1.5, Math.PI * 2, 7, false);
    pushRoadPoint(forward, B.laneAX, -ROAD_TURN_R);
    pushRoadArc(forward, B.laneAX + ROAD_TURN_R, -ROAD_TURN_R, ROAD_TURN_R,
                Math.PI, Math.PI / 2, 5, true);
  }
  pushRoadPoint(forward, VEHICLE_EXIT.x, 0);
  return [
    { points: back, reverse: true, finalYaw: Math.PI / 2 },
    { points: forward, reverse: false, finalYaw: Math.PI / 2 }
  ];
}
function vehicleProfile(points, width, bevel) {
  const shape = new THREE.Shape();
  shape.moveTo(points[0][0], points[0][1]);
  for (let i = 1; i < points.length; i++) shape.lineTo(points[i][0], points[i][1]);
  shape.closePath();
  const geo = new THREE.ExtrudeGeometry(shape, {
    depth: width, bevelEnabled: true, bevelThickness: bevel, bevelSize: bevel,
    bevelSegments: 2, steps: 1, curveSegments: 4
  });
  geo.rotateY(-Math.PI / 2);
  geo.translate(width / 2, 0, 0);
  geo.computeVertexNormals();
  return geo;
}
function makeToyCar() {
  const group = new THREE.Group();
  const paint = new THREE.MeshStandardMaterial({
    color: VEHICLE_GRAY, roughness: 0.42, metalness: 0.16, envMapIntensity: 0.55
  });
  const roofPaint = new THREE.MeshStandardMaterial({
    color: VEHICLE_GRAY, roughness: 0.42, metalness: 0.16, envMapIntensity: 0.55
  });
  const glass = new THREE.MeshStandardMaterial({
    color: 0x1f2d3a, roughness: 0.18, metalness: 0.32,
    transparent: true, opacity: 0.93
  });
  const tyre = new THREE.MeshStandardMaterial({ color: 0x1b1e22, roughness: 0.92 });
  const chrome = new THREE.MeshStandardMaterial({ color: 0xb9c1c7, roughness: 0.28, metalness: 0.7 });
  const head = new THREE.MeshStandardMaterial({
    color: 0xfff4cf, emissive: 0xffe2a0, emissiveIntensity: 0.75, roughness: 0.22
  });
  const tail = new THREE.MeshStandardMaterial({
    color: 0xd9473c, emissive: 0x9e1f18, emissiveIntensity: 0.5, roughness: 0.35
  });
  const plateMat = new THREE.MeshStandardMaterial({ color: 0xf2f4f5, roughness: 0.55 });
  const add = (mesh, x, y, z) => {
    mesh.position.set(x, y, z);
    mesh.castShadow = true;
    group.add(mesh);
    return mesh;
  };
  // lower body (profile in the Z/Y plane, extruded across X)
  add(new THREE.Mesh(vehicleProfile([
    [-0.34, 0.065], [0.34, 0.065], [0.37, 0.128],
    [0.31, 0.215], [-0.31, 0.215], [-0.37, 0.128]
  ], 0.38, 0.012), paint), 0, 0, 0);
  // glass house + painted roof
  add(new THREE.Mesh(vehicleProfile([
    [-0.17, 0.215], [0.145, 0.215], [0.085, 0.335], [-0.105, 0.335]
  ], 0.285, 0.01), glass), 0, 0, 0);
  add(new THREE.Mesh(new THREE.BoxGeometry(0.265, 0.02, 0.19), roofPaint), 0, 0.346, -0.01);
  // wheels
  const wheelGeo = new THREE.CylinderGeometry(0.07, 0.07, 0.06, 16);
  wheelGeo.rotateZ(Math.PI / 2);
  for (const wx of [-0.195, 0.195]) for (const wz of [-0.225, 0.225]) {
    add(new THREE.Mesh(wheelGeo, tyre), wx, 0.076, wz);
    add(new THREE.Mesh(new THREE.CylinderGeometry(0.028, 0.028, 0.064, 12).rotateZ(Math.PI / 2), chrome),
        wx, 0.076, wz);
  }
  // lamps and small front/rear plates
  for (const lx of [-0.105, 0.105]) {
    add(new THREE.Mesh(new THREE.BoxGeometry(0.075, 0.034, 0.014), head), lx, 0.158, 0.343);
    add(new THREE.Mesh(new THREE.BoxGeometry(0.07, 0.03, 0.014), tail), lx, 0.158, -0.343);
  }
  add(new THREE.Mesh(new THREE.BoxGeometry(0.13, 0.03, 0.01), plateMat), 0, 0.095, 0.352);
  add(new THREE.Mesh(new THREE.BoxGeometry(0.13, 0.03, 0.01), plateMat), 0, 0.095, -0.352);
  group.scale.setScalar(1.2);
  group.traverse(obj => { if (obj.isMesh) obj.castShadow = true; });
  return {
    group, paint, roofPaint,
    materials: [paint, roofPaint, glass, tyre, chrome, head, tail, plateMat].map(material => ({
      material, opacity: material.opacity
    }))
  };
}
function placeVehicle(car, x, z, yaw) {
  car.group.position.set(x, VEHICLE_Y, z);
  car.group.rotation.y = yaw;
}
function setVehicleColor(car, value, immediate) {
  const color = vehicleHex(value);
  if (car.colorValue === color) return;
  car.colorValue = color;
  car.paintTarget.set(color);
  car.roofTarget.set(color);
  if (immediate) {
    car.paint.color.copy(car.paintTarget);
    car.roofPaint.color.copy(car.roofTarget);
  }
}
function setVehiclePlate(car, value) {
  const plate = (typeof value === 'string' && value && value !== '未识别' && value !== '--') ? value : '';
  car.plate = plate;
  car.tag.textContent = plate || '车辆';
}
function createVehicleVisual(v, id) {
  const model = makeToyCar();
  scene.add(model.group);
  const tag = document.createElement('div');
  tag.className = 'vehicle-tag';
  vehicleTagLayer.appendChild(tag);
  const car = {
    id, tag, group: model.group, paint: model.paint, roofPaint: model.roofPaint,
    materials: model.materials, paintTarget: new THREE.Color(), roofTarget: new THREE.Color(),
    colorValue: '', plate: '', slot: v.slot || '',
    mode: v.state || 'enter', appliedState: null, curve: null, curveLength: 0,
    travel: 0, finalYaw: Math.PI / 2, endMode: 'parked', atFork: false,
    routeLegs: [], routeMode: null, reverseTravel: false,
    fading: false, fadeQueued: false, fadeStart: 0
  };
  setVehicleColor(car, v.srgb, true);
  setVehiclePlate(car, v.plate);
  const slot = vehicleSlotPoint(v.slot);
  const parkYaw = v.slot && v.slot[0] === 'A' ? Math.PI : 0;
  if (v.state === 'parked' && slot) {
    placeVehicle(car, slot.x, slot.z, parkYaw);
  } else if (v.state === 'toExit') {
    if (slot) placeVehicle(car, slot.x, slot.z, parkYaw);
    else placeVehicle(car, VEHICLE_EXIT.x, VEHICLE_EXIT.z, Math.PI / 2);
  } else if (v.state === 'toSlot') {
    placeVehicle(car, VEHICLE_ENTRY.x, VEHICLE_ENTRY.z, Math.PI / 2);
  } else {
    placeVehicle(car, VEHICLE_ENTRY.x, VEHICLE_ENTRY.z, Math.PI / 2);
  }
  return car;
}
function cleanVehicleRoute(points) {
  const out = [];
  for (const point of points) {
    if (!out.length || out[out.length - 1].distanceToSquared(point) > 0.0001) out.push(point);
  }
  return out;
}
function startVehicleCurve(car, points, finalYaw, endMode, reverse) {
  const clean = cleanVehicleRoute(points);
  if (clean.length < 2) {
    if (clean.length) placeVehicle(car, clean[0].x, clean[0].z, finalYaw);
    car.curve = null;
    return false;
  }
  car.curve = new THREE.CatmullRomCurve3(clean, false, 'centripetal');
  car.curve.arcLengthDivisions = 120;
  car.curveLength = Math.max(0.001, car.curve.getLength());
  car.travel = 0;
  car.finalYaw = finalYaw;
  car.endMode = endMode;
  car.reverseTravel = !!reverse;
  const start = car.curve.getPointAt(0);
  const startTangent = car.curve.getTangentAt(0);
  const startYaw = Math.abs(startTangent.x) + Math.abs(startTangent.z) > 0.001
    ? Math.atan2(startTangent.x, startTangent.z) : finalYaw;
  placeVehicle(car, start.x, start.z, startYaw + (car.reverseTravel ? Math.PI : 0));
  return true;
}
function startVehiclePath(car, legs, finalMode) {
  const queue = [];
  for (const leg of legs) {
    const points = cleanVehicleRoute(leg.points);
    if (points.length >= 2) queue.push({ points: points, finalYaw: leg.finalYaw, reverse: !!leg.reverse });
  }
  if (!queue.length) return false;
  car.routeLegs = queue.slice(1);
  car.routeMode = finalMode;
  return startVehicleCurve(car, queue[0].points, queue[0].finalYaw, finalMode, queue[0].reverse);
}
function beginGateToFork(car) {
  if (car.curve) return true;
  const start = car.group.position.clone();
  const points = [start.clone()];
  if (start.distanceToSquared(new THREE.Vector3(VEHICLE_ENTRY.x, 0, 0)) > 0.01) {
    points.push(new THREE.Vector3(VEHICLE_ENTRY.x, 0, 0));
  }
  points.push(VEHICLE_FORK.clone());
  car.mode = 'enter';
  car.atFork = false;
  const started = startVehiclePath(car, [{ points: points, reverse: false, finalYaw: Math.PI / 2 }], 'enter');
  if (!started) car.atFork = true;
  return started;
}
function beginEntryRoute(car, slotId) {
  const leg = entryRoadLeg(car, slotId);
  if (!leg) return;
  car.slot = slotId;
  car.atFork = false;
  startVehiclePath(car, [leg], 'parked');
  car.mode = 'toSlot';
}
function beginExitRoute(car, v) {
  const target = vehicleSlotPoint(v.slot);
  if (!target) {
    placeVehicle(car, VEHICLE_EXIT.x, VEHICLE_EXIT.z, Math.PI / 2);
    car.slot = '';
    car.mode = 'toExit';
    return;
  }
  car.slot = v.slot;
  const legs = exitRoadLegs(car, v);
  if (!legs.length) {
    placeVehicle(car, VEHICLE_EXIT.x, VEHICLE_EXIT.z, Math.PI / 2);
    car.mode = 'toExit';
    return;
  }
  startVehiclePath(car, legs, 'toExit');
  car.mode = 'toExit';
}
function startVehicleFade(car) {
  if (car.fading) return;
  car.fading = true;
  car.fadeStart = performance.now();
  car.fadeQueued = false;
  car.tag.classList.remove('on');
  for (const entry of car.materials) {
    entry.material.transparent = true;
    entry.material.opacity = entry.opacity;
    entry.material.needsUpdate = true;
  }
}
function removeVehicle(car) {
  vehicleCars.delete(car.id);
  scene.remove(car.group);
  if (car.tag.parentNode) car.tag.parentNode.removeChild(car.tag);
  const geometries = new Set(), materials = new Set();
  car.group.traverse(obj => {
    if (obj.isMesh) {
      if (obj.geometry) geometries.add(obj.geometry);
      if (obj.material) materials.add(obj.material);
    }
  });
  geometries.forEach(geometry => geometry.dispose());
  materials.forEach(material => material.dispose());
}
function syncVehicles(list) {
  const seen = new Set();
  for (const v of list) {
    if (!v || typeof v.id !== 'string') continue;
    seen.add(v.id);
    let car = vehicleCars.get(v.id);
    if (!car) {
      if (v.state === 'gone') continue;
      car = createVehicleVisual(v, v.id);
      vehicleCars.set(v.id, car);
    }
    const fresh = car.appliedState === null;
    setVehicleColor(car, v.srgb, false);
    setVehiclePlate(car, v.plate);
    if (v.state === car.appliedState && (v.slot || '') === car.slot) continue;
    car.appliedState = v.state;
    if (v.state === 'toSlot') {
      car.slot = v.slot || '';
      if (car.mode !== 'toSlot' || !car.curve) beginEntryRoute(car, v.slot);
    } else if (v.state === 'parked') {
      car.slot = v.slot || car.slot;
      if (!car.curve && car.mode !== 'parked' && car.mode !== 'toExit') {
        const target = vehicleSlotPoint(car.slot);
        if (target) placeVehicle(car, target.x, target.z, car.slot[0] === 'A' ? Math.PI : 0);
        car.mode = 'parked';
      }
    } else if (v.state === 'toExit') {
      if (fresh || car.mode !== 'toExit') beginExitRoute(car, v);
    } else if (v.state === 'gone') {
      car.fadeQueued = true;
      if (!car.curve) startVehicleFade(car);
    } else {
      car.mode = 'enter';
    }
  }
  for (const car of Array.from(vehicleCars.values())) {
    if (!seen.has(car.id) && !car.fading && !car.fadeQueued) removeVehicle(car);
  }
}
function ensureEntryMotions() {
  if (!gateEntryOpen) return;
  for (const car of vehicleCars.values()) {
    if (car.mode === 'enter' && !car.atFork && !car.curve && !car.fading && !car.fadeQueued) {
      beginGateToFork(car);
    }
  }
}
function updateVehicles(dt) {
  const now = performance.now();
  for (const car of Array.from(vehicleCars.values())) {
    if (car.fading) {
      const progress = Math.min(1, (now - car.fadeStart) / (VEHICLE_FADE * 1000));
      const eased = progress * progress * (3 - 2 * progress);
      for (const entry of car.materials) entry.material.opacity = entry.opacity * (1 - eased);
      if (progress >= 1) removeVehicle(car);
      continue;
    }
    if (car.curve) {
      car.travel = Math.min(car.curveLength, car.travel + VEHICLE_SPEED * dt);
      const u = car.travel / car.curveLength;
      const point = car.curve.getPointAt(u);
      placeVehicle(car, point.x, point.z, car.group.rotation.y);
      if (u >= 0.9999) {
        const tangent = car.curve.getTangentAt(0.9999);
        car.group.rotation.y = Math.abs(tangent.x) + Math.abs(tangent.z) > 0.001
          ? Math.atan2(tangent.x, tangent.z) + (car.reverseTravel ? Math.PI : 0) : car.finalYaw;
        const next = car.routeLegs && car.routeLegs.shift();
        if (next) {
          startVehicleCurve(car, next.points, next.finalYaw, car.routeMode || car.endMode, next.reverse);
        } else {
          car.curve = null;
          car.mode = car.endMode || car.mode;
          if (car.endMode === 'enter') car.atFork = true;
          if (car.fadeQueued) startVehicleFade(car);
        }
      } else {
        const tangent = car.curve.getTangentAt(Math.max(0, Math.min(0.9999, u)));
        if (Math.abs(tangent.x) + Math.abs(tangent.z) > 0.001) {
          car.group.rotation.y = Math.atan2(tangent.x, tangent.z) + (car.reverseTravel ? Math.PI : 0);
        }
      }
    }
    const blend = 1 - Math.exp(-7 * Math.max(0, dt));
    car.paint.color.lerp(car.paintTarget, blend);
    car.roofPaint.color.lerp(car.roofTarget, blend);
  }
}
function updateVehicleTags() {
  const rect = stageEl.getBoundingClientRect();
  const w = rect.width, h = rect.height;
  for (const car of vehicleCars.values()) {
    const el = car.tag;
    if (!el) continue;
    if (car.fading || car.fadeQueued) { el.classList.remove('on'); continue; }
    car.group.updateMatrixWorld();
    vehicleAim.set(0, 0.48, 0).applyMatrix4(car.group.matrixWorld).project(camera);
    const x = (vehicleAim.x * 0.5 + 0.5) * w;
    const y = (-vehicleAim.y * 0.5 + 0.5) * h;
    const visible = vehicleAim.z > -1 && vehicleAim.z < 1
      && x > -60 && x < w + 60 && y > -40 && y < h + 40;
    el.classList.toggle('on', visible);
    el.style.transform = 'translate3d(' + x.toFixed(1) + 'px,' + y.toFixed(1) + 'px,0) translate(-50%,-100%)';
  }
}

/* central lane-end cameras: lens (+Z) faces the adjacent ring lane, outside the centre strip */
function buildLaneCamera(x) {
  const g = new THREE.Group();
  g.position.set(x, 0.17, 0);
  g.rotation.y = x < 0 ? -Math.PI / 2 : Math.PI / 2;
  const cam = makeCameraModule(); g.add(cam);
  // the real pair is held by a white putty foot and a clear hot-glue strand
  puttyBlob(g, 0.0, -0.145, 0.012, 0.095, 0.038, 0.062);
  addGlueStrand(g, [[0.075, -0.130, 0.018], [0.145, -0.132, 0.028], [0.138, -0.090, -0.012], [0.090, -0.112, -0.022]], 0.0035);
  electronics.add(g);
  return g;
}
const laneCamL = buildLaneCamera(-2.065);
const laneCamR = buildLaneCamera(2.065);

/* five IR sensor pairs, one per central bay */
const sensorPairs = BAYS.map((cx, i) => { const p = makeSensorPair(cx, i); electronics.add(p.group); return p; });

/* black mains lead looping out from under the left edge of the board */
addWire(scene, [
  [-4.25, -0.34, 0.66], [-4.78, -0.35, 0.68], [-5.08, -0.326, 0.80], [-5.44, -0.326, 1.05],
  [-5.70, -0.326, 1.42], [-5.56, -0.326, 1.72], [-5.26, -0.326, 1.64], [-5.06, -0.326, 1.28], [-5.10, -0.335, 0.98], [-4.62, -0.35, 0.74]
], '#151517', 0.046);

/* =====================================================================
   GATE CONTROL — driven by live /api/lot gate states, no manual toggling
   ===================================================================== */
function updateGates(dt) {
  for (const gate of [gateL, gateR]) {
    const k = 1 - Math.exp(-7.5 * dt);
    gate.open += (gate.targetOpen - gate.open) * k;
    if (Math.abs(gate.targetOpen - gate.open) < 0.002) gate.open = gate.targetOpen;
    gate.armPivot.rotation.x = gate.open * gate.openAngle;
  }
}
/* =====================================================================
   CAMERA / ORBIT CONTROLS / UI / HOTSPOTS
   ===================================================================== */
const DEG = Math.PI / 180;
const TAN_HALF_FOV = Math.tan((camera.fov * DEG) / 2);

const VIEWS = {
  overview: { target: [0.00, 0.05, 1.10], off: [-8.00, 9.80, 12.80], fitMin: 7.15 },
  overviewPortrait: { target: [0.00, 0.05, 0.45], off: [-3.19, 15.76, 11.89], fitMin: 6.20 },
  top:      { target: [0.00, 0.00, 0.00], off: [0.00, 19.60, 0.66], fitMin: 5.60, zoom: 0.90 },
  gate:     { target: [-3.56, 0.20, 0.28], off: [-4.55, 3.05, 3.65], fitMin: 1.95 },
  cluster:  { target: [-4.04, 0.12, -1.78], off: [-1.75, 3.15, 3.05], fitMin: 1.90 },
  exitGate: { target: [4.84, 0.20, 0.28], off: [3.85, 3.05, 3.65], fitMin: 1.95 },
  exitCluster: { target: [4.04, 0.12, 1.78], off: [1.75, 3.15, -3.05], fitMin: 1.90 },
  sensors:  { target: [0.22, 0.08, 0.06], off: [-1.85, 3.15, 4.10], fitMin: 2.30 },
  exit:     { target: [4.16, 0.16, 1.40], off: [2.95, 3.30, 3.35], fitMin: 2.00 }
};

const HOTSPOTS = [
  { title: '入口道闸', anchor: [-3.58, 0.48, 0.22],
    desc: '横跨入口的浅色木条直接卡在 SG90 舵机的金属舵盘上，舵机绕水平轴带动木条垂直抬落；入口放行时自动抬杆、车辆离开后自动落杆。',
    view: { target: [-3.56, 0.20, 0.32], off: [-4.35, 2.95, 3.45], fitMin: 1.75 } },
  { title: 'RFID-RC522 读卡器', anchor: [-4.37, 0.24, -1.55],
    desc: '橙色圆角外壳配蓝底白字标签，13.56 MHz 刷卡区朝上；排针通过杜邦线接到主控，用于识别入场车辆并联动抬杆。',
    view: { target: [-4.33, 0.08, -1.55], off: [-2.55, 2.05, 2.35], fitMin: 1.15 } },
  { title: 'HC-SR04 超声波', anchor: [-3.73, 0.38, -1.55],
    desc: '黑色 PCB 竖插在蓝色 PETG 支架里，一对银色换能器水平朝向车道；侧面的 4 针排针通过黑色杜邦头接到液晶屏。',
    view: { target: [-3.72, 0.15, -1.52], off: [-2.10, 2.00, 2.50], fitMin: 1.25 } },
  { title: '2.8 寸 SPI 液晶屏', anchor: [-4.20, 0.26, -2.30],
    desc: '熄屏时保持深色镜面与金色边框。屏侧保留浅黄绿色排母、14 针金色排针与薄荷绿 3D 打印端座。',
    view: { target: [-4.06, 0.10, -2.28], off: [-1.85, 2.95, 3.15], fitMin: 1.55 } },
  { title: '中央摄像头', anchor: [-2.07, 0.34, 0.0],
    desc: '立在中央黄线两端的黑色摄像头模组，镜头朝向两侧环线车道；底部只用白色胶泥与透明热熔胶固定，没有额外亚克力支架。',
    view: { target: [-2.00, 0.18, 0.03], off: [-2.55, 1.85, 2.35], fitMin: 1.20 } },
  { title: '红外对管阵列', anchor: [0.0, 0.36, 0.0],
    desc: '五对 FC-51 红外避障模块横跨中线，每对含蓝色电位器、LM393 比较器、透明指示灯与黑色红外发射管，用黑杜邦头和三色跳线在黄线上对接。',
    view: { target: [0.02, 0.08, 0.12], off: [-1.95, 3.10, 3.95], fitMin: 2.0 } },
  { title: '圆角环线车道', anchor: [0.0, 0.07, -2.66],
    desc: '深蓝底色的圆角矩形单车道：外圈与内圈白色实线收边，中间为白色虚线；左右两条带虚线的支路与环线无缝相接，白线在路口断开。',
    view: { target: [-0.35, 0.05, -2.0], off: [-4.8, 6.3, 5.9], fitMin: 3.3 } },
  { title: '七位停车区', anchor: [-2.36, 0.08, -4.05],
    desc: '上下两翼各有 7 个浅进深车位，黄色分隔线与中央 5 车位带严格对齐；外侧两格略宽，黄色边线一直压到绿色纸边以内。',
    view: { target: [-0.15, 0.05, -3.90], off: [-4.1, 4.55, 3.45], fitMin: 2.9 } },
  { title: '出口道闸与识别区', anchor: [4.86, 0.48, 0.12],
    desc: '出口闸机在右侧桌边，结构与入口一致，同样绕水平轴垂直抬落，动作与系统同步；下方是第二组液晶屏、RC522 与超声波，与入口设备呈 180° 对置。',
    view: { target: [4.12, 0.16, 1.12], off: [2.85, 3.20, 3.25], fitMin: 1.85 } }
];

const state = {
  target: new THREE.Vector3(0, 0, 0),
  theta: 0, phi: 1.0, radius: 16, tRadius: 16,
  vTheta: 0, vPhi: 0, dragging: false
};
const camAnim = { active: false, t: 0, dur: 1.0, from: null, to: null };
let activeView = 'top', activeSpot = -1, spotsOn = false;
const pointers = new Map();
let drag = null;
let userAdjusted = false;

function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
function easeInOutCubic(t) { return t < 0.5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2; }

function fitRadiusFor(off, fitMin) {
  let r = Math.hypot(off[0], off[1], off[2]);
  // half-width of the visible frustum at distance r is r * tan(fov/2) * aspect
  if (fitMin) r = Math.max(r, fitMin / (TAN_HALF_FOV * Math.max(0.3, camera.aspect)));
  return r;
}
function getViewPose(name) {
  if (name === 'overview' && camera.aspect < 1.25) return VIEWS.overviewPortrait;
  return VIEWS[name] || VIEWS.overview;
}
function poseToSpherical(pose) {
  const off = pose.off, t = pose.target;
  const r = fitRadiusFor(off, pose.fitMin || 0) * (pose.zoom || 1);
  const theta = Math.atan2(off[0], off[2]);
  const phi = Math.acos(clamp(off[1] / Math.hypot(off[0], off[1], off[2]), -1, 1));
  return { target: new THREE.Vector3(t[0], t[1], t[2]), theta, phi, radius: r };
}
function applySpherical(s) {
  const sp = Math.sin(s.phi);
  camera.position.set(s.target.x + s.radius * sp * Math.sin(s.theta), s.target.y + s.radius * Math.cos(s.phi), s.target.z + s.radius * sp * Math.cos(s.theta));
  camera.lookAt(s.target);
}
function flyToPose(pose, dur) {
  const to = poseToSpherical(pose);
  // choose the nearest equivalent azimuth so the camera does not spin the long way round
  let d = (to.theta - state.theta + Math.PI) % (Math.PI * 2); if (d < 0) d += Math.PI * 2; d -= Math.PI;
  to.theta = state.theta + d;
  camAnim.from = { target: state.target.clone(), theta: state.theta, phi: state.phi, radius: state.radius };
  camAnim.to = to; camAnim.t = 0; camAnim.dur = dur || 1.05; camAnim.active = true;
  state.vTheta = state.vPhi = 0; state.tRadius = to.radius;
}
function flyToView(name, dur) {
  const v = VIEWS[name]; if (!v) return;
  flyToPose(getViewPose(name), dur);
  activeView = name; userAdjusted = false;
}

function returnToTop() {
  flyToView('top', 0.8);
}

/* ---------- orbit update ---------- */
function updateOrbit(dt) {
  if (camAnim.active) {
    camAnim.t += dt;
    const u = Math.min(1, camAnim.t / camAnim.dur), k = easeInOutCubic(u);
    const a = camAnim.from, b = camAnim.to;
    state.target.lerpVectors(a.target, b.target, k);
    state.theta = a.theta + (b.theta - a.theta) * k;
    state.phi = a.phi + (b.phi - a.phi) * k;
    state.radius = a.radius + (b.radius - a.radius) * k;
    state.tRadius = state.radius;
    if (u >= 1) camAnim.active = false;
  } else {
    if (!state.dragging) {
      if (Math.abs(state.vTheta) > 0.00002 || Math.abs(state.vPhi) > 0.00002) {
        state.theta += state.vTheta; state.phi = clamp(state.phi + state.vPhi, 0.055, 1.46);
        const d = Math.pow(0.9, dt * 60); state.vTheta *= d; state.vPhi *= d;
      } else { state.vTheta = state.vPhi = 0; }
    }
    const kz = 1 - Math.exp(-11 * dt);
    state.radius += (state.tRadius - state.radius) * kz;
    state.phi = clamp(state.phi, 0.055, 1.46);
  }
  state.target.x = clamp(state.target.x, -6.5, 6.5);
  state.target.z = clamp(state.target.z, -6.5, 6.5);
  state.target.y = clamp(state.target.y, 0, 2.6);
  applySpherical(state);
}

/* ---------- pointer controls (mouse / touch / pen) ---------- */
function panBy(dx, dy) {
  const right = new THREE.Vector3().setFromMatrixColumn(camera.matrixWorld, 0);
  const up = new THREE.Vector3().setFromMatrixColumn(camera.matrixWorld, 1);
  const k = state.radius * 0.00145;
  state.target.addScaledVector(right, -dx * k);
  state.target.addScaledVector(up, dy * k);
  state.target.y = clamp(state.target.y, 0, 2.6);
}
function pinchInfo() {
  const arr = [...pointers.values()]; if (arr.length < 2) return null;
  const a = arr[0], b = arr[1];
  return { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2, d: Math.hypot(a.x - b.x, a.y - b.y) };
}
function beginSingle(e) {
  drag = { id: e.pointerId, x: e.clientX, y: e.clientY, mode: (e.button === 2 || e.shiftKey || e.ctrlKey || e.metaKey) ? 'pan' : 'rotate', dx: 0, dy: 0 };
  state.vTheta = state.vPhi = 0;
}
function onDown(e) {
  if (e.target !== canvasEl) return;
  canvasEl.setPointerCapture && canvasEl.setPointerCapture(e.pointerId);
  pointers.set(e.pointerId, { x: e.clientX, y: e.clientY });
  userAdjusted = true; camAnim.active = false; state.dragging = true; canvasEl.classList.add('grabbing');
  if (pointers.size === 1) beginSingle(e);
  else if (pointers.size === 2) { drag = { mode: 'pinch', pinch: pinchInfo() }; state.vTheta = state.vPhi = 0; }
  hideHint(); if (activeSpot >= 0) closeInfo();
}
function onMove(e) {
  if (!pointers.has(e.pointerId)) return;
  pointers.set(e.pointerId, { x: e.clientX, y: e.clientY });
  if (!drag) return;
  if (drag.mode === 'pinch') {
    if (pointers.size >= 2) {
      const info = pinchInfo(), old = drag.pinch;
      if (info && old) {
        state.tRadius = clamp(state.tRadius * old.d / Math.max(12, info.d), 3.0, 44);
        panBy(info.x - old.x, info.y - old.y);
      }
      drag.pinch = info;
    }
    return;
  }
  const dx = e.clientX - drag.x, dy = e.clientY - drag.y;
  drag.x = e.clientX; drag.y = e.clientY; drag.dx += dx; drag.dy += dy; drag.time = performance.now();
  if (drag.mode === 'pan') { panBy(dx, dy); }
  else {
    const sx = dx * 0.0052, sy = dy * 0.0052;
    state.theta -= sx; state.phi = clamp(state.phi - sy, 0.055, 1.46);
  }
}
function endPointer(e) {
  pointers.delete(e.pointerId);
  if (pointers.size === 0) {
    if (drag && drag.mode === 'rotate' && drag.time && performance.now() - drag.time < 90) {
      state.vTheta = clamp(-drag.dx * 0.0052 * 0.36, -0.12, 0.12);
      state.vPhi = clamp(-drag.dy * 0.0052 * 0.36, -0.07, 0.07);
    }
    drag = null; state.dragging = false; canvasEl.classList.remove('grabbing');
  } else if (pointers.size === 1) {
    const rest = [...pointers.entries()][0];
    drag = { id: rest[0], x: rest[1].x, y: rest[1].y, mode: 'rotate', dx: 0, dy: 0 };
    state.vTheta = state.vPhi = 0;
  }
}
canvasEl.addEventListener('pointerdown', onDown);
canvasEl.addEventListener('pointermove', onMove);
canvasEl.addEventListener('pointerup', endPointer);
canvasEl.addEventListener('pointercancel', endPointer);
canvasEl.addEventListener('contextmenu', e => e.preventDefault());
canvasEl.addEventListener('wheel', e => {
  e.preventDefault(); userAdjusted = true; camAnim.active = false;
  const k = e.deltaMode === 1 ? 0.035 : 0.00115;
  state.tRadius = clamp(state.tRadius * Math.exp(clamp(e.deltaY, -120, 120) * k), 3.0, 44);
  hideHint();
}, { passive: false });
// Safari gesture events (trackpad pinch)
['gesturestart', 'gesturechange'].forEach(ev => window.addEventListener(ev, e => {
  e.preventDefault(); userAdjusted = true; camAnim.active = false;
  state.tRadius = clamp(state.tRadius / (e.scale || 1), 3.0, 44);
}, { passive: false }));

/* ---------- hotspots ---------- */
const spotsEl = document.getElementById('spots');
const spotsProject = [];
HOTSPOTS.forEach((h, i) => {
  const el = document.createElement('button');
  el.type = 'button'; el.className = 'spot'; el.dataset.idx = String(i);
  el.setAttribute('aria-label', h.title + '：' + h.desc);
  el.innerHTML = '<span>' + (i + 1) + '</span><span class="lbl">' + h.title + '</span>';
  el.addEventListener('click', ev => { ev.stopPropagation(); selectHotspot(i); });
  spotsEl.appendChild(el);
  spotsProject.push({ el, v: new THREE.Vector3() });
});
function updateSpots() {
  const rect = stageEl.getBoundingClientRect();
  const w = rect.width, h = rect.height;
  for (let i = 0; i < HOTSPOTS.length; i++) {
    const hpt = HOTSPOTS[i], sp = spotsProject[i];
    sp.v.set(hpt.anchor[0], hpt.anchor[1], hpt.anchor[2]).project(camera);
    const x = (sp.v.x * 0.5 + 0.5) * w, y = (-sp.v.y * 0.5 + 0.5) * h;
    const vis = sp.v.z > -1 && sp.v.z < 1 && x > -30 && x < w + 30 && y > -30 && y < h + 30;
    sp.el.style.visibility = vis ? 'visible' : 'hidden';
    sp.el.style.transform = 'translate3d(' + x.toFixed(1) + 'px,' + y.toFixed(1) + 'px,0)';
  }
}
const infoEl = document.getElementById('info');
const infoIdx = document.getElementById('infoIdx'), infoTitle = document.getElementById('infoTitle'), infoDesc = document.getElementById('infoDesc'), infoTip = document.getElementById('infoTip');
function selectHotspot(i, fly) {
  activeSpot = i;
  const h = HOTSPOTS[i];
  infoIdx.textContent = String(i + 1).padStart(2, '0') + ' / ' + String(HOTSPOTS.length).padStart(2, '0');
  infoTitle.textContent = h.title; infoDesc.textContent = h.desc;
  infoTip.textContent = '拖拽可自由环绕观察';
  infoEl.classList.add('show');
  spotsProject.forEach((s, k) => s.el.classList.toggle('active', k === i));
  activeView = ''; userAdjusted = false;
  if (fly !== false) flyToPose(h.view, 1.1);
  if (!spotsOn && fly !== false) { /* markers stay hidden until the user turns annotations on */ }
}
function closeInfo() {
  activeSpot = -1; infoEl.classList.remove('show');
  spotsProject.forEach(s => s.el.classList.remove('active'));
}
function cycleSpot(dir) {
  let n = activeSpot < 0 ? (dir > 0 ? 0 : HOTSPOTS.length - 1) : (activeSpot + dir + HOTSPOTS.length) % HOTSPOTS.length;
  selectHotspot(n, true);
}
document.getElementById('infoClose').addEventListener('click', closeInfo);
document.getElementById('infoPrev').addEventListener('click', () => cycleSpot(-1));
document.getElementById('infoNext').addEventListener('click', () => cycleSpot(1));

/* ---------- toolbar ---------- */
const btnTop = document.getElementById('btnTop');
let hintHidden = false;
function hideHint() { if (hintHidden) return; hintHidden = true; const el = document.querySelector('.hint'); if (el) el.style.opacity = '0'; }
if (btnTop) btnTop.addEventListener('click', () => {
  closeInfo();
  returnToTop();
  hideHint();
});
window.addEventListener('keydown', e => {
  if (e.key === 'Escape') closeInfo();
  else if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') {
    if (activeSpot >= 0) { e.preventDefault(); cycleSpot(e.key === 'ArrowRight' ? 1 : -1); }
  }
});

/* ---------- resize ---------- */
function snapToPose(pose) {
  const p = poseToSpherical(pose);
  state.target.copy(p.target); state.theta = p.theta; state.phi = p.phi;
  state.radius = state.tRadius = p.radius; state.vTheta = state.vPhi = 0;
  camAnim.active = false;
}
function onResize() {
  const w = stageEl.clientWidth || 1, h = stageEl.clientHeight || 1;
  camera.aspect = w / h; camera.updateProjectionMatrix();
  renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
  renderer.setSize(w, h, false);
  // keep preset framing correct across size changes until the user takes over the camera
  if (!userAdjusted) {
    const pose = activeSpot >= 0 ? HOTSPOTS[activeSpot].view : getViewPose(activeView || 'top');
    snapToPose(pose);
  }
}
window.addEventListener('resize', onResize);
window.addEventListener('orientationchange', () => setTimeout(onResize, 180));
if (window.ResizeObserver) new ResizeObserver(onResize).observe(stageEl);
onResize();

/* ---------- initial pose: top view (10% closer) ---------- */
(function initCamera() {
  const pose = getViewPose('top');
  const p = poseToSpherical(pose);
  state.target.copy(p.target); state.theta = p.theta; state.phi = p.phi; state.radius = state.tRadius = p.radius;
  applySpherical(state);
})();

const clock = new THREE.Clock();
let started = false;
function animate() {
  requestAnimationFrame(animate);
  const dt = Math.min(clock.getDelta(), 0.05);
  updateGates(dt);
  updateOrbit(dt);
  updateVehicles(dt);
  updateSpots();
  updateSlotTags();
  updateVehicleTags();
  renderer.render(scene, camera);
  if (!started) {
    started = true;
    requestAnimationFrame(() => requestAnimationFrame(() => {
      document.getElementById('loading').classList.add('done');
    }));
  }
}
animate();
})();'''

_THREE_JS = None

def three_js():
    """Return the cached three.js r160 source used by /three.min.js."""
    global _THREE_JS
    if _THREE_JS is None:
        _THREE_JS = zlib.decompress(base64.b64decode(THREE_JS_B64.encode('ascii'))).decode('utf-8')
    return _THREE_JS


# ---- 3D 沙盘车辆状态与颜色估算 ----
DEFAULT_SRGB = '#9CA3AF'
GONE_KEEP_SECONDS = 7.0
TO_SLOT_SETTLE_SECONDS = 9.0
PENDING_ENTRY_TIMEOUT = 300.0


def plate_key(value):
    if not isinstance(value, str):
        return ''
    return ''.join(ch for ch in value.strip().upper() if ch not in ' ·.-_')


def clean_srgb(value):
    """Only pass a valid #RRGGBB value to the 3D renderer; otherwise use neutral grey."""
    if (isinstance(value, str) and len(value) == 7 and value[0] == '#'
            and all(ch in '0123456789abcdefABCDEF' for ch in value[1:])):
        return value.upper()
    return ''


def display_plate(value):
    if not isinstance(value, str):
        return ''
    value = value.strip()
    return '' if value in ('', '--', '未识别') else value


class VehicleTracker:
    """Small, testable state model for the animated cars shown on the phone page."""

    def __init__(self, slots):
        self.slots = tuple(slots or ())
        self.cars = []
        self._lock = threading.RLock()

    def _find_visit(self, visit, field='visit'):
        if not visit:
            return None
        for car in reversed(self.cars):
            if car.get(field) == visit and car['state'] != 'gone':
                return car
        return None

    def _find_plate(self, plate):
        key = plate_key(plate)
        if not key:
            return None
        for car in reversed(self.cars):
            if plate_key(car.get('plate')) == key and car['state'] != 'gone':
                return car
        return None

    def slot_for_plate(self, plate):
        """Return the real bay assigned by the parking sensors, never the AI recommendation."""
        key = plate_key(plate)
        if not key:
            return ''
        with self._lock:
            for car in reversed(self.cars):
                if car['state'] == 'gone':
                    continue
                if car.get('slot') and plate_key(car.get('plate')) == key:
                    return car['slot']
        return ''

    def _new(self, now, origin, visit=None, plate='', srgb='', state='enter',
             slot='', entered=False):
        car = {
            'id': visit or ('car-' + uuid.uuid4().hex[:12]),
            'visit': visit, 'exit_visit': None, 'origin': origin,
            'plate': display_plate(plate), 'srgb': clean_srgb(srgb),
            'state': state, 'slot': slot if slot in self.slots else '',
            'entered': entered, 'created': now, 'updated': now,
            'move_started': now if state == 'toSlot' else None,
            'gone_at': None,
        }
        self.cars.append(car)
        return car

    def reset(self):
        with self._lock:
            self.cars.clear()

    def has_active(self):
        with self._lock:
            return any(c['state'] != 'gone' for c in self.cars)

    def seed_parking(self, values, now):
        """Show cars that were already in bays before this management session as parked.

        The first parking snapshot is a baseline, not an entry animation. Without this
        step every pre-existing occupied bay creates a ghost car at the entrance.
        """
        if not isinstance(values, dict):
            return
        with self._lock:
            for slot in self.slots:
                if values.get(slot) is not True:
                    continue
                if any(c.get('slot') == slot and c['state'] != 'gone' for c in self.cars):
                    continue
                self._new(now, 'unknown', state='parked', slot=slot, entered=True)

    def _adoptable_entry(self):
        # A parking snapshot can arrive before the entry node reports the car.
        # Reuse that anonymous car instead of drawing a second car at the gate.
        waiting = [c for c in self.cars if c['origin'] == 'entry'
                   and not c.get('visit') and c['state'] == 'enter' and not c['slot']]
        if len(waiting) == 1:
            return waiting[0]
        moving = [c for c in self.cars if c['origin'] == 'entry'
                  and not c.get('visit') and c['state'] == 'toSlot']
        if len(moving) == 1:
            return moving[0]
        return None

    def observe_node(self, source, event, now):
        if not isinstance(event, dict) or source not in ('entry', 'exit'):
            return
        with self._lock:
            if source == 'entry' and event.get('vehicle') and event.get('visit'):
                car = self._find_visit(event['visit'])
                if car is None:
                    if any(c['visit'] == event['visit'] and c['state'] == 'gone' for c in self.cars):
                        return
                    car = self._adoptable_entry()
                    if car is not None:
                        car['visit'] = event['visit']
                    else:
                        car = self._new(now, 'entry', visit=event['visit'])
                if not car['plate']:
                    car['plate'] = display_plate(event.get('plate'))
                car['updated'] = now

    def observe_plate(self, source, event, now):
        if not isinstance(event, dict) or source not in ('entry', 'exit'):
            return
        plate = display_plate(event.get('plate'))
        srgb = clean_srgb(event.get('srgb'))
        visit = event.get('id')
        with self._lock:
            if source == 'entry':
                car = self._find_visit(visit)
                if car is None:
                    if any(c['visit'] == visit and c['state'] == 'gone' for c in self.cars):
                        return
                    car = self._adoptable_entry()
                    if car is not None:
                        car['visit'] = visit
                    else:
                        car = self._new(now, 'entry', visit=visit, state='enter')
                if car['plate'] == '' or car['plate'] == plate:
                    if plate:
                        car['plate'] = plate
                if srgb:
                    car['srgb'] = srgb
                car['updated'] = now
                return
            car = self._find_plate(plate)
            if car is None and visit and any(
                    c.get('exit_visit') == visit and c['state'] == 'gone' for c in self.cars):
                return
            if car is None:
                # After a controller restart the entry plate may be unknown. Prefer an
                # anonymous car already heading for the exit before making a new one.
                candidates = [c for c in self.cars if c['state'] == 'toExit'
                              and not c['plate'] and c['state'] != 'gone']
                if len(candidates) == 1:
                    car = candidates[0]
            if car is None:
                candidates = [c for c in self.cars if not c['plate']
                              and c['state'] in ('parked', 'toSlot')]
                if len(candidates) == 1:
                    car = candidates[0]
            if car is None:
                car = self._new(now, 'exit', visit=visit, plate=plate,
                                srgb=srgb, state='toExit', entered=True)
            else:
                if plate and (not car['plate'] or plate_key(car['plate']) == plate_key(plate)):
                    car['plate'] = plate
                if srgb and not car['srgb']:
                    car['srgb'] = srgb
            car['exit_visit'] = visit or car.get('exit_visit')
            car['updated'] = now
            if car['state'] in ('parked', 'toSlot'):
                self._leave(car, now)

    def observe_workflow(self, source, event, now):
        if not isinstance(event, dict):
            return
        stage = event.get('stage')
        visit = event.get('visit')
        plate = display_plate(event.get('plate'))
        with self._lock:
            if source == 'entry':
                car = self._find_visit(visit)
                if car is None and visit:
                    if any(c['visit'] == visit and c['state'] == 'gone' for c in self.cars):
                        return
                    car = self._adoptable_entry()
                    if car is not None:
                        car['visit'] = visit
                    else:
                        car = self._new(now, 'entry', visit=visit)
                if car is None:
                    return
                if plate and not car['plate']:
                    car['plate'] = plate
                if stage == 'parked':
                    car['entered'] = True
                car['updated'] = now
                return
            if source != 'exit':
                return
            car = self._find_plate(plate) or self._find_visit(visit, 'exit_visit')
            if car is None and stage == 'exited':
                candidates = [c for c in self.cars if c['state'] == 'toExit']
                if len(candidates) == 1:
                    car = candidates[0]
            if car is None:
                return
            if visit:
                car['exit_visit'] = visit
            if plate and not car['plate']:
                car['plate'] = plate
            if stage != 'exited' and car['state'] in ('parked', 'toSlot'):
                self._leave(car, now)
            if stage == 'exited' and car['state'] != 'gone':
                car['state'] = 'gone'
                car['gone_at'] = now
            car['updated'] = now

    def observe_parking(self, before, after, now):
        """Move the queued entry car into a newly occupied bay and send a freed car out."""
        if not isinstance(before, dict) or not isinstance(after, dict):
            return
        with self._lock:
            for slot in self.slots:
                old = before.get(slot)
                new = after.get(slot)
                if old is True and new is False:
                    self._slot_freed(slot, now)
                elif old is not True and new is True:
                    self._slot_taken(slot, now)

    def _pending_entry(self):
        cars = [c for c in self.cars if c['origin'] == 'entry' and not c['slot']
                and c['state'] == 'enter']
        cars.sort(key=lambda c: c['created'])
        return cars

    def _slot_taken(self, slot, now):
        if any(c['slot'] == slot and c['state'] != 'gone' for c in self.cars):
            return
        pending = self._pending_entry()
        car = pending[0] if pending else self._new(
            now, 'entry', state='enter', entered=True)
        car['slot'] = slot
        car['state'] = 'toSlot'
        car['move_started'] = now
        car['updated'] = now

    def _slot_freed(self, slot, now):
        at_slot = [car for car in reversed(self.cars) if car['slot'] == slot]
        car = next((c for c in at_slot if c['state'] in ('parked', 'toSlot')), None)
        if car is not None:
            self._leave(car, now)
            return
        car = next((c for c in at_slot if c['state'] == 'toExit'), None)
        if car is not None:
            # The exit reader may already have marked this car as leaving before the
            # bay sensor reported free. That free report confirms it; do not spawn
            # a second, anonymous car on the same exit route.
            car['updated'] = now
            return
        if any(c['state'] == 'gone' for c in at_slot):
            # The bay's car already completed its exit; a late free report is not a new car.
            return
        car = self._new(now, 'unknown', state='parked', slot=slot, entered=True)
        self._leave(car, now)

    def _leave(self, car, now):
        if car['state'] != 'gone':
            car['state'] = 'toExit'
            car['move_started'] = now
            car['updated'] = now

    def observe_photo(self, visit, plate, srgb, now, source='entry'):
        """Attach a locally sampled #RRGGBB colour to the matching entry/exit car."""
        color = clean_srgb(srgb)
        if not color:
            return
        with self._lock:
            car = None
            if visit:
                car = (self._find_visit(visit) if source == 'entry'
                       else self._find_visit(visit, 'exit_visit'))
                if car is None:
                    car = (self._find_visit(visit, 'exit_visit') if source == 'entry'
                           else self._find_visit(visit))
            if car is None:
                car = self._find_plate(plate)
            if car is not None:
                # Keep the first usable entry colour; an exit frame may only replace grey.
                if source == 'entry' or not car['srgb'] or car['srgb'] == DEFAULT_SRGB:
                    car['srgb'] = color
                car['updated'] = now

    def snapshot(self, now):
        with self._lock:
            live = []
            for car in self.cars:
                if car['state'] == 'gone':
                    if now - car['gone_at'] >= GONE_KEEP_SECONDS:
                        continue
                elif (car['state'] == 'enter' and now - car['created'] >= PENDING_ENTRY_TIMEOUT):
                    continue
                elif (car['state'] == 'toSlot' and car['move_started'] is not None
                      and now - car['move_started'] >= TO_SLOT_SETTLE_SECONDS):
                    car['state'] = 'parked'
                live.append({
                    'id': car['id'],
                    'plate': car['plate'],
                    'srgb': car['srgb'] or DEFAULT_SRGB,
                    'state': car['state'],
                    'slot': car['slot'],
                })
            self.cars[:] = [c for c in self.cars if c['id'] in {v['id'] for v in live}]
            return live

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

# 说明：闸机“已放行”才显示抬杆，不把它等同于舵机实际到位。
def gate_open_flags(dashboards):
    """把入口/出口 Dashboard 映射成网页 3D 沙盘使用的闸机布尔状态（已放行=抬杆）。"""
    return {name: model.gate == '已放行' for name, model in dashboards.items()}

from pathlib import Path
PAGE = r'''<!doctype html><html lang="zh-CN"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<link rel="icon" href="data:,"><title>智能停车 · 在线停车服务 V6.5</title>
<style>
:root{--ink:#142b37;--muted:#586f79;--brand:#007666;--light:#e5f6f1;--line:#dee9e9;--red:#bd403e;--blue:#3367a7;--amber:#aa6014;--nav:66px}
*{box-sizing:border-box}body{margin:0;background:#f2f6f6;color:var(--ink);font:15px/1.55 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}
.site-head{background:#fff;position:sticky;top:0;z-index:30;border-bottom:1px solid var(--line)}
.head-inner{max-width:1080px;margin:auto;padding:9px 18px;display:flex;align-items:center;gap:16px;position:relative}
.brand,.row,.between,.lights,.pair,.metric{display:flex;align-items:center;gap:9px}.between,.lights{justify-content:space-between}
.brand{font-weight:730;font-size:17px;line-height:1.3;flex:none}.brand small{display:block;font-size:11px;font-weight:500;color:var(--muted);letter-spacing:.5px}
.logo{background:var(--brand);color:white;display:grid;place-items:center;width:34px;height:34px;border-radius:10px;font:bold 24px Arial;box-shadow:inset 0 0 0 3px #10a58f}
main{max-width:920px;margin:auto;padding:18px 16px 38px}section{display:none}section.on{display:block}
.site-nav{display:flex;align-items:center;gap:2px;order:1;flex:1}
.nav-group{position:relative}
.nav-link,.nav-top{background:none;color:var(--ink);min-height:38px;padding:8px 12px;border-radius:9px;font-size:14px;font-weight:600;white-space:nowrap;cursor:pointer}
.nav-top:after{content:"▾";font-size:10px;margin-left:4px;color:var(--muted)}
.nav-link:hover,.nav-top:hover,.nav-group.open>.nav-top,.nav-group.current>.nav-top{background:#f0f7f5;color:var(--brand)}
.nav-link.on,.nav-group.current>.nav-link{color:var(--brand);background:var(--light)}
.nav-menu{position:absolute;left:0;top:100%;display:none;min-width:196px;z-index:40;padding:6px;background:#fff;border:1px solid var(--line);border-radius:12px;box-shadow:0 16px 36px rgba(20,43,55,.15)}
.nav-group.open>.nav-menu{display:block}
.nav-menu button{display:block;width:100%;min-height:38px;padding:8px 11px;border-radius:8px;background:none;color:var(--ink);text-align:left;font-size:13.5px;font-weight:500;white-space:nowrap}
.nav-menu button:hover{background:#f0f7f5;color:var(--brand)}
.nav-menu button.on{background:var(--light);color:var(--brand);font-weight:700}
#mqtt{order:2}
.menu-toggle{display:none;order:3;background:#f2f7f6;color:var(--brand);border:1px solid var(--line);min-height:36px;padding:7px 11px;border-radius:10px;font-size:13px;font-weight:600}
h1,h2,h3,p{margin:0}h1{font-size:24px;letter-spacing:.25px;margin:3px 0 14px}h2{font-size:17px}h3{font-size:15px}
small,.sub{font-size:12px;color:var(--muted)}.sub{margin-top:6px}.num{font:bold 24px/1.35 -apple-system,sans-serif}.error{color:var(--red)!important}
.card{background:white;border-radius:17px;padding:15px;margin-bottom:13px;border:1px solid #e1eaea;box-shadow:0 2px 4px #26484e04;overflow-wrap:anywhere}
.hero{color:white;background:radial-gradient(circle at 96% 8%,#157c71,transparent 55%),linear-gradient(130deg,#103543,#055850);border:0;padding:18px 20px}
.hero small{color:#c2e0dc}.hero strong{font-size:45px;line-height:1.2}.hero .row{align-items:baseline}
#ring{width:92px;height:92px;border-radius:50%;background:conic-gradient(#7aebc7 var(--pct,0%),#ffffff24 0);display:grid;place-items:center}
#ring div{display:grid;place-content:center;text-align:center;width:79px;height:79px;border-radius:50%;background:#126156}#ring b{font-size:21px}
.lights{padding-top:12px;border-top:1px solid var(--line);margin-top:13px;font-size:12px;gap:3px;flex-wrap:wrap;color:var(--muted)}
.dot:before{content:"";display:inline-block;width:7px;height:7px;background:#99a8af;border-radius:50%;margin-right:5px;vertical-align:2px}
.dot.good:before{background:#42db9f}.dot.bad:before{background:#ff7978}
.pill,.tag{font-size:12px;padding:4px 9px;background:var(--light);color:var(--brand);border-radius:8px;display:inline-block;font-weight:600}
.bad.pill{color:var(--red);background:#ffedec}
button,input,select,textarea{font:inherit;border-radius:10px;-webkit-tap-highlight-color:transparent}
button{border:none;background:var(--brand);color:white;min-height:42px;padding:9px 13px;font-weight:600;cursor:pointer;line-height:1.35}
button:active{filter:brightness(.92)}button:disabled{opacity:.48;cursor:default}
button.soft{color:var(--brand);background:var(--light)}button.link{background:none;color:var(--brand);padding:4px;min-height:32px;font-size:13px}
button.danger{background:#fff0ed;color:var(--red)}input,select,textarea{font-size:16px;min-width:0;width:100%;padding:10px;border:1px solid #ccdada;color:inherit;background:#fafcfc;accent-color:var(--brand)}
input[type=range]{padding:0;margin:12px 0;height:25px}textarea{resize:vertical;margin:9px 0 0}
.row input,.row select{flex:1}.pair>*{flex:1;min-width:0}.mt{margin-top:11px}.pair{align-items:stretch}
.views{display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-top:8px}.cam{border-radius:11px;aspect-ratio:4/3;position:relative;overflow:hidden;background:#183641;display:grid;place-items:center;color:#bccecf;font-size:12px}
.cam img{position:absolute;width:100%;height:100%;object-fit:contain}.cam span{position:absolute;top:7px;left:7px;z-index:1;background:#102831c9;color:white;padding:1px 7px;border-radius:6px}
.cam time{position:absolute;bottom:3px;right:6px;color:white;font-size:11px;text-shadow:0 1px 3px black}
.plate{font-weight:700;letter-spacing:.3px;font-size:15px}.clip{overflow:hidden;white-space:nowrap;text-overflow:ellipsis}
.grid{display:grid;grid-template-columns:repeat(5,1fr);gap:6px}.space{text-align:center;padding:9px 0;background:#edf1f3;color:#5e7383;font-weight:700;border-radius:8px;font-size:14px}
.space.f{background:#dbf6eb;color:#07634c}.space.o{background:#ffebe8;color:#ae3737}.space.pick{outline:2px solid #eda646;outline-offset:-2px}
.space small{display:block;color:inherit;font-weight:400;font-size:11px}.road{line-height:20px;color:#92a6af;font-size:10px;text-align:center;letter-spacing:4px}
.item{display:flex;justify-content:space-between;align-items:center;gap:8px;padding:11px 0;border-bottom:1px solid #edf1f1}.item:last-child{border:0;padding-bottom:0}
.kv{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin:10px 0}.kv>div,.pad{padding:11px;background:#f4f8f8;border-radius:10px}
.kv b{display:block;font-size:18px}.pad{margin-top:10px}.status{font-size:14px;color:var(--brand);margin-top:8px;white-space:pre-line}
.bar{height:7px;border-radius:9px;background:#e3eeee;overflow:hidden;margin-top:5px}.bar i{height:100%;display:block;background:#12a993;transition:width .25s}
table{width:100%;border-collapse:collapse;font-size:12px;text-align:center}th,td{padding:8px 2px;border-bottom:1px solid #eaf0f0}th{color:var(--muted);font-weight:500}
.chart{display:flex;gap:5px;margin:12px 0 4px}.group{flex:1;text-align:center;font-size:11px;color:var(--muted)}.bars{display:flex;height:95px;align-items:end;gap:2px;justify-content:center;border-bottom:1px solid var(--line)}
.bars i{width:28%;border-radius:3px 3px 0 0}.legend{display:flex;justify-content:space-between;font-size:12px;margin-top:10px}.legend b{display:block;font-size:21px}
summary{cursor:pointer}details{padding:10px 0;border-bottom:1px solid var(--line)}details:last-child{border:0}
#modal{position:fixed;inset:0;z-index:10;background:#0c222bee;display:grid;place-items:center;padding:14px;color:white}#modal img{width:min(95vw,600px);max-height:76vh;object-fit:contain}
#modal button{position:absolute;right:16px;top:18px}#modal div{text-align:center}
[hidden]{display:none!important}.empty{text-align:center;font-size:13px;color:var(--muted);padding:16px 0 5px}
#toast{position:fixed;bottom:24px;left:50%;transform:translateX(-50%);width:max-content;max-width:90%;background:#183641;color:#fff;border-radius:12px;padding:10px 14px;z-index:60;font-size:14px;pointer-events:none}
#offline{padding:6px;text-align:center;font-size:12px;color:var(--red);background:#fff0ed}
.quick-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin:14px 0}
body:not(.is-admin) .quick-grid{grid-template-columns:repeat(2,minmax(0,1fr))}
.quick{display:flex;flex-direction:column;align-items:flex-start;gap:3px;min-height:76px;padding:13px 14px;border:1px solid var(--line);border-radius:14px;background:#fff;color:var(--ink);text-align:left;box-shadow:0 2px 5px rgba(20,43,55,.04);font-weight:600}
.quick b{font-size:14px}.quick small{font-size:11.5px;color:var(--muted);font-weight:400}
.quick:hover{border-color:#a8d6cc;background:#f8fcfb}
.stage-legend{flex-wrap:wrap;gap:6px 12px}
.subtabs{display:flex;gap:6px;overflow-x:auto;padding:3px;margin:0 0 14px;background:#eaf1f0;border-radius:12px;scrollbar-width:none}
.subtabs::-webkit-scrollbar{display:none}
.subtabs button{flex:0 0 auto;min-height:36px;padding:7px 12px;border-radius:9px;background:none;color:var(--muted);font-size:13px;font-weight:600;white-space:nowrap}
.subtabs button.on{background:#fff;color:var(--brand);box-shadow:0 2px 8px rgba(20,43,55,.09)}
.device-panel{display:none}.device-panel.on{display:block}
.site-foot{border-top:1px solid var(--line);background:#fff;color:var(--muted);font-size:12px}
.auth-mask{position:fixed;inset:0;z-index:70;background:rgba(12,34,43,.55);display:grid;place-items:center;padding:16px}
.auth-card{width:min(100%,360px);background:#fff;border-radius:16px;padding:18px;box-shadow:0 24px 60px rgba(9,25,31,.35)}
.auth-card h2{margin:0 0 6px;font-size:18px;color:var(--ink)}
.auth-card p{margin:0 0 12px;font-size:12.5px;line-height:1.65;color:var(--muted)}
.auth-card input{margin:2px 0 10px}
.auth-card .pair{justify-content:flex-end}
#adminEntry,#adminLogout{margin-left:auto}
.foot-inner{max-width:920px;margin:auto;padding:16px;display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap}
.page-intro{font-size:13px;color:var(--muted);margin:-6px 0 14px}
@media(min-width:901px){
  .nav-group:hover>.nav-menu{display:block}
}
@media(max-width:900px){
  .head-inner{padding:9px 14px;gap:10px}
  .site-nav{display:none;order:3;position:absolute;left:0;right:0;top:100%;max-height:calc(100vh - 58px);overflow:auto;background:#fff;border-bottom:1px solid var(--line);box-shadow:0 18px 34px rgba(20,43,55,.16);padding:6px 14px 14px}
  .site-nav.open{display:block}
  .site-nav .nav-group{display:block;border-bottom:1px solid var(--line)}
  .site-nav .nav-group:last-child{border-bottom:0}
  .site-nav .nav-link,.site-nav .nav-top{display:block;width:100%;text-align:left;padding:12px 2px;border-radius:0}
  .site-nav .nav-top:after{float:right;margin-top:4px}
  .site-nav .nav-menu{position:static;display:none;min-width:0;border:0;box-shadow:none;border-radius:0;padding:0 0 8px}
  .site-nav .nav-group.open>.nav-menu{display:block}
  .site-nav .nav-menu button{padding:10px 14px}
  #mqtt{display:none}
  .menu-toggle{display:inline-flex;align-items:center;margin-left:auto}
  main{padding:14px 12px 30px}
  .quick-grid{grid-template-columns:repeat(2,minmax(0,1fr))}
}
@media(max-width:360px){
  main{padding-left:9px;padding-right:9px}.card{padding:12px}button{font-size:14px;padding:8px}.lights{font-size:11px}
  #ring{width:81px;height:81px}#ring div{width:69px;height:69px}.space{font-size:13px}
  .brand small{display:none}.site-head .logo{width:31px;height:31px;font-size:21px}
}

__SANDBOX_CSS__
</style></head><body>
<header class="site-head">
<div class="head-inner">
<div class="brand"><span class="logo">P</span><div>智能停车<small>在线停车服务</small></div></div>
<button class="menu-toggle" id="menuToggle" type="button" aria-controls="siteNav" aria-expanded="false">菜单</button>
<nav class="site-nav" id="siteNav" aria-label="主导航">
<div class="nav-group"><button class="nav-link on" data-go="home" type="button">首页</button></div>
<div class="nav-group"><button class="nav-top" type="button" aria-expanded="false">停车服务</button><div class="nav-menu">
<button data-go="query" type="button">查我的车</button>
<button data-go="ai" type="button">AI 车位推荐</button>
</div></div>
<div class="nav-group" id="opsNav" hidden><button class="nav-top" type="button" aria-expanded="false">运营管理</button><div class="nav-menu">
<button data-go="overview" type="button">今日概览</button>
<button data-go="monitor" type="button">出入监控</button>
<button data-go="records" type="button">停车记录</button>
<button data-go="cards" type="button">停车卡与余额</button>
<button data-go="members" type="button">会员车辆</button>
<button data-go="devices" type="button">设备调试</button>
<button data-go="sim" type="button">区域模拟</button>
</div></div>
<button id="adminEntry" class="nav-link" type="button">管理员入口</button>
<button id="adminLogout" class="nav-link" type="button" hidden>退出管理</button>
</nav>
<span id="mqtt" class="pill dot" role="status">系统检查中</span>
</div>
<div id="offline" hidden>服务连接中断，正在重新连接</div>
</header>
<main>
<section id="home" class="on">
<div class="hero card"><div class="between"><div>剩余车位<div class="row"><strong id="free">—</strong><span id="total">/ —</span></div><small id="occupied">正在获取车位信息</small></div>
<div id="ring"><div><b id="rate">—</b><small>占用率</small></div></div></div></div>
<div class="quick-grid">
<button class="quick" data-go="query" type="button"><b>查我的车</b><small>在场状态 · 停车费用</small></button>
<button class="quick" data-go="ai" type="button"><b>AI 车位推荐</b><small>实时空闲车位</small></button>
<button class="quick" data-go="cards" data-admin-only type="button" hidden><b>停车卡</b><small>余额查询 · 在线充值</small></button>
<button class="quick" data-go="records" data-admin-only type="button" hidden><b>停车记录</b><small>最近进出记录</small></button>
</div>
<div class="card"><div class="between"><h2>实时车位</h2><small id="updated"></small></div>
__SANDBOX_HTML__
<div class="between mt stage-legend"><small>绿 空闲　红 占用　灰 未知　黄框 推荐</small><button data-go="ai" class="link" id="suggest">AI 推荐 →</button></div>
<div class="sub" id="sandboxNote">正在同步车位数据…</div></div>
</section>
<section id="monitor"><h1>出入监控</h1>
<div class="card" id="gateOps"><div class="between"><h2>道闸应急控制</h2><span class="pill">管理员 · 强制</span></div>
<p class="sub">仅在闸杆未自动复位或现场需要人工放行时使用。强制动作会忽略测距保护；按落杆前必须确认闸杆下及周围没有车辆、没有人员。下方回执是舵机指令状态，不是闸杆实际位置，请目视确认。</p>
<div class="pair mt"><button class="soft" type="button" data-gate="entry" data-move="open">入口抬杆</button><button class="danger" type="button" data-gate="entry" data-move="close">入口落杆</button></div>
<div class="pair mt"><button class="soft" type="button" data-gate="exit" data-move="open">出口抬杆</button><button class="danger" type="button" data-gate="exit" data-move="close">出口落杆</button></div>
<div class="sub mt">最近回执：入口 <b id="gate-entry">暂无</b> · 出口 <b id="gate-exit">暂无</b></div>
<div class="status" id="gateNote" role="status"></div></div>
<div class="card"><div class="between"><h2>出入口画面</h2><button class="link" id="monitorToggle">暂停画面</button></div>
<div class="views" id="views"></div><p class="sub">点击画面可放大，监控不影响车辆正常通行。</p></div>
</section>
<section id="query" aria-label="手机查询停车记录"><h1>查我的车</h1><div class="card">
<form id="search" class="row"><input id="plate" maxlength="12" placeholder="输入完整车牌，如京A88888" aria-label="车牌" required><button>查询</button></form><div class="sub" id="rule"></div></div><div id="result"></div></section>
<section id="ai"><h1>AI 车位推荐</h1>
<p class="page-intro">根据现场车位状态，综合距离、占用率、变化趋势和待引导车辆，推荐当前更合适的车位。</p>
<div class="card" id="advice"></div></section>
<section id="sim"><h1>区域模拟</h1>
<p class="page-intro">用于比较推荐算法的分配效果，模拟过程不会改变现场车位数据。</p>
<div class="card"><div class="between"><h2>20 区域入场模拟</h2><button id="re" class="soft">换一组</button></div><p class="sub">模拟连续 12 辆车入场，与只选最近区域的策略比较。</p></div><div id="simResult"></div></section>
<section id="devices"><h1>设备调试</h1>
<p class="page-intro">现场维护和模型联调入口，正常通行由入口端和出口端自动完成。</p>
<div class="subtabs" id="deviceTabs" role="tablist" aria-label="设备分类">
<button class="on" type="button" role="tab" aria-selected="true" data-device-tab="system">系统状态</button>
<button type="button" role="tab" aria-selected="false" data-device-tab="gate">出入口设备</button>
<button type="button" role="tab" aria-selected="false" data-device-tab="camera">摄像头</button>
<button type="button" role="tab" aria-selected="false" data-device-tab="control">道闸与读卡</button>
<button type="button" role="tab" aria-selected="false" data-device-tab="sensing">测距与车位</button>
<button type="button" role="tab" aria-selected="false" data-device-tab="audio">语音播报</button>
</div>
<div class="device-panel on" data-device-panel="system">
<div class="card" id="systemCard"><div class="between"><h2>系统连接</h2><span id="mqttDetail" class="pill dot">MQTT 检查中</span></div>
<div class="lights" id="lights">正在检查设备</div>
<p class="sub">MQTT 用于管理端与入口、出口和车位检测端的实时通信。</p>
<p class="sub">系统版本 V6.5</p></div>
</div>
<div class="device-panel" data-device-panel="gate">
<div class="card"><div class="between"><h2>出入口设备</h2><span class="pill" id="mode">未进入</span></div>
<div class="row mt"><select id="device" aria-label="选择设备"><option value="entry">入口端</option><option value="exit">出口端</option></select>
<button id="start" data-act="start">进入调试</button><button hidden id="end" data-act="end" class="danger">结束调试</button></div>
<div id="notice" class="status" role="status">清空识别区后进入调试</div><p class="sub">调试期间该端暂停停车。30 秒无操作自动恢复，连续采集最多 30 秒。退出前请确认已落杆。</p></div>
</div>
<div class="device-panel" data-device-panel="camera">
<div class="card"><div class="between"><h2>摄像头</h2><button id="previewBtn" class="link stream" data-stream="frame">打开预览</button></div>
<div class="cam mt" id="previewBox" hidden><img id="preview" alt="最近一次拍摄"><time id="photoTime"></time></div>
<div class="pair mt"><button data-act="frame" class="soft">拍一张</button><button data-act="ocr">识别车牌</button></div>
<div id="ocr" class="status"></div><p class="sub">识别将现场画面发送至百度 OCR，不登记、不放行。</p></div>
</div>
<div class="device-panel" data-device-panel="control">
<div class="card"><div class="between"><h2>舵机 · P23</h2><b id="degrees">60°</b></div>
<input aria-label="舵机角度" type="range" min="60" max="160" value="60" id="angle">
<div class="pair"><button class="soft" data-act="close">落杆 60°</button><button data-act="angle">发送角度</button><button class="soft" data-act="open">抬杆 160°</button></div>
<div class="status" id="motor"></div><p class="sub">只用于模型，须测距有效且 ≥ 10 cm。指令回执不代表实际到位。</p></div>
<div class="card"><div class="between"><h2>RFID 读卡</h2><button class="link" id="clearCards">清空历史</button></div>
<div class="pair mt"><button class="soft" data-act="read">读取一次</button><button data-stream="poll_card" class="stream">连续读卡</button></div>
<div id="rfidCards" class="empty">尚未读卡</div><div class="sub">只读卡号，不触发放行。最近 20 次保存在当前页面。</div></div>
</div>
<div class="device-panel" data-device-panel="sensing">
<div class="card"><div class="between"><h2>超声波测距</h2><b class="num" id="cm">—</b></div><div class="bar"><i id="progress" style="width:0"></i></div>
<div class="between mt"><small>0–100 cm · 近距离显示红色</small><button class="soft stream" data-stream="status">实时测距</button></div></div>
<div class="card"><h2>ESP32 · 十路车位检测</h2><div class="sub" id="sensorTime"></div><div id="sensors" class="mt"></div><div class="sub">按 A1–B5 查看每路传感器的上报值。未知不计为空闲。</div></div>
</div>
<div class="device-panel" data-device-panel="audio">
<div class="card"><h2>语音播报</h2><textarea id="sentence" maxlength="80" rows="2" placeholder="输入播报内容">欢迎光临智能停车场</textarea>
<div class="between"><span>合成音量</span><b id="volText">—</b></div><input type="range" min="0" max="15" id="volume" aria-label="音量">
<div class="pair"><button id="saveVol" class="soft">保存音量</button><button id="speak">立即播报</button></div><div class="status" id="audio"></div><p class="sub">由现场音箱播放。文字发送至百度语音服务，需要联网。</p></div>
</div>
</section>
<section id="overview"><h1>今日概览</h1>
<div class="card"><div class="between"><h2>今日停车数据</h2><small id="date"></small></div><div id="stats"></div></div></section>
<section id="cards"><h1>停车卡与余额</h1>
<div class="card"><div class="between"><h2>停车卡</h2><button id="refreshWallet" class="soft">刷新余额</button></div>
<p class="sub">绑卡步骤：① 车辆在识别区时，把卡贴近入口或出口读卡器；也可到“运营管理 → 设备调试”里读卡。② 回到本页点“最近读卡”，卡号会自动填入。③ 核对车牌后点“绑定车牌”。普通车一卡一车，绑定后在线出入口几秒内自动同步，出场自动扣费。</p>
<div class="row"><input id="uid" aria-label="十进制卡号" maxlength="10" inputmode="numeric" placeholder="十进制卡号"><button class="soft" id="useUid" title="填入最近一次在入口/出口刷到的卡号">最近读卡</button></div>
<div class="status" id="cardInfo"></div>
<div class="row"><input id="pairPlate" aria-label="绑定车牌" maxlength="12" placeholder="完整车牌，如 京A88888"><button id="bindCard">绑定车牌</button></div>
<div class="row mt"><input id="amount" aria-label="充值金额" inputmode="decimal" placeholder="充值金额（元）"><button id="recharge">确认充值</button></div>
<div class="status" id="walletNote" role="status"></div><div id="pairs"></div>
<details><summary>最近 30 笔收支</summary><div id="ledger"></div></details></div></section>
<section id="members"><h1>会员车辆</h1>
<div class="card"><div class="between"><h2>会员车牌</h2><small id="count"></small></div>
<form class="row mt" id="memberForm"><input id="memberPlate" aria-label="添加会员车牌" maxlength="12" placeholder="京A88888" required><button>添加</button></form>
<p class="sub">会员免费并免刷卡，变更会同步至在线的出入口。</p><div class="status" id="memberNote"></div><div id="memberList"></div></div></section>
<section id="records"><h1>停车记录</h1>
<div class="card"><div class="between"><h2>在场车辆修正</h2><button id="clearPresent" class="danger" type="button">清除全部在场车辆</button></div>
<p class="sub">用于清理传感器异常留下的幽灵车辆：把当前所有“在场”记录标记为“已出场”，不扣款，不删除历史记录、抓拍、停车卡绑定、余额或会员。3D 车辆、引导和推荐缓存会同步清空，但不会改变车位传感器占用。真实在场车辆也会被结束行程，请先确认现场没有真实在场车辆。</p></div>
<div class="card"><div class="between"><h2>演示重置</h2><button id="clearRecords" class="danger" type="button">清空车辆记录</button></div>
<p class="sub">清空全部车辆出入库记录、今日通行统计和抓拍；停车卡绑定、卡余额与会员名单保留。请先移走模型车辆，避免清空后继续产生记录。</p></div>
<div class="card"><div class="between"><h2>最近通行</h2><small>最近 4 条</small></div><div id="recent"></div></div>
<div class="card"><h2>历史记录</h2><form class="row mt" id="filter"><input type="search" id="key" maxlength="12" placeholder="车牌或部分号码" aria-label="筛选进出记录"><button>筛选</button></form>
<p class="sub">保留最近 30 条记录，点开可查看刷卡、费用及抓拍，或删除单条记录。</p><div id="history"></div></div>
</section>
</main><div id="toast" hidden role="status"></div>
<footer class="site-foot"><div class="foot-inner"><span>智能停车 · 在线停车服务</span><span>V6.5 · 数据实时同步</span></div></footer>
<div id="modal" hidden role="dialog" aria-label="查看照片"><button id="dismiss">关闭</button><div><img id="zoom" alt="放大查看"><p id="caption"></p></div></div>
<div id="adminModal" class="auth-mask" hidden role="dialog" aria-modal="true" aria-labelledby="adminTitle">
<form id="adminForm" class="auth-card">
<h2 id="adminTitle">管理员登录</h2>
<p>车位、3D 沙盘和 AI 推荐无需登录即可查看。管理员登录后可查看运营管理、停车记录、停车卡与会员数据。</p>
<input id="adminPassword" type="password" maxlength="64" autocomplete="current-password" placeholder="管理员口令" aria-label="管理员口令" required>
<div class="pair"><button id="adminCancel" class="soft" type="button">取消</button><button id="adminSubmit" type="submit">登录</button></div>
<div id="adminNote" class="status" role="status"></div>
</form>
</div>
<script src="/three.min.js"></script>
<script>
__SANDBOX_JS__
</script>
<script>
'use strict';
const $=s=>document.querySelector(s),all=s=>[...document.querySelectorAll(s)],el=id=>document.getElementById(id);
const text=(id,v)=>el(id).textContent=v,html=(id,v)=>el(id).innerHTML=v;
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const notice=(id,v,bad=false)=>{text(id,v);el(id).classList.toggle('error',bad)};
const now=()=>new Date().toTimeString().slice(0,8);
const empty=v=>`<div class="empty">${esc(v)}</div>`;
const names={entry:'入口',exit:'出口',parking:'检测'};
function setSystemStatus(online){
 text('mqtt',online?'系统正常':'系统异常');
 el('mqtt').className='pill dot '+(online?'good':'bad');
 el('mqtt').title='MQTT '+(online?'已连接':'未连接');
 if(el('mqttDetail')){
  text('mqttDetail','MQTT '+(online?'已连接':'未连接'));
  el('mqttDetail').className='pill dot '+(online?'good':'bad');
 }
}
let tab='home',state=null,monitor=true,stream='',busy=false,until=0,searchTimer,volumeInit=false,streamUntil=0,watching=false;
let roleAdmin=null,pendingAdminTab='overview',loginBusy=false;
let roleEpoch=0;
const ADMIN_TABS=new Set(['overview','monitor','devices','sim','cards','members','records']);
const wait=ms=>new Promise(done=>setTimeout(done,ms));
async function api(url,body,timeout=5000){
 const c=new AbortController(),timer=setTimeout(()=>c.abort(),timeout);
 try{
  const r=await fetch(url,{cache:'no-store',signal:c.signal,...(body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{})});
  const d=await r.json();
  if(!r.ok||d.error)throw Error(d.error||'请求失败');return d;
 }catch(e){if(e.name=='AbortError')throw Error('响应超时，请核对现场状态');throw e}
 finally{clearTimeout(timer)}
}
function get(url){return api(url)}
function zoom(url,label){
 el('zoom').src=url;text('caption',label);el('modal').hidden=false;
}
el('modal').onclick=()=>{el('modal').hidden=true;el('zoom').removeAttribute('src')};
document.onkeydown=e=>{if(e.key==='Escape')el('dismiss').click()};
html('views',['entry','exit'].map(k=>`<div><div class="cam" id="cam-${k}"><span>${names[k]}</span><small style="color:#bed2d5" id="hint-${k}">等待画面</small><img id="img-${k}" alt="${names[k]}画面" hidden><time id="time-${k}"></time></div><div class="clip mt plate" id="last-${k}">暂无识别</div><small id="at-${k}"></small></div>`).join(''));
for(const k of ['entry','exit'])el('cam-'+k).onclick=()=>{if(!el('img-'+k).hidden)zoom(el('img-'+k).src,names[k]+' · '+el('time-'+k).textContent)};
function hideCam(k,reason){el('img-'+k).hidden=true;text('hint-'+k,reason);text('time-'+k,'')}
el('monitorToggle').onclick=()=>{monitor=!monitor;text('monitorToggle',monitor?'暂停画面':'恢复画面');if(!monitor)for(const k of ['entry','exit'])hideCam(k,'暂停画面')};
async function watch(){
 let index=0;
 while(true){
  if(tab==='monitor'&&monitor&&!document.hidden&&!busy&&state?.mqtt&&el('modal').hidden){
   const k=['entry','exit'][index++%2];
   if(state.nodes?.[k]){
    watching=true;
    try{
     const d=await api('/api/demo',{target:k,action:'watch'},15000);
     if(d.image&&monitor&&tab==='monitor'&&state?.mqtt&&state.nodes[k]){
      const img=el('img-'+k);img.src='data:image/jpeg;base64,'+d.image;img.hidden=false;text('hint-'+k,'');text('time-'+k,now())
     }
    }catch(e){hideCam(k,e.message.includes('摄像头')?'相机无画面':'暂未收到画面')}
    finally{watching=false}
   }
  }
  await wait(600)
 }
}
function slots(lot,detail=false){
 return lot.slots.map((s,i)=>(i===5?'</div><div class="road">→　→　→</div><div class="grid">':i===0?'<div class="grid">':'')+
 `<div class="space ${s.v===false?'f':s.v===true?'o':''} ${!detail&&lot.recommend.slot===s.id?'pick':''}">${esc(s.id)}<small>${s.v==null?'未知':s.v?'占用':'空闲'}</small></div>`).join('')+'</div>'
}
function render(d,applySessionRole=true){
 const lot=d.lot,link=d.nodes||{},online=d.mqtt===true;
 if(applySessionRole)applyRole(d.admin===true);
 setSystemStatus(online);
 ['entry','exit'].forEach(k=>{const g=(lot.activity||{})[k]?.gate||'';text('gate-'+k,({'抬杆指令已执行':'已抬杆（指令回执）','落杆指令已执行':'已落杆（指令回执）','闸杆动作中':'动作中','距离变化，动作取消':'动作取消'})[g]||g||'暂无回执')});
 html('lights',Object.keys(names).map(k=>`<span class="dot ${online&&link[k]?'good':'bad'}">${k==='parking'?'车位检测':names[k]+'设备'} ${online&&link[k]?'在线':'离线'}</span>`).join(''));
 const valid=lot.online&&lot.occupied+lot.free===lot.total&&lot.total>0;
 const rate=valid?Math.round(100*lot.occupied/lot.total):null;
 text('rate',valid?rate+'%':'—');el('ring').style.setProperty('--pct',(rate||0)+'%');
 text('free',lot.online?lot.free:'—');text('total','/ '+lot.total+' 个车位');
 text('occupied',lot.online?'已占用 '+lot.occupied+' 个'+(valid?'':' · 部分未知'):'检测数据不可用');
 text('updated',d.time||'');html('sensors',slots(lot,true));
 if(window.ParkingSandbox){
  try{
   window.ParkingSandbox.updateLot(lot);
   text('sandboxNote',lot.online?'拖动查看车位分布，滚轮或双指缩放；点击右上角准星恢复俯视。':'车位检测离线，车位状态暂不可用。')
  }catch(err){text('sandboxNote','3D 沙盘更新失败，请刷新页面')}
 }else text('sandboxNote','3D 组件未就绪，请刷新页面或更换支持 WebGL 的浏览器');
 text('sensorTime',lot.online?'快照更新于 '+lot.age+' 秒前':'未收到有效快照');
 text('suggest','AI 推荐 '+(lot.recommend.slot||'')+' →');
 for(const k of ['entry','exit']){
  const latest=d.recent?.[k];text('last-'+k,latest?.plate||'暂无识别');text('at-'+k,latest?'最近识别 '+latest.time:'');
  if(!online||!link[k])hideCam(k,'设备离线')
 }
 html('recent',!d.storage?empty('存储不可用'):d.rows?.length?d.rows.map(r=>`<div class="item"><div><b>${esc(r.plate)}</b> <span class="tag">${r.exit?'出场':'入场'}</span></div><small>${esc(r.exit||r.entry)}</small></div>`).join(''):empty('暂无进出记录'));
 text('rule',lot.rule);
 const r=lot.recommend;
 html('advice',`<div class="between"><h2>${r.slot?'优先前往 '+esc(r.slot):esc(r.reason)}</h2><span class="pill">现场数据</span></div>${r.slot?'<div class="sub">'+esc(r.reason)+'</div>':''}<div class="mt">${slots(lot)}</div>`+
 (r.slot?`<table class="mt"><tr><th>区域</th><th>空位</th><th>距离</th><th>5 分钟后</th><th>代价</th></tr>${r.ranking.map(z=>`<tr><td>${esc(z.zone)}</td><td>${z.free}/${z.capacity}</td><td>${z.distance} m</td><td>${z.predicted_free}</td><td>${z.cost}</td></tr>`).join('')}</table><p class="sub">距离 35% · 占用率 30% · 停满趋势 20% · 已引导车辆 15%。代价越小越优先，入口屏仍按编号提示空位。</p>`:''));
 const latestCard=d.latest_card;
 if(latestCard&&latestCard.uid&&(!cardLog.length||cardLog[0].uid!==latestCard.uid||cardLog[0].time!==latestCard.time)){
  cardLog.unshift({uid:latestCard.uid,time:latestCard.time||now(),target:latestCard.target||'entry',plate:latestCard.plate||''});
  cardLog.length=Math.min(cardLog.length,20);drawCards()
 }
 if(d.audio&&!volumeInit){el('volume').value=d.audio.volume;el('volume').oninput();volumeInit=true}
 if(d.audio&&d.audio.id&&d.audio.id===speechId)notice('audio',d.audio.message,d.audio.state==='failed')
}
async function refresh(){
 if(!document.hidden){
  const epoch=roleEpoch;
  try{const d=await get('/api/home');state=d;render(d,epoch===roleEpoch);el('offline').hidden=true}
  catch(e){
   state=null;el('offline').hidden=false;setSystemStatus(false);
   for(const k of ['entry','exit'])hideCam(k,'连接中断');
   text('lights','设备状态未知');text('free','—');text('rate','—');text('occupied','数据已过期');text('updated','');
   el('ring').style.setProperty('--pct','0%');for(const id of ['sensors','sensorTime','advice','suggest'])text(id,'数据不可用');text('sandboxNote','服务连接中断，车位数据已过期')
  }
 }
 setTimeout(refresh,600)
}
function cells(pairs){return '<div class="kv">'+pairs.map(([k,v])=>`<div><small>${k}</small><b>${esc(v)}</b></div>`).join('')+'</div>'}
async function query(){
 clearTimeout(searchTimer);const p=el('plate').value.trim();
 if(!p)return;
 try{
  const r=await get('/api/query?plate='+encodeURIComponent(p));
  if(el('plate').value.trim()!==p||tab!=='query')return;
  html('result',`<div class="card"><div class="between"><h2>${esc(r.plate)} ${r.member?'· 会员':''}</h2><span class="pill">${esc(r.status||'无记录')}</span></div>`+
   (r.found?cells([['停车时长',r.duration],['应收金额','¥ '+r.fee],['入场时间',r.entry_time],[r.status==='在场'?'所在车位':'出场时间',r.status==='在场'?(r.actual_slot||'未定位'):r.exit_time]])+esc(r.tip):'<p class="sub">未查到有效的入场记录</p>')+
   (r.recommend?.slot?`<div class="pad">AI 推荐车位：前往 ${esc(r.recommend.slot)} · ${esc(r.recommend.reason)}</div>`:'')+'</div>');
  if(r.status==='在场')searchTimer=setTimeout(query,3000)
  }catch(e){text('result','查询失败，请稍后重试')}
}
el('search').onsubmit=e=>{e.preventDefault();query()};

let seed=1;function sim(){get('/api/sim?seed='+seed).then(d=>{const max=Math.max(...d.zones.map(z=>z.distance));
const z=d.zones.map(x=>`<tr><td>${x.name}</td><td>${x.distance}m</td><td>${x.free}/${x.capacity}<div class="bar"><i style="width:${100-100*x.free/x.capacity}%"></i></div></td><td>${x.rate>0?'+':''}${x.rate}</td></tr>`).join('');
const S=d.smart,N=d.nearest,pk=a=>a.picks.map(p=>`<span class="tag" style="margin:2px">${p.car}→${p.zone}</span>`).join('');
 $('#simResult').innerHTML=`<div class="card"><b>结果对比</b><table><tr><th></th><th>AI推荐</th><th>只找最近</th></tr>
<tr><td>平均距离</td><td>${S.avg_distance}m</td><td>${N.avg_distance}m</td></tr><tr><td>同一区域最多涌入</td><td>${S.max_same_zone}辆</td><td>${N.max_same_zone}辆</td></tr>
<tr><td>${d.horizon}分钟内将停满的区域</td><td>${S.full_soon}个</td><td>${N.full_soon}个</td></tr></table>
<p class="sub">模拟综合考虑距离、拥挤程度和已分配车辆，实际结果随场景变化。</p><div class="sub">AI分配</div>${pk(S)}<div class="sub" style="margin-top:6px">只找最近</div>${pk(N)}</div>
<div class="card"><b>第1辆车的推荐过程：${d.first.zone} 区</b><div class="sub">${d.first.reason}</div><table><tr><th>区域</th><th>距离</th><th>占用</th><th>趋势</th><th>排队</th><th>代价</th></tr>
${d.first.ranking.slice(0,5).map(r=>`<tr><td>${r.zone}</td><td>${r.parts.distance}</td><td>${r.parts.occupancy}</td><td>${r.parts.trend}</td><td>${r.parts.queue}</td><td><b>${r.cost}</b></td></tr>`).join('')}</table></div>
<div class="card"><b>20个区域现状</b><table><tr><th>区域</th><th>距离</th><th>空位/容量</th><th>趋势(辆/分)</th></tr>${z}</table></div>`}).catch(()=>text('simResult','模拟服务暂不可用'))}
$('#re').onclick=()=>{seed++;sim()};
let toastTimer;
function toast(value){
 clearTimeout(toastTimer);text('toast',value);el('toast').hidden=false;
 toastTimer=setTimeout(()=>el('toast').hidden=true,3500)
}
let speechId='',cardLog=[],lastCard='',filter='',streamId=0;
function drawStats(s){
 text('date',s.date);
 const bins=Array.from({length:8},(_,i)=>s.hours.slice(3*i,3*i+3).reduce((a,h)=>[a[0]+h.entry,a[1]+h.exit,a[2]+h.fee],[0,0,0]));
 const colors=['#008475','#3973b6','#cf882b'],tops=[0,1,2].map(k=>Math.max(1,...bins.map(b=>b[k])));
 tops[0]=tops[1]=Math.max(tops[0],tops[1]);
 html('stats',`<div class="legend">${['入场 / 辆','出场 / 辆','应收 / 元'].map((l,k)=>`<div style="color:${colors[k]}">${l}<b>${[s.entry,s.exit,s.fee][k]}</b></div>`).join('')}</div><div class="chart">${bins.map((bin,i)=>`<div class="group"><div class="bars">${bin.map((v,k)=>`<i style="background:${colors[k]};height:${100*v/tops[k]}%"></i>`).join('')}</div>${String(i*3).padStart(2,'0')}</div>`).join('')}</div><p class="sub">每 3 小时一组，车次和金额分别缩放。应收按已出场记录计算，不代表实际收款。</p><details><summary>分时明细</summary><table><tr><th>时段</th><th>入场</th><th>出场</th><th>应收</th></tr>${bins.map((b,i)=>`<tr><td>${i*3}–${i*3+3} 时</td><td>${b[0]}</td><td>${b[1]}</td><td>¥${b[2]}</td></tr>`).join('')}</table></details>`)
}
function members(d){
 text('count',d.plates.length+' 辆');
 html('memberList',d.plates.map(p=>`<div class="item"><b>${esc(p)}</b><button class="danger remove" data-plate="${esc(p)}">删除</button></div>`).join('')||empty('暂无会员'));
 all('.remove').forEach(b=>b.onclick=()=>{if(confirm('确认删除会员 '+b.dataset.plate+'？'))changeMember('delete',b.dataset.plate)})
}
async function changeMember(action,plate){
 try{
  const d=await api('/api/members',{action,plate});members(d);el('memberPlate').value='';notice('memberNote','名单已保存，在线出入口将自动同步')
 }catch(e){notice('memberNote',e.message,true)}
}
el('memberForm').onsubmit=e=>{e.preventDefault();changeMember('add',el('memberPlate').value)};
async function records(){
 const q=filter;
 try{
  const d=await get('/api/records?plate='+encodeURIComponent(q));
  if(filter!==q)return;
  html('history',d.rows.map(r=>`<details><summary><b>${esc(r.plate)}</b> <span class="tag">${esc(r.status)}</span> <small>${esc(r.exit||r.entry)}</small></summary>
  <div class="sub">入场 ${esc(r.entry||'—')}<br>出场 ${esc(r.exit||'—')}</div>${r.found?cells([['时长',r.duration],['应收','¥ '+r.fee]]):'<small>缺少入场信息，无法计费</small>'}
  <div class="sub">入场卡号 ${esc(r.entry_card||'—')}<br>出场卡号 ${esc(r.exit_card||'—')}${r.charged!=null?'<br>已扣 ¥ '+yuan(r.charged):''}</div>
  <div class="pair mt">${r.photos.map(side=>`<button class="soft photo" data-id="${r.id}" data-side="${side}">${names[side]}抓拍</button>`).join('')||'<small>无抓拍照片</small>'}<button class="danger deleteRecord" data-id="${r.id}">删除记录</button></div></details>`).join('')||empty('暂无匹配记录'));
  all('.deleteRecord').forEach(b=>b.onclick=async()=>{
   const row=d.rows.find(x=>x.id===Number(b.dataset.id));
   if(!row||!confirm('删除 '+row.plate+'（'+row.status+'，'+(row.exit||row.entry)+'）的进出记录及抓拍？统计同步扣除，不退款、不解绑。在场记录删除后无法正常刷卡出场。不可撤销。'))return;
   b.disabled=true;
   try{
    await api('/api/records/delete',{id:row.id,plate:row.plate,status:row.status,confirm:true});
    text('result','');toast('记录已删除');management()
   }catch(e){toast(e.message);b.disabled=false;records()}
  });
  all('.photo').forEach(b=>b.onclick=()=>zoom('/api/photo?id='+b.dataset.id+'&side='+b.dataset.side,names[b.dataset.side]+'抓拍'))
 }catch(e){text('history',e.message)}
}
el('zoom').onerror=()=>text('caption','照片已不存在或暂时无法读取');
el('filter').onsubmit=e=>{e.preventDefault();filter=el('key').value.trim();records()};
setInterval(()=>{
  if(tab!=='overview'||document.hidden||el('stats').querySelector('details[open]'))return;
  get('/api/stats').then(drawStats).catch(e=>text('stats',e.message))
},10000);
let clearingRecords=false;
el('clearRecords').onclick=async()=>{
 if(clearingRecords)return;
 if(!confirm('确认清空全部车辆出入库记录、今日通行统计和抓拍？\n\n停车卡绑定、卡余额、会员名单不会重置。\n请先移走模型车辆，避免清空后继续产生记录。'))return;
 clearingRecords=true;el('clearRecords').disabled=true;
 try{
  const d=await api('/api/records/clear',{confirm:true},8000);
  filter='';el('key').value='';
  html('recent',empty('暂无进出记录'));
  toast('已清空 '+(d.cleared||0)+' 条车辆记录；停车卡、余额和会员未重置');
  text('result','');
  records();
  get('/api/stats').then(drawStats).catch(()=>{});
 }catch(e){toast(e.message)}
 finally{clearingRecords=false;el('clearRecords').disabled=false}
};
let clearingPresent=false;
el('clearPresent').onclick=async()=>{
 if(clearingPresent)return;
 if(!confirm('确认清除全部在场车辆？\n\n仅用于清理幽灵车辆：所有“在场”记录会立即标记为“已出场”，不计费、不扣款，不删除历史记录和抓拍，也不解绑停车卡。\n\n真实在场车辆也会被结束行程，请先确认现场没有需要正常出场的真实车辆。'))return;
 clearingPresent=true;el('clearPresent').disabled=true;
 try{
  const d=await api('/api/records/clear-present',{confirm:true},8000);
  filter='';el('key').value='';
  toast('已将 '+(d.marked||0)+' 条在场记录标记为已出场，未扣款');
  records();get('/api/stats').then(drawStats).catch(()=>{});
 }catch(e){toast(e.message)}
 finally{clearingPresent=false;el('clearPresent').disabled=false}
};
let gateBusy=false;
all('[data-gate]').forEach(b=>b.onclick=async()=>{
 if(gateBusy)return;
 const side=b.dataset.gate,act=b.dataset.move,sideName=(names[side]||side)+'端',verb=act==='open'?'抬杆':'落杆';
 const risk=act==='close'?'强制落杆会忽略测距保护，请再次确认闸杆下及周围没有车辆、没有人员。':'抬杆前请确认闸杆周围没有车辆和人员。';
 if(!confirm(sideName+' · '+verb+'\n\n'+risk+'\n\n确认执行？'))return;
 gateBusy=true;all('[data-gate]').forEach(x=>x.disabled=true);notice('gateNote','正在发送'+sideName+verb+'指令…');
 try{
  const d=await api('/api/gates/override',{side,action:act,confirm:true},8000);
  notice('gateNote',(d.message||'指令已发送，请目视确认闸杆')+'。此为舵机回执，不代表实际到位。');
  toast(d.message||'指令已发送，请目视确认');
 }catch(e){notice('gateNote',e.message,true);toast(e.message)}
 finally{gateBusy=false;all('[data-gate]').forEach(x=>x.disabled=false)}
});
let wallet=null,writing=false,walletSeq=0,transfer=null;
const yuan=n=>(n/100).toFixed(2);
function showWallet(){
 const uid=el('uid').value.trim().replace(/^0+(?=\d)/,'');
 text('cardInfo',wallet&&uid?((wallet.fixed[uid]||'未绑定')+' · 余额 ¥ '+yuan(wallet.money[uid]||0)):'');
 return uid
}
el('uid').oninput=showWallet;
el('useUid').onclick=()=>{
 if(!cardLog.length)return toast('还没有读卡记录：请让车辆在入口或出口刷卡，或到“设备”页读卡');
 const card=cardLog[0];el('uid').value=card.uid;
 if(card.plate&&!el('pairPlate').value.trim())el('pairPlate').value=card.plate;
 showWallet();notice('walletNote','已填入最近读卡 '+card.uid+(card.plate?'（'+card.plate+'）':'')+'，请核对后点“绑定车牌”')
};
async function wallets(body){
 if(writing){if(body)notice('walletNote','正在处理上一条卡片请求，请稍候再试',true);return}
 const seq=++walletSeq;
 writing=!!body;
 try{
  const d=await api('/api/cards',body);
  if(seq!==walletSeq)return;
  wallet=d;showWallet();
  if(body){
   if(body.action==='recharge'){transfer=null;el('amount').value=''}
   if(body.action==='bind'){
    const bound=d.fixed[body.uid]||el('pairPlate').value.trim();
    notice('walletNote','已绑定 '+body.uid+' ↔ '+bound+(state?.mqtt?'，入口/出口端将在几秒内同步':'，云端连接恢复后将自动同步'),!state?.mqtt)
   }else notice('walletNote',({unbind:'已解绑，余额保留',recharge:'充值成功，余额 ¥ '+yuan(d.money[body.uid]||0)})[body.action]+' · '+body.uid)
  }
  html('pairs',[...new Set([...Object.keys(d.fixed),...Object.keys(d.money)])].map(uid=>`<div class="item"><b>${esc(d.fixed[uid]||'未绑定')} · ¥ ${yuan(d.money[uid]||0)}</b><div class="row mt"><button class="soft" data-pick="${uid}">${uid}</button>${d.fixed[uid]?`<button class="danger" data-free="${uid}">解绑</button>`:''}</div></div>`).join('')||empty('暂无停车卡'));
  all('[data-pick]').forEach(b=>b.onclick=()=>{el('uid').value=b.dataset.pick;showWallet();el('amount').focus()});
  all('[data-free]').forEach(b=>b.onclick=()=>{
   const uid=b.dataset.free,plate=d.fixed[uid];
   if(confirm('解绑 '+uid+' 与 '+plate+'？卡余额保留。'))wallets({action:'unbind',uid,plate})
  });
  html('ledger',d.history.map(r=>`<div class="item"><b>${r.kind} ${r.cents>0?'+':''}${yuan(r.cents)} 元</b><small>${r.uid} · ${r.time}</small></div>`).join('')||empty('暂无收支'))
 }catch(e){if(seq===walletSeq)notice('walletNote',e.message,true)}
 finally{if(seq===walletSeq)writing=false}
}
el('refreshWallet').onclick=()=>wallets();
el('bindCard').onclick=()=>{
 const uid=showWallet(),plate=el('pairPlate').value.trim();
 if(writing)return notice('walletNote','正在处理上一条卡片请求，请稍候再试',true);
 if(!/^\d{1,10}$/.test(uid)||Number(uid)>4294967295)return notice('walletNote','请先填入 1-10 位十进制卡号；点“最近读卡”可自动填入',true);
 if(!plate)return notice('walletNote','请输入完整车牌，例如 京A88888',true);
 wallets({action:'bind',uid,plate})
};
el('recharge').onclick=()=>{
 const uid=showWallet(),amount=el('amount').value.trim();
 if(writing)return;
 if(!/^\d{1,10}$/.test(uid)||Number(uid)>4294967295||!/^\d{1,5}(\.\d{1,2})?$/.test(amount)||+amount<=0||+amount>10000)return text('walletNote','请核对卡号和金额（0.01 至 10000 元）');
 if(!confirm('向卡号 '+uid+'（'+(wallet?.fixed[uid]||'未绑定')+'）充值 '+Number(amount).toFixed(2)+' 元余额？'))return;
 if(!transfer||transfer.uid!==uid||transfer.amount!==amount)transfer={action:'recharge',uid,amount,token:Array.from(crypto.getRandomValues(new Uint32Array(4))).join('-')};
 wallets(transfer)
};
function management(){
 wallets();
 get('/api/stats').then(drawStats).catch(e=>text('stats',e.message));
 get('/api/members').then(members).catch(e=>text('memberList',e.message));records()
}
el('volume').oninput=()=>text('volText',el('volume').value+' / 15');
el('angle').oninput=()=>text('degrees',el('angle').value+'°');
async function say(play){
 try{
  speechId='';
  const d=await api('/api/speech',{volume:Number(el('volume').value),text:play?el('sentence').value.trim():'',play});
  speechId=play?d.id:'';notice('audio',play?d.message:'已保存播报音量')
 }catch(e){notice('audio',e.message,true)}
}
el('speak').onclick=()=>say(true);el('saveVol').onclick=()=>say(false);
function drawCards(){
 el('rfidCards').className=cardLog.length?'':'empty';
 html('rfidCards',cardLog.map(c=>`<div class="item"><b>${esc(c.uid)}</b><small>${names[c.target]} · ${c.time}</small></div>`).join('')||'尚未读卡')
}
el('clearCards').onclick=()=>{cardLog=[];lastCard='';drawCards()};
function distance(d){
 text('cm',d==null?'无回波':d.toFixed(1)+' cm');
 el('progress').style.width=(d==null?0:Math.min(100,d))+'%';
 el('progress').style.background=d<10?'#cf4843':'#0b9e86'
}
const streamLabels={status:'实时测距',poll_card:'连续读卡',frame:'打开预览'};
function controls(){
 el('device').disabled=!!until||busy;el('start').hidden=!!until;el('end').hidden=!until;
 text('mode',until?'调试中 · '+Math.max(0,Math.ceil((until-Date.now())/1000))+' 秒':'未进入');
 all('[data-act]').forEach(b=>b.disabled=busy||(!until&&b.dataset.act!=='start'));
 all('.stream').forEach(b=>{
  const kind=b.dataset.stream;b.disabled=!until||(busy&&stream!==kind);b.textContent=stream===kind?'停止采集':streamLabels[kind]
 })
}
function stopStream(){stream='';streamId++;controls()}
function clearGate(){
 until=0;stopStream();lastCard='';el('previewBox').hidden=true;el('preview').removeAttribute('src');
 text('ocr','');text('motor','');distance(null);text('cm','—')
}
el('device').onchange=()=>{clearGate();notice('notice','清空识别区后进入调试')};
el('preview').onclick=()=>zoom(el('preview').src,el('photoTime').textContent);
async function operate(action,auto=false){
 if(busy)return false;
 if(!auto)stopStream();
 const target=el('device').value,side=names[target]+'端',angle=Number(el('angle').value);
 const motor=['open','close','angle'].includes(action);
 if(motor&&!confirm(side+'将转至 '+({open:160,close:60,angle})[action]+'°，确认行程无遮挡？'))return false;
 busy=true;controls();
 if(action==='ocr')notice('ocr','正在识别新画面…');
 if(action==='read')toast('请在 5 秒内贴卡');
 if(!auto)notice('notice',action==='read'?'请在 5 秒内贴卡':action==='ocr'?'正在识别新画面…':'等待'+side+'回执…');
 try{
  while(watching)await wait(70);
  if(auto&&(document.hidden||!stream||tab!=='devices'))return false;
  const sent=Date.now();
  const d=await api('/api/demo',{target,action,angle},action==='ocr'?56000:16000);
  if(action==='end')clearGate();else until=sent+30000;
  if(d.image){
   el('preview').src='data:image/jpeg;base64,'+d.image;el('previewBox').hidden=false;
   text('photoTime',side+' · '+now())
  }
  if(d.plate)notice('ocr','本次识别 · '+d.plate);
  if('uid' in d){
   if(d.uid&&(!auto||d.uid!==lastCard)){
    cardLog.unshift({uid:d.uid,time:now(),target});cardLog.length=Math.min(cardLog.length,20);drawCards()
   }
   lastCard=d.uid
  }
  if('distance' in d)distance(d.distance);
  if(motor)notice('motor',d.message);
  notice('notice',auto?'正在采集 · '+streamLabels[action]:d.message||'拍摄完成');
  return true
 }catch(e){
  toast(e.message);
  if(action==='ocr')notice('ocr',e.message,true);
  if(motor)notice('motor',e.message,true);
  if(e.message.includes('先进入'))clearGate();
  notice('notice',e.message,true);return false
 }finally{busy=false;controls()}
}
async function repeat(action){
 if(stream===action){stopStream();notice('notice','已停止采集');return}
 stopStream();const id=streamId;stream=action;streamUntil=Date.now()+30000;lastCard='';controls();
 while(id===streamId&&Date.now()<streamUntil&&tab==='devices'&&!document.hidden&&until){
  if(!await operate(action,true)){if(id===streamId)stopStream();return}
  await wait(action==='frame'?650:420)
 }
 if(id===streamId){stopStream();notice('notice','已停止采集')}
}
all('[data-act]').forEach(b=>b.onclick=()=>operate(b.dataset.act));
all('[data-stream]').forEach(b=>b.onclick=()=>repeat(b.dataset.stream));
document.addEventListener('visibilitychange',()=>{if(document.hidden)stopStream()});
setInterval(()=>{
 if(until&&Date.now()>=until&&!busy){clearGate();notice('notice','调试已超时，请重新进入')}
 controls()
},500);
function closeSiteNav(){
 el('siteNav').classList.remove('open');
 el('menuToggle').setAttribute('aria-expanded','false');
 all('.nav-group.open').forEach(g=>{
  g.classList.remove('open');const b=g.querySelector('.nav-top');if(b)b.setAttribute('aria-expanded','false');
  });
}
function closeAdminLogin(){
 el('adminModal').hidden=true;
 el('adminNote').textContent='';
 el('adminNote').classList.remove('error');
 el('adminPassword').value='';
}
function openAdminLogin(target){
 pendingAdminTab=target||'overview';
 el('adminNote').textContent='';
 el('adminNote').classList.remove('error');
 el('adminModal').hidden=false;
 closeSiteNav();
 setTimeout(()=>el('adminPassword').focus(),0);
}
function applyRole(active){
 active=active===true;
 if(roleAdmin===active)return;
 const wasAdmin=roleAdmin===true;
 roleAdmin=active;
 roleEpoch++;
 document.body.classList.toggle('is-admin',active);
 el('opsNav').hidden=!active;
 el('adminEntry').hidden=active;
 el('adminLogout').hidden=!active;
 all('[data-admin-only]').forEach(x=>x.hidden=!active);
 if(!active){
  closeAdminLogin();
  if(tab==='devices'){stopStream();until=0}
  if(ADMIN_TABS.has(tab))showTab('home');
  if(wasAdmin)toast('已退出管理员模式');
 }
}
async function submitAdminLogin(e){
 e.preventDefault();
 if(loginBusy)return;
 loginBusy=true;el('adminSubmit').disabled=true;notice('adminNote','正在验证…');
 try{
  await api('/api/admin/login',{password:el('adminPassword').value},8000);
  const target=pendingAdminTab;
  applyRole(true);
  closeAdminLogin();
  showTab(target);
  toast('已进入管理员模式');
 }catch(err){notice('adminNote',err.message||'登录失败',true)}
 finally{loginBusy=false;el('adminSubmit').disabled=false}
}
async function adminLogout(){
 if(tab==='devices'&&(until||busy)){toast('请先结束调试，再退出管理');return}
 try{await api('/api/admin/logout',{})}catch(err){}
 applyRole(false);
 closeSiteNav();
}
function syncNav(){
 all('.site-nav [data-go]').forEach(b=>{
  const on=b.dataset.go===tab;
  b.classList.toggle('on',on);
  if(on)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');
 });
 all('.site-nav .nav-group').forEach(g=>g.classList.toggle('current',!!g.querySelector('[data-go].on')));
}
function showDeviceTab(name){
 const tabs=all('[data-device-tab]');
 if(!tabs.some(b=>b.dataset.deviceTab===name))return;
 tabs.forEach(b=>{
  const on=b.dataset.deviceTab===name;
  b.classList.toggle('on',on);b.setAttribute('aria-selected',on?'true':'false');
 });
 all('[data-device-panel]').forEach(p=>p.classList.toggle('on',p.dataset.devicePanel===name));
}
all('[data-device-tab]').forEach(b=>b.onclick=()=>showDeviceTab(b.dataset.deviceTab));
function showTab(next,deviceTab){
 if(ADMIN_TABS.has(next)&&roleAdmin!==true){openAdminLogin(next);return}
 if(tab==='devices'&&next!=='devices'&&(until||busy)){stopStream();notice('notice','请先确认闸杆位置，再点结束调试');window.scrollTo(0,0);return}
 clearTimeout(searchTimer);tab=next;
 all('section').forEach(x=>x.classList.toggle('on',x.id===tab));
 window.scrollTo(0,0);
 syncNav();
 if(['overview','cards','members','records'].includes(tab))management();
 if(tab==='query'&&el('plate').value)query();
 if(tab==='sim'&&!el('simResult').innerHTML)sim();
 if(tab==='devices')showDeviceTab(deviceTab||'system');
}
all('[data-go]').forEach(b=>b.onclick=()=>{
 showTab(b.dataset.go,b.dataset.deviceTab);
 closeSiteNav();
});
all('.nav-top').forEach(b=>b.onclick=()=>{
 const g=b.closest('.nav-group'),open=!g.classList.contains('open');
 all('.nav-group.open').forEach(x=>{
  if(x===g)return;x.classList.remove('open');const t=x.querySelector('.nav-top');if(t)t.setAttribute('aria-expanded','false');
 });
 g.classList.toggle('open',open);b.setAttribute('aria-expanded',open?'true':'false');
});
el('menuToggle').onclick=()=>{
 const nav=el('siteNav'),open=!nav.classList.contains('open');
 nav.classList.toggle('open',open);el('menuToggle').setAttribute('aria-expanded',open?'true':'false');
 if(!open)all('.nav-group.open').forEach(g=>{
  g.classList.remove('open');const b=g.querySelector('.nav-top');if(b)b.setAttribute('aria-expanded','false');
  });
};
el('adminEntry').onclick=()=>openAdminLogin('overview');
el('adminLogout').onclick=adminLogout;
el('adminForm').onsubmit=submitAdminLogin;
el('adminCancel').onclick=closeAdminLogin;
el('adminModal').onclick=e=>{if(e.target===el('adminModal'))closeAdminLogin()};
document.addEventListener('click',e=>{
 if(e.target.closest('.site-head'))return;
 closeSiteNav();
});
document.addEventListener('keydown',e=>{if(e.key==='Escape')closeSiteNav()});
document.addEventListener('keydown',e=>{if(e.key==='Escape'&&!el('adminModal').hidden)closeAdminLogin()});
syncNav();
controls();refresh();watch();
</script></body></html>
'''
PAGE = (PAGE
        .replace('__SANDBOX_CSS__', SANDBOX_CSS)
        .replace('__SANDBOX_HTML__', SANDBOX_HTML)
        .replace('__SANDBOX_JS__', SANDBOX_JS))


def make_handler(query, lot, sim, demo=None, center=None, admin_password=None):
    from http.cookies import SimpleCookie
    import secrets
    if admin_password is None:
        admin_password = str(CONFIG.get('web_admin_password',''))
    admin_password = str(admin_password or '')
    admin_sessions = {}
    session_lock = threading.Lock()
    admin_cookie = 'parking_admin'
    admin_ttl = 8 * 3600
    admin_get = {'/api/cards','/api/records','/api/stats','/api/members','/api/photo','/api/sim'}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # keep the board's console quiet

        def _send(self, code, body, kind, headers=None):
            data = body if isinstance(body,bytes) else body.encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Frame-Options', 'DENY')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('Referrer-Policy', 'no-referrer')
            self.send_header('Content-Security-Policy', "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(data)

        def _is_admin(self):
            try:
                jar = SimpleCookie()
                jar.load(self.headers.get('Cookie',''))
                morsel = jar.get(admin_cookie)
                token = morsel.value if morsel else ''
            except Exception:
                token = ''
            if not token:
                return False
            now = time.monotonic()
            with session_lock:
                expiry = admin_sessions.get(token)
                if expiry is None:
                    return False
                if expiry <= now:
                    admin_sessions.pop(token, None)
                    return False
                return True

        def _cookie(self, token='', max_age=0):
            value = 'HttpOnly; SameSite=Strict; Path=/'
            if max_age:
                value += '; Max-Age=%d' % max_age
            return '%s=%s; %s' % (admin_cookie, token, value)

        def do_POST(self):
            kind = 'application/json; charset=utf-8'
            allowed = ('/api/demo','/api/members','/api/speech','/api/records/delete',
                       '/api/records/clear','/api/records/clear-present','/api/gates/override',
                       '/api/cards','/api/admin/login','/api/admin/logout')
            if self.path not in allowed:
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
                if self.path=='/api/admin/login':
                    password = data.get('password','')
                    if (not admin_password or not isinstance(password,str)
                            or not secrets.compare_digest(password,admin_password)):
                        time.sleep(.25)
                        return self._send(403,json.dumps({'error':'管理员口令不正确'},ensure_ascii=False),kind)
                    token = secrets.token_urlsafe(24)
                    now = time.monotonic()
                    with session_lock:
                        for old in [k for k,v in admin_sessions.items() if v <= now]:
                            admin_sessions.pop(old,None)
                        admin_sessions[token] = now + admin_ttl
                    return self._send(200,json.dumps({'ok':True,'admin':True}),kind,
                                      {'Set-Cookie':self._cookie(token,admin_ttl)})
                if self.path=='/api/admin/logout':
                    try:
                        jar = SimpleCookie()
                        jar.load(self.headers.get('Cookie',''))
                        morsel = jar.get(admin_cookie)
                        token = morsel.value if morsel else ''
                    except Exception:
                        token = ''
                    if token:
                        with session_lock:
                            admin_sessions.pop(token,None)
                    return self._send(200,json.dumps({'ok':True,'admin':False}),kind,
                                      {'Set-Cookie':self._cookie('',0)})
                if not self._is_admin():
                    return self._send(403,json.dumps({'error':'请先登录管理员'},ensure_ascii=False),kind)
                if self.path=='/api/demo':
                    if demo is None:
                        return self._send(404,'{}',kind)
                    code,result = demo.request(data.get('target'),data.get('action'),data.get('angle'))
                elif center is None:
                    return self._send(503,'{}',kind)
                elif self.path=='/api/gates/override':
                    code,result=200,center.gate_override(data)
                elif self.path=='/api/cards':
                    code,result=200,center.cards(data)
                elif self.path=='/api/records/delete':
                    code,result=200,center.delete_record(data)
                elif self.path=='/api/records/clear':
                    code,result=200,center.clear_records(data)
                elif self.path=='/api/records/clear-present':
                    code,result=200,center.clear_present(data)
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
                if url.path=='/three.min.js':
                    return self._send(200, three_js(), 'application/javascript; charset=utf-8')
                if url.path in admin_get and not self._is_admin():
                    return self._send(403,json.dumps({'error':'请先登录管理员'},ensure_ascii=False),
                                      'application/json; charset=utf-8')
                if url.path=='/api/home' and center:
                    admin=self._is_admin()
                    snap=center.snapshot()
                    if not admin:
                        snap={k:snap.get(k) for k in ('mqtt','nodes','time','storage')}
                    result=dict(snap,lot=lot(),admin=admin)
                    if admin and center.store:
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


def start_web(port, query, lot, sim, log=print, demo=None, center=None, admin_password=None):
    """后台线程启动网页服务；端口被占用时依次试后面4个端口，都不行只记录日志，不影响管理端主程序。"""
    server = None
    for candidate in range(port, port + 5):  # SIoT already uses 8080; skip any other taken port
        try:
            server = ThreadingHTTPServer(('0.0.0.0', candidate),
                                         make_handler(query, lot, sim, demo, center, admin_password))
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
# 手机查询：管理端内置网页 http://管理端IP:8899 ，输入车牌查停车时长、费用(1秒按1分钟演示)和实际所在车位，另有20区域推荐模拟。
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








CONFIG = {'role': 'controller',
 'mqtt_host': '127.0.0.1',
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
 'web_admin_password': '',  # 网页管理员口令，公开版已留空；使用前请设置自己的强口令
 'fee_time_scale': 60,
 'zone_distance': {'A': 20, 'B': 45},
 'servo_mode': 'disabled',
 'servo_left': 60,
 'servo_right': 120,
 'servo_neutral': 90,
 'enable_plate': True,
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
    vehicles=VehicleTracker(parking.slots)
    nodes=NodeMonitor()
    activity=RealtimeActivity()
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
            actual=vehicles.slot_for_plate(plate) if row and row['status']=='在场' else ''
            report=plate_report(plate,row,member,time.time(),fee_rule,actual)
            report['recommend']=web_advice() if not report['found'] or report['status']!='在场' else None
            return report
        def web_lot():
            now_m=time.monotonic();state=parking.current(now_m)
            reason='车位检测端离线' if not state['online'] else ('部分车位未知，暂无可确认的空位' if state['unknown'] else '车位已满')
            advice=parking.recommend(now_m) if state['free'] else {'slot':None,'ranking':[],'reason':reason}
            report=plate_report('',None,False,0,fee_rule)
            side_state={side:{'online':bool(nodes.nodes[side]['online']),
                              'vehicle':nodes.nodes[side]['vehicle'] is True,
                              'registered':nodes.nodes[side]['registered'] is True,
                              'allowed':nodes.nodes[side]['allowed'] is True,
                              'distance':nodes.nodes[side]['distance'],
                              'gate':nodes.nodes[side]['gate'],
                              'phase':nodes.nodes[side]['phase'],
                              'leaving':nodes.nodes[side]['leaving'] is True}
                        for side in ('entry','exit')}
            live=activity.snapshot()
            live.update(entry=side_state['entry'],exit=side_state['exit'],
                        sensors={'online':state['online'],'sequence':parking.sequence,'values':dict(state['slots'])})
            return {'age':round(now_m-parking.last_seen,1) if parking.last_seen is not None else None,
                    'online':state['online'],'free':state['free'],'occupied':state['occupied'],'total':state['total'],
                    'slots':[{'id':s,'v':state['slots'][s]} for s in parking.slots],
                    'recommend':advice,'gates':gate_open_flags(dashboards),'vehicles':vehicles.snapshot(now_m),
                    'horizon':5,'rule':report['rule'],
                    'activity':live}
        web=start_web(CONFIG.get('web_port',8899),web_query,web_lot,
                      lambda seed:simulate_city(seed=seed),boot_stage,demo=demo,center=center)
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
                    command = gate_jobs.get_nowait()
                    if (command == 'open' and near) or (command == 'close' and d is not None and d >= 10):
                        if servo is None:
                            servo = Servo(Pin(Pin.P23))
                        servo.angle(CONFIG['gate_open_angle'] if command == 'open' else CONFIG['gate_closed_angle'])
                        moving_command=command
                        hardware_update(servo='闸杆动作中')
                        detach_at = now + .8
                    else:
                        hardware_update(servo='距离变化，动作取消', servo_time=now, gate_result=(command,False,now))
                if detach_at is not None and now >= detach_at:
                    servo.detach(); servo = None; detach_at = None
                    hardware_update(servo='抬杆指令已执行' if moving_command=='open' else '落杆指令已执行',
                                    servo_time=now,gate_result=(moving_command,True,now))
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

    def send_gate_override(side,action,ident,issued):
        body={'type':'gate_override','target':side,'action':action,'id':ident,'issued':issued}
        return connected.is_set() and publish(dict(body,mac=demo.sign(body)))
    if center is not None:
        center.gate_sender=send_gate_override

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
    boot_stage('READY main loop')
    next_alive=time.monotonic()+60
    redraw_at=time.monotonic()+5 if not sensor else None  # one full repaint guards against a blank first frame
    dashboard,assembler=Dashboard(),PhotoAssembler()
    dashboards={'entry':Dashboard(reset_delay=2),'exit':Dashboard('exit',reset_delay=2)}
    dashboard=dashboards['entry']
    assemblers={'entry':assembler,'exit':PhotoAssembler()}
    controller_images={'entry':blank,'exit':blank}
    display_source='entry'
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
                    if not result[1]:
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
                    old_session=parking.session;old_values=dict(parking.values)
                    accepted=parking.accept(msg,now,msg.get('_retained',False))
                    if accepted and not sensor:
                        if old_session is None and not vehicles.has_active():
                            # First snapshot after management start: show already-parked
                            # cars in their bays instead of spawning them at the gate.
                            vehicles.seed_parking(parking.values,now)
                        elif old_session is None or parking.session==old_session:
                            vehicles.observe_parking(old_values,parking.values,now)
                    if accepted and not sensor and old_session is not None and parking.session==old_session:
                        changed=[]
                        for slot in parking.slots:
                            old=old_values.get(slot);new=parking.values.get(slot)
                            if type(old) is bool and type(new) is bool and old!=new:
                                changed.append({'id':slot,'from':old,'to':new})
                        if changed:
                            activity.push('sensors','slots',slots=changed)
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
                        seen_uid=card_uid(msg.get('uid'))
                        if center is not None and seen_uid:
                            center.latest_card={'uid':seen_uid,'target':message_source,
                                                'plate':display_plate(msg.get('plate')),
                                                'time':time.strftime('%H:%M:%S')}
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
                    reply['distance']=None if d is None else round(float(d),1)
                    if isinstance(poll_id,str) and len(poll_id)==32:
                        reply['demo_offer']=demo.offer(poll_id)
                    publish(reply)
                    continue
                if not sensor and msg.get('type') in ('presence','node_state'):
                    old_node=dict(nodes.nodes[message_source]) if message_source in nodes.nodes else None
                    accepted=nodes.accept(msg,msg.get('_retained',False),now)
                    if accepted and msg.get('type')=='node_state':
                        if old_node is not None:
                            activity.node_changed(message_source,old_node,nodes.nodes[message_source])
                        vehicles.observe_node(message_source,msg,now)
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
                            jpeg=base64.b64decode(encoded)
                            photo_raw[message_source]=(msg['visit'],jpeg)
                            # Local pixel sampling: cloud OCR gives the plate, this frame gives the body paint.
                            vehicles.observe_photo(msg.get('visit'), '', vehicle_srgb(jpeg), now, message_source)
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
                    vehicles.observe_plate(message_source,msg,now)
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
                    vehicles.observe_workflow(message_source,msg,now)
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
                if center.reset_requested.is_set():
                    center.reset_requested.clear()
                    vehicles.reset()
                    guides.clear()
                    parking.reserved.clear()
                    parking.trend.reset()
                    center.recent.clear()
                    activity.clear()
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
