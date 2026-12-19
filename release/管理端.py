# -*- coding: utf-8 -*-
# 程序：管理端
# 主要功能：管理端：三终端在线、入口/出口实时流程与抓拍、车位分布；出入库记录数据库(30条)与记录页；A/B手动入场/出场或翻页；语音播报。
# 运行环境：行空板M10、Mind+ Python、SIoT V2、MQTT1883。
# 配置：搜索 CONFIG =；入口填控制板Wi-Fi IP，控制端填127.0.0.1。
# 接线：入口/出口RFID I2C、Trig P21、Echo P22、舵机P23、USB相机；控制端接音箱。
# 连接通知与小分片照片使用parking_sensor_state；异常离线检测有延迟。
# 控制端无需入口传感器；入口不等待控制端，管理端手动放行仅对仍在识别区的同一辆车有效；落杆后上报入库事件。
# 百度识别/语音需要互联网。停止使用Mind+或Home。公开版：凭据已清空，使用前在CONFIG中填写MQTT密码与百度密钥。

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

    def recognize(self, jpeg):
        url = "https://aip.baidubce.com/rest/2.0/ocr/v1/license_plate?access_token="
        result = json.loads(self.post(url + urllib.parse.quote(self.access_token(), safe=""),
                                    {"image": base64.b64encode(jpeg).decode()}))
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
            if phase=='preview' and event.get('recognition_error'):self.status='识别失败，请重拍'
            if phase in ('card','open') and isinstance(event.get('plate'),str):self.plate=event['plate']
        return changed

    def lane(self):
        """Controller lane text: default/detected/recognising/plate waiting/success."""
        word='入库' if self.direction=='entry' else '出库'
        if self.visit is None:return ('欢迎光临' if self.direction=='entry' else '一路顺风'),'idle'
        if self.status=='检测到车辆':return '检测到车辆','detect'
        if self.status=='识别中':return '车牌识别中','busy'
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
    """30-second request/reply rounds, five-second response deadline, no retained liveness."""
    def __init__(self):
        self.nodes={name:{'online':False,'vehicle':None,'registered':None,'allowed':None,
                          'done':False,'reply':False,'session':None} for name in ('entry','exit')}
        self.next_poll=0;self.deadline=None;self.nonce=None
    def poll(self,now):
        import uuid
        if now<self.next_poll:return None
        self.next_poll=now+30;self.deadline=now+5;self.nonce=uuid.uuid4().hex
        for node in self.nodes.values():node['reply']=False
        return {'type':'presence_query','target':'all','request_id':self.nonce}
    def expire(self,now):
        if self.deadline is not None and now>=self.deadline:
            for node in self.nodes.values():
                if not node['reply']:node['online']=False
            self.deadline=None
    def accept(self,msg,retained=False):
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
        node.update(online=True,session=msg.get('session'))
        if msg.get('request_id')==self.nonce and self.nonce is not None:node['reply']=True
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
# 引导：空闲车位交给parking_ai按区域打分推荐；推荐车位预约60秒，车停入或超时后释放。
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
        # AI recommendation over measured free slots only; unknown slots never count as free.
        advice=self.recommend(now,values) if free else None
        guide=advice['slot'] if advice and advice['slot'] else '未知' if unknown else '已满'
        return {'online':fresh,'slots':values,'free':len(free),'occupied':len(occupied),
                'unknown':len(unknown),'total':len(self.slots),'guide':guide,
                'reason':advice['reason'] if advice else ''}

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

# 功能：控制端出入库记录数据库（SQLite），保存入库/出库时间、车牌、卡号、照片与手动标记，最多保留30条。
# 运行环境：行空板M10 Python3.7+标准库sqlite3；由构建工具嵌入控制端Mind+程序，可在电脑离线测试。
# 存储：数据库默认/root/smart-parking/data/parking.db，照片/root/smart-parking/records/*.jpg；删除记录时同步删除照片。
# 会员：members表单独保存会员车牌（默认京A88888、京A66666），会员车免刷卡，卡号记“会员”。
# 引导：入场记录保存入口给出的AI推荐车位(guide列，旧库自动补列)；手机查询按车牌读取最近记录并计算时长/费用。
# 规则：同一车辆事件编号只记一次；详情页可手动删除单条记录（含照片）；出库先按车牌、再按卡号匹配最近“在场”记录，均不中则记为“无入场记录”。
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
        for plate in DEFAULT_MEMBERS:
            self.db.execute('INSERT OR IGNORE INTO members(plate,note,created) VALUES(?,?,?)', (plate, '默认会员', time.time()))
        self.db.commit()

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
        return self.db.execute('SELECT 1 FROM records WHERE %s=?' % column, (visit,)).fetchone() is not None

    def record_entry(self, visit, plate, card, jpeg=None, manual=False, now=None, guide=''):
        if not visit or self._exists('entry_visit', visit):
            return False
        photo = self._photo('entry_%s.jpg' % visit, jpeg)
        self.db.execute('INSERT INTO records(entry_visit,plate,entry_time,entry_card,entry_photo,entry_manual,status,guide) '
                        'VALUES(?,?,?,?,?,?,?,?)', (visit, plate or UNKNOWN_PLATE, time.time() if now is None else now,
                                                    card or '', photo, int(bool(manual)), '在场', guide or ''))
        self.db.commit()
        self.trim()
        return True

    def record_exit(self, visit, plate, card, jpeg=None, manual=False, now=None):
        if not visit or self._exists('exit_visit', visit):
            return False
        now = time.time() if now is None else now
        plate = plate or UNKNOWN_PLATE
        match = None
        if plate != UNKNOWN_PLATE:
            match = self.db.execute("SELECT id FROM records WHERE status='在场' AND plate=? ORDER BY entry_time DESC LIMIT 1",
                                    (plate,)).fetchone()
        if match is None and card and card not in (MANUAL_CARD, MEMBER_CARD):
            match = self.db.execute("SELECT id FROM records WHERE status='在场' AND entry_card=? ORDER BY entry_time DESC LIMIT 1",
                                    (card,)).fetchone()
        photo = self._photo('exit_%s.jpg' % visit, jpeg)
        if match is not None:
            self.db.execute("UPDATE records SET exit_visit=?,exit_time=?,exit_card=?,exit_photo=?,exit_manual=?,status='已出场',"
                            "plate=CASE WHEN plate=? THEN ? ELSE plate END WHERE id=?",
                            (visit, now, card or '', photo, int(bool(manual)), UNKNOWN_PLATE, plate, match['id']))
        else:
            self.db.execute('INSERT INTO records(exit_visit,plate,exit_time,exit_card,exit_photo,exit_manual,status) '
                            'VALUES(?,?,?,?,?,?,?)', (visit, plate, now, card or '', photo, int(bool(manual)), '无入场记录'))
        self.db.commit()
        self.trim()
        return True

    def trim(self):
        old = self.db.execute('SELECT id,entry_photo,exit_photo FROM records ORDER BY id DESC LIMIT -1 OFFSET ?',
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

    def delete(self, record_id):
        """Delete one record and its photos (manual deletion from the controller detail page)."""
        row = self.get(record_id)
        if row is None:
            return False
        self.db.execute('DELETE FROM records WHERE id=?', (record_id,))
        self.db.commit()
        for name in (row['entry_photo'], row['exit_photo']):
            if name:
                try:
                    os.remove(os.path.join(self.photo_dir, name))
                except OSError:
                    pass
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

# 功能：管理端内置手机查询网页（端口8080）：输入车牌查停车时长/费用/车位引导；实时车位图与AI推荐；20区域推荐模拟。
# 运行环境：行空板M10 Python3.7+标准库http.server，无第三方依赖；手机与管理端连同一热点，浏览器访问 http://管理端IP:8080。
# 接口：/ 网页；/api/query?plate=京A88888；/api/lot 实时车位+推荐；/api/sim?seed=1 二十区域模拟。均只读，不能控制闸机。
import json
import threading
from urllib.parse import urlparse, parse_qs

try:
    from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
except ImportError:  # Python<3.7
    from http.server import HTTPServer as ThreadingHTTPServer, BaseHTTPRequestHandler

PAGE = r'''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>智能停车·手机查询</title><style>
:root{--bg:#F1F5F9;--card:#fff;--ink:#0F172A;--sub:#64748B;--pri:#0F766E;--free:#16A34A;--busy:#DC2626;--gray:#94A3B8;--amber:#F59E0B}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.5 -apple-system,"PingFang SC","Microsoft YaHei",sans-serif}
header{background:var(--pri);color:#fff;padding:16px;font-size:18px;font-weight:600}header small{display:block;font-size:12px;opacity:.8;font-weight:400}
nav{display:flex;background:#fff;position:sticky;top:0;z-index:2;border-bottom:1px solid #E2E8F0}
nav button{flex:1;border:0;background:none;padding:12px 0;font-size:15px;color:var(--sub)}nav button.on{color:var(--pri);border-bottom:3px solid var(--pri);font-weight:600}
main{padding:12px;max-width:560px;margin:auto}.card{background:var(--card);border-radius:12px;padding:14px;margin-bottom:12px;box-shadow:0 1px 2px #0001}
.row{display:flex;gap:8px}select,input{font-size:18px;padding:10px;border:1px solid #CBD5E1;border-radius:8px}input{flex:1;min-width:0;text-transform:uppercase}
.btn{background:var(--pri);color:#fff;border:0;border-radius:8px;padding:10px 16px;font-size:16px}
.big{font-size:28px;font-weight:700}.sub{color:var(--sub);font-size:13px}.kv{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:10px}
.kv div{background:#F8FAFC;border-radius:8px;padding:10px}.kv b{display:block;font-size:20px}
.map{display:grid;grid-template-columns:repeat(5,1fr);gap:6px;margin:8px 0}.slot{border-radius:8px;padding:10px 0;text-align:center;color:#fff;font-weight:600}
.f{background:var(--free)}.o{background:var(--busy)}.u{background:var(--gray)}.g{outline:3px solid var(--amber);outline-offset:1px}
table{width:100%;border-collapse:collapse;font-size:13px}td,th{padding:6px 4px;border-bottom:1px solid #E2E8F0;text-align:left}
.bar{height:6px;background:#E2E8F0;border-radius:3px}.bar i{display:block;height:6px;border-radius:3px;background:var(--pri)}
.tag{display:inline-block;padding:1px 8px;border-radius:10px;font-size:12px;background:#CCFBF1;color:#115E59}.warn{background:#FEE2E2;color:#991B1B}
.hide{display:none}</style></head><body>
<header>智能停车系统 · 手机查询<small>与停车场连接同一热点 · 数据实时来自管理端</small></header>
<nav><button class="on" data-t="q">查我的车</button><button data-t="l">车位与推荐</button><button data-t="s">20区AI模拟</button></nav>
<main>
<section id="q"><div class="card"><div class="row"><select id="pv"></select><input id="pn" maxlength="7" placeholder="A88888"><button class="btn" id="go">查询</button></div>
<div class="sub" id="rule" style="margin-top:8px"></div></div><div id="qr"></div></section>
<section id="l" class="hide"><div class="card"><div class="sub" id="lt">读取中…</div><div class="map" id="map"></div>
<div class="sub">绿=空闲 红=占用 灰=未知 黄框=AI推荐车位</div></div><div class="card" id="rec"></div></section>
<section id="s" class="hide"><div class="card"><div class="row" style="align-items:center"><div style="flex:1"><b>假设停车场有20个区域</b>
<div class="sub">连续来12辆车：AI推荐 vs 只找最近</div></div><button class="btn" id="re">换一组</button></div></div><div id="sim"></div></section>
</main><script>
const $=s=>document.querySelector(s),P='京津冀晋蒙辽吉黑沪苏浙皖闽赣鲁豫鄂湘粤桂琼渝川贵云藏陕甘青宁新';
for(const c of P)$('#pv').insertAdjacentHTML('beforeend',`<option>${c}</option>`);
document.querySelectorAll('nav button').forEach(b=>b.onclick=()=>{document.querySelectorAll('nav button').forEach(x=>x.classList.toggle('on',x==b));
['q','l','s'].forEach(t=>$('#'+t).classList.toggle('hide',t!=b.dataset.t));if(b.dataset.t=='l')lot();if(b.dataset.t=='s'&&!$('#sim').innerHTML)sim();});
const get=u=>fetch(u,{cache:'no-store'}).then(r=>r.json());let timer=null;
function query(){const p=$('#pv').value+$('#pn').value.trim().toUpperCase();if(p.length<7){$('#qr').innerHTML='<div class="card">请输入完整车牌</div>';return}
get('/api/query?plate='+encodeURIComponent(p)).then(d=>{$('#rule').textContent=d.rule;let h='';
if(d.found){h=`<div class="card"><div class="row" style="justify-content:space-between"><span class="big">${d.plate}</span><span class="tag ${d.status=='在场'?'':'warn'}">${d.member?'会员 · ':''}${d.status}</span></div>
<div class="kv"><div>停车时长<b>${d.duration}</b></div><div>${d.status=='在场'?'当前应付':'已结算'}<b>${d.fee}元</b></div>
<div>入场时间<b style="font-size:15px">${d.entry_time}</b></div><div>${d.status=='在场'?'AI推荐车位':'出场时间'}<b style="font-size:15px">${d.status=='在场'?(d.guide||'未记录'):d.exit_time}</b></div></div>
<div class="sub" style="margin-top:8px">${d.tip}</div></div>`}
else h=`<div class="card"><b>${d.plate}</b> 当前不在场内</div>`;
if(d.recommend&&d.recommend.slot)h+=`<div class="card"><div class="sub">若现在前往停车，AI推荐</div><div class="big">${d.recommend.slot}</div><div class="sub">${d.recommend.zone}区 · ${d.recommend.reason}</div></div>`;
$('#qr').innerHTML=h;clearTimeout(timer);if(d.found&&d.status=='在场')timer=setTimeout(query,3000)}).catch(()=>$('#qr').innerHTML='<div class="card">连接管理端失败</div>')}
$('#go').onclick=query;$('#pn').onkeydown=e=>{if(e.key=='Enter')query()};
function lot(){get('/api/lot').then(d=>{$('#lt').textContent=d.online?`空闲 ${d.free}/${d.total} · 占用 ${d.occupied}`:'车位检测端离线，数据未知';
$('#map').innerHTML=d.slots.map(s=>`<div class="slot ${s.v===false?'f':s.v?'o':'u'} ${s.id==d.recommend.slot?'g':''}">${s.id}</div>`).join('');
const r=d.recommend;$('#rec').innerHTML=r.slot?`<div class="sub">AI推荐车位</div><div class="big">${r.slot}</div><div class="sub">${r.reason}</div>
<table><tr><th>区域</th><th>空位</th><th>距离</th><th>预测${d.horizon}分钟后</th><th>代价</th></tr>${r.ranking.map(z=>`<tr><td>${z.zone}区</td><td>${z.free}/${z.capacity}</td><td>${z.distance}m</td><td>${z.predicted_free}</td><td>${z.cost}</td></tr>`).join('')}</table>
<div class="sub" style="margin-top:6px">代价 = 0.35×距离 + 0.30×占用率 + 0.20×停满趋势 + 0.15×已引导车辆，越小越好</div>`:`<b>${r.reason}</b>`;
if(!$('#l').classList.contains('hide'))setTimeout(lot,2000)}).catch(()=>setTimeout(lot,3000))}
let seed=1;function sim(){get('/api/sim?seed='+seed).then(d=>{const max=Math.max(...d.zones.map(z=>z.distance));
const z=d.zones.map(x=>`<tr><td>${x.name}</td><td>${x.distance}m</td><td>${x.free}/${x.capacity}<div class="bar"><i style="width:${100-100*x.free/x.capacity}%"></i></div></td><td>${x.rate>0?'+':''}${x.rate}</td></tr>`).join('');
const S=d.smart,N=d.nearest,pk=a=>a.picks.map(p=>`<span class="tag" style="margin:2px">${p.car}→${p.zone}</span>`).join('');
$('#sim').innerHTML=`<div class="card"><b>结果对比</b><table><tr><th></th><th>AI推荐</th><th>只找最近</th></tr>
<tr><td>平均距离</td><td>${S.avg_distance}m</td><td>${N.avg_distance}m</td></tr><tr><td>同一区域最多涌入</td><td>${S.max_same_zone}辆</td><td>${N.max_same_zone}辆</td></tr>
<tr><td>${d.horizon}分钟内将停满的区域</td><td>${S.full_soon}个</td><td>${N.full_soon}个</td></tr></table>
<p class="sub">AI会多走一点路，换来车辆分散、不扎堆排队、不被引到快满的区域。</p><div class="sub">AI分配</div>${pk(S)}<div class="sub" style="margin-top:6px">只找最近</div>${pk(N)}</div>
<div class="card"><b>第1辆车的推荐过程：${d.first.zone} 区</b><div class="sub">${d.first.reason}</div><table><tr><th>区域</th><th>距离</th><th>占用</th><th>趋势</th><th>排队</th><th>代价</th></tr>
${d.first.ranking.slice(0,5).map(r=>`<tr><td>${r.zone}</td><td>${r.parts.distance}</td><td>${r.parts.occupancy}</td><td>${r.parts.trend}</td><td>${r.parts.queue}</td><td><b>${r.cost}</b></td></tr>`).join('')}</table></div>
<div class="card"><b>20个区域现状</b><table><tr><th>区域</th><th>距离</th><th>空位/容量</th><th>趋势(辆/分)</th></tr>${z}</table></div>`})}
$('#re').onclick=()=>{seed++;sim()};get('/api/lot').then(d=>$('#rule').textContent=d.rule).catch(()=>{});
</script></body></html>'''


def make_handler(query, lot, sim):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # keep the board's console quiet

        def _send(self, code, body, kind):
            data = body.encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            url = urlparse(self.path)
            args = parse_qs(url.query)
            try:
                if url.path in ('/', '/index.html'):
                    return self._send(200, PAGE, 'text/html; charset=utf-8')
                if url.path == '/api/query':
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
                self._send(500, json.dumps({'error': type(exc).__name__}), 'application/json')
    return Handler


def start_web(port, query, lot, sim, log=print):
    """后台线程启动网页服务；端口被占用时只记录日志，不影响管理端主程序。"""
    try:
        server = ThreadingHTTPServer(('0.0.0.0', port), make_handler(query, lot, sim))
    except OSError as exc:
        log('WEB start failed on %s: %s' % (port, type(exc).__name__))
        return None
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log('WEB phone query at port %s' % port)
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
        w['footer'] = g.draw_text(x=120, y=309, text='', origin='center', font_size=8, color='#64748B')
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
        self._set('footer', w['footer'], text=footer[:32], color=footer_color)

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
# 网络：MQTT1883；控制端用127.0.0.1，入口指向控制板Wi-Fi IP；百度服务需互联网。
# 操作：默认手动预览，A切换自动模式，B拍照；连续2秒有车、连续3秒无车。
# 会员：京A88888、京A66666等会员车识别后免刷卡自动抬杆；后台端members表为准并同步到入口/出口，入口/出口CONFIG保留默认名单。
# 播报（后台端音箱，最大音量）：普通车“欢迎光临 车牌 请刷卡”→刷卡“刷卡成功 请小心驾驶”；会员“欢迎光临 尊贵的会员用户 车牌 请小心驾驶”；
#   手动放行“已手动放行 请小心驾驶”；出口把“请小心驾驶”换为交通安全提示语。
# 管理端：实时页（三终端在线、入口/出口两栏流程+抓拍、车位分布）；出入库记录存SQLite最多30条，详情页可删除；A/B键：对应端有车=手动入场/出场，无车=实时页/记录页。
# 入口/出口端：大字提示与车牌；空闲显示车位图，车靠近后显示摄像头；底部测距/刷卡/闸杆三栏。管理端手动放行须本车仍在识别区。
# AI引导：入口按区域打分推荐车位(parking_ai)，刷卡/会员/手动放行时锁定本车推荐车位并预约60秒，随入库事件存入数据库。
# 手机查询：管理端内置网页 http://管理端IP:8080 ，输入车牌查停车时长、费用(1秒按1分钟演示)、推荐车位，另有20区域推荐模拟。
# 自动发现：管理端每2秒在UDP 18830广播信标；入口/出口断开MQTT满5秒后按信标来源IP自动改连，换手机热点无需改IP。
# 启动：开机早期先等待系统稳定与显示就绪、单实例锁、异常5秒后自动重启；每60秒写心跳日志。
# 退出：长按Home(>5秒)、Mind+停止或Ctrl+C时释放摄像头/舵机/RFID/MQTT/数据库，清除锁文件与照片缓存，不自动重启；出入库记录与日志保留。
# 每30秒查询两端状态，5秒无回复判离线；状态变化立即上报，不伪造离线端传感器值。
# 协议：同主题上线/遗嘱、小分片照片、刷卡/抬杆/落杆完成事件；落杆上报为空闲收尾例外。
# 展示：抬杆完成=已放行，落杆完成=已入库，3秒恢复默认页；状态按车辆ID和阶段防回退。
# 控制端不初始化PinPong/摄像头；启动阶段和异常写入/root/smart-parking/logs/controller-startup.log。
# 导出含本地凭据，不得公开上传。停止程序使用Mind+或Home菜单。
"""Vehicle-gated demonstration workflow with controller presence diagnostics."""
import json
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





CONFIG = {
    'role': 'controller',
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
    'web_port': 8080,
    'fee_time_scale': 60,
    'zone_distance': {'A': 20, 'B': 45},
    'servo_mode': 'disabled',
    'servo_left': 60,
    'servo_right': 120,
    'servo_neutral': 90,
    'enable_plate': True,
}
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


def photo_payload(frame):
    """Encode the exact OCR frame as a small display image, not a video stream."""
    import cv2
    h,w=frame.shape[:2]
    scale=min(1,320/w,240/h)
    small=cv2.resize(frame,(max(1,int(w*scale)),max(1,int(h*scale))))
    for quality in (70,50,30):
        ok,jpeg=cv2.imencode('.jpg',small,[cv2.IMWRITE_JPEG_QUALITY,quality])
        if ok and len(jpeg)<=48000:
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


def controller_beacon(mqtt_port):
    """UDP payload the management end broadcasts so gates can find its current IP."""
    return json.dumps({'type':'parking_controller','version':1,'mqtt_port':mqtt_port},separators=(',',':')).encode()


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
    return bool(candidate) and candidate!=current and not is_connected and lost_since is not None and now-lost_since>=grace


def distance_view(cm):
    if cm is None:return '--','#94A3B8'
    return ('%.1fcm' % cm,'#15803D') if cm<10 else ('%.0fcm' % cm,'#334155')


def card_view(text):
    if text.startswith('已刷卡:'):return ('手动放行' if text.endswith(':手动') else '会员免刷' if text.endswith(':会员') else '已刷卡'),'#15803D'
    if text.startswith('已读卡'):return '已读卡','#15803D'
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
    if CONFIG['role']=='controller':
        # The management board also boots SIoT; creating the window while it starts can leave a blank screen.
        import socket
        deadline=time.monotonic()+60
        while time.monotonic()<deadline:
            try:
                socket.create_connection(('127.0.0.1',CONFIG.get('mqtt_port',1883)),timeout=2).close()
                logger.info('SIoT ready, uptime=%.0fs',uptime() or 0);break
            except OSError:
                logger.info('WAIT SIoT broker, uptime=%.0fs',uptime() or 0);time.sleep(3)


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


def main():
    sensor = CONFIG['role'] != 'controller'
    store = None
    web = None
    device = 'exit' if CONFIG['role']=='exit' else 'entry'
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
    presence = PresenceView()
    parking=ParkingState(CONFIG.get('parking_slots',SLOT_IDS),distance=CONFIG.get('zone_distance'))
    assigned={'visit':None,'slot':''}
    def guide_for(visit_id,now):
        # Lock one AI-recommended slot for this car (entry only) and reserve it so the next car is guided elsewhere.
        if device!='entry' or not sensor:return ''
        if assigned['visit']==visit_id:return assigned['slot']
        slot=parking.current(now)['guide']
        slot=slot if slot in parking.slots else ''
        if slot:parking.reserve(slot,now)
        assigned.update(visit=visit_id,slot=slot)
        return slot
    session = uuid.uuid4().hex
    def update_addresses():
        while not stop.is_set():
            network['wifi'],network['other']=network_addresses()
            stop.wait(5)
    if not sensor:
        threading.Thread(target=update_addresses,daemon=True).start()
    service, cache = Baidu(CONFIG, stop), RecentEvents()
    boot_stage('INIT GUI start')
    for attempt in range(6):
        try:
            gui = GUI();break
        except Exception as exc:
            boot_stage('GUI not ready (%s), retry %d' % (type(exc).__name__,attempt+1))
            if attempt==5:raise
            time.sleep(3)
    boot_stage('INIT GUI ready')
    gui.clear()
    if sensor:
        gui.draw_image(x=0,y=0,image=Image.new('RGB',(240,30),'#0F3D4C' if device=='entry' else '#312E81'))
        gui.draw_text(x=120,y=15,text='智能停车系统·'+('入口端' if device=='entry' else '出口端'),origin='center',font_size=12,color='#FFFFFF')
        # labels: MQTT row, mode, headline, plate, bottom message/hint
        labels = [gui.draw_text(x=6,y=34,text='',font_size=8,color='#475569'),
                  gui.draw_text(x=200,y=41,text='',origin='center',font_size=8,color='#475569'),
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
        screen=ControllerScreen(gui,Image,parking.slots)
        boot_stage('INIT controller keys=%s' % screen.keys)
        screen.show_live()
        labels = []
        store,store_root=open_store()
        boot_stage('INIT records at %s members=%s' % (store_root,store.members() if store is not None else '-'))
        threading.Thread(target=lambda:boot_stage('AUDIO mixer=%s' % set_mixer(CONFIG.get('mixer_percent',90))),daemon=True).start()
        list_index=0;notice=('',0,'#64748B');last_visits={'entry':None,'exit':None}
        fee_rule={'time_scale':CONFIG.get('fee_time_scale',60)}
        def web_advice():
            state=parking.current(time.monotonic())
            slot=state['guide'] if state['guide'] in parking.slots else None
            return {'slot':slot,'zone':zone_of(slot) if slot else '','reason':state['reason'] if slot else ('车位已满' if state['guide']=='已满' else '暂无可确认的空位')}
        def web_query(plate):
            row,member=lookup_plate(store.db_path,plate) if store is not None else (None,False)
            member=member or normalize_plate(plate) in members
            report=plate_report(plate,row,member,time.time(),fee_rule)
            report['recommend']=web_advice() if not report['found'] or report['status']!='在场' else None
            return report
        def web_lot():
            now_m=time.monotonic();state=parking.current(now_m)
            advice=parking.recommend(now_m) if state['free'] else {'slot':None,'ranking':[],'reason':'车位已满' if state['online'] else '车位检测端离线'}
            report=plate_report('',None,False,0,fee_rule)
            return {'online':state['online'],'free':state['free'],'occupied':state['occupied'],'total':state['total'],
                    'slots':[{'id':s,'v':state['slots'][s]} for s in parking.slots],'recommend':advice,'horizon':5,'rule':report['rule']}
        web=start_web(CONFIG.get('web_port',8080),web_query,web_lot,lambda seed:simulate_city(seed=seed),boot_stage)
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
                enabled = rfid_enabled.is_set() and near
                if enabled:
                    if reader is None:
                        reader = RC522(I2C(), CONFIG['rfid_address']); antenna_on = True
                    elif not antenna_on:
                        reader.write(0x14, reader.read(0x14) | 3); antenna_on = True
                    if now-last_scan >= .2:
                        uid = reader.scan(); last_scan = now
                        hardware_update(rfid='等待刷卡')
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
                    service.say(payload,volume=CONFIG.get('speech_volume',15),speed=CONFIG.get('speech_speed',6))
                    results.put(('speech', event_id, 'played'))
            except Exception as exc:
                detail = str(exc)[:48] if isinstance(exc, ValueError) else type(exc).__name__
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
    broker={'host':CONFIG['mqtt_host'],'lost_since':time.monotonic()}
    def connect(c,u,flags,rc):
        connected.clear()
        network['status'] = '已连接，订阅中' if rc == 0 else '拒绝连接 rc='+str(rc)
        if rc == 0:
            subscriptions=[(ACK_TOPIC if sensor else STATE_TOPIC,1)]
            subscriptions.append((PARKING_TOPIC,0))
            c.subscribe(subscriptions)
    def subscribed(c,u,mid,qos):
        if qos and qos[0]!=128:
            connected.set(); network['status'] = '已连接' if all(q!=128 for q in qos) else '已连接，车位订阅失败'
            broker['lost_since']=None
            if connected.is_set():
                c.publish(PARKING_COMMAND_TOPIC,json.dumps({'type':'parking_query'}),qos=0,retain=False)
            if sensor:
                c.publish(STATE_TOPIC,presence_payload('online'),qos=1,retain=True)
            else:
                presence.label='等待入口实时确认'
                # Main loop starts the 30-second query schedule after SUBACK.
        else:
            network['status'] = '订阅失败'
    def disconnected(c,u,rc):
        connected.clear(); network['status'] = '已断开 rc='+str(rc)
        parking.online=False
        if broker['lost_since'] is None:broker['lost_since']=time.monotonic()
    def failed(c,u):
        network['status'] = '连接失败，检查IP/V2'
    def message(c,u,msg):
        if len(msg.payload)>4096:
            return
        try:
            value=json.loads(msg.payload.decode())
            if isinstance(value,dict):
                if msg.retain and value.get('type') not in ('presence','parking_presence'):
                    return
                value['_topic']=msg.topic
                value['_retained']=bool(msg.retain)
                inbox.put_nowait(value)
        except (ValueError,queue.Full):
            pass
    client.on_connect, client.on_subscribe, client.on_disconnect = connect, subscribed, disconnected
    client.on_connect_fail, client.on_message = failed, message
    boot_stage('START MQTT async connection')
    client.connect_async(CONFIG['mqtt_host'], CONFIG['mqtt_port'], keepalive=30); client.loop_start()
    discovery_port=CONFIG.get('discovery_port',DISCOVERY_PORT)

    def beacon_loop():
        # Management end: announce this board every 2 seconds on the hotspot network.
        import socket
        sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_BROADCAST,1)
        payload=controller_beacon(CONFIG['mqtt_port'])
        while not stop.is_set():
            for target in broadcast_targets():
                try:sock.sendto(payload,(target,discovery_port))
                except OSError:pass
            stop.wait(2)
        sock.close()

    def discovery_loop():
        # Entry/exit: when the configured IP stops working, follow the management end's beacon.
        import socket
        sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        try:
            sock.bind(('',discovery_port))
        except OSError as exc:
            boot_stage('DISCOVERY bind failed: %s' % type(exc).__name__);return
        sock.settimeout(1)
        while not stop.is_set():
            try:
                data,addr=sock.recvfrom(512)
            except socket.timeout:
                continue
            except OSError:
                stop.wait(1);continue
            port=parse_beacon(data)
            if port is None:continue
            if should_switch_host(broker['host'],addr[0],connected.is_set(),broker['lost_since'],time.monotonic()):
                boot_stage('DISCOVERY management end at %s (was %s)' % (addr[0],broker['host']))
                print('DISCOVERY management end at',addr[0],flush=True)
                broker['host']=addr[0];broker['lost_since']=time.monotonic()
                network['status']='发现管理端 '+addr[0]
                try:
                    client.loop_stop()
                    client.connect_async(addr[0],port,keepalive=30)
                    client.loop_start()
                except Exception as exc:
                    boot_stage('DISCOVERY reconnect error: %s' % type(exc).__name__)
        sock.close()

    if CONFIG.get('auto_discovery',True):
        threading.Thread(target=discovery_loop if sensor else beacon_loop,daemon=True).start()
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
    previous = (False,False)
    next_auto = next_preview = 0
    card_started = 0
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
    nodes=NodeMonitor()
    last_node_state=None;entry_done=False;entry_done_until=0;previous_connection=False
    closing_visit=None
    photo_parts=[];photo_index=0;photo_due=0;photo_visit=None;photo_started=0
    try:
        while not stop.is_set():
            now = time.monotonic()
            if redraw_at is not None and now>=redraw_at:
                redraw_at=None
                if screen.page=='live':screen.show_live();boot_stage('REDRAW live page')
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
                        closing_visit=None
                        entry_done=True;entry_done_until=now+2
                    if not result[1]:
                        visit.opened = result[0] == 'close'
                        if visit.near:
                            visit.phase = 'open' if visit.opened else 'card'
                            card_started = now
                old_id = visit.id
                action = visit.distance(d, now)
                if action:
                    if old_id is not None:
                        closing_visit={'visit':old_id,'plate':plate,'uid':card_status.replace('已刷卡:',''),
                                       'guide':assigned['slot'] if assigned['visit']==old_id else ''}
                    safe_put(gate_jobs,action)
                if old_id != visit.id:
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
                cam.activate(visit.id if visit.near else None)
                rfid_enabled.set() if visit.phase == 'card' and visit.near else rfid_enabled.clear()
                a,b = hw['a'],hw['b']
                if a and not previous[0]:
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
                                   'plate':plate,'stage':'card','guide':guide_for(visit.id,now),'servo':'会员放行','distance_cm':d,'last':0,'created':now})
                if visit.near and visit.phase=='card':
                    card_status=hw['rfid']
                    card=hw['card']
                    if card and card[1]>=card_started and visit.card():
                        rfid_enabled.clear(); gate_sent_at=now;safe_put(gate_jobs,'open')
                        card_status='已刷卡:'+card[0]
                        stages.append({'type':'workflow','id':uuid.uuid4().hex,'visit':visit.id,'uid':card[0],
                                       'plate':plate,'stage':'card','guide':guide_for(visit.id,now),'servo':'抬杆请求','distance_cm':d,'last':0,'created':now})
                        status='刷卡通过，抬杆'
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
                node_snapshot={'type':'node_state','source':device,'session':session,
                    'vehicle':(visit.id is not None) if d is not None else None,
                    'registered':visit.phase=='open',
                    'allowed':visit.opened and hw['servo']=='抬杆指令已执行',
                    'done':entry_done,'visit':visit.id,'phase':visit.phase,
                    'leaving':bool(visit.opened and visit.id is not None and visit.far_since is not None),
                    'plate':plate if visit.phase in ('card','open') else None,
                    'recognition_error':status.startswith('识别失败:')}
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
                message_source=msg.get('source','entry')
                if not sensor and message_source not in dashboards:continue
                if not sensor and message_source in dashboards:
                    dashboard=dashboards[message_source];assembler=assemblers[message_source]
                if sensor and msg.get('type')=='presence_query' and msg.get('target','all') in ('all',device):
                    publish(dict(node_snapshot,request_id=msg.get('request_id')))
                    continue
                if not sensor and msg.get('type') in ('presence','node_state'):
                    accepted=nodes.accept(msg,msg.get('_retained',False))
                    if accepted and msg.get('type')=='node_state':
                        old_status=dashboard.status
                        if dashboard.observe(msg):controller_images[message_source]=blank
                        if dashboard.status!=old_status and dashboard.visit is not None:display_source=message_source
                    continue
                if sensor and msg.get('type')=='member_list' and isinstance(msg.get('plates'),list):
                    plates={normalize_plate(p) for p in msg['plates'] if isinstance(p,str) and 5<=len(normalize_plate(p))<=12}
                    if plates!=members:members=plates;print('MEMBERS updated',len(plates),flush=True)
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
                                       'plate':plate,'stage':'card','guide':guide_for(visit.id,now),'servo':'手动放行','distance_cm':d,'last':0,'created':now})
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
                        stages=[e for e in stages if e['id']!=msg.get('id')]
                elif msg.get('type')=='plate' and msg.get('source') in ('entry','exit') and valid_event(dict(msg,source='entry')):
                    if dashboard.apply(msg,now):
                        controller_images[message_source]=blank;display_source=message_source
                        # First time this vehicle's plate is seen: queue the greeting (in event order).
                        member=bool(msg.get('member')) or (store is not None and store.is_member(msg['plate']))
                        if not safe_put(jobs,('speech',msg['id'],announcement('member' if member else 'plate',message_source,msg['plate']))):
                            print('SPEECH queue full, skipped',flush=True)
                    controller_distance=msg.get('distance_cm')
                    ack=cache.items.get(msg['id']) or cache.put(msg['id'],'received')
                    publish(dict(ack,type='plate_ack'))
                elif msg.get('type')=='workflow' and isinstance(msg.get('id'),str) and isinstance(msg.get('uid'),str):
                    if dashboard.apply(msg,now):
                        display_source=message_source
                        if msg.get('stage')=='card' and msg.get('guide') in parking.slots:
                            parking.reserve(msg['guide'],now)  # keep the phone page's advice in step with the entry
                        if msg.get('stage')=='card' and msg['uid']!='会员':
                            safe_put(jobs,('speech',msg['id'],announcement('manual' if msg['uid']=='手动' else 'card',message_source)))
                    if msg.get('stage') in ('parked','exited') and store is not None:
                        raw=photo_raw.get(message_source);uid=msg.get('uid','')
                        value=msg.get('plate') if isinstance(msg.get('plate'),str) and msg.get('plate') not in ('','--') else UNKNOWN_PLATE
                        try:
                            saved=(store.record_entry if msg['stage']=='parked' else store.record_exit)(
                                msg.get('visit'),value,uid,raw[1] if raw and raw[0]==msg.get('visit') else None,manual=uid=='手动',
                                **({'guide':msg.get('guide') if isinstance(msg.get('guide'),str) else ''} if msg['stage']=='parked' else {}))
                            if saved:print('RECORD saved',msg['stage'],flush=True)
                        except Exception as exc:
                            print('RECORD failed',type(exc).__name__,flush=True)
                    controller_distance=msg.get('distance_cm')
                    card_status='已刷卡:'+msg['uid'];servo_status=str(msg.get('servo','--'));status='收到舵机状态' if msg.get('stage')=='servo' else '入口已刷卡'
                    publish({'type':'workflow_ack','id':msg['id']})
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
                    visit.phase='preview';status='识别失败:'+value;next_auto=now+3
                elif not sensor and kind in ('speech','error_speech'):
                    status='播报完成' if kind=='speech' else '播报失败:'+value
                    if kind=='error_speech':print('SPEECH failed',value,flush=True)
            if sensor:
                stages=[e for e in stages if now-e.get('created',now)<60]
                if pending and now-pending.get('created',now)>=60:pending=None
                for event in ([pending] if pending else [])+stages:
                    if (visit.near or event.get('stage') in ('parked','exited') or event.get('type')=='plate') and now-event['last']>=2:
                        if publish({k:v for k,v in event.items() if k not in ('last','created')}):event['last']=now
                if photo_parts and now-photo_started>=60:photo_parts=[]
                if photo_parts and now>=photo_due and connected.is_set():
                    if publish(photo_parts[photo_index]):
                        photo_index+=1;photo_due=now+.08
                        if photo_index>=len(photo_parts):photo_index=0;photo_due=now+3
            else:
                if connected.is_set() and not previous_connection:nodes.next_poll=0
                previous_connection=connected.is_set()
                if connected.is_set():
                    query=nodes.poll(now)
                    if query:
                        publish(query)
                        # Gates cache the member list; resent every query round so restarts resync.
                        publish({'type':'member_list','plates':store.members() if store is not None else sorted(members)})
                else:
                    for node in nodes.nodes.values():node['online']=False
                nodes.expire(now)
                for name,model in dashboards.items():
                    if model.tick(now):controller_images[name]=blank
                dashboard=dashboards[display_source]
                # Keys: the side with a vehicle = manual release; otherwise A=live page, B=records.
                while True:
                    try:event=screen.events.get_nowait()
                    except queue.Empty:break
                    if event[0] in ('detail','delete','delete_no') and screen.page in ('list','detail') and store is not None:
                        row=store.get(event[1])
                        if row:screen.show_detail(row,store.photo_path(row['entry_photo']),store.photo_path(row['exit_photo']),
                                                  confirm=event[0]=='delete')
                        continue
                    if event[0]=='delete_yes' and screen.page=='detail' and store is not None:
                        deleted=store.delete(event[1]);boot_stage('RECORD deleted id=%s ok=%s' % (event[1],deleted))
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
                problem=status.startswith(('识别失败','摄像头失败')) or card_status.startswith('硬件错误')
                if problem:bottom,bottom_color=(status if not card_status.startswith('硬件错误') else card_status)[:20],'#B91C1C'
                elif leaving and closing_visit is None:
                    bottom,bottom_color='车辆已离开，%.0f秒后落杆' % max(0,visit.delay-(now-visit.far_since)+.49),'#1D4ED8'
                elif leaving:bottom,bottom_color='正在落杆','#1D4ED8'
                elif manual_visit is not None and manual_visit==visit.id:bottom,bottom_color='管理端已手动放行','#1D4ED8'
                else:bottom,bottom_color='A 切换自动/手动    B 拍照','#64748B'
                labels[4].config(color=bottom_color)
                for widget,(value,color) in zip(info_values,(distance_view(d),card_view(card_status),gate_view(servo_status))):
                    widget.config(text=value,color=color)
                text_values=['MQTT '+('● ' if connected.is_set() else '○ ')+network['status'][:9],
                             '自动识别' if visit.auto else '手动拍照',
                             headline,showing if showing!='--' else '',bottom]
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
                if not connected.is_set():parking.online=False
                lanes={key:dashboards[key].lane()+(dashboards[key].plate,controller_images[key]) for key in ('entry','exit')}
                if notice[1]>now:footer_text,footer_color=notice[0],notice[2]
                elif store is None:footer_text,footer_color='记录存储不可用，请查看日志','#B91C1C'
                else:footer_text,footer_color=('手机查询 '+network['wifi']+':'+str(CONFIG.get('web_port',8080))) if connected.is_set() and web is not None else 'MQTT '+('已连接' if connected.is_set() else '未连接')+' | IP '+network['wifi'],'#64748B'
                screen.update_live(link,lanes,parking.current(now)['slots'],parking.counts_text(now),footer_text,footer_color)
            if parking_summary is not None:
                if not connected.is_set():parking.online=False
                occupancy=parking.current(now)
                if device=='entry':
                    mine=assigned['slot'] if assigned['slot'] and assigned['visit']==visit.id and visit.near else ''
                    if mine:occupancy=dict(occupancy,guide=mine)
                    guide_line=('AI推荐 · 请前往 %s 车位' % mine) if mine else ('空闲 %s/%s · AI推荐 %s' % (occupancy['free'],occupancy['total'],occupancy['guide'])) if occupancy['online'] and occupancy['free'] else parking.guide_text(now)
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
                label.config(text=text[:32])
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
