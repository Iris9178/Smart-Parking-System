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
# 手机查询：管理端内置网页 http://管理端IP:8899 ，输入车牌查停车时长、费用(1秒按1分钟演示)、推荐车位、3D车辆动画。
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
from sensor_probe import RC522, network_addresses
from controller_protocol import Dashboard, PhotoAssembler, make_photo_parts, NodeMonitor, gate_open_flags
from parking_state import ParkingState, SLOT_IDS, PARKING_TOPIC, PARKING_COMMAND_TOPIC
from parking_records import open_store, UNKNOWN_PLATE, normalize_plate, DEFAULT_MEMBERS, lookup_plate, plate_report
from parking_ai import zone_of
from parking_vehicles import VehicleTracker
from parking_web import start_web
from controller_ui import ControllerScreen
from two_board_probe import Baidu, RecentEvents, valid_event

CONFIG = {"role": "sensor", "mqtt_host": "10.199.39.109", "mqtt_port": 1883,
          "mqtt_user": "siot", "mqtt_password": "", "api_key": "", "secret_key": "",
          "audio_device": "default", "rfid_address": 47, "camera_index": 0,
          "camera_width": 320, "camera_height": 240, "camera_fps": 30,
          "preview_fps": 15, "photo_dir": "/root/smart-parking/photos",
          "gate_open_angle": 160, "gate_closed_angle": 60, "close_delay": 3.0, "arrival_delay": 2.0, "parking_slots": ["A1","A2","A3","A4","A5","B1","B2","B3","B4","B5"],
          "member_plates": ["京A88888","京A66666"], "speech_volume": 15, "speech_speed": 6, "mixer_percent": 90,
          "auto_discovery": True, "discovery_port": 18830,
          "web_port": 8899, "fee_time_scale": 60, "zone_distance": {"A": 20, "B": 45}}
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
    vehicles=VehicleTracker(parking.slots)
    assigned={'visit':None,'slot':''}
    dashboards={'entry':Dashboard(reset_delay=2),'exit':Dashboard('exit',reset_delay=2)}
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
            return {'online':state['online'],'free':state['free'],'occupied':state['occupied'],'unknown':state['unknown'],'total':state['total'],
                    'slots':[{'id':s,'v':state['slots'][s]} for s in parking.slots],'recommend':advice,
                    'gates':gate_open_flags(dashboards),'vehicles':vehicles.snapshot(now_m),'rule':report['rule']}
        web=start_web(CONFIG.get('web_port',8899),web_query,web_lot,boot_stage)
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
                    detail = service.recognize_details(encoded.tobytes())
                    results.put(('ocr', event_id, {'plate':detail['plate'],'srgb':detail.get('srgb',''),
                                                   'photo':photo_payload(payload)}))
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
    plate, srgb, status, card_status, servo_status = '--', '', '等待车辆', '休眠', '休眠'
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
                                       'guide':assigned['slot'] if assigned['visit']==old_id else '','srgb':srgb}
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
                        plate, srgb, status = '--', '', '自动拍照' if visit.auto else '仅预览，B拍照'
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
                                   'plate':plate,'srgb':srgb,'stage':'card','guide':guide_for(visit.id,now),'servo':'会员放行','distance_cm':d,'last':0,'created':now})
                if visit.near and visit.phase=='card':
                    card_status=hw['rfid']
                    card=hw['card']
                    if card and card[1]>=card_started and visit.card():
                        rfid_enabled.clear(); gate_sent_at=now;safe_put(gate_jobs,'open')
                        card_status='已刷卡:'+card[0]
                        stages.append({'type':'workflow','id':uuid.uuid4().hex,'visit':visit.id,'uid':card[0],
                                       'plate':plate,'srgb':srgb,'stage':'card','guide':guide_for(visit.id,now),'servo':'抬杆请求','distance_cm':d,'last':0,'created':now})
                        status='刷卡通过，抬杆'
                servo_status=hw['servo'] if visit.near or visit.opened else '休眠'
                if visit.near and visit.phase=='open' and hw['servo']!=last_servo:
                    last_servo=hw['servo']
                    if hw['servo']=='抬杆指令已执行' and hw['servo_time']>=gate_sent_at:
                        stages.append({'type':'workflow','id':uuid.uuid4().hex,'visit':visit.id,
                                       'uid':card_status.removeprefix('已刷卡:') if hasattr(str,'removeprefix') else card_status.replace('已刷卡:',''),
                                       'plate':plate,'srgb':srgb,'stage':'servo','servo':hw['servo'],'distance_cm':d,'last':0,'created':now})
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
                    old_session=parking.session;old_values=dict(parking.values)
                    accepted=parking.accept(msg,now,msg.get('_retained',False))
                    if accepted and not sensor and old_session is not None and parking.session==old_session:
                        vehicles.observe_parking(old_values,parking.values,now)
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
                        vehicles.observe_node(message_source,msg,now)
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
                                       'plate':plate,'srgb':srgb,'stage':'card','guide':guide_for(visit.id,now),'servo':'手动放行','distance_cm':d,'last':0,'created':now})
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
                    vehicles.observe_plate(message_source,msg,now)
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
                    vehicles.observe_workflow(message_source,msg,now)
                    controller_distance=msg.get('distance_cm')
                    card_status='已刷卡:'+msg['uid'];servo_status=str(msg.get('servo','--'));status='收到舵机状态' if msg.get('stage')=='servo' else '入口已刷卡'
                    publish({'type':'workflow_ack','id':msg['id']})
            while not results.empty():
                kind,event_id,value=results.get_nowait()
                if kind in ('ocr','error_ocr'):busy=False
                if kind=='ocr' and visit.recognized(event_id):
                    plate=value['plate'];srgb=value.get('srgb','');card_started=now
                    is_member=normalize_plate(plate) in members
                    member_visit=event_id if is_member else None
                    status='会员车辆，免刷卡' if is_member else '识别成功，请刷卡'
                    pending={'type':'plate','version':1,'source':device,'id':event_id,'plate':plate,'member':is_member,
                             'srgb':srgb,'distance_cm':d,'last':0,'created':now}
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
                else:footer_text,footer_color=('手机查询 '+network['wifi']+':'+str(CONFIG.get('web_port',8899))) if connected.is_set() and web is not None else 'MQTT '+('已连接' if connected.is_set() else '未连接')+' | IP '+network['wifi'],'#64748B'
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
