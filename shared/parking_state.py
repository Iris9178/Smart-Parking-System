# 功能：验证ESP车位快照，计算空闲/占用/未知及引导；失联数据不能作为可用车位。
# 运行环境：行空板Python3.7+，无第三方依赖；由构建工具嵌入Mind+程序。
# 引导：空闲车位交给parking_ai按距离、空位、已引导车辆三项推荐；推荐车位预约60秒，车停入或超时后释放。
# 协议：parking_state / parking_presence；ESP启动会话+递增序号，完整快照与15秒失效。

SLOT_IDS = ('A1','A2','A3','A4','A5','B1','B2','B3','B4','B5')
PARKING_TOPIC = 'siot/parking_spaces'
PARKING_COMMAND_TOPIC = 'siot/parking_command'
from parking_ai import build_zones, recommend, RESERVE_SECONDS


class ParkingState:
    def __init__(self, slots=SLOT_IDS, timeout=15, distance=None):
        self.slots=tuple(slots)
        self.distance=distance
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
        for slot,value in self.values.items():
            if value:self.reserved.pop(slot,None)  # the guided car has arrived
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
        zones=build_zones(self.slots,values,self.reserved,self.distance,now)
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
