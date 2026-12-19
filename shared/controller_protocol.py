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


def gate_open_flags(dashboards):
    """把入口/出口 Dashboard 映射成网页 3D 沙盘使用的闸机布尔状态（已放行=抬杆）。"""
    return {name: model.gate == '已放行' for name, model in dashboards.items()}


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
