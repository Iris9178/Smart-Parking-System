# 功能：验证车位快照、未知/失联、去抖、重启旧消息与满位引导，避免误报空位。
# 用法：python3 -m unittest discover -s tests；不需要开发板。
import importlib.util
import sys
import unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
from parking_state import ParkingState,SLOT_IDS
spec=importlib.util.spec_from_file_location('slot_debounce',ROOT/'firmware/parking_sensor/debounce.py')
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
SlotDebouncer=module.SlotDebouncer

class ParkingStateTests(unittest.TestCase):
    def message(self,seq=1,session='boot12345678',values=None):
        return {'type':'parking_state','version':1,'source':'parking_sensor','session':session,
                'seq':seq,'slots':dict.fromkeys(SLOT_IDS,False) if values is None else values}
    def test_initial_full_snapshot_needs_no_edge(self):
        p=ParkingState();self.assertEqual(p.current(0)['unknown'],10)
        self.assertTrue(p.accept(self.message(),0))
        self.assertEqual(p.current(0)['free'],10);self.assertEqual(p.current(0)['guide'],'A1')
    def test_occupied_unknown_and_full_are_distinct(self):
        values=dict.fromkeys(SLOT_IDS,True);values['B1']=None
        p=ParkingState();p.accept(self.message(values=values),0)
        self.assertEqual((p.current(1)['free'],p.current(1)['unknown'],p.current(1)['guide']),(0,1,'未知'))
        values['B1']=True;p.accept(self.message(2,values=values),1)
        self.assertEqual(p.current(1)['guide'],'已满')
    def test_controller_text_and_link(self):
        p=ParkingState();self.assertEqual(p.counts_text(0),'车位数据未连接')
        self.assertEqual(p.guide_text(0),'车位引导暂不可用');self.assertFalse(p.link_online(0))
        values=dict.fromkeys(SLOT_IDS,True);values['A3']=False;values['B5']=None
        p.accept(self.message(values=values),0)
        self.assertEqual(p.counts_text(1),'空闲 1/10   占用 8   未知 1')
        self.assertEqual(p.guide_text(1),'请前往 A3 车位');self.assertTrue(p.link_online(1))
        self.assertEqual(p.guide_text(20),'车位引导暂不可用');self.assertEqual(p.counts_text(20),'车位检测离线，状态未知')
        p.accept({'type':'parking_probe','source':'parking_sensor','session':'boot12345678','id':'probe-12345'},30)
        self.assertTrue(p.link_online(31));self.assertEqual(p.current(31)['free'],0)

    def test_timeout_and_heartbeat(self):
        p=ParkingState();p.accept(self.message(),0)
        self.assertTrue(p.current(14.99)['online']);self.assertFalse(p.current(15)['online'])
        self.assertEqual(p.current(15)['free'],0);self.assertEqual(p.current(15)['unknown'],10)
        p.accept(self.message(2),16);self.assertTrue(p.current(16)['online'])
    def test_offline_and_retained_messages(self):
        p=ParkingState();self.assertFalse(p.accept(self.message(),0,True))
        p.accept(self.message(),1)
        self.assertTrue(p.accept({'type':'parking_presence','source':'parking_sensor','session':'boot12345678','status':'offline'},2))
        self.assertFalse(p.current(2)['online']);self.assertEqual(p.current(2)['unknown'],10)
    def test_duplicates_old_session_and_bad_schema(self):
        p=ParkingState();p.accept(self.message(10),0)
        self.assertFalse(p.accept(self.message(9),1));self.assertFalse(p.accept(self.message(10),1))
        p.accept(self.message(0,'newboot12345'),2)
        self.assertFalse(p.accept(self.message(100),3))
        for bad in (dict(self.message(),seq=True),self.message(values={'A1':False}),
                    self.message(values=dict.fromkeys(SLOT_IDS,'free'))):
            self.assertFalse(p.accept(bad,4))

class DebounceTests(unittest.TestCase):
    def test_bounce_and_stable_transition(self):
        d=SlotDebouncer(('A1',))
        d.update({'A1':False},0);d.update({'A1':False},100);d.update({'A1':True},200)
        d.update({'A1':True},300);d.update({'A1':True},400)
        self.assertIsNone(d.values['A1'])
        self.assertTrue(d.update({'A1':True},500));self.assertTrue(d.values['A1'])
        self.assertFalse(d.update({'A1':False},550));self.assertTrue(d.values['A1'])
    def test_long_sample_gap_and_read_error(self):
        d=SlotDebouncer(('A1',))
        d.update({'A1':False},0);d.update({'A1':False},1000)
        self.assertIsNone(d.values['A1'])
        for t in (1100,1200,1300):d.update({'A1':False},t)
        self.assertFalse(d.values['A1']);d.update({'A1':None},1400)
        self.assertIsNone(d.values['A1'])

if __name__=='__main__':unittest.main()
