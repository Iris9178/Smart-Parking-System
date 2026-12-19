# 功能：验证控制端状态顺序、入库后复位、重复消息去重及照片分片重组。
# 使用：python3 -m unittest discover -s tests；不需要开发板或网络。
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from controller_protocol import Dashboard, PhotoAssembler, make_photo_parts

class DashboardTests(unittest.TestCase):
    def event(self,stage,visit='a'):
        return {'type':'plate' if stage=='plate' else 'workflow','id':visit if stage=='plate' else stage,
                'visit':visit,'stage':stage,'plate':'京A12345','uid':'123'}
    def test_register_park_and_reset_exactly_three_seconds(self):
        d=Dashboard()
        for stage in ('plate','card','servo'):self.assertTrue(d.apply(self.event(stage),0))
        self.assertEqual(d.status,'已登记')
        self.assertTrue(d.apply(self.event('parked'),1));self.assertEqual(d.status,'已入库')
        self.assertFalse(d.tick(3.99));self.assertTrue(d.tick(4));self.assertEqual(d.plate,'--')
        self.assertFalse(d.apply(self.event('plate'),4));self.assertIsNone(d.visit)
    def test_duplicate_does_not_extend_reset_and_rank_never_regresses(self):
        d=Dashboard();d.apply(self.event('servo'),0)
        self.assertFalse(d.apply(self.event('card'),1));self.assertEqual(d.status,'已登记')
        d.apply(self.event('parked'),2);d.apply(self.event('parked'),3)
        self.assertFalse(d.tick(4.99));self.assertTrue(d.tick(5))
    def test_new_visit_not_cleared_by_old_timer(self):
        d=Dashboard();d.apply(self.event('parked'),0);d.apply(self.event('plate','b'),1)
        self.assertFalse(d.tick(2));self.assertEqual(d.visit,'b')
        self.assertFalse(d.apply(self.event('parked'),3))

class ChunkTests(unittest.TestCase):
    def test_reordered_duplicate_and_small_messages(self):
        import json
        text='abcd'*5000;parts=make_photo_parts('v',text);a=PhotoAssembler()
        self.assertTrue(all(len(json.dumps(p))<1400 for p in parts))
        self.assertIsNone(a.accept(parts[0],'v',0));self.assertIsNone(a.accept(parts[0],'v',1))
        result=None
        for part in reversed(parts):result=a.accept(part,'v',2)
        self.assertEqual(result,text)
    def test_cross_vehicle_corruption_bounds_and_timeout(self):
        parts=make_photo_parts('v','ab'*1000);a=PhotoAssembler()
        self.assertIsNone(a.accept(parts[0],'other',0));self.assertEqual(a.parts,{})
        self.assertIsNone(a.accept(dict(parts[0],total=100000),'v',0))
        a.accept(parts[0],'v',0)
        self.assertIsNone(a.accept(parts[1],'v',21))
        self.assertIsNone(a.accept(dict(parts[0],data='x'*1000),'v',22))
        self.assertEqual(a.parts,{})

if __name__=='__main__':unittest.main()
