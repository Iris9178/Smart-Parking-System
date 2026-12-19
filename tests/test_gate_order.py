# 功能：锁定道闸动作顺序——识别后刷卡（或会员/手动放行）时立即抬杆，车辆离开连续3秒后才落杆。
# 用法：python3 -m unittest discover -s tests；不需要开发板。
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from entry_workflow import Visit

class GateOrderTests(unittest.TestCase):
    def ready_for_card(self):
        v=Visit(delay=3,arrival_delay=2)
        for t in (0,1,2):self.assertIsNone(v.distance(5,t))
        visit=v.capture();self.assertTrue(v.recognized(visit))
        self.assertEqual(v.phase,'card');return v

    def test_card_opens_while_vehicle_is_still_near(self):
        v=self.ready_for_card()
        self.assertTrue(v.near)
        # Card swipe (also used for member and manual release paths) -> open immediately.
        self.assertTrue(v.card());self.assertEqual((v.phase,v.opened),('open',True))
        # Vehicle still at the gate: no close is ever produced.
        for t in (3,4,5,6):self.assertIsNone(v.distance(5,t))

    def test_close_only_after_three_seconds_of_absence(self):
        v=self.ready_for_card();v.card()
        self.assertIsNone(v.distance(30,10));self.assertIsNone(v.distance(30,12.9))
        self.assertEqual(v.distance(30,13),'close');self.assertFalse(v.opened)
        self.assertIsNone(v.distance(30,20))  # close is issued once

    def test_no_open_after_vehicle_left(self):
        v=self.ready_for_card()
        v.distance(30,3)  # vehicle drives away before swiping
        self.assertFalse(v.near);self.assertFalse(v.card());self.assertFalse(v.opened)
        self.assertIsNone(v.distance(30,6))  # nothing to close: gate never opened

    def test_hardware_open_angle_is_used_for_open_command(self):
        import entry_workflow as w
        src=Path(w.__file__).read_text()
        self.assertIn("servo.angle(CONFIG['gate_open_angle'] if command == 'open' else CONFIG['gate_closed_angle'])",src)
