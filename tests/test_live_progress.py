# 功能：验证控制端实时检测/识别提示、登记后防回退、入库3秒复位与离车取消。
# 用法：python3 -m unittest discover -s tests；不依赖开发板。
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from controller_protocol import Dashboard, gate_open_flags

class ProgressTests(unittest.TestCase):
    def snapshot(self,phase,visit='a',**values):
        return dict({'type':'node_state','source':'entry','phase':phase,'visit':visit},**values)
    def test_controller_lane_texts(self):
        d=Dashboard();self.assertEqual(d.lane(),('欢迎光临','idle'))
        d.observe(self.snapshot('preview'));self.assertEqual(d.lane()[0],'检测到车辆')
        d.observe(self.snapshot('ocr'));self.assertEqual(d.lane()[0],'车牌识别中')
        d.apply({'type':'plate','id':'a','plate':'京A12345'},0);self.assertEqual(d.lane()[0],'等待入库')
        d.apply({'type':'workflow','visit':'a','stage':'card'},1);self.assertEqual(d.lane()[0],'等待入库')
        d.apply({'type':'workflow','visit':'a','stage':'parked'},3);self.assertEqual(d.lane(),('入库成功','done'))
        d.tick(6);self.assertEqual(d.lane()[0],'欢迎光临')
        e=Dashboard('exit');self.assertEqual(e.lane()[0],'一路顺风')
        e.observe(dict(self.snapshot('preview',visit='b'),source='exit',recognition_error=True))
        self.assertEqual(e.lane()[0],'识别失败 请重拍')
        e.apply({'type':'plate','id':'b','plate':'沪B67890','source':'exit'},0);self.assertEqual(e.lane()[0],'等待出库')
        e.apply({'type':'workflow','visit':'b','stage':'exited','source':'exit'},1);self.assertEqual(e.lane()[0],'出库成功')
    def test_leaving_then_two_second_reset(self):
        d=Dashboard(reset_delay=2)
        d.observe(self.snapshot('preview'));d.apply({'type':'plate','id':'a','plate':'京A12345'},0)
        d.apply({'type':'workflow','visit':'a','stage':'servo'},1);self.assertEqual(d.lane()[0],'等待入库')
        self.assertTrue(d.observe(self.snapshot('open',leaving=True)));self.assertEqual(d.lane(),('正在入库','busy'))
        d.observe(self.snapshot('open',leaving=False));self.assertEqual(d.lane()[0],'等待入库')
        d.observe(self.snapshot('idle',visit=None));self.assertEqual(d.lane()[0],'正在入库')
        d.apply({'type':'workflow','visit':'a','stage':'parked'},5);self.assertEqual(d.lane()[0],'入库成功')
        self.assertFalse(d.tick(6.99));self.assertTrue(d.tick(7));self.assertEqual(d.lane()[0],'欢迎光临')
    def test_member_lane(self):
        d=Dashboard('exit',reset_delay=2)
        d.apply({'type':'plate','id':'m','plate':'京A88888','member':True,'source':'exit'},0)
        self.assertEqual(d.lane(),('欢迎会员用户','done'))
        d.apply({'type':'workflow','visit':'m','stage':'exited','source':'exit'},3);self.assertEqual(d.lane()[0],'出库成功')
        d.tick(5);self.assertFalse(d.member);self.assertEqual(d.lane()[0],'一路顺风')
    def test_welcome_detect_recognize_plate_register_park_reset(self):
        d=Dashboard();self.assertEqual(d.status,'欢迎光临')
        d.observe(self.snapshot('preview'));self.assertEqual(d.status,'检测到车辆')
        d.observe(self.snapshot('ocr'));self.assertEqual(d.status,'识别中')
        d.apply({'type':'plate','id':'a','plate':'京A12345'},0)
        self.assertEqual((d.status,d.plate),('识别成功','京A12345'))
        d.apply({'type':'workflow','visit':'a','stage':'card'},1);self.assertEqual(d.status,'已登记')
        d.apply({'type':'workflow','visit':'a','stage':'servo'},2);self.assertEqual(d.status,'已登记')
        d.apply({'type':'workflow','visit':'a','stage':'parked'},3)
        self.assertFalse(d.tick(5.99));self.assertEqual(d.status,'已入库')
        self.assertTrue(d.tick(6));self.assertEqual((d.status,d.plate),('欢迎光临','--'))
    def test_stale_snapshot_cannot_overwrite_registered_or_parked(self):
        d=Dashboard();d.apply({'type':'workflow','visit':'a','stage':'card'},0)
        d.observe(self.snapshot('ocr'));self.assertEqual(d.status,'已登记')
        d.apply({'type':'workflow','visit':'a','stage':'parked'},1)
        d.observe(self.snapshot('idle',None));self.assertEqual(d.status,'已入库')
        d.tick(4);self.assertFalse(d.observe(self.snapshot('preview')))
        self.assertEqual(d.status,'欢迎光临')
    def test_departure_before_registration_resets_and_ignores_late_result(self):
        d=Dashboard();d.observe(self.snapshot('ocr'))
        self.assertTrue(d.observe(self.snapshot('idle',None)))
        self.assertEqual(d.status,'欢迎光临')
        self.assertFalse(d.apply({'type':'plate','id':'a','plate':'京A12345'},2))
    def test_retry_failure_and_exit_snapshot(self):
        d=Dashboard();d.observe(self.snapshot('preview',recognition_error=True))
        self.assertEqual(d.status,'识别失败，请重拍')
        d.observe(self.snapshot('ocr'));self.assertEqual(d.status,'识别中')
        self.assertFalse(d.observe({'source':'exit','phase':'idle','visit':None}))
        self.assertEqual(d.status,'识别中')
    def test_gate_flags_follow_servo_and_parked(self):
        d=Dashboard();e=Dashboard('exit')
        self.assertEqual(gate_open_flags({'entry':d,'exit':e}),{'entry':False,'exit':False})
        d.apply({'type':'workflow','visit':'a','stage':'servo'},0)
        e.apply({'type':'workflow','visit':'b','stage':'servo'},0)
        self.assertEqual(gate_open_flags({'entry':d,'exit':e}),{'entry':True,'exit':True})
        d.apply({'type':'workflow','visit':'a','stage':'parked'},1)
        e.apply({'type':'workflow','visit':'b','stage':'exited'},1)
        self.assertEqual(gate_open_flags({'entry':d,'exit':e}),{'entry':False,'exit':False})

if __name__=='__main__':unittest.main()
