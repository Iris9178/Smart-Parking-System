# 功能：验证入口/出口大字提示、底部测距/刷卡/闸杆三栏文字与颜色映射。
# 用法：python3 -m unittest discover -s tests；不需要开发板。
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from entry_workflow import gate_headline, distance_view, card_view, gate_view

class GateDisplayTests(unittest.TestCase):
    def test_headlines(self):
        self.assertEqual(gate_headline('entry','idle',None,False,False,'',False)[0],'欢迎光临')
        self.assertEqual(gate_headline('exit','idle',None,False,False,'',False)[0],'一路顺风')
        self.assertEqual(gate_headline('entry','idle',None,True,False,'',False)[0],'检测到车辆')
        self.assertEqual(gate_headline('entry','preview','v',False,True,'',False)[0],'自动识别中')
        self.assertEqual(gate_headline('entry','preview','v',False,False,'识别失败:x',False),('识别失败 请重拍','error'))
        self.assertEqual(gate_headline('exit','card','v',False,False,'',False)[0],'请刷卡出场')
        self.assertEqual(gate_headline('exit','idle',None,False,False,'',True)[0],'出库成功')
        self.assertEqual(gate_headline('entry','card','v',False,False,'',False,False,True)[0],'欢迎会员用户')
        self.assertEqual(gate_headline('exit','open','v',False,False,'',False,False,True)[0],'欢迎会员用户')
        self.assertEqual(gate_headline('entry','open','v',False,False,'',False,True,True)[0],'正在入库')
        self.assertEqual(gate_headline('entry','open','v',False,False,'',False,True),('正在入库','busy'))
        self.assertEqual(gate_headline('exit','idle',None,False,False,'',False,True)[0],'正在出库')
    def test_info_columns(self):
        self.assertEqual(distance_view(None)[0],'--');self.assertEqual(distance_view(5.25),('5.2cm','#15803D'))
        self.assertEqual(distance_view(55.4)[0],'55cm')
        self.assertEqual(card_view('已刷卡:手动')[0],'手动放行');self.assertEqual(card_view('已刷卡:123')[0],'已刷卡')
        self.assertEqual(card_view('等待刷卡')[0],'请刷卡');self.assertEqual(card_view('硬件错误:OSError')[0],'读卡错误')
        self.assertEqual(card_view('休眠')[0],'未启用')
        self.assertEqual(gate_view('抬杆指令已执行')[0],'已抬杆');self.assertEqual(gate_view('休眠')[0],'待命')

class AnnouncementTests(unittest.TestCase):
    def test_texts(self):
        from entry_workflow import announcement, EXIT_SAFETY
        self.assertEqual(announcement('plate','entry','京A12345'),'欢迎光临，京A，1 2 3 4 5，请刷卡')
        self.assertEqual(announcement('card','entry'),'刷卡成功，请小心驾驶')
        self.assertEqual(announcement('member','entry','京A·88888'),'欢迎光临，尊贵的会员用户，京A，8 8 8 8 8，请小心驾驶')
        self.assertEqual(announcement('manual','entry'),'已手动放行，请小心驾驶')
        self.assertEqual(announcement('card','exit'),'刷卡成功，'+EXIT_SAFETY)
        self.assertTrue(announcement('member','exit','京A66666').endswith('亲人两行泪'))
        self.assertEqual(announcement('plate','exit','京A12345'),'祝您一路顺风，京A，1 2 3 4 5，请刷卡')
        self.assertTrue(announcement('member','exit','京A66666').startswith('祝您一路顺风，尊贵的会员用户'))
