# 功能：验证出口完整展示流程与出入口状态互不覆盖。
# 运行：python3 -m unittest discover -s tests；不依赖开发板。
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from controller_protocol import Dashboard, NodeMonitor

class ExitFlowTests(unittest.TestCase):
    def test_exit_completion_and_three_second_reset(self):
        d=Dashboard('exit')
        d.observe({'source':'exit','visit':'x','phase':'preview'})
        self.assertEqual(d.status,'检测到车辆')
        d.observe({'source':'exit','visit':'x','phase':'ocr'})
        self.assertEqual(d.status,'识别中')
        d.apply({'type':'plate','source':'exit','id':'x','plate':'京A12345'},0)
        for stage in ('card','servo'):
            d.apply({'type':'workflow','source':'exit','visit':'x','stage':stage},1)
        self.assertEqual(d.status,'已登记')
        d.apply({'type':'workflow','source':'exit','visit':'x','stage':'exited'},2)
        self.assertEqual(d.status,'已出库');self.assertFalse(d.tick(4.99))
        self.assertTrue(d.tick(5));self.assertEqual(d.status,'欢迎光临')
    def test_entry_and_exit_are_isolated(self):
        entry,exit=Dashboard(),Dashboard('exit')
        entry.observe({'source':'entry','visit':'a','phase':'ocr'})
        event={'type':'workflow','source':'exit','visit':'b','stage':'exited','plate':'京B12345'}
        self.assertFalse(entry.apply(event,0));self.assertTrue(exit.apply(event,0))
        exit.tick(3);self.assertEqual(entry.status,'识别中');self.assertEqual(entry.visit,'a')
    def test_both_nodes_answer_same_poll_independently(self):
        m=NodeMonitor();q=m.poll(0)
        for source in ('entry','exit'):
            m.accept({'type':'node_state','source':source,'session':source,'request_id':q['request_id'],
                      'vehicle':False,'registered':False,'allowed':False,'done':False})
        m.expire(5)
        self.assertTrue(all(n['online'] for n in m.nodes.values()))

if __name__=='__main__':unittest.main()
