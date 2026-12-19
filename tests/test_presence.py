# 功能：验证控制端区分历史在线记录、实时上线和不同入口进程的离线遗嘱。
# 运行：python3 -m unittest discover -s tests
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from entry_workflow import PresenceView

class PresenceTests(unittest.TestCase):
    def report(self,status='online',session='new'):
        return {'type':'presence','source':'entry','status':status,'session':session}

    def test_retained_online_not_live(self):
        p=PresenceView();self.assertTrue(p.accept(self.report(),True))
        self.assertIn('待确认',p.label);self.assertIsNone(p.last)
        p.accept(self.report(),False)
        self.assertEqual(p.label,'入口MQTT在线');self.assertIsNotNone(p.last)

    def test_old_process_will_does_not_override_new_process(self):
        p=PresenceView();p.accept(self.report())
        self.assertFalse(p.accept(self.report('offline','old')))
        self.assertEqual(p.label,'入口MQTT在线')
        self.assertTrue(p.accept(self.report('offline')))
        self.assertEqual(p.label,'入口MQTT离线')

    def test_bad_report_ignored(self):
        p=PresenceView();self.assertFalse(p.accept({'status':'online'}))
        self.assertEqual(p.label,'等待入口连接')

if __name__=='__main__':unittest.main()
