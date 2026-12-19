# 功能：验证入口出口30秒状态查询、5秒超时、旧回复及离线状态显示。
# 运行：python3 -m unittest discover -s tests；无需网络和开发板。
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from controller_protocol import NodeMonitor

class NodeMonitorTests(unittest.TestCase):
    def report(self,source='entry',nonce=None):
        return {'type':'node_state','source':source,'session':'s','request_id':nonce,
                'vehicle':True,'registered':True,'allowed':True,'done':False}
    def test_schedule_and_independent_timeouts(self):
        m=NodeMonitor();q=m.poll(0)
        self.assertIsNone(m.poll(29.9))
        self.assertTrue(m.accept(self.report(nonce=q['request_id'])))
        m.expire(5)
        self.assertTrue(m.nodes['entry']['online']);self.assertFalse(m.nodes['exit']['online'])
        self.assertIsNotNone(m.poll(30));m.expire(35)
        self.assertFalse(m.nodes['entry']['online'])
    def test_exit_reply_and_no_fabricated_offline_values(self):
        m=NodeMonitor();q=m.poll(0)
        self.assertIn('未知',m.row('exit'))
        m.accept(self.report('exit',q['request_id']))
        self.assertEqual(m.row('exit'),'有车辆 / 已登记 / 允许通行')
        self.assertFalse(m.nodes['entry']['online'])
    def test_retained_stale_and_bad_values(self):
        m=NodeMonitor();q=m.poll(0)
        self.assertFalse(m.accept(self.report(nonce=q['request_id']),True))
        m.poll(30)
        self.assertFalse(m.accept(self.report(nonce=q['request_id'])))
        self.assertFalse(m.accept(dict(self.report(),vehicle='yes')))
        self.assertTrue(m.accept(self.report()))
        self.assertFalse(m.nodes['entry']['reply'])
    def test_offline_old_session_ignored(self):
        m=NodeMonitor();m.accept(self.report())
        self.assertFalse(m.accept({'type':'presence','source':'entry','status':'offline','session':'old'}))
        self.assertTrue(m.accept({'type':'presence','source':'entry','status':'offline','session':'s'}))
        self.assertFalse(m.nodes['entry']['online'])

if __name__=='__main__':unittest.main()
