import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from plate_runtime import PlateRuntime

class PlateFlowTests(unittest.TestCase):
    def runtime(self,sensor):
        with patch('threading.Thread.start'):
            return PlateRuntime({},sensor,threading.Event())

    def test_offline_click_does_not_start_camera(self):
        p=self.runtime(True);p.click.set();p.tick(False,lambda x:None,now=0)
        self.assertTrue(p.jobs.empty());self.assertFalse(p.busy)

    def test_recognized_retry_ack_and_completion(self):
        p=self.runtime(True);sent=[]
        p.results.put(('recognized','京A12345'));p.tick(True,sent.append,now=0)
        self.assertEqual(len(sent),1)
        event=sent[0]
        p.tick(True,sent.append,now=4);self.assertEqual(len(sent),1)
        p.tick(True,sent.append,now=5);self.assertEqual(len(sent),2)
        self.assertEqual(sent[0]['id'],sent[1]['id'])
        p.receive({'type':'plate_ack','id':'wrong','status':'played'},sent.append)
        self.assertIsNotNone(p.pending)
        p.receive({'type':'plate_ack','id':event['id'],'status':'received'},sent.append)
        self.assertIsNotNone(p.pending)
        p.receive({'type':'plate_ack','id':event['id'],'status':'played'},sent.append)
        self.assertIsNone(p.pending)

    def test_controller_deduplicates_and_returns_final_ack(self):
        p=self.runtime(False);sent=[]
        event={'type':'plate','version':1,'source':'entry','id':'a'*32,'plate':'京A12345'}
        p.receive(event,sent.append);p.receive(event,sent.append)
        self.assertEqual(p.jobs.qsize(),1)
        p.results.put(('played',event['id']));p.tick(True,sent.append,now=0)
        p.receive(event,sent.append)
        self.assertEqual(sent[-1]['status'],'played')
        self.assertEqual(p.jobs.qsize(),1)

    def test_speech_failure_and_delivery_timeout(self):
        p=self.runtime(False);sent=[]
        p.results.put(('error',('speech',{'id':'b'*32},'音箱不可用')))
        p.tick(True,sent.append,now=0)
        self.assertEqual(sent[-1]['status'],'failed')
        e=self.runtime(True);e.results.put(('recognized','京A12345'))
        e.tick(False,sent.append,now=0);e.tick(False,sent.append,now=75)
        self.assertIsNone(e.pending);self.assertIn('未知',e.status)

if __name__=='__main__':
    unittest.main()
