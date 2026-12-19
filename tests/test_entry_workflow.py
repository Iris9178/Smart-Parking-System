import sys
import tempfile
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from entry_workflow import Visit, trim_photos

class WorkflowTests(unittest.TestCase):
    def arrive(self,v,t=0):
        v.distance(5,t);v.distance(5,t+1);v.distance(5,t+2)

    def test_idle_and_two_second_arrival(self):
        v=Visit()
        for d in (None,10,11,400):
            v.distance(d,0);self.assertIsNone(v.capture());self.assertFalse(v.card())
        v.distance(9.9,1);v.distance(9.9,2.9);self.assertIsNone(v.capture())
        v.distance(9.9,3);self.assertIsNotNone(v.capture())

    def test_arrival_interruption_resets_timer(self):
        v=Visit();v.distance(5,0);v.distance(None,1)
        v.distance(5,2);v.distance(5,3.9);self.assertIsNone(v.id)
        v.distance(5,4);self.assertIsNotNone(v.id)

    def test_complete_cycle_without_any_controller_ack(self):
        v=Visit();self.arrive(v)
        self.assertFalse(v.card());token=v.capture()
        self.assertIsNone(v.capture());self.assertTrue(v.recognized(token))
        self.assertEqual(v.phase,'card');self.assertTrue(v.card())
        self.assertFalse(v.card());self.assertIsNone(v.capture())
        self.assertIsNone(v.distance(15,4));self.assertIsNone(v.distance(15,6.99))
        self.assertEqual(v.distance(15,7),'close');self.assertIsNone(v.id)
        self.assertIsNone(v.distance(15,8))

    def test_old_result_does_not_apply_to_next_car(self):
        v=Visit();self.arrive(v);old=v.capture()
        v.distance(15,3);v.distance(15,6);self.arrive(v,7);new=v.capture()
        self.assertNotEqual(old,new);self.assertFalse(v.recognized(old))
        self.assertTrue(v.recognized(new))

    def test_brief_fluctuation_preserves_visit_but_blocks_card(self):
        v=Visit();self.arrive(v);token=v.capture();v.distance(15,3)
        self.assertTrue(v.recognized(token));self.assertFalse(v.card())
        v.distance(5,4);self.assertEqual(v.id,token);self.assertTrue(v.card())

    def test_invalid_echo_never_closes_and_return_cancels_countdown(self):
        v=Visit();v.opened=True
        v.distance(15,1);v.distance(None,2)
        self.assertIsNone(v.distance(None,20));self.assertTrue(v.opened)
        v.distance(15,21);v.distance(5,22);v.distance(15,23)
        self.assertIsNone(v.distance(15,25.9))
        self.assertEqual(v.distance(15,26),'close');self.assertFalse(v.opened)

    def test_auto_mode_persists_between_visits_not_restarts(self):
        v=Visit();self.assertFalse(v.auto);v.auto=True
        self.arrive(v);v.distance(15,3);v.distance(15,6);self.arrive(v,7)
        self.assertTrue(v.auto);self.assertFalse(Visit().auto)

    def test_retention_only_deletes_application_photos(self):
        with tempfile.TemporaryDirectory() as folder:
            p=Path(folder)
            for i in range(15):(p/('parking_%03d.jpg'%i)).write_bytes(b'jpeg')
            (p/'unrelated.jpg').write_bytes(b'keep')
            trim_photos(p)
            self.assertEqual(len(list(p.glob('parking_*.jpg'))),10)
            self.assertTrue((p/'unrelated.jpg').exists())
            trim_photos(p,9);self.assertEqual(len(list(p.glob('parking_*.jpg'))),9)

if __name__=='__main__':unittest.main()
