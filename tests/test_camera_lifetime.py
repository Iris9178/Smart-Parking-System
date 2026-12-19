import sys
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from entry_workflow import LatestCamera

class CameraLifetimeTests(unittest.TestCase):
    def test_multiple_visits_use_one_capture_and_idle_has_no_frame(self):
        stop=threading.Event()
        cfg={'camera_index':0,'camera_width':320,'camera_height':240,'camera_fps':30}
        with patch('threading.Thread.start'):
            camera=LatestCamera(cfg,stop)
        changes=[None,'car1',None,'car2',None]
        class Capture:
            reads=0
            releases=0
            def set(self,*args):return True
            def get(self,*args):return 30
            def isOpened(self):return True
            def read(self):
                self.reads+=1
                if self.reads<=len(changes):
                    camera.activate(changes[self.reads-1])
                else:stop.set()
                return True,object()
            def release(self):self.releases+=1
        cap=Capture();opens=[]
        def create(index):opens.append(index);return cap
        fake=SimpleNamespace(VideoCapture=create,VideoWriter_fourcc=lambda *a:0,
             CAP_PROP_FOURCC=1,CAP_PROP_BUFFERSIZE=2,CAP_PROP_FRAME_WIDTH=3,
             CAP_PROP_FRAME_HEIGHT=4,CAP_PROP_FPS=5)
        with patch.dict(sys.modules,cv2=fake):camera.run()
        self.assertEqual(len(opens),1)
        self.assertEqual(cap.releases,1)  # shutdown only
        self.assertGreater(cap.reads,4)
        self.assertIsNone(camera.snapshot()[0])

if __name__=='__main__':unittest.main()
