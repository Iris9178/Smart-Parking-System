# 功能：本地模拟Arduino核心验证ESP32最小MQTT测试的报文、确认回执和边界；不代替板端编译。
# 用法：unittest discover；需要clang++或g++，缺少时跳过C++主机测试。
import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
from parking_state import ParkingState

class ProbeReceiptTests(unittest.TestCase):
    def test_probe_confirms_connectivity_without_creating_fake_free_spaces(self):
        p=ParkingState()
        msg={'type':'parking_probe','source':'parking_sensor','session':'testboot12345','id':'testboot12345-1'}
        self.assertTrue(p.accept(msg,0));self.assertEqual(p.probe_id,msg['id'])
        self.assertIn('通信正常',p.summary(9))
        self.assertEqual(p.current(9)['unknown'],10);self.assertEqual(p.current(9)['free'],0)
        self.assertNotIn('通信正常',p.summary(10))
    def test_retained_and_bad_probe_not_confirmed(self):
        p=ParkingState();msg={'type':'parking_probe','source':'parking_sensor','session':'testboot12345','id':'testboot12345-1'}
        self.assertFalse(p.accept(msg,0,True));self.assertFalse(p.accept(dict(msg,id=''),0))
        self.assertIsNone(p.probe_seen)

class ArduinoProbeTests(unittest.TestCase):
    def test_protocol_with_host_arduino_mocks(self):
        compiler=shutil.which('clang++') or shutil.which('g++')
        if compiler is None:self.skipTest('No host C++ compiler')
        with tempfile.TemporaryDirectory() as folder:
            executable=str(Path(folder)/'probe')
            subprocess.run([compiler,'-std=c++11','-I',str(ROOT/'tests/esp32_probe_host'),
                            '-include',str(ROOT/'firmware/parking_sensor/network_probe.ino'),
                            str(ROOT/'tests/esp32_probe_host/protocol_test.cpp'),'-o',executable],
                           check=True,capture_output=True,text=True)
            result=subprocess.run([executable],check=True,capture_output=True,text=True)
            self.assertIn('PASS:',result.stdout)
    def test_real_parking_with_host_arduino_mocks(self):
        compiler=shutil.which('clang++') or shutil.which('g++')
        if compiler is None:self.skipTest('No host C++ compiler')
        with tempfile.TemporaryDirectory() as folder:
            executable=str(Path(folder)/'parking')
            subprocess.run([compiler,'-std=c++11','-DPARKING_OCCUPANCY',
                            '-I',str(ROOT/'tests/esp32_probe_host'),'-I',str(ROOT/'firmware/parking_sensor'),
                            '-include',str(ROOT/'firmware/parking_sensor/network_probe.ino'),
                            str(ROOT/'tests/esp32_probe_host/protocol_test.cpp'),'-o',executable],
                           check=True,capture_output=True,text=True)
            result=subprocess.run([executable],check=True,capture_output=True,text=True)
            self.assertIn('PASS: real slot debounce',result.stdout)

    def test_upload_template_and_config_rendering(self):
        config=json.loads((ROOT/'configs/esp32-upload-config.json').read_text())
        project=json.loads((ROOT/'configs/esp32-upload-project.json').read_text())
        self.assertEqual(config['appInfo']['id'],'upload')
        self.assertIn('dev-DFRobot-Esp32@0.0.2',project['extensions'])
        spec=importlib.util.spec_from_file_location('probe_builder',ROOT/'tools/build_esp32_probe.py')
        builder=importlib.util.module_from_spec(spec);spec.loader.exec_module(builder)
        source=(ROOT/'firmware/parking_sensor/network_probe.ino').read_text()
        rendered=builder.render(source,{'wifi_ssid':'test"ssid','mqtt_host':'192.0.2.1'})
        self.assertIn('test\\"ssid',rendered)
        with self.assertRaises(ValueError):builder.render(source,{'mqtt_port':0})

if __name__=='__main__':unittest.main()
