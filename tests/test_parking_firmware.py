# 功能：模拟ESP32启动、无边沿首次上报、定时全量上报、网络失败重连和ticks回绕。
# 用法：python3 -m unittest discover -s tests；fake硬件仅用于验证固件主循环，不代表实机测试。
import importlib.util
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch,mock_open
ROOT=Path(__file__).resolve().parents[1]

class FirmwareLoopTests(unittest.TestCase):
    def run_board(self,fail_first=False):
        spec=importlib.util.spec_from_file_location('parking_debounce',ROOT/'firmware/parking_sensor/debounce.py')
        debounce=importlib.util.module_from_spec(spec);spec.loader.exec_module(debounce)
        config=json.loads((ROOT/'firmware/parking_sensor/config.example.json').read_text())
        config.update(wifi_ssid='unit-test',wifi_password='unit-test',mqtt_host='192.0.2.1')
        sent=[];created=[]
        class Clock:
            elapsed=0
            def ticks_ms(self):return ((1<<30)-100+self.elapsed)%(1<<30)
            def ticks_diff(self,a,b):return (a-b+(1<<29))%(1<<30)-(1<<29)
            def sleep_ms(self,ms):
                self.elapsed+=ms
                if self.elapsed>=6000:raise KeyboardInterrupt
        class Pin:
            IN=0;PULL_UP=1
            def __init__(self,number,*args):self.number=number
            def value(self):return 0 if self.number==13 else 1  # A1 = GPIO13 occupied
        class WLAN:
            def active(self,value):pass
            def isconnected(self):return True
            def ifconfig(self):return ('192.0.2.2','','','')
        class Client:
            def __init__(self,*args,**kwargs):
                self.sock=SimpleNamespace(settimeout=lambda n:None,close=lambda:None)
                self.index=len(created);created.append(self)
            def set_callback(self,callback):self.callback=callback
            def set_last_will(self,*args,**kwargs):pass
            def connect(self,timeout=None):
                if fail_first and self.index==0:raise OSError('test connection failure')
            def subscribe(self,*args,**kwargs):pass
            def check_msg(self):pass
            def publish(self,topic,payload,**kwargs):sent.append(json.loads(payload))
            def disconnect(self):pass
        modules={'time':Clock(),'network':SimpleNamespace(STA_IF=0,WLAN=lambda mode:WLAN()),
                 'machine':SimpleNamespace(Pin=Pin,unique_id=lambda:b'board1'),
                 'debounce':debounce,'umqtt':SimpleNamespace(),
                 'umqtt.simple':SimpleNamespace(MQTTClient=Client,MQTTException=type('MQTTException',(Exception,),{}))}
        with patch.dict(sys.modules,modules):
            spec=importlib.util.spec_from_file_location('esp_parking_main',ROOT/'firmware/parking_sensor/main.py')
            firmware=importlib.util.module_from_spec(spec);spec.loader.exec_module(firmware)
            with patch('builtins.open',mock_open(read_data=json.dumps(config))),patch('builtins.print'):
                with self.assertRaises(KeyboardInterrupt):firmware.main()
        return created,[m for m in sent if m['type']=='parking_state']
    def test_no_edge_startup_and_periodic_refresh(self):
        clients,frames=self.run_board()
        self.assertEqual(len(clients),1);self.assertGreaterEqual(len(frames),3)
        self.assertTrue(all(v is None for v in frames[0]['slots'].values()))
        self.assertTrue(frames[-1]['slots']['A1']);self.assertFalse(frames[-1]['slots']['B5'])
        self.assertEqual(frames[-1]['slots'],frames[-2]['slots'])
        self.assertGreater(frames[-1]['seq'],frames[-2]['seq'])
    def test_reconnect_sends_full_state_without_new_sensor_edge(self):
        clients,frames=self.run_board(True)
        self.assertEqual(len(clients),2);self.assertGreaterEqual(len(frames),1)
        self.assertEqual(len(frames[0]['slots']),10)
        self.assertTrue(frames[0]['slots']['A1'])
        self.assertFalse(frames[0]['slots']['A2'])

if __name__=='__main__':unittest.main()
