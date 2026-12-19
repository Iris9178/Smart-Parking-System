# 功能：验证管理端信标格式、解析、广播地址选择与“断开满5秒才改连”的策略，并做一次本机UDP收发。
# 用法：python3 -m unittest discover -s tests；不需要开发板。
import json
import socket
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from entry_workflow import controller_beacon, parse_beacon, broadcast_targets, should_switch_host

class DiscoveryTests(unittest.TestCase):
    def test_beacon_round_trip_and_rejects(self):
        self.assertEqual(parse_beacon(controller_beacon(1883)),1883)
        self.assertIn(b'"type":"parking_controller"',controller_beacon(1883))
        for bad in (b'not json',b'[]',b'{"type":"other"}',b'{"type":"parking_controller","mqtt_port":0}',
                    b'{"type":"parking_controller","mqtt_port":"1883"}',b'\xff\xfe'):
            self.assertIsNone(parse_beacon(bad))
    def test_broadcast_targets_only_wifi(self):
        ip=json.dumps([{'ifname':'lo','addr_info':[{'local':'127.0.0.1'}]},
                       {'ifname':'usb0','addr_info':[{'local':'10.1.2.3','broadcast':'10.1.2.255'}]},
                       {'ifname':'wlan0','addr_info':[{'local':'172.20.10.5','broadcast':'172.20.10.15'}]}])
        self.assertEqual(broadcast_targets(ip),['172.20.10.15','255.255.255.255'])
        self.assertEqual(broadcast_targets('garbage'),['255.255.255.255'])
    def test_switch_policy(self):
        self.assertFalse(should_switch_host('10.0.0.2','172.20.10.2',True,None,100))      # connected: stay
        self.assertFalse(should_switch_host('10.0.0.2','172.20.10.2',False,98,100))       # lost <5s
        self.assertTrue(should_switch_host('10.0.0.2','172.20.10.2',False,95,100))        # lost >=5s
        self.assertFalse(should_switch_host('172.20.10.2','172.20.10.2',False,0,100))     # same host
        self.assertFalse(should_switch_host('10.0.0.2','',False,0,100))
    def test_local_udp_delivery(self):
        rx=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);rx.bind(('127.0.0.1',0));rx.settimeout(2)
        tx=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        tx.sendto(controller_beacon(1883),rx.getsockname())
        data,addr=rx.recvfrom(512);rx.close();tx.close()
        self.assertEqual((parse_beacon(data),addr[0]),(1883,'127.0.0.1'))
