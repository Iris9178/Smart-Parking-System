# -*- coding: utf-8 -*-
# 功能：验证共享WiFi自动配置、真实车位应用回执与非法回执拒绝。
# 运行：python3 -m unittest discover -s tests，无需开发板。
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
from parking_state import ParkingState,SLOT_IDS
spec=importlib.util.spec_from_file_location('esp_build_shared',ROOT/'tools/build_esp32_probe.py')
builder=importlib.util.module_from_spec(spec);spec.loader.exec_module(builder)

class SharedWiFiTests(unittest.TestCase):
    def test_common_wifi_overrides_stale_device_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'network.json'
            path.write_text(json.dumps({'wifi_ssid':'common-net','wifi_password':'unit-password'}))
            original={'wifi_ssid':'old-net','mqtt_host':'192.0.2.1'}
            result=builder.shared_wifi(original,path)
            self.assertEqual(result['wifi_ssid'],'common-net')
            self.assertEqual(result['wifi_password'],'unit-password')
            self.assertEqual(result['mqtt_host'],'192.0.2.1')
            self.assertEqual(original['wifi_ssid'],'old-net')
    def test_missing_profile_keeps_device_settings(self):
        with tempfile.TemporaryDirectory() as directory:
            original={'wifi_ssid':'unit-net'}
            self.assertEqual(builder.shared_wifi(original,Path(directory)/'missing.json'),original)
    def test_bad_shared_fields_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'network.json';path.write_text('{"wifi_password":123}')
            with self.assertRaises(ValueError):builder.shared_wifi({},path)

class AppliedReceiptTests(unittest.TestCase):
    def test_receipt_matches_accepted_snapshot(self):
        p=ParkingState()
        msg={'type':'parking_state','source':'parking_sensor','session':'boot12345678','seq':1,
             'version':1,'slots':dict.fromkeys(SLOT_IDS,False)}
        self.assertTrue(p.accept(msg,0))
        ack=p.acknowledgement(msg)
        self.assertEqual(ack['type'],'parking_state_ack')
        self.assertEqual(ack['id'],'boot12345678-1')
        self.assertEqual(ack['receiver'],'controller')
        self.assertIsNone(p.acknowledgement(dict(msg,seq=2)))
        self.assertIsNone(p.acknowledgement(dict(msg,session='otherboot123')))
    def test_no_receipt_for_unknown_unapplied_payload(self):
        p=ParkingState()
        self.assertIsNone(p.acknowledgement({'type':'parking_probe'}))
        self.assertIsNone(p.acknowledgement({'type':'parking_state','seq':-1}))
        self.assertIsNone(p.acknowledgement({'type':'unknown'}))

if __name__=='__main__':unittest.main()
