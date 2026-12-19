import json
import os
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'shared'))

from parking_ai import parking_fee, duration_text, recommend, build_zones
from parking_state import ParkingState
from parking_records import RecordStore, lookup_plate, plate_report
from parking_web import start_web


def snapshot(values, seq=1):
    return {'source': 'parking_sensor', 'session': 'session-01', 'type': 'parking_state', 'version': 1,
            'seq': seq, 'slots': values}


class FeeTest(unittest.TestCase):
    def test_rule_a_with_demo_scale(self):
        self.assertEqual(parking_fee(15)[0], 0)        # 15 s = 15 min free
        self.assertEqual(parking_fee(16)[0], 5)        # first started hour
        self.assertEqual(parking_fee(61)[0], 10)
        self.assertEqual(parking_fee(600)[0], 40)      # 10 h capped per day
        self.assertEqual(parking_fee(1500)[0], 45)     # 25 h = 1 day + 1 h
        self.assertEqual(parking_fee(600, member=True)[0], 0)

    def test_real_time_scale(self):
        self.assertEqual(parking_fee(16 * 60, rule={'time_scale': 1})[0], 5)
        self.assertEqual(parking_fee(16, rule={'time_scale': 1})[0], 0)

    def test_duration_text(self):
        self.assertEqual(duration_text(5), '5分钟')
        self.assertEqual(duration_text(125), '2小时05分')


class RecommendTest(unittest.TestCase):
    def test_prefers_near_zone_when_space_is_plenty(self):
        state = ParkingState()
        state.accept(snapshot({s: False for s in state.slots}), 10)
        self.assertEqual(state.current(10)['guide'], 'A1')

    def test_crowded_near_zone_loses_to_free_far_zone(self):
        state = ParkingState()
        values = {s: False for s in state.slots}
        values.update(A1=True, A2=True, A3=True, A4=True)
        state.accept(snapshot(values), 10)
        self.assertEqual(state.current(10)['guide'], 'B1')

    def test_reservation_spreads_cars_and_expires(self):
        state = ParkingState()
        values = {s: False for s in state.slots}
        values.update(A1=True, A2=True, A3=True)
        state.accept(snapshot(values), 10)
        first = state.current(10)['guide']
        state.reserve(first, 10)
        self.assertNotEqual(state.current(11)['guide'], first)
        state.accept(snapshot(values, 2), 80)
        self.assertEqual(state.current(80)['guide'], first)   # 60 s reservation expired

    def test_arrival_releases_reservation(self):
        state = ParkingState()
        values = {s: False for s in state.slots}
        state.accept(snapshot(values), 10)
        state.reserve('A1', 10)
        values['A1'] = True
        state.accept(snapshot(values, 2), 12)
        self.assertNotIn('A1', state.reserved)

    def test_unknown_slots_never_recommended(self):
        zones = build_zones(('A1', 'A2'), {'A1': None, 'A2': True})
        self.assertIsNone(recommend(zones)['slot'])

    def test_offline_has_no_guide(self):
        self.assertEqual(ParkingState().current(0)['guide'], '未知')

    def test_three_factor_cost_reason_and_available(self):
        zones = [
            {'name': 'A', 'distance': 20, 'capacity': 5, 'free_slots': ['A1'], 'reserved': 0, 'reserved_slots': []},
            {'name': 'B', 'distance': 45, 'capacity': 5, 'free_slots': ['B1', 'B2', 'B3', 'B4', 'B5'], 'reserved': 0, 'reserved_slots': []},
        ]
        result = recommend(zones)
        self.assertEqual(result['zone'], 'B')            # A只剩1个空位，别让车都挤过去
        self.assertEqual((result['available'], result['free']), (5, 5))
        self.assertIn('A区', result['reason'])           # 说清楚为什么没选最近的A区
        # 三项权重可复核：距离40% + 占用率40% + 已引导车辆20%（越小越好）
        self.assertAlmostEqual(result['ranking'][1]['cost'], round(0.4 * 20 / 45 + 0.4 * 0.8, 3))
        zones[0]['free_slots'] = ['A1', 'A2', 'A3', 'A4', 'A5']
        result = recommend(zones)
        self.assertEqual((result['zone'], result['slot'], result['available']), ('A', 'A1', 5))
        self.assertIn('离入口近', result['reason'])


class PlateQueryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = RecordStore(os.path.join(self.tmp.name, 'p.db'), os.path.join(self.tmp.name, 'photos'))

    def tearDown(self):
        self.store.db.close()
        self.tmp.cleanup()

    def test_guide_saved_and_reported(self):
        self.store.record_entry('v1', '京B12345', '123', guide='B2', now=1000)
        row, member = lookup_plate(self.store.db_path, '京b·12345')
        self.assertEqual(row['guide'], 'B2')
        self.assertFalse(member)
        report = plate_report('京B12345', row, member, 1075)
        self.assertEqual((report['status'], report['fee'], report['guide']), ('在场', 10, 'B2'))
        self.assertIn('B2', report['tip'])

    def test_member_free_and_finished_visit(self):
        self.store.record_entry('v1', '京A88888', '会员', now=1000)
        self.store.record_exit('x1', '京A88888', '会员', now=1100)
        row, member = lookup_plate(self.store.db_path, '京A88888')
        self.assertTrue(member)
        report = plate_report('京A88888', row, member, 5000)
        self.assertEqual((report['status'], report['fee'], report['minutes']), ('已出场', 0, 100))

    def test_old_database_gets_guide_column(self):
        path = os.path.join(self.tmp.name, 'old.db')
        import sqlite3
        db = sqlite3.connect(path)
        db.execute('CREATE TABLE records(id INTEGER PRIMARY KEY AUTOINCREMENT, entry_visit TEXT UNIQUE, exit_visit TEXT UNIQUE,'
                   'plate TEXT NOT NULL, entry_time REAL, entry_card TEXT, entry_photo TEXT, entry_manual INTEGER DEFAULT 0,'
                   'exit_time REAL, exit_card TEXT, exit_photo TEXT, exit_manual INTEGER DEFAULT 0, status TEXT NOT NULL)')
        db.commit()
        db.close()
        store = RecordStore(path, os.path.join(self.tmp.name, 'p2'))
        self.assertTrue(store.record_entry('v9', '京C1', '1', guide='A1'))
        store.db.close()

    def test_unknown_plate(self):
        report = plate_report('京Z00000', *lookup_plate(self.store.db_path, '京Z00000'), now=0)
        self.assertFalse(report['found'])


class WebTest(unittest.TestCase):
    def test_endpoints(self):
        server = start_web(0, lambda p: {'plate': p, 'found': False}, lambda: {'online': False},
                           log=lambda *_: None)
        port = server.server_address[1]
        try:
            base = 'http://127.0.0.1:%d' % port
            page = urllib.request.urlopen(base + '/').read().decode()
            self.assertIn('手机查询', page)
            self.assertIn('停车场车位', page)
            self.assertIn('查我的车', page)
            self.assertNotIn('AI 车位分配演示', page)
            self.assertNotIn('/api/sim', page)
            self.assertIn('id="stage"', page)
            self.assertIn('id="vehicleTags"', page)
            self.assertIn('makeToyCar', page)
            self.assertIn('syncVehicles', page)
            self.assertIn('/three.min.js', page)
            self.assertIn('ParkingSandbox', page)
            three = urllib.request.urlopen(base + '/three.min.js').read().decode()
            self.assertIn('THREE', three)
            self.assertGreater(len(three), 100000)
            q = json.loads(urllib.request.urlopen(base + '/api/query?plate=%E4%BA%ACA88888').read())
            self.assertEqual(q['plate'], '京A88888')
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(base + '/api/sim?seed=3')
            self.assertEqual(caught.exception.code, 404)
        finally:
            server.shutdown()

    def test_lot_passes_vehicle_state(self):
        vehicle = {'id': 'v1', 'plate': '京A12345', 'srgb': '#D9480F',
                   'state': 'toSlot', 'slot': 'A3'}
        server = start_web(0, lambda p: {'found': False},
                           lambda: {'online': True, 'vehicles': [vehicle]},
                           log=lambda *_: None)
        port = server.server_address[1]
        try:
            url = 'http://127.0.0.1:%d/api/lot' % port
            data = json.loads(urllib.request.urlopen(url).read())
            self.assertEqual(data['vehicles'], [vehicle])
        finally:
            server.shutdown()


class WiringTest(unittest.TestCase):
    def test_entry_attaches_guide_and_controller_serves_web(self):
        source = (ROOT / 'shared/entry_workflow.py').read_text()
        self.assertEqual(source.count("'stage':'card','guide':guide_for(visit.id,now),"), 3)
        self.assertIn("'guide':assigned['slot'] if assigned['visit']==old_id else ''", source)
        self.assertIn('web=start_web(', source)
        self.assertIn('"web_port": 8899, "fee_time_scale": 60', source)
        self.assertIn('vehicles=VehicleTracker(parking.slots)', source)
        self.assertIn('vehicles.observe_plate(message_source,msg,now)', source)
        self.assertIn("'vehicles':vehicles.snapshot(now_m)", source)


if __name__ == '__main__':
    unittest.main()
