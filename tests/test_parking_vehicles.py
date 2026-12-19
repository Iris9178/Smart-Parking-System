# 功能：验证手机沙盘车辆状态机（入口灰车、识别颜色、入位、出库、淡出和清理）。
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'shared'))
from parking_state import SLOT_IDS
from parking_vehicles import VehicleTracker, clean_srgb


class VehicleTrackerTests(unittest.TestCase):
    def setUp(self):
        self.tracker = VehicleTracker(SLOT_IDS)

    def test_gray_entry_color_bay_exit_fade(self):
        t = self.tracker
        t.observe_node('entry', {'vehicle': True, 'visit': 'visit-1', 'phase': 'preview'}, 1.0)
        car = t.snapshot(1.1)[0]
        self.assertEqual((car['state'], car['srgb'], car['plate']),
                         ('enter', '#9CA3AF', ''))

        t.observe_plate('entry', {'id': 'visit-1', 'plate': '京A12345', 'srgb': '#d9480f'}, 2.0)
        car = t.snapshot(2.1)[0]
        self.assertEqual((car['plate'], car['srgb'], car['state']),
                         ('京A12345', '#D9480F', 'enter'))

        free = dict.fromkeys(SLOT_IDS, False)
        occupied = dict(free, A3=True)
        t.observe_parking(free, occupied, 3.0)
        car = t.snapshot(3.1)[0]
        self.assertEqual((car['state'], car['slot']), ('toSlot', 'A3'))
        self.assertEqual(t.snapshot(12.1)[0]['state'], 'parked')

        t.observe_parking(occupied, free, 13.0)
        car = t.snapshot(13.1)[0]
        self.assertEqual((car['state'], car['slot']), ('toExit', 'A3'))

        t.observe_plate('exit', {'id': 'exit-1', 'plate': '京A12345', 'srgb': '#d9480f'}, 14.0)
        t.observe_workflow('exit', {'stage': 'exited', 'visit': 'exit-1',
                                    'plate': '京A12345'}, 15.0)
        car = t.snapshot(15.5)[0]
        self.assertEqual(car['state'], 'gone')
        self.assertEqual(len(t.snapshot(21.9)), 1)
        self.assertEqual(t.snapshot(22.1), [])

    def test_exit_plate_is_enough_to_send_parked_car_to_exit(self):
        t = self.tracker
        t.observe_node('entry', {'vehicle': True, 'visit': 'v2'}, 0)
        t.observe_plate('entry', {'id': 'v2', 'plate': '沪B67890', 'srgb': '#2563EB'}, 1)
        t.observe_parking(dict.fromkeys(SLOT_IDS, False), dict(dict.fromkeys(SLOT_IDS, False), B2=True), 2)
        t.snapshot(12)
        t.observe_plate('exit', {'id': 'e2', 'plate': '沪B67890', 'srgb': '#2563EB'}, 13)
        self.assertEqual(t.snapshot(13.1)[0]['state'], 'toExit')
        t.observe_workflow('exit', {'stage': 'exited', 'visit': 'e2',
                                    'plate': '沪B67890'}, 14)
        self.assertEqual(t.snapshot(14.1)[0]['state'], 'gone')

    def test_unknown_slot_changes_are_reconciled(self):
        t = self.tracker
        free = dict.fromkeys(SLOT_IDS, False)
        occupied = dict(free, A5=True)
        t.observe_parking(free, occupied, 1)
        car = t.snapshot(1.1)[0]
        self.assertEqual((car['state'], car['slot']), ('toSlot', 'A5'))
        t.observe_parking(occupied, free, 2)
        car = t.snapshot(2.1)[0]
        self.assertEqual((car['state'], car['slot']), ('toExit', 'A5'))

    def test_duplicate_events_do_not_add_ghost_cars(self):
        t = self.tracker
        t.observe_node('entry', {'vehicle': True, 'visit': 'v1'}, 0)
        t.observe_plate('entry', {'id': 'v1', 'plate': '京A12345', 'srgb': '#2563EB'}, 1)
        t.observe_parking(dict.fromkeys(SLOT_IDS, False),
                          dict(dict.fromkeys(SLOT_IDS, False), A1=True), 2)
        t.observe_plate('exit', {'id': 'e1', 'plate': '京A12345', 'srgb': '#2563EB'}, 3)
        t.observe_workflow('exit', {'stage': 'exited', 'visit': 'e1',
                                    'plate': '京A12345'}, 4)
        t.observe_plate('exit', {'id': 'e1', 'plate': '京A12345', 'srgb': '#2563EB'}, 4.2)
        t.observe_node('entry', {'vehicle': True, 'visit': 'v1'}, 4.3)
        t.observe_plate('entry', {'id': 'v1', 'plate': '京A12345', 'srgb': '#2563EB'}, 4.4)
        cars = t.snapshot(4.5)
        self.assertEqual(len(cars), 1)
        self.assertEqual(cars[0]['state'], 'gone')

    def test_color_is_validated(self):
        self.assertEqual(clean_srgb('#a1b2c3'), '#A1B2C3')
        for value in ('', None, 'red', '#12345', '#GGGGGG', 123):
            self.assertEqual(clean_srgb(value), '')


if __name__ == '__main__':
    unittest.main()
