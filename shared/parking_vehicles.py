# 功能：管理端维护手机沙盘中的车辆状态（入口灰车、车牌/颜色、入位、出库移动和缓慢淡出）。
# 数据：入口/出口 node_state 与 plate/workflow 事件、检测端车位快照；不依赖硬件和第三方库。
import threading
import uuid

DEFAULT_SRGB = '#9CA3AF'
GONE_KEEP_SECONDS = 7.0
TO_SLOT_SETTLE_SECONDS = 9.0
PENDING_ENTRY_TIMEOUT = 300.0


def plate_key(value):
    if not isinstance(value, str):
        return ''
    return ''.join(ch for ch in value.strip().upper() if ch not in ' ·.-_')


def clean_srgb(value):
    """Only pass a valid #RRGGBB value to the 3D renderer; otherwise use neutral grey."""
    if (isinstance(value, str) and len(value) == 7 and value[0] == '#'
            and all(ch in '0123456789abcdefABCDEF' for ch in value[1:])):
        return value.upper()
    return ''


def display_plate(value):
    if not isinstance(value, str):
        return ''
    value = value.strip()
    return '' if value in ('', '--', '未识别') else value


class VehicleTracker:
    """Small, testable state model for the animated cars shown on the phone page."""

    def __init__(self, slots):
        self.slots = tuple(slots or ())
        self.cars = []
        self._lock = threading.RLock()

    def _find_visit(self, visit, field='visit'):
        if not visit:
            return None
        for car in reversed(self.cars):
            if car.get(field) == visit and car['state'] != 'gone':
                return car
        return None

    def _find_plate(self, plate):
        key = plate_key(plate)
        if not key:
            return None
        for car in reversed(self.cars):
            if plate_key(car.get('plate')) == key and car['state'] != 'gone':
                return car
        return None

    def _new(self, now, origin, visit=None, plate='', srgb='', state='enter',
             slot='', entered=False):
        car = {
            'id': visit or ('car-' + uuid.uuid4().hex[:12]),
            'visit': visit, 'exit_visit': None, 'origin': origin,
            'plate': display_plate(plate), 'srgb': clean_srgb(srgb),
            'state': state, 'slot': slot if slot in self.slots else '',
            'entered': entered, 'created': now, 'updated': now,
            'move_started': now if state == 'toSlot' else None,
            'gone_at': None,
        }
        self.cars.append(car)
        return car

    def observe_node(self, source, event, now):
        if not isinstance(event, dict) or source not in ('entry', 'exit'):
            return
        with self._lock:
            if source == 'entry' and event.get('vehicle') and event.get('visit'):
                car = self._find_visit(event['visit'])
                if car is None:
                    if any(c['visit'] == event['visit'] and c['state'] == 'gone' for c in self.cars):
                        return
                    car = self._new(now, 'entry', visit=event['visit'])
                if not car['plate']:
                    car['plate'] = display_plate(event.get('plate'))
                car['updated'] = now

    def observe_plate(self, source, event, now):
        if not isinstance(event, dict) or source not in ('entry', 'exit'):
            return
        plate = display_plate(event.get('plate'))
        srgb = clean_srgb(event.get('srgb'))
        visit = event.get('id')
        with self._lock:
            if source == 'entry':
                car = self._find_visit(visit)
                if car is None:
                    if any(c['visit'] == visit and c['state'] == 'gone' for c in self.cars):
                        return
                    car = self._new(now, 'entry', visit=visit, state='enter')
                if car['plate'] == '' or car['plate'] == plate:
                    if plate:
                        car['plate'] = plate
                if srgb:
                    car['srgb'] = srgb
                car['updated'] = now
                return
            car = self._find_plate(plate)
            if car is None and visit and any(
                    c.get('exit_visit') == visit and c['state'] == 'gone' for c in self.cars):
                return
            if car is None:
                # After a controller restart the entry plate may be unknown. Prefer an
                # anonymous car already heading for the exit before making a new one.
                candidates = [c for c in self.cars if c['state'] == 'toExit'
                              and not c['plate'] and c['state'] != 'gone']
                if len(candidates) == 1:
                    car = candidates[0]
            if car is None:
                candidates = [c for c in self.cars if not c['plate']
                              and c['state'] in ('parked', 'toSlot')]
                if len(candidates) == 1:
                    car = candidates[0]
            if car is None:
                car = self._new(now, 'exit', visit=visit, plate=plate,
                                srgb=srgb, state='toExit', entered=True)
            else:
                if plate and (not car['plate'] or plate_key(car['plate']) == plate_key(plate)):
                    car['plate'] = plate
                if srgb and not car['srgb']:
                    car['srgb'] = srgb
            car['exit_visit'] = visit or car.get('exit_visit')
            car['updated'] = now
            if car['state'] in ('parked', 'toSlot'):
                self._leave(car, now)

    def observe_workflow(self, source, event, now):
        if not isinstance(event, dict):
            return
        stage = event.get('stage')
        visit = event.get('visit')
        plate = display_plate(event.get('plate'))
        with self._lock:
            if source == 'entry':
                car = self._find_visit(visit)
                if car is None and visit:
                    if any(c['visit'] == visit and c['state'] == 'gone' for c in self.cars):
                        return
                    car = self._new(now, 'entry', visit=visit)
                if car is None:
                    return
                if plate and not car['plate']:
                    car['plate'] = plate
                if stage == 'parked':
                    car['entered'] = True
                car['updated'] = now
                return
            if source != 'exit':
                return
            car = self._find_plate(plate) or self._find_visit(visit, 'exit_visit')
            if car is None and stage == 'exited':
                candidates = [c for c in self.cars if c['state'] == 'toExit']
                if len(candidates) == 1:
                    car = candidates[0]
            if car is None:
                return
            if visit:
                car['exit_visit'] = visit
            if plate and not car['plate']:
                car['plate'] = plate
            if stage != 'exited' and car['state'] in ('parked', 'toSlot'):
                self._leave(car, now)
            if stage == 'exited' and car['state'] != 'gone':
                car['state'] = 'gone'
                car['gone_at'] = now
            car['updated'] = now

    def observe_parking(self, before, after, now):
        """Move the queued entry car into a newly occupied bay and send a freed car out."""
        if not isinstance(before, dict) or not isinstance(after, dict):
            return
        with self._lock:
            for slot in self.slots:
                old = before.get(slot)
                new = after.get(slot)
                if old is True and new is False:
                    self._slot_freed(slot, now)
                elif old is not True and new is True:
                    self._slot_taken(slot, now)

    def _pending_entry(self):
        cars = [c for c in self.cars if c['origin'] == 'entry' and not c['slot']
                and c['state'] == 'enter']
        cars.sort(key=lambda c: c['created'])
        return cars

    def _slot_taken(self, slot, now):
        if any(c['slot'] == slot and c['state'] != 'gone' for c in self.cars):
            return
        pending = self._pending_entry()
        car = pending[0] if pending else self._new(
            now, 'entry', state='enter', entered=True)
        car['slot'] = slot
        car['state'] = 'toSlot'
        car['move_started'] = now
        car['updated'] = now

    def _slot_freed(self, slot, now):
        car = next((c for c in self.cars if c['slot'] == slot
                    and c['state'] in ('parked', 'toSlot')), None)
        if car is None:
            car = self._new(now, 'unknown', state='parked', slot=slot, entered=True)
        self._leave(car, now)

    def _leave(self, car, now):
        if car['state'] != 'gone':
            car['state'] = 'toExit'
            car['move_started'] = now
            car['updated'] = now

    def snapshot(self, now):
        with self._lock:
            live = []
            for car in self.cars:
                if car['state'] == 'gone':
                    if now - car['gone_at'] >= GONE_KEEP_SECONDS:
                        continue
                elif (car['state'] == 'enter' and now - car['created'] >= PENDING_ENTRY_TIMEOUT):
                    continue
                elif (car['state'] == 'toSlot' and car['move_started'] is not None
                      and now - car['move_started'] >= TO_SLOT_SETTLE_SECONDS):
                    car['state'] = 'parked'
                live.append({
                    'id': car['id'],
                    'plate': car['plate'],
                    'srgb': car['srgb'] or DEFAULT_SRGB,
                    'state': car['state'],
                    'slot': car['slot'],
                })
            self.cars[:] = [c for c in self.cars if c['id'] in {v['id'] for v in live}]
            return live
