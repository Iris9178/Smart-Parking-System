# 功能：控制端出入库记录数据库（SQLite），保存入库/出库时间、车牌、卡号、照片与手动标记，最多保留30条。
# 运行环境：行空板M10 Python3.7+标准库sqlite3；由构建工具嵌入控制端Mind+程序，可在电脑离线测试。
# 存储：数据库默认/root/smart-parking/data/parking.db，照片/root/smart-parking/records/*.jpg；删除记录时同步删除照片。
# 会员：members表单独保存会员车牌（默认京A88888、京A66666），会员车免刷卡，卡号记“会员”。
# 引导：入场记录保存入口给出的AI推荐车位(guide列，旧库自动补列)；手机查询按车牌读取最近记录并计算时长/费用。
# 规则：同一车辆事件编号只记一次；详情页可手动删除单条记录（含照片）；出库先按车牌、再按卡号匹配最近“在场”记录，均不中则记为“无入场记录”。
import os
import sqlite3
import time
from parking_ai import parking_fee, duration_text, FEE_RULE

RECORD_LIMIT = 30
UNKNOWN_PLATE = '未识别'
MANUAL_CARD = '手动'
MEMBER_CARD = '会员'
DEFAULT_MEMBERS = ('京A88888', '京A66666')


def normalize_plate(value):
    """Compare plates without separators/spaces/case: 京A·88888 == 京a88888."""
    if not isinstance(value, str):
        return ''
    return ''.join(ch for ch in value.strip().upper() if ch not in ' ·.-_')


class RecordStore:
    def __init__(self, db_path, photo_dir, keep=RECORD_LIMIT):
        self.photo_dir, self.keep, self.db_path = photo_dir, keep, db_path
        os.makedirs(os.path.dirname(db_path) or '.', exist_ok=True)
        os.makedirs(photo_dir, exist_ok=True)
        self.db = sqlite3.connect(db_path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('''CREATE TABLE IF NOT EXISTS records(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entry_visit TEXT UNIQUE, exit_visit TEXT UNIQUE,
            plate TEXT NOT NULL,
            entry_time REAL, entry_card TEXT, entry_photo TEXT, entry_manual INTEGER DEFAULT 0,
            exit_time REAL, exit_card TEXT, exit_photo TEXT, exit_manual INTEGER DEFAULT 0,
            status TEXT NOT NULL)''')
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(records)')}
        if 'guide' not in columns:
            self.db.execute("ALTER TABLE records ADD COLUMN guide TEXT DEFAULT ''")
        self.db.execute('''CREATE TABLE IF NOT EXISTS members(
            plate TEXT PRIMARY KEY, note TEXT, created REAL)''')
        for plate in DEFAULT_MEMBERS:
            self.db.execute('INSERT OR IGNORE INTO members(plate,note,created) VALUES(?,?,?)', (plate, '默认会员', time.time()))
        self.db.commit()

    def members(self):
        return [row[0] for row in self.db.execute('SELECT plate FROM members ORDER BY plate')]

    def is_member(self, plate):
        return normalize_plate(plate) in {normalize_plate(p) for p in self.members()}

    def add_member(self, plate, note=''):
        plate = normalize_plate(plate)
        if not plate:
            return False
        self.db.execute('INSERT OR IGNORE INTO members(plate,note,created) VALUES(?,?,?)', (plate, note, time.time()))
        self.db.commit()
        return True

    def _photo(self, name, jpeg):
        if not jpeg:
            return None
        path = os.path.join(self.photo_dir, name)
        with open(path + '.tmp', 'wb') as stream:
            stream.write(jpeg)
        os.replace(path + '.tmp', path)  # never leave a half-written photo
        return name

    def _exists(self, column, visit):
        return self.db.execute('SELECT 1 FROM records WHERE %s=?' % column, (visit,)).fetchone() is not None

    def record_entry(self, visit, plate, card, jpeg=None, manual=False, now=None, guide=''):
        if not visit or self._exists('entry_visit', visit):
            return False
        photo = self._photo('entry_%s.jpg' % visit, jpeg)
        self.db.execute('INSERT INTO records(entry_visit,plate,entry_time,entry_card,entry_photo,entry_manual,status,guide) '
                        'VALUES(?,?,?,?,?,?,?,?)', (visit, plate or UNKNOWN_PLATE, time.time() if now is None else now,
                                                    card or '', photo, int(bool(manual)), '在场', guide or ''))
        self.db.commit()
        self.trim()
        return True

    def record_exit(self, visit, plate, card, jpeg=None, manual=False, now=None):
        if not visit or self._exists('exit_visit', visit):
            return False
        now = time.time() if now is None else now
        plate = plate or UNKNOWN_PLATE
        match = None
        if plate != UNKNOWN_PLATE:
            match = self.db.execute("SELECT id FROM records WHERE status='在场' AND plate=? ORDER BY entry_time DESC LIMIT 1",
                                    (plate,)).fetchone()
        if match is None and card and card not in (MANUAL_CARD, MEMBER_CARD):
            match = self.db.execute("SELECT id FROM records WHERE status='在场' AND entry_card=? ORDER BY entry_time DESC LIMIT 1",
                                    (card,)).fetchone()
        photo = self._photo('exit_%s.jpg' % visit, jpeg)
        if match is not None:
            self.db.execute("UPDATE records SET exit_visit=?,exit_time=?,exit_card=?,exit_photo=?,exit_manual=?,status='已出场',"
                            "plate=CASE WHEN plate=? THEN ? ELSE plate END WHERE id=?",
                            (visit, now, card or '', photo, int(bool(manual)), UNKNOWN_PLATE, plate, match['id']))
        else:
            self.db.execute('INSERT INTO records(exit_visit,plate,exit_time,exit_card,exit_photo,exit_manual,status) '
                            'VALUES(?,?,?,?,?,?,?)', (visit, plate, now, card or '', photo, int(bool(manual)), '无入场记录'))
        self.db.commit()
        self.trim()
        return True

    def trim(self):
        old = self.db.execute('SELECT id,entry_photo,exit_photo FROM records ORDER BY id DESC LIMIT -1 OFFSET ?',
                              (self.keep,)).fetchall()
        for row in old:
            self.db.execute('DELETE FROM records WHERE id=?', (row['id'],))
        self.db.commit()
        for row in old:
            for name in (row['entry_photo'], row['exit_photo']):
                if name:
                    try:
                        os.remove(os.path.join(self.photo_dir, name))
                    except OSError:
                        pass

    def delete(self, record_id):
        """Delete one record and its photos (manual deletion from the controller detail page)."""
        row = self.get(record_id)
        if row is None:
            return False
        self.db.execute('DELETE FROM records WHERE id=?', (record_id,))
        self.db.commit()
        for name in (row['entry_photo'], row['exit_photo']):
            if name:
                try:
                    os.remove(os.path.join(self.photo_dir, name))
                except OSError:
                    pass
        return True

    def count(self):
        return self.db.execute('SELECT COUNT(*) FROM records').fetchone()[0]

    def page(self, index, size=5):
        rows = self.db.execute('SELECT * FROM records ORDER BY id DESC LIMIT ? OFFSET ?', (size, index * size)).fetchall()
        return [dict(row) for row in rows]

    def get(self, record_id):
        row = self.db.execute('SELECT * FROM records WHERE id=?', (record_id,)).fetchone()
        return dict(row) if row else None

    def photo_path(self, name):
        return os.path.join(self.photo_dir, name) if name else None


def lookup_plate(db_path, plate):
    """手机查询用：在网页线程里单独打开连接，返回(该车牌最近一条记录[优先在场], 是否会员)。"""
    key = normalize_plate(plate)
    if not key:
        return None, False
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    try:
        rows = [dict(r) for r in db.execute('SELECT * FROM records ORDER BY id DESC')]
        member = key in {normalize_plate(r[0]) for r in db.execute('SELECT plate FROM members')}
    finally:
        db.close()
    rows = [r for r in rows if normalize_plate(r['plate']) == key]
    inside = [r for r in rows if r['status'] == '在场']
    return (inside or rows or [None])[0], member


def plate_report(plate, row, member, now, rule=None):
    """把记录换算成手机页面显示内容：时长、费用、引导车位。"""
    rule = dict(FEE_RULE, **(rule or {}))
    scale = '演示计时：现实1秒按%s秒计' % rule['time_scale'] if rule['time_scale'] != 1 else '按实际时间计费'
    text = '%d分钟内免费，之后每小时%d元，24小时封顶%d元，会员免费（%s）' % (
        rule['free_minutes'], rule['hourly'], rule['daily_cap'], scale)
    report = {'plate': normalize_plate(plate), 'found': False, 'member': bool(member), 'rule': text}
    if not row or not row.get('entry_time'):
        return report
    end = row['exit_time'] if row['status'] == '已出场' and row.get('exit_time') else now
    fee, minutes = parking_fee(end - row['entry_time'], member, rule)
    guide = row.get('guide') or ''
    report.update(found=True, plate=row['plate'], status=row['status'], fee=fee, duration=duration_text(minutes),
                  minutes=int(minutes), entry_time=clock(row['entry_time']), exit_time=clock(row.get('exit_time')),
                  guide=guide)
    if row['status'] == '在场':
        report['tip'] = ('会员车辆免费停车。' if member else '出场时请在出口刷卡，费用以出口为准。') +                         ('入场时AI为您推荐了 %s 车位，寻车请前往该区域。' % guide if guide else '')
    else:
        report['tip'] = '本次停车已结束，欢迎再次光临。'
    return report


def open_store(base='/root/smart-parking', fallback='/tmp/smart-parking'):
    """Use persistent storage; fall back to /tmp only so the terminal still runs (records then lost on reboot)."""
    for root in (base, fallback):
        try:
            return RecordStore(os.path.join(root, 'data', 'parking.db'), os.path.join(root, 'records')), root
        except (OSError, sqlite3.Error):
            continue
    return None, None


def clock(value):
    return time.strftime('%m-%d %H:%M', time.localtime(value)) if value else '--'
