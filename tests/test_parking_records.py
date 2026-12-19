# 功能：验证出入库记录去重、车牌/卡号匹配、无入场记录、30条上限及照片同步删除。
# 用法：python3 -m unittest discover -s tests；不需要开发板。
import os
import sys
import tempfile
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from parking_records import RecordStore

class RecordTests(unittest.TestCase):
    def setUp(self):
        self.dir=tempfile.TemporaryDirectory()
        self.store=RecordStore(os.path.join(self.dir.name,'d','p.db'),os.path.join(self.dir.name,'r'))
    def tearDown(self):
        self.store.db.close();self.dir.cleanup()
    def test_entry_exit_by_plate_and_duplicates(self):
        self.assertTrue(self.store.record_entry('v1','京A12345','111',b'jpg',now=100))
        self.assertFalse(self.store.record_entry('v1','京A12345','111',b'jpg',now=101))
        self.assertTrue(self.store.record_exit('x1','京A12345','222',b'jpg2',now=200))
        self.assertFalse(self.store.record_exit('x1','京A12345','222',now=201))
        r=self.store.page(0)[0]
        self.assertEqual((r['status'],r['entry_card'],r['exit_card'],r['entry_time'],r['exit_time']),('已出场','111','222',100,200))
        self.assertTrue(os.path.exists(self.store.photo_path(r['exit_photo'])))
        self.assertEqual(self.store.count(),1)
    def test_card_fallback_and_unmatched(self):
        self.store.record_entry('v1','未识别','333',now=1,manual=True)
        self.store.record_exit('x1','沪B00001','333',now=2)
        r=self.store.page(0)[0];self.assertEqual((r['status'],r['plate'],r['entry_manual']),('已出场','沪B00001',1))
        self.store.record_exit('x2','粤C99999','999',now=3)
        self.assertEqual(self.store.page(0)[0]['status'],'无入场记录')
    def test_manual_card_never_matches(self):
        self.store.record_entry('v1','未识别','手动',now=1)
        self.store.record_exit('x1','未识别','手动',now=2)
        self.assertEqual(self.store.count(),2)
    def test_keep_thirty_and_delete_photos(self):
        for i in range(35):self.store.record_entry('v%d'%i,'京A%05d'%i,'1',b'j',now=i)
        self.assertEqual(self.store.count(),30)
        self.assertEqual(len(os.listdir(self.store.photo_dir)),30)
        self.assertEqual(self.store.page(0)[0]['entry_visit'],'v34')
        self.assertEqual(len(self.store.page(5)),5);self.assertEqual(self.store.page(6),[])

class DeleteTests(RecordTests):
    def test_delete_record_and_photos(self):
        self.store.record_entry('v1','京A12345','1',b'j',now=1);self.store.record_exit('x1','京A12345','1',b'k',now=2)
        rid=self.store.page(0)[0]['id']
        self.assertTrue(self.store.delete(rid));self.assertFalse(self.store.delete(rid))
        self.assertEqual(self.store.count(),0);self.assertEqual(os.listdir(self.store.photo_dir),[])

class MemberTests(RecordTests):
    def test_default_members_and_normalize(self):
        from parking_records import normalize_plate
        self.assertEqual(self.store.members(),['京A66666','京A88888'])
        self.assertTrue(self.store.is_member('京A·88888'));self.assertTrue(self.store.is_member('京a 66666'))
        self.assertFalse(self.store.is_member('京A12345'))
        self.assertTrue(self.store.add_member('京B·00001'));self.assertTrue(self.store.is_member('京B00001'))
        self.assertEqual(normalize_plate(None),'')
    def test_member_card_never_matches_by_card(self):
        self.store.record_entry('v1','京A88888','会员',now=1)
        self.store.record_exit('x1','未识别','会员',now=2)
        self.assertEqual(self.store.count(),2)
