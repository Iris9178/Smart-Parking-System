import importlib.util
import io
import threading
from pathlib import Path
import unittest
from PIL import Image

ROOT = Path(__file__).resolve().parents[1]
def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

probe = load('probe', ROOT / 'shared/two_board_probe.py')
builder = load('builder', ROOT / 'tools/build_mindplus.py')


class ProbeTests(unittest.TestCase):
    def test_plate_success(self):
        self.assertEqual(probe.parse_plate({'words_result': {'number': ' 京a12345 '}}), '京A12345')

    def test_bad_ocr_never_becomes_success(self):
        for response in [None, {}, {'error_code': 110}, {'words_result': None},
                         {'words_result': {'number': ''}}, {'words_result': {'number': '未知'}},
                         {'words_result': {'number': ['京A12345']}}]:
            with self.subTest(response=response), self.assertRaises(ValueError):
                probe.parse_plate(response)

    def test_message_validation(self):
        event = {'version': 1, 'source': 'entry', 'id': 'a' * 32, 'plate': '京A12345'}
        self.assertTrue(probe.valid_event(event))
        for key, value in [('id', ''), ('source', 'exit'), ('plate', ''), ('version', 2)]:
            altered = dict(event, **{key: value})
            self.assertFalse(probe.valid_event(altered))
        self.assertFalse(probe.valid_event([]))

    def test_vehicle_srgb_estimates_body_colour(self):
        image = Image.new('RGB', (320, 240), (145, 145, 145))
        for x in range(100, 240):
            for y in range(90, 210):
                image.putpixel((x, y), (220, 30, 30))
        encoded = io.BytesIO()
        image.save(encoded, 'JPEG')
        colour = probe.vehicle_srgb(encoded.getvalue())
        red, green, blue = (int(colour[i:i + 2], 16) for i in (1, 3, 5))
        self.assertGreater(red, green + 80)
        self.assertGreater(red, blue + 80)
        self.assertEqual(probe.vehicle_srgb(b'not an image'), '#9CA3AF')

    def test_recognize_details_adds_srgb_after_plate(self):
        service = probe.Baidu({'api_key': 'key', 'secret_key': 'secret'},
                              threading.Event())
        service.token, service.expires = 'token', 10 ** 12
        service.post = lambda url, fields: b'{"words_result":{"number":"\xe4\xba\xacA12345"}}'
        image = Image.new('RGB', (320, 240), (40, 90, 210))
        encoded = io.BytesIO()
        image.save(encoded, 'JPEG')
        result = service.recognize_details(encoded.getvalue())
        self.assertEqual(result['plate'], '京A12345')
        self.assertRegex(result['srgb'], r'^#[0-9A-F]{6}$')

    def test_duplicate_state_and_bounded_cache(self):
        cache = probe.RecentEvents(limit=2)
        cache.put('one', 'received')
        cache.put('one', 'played')
        self.assertEqual(cache.items['one']['status'], 'played')
        self.assertEqual(len(cache.items), 1)
        cache.put('two', 'played')
        cache.put('three', 'failed')
        self.assertNotIn('one', cache.items)

    def test_export_replaces_only_config(self):
        original = 'CONFIG = {"role": "entry"}\ntext = "CONFIG = keep"\n'
        rendered = builder.render(original, {'role': 'controller'})
        env = {}
        exec(rendered, env)
        self.assertEqual(env['CONFIG']['role'], 'controller')
        self.assertEqual(env['text'], 'CONFIG = keep')


if __name__ == '__main__':
    unittest.main()
