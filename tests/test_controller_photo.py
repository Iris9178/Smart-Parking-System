# 主要功能：校验控制端照片的JPEG格式、尺寸和传输大小限制。
# 运行：unittest discover；图片测试需要Pillow，其余测试不依赖图像硬件。
import base64
import io
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from entry_workflow import decode_photo
try:
    from PIL import Image
except ImportError:
    Image=None

@unittest.skipIf(Image is None,'Pillow required for image tests')
class PhotoTests(unittest.TestCase):
    def encoded(self,size=(320,240),fmt='JPEG'):
        output=io.BytesIO();Image.new('RGB',size,'white').save(output,format=fmt)
        return base64.b64encode(output.getvalue()).decode()
    def test_jpeg_roundtrip(self):
        self.assertEqual(decode_photo(self.encoded()).size,(320,240))
    def test_bad_payloads(self):
        for value in (None,'x'*64001,'not-base64!',self.encoded((321,240)),self.encoded(fmt='PNG')):
            with self.subTest(value_type=type(value).__name__):
                with self.assertRaises((ValueError,TypeError)):
                    decode_photo(value)

if __name__=='__main__':unittest.main()
