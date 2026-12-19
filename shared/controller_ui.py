# 功能：管理端界面：实时页（三终端在线、入口/出口两栏流程与抓拍、车位分布）、出入库记录列表页、记录详情页。
# 运行环境：行空板M10 unihiker GUI + Pillow；由构建工具嵌入控制端程序。界面回调只入队，由主循环处理。
# 按键：A/B优先使用GUI按键事件（不初始化PinPong）；列表每行“详情”、详情页“删除记录/确认删除/取消”为触摸按钮。切换页面时整屏重建控件。
import queue
from parking_records import clock

CUI_TITLE = '智能停车系统·管理端'
CUI_PHOTO = (112, 74)
CUI_MAP = (240, 76)
CUI_MAP_Y = 226
CUI_LANE_X = {'entry': 0, 'exit': 120}
CUI_SLOT = {None: '#94A3B8', True: '#DC2626', False: '#16A34A'}
CUI_TONE = {'idle': '#155E75', 'detect': '#B45309', 'busy': '#1D4ED8', 'error': '#B91C1C',
            'wait': '#C2410C', 'done': '#15803D'}
CUI_STATUS = {'在场': '#C2410C', '已出场': '#15803D', '无入场记录': '#B91C1C'}
CUI_ROWS = 5


def cui_slot_box(index):
    x, y = 4 + (index % 5) * 47, 2 + (index // 5) * 38
    return x, y, x + 43, y + 34


def card_text(value):
    return value if value else '--'


def record_tag(row):
    tag = row['status']
    if '会员' in (row['entry_card'], row['exit_card']):
        tag += '·会员'
    elif row['entry_manual'] or row['exit_manual']:
        tag += '·手动'
    return tag


class ControllerScreen:
    def __init__(self, gui, Image, slots):
        self.gui, self.Image, self.slots = gui, Image, tuple(slots)[:10]
        self.blank = Image.new('RGB', CUI_PHOTO, '#CBD5E1')
        self.events = queue.Queue(32)
        self.page, self.w, self.keys = None, {}, 'none'
        self.bind_keys()

    # ---------- input ----------
    def push(self, *event):
        try:
            self.events.put_nowait(event)
        except queue.Full:
            pass

    def bind_keys(self):
        gui = self.gui
        try:
            if hasattr(gui, 'on_a_click') and hasattr(gui, 'on_b_click'):
                gui.on_a_click(lambda *a: self.push('a'));gui.on_b_click(lambda *a: self.push('b'))
                self.keys = 'gui'
            elif hasattr(gui, 'on_key_click'):
                gui.on_key_click('a', lambda *a: self.push('a'));gui.on_key_click('b', lambda *a: self.push('b'))
                self.keys = 'key'
        except Exception:
            self.keys = 'none'

    # ---------- helpers ----------
    def _clear(self, title):
        self.gui.clear()
        self.w = {}
        self.gui.draw_image(x=0, y=0, image=self.Image.new('RGB', (240, 30), '#0F3D4C'))
        self.gui.draw_text(x=120, y=15, text=title, origin='center', font_size=12, color='#FFFFFF')

    def _fit(self, path, size):
        image = self.Image.new('RGB', size, '#CBD5E1')
        if not path:
            return image, False
        try:
            with self.Image.open(path) as source:
                photo = source.convert('RGB')
            photo.thumbnail(size)
            image.paste(photo, ((size[0] - photo.width) // 2, (size[1] - photo.height) // 2))
            return image, True
        except (OSError, ValueError):
            return image, False

    def map_image(self, values):
        from PIL import ImageDraw
        image = self.Image.new('RGB', CUI_MAP, '#FFFFFF')
        draw = ImageDraw.Draw(image)
        for i, slot in enumerate(self.slots):
            box = cui_slot_box(i)
            if hasattr(draw, 'rounded_rectangle'):
                draw.rounded_rectangle(box, 6, fill=CUI_SLOT[values.get(slot)])
            else:
                draw.rectangle(box, fill=CUI_SLOT[values.get(slot)])
        return image

    # ---------- live page ----------
    def show_live(self):
        self._clear(CUI_TITLE)
        self.page = 'live'
        g, w = self.gui, self.w
        w['nodes'] = {}
        for i, (key, name) in enumerate((('entry', '入口端'), ('exit', '出口端'), ('parking', '检测端'))):
            g.draw_text(x=40 + i * 80, y=39, text=name, origin='center', font_size=8, color='#475569')
            w['nodes'][key] = g.draw_text(x=40 + i * 80, y=55, text='● 离线', origin='center', font_size=9, color='#DC2626')
        w['status'], w['plate'], w['photo'], w['empty'] = {}, {}, {}, {}
        for key, title, strip in (('entry', '入口', '#0E7490'), ('exit', '出口', '#4338CA')):
            x = CUI_LANE_X[key]
            g.draw_image(x=x + 2, y=66, image=self.Image.new('RGB', (116, 140), '#F1F5F9'))
            g.draw_image(x=x + 2, y=66, image=self.Image.new('RGB', (116, 18), strip))
            g.draw_text(x=x + 60, y=75, text=title, origin='center', font_size=9, color='#FFFFFF')
            w['status'][key] = g.draw_text(x=x + 60, y=95, text='', origin='center', font_size=11, color='#155E75')
            w['plate'][key] = g.draw_text(x=x + 60, y=114, text='--', origin='center', font_size=11, color='#0F172A')
            w['photo'][key] = g.draw_image(x=x + 4, y=128, image=self.blank)
            w['empty'][key] = g.draw_text(x=x + 60, y=165, text='暂无抓拍', origin='center', font_size=8, color='#64748B')
        w['count'] = g.draw_text(x=6, y=210, text='车位分布', font_size=8, color='#334155')
        w['map'] = g.draw_image(x=0, y=CUI_MAP_Y, image=self.Image.new('RGB', CUI_MAP, '#FFFFFF'))
        for i, slot in enumerate(self.slots):
            x0, y0, x1, y1 = cui_slot_box(i)
            g.draw_text(x=(x0 + x1) // 2, y=CUI_MAP_Y + (y0 + y1) // 2, text=slot, origin='center', font_size=10, color='#FFFFFF')
        w['footer'] = g.draw_text(x=120, y=309, text='', origin='center', font_size=8, color='#64748B')
        self.shown = {'entry': None, 'exit': None}
        self.map_key = None
        self.cache = {}

    def _set(self, name, widget, **values):
        # Avoid redundant Tk updates every loop; only push real changes.
        if self.cache.get(name) != values:
            self.cache[name] = values
            widget.config(**values)

    def update_live(self, links, lanes, values, count_text, footer, footer_color='#64748B'):
        if self.page != 'live':
            return
        w = self.w
        for key, online in links.items():
            self._set('n' + key, w['nodes'][key], text='● 在线' if online else '● 离线',
                      color='#16A34A' if online else '#DC2626')
        for key, (text, tone, plate, image) in lanes.items():
            self._set('s' + key, w['status'][key], text=text, color=CUI_TONE[tone])
            self._set('p' + key, w['plate'][key], text=plate)
            if image is not self.shown[key]:
                self.shown[key] = image
                w['photo'][key].config(image=image)
                w['empty'][key].config(text='暂无抓拍' if image is self.blank else '')
        key = tuple(values.get(s) for s in self.slots)
        if key != self.map_key:
            self.map_key = key
            w['map'].config(image=self.map_image(values))
        self._set('count', w['count'], text=('车位分布  ' + count_text)[:32])
        self._set('footer', w['footer'], text=footer[:32], color=footer_color)

    # ---------- records ----------
    def show_list(self, rows, index, pages, total):
        self._clear('智能停车系统·后台端')
        self.page = 'list'
        g = self.gui
        g.draw_text(x=120, y=42, text='共%d条  第%d/%d页' % (total, index + 1, max(1, pages)), origin='center',
                    font_size=8, color='#475569')
        if not rows:
            g.draw_text(x=120, y=160, text='暂无出入库记录', origin='center', font_size=11, color='#94A3B8')
        for i, row in enumerate(rows[:CUI_ROWS]):
            y = 54 + i * 48
            g.draw_image(x=4, y=y, image=self.Image.new('RGB', (232, 44), '#F1F5F9'))
            g.draw_text(x=10, y=y + 3, text=row['plate'], font_size=11, color='#0F172A')
            tag = record_tag(row)
            g.draw_text(x=104, y=y + 6, text=tag, font_size=7, color=CUI_STATUS.get(row['status'], '#475569'))
            g.draw_text(x=10, y=y + 25, text='入 ' + clock(row['entry_time']), font_size=7, color='#475569')
            g.draw_text(x=100, y=y + 25, text='出 ' + clock(row['exit_time']), font_size=7, color='#475569')
            record_id = row['id']
            g.add_button(x=192, y=y + 7, w=40, h=30, text='详情', onclick=lambda rid=record_id: self.push('detail', rid))
        g.draw_text(x=120, y=309, text='A 返回实时页    B 下一页', origin='center', font_size=8, color='#64748B')

    def show_detail(self, row, entry_path, exit_path, confirm=False):
        self._clear('智能停车系统·后台端')
        self.page = 'detail'
        g = self.gui
        g.draw_text(x=120, y=50, text=row['plate'], origin='center', font_size=16, color='#0F172A')
        tag = record_tag(row)
        g.draw_text(x=120, y=75, text=tag, origin='center', font_size=9, color=CUI_STATUS.get(row['status'], '#475569'))
        # Fixed columns so 入库/出库 and 卡号 line up regardless of text length (e.g. "--").
        for y, label, value, card in ((90, '入库', row['entry_time'], row['entry_card']),
                                      (108, '出库', row['exit_time'], row['exit_card'])):
            g.draw_text(x=8, y=y, text=label, font_size=8, color='#64748B')
            g.draw_text(x=40, y=y, text=clock(value), font_size=8, color='#334155')
            g.draw_text(x=128, y=y, text='卡号', font_size=8, color='#64748B')
            g.draw_text(x=160, y=y, text=card_text(card)[:10], font_size=8, color='#334155')
        for key, path, x in (('入库照片', entry_path, 4), ('出库照片', exit_path, 124)):
            g.draw_text(x=x + 56, y=136, text=key, origin='center', font_size=8, color='#475569')
            image, ok = self._fit(path, (112, 84))
            g.draw_image(x=x, y=146, image=image)
            if not ok:
                g.draw_text(x=x + 56, y=188, text='无照片', origin='center', font_size=8, color='#64748B')
        record_id = row['id']
        if confirm:
            # Two-step deletion: a single stray tap can never remove a record.
            g.draw_text(x=120, y=246, text='确认删除这条记录及照片？', origin='center', font_size=9, color='#B91C1C')
            g.add_button(x=16, y=262, w=96, h=32, text='确认删除', onclick=lambda: self.push('delete_yes', record_id))
            g.add_button(x=128, y=262, w=96, h=32, text='取消', onclick=lambda: self.push('delete_no', record_id))
        else:
            g.add_button(x=80, y=250, w=80, h=32, text='删除记录', onclick=lambda: self.push('delete', record_id))
        g.draw_text(x=120, y=309, text='A / B 返回记录列表', origin='center', font_size=8, color='#64748B')
