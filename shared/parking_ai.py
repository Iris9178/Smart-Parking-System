# 功能：车位智能推荐（距离、空位、已引导车辆三项打分 + 60 秒预约）与停车计费，供入口引导、管理端手机查询共用。
# 运行环境：Python3.7+标准库，无第三方依赖；由构建工具嵌入Mind+程序，可在电脑离线测试。
# 推荐：先排除没有可用空位的区域，再按三项打分（分数越小越好）：
#   离入口近 0.40、空位多 0.40、已引导车辆少 0.20；总分最低的区域胜出，再选区内最靠近入口、未被预约的空位。
#   推荐车位预约60秒，连续来车自动分流到其他区域，避免扎堆。
# 计费：15分钟内免费，之后每小时5元（不足1小时按1小时），24小时封顶40元；会员免费；演示时 1秒=1分钟(time_scale=60)。
import math

WEIGHTS = {'distance': 0.40, 'occupancy': 0.40, 'queue': 0.20}
ZONE_DISTANCE = {'A': 20, 'B': 45}   # 入口闸机到各区域的步行/行车距离（米），两区演示沙盘的设定值
SLOT_STEP = 3                       # 同一区域内相邻车位间距（米）
RESERVE_SECONDS = 60                # 推荐后预约时长
QUEUE_LIMIT = 4                     # 同一区域同时有4辆被引导车辆在路上视为完全拥堵
FEE_RULE = {'free_minutes': 15, 'hourly': 5, 'daily_cap': 40, 'time_scale': 60}


def zone_of(slot):
    """A3 -> A；Z07-12 -> Z07。"""
    if '-' in slot:
        return slot.split('-')[0]
    return slot.rstrip('0123456789') or slot


def score_zone(zone, max_distance, weights=WEIGHTS):
    """返回(代价, 各项分数)；没有可用空位返回None。所有分项归一到0~1，越小越好。"""
    capacity = max(1, zone['capacity'])
    free = len(zone['free_slots'])
    reserved = min(zone.get('reserved', 0), free)
    available = free - reserved
    if available <= 0:
        return None
    parts = {
        'distance': zone['distance'] / float(max_distance or 1),
        'occupancy': 1.0 - available / float(capacity),
        'queue': min(1.0, reserved / float(QUEUE_LIMIT)),
    }
    cost = sum(weights[k] * parts[k] for k in weights)
    return cost, parts


REASON = {'distance': '离入口近', 'occupancy': '空位充足', 'queue': '已引导车辆少'}


def _reason(ranking, weights):
    """用一句话说明为什么推荐这个区域（网页和手机查询直接展示）。"""
    best = ranking[0]
    if len(ranking) == 1:
        return '当前唯一有空位的区域'
    nearest = min(ranking, key=lambda r: (r['distance'], r['zone']))
    if best['zone'] != nearest['zone']:
        return '%s区较紧张，已为您分流' % nearest['zone']
    other = ranking[1]
    gains = sorted(((weights[k] * (other['parts'][k] - best['parts'][k]), k) for k in weights), reverse=True)
    good = [REASON[k] for gain, k in gains if gain > 0.005][:2]
    return '、'.join(good) if good else '综合最优'


def recommend(zones, weights=WEIGHTS):
    """zones: [{'name','distance','capacity','free_slots'[按远近排序],'reserved','reserved_slots'}]。
    返回 {'zone','slot','cost','ranking':[...],'reason','available','free'}；全满返回 zone=None。"""
    if not zones:
        return {'zone': None, 'slot': None, 'ranking': [], 'reason': '暂无车位数据', 'available': 0, 'free': 0}
    max_distance = max(z['distance'] for z in zones) or 1
    ranking = []
    for zone in zones:
        scored = score_zone(zone, max_distance, weights)
        if scored is None:
            continue
        cost, parts = scored
        free = len(zone['free_slots'])
        reserved = min(zone.get('reserved', 0), free)
        ranking.append({'zone': zone['name'], 'cost': round(cost, 3), 'parts': {k: round(v, 3) for k, v in parts.items()},
                        'free': free, 'capacity': zone['capacity'], 'distance': zone['distance'],
                        'reserved': reserved, 'available': free - reserved})
    ranking.sort(key=lambda r: (r['cost'], r['distance'], r['zone']))
    if not ranking:
        return {'zone': None, 'slot': None, 'ranking': [], 'reason': '车位已满', 'available': 0, 'free': 0}
    best = ranking[0]
    zone = next(z for z in zones if z['name'] == best['zone'])
    taken = set(zone.get('reserved_slots', ()))
    slot = next((s for s in zone['free_slots'] if s not in taken), zone['free_slots'][0])
    return {'zone': best['zone'], 'slot': slot, 'cost': best['cost'], 'ranking': ranking,
            'reason': _reason(ranking, weights), 'available': best['available'], 'free': best['free']}


def build_zones(slots, values, reserved=None, distance=None, now=0):
    """把车位快照(True占用/False空闲/None未知)整理成区域列表；未知车位不计为空位。"""
    distance = distance or ZONE_DISTANCE
    reserved = {s: t for s, t in (reserved or {}).items() if t > now}
    zones, order = {}, []
    for slot in slots:
        name = zone_of(slot)
        if name not in zones:
            order.append(name)
            zones[name] = {'name': name, 'distance': distance.get(name, 20 + 25 * len(order)), 'capacity': 0,
                           'free_slots': [], 'occupied': 0, 'unknown': 0, 'reserved': 0, 'reserved_slots': []}
        zone = zones[name]
        zone['capacity'] += 1
        value = values.get(slot)
        if value is False:
            zone['free_slots'].append(slot)
            if slot in reserved:
                zone['reserved'] += 1
                zone['reserved_slots'].append(slot)
        elif value is True:
            zone['occupied'] += 1
        else:
            zone['unknown'] += 1
    return [zones[n] for n in order]


def slot_distance(slot, distance=None):
    distance = distance or ZONE_DISTANCE
    digits = ''.join(ch for ch in slot if ch.isdigit())
    return distance.get(zone_of(slot), 30) + SLOT_STEP * (int(digits) - 1 if digits else 0)


# ---------------- 计费 ----------------

def parking_fee(seconds, member=False, rule=None):
    """返回(费用元, 计费分钟)。time_scale=60 时 1 秒现实时间按 1 分钟计（现场演示）。"""
    rule = dict(FEE_RULE, **(rule or {}))
    minutes = max(0.0, seconds) * rule['time_scale'] / 60.0
    if member or minutes <= rule['free_minutes']:
        return 0, minutes
    hours = int(math.ceil(minutes / 60.0))
    days, rest = divmod(hours, 24)
    fee = days * rule['daily_cap'] + min(rule['daily_cap'], rest * rule['hourly'])
    return fee, minutes


def duration_text(minutes):
    minutes = int(minutes)
    if minutes < 60:
        return '%d分钟' % minutes
    hours, rest = divmod(minutes, 60)
    if hours < 24:
        return '%d小时%02d分' % (hours, rest)
    days, hours = divmod(hours, 24)
    return '%d天%d小时%02d分' % (days, hours, rest)
