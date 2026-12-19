# 功能：ESP数字车位传感器去抖；连续稳定300ms后变更，占用为True、空闲为False。
# 兼容MicroPython和本地Python测试，时间由调用者使用ticks_diff换算成单调毫秒提供。
# 长时间未采样会重置候选计时，异常读数为None，不把未知状态算作空闲。
class SlotDebouncer:
    def __init__(self,slot_ids,stable_ms=300,max_gap_ms=250):
        self.stable_ms=stable_ms;self.max_gap_ms=max_gap_ms
        self.values={key:None for key in slot_ids}
        self.candidates={key:None for key in slot_ids}
        self.since={key:None for key in slot_ids};self.last=None
    def update(self,raw,now):
        gap=self.last is None or now-self.last>self.max_gap_ms
        self.last=now;changed=False
        for key in self.values:
            value=raw.get(key)
            if type(value) is not bool:
                if self.values[key] is not None:changed=True
                self.values[key]=None;self.candidates[key]=None;self.since[key]=None
                continue
            if gap or self.since[key] is None or self.candidates[key]!=value:
                self.candidates[key]=value;self.since[key]=now
            if now-self.since[key]>=self.stable_ms and self.values[key]!=value:
                self.values[key]=value;changed=True
        return changed
