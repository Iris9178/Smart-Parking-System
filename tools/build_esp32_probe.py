# 功能：用ESP32上传模板生成联网测试或10路车位感知mpcode与Arduino源码。
# 车位构建：python3 tools/build_esp32_probe.py --occupancy；复用已验证WiFi/MQTT实现。
# 用法：python3 tools/build_esp32_probe.py；WiFi统一读取configs/local/network.json，MQTT/引脚读取parking_sensor.json。
# 导出：dist/mindplus/ESP32_联网通信测试.mpcode；含私密配置，不上传GitHub。
import json
import os
import zipfile
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


def shared_wifi(config,path=None):
    """One local WiFi profile overrides stale per-device fields without exposing passwords."""
    path=ROOT/'configs/local/network.json' if path is None else Path(path)
    result=dict(config)
    if path.exists():
        data=json.loads(path.read_text())
        if not isinstance(data,dict):raise ValueError('Invalid common network config')
        for key in ('wifi_ssid','wifi_password'):
            if key in data:
                if not isinstance(data[key],str):raise ValueError('Invalid common WiFi field: '+key)
                result[key]=data[key]
    return result


def render(source,config):
    a=source.index('// CONFIG_BEGIN');b=source.index('// CONFIG_END',a)
    names={'WIFI_SSID':'wifi_ssid','WIFI_PASSWORD':'wifi_password','MQTT_HOST':'mqtt_host',
           'MQTT_USER':'mqtt_user','MQTT_PASSWORD':'mqtt_password'}
    lines=['// CONFIG_BEGIN']
    for name,key in names.items():
        value=config.get(key,'siot' if key=='mqtt_user' else '')
        lines.append('const char* '+name+' = '+json.dumps(value,ensure_ascii=False)+';')
    port=config.get('mqtt_port',1883)
    if type(port) is not int or not 1<=port<=65535:raise ValueError('Invalid mqtt_port')
    lines.append('const uint16_t MQTT_PORT = '+str(port)+';')
    return source[:a]+'\n'.join(lines)+'\n'+source[b:]


def occupancy_header(config):
    source=(ROOT/'firmware/parking_sensor/parking_slots.h').read_text()
    slots=config['slots'] if 'slots' in config else json.loads((ROOT/'firmware/parking_sensor/config.example.json').read_text())['slots']
    expected=('A1','A2','A3','A4','A5','B1','B2','B3','B4','B5')
    if set(slots)!=set(expected):raise ValueError('Expected A1-A5, B1-B5 slots')
    pins=[slots[k] for k in expected]
    if len(set(pins))!=len(pins) or any(type(p) is not int or not 0<=p<=33 for p in pins):raise ValueError('Invalid or duplicate GPIO')
    level=config.get('occupied_level',0)
    if type(level) is not int or level not in (0,1):raise ValueError('Invalid occupied_level')
    a=source.index('// SLOT_CONFIG_BEGIN');b=source.index('// SLOT_CONFIG_END',a)
    lines=['// SLOT_CONFIG_BEGIN','const uint8_t PARKING_OCCUPIED_LEVEL = '+str(level)+';','ParkingSlot parkingSlots[] = {']
    lines += ['  {'+json.dumps(k)+','+str(slots[k])+',-1,-1,0},' for k in expected]
    lines += ['};']
    return source[:a]+'\n'.join(lines)+'\n'+source[b:]


def main(occupancy=False):
    local=ROOT/'configs/local/parking_sensor.json'
    config=shared_wifi(json.loads(local.read_text()) if local.exists() else {})
    source=(ROOT/'firmware/parking_sensor/network_probe.ino').read_text()
    code=render(source,config)
    if occupancy:
        code='#define PARKING_OCCUPANCY 1\n'+code
        code=code.replace('#include "parking_slots.h"',occupancy_header(config))
        slots=config.get('slots',json.loads((ROOT/'firmware/parking_sensor/config.example.json').read_text())['slots'])
        pin_note=' * A1-A5=GPIO'+('/'.join(str(slots[k]) for k in ('A1','A2','A3','A4','A5')))+'，B1-B5=GPIO'+('/'.join(str(slots[k]) for k in ('B1','B2','B3','B4','B5')))+'。\n'
        code=('/* 主要功能：10路真实车位检测、300ms去抖、5秒全量上报、断线重连。\n'
              ' * Mind+上传模式/Arduino C/手动编辑；串口115200。默认低电平占用。\n'
              ' * 扩展板：LY-AS-ESP32 V1.0；按数字GPIO接口接线。\n'+pin_note+
              ' * 配置位置CONFIG_BEGIN；G=GND，V=3.3V，S=信号。 */\n'+code)
    project=json.loads((ROOT/'configs/esp32-upload-project.json').read_text())
    settings=json.loads((ROOT/'configs/esp32-upload-config.json').read_text())
    assert settings['appInfo']['id']=='upload'
    assert 'dev-DFRobot-Esp32@0.0.2' in project['extensions']
    project['code']=code
    # Preserve user-selected board and known upload-mode schema; do not invent device IDs.
    stage=project['targets'][0]
    stage['comments']['esp32-probe-help']={'blockId':None,'x':40,'y':60,'width':420,'height':120,
        'minimized':False,'text':('ESP32车位采集：10路GPIO，低电平占用，稳定300ms后上报。' if occupancy else 'ESP32联网测试。')+'WiFi已从本机共享配置填入；核对控制板IP，在手动编辑中上传。串口115200。'}
    output=ROOT/'dist/mindplus';output.mkdir(parents=True,exist_ok=True)
    base=output/('ESP32_车位感知测试' if occupancy else 'ESP32_联网通信测试')
    with os.fdopen(os.open(str(base)+'.ino',os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600),'w') as stream:stream.write(code)
    with os.fdopen(os.open(str(base)+'.mpcode',os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600),'wb') as raw:
        with zipfile.ZipFile(raw,'w',zipfile.ZIP_DEFLATED) as archive:
            archive.writestr('project.json',json.dumps(project,ensure_ascii=False))
            archive.writestr('config.json',json.dumps(settings,ensure_ascii=False))
            for asset in (ROOT/'configs/esp32-upload-assets').iterdir():archive.writestr(asset.name,asset.read_bytes())
    with zipfile.ZipFile(str(base)+'.mpcode') as archive:
        assert archive.testzip() is None
        assert json.loads(archive.read('project.json'))['code']==code
    print('Created:',base.name+'.mpcode')
    missing=[key for key in ('wifi_ssid','mqtt_host') if not config.get(key)]
    if missing:print('Fill CONFIG before upload: '+', '.join(missing))
    print('Mind+ upload / Arduino C / manual editing. Serial monitor 115200.')


if __name__=='__main__':
    import sys
    main(occupancy='--occupancy' in sys.argv)
