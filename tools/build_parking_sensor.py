# 功能：生成ESP32车位端部署目录与ZIP；复制MicroPython依赖，注入被忽略的本地配置。
# 用法：python3 tools/build_parking_sensor.py；不安装/擦除开发板固件。
# 配置：configs/local/parking_sensor.json；输出含WiFi/MQTT密码，不提交GitHub。
import json
import os
import pprint
import shutil
import zipfile
from pathlib import Path

from build_esp32_probe import shared_wifi

ROOT=Path(__file__).resolve().parents[1]


def main():
    source=ROOT/'firmware/parking_sensor'
    local=ROOT/'configs/local/parking_sensor.json'
    config=json.loads((source/'config.example.json').read_text())
    if local.exists():config.update(json.loads(local.read_text()))
    else:
        # Reuse MQTT settings only; Wi-Fi must be explicitly set for the actual hotspot.
        settings=ROOT/'configs/local/two-board.json'
        if settings.exists():
            controller=json.loads(settings.read_text()).get('controller',{})
            for key in ('mqtt_port','mqtt_user','mqtt_password'):
                if key in controller:config[key]=controller[key]
        entry=ROOT/'dist/mindplus/入口_车牌传感器综合测试.py'
        if entry.exists():
            import ast
            tree=ast.parse(entry.read_text())
            assignment=next(n for n in tree.body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='CONFIG' for t in n.targets))
            config['mqtt_host']=ast.literal_eval(assignment.value)['mqtt_host']
        local.parent.mkdir(parents=True,exist_ok=True)
        with os.fdopen(os.open(local,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600),'w') as out:
            json.dump(config,out,ensure_ascii=False,indent=2)
    config=shared_wifi(config)
    output=ROOT/'dist/esp32/parking-sensor'
    output.mkdir(parents=True,exist_ok=True);output.chmod(0o700)
    for file in source.rglob('*'):
        if not file.is_file() or file.name.startswith('.') or '__pycache__' in file.parts:continue
        destination=output/file.relative_to(source)
        destination.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(file,destination);destination.chmod(0o600)
    destination=output/'config.json'
    with os.fdopen(os.open(destination,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600),'w') as out:
        json.dump(config,out,ensure_ascii=False,indent=2)
    archive_path=output.parent/'ESP32_车位感知测试.zip'
    with os.fdopen(os.open(archive_path,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600),'wb') as out:
        with zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED) as archive:
            for file in output.rglob('*'):
                if file.is_file():archive.write(file,file.relative_to(output))
    with zipfile.ZipFile(archive_path) as archive:assert archive.testzip() is None
    # Mind+ MicroPython code mode opens a directory, not a Python-block mpcode archive.
    mindplus=ROOT/'dist/mindplus/ESP32_车位感知测试'
    mindplus.mkdir(parents=True,exist_ok=True);mindplus.chmod(0o700)
    header=('# -*- coding: utf-8 -*-\n'
            '# 程序：ESP32-S车位感知测试（经典ESP32，Mind+ MicroPython代码模式）\n'
            '# 功能：10路去抖、首次全量/状态变化/5秒快照、自动重连、车位检测离线通知。\n'
            '# 接线：A1-A5 GPIO13/14/26/17/5；B1-B5 GPIO18/25/16/27/23；低电平占用。\n'
            '# 使用：Mind+打开本项目文件夹，在CONFIG填写热点和控制板IP，将main.py上传至板上。\n'
            '# 所有MQTT与去抖代码已嵌入；不需要另行上传库或config.json。\n'
            '# 依赖：板上需有适配经典ESP32的MicroPython；不是M10的Python运行环境。\n'
            '# 引脚21/22已用于车位输入，不同时连接LCD；无需百度密钥。\n'
            '# 配置含WiFi/MQTT密码，请勿上传GitHub。\n\n')
    main_source=(source/'main.py').read_text().replace('from umqtt.simple import MQTTClient, MQTTException','').replace('from debounce import SlotDebouncer','')
    main_source=main_source.replace("    with open('config.json') as stream:config=json.load(stream)","    config=dict(CONFIG)")
    code=(header+'CONFIG = '+pprint.pformat(config,width=90,sort_dicts=False)+'\n\n'
          +(source/'umqtt/simple.py').read_text()+'\n'
          +(source/'debounce.py').read_text()+'\n'+main_source)
    compile(code,'<ESP32-MindPlus>','exec')
    with os.fdopen(os.open(mindplus/'main.py',os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600),'w') as out:out.write(code)
    for filename,original in [('LICENSE-MicroPython.txt',source/'umqtt/LICENSE'),('THIRD_PARTY.md',source/'THIRD_PARTY.md'),('README.md',ROOT/'docs/parking-sensing.md')]:
        if original.exists():
            shutil.copyfile(original,mindplus/filename);(mindplus/filename).chmod(0o600)
    mindplus_zip=mindplus.parent/'ESP32_车位感知测试_MindPlus.zip'
    with os.fdopen(os.open(mindplus_zip,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600),'wb') as out:
        with zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED) as archive:
            for file in mindplus.iterdir():
                if file.is_file():archive.write(file,Path(mindplus.name)/file.name)
    with zipfile.ZipFile(mindplus_zip) as archive:assert archive.testzip() is None
    print('Mind+ project:',mindplus.name)
    print('Created:',archive_path.name)
    missing=[k for k in ('wifi_ssid','mqtt_host') if not config.get(k)]
    if missing:print('Fill CONFIG (Mind+) or config.json (multi-file) before upload: '+', '.join(missing))
    print('Upload main.py, debounce.py, config.json and umqtt/ to ESP32 running MicroPython.')


if __name__=='__main__':main()
