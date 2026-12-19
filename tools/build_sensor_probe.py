# 功能：生成含依赖的独立Mind+入口/控制端项目，注入本地配置并检查打包完整性。
# 使用：python3 tools/build_sensor_probe.py --integrated [--controller-only] [--out 目录]；默认导出到dist/mindplus。
# 综合版导出名：入口端、出口端、管理端（.py/.mpcode）。
# --set 键=值：覆盖导出CONFIG（如 --set gate_open_angle=160）；--out：导出到单独文件夹；CONFIG优先沿用该文件夹旧导出，否则沿用dist/mindplus的同名导出。
"""Build standalone Mind+ test packages."""
import ast
import json
import os
import zipfile
from pathlib import Path
from build_mindplus import render

ROOT = Path(__file__).resolve().parents[1]


def main(integrated=False, controller_only=False, out=None, overrides=None):
    source = (ROOT / ('shared/entry_workflow.py' if integrated else 'shared/sensor_probe.py')).read_text()
    node = next(n for n in ast.parse(source).body if isinstance(n, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == 'CONFIG' for t in n.targets))
    defaults = ast.literal_eval(node.value)
    settings_file = ROOT / 'configs/local/two-board.json'
    settings = json.loads(settings_file.read_text()) if settings_file.exists() else {}
    default_output = ROOT / 'dist/mindplus'
    output = Path(out) if out else default_output
    if not output.is_absolute():output = ROOT / output
    output.mkdir(parents=True, exist_ok=True)
    roles=[('sensor','传感器端_RFID测距舵机测试'),('controller','控制端_传感器同步测试')]
    if integrated:roles.append(('exit','出口_车牌传感器综合测试'))
    for role,old_name in roles:
        if controller_only and role != 'controller':
            continue
        name = ({'sensor':'入口端','controller':'管理端','exit':'出口端'}[role]) if integrated else old_name
        legacy = {'sensor':'入口_车牌传感器综合测试','controller':'控制端_车牌传感器综合测试','exit':'出口_车牌传感器综合测试'}[role]
        config = dict(defaults)
        # Preserve settings edited in a previous local export (new name first, then legacy names).
        fixed = {'sensor':'smart_parking_entry','controller':'smart_parking_controller','exit':'smart_parking_exit'}[role]
        candidates = [output / (name + '.py'), output / (fixed + '.py'), default_output / (name + '.py')]
        if integrated:
            candidates += [default_output / (legacy + '.py'), default_output / ('入口_车牌传感器综合测试.py')]
        previous = next((c for c in candidates if c.exists()), candidates[0])
        if previous.exists():
            previous_tree = ast.parse(previous.read_text())
            previous_config = next(n for n in previous_tree.body if isinstance(n, ast.Assign)
                                   and any(isinstance(t, ast.Name) and t.id == 'CONFIG' for t in n.targets))
            config.update(ast.literal_eval(previous_config.value))
        local = settings.get('controller', {})
        for key in ('mqtt_user', 'mqtt_password', 'mqtt_port'):
            if key in local:
                config[key] = local[key]
        config['role'] = role
        for key, value in (overrides or {}).items():
            config[key] = value  # explicit --set wins over preserved settings
        if role == 'controller':
            config['mqtt_host'] = '127.0.0.1'
        config['enable_plate'] = integrated
        if integrated:
            credentials = json.loads((ROOT / 'configs/local/baidu.json').read_text())
            config.update(credentials['speech' if role == 'controller' else 'ocr'])
        code = render(source, config)
        if integrated:
            # Inline maintained helpers so each Mind+ export runs independently.
            helper = (ROOT / 'shared/two_board_probe.py').read_text()
            nodes = ast.parse(helper).body
            selected = [n for n in nodes if isinstance(n, (ast.Import, ast.ImportFrom))
                        or isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in
                        ('parse_plate', 'vehicle_srgb', 'valid_event', 'RecentEvents', 'Baidu')]
            lines = helper.splitlines(keepends=True)
            prelude = '\n'.join(''.join(lines[n.lineno-1:n.end_lineno]) for n in selected)
            sensor_source = (ROOT / 'shared/sensor_probe.py').read_text()
            sensor_lines = sensor_source.splitlines(keepends=True)
            sensor_helpers = [n for n in ast.parse(sensor_source).body
                              if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in ('RC522','uid_number','network_addresses')]
            prelude += '\n' + '\n'.join(''.join(sensor_lines[n.lineno-1:n.end_lineno]) for n in sensor_helpers)
            protocol=(ROOT / 'shared/controller_protocol.py').read_text()
            ai=(ROOT / 'shared/parking_ai.py').read_text()
            state=(ROOT / 'shared/parking_state.py').read_text().replace('from parking_ai import build_zones, recommend, RESERVE_SECONDS\n','')
            sandbox=(ROOT / 'shared/parking_sandbox.py').read_text()
            vehicles_source=(ROOT / 'shared/parking_vehicles.py').read_text()
            prelude += '\n'+protocol+'\n'+ai+'\n'+state+'\n'+vehicles_source+'\n'+sandbox
            records=(ROOT / 'shared/parking_records.py').read_text().replace('from parking_ai import parking_fee, duration_text, FEE_RULE\n','')
            records+='\n'+(ROOT / 'shared/parking_web.py').read_text().replace('from parking_sandbox import SANDBOX_CSS, SANDBOX_HTML, SANDBOX_JS, THREE_JS\n','')
            screen=(ROOT / 'shared/controller_ui.py').read_text().replace('from parking_records import clock\n','')
            prelude += '\n'+records+'\n'+screen
            code=code.replace('from parking_records import open_store, UNKNOWN_PLATE, normalize_plate, DEFAULT_MEMBERS, lookup_plate, plate_report\n','').replace('from parking_ai import zone_of\n','').replace('from parking_web import start_web\n','').replace('from controller_ui import ControllerScreen\n','')
            code=code.replace('from parking_vehicles import VehicleTracker\n','')
            code=code.replace('from parking_state import ParkingState, SLOT_IDS, PARKING_TOPIC, PARKING_COMMAND_TOPIC','')
            code=code.replace('from controller_protocol import Dashboard, PhotoAssembler, make_photo_parts, NodeMonitor, gate_open_flags','')
            code = prelude + '\n' + code.replace('from sensor_probe import RC522, network_addresses', '').replace(
                'from two_board_probe import Baidu, RecentEvents, valid_event', '')
            compile(code, '<integrated>', 'exec')
        header = ('# -*- coding: utf-8 -*-\n# 程序：' + name + '\n'
                  '# 主要功能：' + ('车辆检测、预览识别、刷卡抬杆和离车落杆；入口/出口按本文件role独立运行，空闲显示车位图，入口有引导；支持管理端手动放行。' if role!='controller'
                    else '管理端：三终端在线、入口/出口实时流程与抓拍、车位分布；出入库记录数据库(30条)与记录页；A/B手动入场/出场或翻页；语音播报。') + '\n'
                  '# 运行环境：行空板M10、Mind+ Python、SIoT V2、MQTT1883。\n'
                  '# 配置：搜索 CONFIG =；入口填控制板Wi-Fi IP，控制端填127.0.0.1。\n'
                  '# 接线：入口/出口RFID I2C、Trig P21、Echo P22、舵机P23、USB相机；控制端接音箱。\n'
                  '# 连接通知与小分片照片使用parking_sensor_state；异常离线检测有延迟。\n'
                  '# 控制端无需入口传感器；入口不等待控制端，管理端手动放行仅对仍在识别区的同一辆车有效；落杆后上报入库事件。\n'
                  '# 百度识别/语音需要互联网。停止使用Mind+或Home。导出含密钥，禁止公开上传。\n\n')
        code = header + code
        compile(code, '<export>', 'exec')
        project = json.loads((ROOT / 'configs/mindplus-project.json').read_text())
        project['code'] = code
        for extension in ('.py', '.mpcode'):
            path = output / (name + extension)
            with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'wb') as stream:
                if extension == '.py':
                    stream.write(code.encode())
                else:
                    with zipfile.ZipFile(stream, 'w', zipfile.ZIP_DEFLATED) as archive:
                        archive.writestr('project.json', json.dumps(project, ensure_ascii=False))
                        archive.writestr('config.json', json.dumps({'appInfo': {'id': 'python-block', 'version': '0.1.0'}}))
                        for asset in (ROOT / 'configs/mindplus-assets').iterdir():
                            archive.writestr(asset.name, asset.read_bytes())
        with zipfile.ZipFile(output / (name + '.mpcode')) as archive:
            assert archive.testzip() is None
            assert json.loads(archive.read('project.json'))['code'] == code
        print('Built:', name)


if __name__ == '__main__':
    import sys
    out = sys.argv[sys.argv.index('--out')+1] if '--out' in sys.argv else None
    overrides = {}
    for i, arg in enumerate(sys.argv):
        if arg == '--set':
            key, value = sys.argv[i+1].split('=', 1)
            try:
                overrides[key] = json.loads(value)
            except ValueError:
                overrides[key] = value  # dotted IP/host values are plain strings
    main(integrated="--integrated" in sys.argv, controller_only="--controller-only" in sys.argv, out=out, overrides=overrides)
