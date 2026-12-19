"""Build private Mind+ packages from one maintained Python source."""
import ast
import copy
import json
import os
import pprint
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def render(source, config):
    tree = ast.parse(source)
    node = next(n for n in tree.body if isinstance(n, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == 'CONFIG' for t in n.targets))
    lines = source.splitlines(keepends=True)
    lines[node.lineno - 1:node.end_lineno] = ['CONFIG = ' + pprint.pformat(config, width=88, sort_dicts=False) + '\n']
    result = ''.join(lines)
    compile(result, '<mindplus-export>', 'exec')
    return result


def main():
    config_path = ROOT / 'configs/local/baidu.json'
    credentials = json.loads(config_path.read_text())
    source = (ROOT / 'shared/two_board_probe.py').read_text()
    tree = ast.parse(source)
    assignment = next(n for n in tree.body if isinstance(n, ast.Assign)
                      and any(isinstance(t, ast.Name) and t.id == 'CONFIG' for t in n.targets))
    defaults = ast.literal_eval(assignment.value)
    settings_path = ROOT / 'configs/local/two-board.json'
    settings = json.loads(settings_path.read_text()) if settings_path.exists() else {}
    output = ROOT / 'dist/mindplus'
    output.mkdir(parents=True, exist_ok=True)
    output.chmod(0o700)
    for role, filename in [('entry', '入口_车牌识别同步测试'), ('controller', '控制端_接收语音播报测试')]:
        config = dict(defaults)
        config.update(settings.get(role, {}))
        config.update(credentials['ocr' if role == 'entry' else 'speech'])
        config['role'] = role
        if role == 'controller':
            config['mqtt_host'] = settings.get(role, {}).get('mqtt_host', '127.0.0.1')
        code = render(source, config)
        py_path = output / (filename + '.py')
        # Both exports contain private settings; restrict permissions before writing.
        with os.fdopen(os.open(py_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'w') as stream:
            stream.write(code)
        project = json.loads((ROOT / 'configs/mindplus-project.json').read_text())
        project['code'] = code
        destination = output / (filename + '.mpcode')
        with os.fdopen(os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'wb') as raw:
            with zipfile.ZipFile(raw, 'w', zipfile.ZIP_DEFLATED) as archive:
                archive.writestr('project.json', json.dumps(project, ensure_ascii=False))
                archive.writestr('config.json', json.dumps({'appInfo': {'id': 'python-block', 'version': '0.1.0'}}))
                for asset in (ROOT / 'configs/mindplus-assets').iterdir():
                    archive.writestr(asset.name, asset.read_bytes())
        with zipfile.ZipFile(destination) as archive:
            assert archive.testzip() is None
            assert json.loads(archive.read('project.json'))['code'] == code
        print('Created:', destination.name)
    print('Private exports contain credentials. Do not upload them to GitHub.')
    if not settings.get('entry', {}).get('mqtt_host'):
        print('Before running entry: fill CONFIG mqtt_host with the controller Wi-Fi IP.')


if __name__ == '__main__':
    main()
