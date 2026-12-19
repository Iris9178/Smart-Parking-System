"""Check Baidu authentication and synthesize a short WAV; no hardware required."""
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def post(url, fields):
    request = urllib.request.Request(
        url, data=urllib.parse.urlencode(fields).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read()


def main():
    config = json.loads((ROOT / "configs/local/baidu.json").read_text())
    tokens = {}
    for service in ("ocr", "speech"):
        credentials = config[service]
        try:
            raw = post("https://aip.baidubce.com/oauth/2.0/token", {
                "grant_type": "client_credentials",
                "client_id": credentials["api_key"],
                "client_secret": credentials["secret_key"],
            })
        except urllib.error.HTTPError as exc:
            raw = exc.read()
        auth = json.loads(raw)
        token = auth.get("access_token")
        if token:
            tokens[service] = token
            print(service, "authentication: PASS (permission not yet verified)")
        else:
            print(service, "authentication: FAIL; code:", auth.get("error", "unknown"))
    if "speech" not in tokens:
        return 1
    token = tokens["speech"]
    audio = post("https://tsn.baidu.com/text2audio", {
        "tok": token, "tex": "车牌识别系统测试，欢迎光临。",
        "cuid": "smart-parking-probe", "ctp": 1, "lan": "zh",
        "aue": 6, "per": 0,
    })
    if not (audio.startswith(b"RIFF") and audio[8:12] == b"WAVE"):
        try:
            error = json.loads(audio)
            print("Speech synthesis failed; error code:", error.get("err_no", "unknown"))
        except (ValueError, UnicodeError):
            print("Speech synthesis returned an unexpected format")
        return 1
    target = ROOT / "data/probes/speech.wav"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(audio)
    print("Speech synthesis: PASS; WAV bytes:", len(audio))
    print("Audio saved to data/probes/speech.wav; speaker playback not tested")
    return 0 if "ocr" in tokens else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        # Do not print request URLs, tokens, credentials or response bodies.
        print("Probe failed:", type(exc).__name__)
        sys.exit(1)
