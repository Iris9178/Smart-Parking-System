"""Nonblocking plate OCR/speech flow shared by the integrated two-board probe."""
import queue
import threading
import time
import uuid
from two_board_probe import Baidu, RecentEvents, valid_event


class PlateRuntime:
    def __init__(self, config, sensor, stop):
        self.config, self.sensor, self.stop = config, sensor, stop
        self.service = Baidu(config, stop)
        self.jobs, self.results = queue.Queue(1), queue.Queue(4)
        self.click = threading.Event()
        self.busy, self.pending = False, None
        self.plate, self.status = "--", "点击拍照识别" if sensor else "等待车牌"
        self.recent = RecentEvents()
        self.worker = threading.Thread(target=self.work, daemon=True)
        self.worker.start()

    def work(self):
        while not self.stop.is_set():
            try:
                kind, value = self.jobs.get(timeout=.2)
            except queue.Empty:
                continue
            try:
                if kind == "ocr":
                    import cv2
                    camera = cv2.VideoCapture(self.config.get("camera_index", 0), cv2.CAP_V4L2)
                    try:
                        camera.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*"MJPG"))
                        camera.set(cv2.CAP_PROP_FRAME_WIDTH, 640)
                        camera.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)
                        camera.set(cv2.CAP_PROP_BUFFERSIZE, 1)
                        if not camera.isOpened():
                            raise ValueError("摄像头未打开")
                        if self.stop.wait(.4):
                            return
                        frame = None
                        for _ in range(4):
                            ok, current = camera.read()
                            if ok:
                                frame = current
                        if frame is None:
                            raise ValueError("摄像头读取失败")
                        ok, encoded = cv2.imencode('.jpg', frame)
                        if not ok:
                            raise ValueError("照片编码失败")
                    finally:
                        camera.release()
                    plate = self.service.recognize(encoded.tobytes())
                    self.results.put(("recognized", plate))
                else:
                    self.service.speak(value["plate"])
                    if not self.stop.is_set():
                        self.results.put(("played", value["id"]))
            except Exception as exc:
                # Only controlled service errors are suitable for the screen/log.
                detail = str(exc)[:55] if isinstance(exc, ValueError) else type(exc).__name__
                self.results.put(("error", (kind, value, detail)))

    def receive(self, msg, publish):
        kind = msg.get("type")
        if kind not in ("plate", "plate_ack"):
            return False
        if self.sensor and kind == "plate_ack":
            if self.pending and msg.get("id") == self.pending["event"]["id"]:
                status = msg.get("status")
                if status == "received":
                    self.status = "控制端已收到，正在播报"
                elif status in ("played", "failed"):
                    self.status = "识别同步及播报完成" if status == "played" else "播报失败:" + str(msg.get("detail", ""))[:40]
                    self.pending = None
        elif not self.sensor and kind == "plate" and valid_event(msg):
            event_id = msg["id"]
            if event_id in self.recent.items:
                ack = self.recent.items[event_id]
            elif self.busy:
                ack = self.recent.put(event_id, "failed", "控制端忙")
            else:
                self.busy = True
                self.plate, self.status = msg["plate"], "收到车牌，正在播报"
                ack = self.recent.put(event_id, "received")
                self.jobs.put_nowait(("speech", msg))
            publish(dict(ack, type="plate_ack"))
        return True

    def tick(self, connected, publish, now=None):
        now = time.monotonic() if now is None else now
        if self.click.is_set():
            self.click.clear()
            if not connected:
                self.status = "请先连接控制端MQTT"
            elif self.busy or self.pending:
                pass
            elif self.sensor:
                self.busy = True
                self.status = "拍照识别中，请稍候"
                self.jobs.put_nowait(("ocr", None))
        while not self.results.empty():
            kind, value = self.results.get_nowait()
            self.busy = False
            if kind == "recognized":
                self.plate = value
                event = {"type": "plate", "version": 1, "source": "entry",
                         "id": uuid.uuid4().hex, "plate": value}
                self.pending = {"event": event, "start": now, "last": None}
                self.status = "识别成功，等待控制端"
            elif kind == "played":
                ack = self.recent.put(value, "played")
                publish(dict(ack, type="plate_ack"))
                self.status = "播报完成"
            else:
                job, event, detail = value
                self.status = "失败:" + detail
                if job == "speech":
                    ack = self.recent.put(event["id"], "failed", detail)
                    publish(dict(ack, type="plate_ack"))
        if self.pending:
            if now-self.pending["start"] >= 75:
                self.status = "回执超时，处理结果未知"
                self.pending = None
            elif connected and (self.pending["last"] is None or now-self.pending["last"] >= 5):
                publish(self.pending["event"])
                self.pending["last"] = now
