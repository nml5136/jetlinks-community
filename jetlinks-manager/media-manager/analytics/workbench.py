"""Station workbench. Every browser call is authorized by the configured JetLinks service."""
import hashlib
import ipaddress
import json
import os
import re
import secrets
import subprocess
import threading
import time
from dataclasses import dataclass, field
from typing import Literal, get_args
from urllib.parse import urlsplit

import anyio
import cv2
import httpx
from fastapi import Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from aistation.config import ROOT
from configuration import Algorithm, Config

PREFIX = "/video-ai"
SAMPLES = {"people": "dock_still_h264.mp4", "dial": "commons_23230830.jpg", "digital": "commons_202101990.jpg"}


def ok(result):
    return {"status": 200, "result": result}


def fail(code, message):
    raise HTTPException(code, message)


def check_camera(uri):
    """Require a station allowlist, literal IPv4 addresses and explicit RTSP ports."""
    try:
        address = urlsplit(uri)
        ip = ipaddress.IPv4Address(address.hostname)
        networks = os.getenv("AIS_CAMERA_CIDRS", "").split(",")
        allowed = any(ip in ipaddress.ip_network(n.strip()) for n in networks if n.strip())
        ports = {int(p) for p in os.getenv("AIS_CAMERA_PORTS", "554,8554").split(",")}
        if (address.scheme != "rtsp" or address.fragment or address.netloc.count("@") > 1
                or not address.path.startswith("/")
                or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_unspecified
                or not allowed or (address.port if address.port is not None else 554) not in ports
                or re.search(r"[\s\\\x00-\x1f\x7f]", uri)):
            raise ValueError()
    except (ValueError, TypeError):
        fail(400, "仅支持本站允许网段和端口的 RTSP 地址，请使用摄像机 IPv4 地址")


class Source(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["sample", "device", "rtsp"]
    deviceId: str = Field(default="", pattern=r"^[a-zA-Z0-9_.-]{0,64}$")
    version: int = 1
    uri: str = Field(default="", max_length=1500, repr=False)


class Switch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool


class Station:
    def __init__(self):
        self.base = os.getenv("AIS_JETLINKS_BASE", "http://127.0.0.1:8848").rstrip("/")
        self.client = httpx.Client(base_url=self.base, trust_env=False, timeout=5,
                                   event_hooks={"request": [lambda req: req.headers.pop("cookie", None)]})

    def get(self, path, token):
        try:
            response = self.client.get(path, headers={"X-Access-Token": token})
            if response.status_code in (401, 403):
                fail(response.status_code, "请检查登录状态和视频权限")
            response.raise_for_status()
            body = response.json()
            if body.get("status") != 200:
                fail(403, "请检查视频权限")
            return body["result"]
        except (httpx.HTTPError, ValueError, KeyError):
            fail(503, "无法连接本站 JetLinks 服务")

    def authorize(self, token, save=False):
        if not token:
            fail(401, "请先登录 JetLinks")
        me = self.get("/authorize/me", token)
        actions = {action for p in me.get("permissions", []) if p["id"] in ("video-binding", "*")
                   for action in p["actions"]}
        required = {"query", "play"}
        if save:
            required.add("save")
        if "*" not in actions and not required.issubset(actions):
            fail(403, "需要视频查询、预览及对应的配置权限")

    def check_binding(self, source, token):
        if source.kind != "device":
            return
        bindings = self.get("/media/bindings", token)
        if not any(b["deviceId"] == source.deviceId and int(b["version"]) == source.version
                   and b["enabled"] and b["state"] in ("idle", "healthy") for b in bindings):
            fail(409, "摄像机未就绪或绑定已变更，请重新选取")


@dataclass
class Input:
    source: Source
    token: str = field(repr=False)
    ref: str = field(default_factory=lambda: secrets.token_hex(24))
    lease: str = field(default_factory=lambda: secrets.token_hex(24))
    expires: float = field(default_factory=lambda: time.monotonic()+40)
    task: str = ""
    closed: threading.Event = field(default_factory=threading.Event)
    # Only one RTSP decoder per trial. Two readers consume the latest JPEG independently.
    jpeg: bytes = field(default=b"", repr=False)
    error: str = ""
    last_frame: float = 0

    def capture(self):
        cap = None
        try:
            cap = cv2.VideoCapture(self.source.uri, cv2.CAP_FFMPEG,
                                   [cv2.CAP_PROP_OPEN_TIMEOUT_MSEC, 6000, cv2.CAP_PROP_READ_TIMEOUT_MSEC, 5000])
            sample = 0
            while not self.closed.is_set() and cap.isOpened():
                valid, frame = cap.read()
                if not valid:
                    break
                if time.monotonic() < sample:
                    continue
                sample = time.monotonic() + .09
                valid, buf = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, 94])
                if valid:
                    self.jpeg = buf.tobytes()
                    self.last_frame = time.monotonic()
        except Exception:
            pass  # The underlying library can include credentials in its error text.
        finally:
            if cap is not None:
                cap.release()
            self.error = "RTSP 视频流中断，请检查地址、凭据和网络"

    def multipart(self):
        last = 0
        while not self.closed.is_set() and not self.error:
            if self.last_frame > last:
                last = self.last_frame
                frame = self.jpeg
                yield b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "+str(len(frame)).encode()+b"\r\n\r\n"+frame+b"\r\n"
            time.sleep(.03)


def sample_args(name):
    if name == "people":
        return ["-re", "-stream_loop", "-1", "-i", str(ROOT / "datasets/derived" / SAMPLES[name]), "-c:v", "copy"]
    # A static calibration image must not acquire spurious needle motion from inter-frame encoding.
    return ["-threads", "1", "-loop", "1", "-re", "-framerate", "10", "-i", str(ROOT / "datasets/samples/instruments" / SAMPLES[name]),
            "-vf", "pad=ceil(iw/2)*2:ceil(ih/2)*2", "-c:v", "libx264", "-threads", "2",
            "-qp", "1" if name == "dial" else "5", "-g", "1",
            "-preset", "ultrafast", "-tune", "zerolatency", "-pix_fmt", "yuv420p"]


def sample_stream(item):
    args = ["ffmpeg", "-nostdin", "-loglevel", "error", *sample_args(item.source.deviceId),
            "-an", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-frag_duration", "200000",
            "-f", "mp4", "pipe:1"]
    process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        while not item.closed.is_set():
            data = process.stdout.read1(65536)
            if not data:
                return
            yield data
    finally:
        process.stdout.close()
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class VideoStream(StreamingResponse):
    """Release the FFmpeg pipe or upstream HTTP reader immediately on a client disconnect."""

    def __init__(self, source, **kwargs):
        super().__init__(source, **kwargs)
        self.source = source

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(self.source.close)


class Workbench:
    def __init__(self, bridge):
        self.bridge, self.q = bridge, bridge.q
        self.station = Station()
        self.inputs = {}
        self.started = time.time()
        self.port = int(os.getenv("AIS_JETLINKS_PORT", "18182"))
        self.q("CREATE TABLE IF NOT EXISTS jl_switches (key TEXT PRIMARY KEY,enabled INTEGER)")
        self.q("CREATE TABLE IF NOT EXISTS jl_presets (name TEXT PRIMARY KEY,config TEXT,updated INTEGER)")
        self.q("CREATE INDEX IF NOT EXISTS jl_recent ON outbox(created_at DESC)")
        # The upstream stop operation replaces the task body. Preserve its original algorithm for event lookups.
        self.q("""CREATE TABLE IF NOT EXISTS jl_task_labels(
                  task TEXT PRIMARY KEY, algorithm TEXT NOT NULL, created REAL NOT NULL)""")
        self.models = {}
        self.verify_models()

    def verify_models(self):
        models = {}
        for (key, ver), m in self.bridge.mgr.registry.base_manifests.items():
            path = self.bridge.mgr.s.models_dir / m["file"]
            digest = ""
            size = 0
            if path.is_file():
                with path.open("rb") as file:
                    digest = hashlib.file_digest(file, "sha256").hexdigest()
                    size = path.stat().st_size
            models[key] = dict(id=key, version=ver, file=path.name, size=size, valid=digest == m["sha256"],
                               digest=digest, impl=m.get("impl"), license=m.get("license"), shape=m.get("inputShape"))
        self.models = models

    def enabled(self, key):
        return not self.q("SELECT 1 FROM jl_switches WHERE key=? AND enabled=0", (key,))

    def catalog(self):
        items = []
        for key in get_args(Algorithm):
            ver = "1.1.0" if key.startswith("v01") else "1.0.0"
            doc = self.bridge.mgr.registry.business.get((key, ver), {})
            refs = [m["id"] for m in doc.get("baseAlgorithms", [])]
            valid = doc.get("status") == "published" and all(self.models.get(r, {}).get("valid") and self.enabled(r)
                                                            for r in refs)
            items.append(dict(id=key, version=ver, models=refs, behavior=doc.get("behavior", {}).get("id"),
                              params=doc.get("overridable", []), ready=valid, enabled=self.enabled(key)))
        return items

    def check_algorithm(self, algorithm):
        entry = next(c for c in self.catalog() if c["id"] == algorithm)
        if not entry["ready"] or not entry["enabled"]:
            fail(409, "算法已停用或所依赖的模型不可用")

    def release(self, item):
        item.closed.set()
        self.inputs.pop(item.ref, None)
        if item.task:
            self.bridge.stop(item.task)

    def expire(self):
        for item in list(self.inputs.values()):
            if time.monotonic() > item.expires:
                self.release(item)

    def close(self):
        for item in self.inputs.values():
            item.closed.set()
        self.station.client.close()

    def create(self, source, token):
        if source.kind == "rtsp":
            check_camera(source.uri)
            source.deviceId = "temporary-rtsp"
        elif source.kind == "sample" and source.deviceId not in SAMPLES:
            fail(400, "样本不存在")
        elif source.kind == "device" and source.deviceId in ("", ".", ".."):
            fail(400, "请选择摄像机")
        if source.kind != "rtsp":
            source.uri = ""
        self.station.check_binding(source, token)
        with self.bridge.lock:
            if len(self.inputs) >= self.bridge.mgr.s.max_tasks or sum(i.token == token for i in self.inputs.values()) >= 4:
                fail(409, "同时预览数量已达上限，请先关闭其他调试窗口")
            item = Input(source, token)
            self.inputs[item.ref] = item
        if source.kind == "rtsp":
            threading.Thread(target=item.capture, daemon=True).start()
        return item

    def lookup(self, ref, token):
        item = self.inputs.get(ref)
        if not item or item.token != token or item.closed.is_set():
            fail(404, "试运行已过期，请重新打开")
        return item

    def stream(self, item):
        headers = {"Cache-Control": "no-store"}
        if item.source.kind == "rtsp":
            return VideoStream(item.multipart(), media_type="multipart/x-mixed-replace; boundary=frame", headers=headers)
        if item.source.kind == "sample":
            body = sample_stream(item)
        else:
            def forward():
                with self.station.client.stream("GET", "/media/bindings/"+item.source.deviceId+"/live.mp4",
                                                headers={"X-Access-Token": item.token}, timeout=15) as stream:
                    if stream.status_code == 200 and stream.headers.get("Content-Type", "").startswith("video/mp4"):
                        for part in stream.iter_bytes():
                            if item.closed.is_set():
                                return
                            yield part
            body = forward()
        return VideoStream(body, media_type="video/mp4", headers=headers)

    def tasks(self, token):
        rows = []
        with self.bridge.lock:
            for entry in self.bridge.command("plans", {})["plans"]:
                info = self.bridge.command("detail", entry)
                rows.append(dict(entry, algorithm=info["config"]["algorithm"], test=False,
                                 status=info["status"], stats=info["stats"], pending=info["pending"]))
            for item in list(self.inputs.values()):
                if item.token != token or item.task not in self.bridge.jobs:
                    continue
                algorithm = self.bridge.jobs[item.task]["algorithm"]
                info = self.bridge.state(item.task, algorithm)
                rows.append(dict(deviceId=item.source.deviceId, id=item.task, ref=item.ref, test=True,
                                 status=info["status"], algorithm=algorithm, stats=info["stats"]))
        return rows

    def recent(self, project, device, algorithm, phase, test):
        args = [int(test), time.time()-3600]
        where = ["json_extract(o.body,'$.test')=?", "o.created_at>=?",
                 "json_extract(o.body,'$.eventType') in ('video.alarm','instrument.reading','instrument.limit_alarm')"]
        for value, key in [(device, "json_extract(o.body,'$.deviceId')"),
                           (algorithm, "l.algorithm")]:
            if value:
                where.append(key+"=?")
                args.append(value)
        sql = """SELECT o.body, coalesce(l.algorithm,json_extract(o.body,'$.businessAlgorithmId')),o.status
                 FROM outbox o LEFT JOIN jl_task_labels l ON l.task=json_extract(o.body,'$.taskId') WHERE """
        rows = self.q(sql+" AND ".join(where)+" ORDER BY o.created_at DESC LIMIT 500", args)
        results = []
        for raw, key, status in rows:
            event = project(json.loads(raw), key)
            if event and (not phase or phase == event["phase"]):
                event.pop("rawText", None)
                results.append(dict(event, delivery=status))
                if len(results) == 100:
                    break
        return results

    def health(self):
        try:
            gpu = subprocess.check_output(["nvidia-smi", "--query-gpu=name,utilization.gpu,memory.used,memory.total",
                                           "--format=csv,noheader,nounits"], stderr=subprocess.DEVNULL,
                                          timeout=2, text=True).strip().splitlines()
        except (OSError, subprocess.SubprocessError):
            gpu = []
        with self.bridge.lock:
            active = self.bridge.mgr.active()
            stats = [self.bridge.mgr.get(tid, "jetlinks")["stats"] for tid in active]
            return dict(started=int(self.started*1000), device=self.bridge.mgr.s.device,
                        node=self.bridge.mgr.s.node_id, active=len(active), limit=self.bridge.mgr.s.max_tasks,
                        gpu=gpu, pending=self.q("SELECT count(*) FROM outbox WHERE status='PENDING'")[0][0],
                        fps=round(sum(s.get("actualFps") or 0 for s in stats), 2),
                        providers=list({frame["provider"] for frame in self.bridge.frames.values()}))



def attach(app, project):
    from fastapi.exceptions import RequestValidationError
    from aistation.runtime.tasks import ApiError

    @app.exception_handler(HTTPException)
    async def error(request, exc):
        return JSONResponse({"status": exc.status_code, "message": exc.detail, "detail": exc.detail},
                            status_code=exc.status_code)

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        # Never echo a source URI or its credentials in a validation error.
        return JSONResponse({"status": 400, "message": "请检查视频源、标定点、区域和算法参数"}, status_code=400)

    @app.exception_handler(ApiError)
    async def rejected(request, exc):
        return JSONResponse({"status": 409, "message": "分析服务拒绝任务 "+exc.code}, status_code=409)

    def station():
        return app.state.bridge.workbench

    def user(x_access_token: str = Header("")):
        station().station.authorize(x_access_token)
        return x_access_token

    def editor(x_access_token: str = Header("")):
        station().station.authorize(x_access_token, True)
        return x_access_token

    @app.get("/_inference/{lease}.live.mp4")
    def inference(lease: str):
        # This random, independent lease is only given to the local decoder.
        item = next((i for i in list(station().inputs.values()) if i.lease == lease), None)
        if not item or item.closed.is_set() or item.expires <= time.monotonic():
            fail(404, "流已失效")
        return station().stream(item)

    @app.get(PREFIX+"/catalog")
    def catalog(token=Depends(user)):
        w = station()
        return ok(dict(algorithms=w.catalog(), models=[dict(m, enabled=w.enabled(m["id"])) for m in w.models.values()],
                       rtsp=bool(os.getenv("AIS_CAMERA_CIDRS")),
                       presets=[dict(name=n, config=json.loads(c), updated=u) for n, c, u in
                                w.q("SELECT name,config,updated FROM jl_presets ORDER BY updated DESC")]))

    @app.put(PREFIX+"/catalog/{key}")
    def switch(key: str, data: Switch, token=Depends(editor)):
        w = station()
        with w.bridge.lock:
            if key not in get_args(Algorithm) and key not in w.models:
                fail(404, "没有这个算法或模型")
            affected = {a["id"] for a in w.catalog() if key in a["models"] or key == a["id"]}
            using = {j["algorithm"] for j in w.bridge.jobs.values()}
            using.update(json.loads(r[0])["algorithm"] for r in w.q("SELECT config FROM jl_plans"))
            if not data.enabled and affected & using:
                fail(409, "仍有任务依赖该项，请先停止相关任务")
            w.q("INSERT OR REPLACE INTO jl_switches VALUES(?,?)", (key, int(data.enabled)))
        return ok({"enabled": data.enabled})

    @app.post(PREFIX+"/verify")
    def verify(token=Depends(editor)):
        station().verify_models()
        return ok({"verified": True})

    @app.put(PREFIX+"/presets/{name}")
    def save(name: str, config: Config, token=Depends(editor)):
        if not re.fullmatch(r"[\w.-]{1,48}", name) or name in (".", ".."):
            fail(400, "名称请使用中文、数字、英文字母、点、下划线或短横线")
        station().q("INSERT OR REPLACE INTO jl_presets VALUES(?,?,?)",
                    (name, config.model_dump_json(), int(time.time()*1000)))
        return ok({"name": name})

    @app.delete(PREFIX+"/presets/{name}")
    def delete(name: str, token=Depends(editor)):
        station().q("DELETE FROM jl_presets WHERE name=?", (name,))
        return ok({})

    @app.get(PREFIX+"/tasks")
    def tasks(token=Depends(user)):
        return ok(station().tasks(token))

    @app.get(PREFIX+"/events")
    def events(device: str = "", algorithm: str = "", phase: str = "", test: bool = False, token=Depends(user)):
        return ok(station().recent(project, device, algorithm, phase, test))

    @app.get(PREFIX+"/health")
    def health(token=Depends(user)):
        return ok(station().health())

    @app.post(PREFIX+"/inputs")
    def create(data: Source, token=Depends(user)):
        w = station()
        if data.kind == "rtsp":
            w.station.authorize(token, True)
        item = w.create(data, token)
        return ok({"ref": item.ref})

    @app.get(PREFIX+"/inputs/{ref}/live.mp4")
    def live(ref: str, token=Depends(user)):
        w = station()
        item = w.lookup(ref, token)
        w.station.check_binding(item.source, token)
        return w.stream(item)

    @app.post(PREFIX+"/inputs/{ref}/renew")
    def renew(ref: str, token=Depends(user)):
        w = station()
        item = w.lookup(ref, token)
        w.station.check_binding(item.source, token)
        if item.source.kind == "rtsp":
            w.station.authorize(token, True)
        if item.error:
            fail(409, item.error)
        item.expires = time.monotonic()+40
        return ok({})

    @app.delete(PREFIX+"/inputs/{ref}")
    def close(ref: str, token=Depends(user)):
        w = station()
        with w.bridge.lock:
            w.release(w.lookup(ref, token))
        return ok({})

    @app.post(PREFIX+"/inputs/{ref}/trials")
    def start(ref: str, data: Config, token=Depends(user)):
        w = station()
        item = w.lookup(ref, token)
        if item.source.kind == "rtsp":
            w.station.authorize(token, True)
        src = item.source
        w.station.check_binding(src, token)
        with w.bridge.lock:
            if item.closed.is_set() or item.task in w.bridge.jobs:
                fail(409, "请先停止当前任务或重新打开视频")
            result = w.bridge.command("trial", dict(deviceId=src.deviceId, version=src.version,
                uri=f"http://127.0.0.1:{w.port}/_inference/{item.lease}.live.mp4", config=data.model_dump()))
            item.task = result["id"]
        return ok(result)

    def control(op, ref, tid, token):
        w = station()
        with w.bridge.lock:
            item = w.lookup(ref, token)
            if not item.task or item.task != tid:
                fail(404, "该任务已停止")
            response = w.bridge.command(op, dict(id=tid, deviceId=item.source.deviceId, version=item.source.version))
            if op == "stop":
                item.task = ""
            return ok(response)

    @app.post(PREFIX+"/inputs/{ref}/trials/{tid}/poll")
    def poll(ref: str, tid: str, token=Depends(user)):
        return control("poll", ref, tid, token)

    @app.delete(PREFIX+"/inputs/{ref}/trials/{tid}")
    def stop(ref: str, tid: str, token=Depends(user)):
        return control("stop", ref, tid, token)

