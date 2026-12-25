"""Single-station adapter. Java resolves streams and is the only recipient of linked results."""
import hmac
import json
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

# Set these before importing OpenCV. The native decoder may otherwise log RTSP credentials.
os.environ.setdefault("OPENCV_FFMPEG_LOGLEVEL", "-8")
os.environ.setdefault("OPENCV_LOG_LEVEL", "SILENT")
os.environ.setdefault("OPENCV_FFMPEG_CAPTURE_OPTIONS",
                      "rtsp_transport;tcp|analyzeduration;200000|probesize;32768|rw_timeout;4000000")

from fastapi import FastAPI, Header, HTTPException
from pydantic import ValidationError

from aistation.api.app import create_app
from aistation.config import Settings
from aistation.runtime.tasks import ApiError
from configuration import Config, Meters
from workbench import Workbench, attach

TENANT = "jetlinks"
TTL = 30
log = logging.getLogger("uvicorn.error")


def project(body, algorithm):
    kind = body["eventType"]
    if kind == "video.alarm":
        phase = body["phase"]
    elif kind == "instrument.reading":
        phase = "reading"
    elif kind == "instrument.limit_alarm":
        phase = body["limitEvent"]["type"]
        phase = "open" if phase == "alarm" else phase
    else:
        return None
    if phase not in ("open", "recover", "reading", "count", "jump", "quality_unreadable"):
        return None
    stamp = datetime.fromisoformat(body.get("observedAt") or body["occurredAt"])
    fields = ("activeCount", "eventId", "taskId", "deviceId", "viewVersion", "test", "quality", "unit", "pointId",
              "reasonCode", "trackId", "alarmId", "frameId")
    result = {k: body[k] for k in fields if body.get(k) is not None}
    result.update(phase=phase, algorithm=algorithm, occurredAt=int(stamp.timestamp()*1000))
    if body.get("quality") == "GOOD" and body.get("value") is not None:
        result["value"] = body["value"]
    if body.get("test") and phase == "reading":
        raw = body.get("raw", {})
        if raw.get("text"):
            result["rawText"] = str(raw["text"])[:64]
        if raw.get("rawAngleDeg") is not None:
            result["angle"] = raw["rawAngleDeg"]
    return result


class Bridge:
    def __init__(self, settings):
        # Use the runtime without the standalone platform callback/lease dispatcher.
        self.mgr = m = create_app(settings).state.mgr
        self.lock, self.jobs, self.frames, self.urls = threading.RLock(), {}, {}, {}
        m.adapter.lease = lambda ref, *_: dict(leaseId=ref, uri=self.urls[ref])
        m.adapter.release = lambda _: None
        m.frame_observer = self.observe
        m.instruments = Meters(settings.data_dir, m.evidence, m.outbox, m.db, settings)
        m.instruments.docs = {}
        self.q = m.db.q
        self.q("""CREATE TABLE IF NOT EXISTS jl_plans(
          device TEXT PRIMARY KEY, version INTEGER, task TEXT UNIQUE, config TEXT)""")
        self.q("CREATE INDEX IF NOT EXISTS jl_results ON outbox(json_extract(body,'$.taskId'),created_at)")
        # No trial or supplemental evidence message can enter the JetLinks delivery queue.
        self.q("""CREATE TRIGGER IF NOT EXISTS jl_classify AFTER INSERT ON outbox
          WHEN json_extract(NEW.body,'$.test') IS NOT 0 OR
            json_extract(NEW.body,'$.eventType') NOT IN ('video.alarm','instrument.reading','instrument.limit_alarm')
            OR (json_extract(NEW.body,'$.eventType')='video.alarm' AND
                json_extract(NEW.body,'$.phase') NOT IN ('open','recover','count'))
            OR (json_extract(NEW.body,'$.eventType')='instrument.limit_alarm' AND
                json_extract(NEW.body,'$.limitEvent.type') NOT IN ('alarm','recover','jump','quality_unreadable'))
          BEGIN UPDATE outbox SET status='LOCAL' WHERE event_id=NEW.event_id; END""")
        # A recovery for one tracked person must not clear a region that is still occupied.
        self.q("CREATE TABLE IF NOT EXISTS jl_active(task TEXT, alarm TEXT, PRIMARY KEY(task,alarm))")
        self.q("""CREATE TRIGGER IF NOT EXISTS jl_occupancy AFTER INSERT ON outbox
          WHEN json_extract(NEW.body,'$.eventType')='video.alarm'
            AND json_extract(NEW.body,'$.businessAlgorithmId') IN ('v01-zone-intrusion','v05-zone-dwell')
            AND json_extract(NEW.body,'$.phase') IN ('open','recover')
          BEGIN
            INSERT OR IGNORE INTO jl_active
              SELECT json_extract(NEW.body,'$.taskId'),json_extract(NEW.body,'$.alarmId')
              WHERE json_extract(NEW.body,'$.phase')='open';
            DELETE FROM jl_active WHERE alarm=json_extract(NEW.body,'$.alarmId')
              AND json_extract(NEW.body,'$.phase')='recover';
            UPDATE outbox SET body=json_set(body,'$.activeCount',
              (SELECT count(*) FROM jl_active WHERE task=json_extract(NEW.body,'$.taskId')))
              WHERE event_id=NEW.event_id;
          END""")
        self.workbench = Workbench(self)
        self.stopping = threading.Event()
        self.sweeper = threading.Thread(target=self.cleanup, daemon=True)
        self.sweeper.start()

    def observe(self, runner, packet, meta, trace):
        obs = next((v for k, v in trace["observations"].items() if k != "frame"), {})
        boxes = [{k: d.get(k) for k in ("cls", "score", "bboxNorm", "trackId")}
                 for d in obs.get("detections", [])[:100]]
        self.frames[runner.body["taskId"]] = dict(detections=boxes, frameId=meta["frameId"],
                                                  capturedAt=int(meta["capturedEpoch"]*1000),
                                                  provider=obs.get("provider", "CPU"))

    def cleanup(self):
        ticks = 0
        while not self.stopping.wait(3):
            try:
                with self.lock:
                    for tid, job in list(self.jobs.items()):
                        if time.monotonic() > job["expires"]:
                            self.stop(tid)
                    self.workbench.expire()
                    ticks += 1
                    if ticks % 20 == 0:
                        self.q("DELETE FROM outbox WHERE status!='PENDING' AND created_at<?", (time.time()-3600,))
                        self.q("DELETE FROM readings WHERE created_at<?", (time.time()-86400,))
                        self.q("""DELETE FROM jl_task_labels WHERE created<? AND task NOT IN
                                  (SELECT task FROM jl_plans) AND task NOT IN
                                  (SELECT task_id FROM tasks WHERE status IN ('RUNNING','STARTING'))""",
                               (time.time()-86400,))
                        self.purge_evidence()
            except Exception:
                log.exception("Lease cleanup failed")

    def purge_evidence(self):
        root = (self.mgr.s.data_dir / "evidence").resolve()
        for eid, name in self.q("SELECT id,path FROM evidence WHERE created_at<? LIMIT 200", (time.time()-86400,)):
            path = Path(name)
            if path.parent.resolve() == root:
                path.unlink(missing_ok=True)
                self.q("DELETE FROM evidence WHERE id=?", (eid,))

    def close(self):
        self.stopping.set()
        self.sweeper.join()
        self.workbench.close()
        self.mgr.shutdown()
        self.mgr.outbox.shutdown()
        self.mgr.adapter.c.close()
        self.mgr.db.db.close()

    def stop(self, tid):
        if tid in self.jobs:
            self.mgr.submit(dict(action="stop", requestId=uuid.uuid4().hex, taskId=tid,
                                 revision=self.jobs[tid]["revision"]+1, tenantId=TENANT))
            self.q("DELETE FROM jl_active WHERE task=?", (tid,))
            self.jobs.pop(tid)
            self.urls.pop("media:jetlinks:"+tid, None)
            self.frames.pop(tid, None)
            self.mgr.instruments.docs.pop(tid, None)

    def launch(self, data, tid, config, test):
        self.workbench.check_algorithm(config.algorithm)
        uri = urlsplit(data["uri"])
        if uri.scheme not in ("http", "https") or not uri.hostname or uri.username or uri.query or \
                uri.fragment or not uri.path.endswith(".live.mp4"):
            raise HTTPException(400, "视频源无效")
        device, version = data["deviceId"], data["version"]
        ref = "media:jetlinks:"+tid
        pipe, doc = config.pipeline(tid)
        channel = dict(stationId=TENANT, deviceId=device, channelId=data.get("channelId") or device,
                       viewVersion=version, streamRef=ref)
        previous = self.mgr.get(tid, TENANT)
        rev = previous["expectedRevision"]+1 if previous else 1
        if doc:
            self.mgr.instruments.docs[tid] = dict(doc, deviceId=device, calibratedViewVersion=version)
        self.q("DELETE FROM jl_active WHERE task=?", (tid,))
        self.urls[ref] = data["uri"]
        try:
            self.mgr.submit(dict(requestId=uuid.uuid4().hex, action="upsert", taskId=tid,
                                 tenantId=TENANT, revision=rev, test=test, channel=channel,
                                 schedule={"timezone": "Asia/Shanghai", "alwaysOn": True},
                                 pipelines=json.loads(json.dumps([pipe]))))
        except Exception:
            self.urls.pop(ref, None)
            self.mgr.instruments.docs.pop(tid, None)
            raise
        self.q("INSERT OR REPLACE INTO jl_task_labels VALUES(?,?,?)", (tid, config.algorithm, time.time()))
        self.jobs[tid] = dict(device=device, version=version, revision=rev, test=test,
                              algorithm=config.algorithm, expires=time.monotonic()+TTL)

    def results(self, tid, algorithm, pending=False):
        sql = "SELECT body FROM outbox WHERE json_extract(body,'$.taskId')=?"
        sql += " AND status='PENDING' ORDER BY rowid LIMIT 16" if pending else " ORDER BY created_at DESC,rowid DESC LIMIT 24"
        events = (project(json.loads(row[0]), algorithm) for row in self.q(sql, (tid,)))
        return [e for e in events if e]

    def state(self, tid, algorithm):
        state = self.mgr.get(tid, TENANT) or {}
        stats = state.get("stats", {})
        fields = ("framesProcessed", "inferLatencyMsAvg", "actualFps", "eventsEmitted", "streamHealth",
                  "runnerAlive", "lastReadingError")
        frame = self.frames.get(tid, {})
        if time.time()*1000-frame.get("capturedAt", 0) > 4000:
            frame = dict(capturedAt=frame.get("capturedAt"), detections=[])
        pending = self.q("SELECT count(*) FROM outbox WHERE json_extract(body,'$.taskId')=? AND status='PENDING'",
                         (tid,))[0][0]
        return dict(id=tid, status=state.get("status", "WAITING"), pending=pending,
                    stats={k: stats[k] for k in fields if k in stats},
                    frame=frame, events=self.results(tid, algorithm)[:8])

    def command(self, op, data):
        with self.lock:
            if op == "plans":
                return {"plans": [dict(deviceId=d, version=v, id=t) for d, v, t in
                                  self.q("SELECT device,version,task FROM jl_plans")]}
            device, version, tid = data["deviceId"], data["version"], data.get("id")
            if op in ("poll", "stop"):
                job = self.jobs.get(tid)
                if not job or not job["test"] or (job["device"], job["version"]) != (device, version):
                    raise HTTPException(404, "试运行已结束，请重新启动")
                if op == "stop":
                    self.stop(tid)
                    return {}
                job["expires"] = time.monotonic()+TTL
                return self.state(tid, job["algorithm"])

            rows = self.q("SELECT version,task,config FROM jl_plans WHERE device=?", (device,))
            if op in ("trial", "publish"):
                test = op == "trial"
                if rows and not test:
                    raise HTTPException(409, "已有联动任务，请先停用")
                config = Config.model_validate(data["config"])
                tid = "jl-"+uuid.uuid4().hex
                self.launch(data, tid, config, test)
                if not test:
                    self.q("INSERT INTO jl_plans VALUES (?,?,?,?)",
                           (device, version, tid, config.model_dump_json()))
                return {"id": tid}
            if op == "detail" and not rows:
                return {"enabled": False}
            if not rows:
                raise HTTPException(409, "未找到联动任务")
            saved_version, key, raw = rows[0]
            config = Config.model_validate_json(raw)
            if op == "detail":
                return dict(enabled=True, version=saved_version, config=config.model_dump(),
                            **self.state(key, config.algorithm))
            if tid != key or saved_version != version:
                raise HTTPException(409, "联动任务已变更")
            if op == "disable":
                self.stop(tid)
                with self.mgr.db.transaction():
                    self.q("DELETE FROM jl_plans WHERE task=?", (tid,))
                    self.q("UPDATE outbox SET status='CANCELLED' WHERE json_extract(body,'$.taskId')=? AND status='PENDING'", (tid,))
                return {}
            if op == "tick":
                if tid in self.jobs and self.urls["media:jetlinks:"+tid] != data["uri"]:
                    self.stop(tid)
                if tid not in self.jobs:
                    self.launch(data, tid, config, False)
                job = self.jobs[tid]
                if tid in self.mgr.active():
                    job["expires"] = time.monotonic()+TTL
                return {"events": self.results(tid, config.algorithm, True)}
            if op == "ack":
                self.q("""UPDATE outbox SET status='DELIVERED',delivered_at=? WHERE event_id=?
                          AND json_extract(body,'$.taskId')=? AND status='PENDING'""",
                       (time.time(), data["eventId"], tid))
                return {}
            raise HTTPException(404)


def app_for(token, settings):
    @asynccontextmanager
    async def lifespan(app):
        app.state.bridge = Bridge(settings)
        try:
            yield
        finally:
            app.state.bridge.close()

    app = FastAPI(lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)

    attach(app, project)

    @app.post("/{op}")
    def invoke(op: str, data: dict, x_station_token: str = Header("")):
        if not hmac.compare_digest(token, x_station_token):
            raise HTTPException(403)
        try:
            return app.state.bridge.command(op, data)
        except ValidationError as exc:
            msg = exc.errors()[0]["msg"]
            raise HTTPException(400, msg[13:] if msg.startswith("Value error, ") else "请检查算法、区域及参数范围")
        except ApiError as exc:
            log.warning("AIStation rejected %s: %s %s", op, exc.code, exc.fields)
            raise HTTPException(409, "算法任务被拒绝 "+exc.code)
    return app


if __name__ == "__main__":
    import uvicorn
    token = os.getenv("AIS_JETLINKS_TOKEN", "")
    if len(token) < 32:
        raise SystemExit("Set AIS_JETLINKS_TOKEN to at least 32 random characters")
    directory = Path(os.getenv("AIS_JETLINKS_DATA", "~/.local/share/jetlinks-analytics")).expanduser()
    uvicorn.run(app_for(token, Settings(data_dir=directory)), host="127.0.0.1",
                port=int(os.getenv("AIS_JETLINKS_PORT", "18182")), access_log=False)
