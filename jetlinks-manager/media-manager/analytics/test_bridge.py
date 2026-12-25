"""Run with the AIStation virtualenv. The optional live test only uses local fixtures."""
import json
import math
import os
import socket
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from typing import get_args
from unittest.mock import patch

from fastapi.testclient import TestClient
from pydantic import ValidationError
from aistation.config import Settings, ROOT
from bridge import Bridge, TENANT, app_for, project
from configuration import Config, Algorithm

FULL = [[0, 0], [1, 0], [1, 1], [0, 1]]
DIAL = [[0, 0], [1, 1], [.5, .5], [.2, .8], [.8, .8]]


class ContractTest(unittest.TestCase):
    def test_reject_impossible_or_untrusted_config(self):
        for points in ([], [[-.1, .2], [0, 1], [1, 0]], [[0, 0], [.9, 1], [0, 1], [.7, 0]]):
            with self.assertRaises(ValidationError):
                Config(algorithm="v01-zone-intrusion", points=points)
        for extra in (dict(uri="http://elsewhere"), dict(pointerAngleOverride=40),
                      dict(low=10, high=1), dict(maximum=0)):
            with self.assertRaises(ValidationError):
                Config(algorithm="read-analog", points=DIAL, **extra)

    def test_binding_angles_respect_non_square_frames(self):
        c = Config(algorithm="read-analog", points=DIAL, aspect=2, minimum=-2, maximum=2)
        _, doc = c.pipeline("p")
        self.assertAlmostEqual(doc["anchors"][0]["angleDeg"], 153.435, places=3)
        self.assertEqual(doc["anchors"][1]["value"], 2)
        self.assertEqual(doc["center"], [.5, .5])

    def test_authentication(self):
        with tempfile.TemporaryDirectory() as tmp:
            with TestClient(app_for("x"*32, Settings(data_dir=Path(tmp)))) as client:
                self.assertEqual(client.post("/plans", json={}).status_code, 403)
                response = client.post("/plans", json={}, headers={"X-Station-Token": "x"*32})
                self.assertEqual(response.json(), {"plans": []})

    def test_no_bad_value_or_ocr_text_to_bus(self):
        item = {"eventType": "instrument.reading", "observedAt": "2026-12-22T04:05:06+08:00",
                "quality": "INVALID", "value": 91, "raw": {"text": "bad"}, "test": False}
        data = project(item, "read-digital")
        self.assertNotIn("value", data)
        self.assertNotIn("rawText", data)
        item.update(test=True)
        self.assertEqual(project(item, "read-digital")["rawText"], "bad")


class RuntimeTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.bridge = Bridge(Settings(data_dir=Path(folder.name)))
        self.addCleanup(self.bridge.close)
        self.args = dict(deviceId="sample", version=7, uri="http://127.0.0.1/sample.live.mp4",
                         config={"algorithm": "v01-zone-intrusion", "points": FULL})

    def test_all_ui_choices_compile(self):
        for algorithm in get_args(Algorithm):
            with self.subTest(algorithm=algorithm):
                points = FULL
                if algorithm.startswith("v08"):
                    points = []
                elif algorithm.startswith(("v02", "v03", "read-digital")):
                    points = [[0, 0], [1, 1]]
                elif algorithm == "read-analog":
                    points = DIAL
                pipe, _ = Config(algorithm=algorithm, points=points).pipeline("key")
                self.bridge.mgr.registry.compile_pipelines(json.loads(json.dumps([pipe])))

    def test_persistent_plan_and_linked_delivery(self):
        b = self.bridge
        with patch.object(b.mgr, "submit"), patch.object(b.mgr, "active", return_value={}):
            args = dict(self.args, **b.command("publish", self.args))
            tid = args["id"]
            self.assertNotIn("uri", b.q("SELECT config FROM jl_plans")[0][0])
            for i, (phase, alarm) in enumerate([("open", "a"), ("open", "b"), ("recover", "a"), ("recover", "b")]):
                body = dict(tenantId=TENANT, eventType="video.alarm", taskId=tid, test=False, eventId=str(i),
                            occurredAt="2026-12-22T04:05:06+08:00", alarmId=alarm, phase=phase,
                            businessAlgorithmId="v01-zone-intrusion")
                b.mgr.db.tx([b.mgr.outbox.enqueue_stmt(body, "/sample")])
            self.assertEqual([r["activeCount"] for r in b.command("tick", args)["events"]], [1, 2, 1, 0])
            b.command("ack", dict(args, eventId="0"))
            self.assertEqual(len(b.command("tick", args)["events"]), 3)
            b.stop(tid)
            self.assertIn(tid, [r["id"] for r in b.command("plans", {})["plans"]])
            b.command("tick", args)
            self.assertIn(tid, b.jobs)
            b.command("disable", args)
            self.assertFalse(b.command("plans", {})["plans"])
            self.assertFalse(b.q("SELECT event_id FROM outbox WHERE status='PENDING'"))

    @unittest.skipUnless(os.getenv("AIS_TEST_FMP4"), "opt in to local FFmpeg inference")
    def test_live_source(self):
        source = ROOT / "datasets/derived/dock_still_h264.mp4"
        result = self.run_stream(["-re", "-stream_loop", "-1", "-i", str(source), "-c:v", "copy"],
                                 self.args["config"])
        self.assertTrue(result["frame"]["detections"])
        if self.bridge.mgr.s.strict_gpu:
            self.assertIn("CUDA", result["frame"]["provider"])
        self.assertEqual(result["events"][0]["phase"], "open")

    @unittest.skipUnless(os.getenv("AIS_TEST_FMP4"), "opt in to local FFmpeg inference")
    def test_meter_samples(self):
        from workbench import sample_args
        # The two calibration photos are supplied by AIStation. Preserve original pixel geometry.
        def mark(angle):
            return [.51417 + .312*math.cos(math.radians(angle)),
                    .37864 + .312*247/309*math.sin(math.radians(angle))]

        samples = {
            "23230830": dict(algorithm="read-analog", points=[[0, 0], [1, 1], [.51417, .37864],
                             mark(267.65), mark(38)], maximum=1, aspect=247/309, unit="kg/cm²"),
            "202101990": dict(algorithm="read-digital", points=[[.15, .2], [.72, .32]],
                              aspect=1, unit="V", decimals=2),
        }
        for sample, config in samples.items():
            with self.subTest(sample=sample):
                source = sample_args("dial" if sample == "23230830" else "digital")
                event = self.run_stream(source, config)["events"][0]
                self.assertEqual(event["quality"], "GOOD")
                self.assertEqual(event["unit"], config["unit"])
                self.assertAlmostEqual(event["value"], 0, delta=.05 if sample == "23230830" else 0)

    def run_stream(self, source, config):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            url = f"http://127.0.0.1:{sock.getsockname()[1]}/cam.live.mp4"
        cmd = ["ffmpeg", "-nostdin", *source, "-an", "-movflags", "frag_keyframe+empty_moov+default_base_moof",
               "-frag_duration", "200000", "-f", "mp4", "-listen", "1", url]
        with subprocess.Popen(cmd, stderr=subprocess.DEVNULL) as ffmpeg:
            try:
                time.sleep(.5)
                args = dict(self.args, uri=url, config=config)
                args.update(self.bridge.command("trial", args))
                deadline = time.monotonic()+30
                while time.monotonic() < deadline:
                    result = self.bridge.command("poll", args)
                    if result["events"]:
                        break
                    time.sleep(.25)
                self.assertTrue(result["events"])
                self.assertTrue(result["events"][0]["test"])
                self.assertFalse(self.bridge.q("SELECT event_id FROM outbox WHERE status='PENDING'"))
                self.bridge.command("stop", args)
                self.assertFalse(self.bridge.mgr.active())
                return result
            finally:
                ffmpeg.terminate()


if __name__ == "__main__":
    unittest.main()
