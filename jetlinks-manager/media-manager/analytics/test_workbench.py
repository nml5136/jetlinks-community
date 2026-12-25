"""Offline unit checks with station authorization isolated from live accounts."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from fastapi import HTTPException
from fastapi.testclient import TestClient
from aistation.config import Settings
from bridge import app_for
from workbench import check_camera
from station_token import local_token

VIEW = {"X-Access-Token": "test-view"}
EDIT = {"X-Access-Token": "test-edit"}


class WorkbenchTest(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        app = app_for("test-"*8, Settings(data_dir=Path(folder.name)))
        self.client = self.enterContext(TestClient(app))
        self.work = app.state.bridge.workbench

        def station(path, token):
            if path == "/media/bindings":
                return []
            self.assertEqual(path, "/authorize/me")
            actions = ["query", "play"] if token == "test-view" else ["query", "play", "save"] if token == "test-edit" else []
            return dict(permissions=[dict(id="video-binding", actions=actions)])

        self.enterContext(patch.object(self.work.station, "get", side_effect=station))

    def test_idle_device_can_open_an_authorized_input(self):
        from types import SimpleNamespace
        src = SimpleNamespace(kind="device", deviceId="east", version=5)
        with patch.object(self.work.station, "get", return_value=[
                dict(deviceId="east", version=5, enabled=True, state="idle")]):
            self.work.station.check_binding(src, "test-view")

    def test_station_token(self):
        with TemporaryDirectory() as root:
            path = Path(root) / 'private' / 'station.token'
            with patch.dict(os.environ, AIS_JETLINKS_TOKEN_FILE=str(path)):
                token = local_token()
                self.assertEqual(len(token), 64)
                self.assertEqual(token, local_token())
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                path.chmod(0o644)
                with self.assertRaises(PermissionError):
                    local_token()
                target = path.rename(path.with_suffix('.old'))
                target.chmod(0o600)
                path.symlink_to(target)
                with self.assertRaises(OSError):
                    local_token()

    def test_permissions(self):
        c = self.client
        for path in ("catalog", "events", "tasks", "health"):
            self.assertEqual(c.get("/video-ai/"+path).status_code, 401)
            denied = c.get("/video-ai/"+path, headers={"X-Access-Token": "other"})
            self.assertEqual(denied.status_code, 403)
            self.assertEqual(c.get("/video-ai/"+path, headers=VIEW).status_code, 200)
        path = "/video-ai/catalog/yolox-s-coco"
        self.assertEqual(c.put(path, json={"enabled": False}, headers=VIEW).status_code, 403)
        self.assertEqual(c.put(path, json={"enabled": False}, headers=EDIT).status_code, 200)
        self.assertFalse(self.work.catalog()[0]["ready"])
        with self.assertRaises(HTTPException):
            self.work.check_algorithm("v01-zone-intrusion")
        self.work.check_algorithm("read-analog")
        self.assertEqual(c.put(path, json={"enabled": True}, headers=EDIT).status_code, 200)
        self.assertTrue(self.work.catalog()[0]["ready"])

    def test_source_isolation(self):
        c = self.client
        create = "/video-ai/inputs"
        source = dict(kind="sample", deviceId="people")
        ref = c.post(create, json=source, headers=VIEW).json()["result"]["ref"]
        self.assertNotEqual(ref, self.work.inputs[ref].lease)
        self.assertEqual(c.delete(create+"/"+ref, headers=EDIT).status_code, 404)
        self.assertEqual(c.delete(create+"/"+ref, headers=VIEW).status_code, 200)
        self.assertFalse(self.work.inputs)
        self.assertEqual(c.post(create, json=dict(kind="device", deviceId="expired"), headers=VIEW).status_code, 409)
        uri = dict(kind="rtsp", uri="rtsp://user:camera-secret@127.0.0.1:554/stream")
        self.assertEqual(c.post(create, json=uri, headers=VIEW).status_code, 403)
        bad = c.post(create, json=uri, headers=EDIT)
        self.assertEqual(bad.status_code, 400)
        self.assertNotIn("camera-secret", bad.text)

    def test_presets(self):
        c = self.client
        url = "/video-ai/presets/数显-01"
        data = dict(algorithm="read-digital", points=[[.12, .2], [.72, .32]], decimals=2, unit="V")
        self.assertEqual(c.put(url, headers=VIEW, json=data).status_code, 403)
        self.assertEqual(c.put(url, headers=EDIT, json=data).status_code, 200)
        saved = c.get("/video-ai/catalog", headers=VIEW).json()["result"]["presets"]
        self.assertEqual(saved[0]["config"]["points"], data["points"])
        self.assertEqual(c.delete(url, headers=EDIT).status_code, 200)
        self.assertFalse(c.get("/video-ai/catalog", headers=VIEW).json()["result"]["presets"])

    @patch.dict(os.environ, AIS_CAMERA_CIDRS="192.168.1.0/24", AIS_CAMERA_PORTS="554,8554")
    def test_allowlist(self):
        check_camera("rtsp://192.168.1.77:554/stream")
        for url in ["http://192.168.1.32/stream", "rtsp://192.168.1.2:22/live",
                    "rtsp://192.168.3.2/stream", "rtsp://user@localhost/stream",
                    "rtsp://192.168.1.22@127.0.0.1/live", "rtsp://127.0.0.1/stream"]:
            with self.assertRaises(HTTPException):
                check_camera(url)

