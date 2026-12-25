"""Narrow, station-owned input contract for AIStation business pipelines."""
import math
import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
from aistation.runtime.instruments import InstrumentService

Algorithm = Literal["v01-zone-intrusion", "v02-line-crossing", "v03-line-counting",
                    "v04-crowd-density", "v05-zone-dwell", "v06-duty-absence",
                    "v08-video-health", "read-analog", "read-digital"]


def cross(a, b, c):
    return (b[0]-a[0])*(c[1]-a[1]) - (b[1]-a[1])*(c[0]-a[0])


def polygon(points):
    if len(points) < 3 or len(set(points)) != len(points):
        return False
    edges = list(zip(points, points[1:] + points[:1]))
    if abs(sum(cross((0, 0), a, b) for a, b in edges)) < .0002:
        return False
    for i, (a, b) in enumerate(edges):
        for c, d in edges[i+1:]:
            if b == c or a == d:
                continue
            if any(max(a[k], b[k]) < min(c[k], d[k]) or max(c[k], d[k]) < min(a[k], b[k])
                   for k in (0, 1)):
                continue
            if cross(a, b, c)*cross(a, b, d) <= 0 and cross(c, d, a)*cross(c, d, b) <= 0:
                return False
    return True


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    algorithm: Algorithm
    points: list[tuple[float, float]] = Field(max_length=32)
    score: float = Field(.5, ge=.05, le=1)
    duration: int = Field(1000, ge=200, le=3600000)
    count: int = Field(3, ge=1, le=500)
    pointId: str = Field("M01", pattern=r"^[a-zA-Z0-9_.-]{1,64}$")
    unit: str = Field("MPa", min_length=1, max_length=16, pattern=r"^[\w%℃°³²/·μ-]+$")
    decimals: int | None = Field(None, ge=0, le=6)
    minimum: float = 0
    maximum: float = 1.6
    clockwise: bool = True
    low: float | None = None
    high: float | None = None
    aspect: float = Field(16/9, gt=.1, lt=10)

    @model_validator(mode="after")
    def geometry(self):
        p, a = self.points, self.algorithm
        if any(not 0 <= x <= 1 for pt in p for x in pt):
            raise ValueError("区域超出画面")
        if a.startswith("read-"):
            if len(p) != (5 if a == "read-analog" else 2):
                raise ValueError("请完成仪表标定")
            x, y, r, b = self.roi()
            if min(r-x, b-y) < .015:
                raise ValueError("表盘区域过小")
            if self.low is not None and self.high is not None and self.low >= self.high:
                raise ValueError("下限应小于上限")
            if a == "read-analog":
                if self.minimum >= self.maximum or any(not (x <= u <= r and y <= v <= b) for u, v in p[2:]):
                    raise ValueError("请检查量程，圆心、起止刻度应在框内")
                if not x < p[2][0] < r or not y < p[2][1] < b or self.radius() < .1:
                    raise ValueError("请重新标注圆心和刻度")
                if abs(math.remainder(self.angle(p[3])-self.angle(p[4]), 360)) < 2:
                    raise ValueError("起止角度过近")
        elif a.startswith(("v02", "v03")):
            if len(p) != 2 or math.dist(*p) < .01:
                raise ValueError("请标注两个不同的端点")
        elif a == "v08-video-health":
            if p:
                raise ValueError("视频诊断使用全画面")
        elif not polygon(p):
            raise ValueError("请绘制不自交且有面积的多边形")
        return self

    def roi(self):
        (x, y), (u, v) = self.points[:2]
        return [min(x, u), min(y, v), max(x, u), max(y, v)]

    def angle(self, point):
        u, v = self.points[2]
        return math.degrees(math.atan2(point[1]-v, (point[0]-u)*self.aspect)) % 360

    def radius(self):
        x, y, r, b = self.roi()
        u, v = self.points[2]
        return min(math.hypot((i-u)*self.aspect, j-v) for i, j in self.points[3:]) / min((r-x)*self.aspect, b-y)

    def pipeline(self, key):
        a, doc = self.algorithm, None
        params = {}
        if a.startswith("read-"):
            params.update(calibrationId=key, calibrationVersion=1, instrumentId=key, pointId=self.pointId)
            doc = dict(params, unit=self.unit, roi=self.roi(), aspect=self.aspect)
            if a == "read-analog":
                x, y, r, b = self.roi()
                u, v = self.points[2]
                doc.update(type="analog_dial", center=[(u-x)/(r-x), (v-y)/(b-y)], radius=self.radius(),
                           direction="clockwise" if self.clockwise else "counter_clockwise",
                           anchors=[dict(angleDeg=self.angle(self.points[3]), value=self.minimum),
                                    dict(angleDeg=self.angle(self.points[4]), value=self.maximum)])
            else:
                doc.update(type="digital_display", decimalPlaces=self.decimals)
            limits = {k: v for k, v in [("low", self.low), ("high", self.high)] if v is not None}
            if limits:
                params["limit"] = limits
        elif not a.startswith("v08"):
            params["minScore"] = self.score
            if a.startswith(("v02", "v03")):
                params["line"] = self.points
            else:
                params["region"] = self.points
                params["absenceAfterMs" if a.startswith("v06") else "minDwellMs"] = self.duration
                if a.startswith("v04"):
                    params["maxCount"] = self.count
        pipe = dict(pipelineId="main", bindingId=key, regionId="area", businessAlgorithmId=a,
                    businessVersion="1.1.0" if a.startswith("v01") else "1.0.0",
                    sampleIntervalMs=1000 if doc else 200, parameters=params)
        return pipe, doc


class Meters(InstrumentService):
    """Calibrations are scoped to a task and never written into the model repository."""

    def get_calibration(self, cal_id, version=None):
        return self.docs.get(cal_id) if version in (None, 1) else None

    def prepare_image(self, image_bgr, *args, **kwargs):
        now, results = super().prepare_image(image_bgr, *args, **kwargs)
        for candidate in results:
            if isinstance(candidate, dict):
                continue
            kind, doc, reading = candidate
            reading["overlay"] = None
            h, w = image_bgr.shape[:2]
            if abs((w/h)/doc["aspect"]-1) > .02:
                reading.update(quality="INVALID", value=None, reasonCode="VIEW_MISMATCH")
            if kind == "digital" and reading["quality"] == "GOOD":
                raw = str(reading.get("raw", {}).get("text", "")).strip().replace("−", "-")
                match = re.fullmatch(r"([+-]?\d+(?:\.\d+)?)\s*(?:" + re.escape(doc["unit"]) + ")?", raw)
                places = doc.get("decimalPlaces")
                if (not match or float(match[1]) != reading["value"]
                        or (places is not None and len(match[1].partition(".")[2]) != places)):
                    reading.update(quality="INVALID", value=None, reasonCode="AMBIGUOUS_OCR")
        return now, results
