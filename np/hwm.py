"""HWM 저장 · 읽기 · 겹침 계산 (설계 D2 · D3)."""
import json
import os
from datetime import datetime, timedelta, timezone

EPOCH = {"updated_since": "1970-01-01T00:00:00Z", "after_id": 0}


def load(path):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return {"updated_since": d["updated_since"], "after_id": int(d["after_id"])}
    except FileNotFoundError:
        return None


def save(path, hwm):
    """임시 파일에 쓰고 rename — 중간에 죽어도 파일이 깨지지 않는다."""
    path = os.fspath(path)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"updated_since": hwm["updated_since"], "after_id": int(hwm["after_id"])}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def parse_ts(s):
    s = s.rstrip("Z")
    fmt = "%Y-%m-%dT%H:%M:%S.%f" if "." in s else "%Y-%m-%dT%H:%M:%S"
    return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)


def fmt_ts(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def start_point(hwm, overlap_sec):
    """조회 시작점. HWM 이 없으면 처음부터, 있으면 겹침만큼 앞당기고 after_id 0."""
    if hwm is None:
        return dict(EPOCH)
    if overlap_sec <= 0:
        return dict(hwm)
    start = parse_ts(hwm["updated_since"]) - timedelta(seconds=overlap_sec)
    if start < parse_ts(EPOCH["updated_since"]):
        return dict(EPOCH)
    return {"updated_since": fmt_ts(start), "after_id": 0}


def later(a, b):
    """두 HWM 중 (updated_since, after_id) 가 더 큰 쪽 — 겹침 조회가 HWM 을 뒤로 돌리지 않게."""
    if a is None:
        return b
    ka = (parse_ts(a["updated_since"]), int(a["after_id"]))
    kb = (parse_ts(b["updated_since"]), int(b["after_id"]))
    return a if ka >= kb else b
