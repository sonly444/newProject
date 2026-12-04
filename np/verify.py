"""S3 raw 를 설계 D6 규칙으로 접어 REST 전량과 대조한다.

실행: python -m np.verify
종료 코드: 0 일치 · 1 불일치
"""
import json
import sys

from . import config
from .rest import get_json


def fold_latest(rows):
    """id 별로 (updated_at, _ingested_at) 가 가장 큰 행만 남긴다."""
    latest = {}
    for r in rows:
        k = (r["updated_at"], r.get("_ingested_at", ""))
        cur = latest.get(r["id"])
        if cur is None or k > (cur["updated_at"], cur.get("_ingested_at", "")):
            latest[r["id"]] = r
    return latest


def metrics(latest):
    live = [r for r in latest.values() if not r.get("is_deleted")]
    return {
        "ids": len(latest),
        "live": len(live),
        "deleted": len(latest) - len(live),
        "live_id_sum": sum(r["id"] for r in live),
        "live_sensor1_sum": round(sum(r["sensor1"] for r in live if r.get("sensor1") is not None), 2),
    }


def read_s3_rows(s3):
    rows, files = [], 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=config.BUCKET, Prefix=config.RAW_PREFIX + "/"):
        for obj in page.get("Contents", []):
            files += 1
            body = s3.get_object(Bucket=config.BUCKET, Key=obj["Key"])["Body"].read().decode("utf-8")
            rows += [json.loads(line) for line in body.splitlines() if line.strip()]
    return rows, files


def read_source_rows(get=get_json):
    rows, cursor = [], None
    while True:
        params = {"limit": 1000, "include_deleted": "true"}
        if cursor:
            params["cursor"] = cursor
        body = get(f"{config.REST_BASE}/api/v1/readings", params)
        rows += body["data"]
        cursor = body.get("next_cursor")
        if not cursor:
            return rows


def compare(src_latest, s3_latest):
    src_m, s3_m = metrics(src_latest), metrics(s3_latest)
    only_src = sorted(set(src_latest) - set(s3_latest))
    only_s3 = sorted(set(s3_latest) - set(src_latest))
    stale = sorted(i for i in set(src_latest) & set(s3_latest)
                   if (src_latest[i]["updated_at"], bool(src_latest[i]["is_deleted"]))
                   != (s3_latest[i]["updated_at"], bool(s3_latest[i]["is_deleted"])))
    ok = src_m == s3_m and not only_src and not only_s3 and not stale
    return ok, {"source": src_m, "s3": s3_m, "only_source": only_src[:20], "only_s3": only_s3[:20],
                "stale": stale[:20], "match": ok}


def main():
    src = fold_latest(read_source_rows())
    rows, files = read_s3_rows(config.s3_client())
    ok, result = compare(src, fold_latest(rows))
    result["s3_files"] = files
    result["s3_rows"] = len(rows)
    print(json.dumps(result, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
