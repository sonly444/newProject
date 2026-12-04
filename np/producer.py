"""REST changes → Kafka. 페이지마다 전달 성공(ack) 뒤에만 HWM 저장 (설계 D1~D4).

실행: python -m np.producer [--overlap-sec N]
종료 코드: 0 성공 · 1 일시 오류 · 2 설정 오류
"""
import argparse
import json
import sys
from datetime import datetime, timezone

from . import config, hwm as hwmlib
from .rest import STATS, ConfigError, TransientError, get_json


def fetch_pages(start, limit, get=get_json):
    """start 부터 has_more 가 false 일 때까지 (page_records, next_hwm) 를 낸다."""
    cur = dict(start)
    while True:
        body = get(f"{config.REST_BASE}/api/v1/readings/changes",
                   {"updated_since": cur["updated_since"], "after_id": cur["after_id"], "limit": limit})
        nxt = {"updated_since": body["next"]["updated_since"], "after_id": int(body["next"]["after_id"])}
        yield body["data"], nxt
        if not body.get("has_more"):
            return
        cur = nxt


def to_message(rec, ingested_at):
    value = dict(rec)
    value["_ingested_at"] = ingested_at
    return str(rec["id"]).encode(), json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def run(overlap_sec, *, producer, get=get_json, hwm_path=None, log=print):
    hwm_path = hwm_path or config.HWM_PATH
    saved = hwmlib.load(hwm_path)
    start = hwmlib.start_point(saved, overlap_sec)
    summary = {"start": start, "hwm_before": saved, "pages": 0, "rows": 0,
               "delivered": 0, "failed": 0, "hwm_after": saved}

    for records, nxt in fetch_pages(start, config.PAGE_LIMIT, get):
        failed = []

        def on_delivery(err, msg):
            if err is not None:
                failed.append(str(err))

        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        for rec in records:
            key, value = to_message(rec, now)
            producer.produce(config.TOPIC, key=key, value=value, on_delivery=on_delivery)
            producer.poll(0)
        remaining = producer.flush(60)

        summary["pages"] += 1
        summary["rows"] += len(records)
        bad = len(failed) + remaining
        summary["failed"] += bad
        summary["delivered"] += len(records) - bad
        if bad:
            summary["error"] = (failed[:3] or ["flush 시간 초과"])
            summary["hwm"] = "갱신하지 않음(전달 실패)"
            return 1, summary

        new = hwmlib.later(summary["hwm_after"], nxt)
        if new != summary["hwm_after"]:
            hwmlib.save(hwm_path, new)
            summary["hwm_after"] = new
    return 0, summary


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--overlap-sec", type=int, default=config.OVERLAP_SEC)
    args = ap.parse_args(argv)

    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "delivery.timeout.ms": 30000,
    })
    try:
        rc, summary = run(args.overlap_sec, producer=producer)
    except ConfigError as e:
        rc, summary = 2, {"error": str(e), "hwm": "갱신하지 않음(설정 오류)"}
    except TransientError as e:
        rc, summary = 1, {"error": str(e), "hwm": "갱신하지 않음(일시 오류)"}
    summary["rest_retries"] = STATS["retries"]
    summary["topic"] = config.TOPIC
    print(json.dumps(summary, ensure_ascii=False))
    return rc


if __name__ == "__main__":
    sys.exit(main())
