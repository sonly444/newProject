"""Kafka → S3 raw JSONL. 업로드 성공 뒤에만 offset 커밋 (설계 D5 · D7).

실행: python -m np.consumer [--idle-sec 10] [--max-records 0]
종료 코드: 0 성공 · 1 업로드 실패(커밋 안 함)
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone

from . import config


def raw_key(partition, first, last, ingest_date):
    return f"{config.RAW_PREFIX}/ingest_date={ingest_date}/p{partition}-{first:012d}-{last:012d}.jsonl"


def dlq_key(partition, first, last, ingest_date):
    return f"{config.DLQ_PREFIX}/ingest_date={ingest_date}/p{partition}-{first:012d}-{last:012d}.jsonl"


def classify(raw_value):
    """(record, None) 또는 (None, 오류 사유)."""
    try:
        rec = json.loads(raw_value)
    except (ValueError, TypeError, UnicodeDecodeError) as e:
        return None, f"json: {e}"
    if not isinstance(rec, dict) or "id" not in rec or "updated_at" not in rec:
        return None, "필수 필드(id, updated_at) 없음"
    return rec, None


def build_batches(messages):
    """messages: (partition, offset, value_bytes) 목록 → 파티션별 {first,last,good[],bad[]}."""
    parts = {}
    for p, off, val in messages:
        b = parts.setdefault(p, {"first": off, "last": off, "good": [], "bad": []})
        b["first"] = min(b["first"], off)
        b["last"] = max(b["last"], off)
        text = val.decode("utf-8", errors="replace") if isinstance(val, bytes) else str(val)
        rec, err = classify(text)
        if err:
            b["bad"].append({"partition": p, "offset": off, "error": err, "raw": text})
        else:
            b["good"].append(rec)
    return parts


def jsonl(rows):
    return ("\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows) + "\n").encode()


def upload(parts, s3, ingest_date):
    keys = []
    for p, b in sorted(parts.items()):
        if b["good"]:
            k = raw_key(p, b["first"], b["last"], ingest_date)
            s3.put_object(Bucket=config.BUCKET, Key=k, Body=jsonl(b["good"]))
            keys.append(k)
        if b["bad"]:
            k = dlq_key(p, b["first"], b["last"], ingest_date)
            s3.put_object(Bucket=config.BUCKET, Key=k, Body=jsonl(b["bad"]))
            keys.append(k)
    return keys


def poll_batch(consumer, idle_sec, max_records):
    msgs, last_seen = [], time.monotonic()
    while True:
        m = consumer.poll(1.0)
        if m is None:
            if time.monotonic() - last_seen >= idle_sec:
                return msgs
            continue
        if m.error():
            raise RuntimeError(f"Kafka 오류: {m.error()}")
        msgs.append(m)
        last_seen = time.monotonic()
        if max_records and len(msgs) >= max_records:
            return msgs


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--idle-sec", type=float, default=10)
    ap.add_argument("--max-records", type=int, default=0, help="0 이면 idle 까지 모두")
    args = ap.parse_args(argv)

    from confluent_kafka import Consumer, TopicPartition

    if not config.BUCKET:
        print(json.dumps({"error": "LAKE_BUCKET(또는 NP_BUCKET) 이 비어 있음"}, ensure_ascii=False))
        return 2

    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": config.GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([config.TOPIC])
    summary = {"topic": config.TOPIC, "group": config.GROUP, "consumed": 0, "uploaded": 0, "dlq": 0, "files": []}
    rc = 0
    try:
        msgs = poll_batch(consumer, args.idle_sec, args.max_records)
        summary["consumed"] = len(msgs)
        if msgs:
            parts = build_batches([(m.partition(), m.offset(), m.value()) for m in msgs])
            ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            try:
                summary["files"] = upload(parts, config.s3_client(), ingest_date)
            except Exception as e:  # 업로드 실패 → 커밋하지 않는다
                summary["error"] = f"S3 업로드 실패: {e}"
                summary["offsets"] = "커밋하지 않음"
                rc = 1
            else:
                consumer.commit(offsets=[TopicPartition(config.TOPIC, p, b["last"] + 1) for p, b in parts.items()],
                                asynchronous=False)
                summary["uploaded"] = sum(len(b["good"]) for b in parts.values())
                summary["dlq"] = sum(len(b["bad"]) for b in parts.values())
                summary["offsets"] = {p: b["last"] + 1 for p, b in sorted(parts.items())}
    finally:
        consumer.close()
    print(json.dumps(summary, ensure_ascii=False))
    return rc


if __name__ == "__main__":
    sys.exit(main())
