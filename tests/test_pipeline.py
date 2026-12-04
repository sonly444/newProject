"""단위 시험 — Kafka · S3 · REST 없이 설계 결정을 확인한다.  실행: python -m unittest -v"""
import io
import json
import os
import tempfile
import unittest
import urllib.error

from np import consumer, hwm, producer, rest, verify


class HwmTest(unittest.TestCase):
    def test_first_run_starts_from_epoch_without_overlap(self):
        self.assertEqual(hwm.start_point(None, 300), hwm.EPOCH)

    def test_overlap_moves_start_back_and_resets_after_id(self):
        s = hwm.start_point({"updated_since": "2026-12-04T06:04:22.319412Z", "after_id": 10028}, 300)
        self.assertEqual(s, {"updated_since": "2026-12-04T05:59:22.319412Z", "after_id": 0})

    def test_later_never_moves_hwm_backwards(self):
        a = {"updated_since": "2026-12-04T06:00:00Z", "after_id": 5}
        b = {"updated_since": "2026-12-04T05:59:00.000000Z", "after_id": 99}
        self.assertIs(hwm.later(a, b), a)
        self.assertIs(hwm.later(None, b), b)

    def test_save_is_atomic_and_roundtrips(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "sub", "hwm.json")
            hwm.save(p, {"updated_since": "2026-12-04T06:00:00Z", "after_id": 7})
            self.assertEqual(hwm.load(p), {"updated_since": "2026-12-04T06:00:00Z", "after_id": 7})
            self.assertFalse(os.path.exists(p + ".tmp"))


class FakeProducer:
    def __init__(self, fail_ids=()):
        self.sent, self.fail_ids, self._pending = [], set(fail_ids), []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, json.loads(value)))
        self._pending.append((key, on_delivery))

    def poll(self, _):
        pass

    def flush(self, _):
        for key, cb in self._pending:
            cb("broker down" if int(key) in self.fail_ids else None, None)
        self._pending = []
        return 0


def pages(*batches):
    """batches: [[ids...], ...] → get() 가짜. 마지막 페이지만 has_more false."""
    calls = []

    def get(url, params):
        calls.append(params)
        i = len(calls) - 1
        ids = batches[i]
        data = [{"id": x, "updated_at": f"2026-12-04T06:00:{x:02d}.000000Z"} for x in ids]
        return {"data": data, "has_more": i < len(batches) - 1,
                "next": {"updated_since": data[-1]["updated_at"], "after_id": ids[-1]}}
    get.calls = calls
    return get


class ProducerTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "hwm.json")

    def tearDown(self):
        self.dir.cleanup()

    def test_hwm_saved_after_each_delivered_page(self):
        p = FakeProducer()
        rc, s = producer.run(300, producer=p, get=pages([1, 2], [3]), hwm_path=self.path, log=lambda *_: None)
        self.assertEqual(rc, 0)
        self.assertEqual((s["rows"], s["delivered"], s["failed"]), (3, 3, 0))
        self.assertEqual(hwm.load(self.path)["after_id"], 3)
        self.assertEqual(p.sent[0][1], b"1")
        self.assertIn("_ingested_at", p.sent[0][2])

    def test_hwm_not_moved_when_delivery_fails(self):
        rc, s = producer.run(300, producer=FakeProducer(fail_ids={3}), get=pages([1, 2], [3]),
                             hwm_path=self.path, log=lambda *_: None)
        self.assertEqual(rc, 1)
        self.assertEqual(hwm.load(self.path)["after_id"], 2)  # 첫 페이지까지만
        self.assertEqual(s["hwm"], "갱신하지 않음(전달 실패)")

    def test_overlap_rerun_does_not_move_hwm_backwards(self):
        hwm.save(self.path, {"updated_since": "2026-12-04T06:00:09.000000Z", "after_id": 9})
        get = pages([5])  # 겹침 구간에서 옛 레코드만 다시 받음
        rc, _ = producer.run(300, producer=FakeProducer(), get=get, hwm_path=self.path, log=lambda *_: None)
        self.assertEqual(rc, 0)
        self.assertEqual(get.calls[0]["after_id"], 0)
        self.assertEqual(hwm.load(self.path)["after_id"], 9)


class ConsumerTest(unittest.TestCase):
    def test_batches_split_by_partition_and_dlq(self):
        msgs = [(0, 10, b'{"id":1,"updated_at":"t"}'), (0, 11, b"{broken"),
                (1, 3, b'{"id":2,"updated_at":"t"}'), (1, 4, b'{"id":3}')]
        parts = consumer.build_batches(msgs)
        self.assertEqual((parts[0]["first"], parts[0]["last"]), (10, 11))
        self.assertEqual([r["id"] for r in parts[0]["good"]], [1])
        self.assertEqual(len(parts[0]["bad"]), 1)
        self.assertEqual(parts[1]["bad"][0]["error"], "필수 필드(id, updated_at) 없음")

    def test_key_is_deterministic_by_offset_range(self):
        k = consumer.raw_key(0, 10, 11, "2026-12-04")
        self.assertTrue(k.endswith("ingest_date=2026-12-04/p0-000000000010-000000000011.jsonl"))
        self.assertEqual(k, consumer.raw_key(0, 10, 11, "2026-12-04"))


class HttpErr(urllib.error.HTTPError):
    def __init__(self, code, headers=None):
        super().__init__("u", code, "x", headers or {}, io.BytesIO(b""))


class RestTest(unittest.TestCase):
    def test_config_error_not_retried(self):
        n = []

        def opener(*_a, **_k):
            n.append(1)
            raise HttpErr(400)
        with self.assertRaises(rest.ConfigError):
            rest.get_json("http://x", opener=opener, sleep=lambda _: None)
        self.assertEqual(len(n), 1)

    def test_5xx_retried_then_transient(self):
        waits = []

        def opener(*_a, **_k):
            raise HttpErr(503)
        with self.assertRaises(rest.TransientError):
            rest.get_json("http://x", opener=opener, sleep=waits.append)
        self.assertEqual(waits, [1, 2, 4, 8, 16])

    def test_429_uses_retry_after(self):
        waits, calls = [], []

        class Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def opener(*_a, **_k):
            calls.append(1)
            if len(calls) == 1:
                raise HttpErr(429, {"Retry-After": "3"})
            return Resp(b'{"ok": true}')
        self.assertEqual(rest.get_json("http://x", opener=opener, sleep=waits.append), {"ok": True})
        self.assertEqual(waits, [3.0])


class VerifyTest(unittest.TestCase):
    def test_fold_keeps_latest_and_counts_deletes(self):
        rows = [{"id": 1, "updated_at": "a", "_ingested_at": "1", "is_deleted": False, "sensor1": 1.0},
                {"id": 1, "updated_at": "b", "_ingested_at": "2", "is_deleted": True, "sensor1": 1.0},
                {"id": 2, "updated_at": "a", "_ingested_at": "1", "is_deleted": False, "sensor1": 2.5},
                {"id": 2, "updated_at": "a", "_ingested_at": "3", "is_deleted": False, "sensor1": 2.5}]
        m = verify.metrics(verify.fold_latest(rows))
        self.assertEqual((m["ids"], m["live"], m["deleted"], m["live_sensor1_sum"]), (2, 1, 1, 2.5))

    def test_compare_detects_stale_row(self):
        src = {1: {"id": 1, "updated_at": "b", "is_deleted": True, "sensor1": 1.0}}
        s3 = {1: {"id": 1, "updated_at": "a", "is_deleted": False, "sensor1": 1.0}}
        ok, r = verify.compare(src, s3)
        self.assertFalse(ok)
        self.assertEqual(r["stale"], [1])


if __name__ == "__main__":
    unittest.main()
