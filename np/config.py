"""환경 설정 — /etc/bd/env.sh 의 값을 따르고, newProject 전용 이름을 만든다 (설계 §2)."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

PREFIX = os.environ.get("PREFIX", "s02")
REST_BASE = os.environ.get("REST_BASE", "http://localhost:9872").rstrip("/")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("NP_TOPIC", f"{PREFIX}.np.readings")
GROUP = os.environ.get("NP_GROUP", f"{PREFIX}.np.s3-loader")

BUCKET = os.environ.get("NP_BUCKET") or os.environ.get("LAKE_BUCKET", "")
RAW_PREFIX = os.environ.get("NP_RAW_PREFIX", "newProject/raw/readings")
DLQ_PREFIX = os.environ.get("NP_DLQ_PREFIX", "newProject/dlq/readings")
AWS_REGION = os.environ.get("AWS_REGION", "ap-northeast-2")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT") or None  # MinIO 로 옮길 때만 지정

HWM_PATH = Path(os.environ.get("NP_HWM_PATH", ROOT / "state" / "hwm.json"))
OVERLAP_SEC = int(os.environ.get("NP_OVERLAP_SEC", "300"))
PAGE_LIMIT = int(os.environ.get("NP_PAGE_LIMIT", "1000"))


def s3_client():
    import boto3

    return boto3.client("s3", region_name=AWS_REGION, endpoint_url=S3_ENDPOINT)
