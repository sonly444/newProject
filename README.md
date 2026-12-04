# newProject

소스 REST API(센서 readings)의 추가 · 수정 · 삭제를 **REST → Kafka → S3(raw JSONL)** 로 옮기는 수집 파이프라인.

* 설계: [_doc_arch/rest-kafka-s3.md](_doc_arch/rest-kafka-s3.md)
* 이슈: [#1](https://github.com/sonly444/newProject/issues/1) · 보고: [_doc_work/report/rest-kafka-s3_issue1_report.md](_doc_work/report/rest-kafka-s3_issue1_report.md)

## 실행 (s02 서버)

```bash
source /etc/bd/env.sh          # REST_BASE · KAFKA_BOOTSTRAP · LAKE_BUCKET · AWS_REGION · PREFIX
cd ~/newProject
PY=~/.venv/bin/python

# 처음 한 번 — 토픽 만들기
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic s02.np.readings --partitions 3 --replication-factor 1

$PY -m np.producer             # REST changes → Kafka (HWM: state/hwm.json)
$PY -m np.consumer             # Kafka → s3://$LAKE_BUCKET/newProject/raw/readings/
$PY -m np.verify               # S3 를 id 별 최신으로 접어 REST 전량과 대조
```

| 명령 | 종료 코드 |
| :--- | :--- |
| `np.producer` | 0 성공 · 1 일시 오류(Kafka 전달 실패 · REST 재시도 초과, HWM 그대로) · 2 설정 오류(400·403·404) |
| `np.consumer` | 0 성공 · 1 S3 업로드 실패(offset 커밋 안 함) · 2 버킷 설정 없음 |
| `np.verify` | 0 일치 · 1 불일치 |

## 시험

```bash
~/.venv/bin/python -m unittest discover -s tests -t . -v
```

## 바꿀 수 있는 값 (환경 변수)

| 변수 | 기본 |
| :--- | :--- |
| `NP_TOPIC` · `NP_GROUP` | `{PREFIX}.np.readings` · `{PREFIX}.np.s3-loader` |
| `NP_BUCKET` | `LAKE_BUCKET` |
| `NP_RAW_PREFIX` · `NP_DLQ_PREFIX` | `newProject/raw/readings` · `newProject/dlq/readings` |
| `NP_OVERLAP_SEC` | `300` — HWM 에서 이만큼 앞당겨 조회 (늦게 도착하는 변경) |
| `NP_HWM_PATH` | `state/hwm.json` |
| `S3_ENDPOINT` | 비움 — MinIO 로 옮길 때 지정 |
