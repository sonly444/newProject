---
title: REST → Kafka → S3 수집 설계
issue: https://github.com/sonly444/newProject/issues/1
plan: _doc_work/plan/rest-kafka-s3_plan.md
date: 2026-12-04
status: 확정 (v1)
---

# 1. 목적

소스 REST API(센서 readings)의 **추가 · 수정 · 삭제 표시**를 빠짐없이 Kafka 로 옮기고,
Kafka 에서 S3 원천 영역(raw)에 JSONL 로 쌓는다. 쿼리 엔진(Athena · Iceberg MERGE)은 이 범위 밖이다.

```mermaid
flowchart LR
  R["REST<br/>/api/v1/readings/changes"] -->|"producer<br/>HWM 이후만"| K["Kafka<br/>s02.np.readings"]
  K -->|"consumer<br/>배치"| S["S3<br/>newProject/raw/readings/"]
  P[("state/hwm.json")] <-.-> R
  K -.->|"깨진 메시지"| D["S3<br/>newProject/dlq/readings/"]
```

# 2. 환경 · 이름

| 항목 | 값 | 비고 |
| :--- | :--- | :--- |
| REST | `REST_BASE` (기본 `http://localhost:9872`) | `/etc/bd/env.sh` 를 따른다 |
| Kafka | `KAFKA_BOOTSTRAP` (기본 `localhost:9092`) | |
| 토픽 | `{PREFIX}.np.readings` → `s02.np.readings` | 실습 토픽 `s02.readings` 와 분리 |
| 컨슈머 그룹 | `{PREFIX}.np.s3-loader` | |
| S3 버킷 | `LAKE_BUCKET` | 실습과 같은 버킷, **다른 경로** |
| raw 경로 | `newProject/raw/readings/ingest_date=YYYY-MM-DD/` | |
| DLQ 경로 | `newProject/dlq/readings/ingest_date=YYYY-MM-DD/` | |
| HWM 파일 | `state/hwm.json` (git 제외) | |

실습 결과(`~/scenario`, `s02.readings`, `readings/`, `lake_s02`)는 읽지도 쓰지도 않는다.

# 3. 설계 결정

## D1. 초기 이관도 `changes` 한 경로로

* 처음 실행은 HWM `(1970-01-01T00:00:00Z, 0)` 에서 `changes` 를 끝까지 읽는다
* `/readings` 전량 목록은 **삭제 표시를 기본으로 빼서** 초기 이관 뒤 삭제를 놓치기 쉽다. `changes` 는 삭제 표시까지 준다
* 코드 경로가 하나라 초기 · 증분이 같은 방식으로 검증된다

## D2. HWM 은 Kafka 전달 성공(ack) 뒤에만 저장

* 페이지(최대 1000건)마다 `produce → flush` 하고, **실패 0건일 때만** 그 페이지의 `next` 를 HWM 으로 저장한다
* 저장은 임시 파일에 쓰고 `rename` 한다(원자적) — 중간에 죽어도 HWM 파일이 깨지지 않는다
* 실패가 1건이라도 있으면 HWM 을 옮기지 않고 종료 코드 1 로 끝난다 → 다음 실행이 같은 페이지부터 다시 보낸다 (at-least-once)

## D3. 겹침 구간 (늦게 도착하는 변경)

* 명세상 과거 시각으로 반영되는 변경이 있을 수 있다. 조회 시작점은 `HWM.updated_since - NP_OVERLAP_SEC`(기본 300초), `after_id 0` 이다
* 겹침 때문에 같은 레코드가 다시 발행될 수 있다. 중복은 하류에서 **`(id, updated_at)` 기준**으로 흡수한다 (D6)
* 첫 실행(HWM 없음)은 겹침을 적용하지 않는다

## D4. 메시지 모양

* key = `id` (문자열) — 같은 레코드의 변경이 같은 파티션에 순서대로 쌓인다
* value = 소스 레코드 JSON 그대로 + `_ingested_at`(producer 발행 시각, UTC)
* producer 설정: `acks=all` · `enable.idempotence=true`

## D5. consumer — S3 업로드 성공 뒤에만 offset 커밋

* 자동 커밋을 끈다. 한 번 실행에 메시지를 모아(`--max-records`, 없으면 `--idle-sec` 동안 새 메시지가 없을 때까지) 파티션별로 파일 하나씩 올린다
* 파일 이름 = `p{파티션}-{첫 offset 12자리}-{끝 offset 12자리}.jsonl` — **같은 offset 범위를 다시 올리면 같은 키를 덮어쓴다**. 업로드 뒤 커밋 전에 죽어도 중복 파일이 생기지 않는다
  * 단, 날짜가 바뀐 뒤 재실행하면 `ingest_date` 가 달라 다른 폴더에 한 번 더 생길 수 있다 → D6 으로 흡수
* 업로드가 하나라도 실패하면 커밋하지 않고 종료 코드 1

## D6. 중복 · 최신값 판정은 하류 책임

* raw 는 «받은 그대로» 쌓는 곳이다. 같은 `id` 가 여러 번(변경 이력 · 겹침 재발행) 있을 수 있다
* 최신 상태 = `id` 별로 `(updated_at, _ingested_at)` 가 가장 큰 행. 그 행이 `is_deleted=true` 면 삭제된 레코드다
* `np.verify` 가 이 규칙으로 S3 를 접어(REST 전량과) 대조한다

## D7. 깨진 메시지(DLQ)

* JSON 으로 못 읽거나 `id` · `updated_at` 이 없는 메시지는 raw 에 넣지 않고 DLQ 경로에 원문(base64 아님, 텍스트 그대로)과 offset · 오류를 함께 쓴다
* DLQ 로 빠진 메시지도 offset 은 커밋한다 — 파이프라인을 막지 않는다. 건수는 실행 요약에 `dlq` 로 나온다

## D8. REST 오류 처리 (명세 «오류» 표)

| 상태 | 처리 |
| :--- | :--- |
| 429 | `Retry-After` 초만큼 기다린 뒤 재시도 |
| 5xx · 연결 오류 | 지수 백오프(1·2·4·8·16초) 최대 5회 |
| 400 · 403 · 404 | 재시도하지 않고 종료 코드 2 (설정 오류) |

종료 코드: `0` 성공 · `1` 일시 오류(재시도하면 풀릴 수 있음) · `2` 설정 오류(고쳐야 함).

# 4. 검증 기준 (완료 조건)

| 항목 | 기준 |
| :--- | :--- |
| 전달 | producer 요약 `failed 0`, HWM 이 소스 `changes` 의 마지막 `next` 와 같음 |
| 적재 | consumer 요약 `uploaded = consumed - dlq`, 그룹 LAG 0 |
| 대조 | S3 를 D6 규칙으로 접은 결과 vs REST `include_deleted=true` 전량: 고유 id 수 · id 집합 · 살아 있는 행 수 · 살아 있는 행 `sensor1` 합이 모두 같음 |
| 멱등 | producer 를 한 번 더 돌려도(겹침 재발행) 대조 결과가 그대로 |
| 증분 | 소스에서 추가 · 수정 · 삭제 후 한 번 더 돌리면 대조가 다시 일치 |

# 5. 범위 밖 / 다음 단계

* S3 raw → Iceberg 테이블 MERGE (Athena 또는 Trino) — 이 문서의 D6 규칙을 MERGE 조건으로 쓴다
* 스케줄링(Airflow DAG) — 지금은 수동 실행
* MinIO 로 옮길 때는 `S3_ENDPOINT` 만 바꾸면 되게 boto3 클라이언트를 만든다 (구현에 반영함)
