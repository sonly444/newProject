---
title: REST → Kafka → S3 구현 계획
issue: https://github.com/sonly444/newProject/issues/1
arch: _doc_arch/rest-kafka-s3.md
date: 2026-12-04
---

# 배경

이슈 #1 «[설계] rest -> kafka -> s3 구현». s02 서버에는 REST(`rest` 컨테이너) · Kafka(`kafka` 컨테이너) · S3 버킷(EC2 역할로 접근)이 이미 있다.
실습 저장소(`~/scenario`)와 분리된 새 저장소에서, 실습 결과를 건드리지 않고 수집 경로를 다시 만든다.

# 목표

* REST 의 추가 · 수정 · 삭제 표시를 빠짐없이 Kafka → S3 raw 로 옮긴다
* 실패해도 데이터를 잃지 않는다 (at-least-once) — HWM · offset 은 다음 단계가 성공한 뒤에만 옮긴다
* S3 결과를 REST 전량과 값까지 대조해 «맞다» 를 숫자로 보인다

# 설계

[_doc_arch/rest-kafka-s3.md](../../_doc_arch/rest-kafka-s3.md) D1~D8.

# 단계

1. 설계 문서 (`_doc_arch`)
2. 코드: `np/config` · `rest` · `hwm` · `producer` · `consumer` · `verify`
3. 단위 시험 (Kafka · S3 · REST 없이)
4. 실제 환경 E2E: 초기 이관 → 멱등 재실행 → 증분 → 늦은 도착 → 5xx → 실패 경로
5. 문서 · 커밋 · push (`Closes #1`)

# 위험

| 위험 | 대응 |
| :--- | :--- |
| 실습 토픽 · S3 경로 오염 | 토픽 `s02.np.readings`, 경로 `newProject/` 로 분리 |
| 소스 변경 시험이 실습 DAG 에 영향 | 소스는 원래 변하는 것이 정상 — `bd_incremental` 이 다음 실행에 흡수. 보고서에 변경 id 기록 |
| 겹침보다 더 늦게 도착하는 변경 | 설계 한계로 명시. `NP_OVERLAP_SEC` 로 조정 |
| 메모리 (가용 ~2.8GB) | 컨테이너 추가 없음. 배치 1만 건 수준 |

# 검증

설계 §4 표의 다섯 항목 (전달 · 적재 · 대조 · 멱등 · 증분).
